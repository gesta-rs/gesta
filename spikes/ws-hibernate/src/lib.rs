//! M14 spike: hibernatable WebSockets in a Rust Durable Object.
//!
//! Every socket call goes through the raw bindings (`State::as_raw`, `WebSocketExt`), which
//! return `Result`; workers-rs's `State` wrappers `unwrap()`. Each frame names the object
//! instance that sent it, so a socket that outlives its object shows a newer instance.
//!
//! Routes: `/obj/{name}/{route}`, forwarded whole (headers included) to the object `{name}`:
//! - `watch[?auto=0]`: upgrade; accept with tag `state`, attach `{cursor, accepted_by}`, set the
//!   `ping` → `pong` auto-response unless `auto=0`, send a `hello` frame;
//! - `bump`: count += 1, push a frame to every socket, advance each cursor;
//! - `info`: this instance, builds in this isolate, sockets, attachments, tags, auto-response;
//! - `alarm?ms=N`: set the alarm; it pushes an `alarm` frame;
//! - `big?bytes=N`: send an N-byte text frame to every socket;
//! - `close?code=N`: close every socket with code N;
//! - `quiet?on=1|0`: whether `websocket_close` leaves the client's close unanswered.
use std::sync::atomic::{AtomicU32, Ordering};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use worker::wasm_bindgen::JsValue;
use worker::worker_sys::WebSocketRequestResponsePair;
use worker::worker_sys::ext::WebSocketExt;
use worker::*;

/// Objects built in this isolate. A new isolate starts again at 1.
static BUILDS: AtomicU32 = AtomicU32::new(0);

#[derive(Debug, Default, Serialize, Deserialize)]
struct Attachment {
    cursor: u64,
    accepted_by: String,
}

#[durable_object]
pub struct WatchSpike {
    state: State,
    instance: String,
}

impl WatchSpike {
    fn sockets(&self) -> Result<Vec<web_sys::WebSocket>> {
        self.state.as_raw().get_websockets().map_err(Error::from)
    }

    fn attachment(ws: &web_sys::WebSocket) -> Attachment {
        ws.deserialize_attachment()
            .ok()
            .and_then(|value| value.as_string())
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_default()
    }

    fn attach(ws: &web_sys::WebSocket, attachment: &Attachment) -> Result<()> {
        let text = serde_json::to_string(attachment)?;
        ws.serialize_attachment(JsValue::from_str(&text)).map_err(Error::from)
    }

    async fn count(&self) -> Result<u64> {
        Ok(self.state.storage().get::<u64>("count").await?.unwrap_or(0))
    }

    fn frame(&self, what: &str, count: u64) -> Value {
        json!({
            "what": what,
            "count": count,
            "instance": self.instance,
            "builds": BUILDS.load(Ordering::Relaxed),
        })
    }

    /// Sends `frame` to every socket, advancing the cursor of each that took it.
    fn push(&self, count: u64, frame: &Value) -> Result<Value> {
        let text = frame.to_string();
        let mut sent = 0;
        let mut failed = Vec::new();
        for ws in self.sockets()? {
            let mut attachment = Self::attachment(&ws);
            match ws.send_with_str(&text) {
                Ok(()) => {
                    sent += 1;
                    attachment.cursor = count;
                    Self::attach(&ws, &attachment)?;
                }
                Err(error) => failed.push(format!("{error:?}")),
            }
        }
        Ok(json!({ "sent": sent, "failed": failed }))
    }
}

impl DurableObject for WatchSpike {
    fn new(state: State, _env: Env) -> Self {
        let build = BUILDS.fetch_add(1, Ordering::Relaxed) + 1;
        let instance = format!("{}#{build}", Date::now().as_millis());
        console_log!("built {instance}");
        Self { state, instance }
    }

    async fn fetch(&self, req: Request) -> Result<Response> {
        let url = req.url()?;
        let route = url.path_segments().and_then(|mut s| s.next_back()).unwrap_or("").to_string();
        let query = |key: &str| {
            url.query_pairs().find(|(name, _)| name == key).map(|(_, value)| value.to_string())
        };
        match route.as_str() {
            "watch" => {
                if req.headers().get("upgrade")?.as_deref() != Some("websocket") {
                    return Response::error("expected a websocket upgrade", 426);
                }
                let pair = WebSocketPair::new()?;
                let server: &web_sys::WebSocket = pair.server.as_ref();
                let raw = self.state.as_raw();
                raw.accept_websocket_with_tags(server, vec![JsValue::from_str("state")])
                    .map_err(Error::from)?;
                let count = self.count().await?;
                Self::attach(
                    server,
                    &Attachment { cursor: count, accepted_by: self.instance.clone() },
                )?;
                if query("auto").as_deref() != Some("0") {
                    let ping =
                        WebSocketRequestResponsePair::new("ping", "pong").map_err(Error::from)?;
                    raw.set_websocket_auto_response(&ping).map_err(Error::from)?;
                }
                server
                    .send_with_str(&self.frame("hello", count).to_string())
                    .map_err(Error::from)?;
                Response::from_websocket(pair.client)
            }
            "bump" => {
                let count = self.count().await? + 1;
                self.state.storage().put("count", count).await?;
                let pushed = self.push(count, &self.frame("bump", count))?;
                Response::from_json(
                    &json!({ "instance": self.instance, "count": count, "pushed": pushed }),
                )
            }
            "info" => {
                let raw = self.state.as_raw();
                let sockets = self.sockets()?;
                let auto = raw
                    .get_websocket_auto_response()
                    .map_err(Error::from)?
                    .map(|pair| (pair.request(), pair.response()));
                let attachments: Vec<Attachment> = sockets.iter().map(Self::attachment).collect();
                let tags: Vec<Vec<String>> =
                    sockets.iter().map(|ws| raw.get_tags(ws).unwrap_or_default()).collect();
                Response::from_json(&json!({
                    "instance": self.instance,
                    "builds": BUILDS.load(Ordering::Relaxed),
                    "sockets": sockets.len(),
                    "attachments": attachments,
                    "tags": tags,
                    "auto_response": auto,
                }))
            }
            "alarm" => {
                let ms: i64 = query("ms").and_then(|v| v.parse().ok()).unwrap_or(1_000);
                self.state.storage().set_alarm(ms).await?;
                Response::from_json(&json!({ "instance": self.instance, "alarm_in_ms": ms }))
            }
            "big" => {
                let bytes: usize = query("bytes").and_then(|v| v.parse().ok()).unwrap_or(1_000_000);
                let text = "x".repeat(bytes);
                let results: Vec<String> = self
                    .sockets()?
                    .iter()
                    .map(|ws| match ws.send_with_str(&text) {
                        Ok(()) => "sent".to_string(),
                        Err(error) => format!("{error:?}"),
                    })
                    .collect();
                Response::from_json(&json!({ "bytes": bytes, "results": results }))
            }
            "close" => {
                let code: u16 = query("code").and_then(|v| v.parse().ok()).unwrap_or(4001);
                let results: Vec<String> = self
                    .sockets()?
                    .iter()
                    .map(|ws| match ws.close_with_code_and_reason(code, "reauthorize") {
                        Ok(()) => "closed".to_string(),
                        Err(error) => format!("{error:?}"),
                    })
                    .collect();
                Response::from_json(&json!({ "code": code, "results": results }))
            }
            "quiet" => {
                let on = query("on").as_deref() == Some("1");
                self.state.storage().put("quiet", on).await?;
                Response::from_json(&json!({ "quiet": on }))
            }
            _ => Response::error("unknown route", 404),
        }
    }

    async fn alarm(&self) -> Result<Response> {
        let count = self.count().await?;
        let pushed = self.push(count, &self.frame("alarm", count))?;
        console_log!("alarm in {}: {pushed}", self.instance);
        Response::ok("")
    }

    async fn websocket_message(
        &self,
        ws: WebSocket,
        message: WebSocketIncomingMessage,
    ) -> Result<()> {
        match message {
            WebSocketIncomingMessage::String(text) if text == "ping" => {
                ws.send_with_str(format!("handler-pong {}", self.instance))
            }
            WebSocketIncomingMessage::String(text) if text == "info" => {
                let count = self.count().await?;
                ws.send_with_str(self.frame("info", count).to_string())
            }
            _ => ws.close(Some(1003), Some("unsupported")),
        }
    }

    async fn websocket_close(
        &self,
        ws: WebSocket,
        code: usize,
        reason: String,
        was_clean: bool,
    ) -> Result<()> {
        let quiet = self.state.storage().get::<bool>("quiet").await?.unwrap_or(false);
        // 1005 (no status) and 1006 cannot be sent back: answer them with a bare close.
        let answer = match code {
            _ if quiet => Ok(()),
            1005 | 1006 => ws.close::<&str>(None, None),
            _ => ws.close(Some(code as u16), Some(&reason)),
        };
        console_log!(
            "close in {}: code {code}, reason {reason:?}, clean {was_clean}; quiet {quiet}; our close: {answer:?}",
            self.instance
        );
        Ok(())
    }

    async fn websocket_error(&self, _ws: WebSocket, error: Error) -> Result<()> {
        console_error!("socket error in {}: {error:?}", self.instance);
        Ok(())
    }
}

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let url = req.url()?;
    let mut segments = url.path_segments().into_iter().flatten();
    let (Some("obj"), Some(name)) = (segments.next(), segments.next()) else {
        return Response::error("usage: /obj/{name}/{route}", 404);
    };
    let stub = env.durable_object("WATCH")?.get_by_name(name)?;
    // The client's request goes through untouched, Upgrade headers included, and the object's
    // 101 comes back untouched: the pass-through `protocol::forward` must do.
    stub.fetch_with_request(req).await
}
