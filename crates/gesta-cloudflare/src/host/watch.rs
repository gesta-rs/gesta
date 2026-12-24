//! Watches, the object's side: `GET /watch`, the push pass, the alarm's watch step and the
//! socket handlers.
//!
//! A socket's cursor and deadline live in its attachment, so a watch writes no rows and survives
//! hibernation. Two hints live in the instance, each rebuilt when unknown: `floor`, the earliest
//! socket deadline (no alarm is set later than it), and `armed`, the alarm this instance set
//! last (so `setAlarm`, a row written, is called only when the time changes).
//!
//! Every socket call goes through the worker-sys bindings (`State::as_raw`, `WebSocketExt`),
//! which return `Result`: workers-rs's `State` socket methods `unwrap()`.

use std::{collections::HashMap, rc::Rc, slice};

use gesta_core::Millis;
use gesta_host::{
    Applied, Archive, HostError, Token,
    watch::{
        Cursor, FAILED, Frame, Mode, PING, PONG, Pass, Push, Socket, UNSUPPORTED,
        UNSUPPORTED_REASON,
    },
};
use worker::{
    Request, Response, WebSocket, WebSocketIncomingMessage, WebSocketPair, console_error,
    wasm_bindgen::JsValue,
    web_sys,
    worker_sys::{WebSocketRequestResponsePair, ext::WebSocketExt},
};

use super::{Failure, Host, follow::Opening, now};
use crate::{protocol::upgrades, rows::On, tx::js_message};

/// `readyState` of an open socket.
const OPEN: u16 = 1;
/// A segment a watch could not fetch is tried again this much later.
const FETCH_RETRY: Millis = 1_000;

/// An open socket and its attachment.
type Watcher = (web_sys::WebSocket, Socket);

impl Host {
    /// The object's `GET /watch?mode=&cursor=&after=`, reached by the client's own upgrade
    /// request: check it, wait for `after` as a read after a token does, accept the socket with
    /// its attachment, queue its first frames, and answer `101`.
    pub(super) async fn open_watch(
        &self,
        req: &Request,
        query: &HashMap<String, String>,
    ) -> Result<Response, Failure> {
        if !upgrades(req) {
            return Err(Failure::UpgradeRequired);
        }
        let mode = match query.get("mode") {
            Some(mode) => mode.parse::<Mode>()?,
            None => Mode::State,
        };
        let cursor = query.get("cursor").map(|cursor| cursor.parse::<Cursor>()).transpose()?;
        let after = query
            .get("after")
            .map(|token| Token::decode(token))
            .transpose()
            .map_err(|e| Failure::BadRequest(e.to_string()))?;
        self.object()?.watch_check(mode, cursor, after.is_some())?;
        let relay = self.is_relay()?;
        // Counted until the socket is accepted, so that a push meanwhile finds the relay in use.
        let _opening = relay.then(|| Opening::new(&self.opening));
        let caught_up = match after {
            after if relay => self.join_for_watch(after.as_ref()).await?,
            Some(token) => {
                Some(self.caught_up_within(Rc::new(token), self.config.read_wait).await?)
            }
            None => {
                self.ask_stale_parts().await?;
                None
            }
        };
        let open = self.open_sockets()?.len();
        let at = now();
        let (socket, wrote) = match relay {
            true => (self.object()?.relay_open(cursor, caught_up, open, at)?, false),
            false => self.tx_wrote(move |db, object| {
                object.watch_open(db, mode, cursor, caught_up, open, at).map(Applied::new)
            })?,
        };
        let pair = WebSocketPair::new().map_err(|e| Failure::Internal(e.to_string()))?;
        let server: &web_sys::WebSocket = pair.server.as_ref();
        let raw = self.state.as_raw();
        raw.accept_websocket_with_tags(server, vec![JsValue::from_str(mode.as_str())])
            .map_err(js)?;
        // It lasts across hibernation, so setting it at each accept is enough.
        let ping = WebSocketRequestResponsePair::new(PING, PONG).map_err(js)?;
        raw.set_websocket_auto_response(&ping).map_err(js)?;
        let attachment = socket.encode()?;
        server.serialize_attachment(JsValue::from_str(&attachment)).map_err(js)?;
        // A socket now exists that the hint may not count.
        self.floor.set(None);
        self.push();
        self.tell_if(wrote).await;
        Response::from_websocket(pair.client).map_err(|e| Failure::Internal(e.to_string()))
    }

    /// The push pass, after a transaction that wrote ([`Host::tx`]) or a socket's accept: plan
    /// every open socket, send each what it is due, and keep its new attachment. Arms the alarm
    /// now if a socket is still behind, or for the earliest deadline if it moved earlier.
    pub(super) fn push(&self) {
        // Known to have no sockets: only `open_watch` adds one, and it clears the hint first.
        if self.floor.get() == Some(None) {
            return;
        }
        let watchers = self.watchers();
        if watchers.is_empty() {
            self.floor.set(Some(None));
            return;
        }
        let at = now();
        let pass = match self.plan(&watchers, at) {
            Ok(pass) => pass,
            Err(failure) => return self.fail_all(&watchers, &failure),
        };
        self.apply(&watchers, &pass.pushes);
        let earlier = match self.floor.get() {
            Some(Some(floor)) => pass.deadline.filter(|deadline| *deadline < floor),
            _ => pass.deadline,
        };
        self.floor.set(Some(pass.deadline));
        if let Some(when) = if pass.again { Some(at) } else { earlier } {
            self.arm(when);
        }
    }

    /// The alarm's watch step: close the sockets past their deadline (with those due within a
    /// tenth of the maximum age), fetch the archived segments sockets replay from, each once,
    /// and push the rest. Then arm the alarm for what is left. Fetches stop once the alarm has
    /// run for its drain budget, counted from `started`.
    pub(super) async fn watch_step(&self, started: Millis) -> Result<(), Failure> {
        let watchers = self.watchers();
        if watchers.is_empty() {
            self.floor.set(Some(None));
            return Ok(());
        }
        let budget = u64::try_from(self.config.drain_budget.as_millis()).unwrap_or(u64::MAX);
        let archive = self.archive()?;
        let archive = archive.as_ref();
        let at = now();
        let pass = match self.plan(&watchers, at) {
            Ok(pass) => pass,
            Err(failure) => {
                self.fail_all(&watchers, &failure);
                return Ok(());
            }
        };
        self.apply(&watchers, &pass.pushes);
        self.floor.set(Some(pass.deadline));
        let mut again = pass.pushes.iter().any(|push| behind(push, &pass));
        let mut retry = false;
        let mut segments: HashMap<String, Rc<Option<Vec<u8>>>> = HashMap::new();
        for ((ws, socket), push) in watchers.iter().zip(&pass.pushes) {
            let Push::Fetch(segment) = push else { continue };
            if now().saturating_sub(started) >= budget {
                again = true;
                break;
            }
            let bytes = match segments.get(&segment.key) {
                Some(bytes) => bytes.clone(),
                None => {
                    let fetched = match archive {
                        Some(archive) => archive.get(&segment.key).await.map_err(|e| e.to_string()),
                        None => Err("archived history, but no archive bound".to_string()),
                    };
                    match fetched {
                        Ok(bytes) => {
                            let bytes = Rc::new(bytes);
                            segments.insert(segment.key.clone(), bytes.clone());
                            bytes
                        }
                        Err(error) => {
                            console_error!(
                                "{}: cannot fetch {} for a watch, retrying: {error}",
                                self.label(),
                                segment.key
                            );
                            retry = true;
                            continue;
                        }
                    }
                }
            };
            let (planned, segment) = (socket.clone(), segment.clone());
            let step = self.transact(move |db, object| {
                let bytes = bytes.as_ref().as_deref();
                object.watch_segment(db, &planned, &segment, bytes).map(Applied::new)
            });
            match step {
                Ok((pass, _)) => {
                    self.apply(slice::from_ref(&(ws.clone(), socket.clone())), &pass.pushes);
                    again |= pass.again;
                }
                Err(failure) => {
                    console_error!(
                        "{}: a watch's archived page failed, retrying: {}",
                        self.label(),
                        failure.describe()
                    );
                    retry = true;
                }
            }
        }
        let soon = match (again, retry) {
            (true, _) => Some(now()),
            (false, true) => Some(now().saturating_add(FETCH_RETRY)),
            (false, false) => None,
        };
        if let Some(when) = [pass.deadline, soon].into_iter().flatten().min() {
            self.arm(when);
        }
        Ok(())
    }

    /// The earliest deadline among the sockets, `None` without sockets: no alarm is set later
    /// than it ([`Host::tx`]). Read from the attachments once an instance needs it, then kept
    /// by each pass.
    pub(super) fn watch_floor(&self) -> Option<Millis> {
        if let Some(floor) = self.floor.get() {
            return floor;
        }
        let floor = self.watchers().iter().map(|(_, socket)| socket.deadline).min();
        self.floor.set(Some(floor));
        floor
    }

    /// A client's frame. The runtime answers `ping` without waking the object; one that reaches
    /// the handler anyway is answered here. Anything else closes the socket with 1003.
    pub async fn websocket_message(
        &self,
        ws: WebSocket,
        message: WebSocketIncomingMessage,
    ) -> worker::Result<()> {
        let ws: &web_sys::WebSocket = ws.as_ref();
        let answered = match message {
            WebSocketIncomingMessage::String(text) if text == PING => {
                ws.send_with_str(PONG).map_err(worker::Error::from)
            }
            _ => {
                close(ws, UNSUPPORTED, UNSUPPORTED_REASON);
                Ok(())
            }
        };
        self.log_rows(On::Socket);
        answered
    }

    /// A client closed its socket. The handler answers its close: left unanswered, the client
    /// waits 10 s and reports 1006.
    pub async fn websocket_close(
        &self,
        ws: WebSocket,
        code: usize,
        reason: String,
        _was_clean: bool,
    ) -> worker::Result<()> {
        // Its deadline may have been the earliest: read the attachments again when next needed.
        self.floor.set(None);
        let ws: &web_sys::WebSocket = ws.as_ref();
        match u16::try_from(code) {
            // 1005 (no status) and 1006 (no close frame) cannot be sent back.
            Ok(code @ (1000..=1004 | 1007..=1014 | 3000..=4999)) => close(ws, code, &reason),
            _ => {
                // Already closing, at worst: nothing more to do.
                let _closed = ws.close();
            }
        }
        self.log_rows(On::Socket);
        Ok(())
    }

    pub async fn websocket_error(
        &self,
        _ws: WebSocket,
        error: worker::Error,
    ) -> worker::Result<()> {
        console_error!("{}: socket error: {error}", self.label());
        self.log_rows(On::Socket);
        Ok(())
    }

    /// The sockets `getWebSockets` lists that are still open (not closing).
    pub(super) fn open_sockets(&self) -> Result<Vec<web_sys::WebSocket>, Failure> {
        let sockets = self.state.as_raw().get_websockets().map_err(js)?;
        Ok(sockets.into_iter().filter(|ws| ws.ready_state() == OPEN).collect())
    }

    /// The open sockets with their attachments. One whose attachment cannot be read is closed
    /// with 1011, and its client resumes from the cursor it holds.
    fn watchers(&self) -> Vec<Watcher> {
        let sockets = match self.open_sockets() {
            Ok(sockets) => sockets,
            Err(failure) => {
                console_error!("{}: cannot list sockets: {}", self.label(), failure.describe());
                return Vec::new();
            }
        };
        let read = |ws: web_sys::WebSocket| match attachment(&ws) {
            Ok(socket) => Some((ws, socket)),
            Err(error) => {
                console_error!(
                    "{}: closing a socket that has no attachment: {error}",
                    self.label()
                );
                close(&ws, FAILED, "no attachment");
                None
            }
        };
        sockets.into_iter().filter_map(read).collect()
    }

    fn plan(&self, watchers: &[Watcher], at: Millis) -> Result<Pass, Failure> {
        let sockets: Vec<Socket> = watchers.iter().map(|(_, socket)| socket.clone()).collect();
        if self.is_relay()? {
            return Ok(self.object()?.relay_plan(self.held.borrow().as_ref(), &sockets, at));
        }
        let (pass, _) =
            self.transact(move |db, object| object.watch_plan(db, &sockets, at).map(Applied::new))?;
        Ok(pass)
    }

    /// Send each push to its socket: its frames, then its new attachment. A socket whose send
    /// fails is closed with 1011.
    fn apply(&self, watchers: &[Watcher], pushes: &[Push]) {
        for ((ws, _), push) in watchers.iter().zip(pushes) {
            match push {
                Push::Idle | Push::Fetch(_) => {}
                Push::Close { code, reason } => close(ws, *code, reason),
                Push::Send { frames, socket } => {
                    if let Err(error) = send(ws, frames, socket) {
                        console_error!(
                            "{}: closing a socket whose send failed: {error}",
                            self.label()
                        );
                        close(ws, FAILED, "send failed");
                    }
                }
            }
        }
    }

    /// A pass failed: close every socket with 1011, so each client resumes from its cursor.
    fn fail_all(&self, watchers: &[Watcher], failure: &Failure) {
        console_error!(
            "{}: the push pass failed, closing {} sockets: {}",
            self.label(),
            watchers.len(),
            failure.describe()
        );
        for (ws, _) in watchers {
            close(ws, FAILED, "push failed");
        }
        self.floor.set(None);
    }

    /// Make sure the alarm fires by `when`: set it for the earlier of `when` and the object's
    /// next job, unless the alarm this instance set already fires by then.
    pub(super) fn arm(&self, when: Millis) {
        if self.armed.get().flatten().is_some_and(|at| at <= when) {
            return;
        }
        let armed = self.transact(move |db, object| {
            let due = object.next_due(db)?;
            Ok(Applied { value: (), alarm: Some(due.map_or(when, |due| due.min(when))) })
        });
        if let Err(failure) = armed {
            console_error!(
                "{}: cannot arm the alarm for a watch: {}",
                self.label(),
                failure.describe()
            );
        }
    }
}

/// A push that leaves its socket behind: an events page short of the log's end.
fn behind(push: &Push, pass: &Pass) -> bool {
    matches!(push, Push::Send { socket, .. }
        if matches!(socket.cursor, Some(Cursor::Events(at)) if at < pass.point.version))
}

fn attachment(ws: &web_sys::WebSocket) -> Result<Socket, HostError> {
    let value = ws.deserialize_attachment().map_err(|e| HostError::Corrupt(js_message(&e)))?;
    let text = value.as_string().ok_or_else(|| HostError::Corrupt("no attachment".into()))?;
    Socket::decode(&text)
}

fn send(ws: &web_sys::WebSocket, frames: &[Frame], socket: &Socket) -> Result<(), String> {
    for frame in frames {
        let text = serde_json::to_string(frame).map_err(|e| e.to_string())?;
        ws.send_with_str(&text).map_err(|e| js_message(&e))?;
    }
    let attachment = socket.encode().map_err(|e| e.to_string())?;
    ws.serialize_attachment(JsValue::from_str(&attachment)).map_err(|e| js_message(&e))
}

fn close(ws: &web_sys::WebSocket, code: u16, reason: &str) {
    // A socket already closing refuses another close: nothing more to do.
    let _closed = ws.close_with_code_and_reason(code, reason);
}

fn js(error: JsValue) -> Failure {
    Failure::Internal(js_message(&error))
}
