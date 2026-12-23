//! Watches over WebSockets: `GET /watch/view/{view}/{key}` and
//! `GET /watch/aggregate/{aggregate}/{id}` (where the Worker enables them).

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use gesta_core::{Address, ObjectKind};
use gesta_host::Token;
use gesta_host::watch::{Cursor, Frame, Mode, PING, PONG, RECONNECT, Reader, Watch, Watcher};
use rustls::{ClientConfig, RootCertStore};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep, timeout_at};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
};

use crate::{Answer, Error, Http, failed, header, query_token, segment, shorten};

/// How often a watch sends `ping` while it waits for frames.
const PING_EVERY: Duration = Duration::from_secs(30);
/// The first wait before a reconnect; it doubles up to [`BACKOFF_MAX`].
const BACKOFF_MIN: Duration = Duration::from_millis(100);
const BACKOFF_MAX: Duration = Duration::from_secs(5);
/// The close code a socket that ended without a close frame reports.
const LOST: u16 = 1006;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

impl Watch for Http {
    type Error = Error;
    type Watcher<'a> = HttpWatcher;

    /// Open the watch. A refused upgrade is an [`Error::Status`]: `400` for a bad mode, cursor
    /// or token, `403` when the Worker's hook refuses, `404` for an aggregate where the Worker
    /// does not enable aggregate watches, `426` when something on the way drops the upgrade, and
    /// `503` while the object refolds or holds its most sockets (its `defer` says when to try
    /// again).
    async fn watch(
        &self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<HttpWatcher, Error> {
        let path = match target.kind {
            ObjectKind::View => "view",
            ObjectKind::Aggregate => "aggregate",
            _ => return Err(Error::Request(format!("{target} cannot be watched"))),
        };
        let base = self.base.replacen("http", "ws", 1);
        let (name, key) = (segment(&target.name), segment(&target.key));
        let mut watcher = HttpWatcher {
            url: format!("{base}/watch/{path}/{name}/{key}?mode={mode}"),
            authorization: self.authorization.clone(),
            after: after.map(query_token).transpose()?,
            reader: Reader::new(cursor),
            socket: None,
            backoff: BACKOFF_MIN,
            closed: None,
            ended: false,
        };
        watcher.socket = Some(watcher.connect().await?);
        // `after` applies to the first socket only: its first frame says whether it caught up.
        watcher.after = None;
        Ok(watcher)
    }
}

/// One watch over a WebSocket ([`Http::watch`]).
///
/// It sends `ping` every 30 s while it waits, and drops every frame its cursor covers. After a
/// close in [`RECONNECT`] (the maximum age, a restart, a lost socket, a failed push), or a
/// socket that drops, it opens the watch again from its cursor, waiting 100 ms, doubling to
/// 5 s, between tries; a `503` waits as long as its `Retry-After`. A refused reconnect, or any
/// other close, ends the watch ([`HttpWatcher::closed`] says how).
pub struct HttpWatcher {
    /// The watch's URL, without its cursor.
    url: String,
    authorization: Option<String>,
    after: Option<String>,
    reader: Reader,
    socket: Option<Socket>,
    backoff: Duration,
    closed: Option<(u16, String)>,
    ended: bool,
}

impl std::fmt::Debug for HttpWatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpWatcher")
            .field("cursor", &self.reader.cursor())
            .field("connected", &self.socket.is_some())
            .field("closed", &self.closed)
            .finish()
    }
}

impl HttpWatcher {
    /// How the watch's last socket to close closed, its code and reason: `None` until one has.
    /// A reconnect keeps it, so `Some((4001, _))` on a watch still running says it resumed
    /// past its maximum age.
    pub fn closed(&self) -> Option<(u16, &str)> {
        self.closed.as_ref().map(|(code, reason)| (*code, reason.as_str()))
    }

    /// Open a socket from the cursor.
    async fn connect(&self) -> Result<Socket, Error> {
        let mut url = self.url.clone();
        if let Some(cursor) = self.reader.cursor() {
            url.push_str(&format!("&cursor={cursor}"));
        }
        if let Some(after) = &self.after {
            url.push_str(&format!("&after={after}"));
        }
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|e| Error::Request(format!("watch {}: {e}", shorten(&self.url))))?;
        if let Some(authorization) = &self.authorization {
            request.headers_mut().insert("authorization", header(authorization)?);
        }
        match connect_async_tls_with_config(request, None, false, connector(&url)?).await {
            Ok((socket, _)) => Ok(socket),
            Err(tungstenite::Error::Http(response)) => {
                let status = response.status().as_u16();
                let reason = response.status().canonical_reason().unwrap_or("refused");
                let retry_after = response
                    .headers()
                    .get("retry-after")
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<u64>().ok());
                // tungstenite keeps only the body bytes that came with the head, so the body
                // can be missing: the status and `Retry-After` decide what it cannot.
                let text = response
                    .into_body()
                    .map(|body| String::from_utf8_lossy(&body).into_owned())
                    .filter(|text| !text.is_empty())
                    .unwrap_or_else(|| reason.to_string());
                let mut error = failed(Answer { status, text }, &path_of(&self.url));
                if let Error::Status { retryable, defer, .. } = &mut error {
                    *defer = defer.or(retry_after.map(|seconds| seconds.saturating_mul(1_000)));
                    // Every 503 a Worker answers is retryable, as is any refusal with a defer.
                    *retryable |= status == 503 || defer.is_some();
                }
                Err(error)
            }
            Err(error) => {
                Err(Error::Transport(format!("watch {}: {error}", shorten(&path_of(&self.url)))))
            }
        }
    }

    /// Open the watch again from its cursor, after `self.backoff`, until a socket opens or the
    /// Worker refuses it.
    async fn reconnect(&mut self) -> Result<Socket, Error> {
        loop {
            sleep(self.backoff).await;
            let wait = self.backoff;
            self.backoff = (self.backoff * 2).min(BACKOFF_MAX);
            match self.connect().await {
                Ok(socket) => return Ok(socket),
                Err(Error::Status { status: 503, defer, .. }) => {
                    let defer = defer.map_or(wait, Duration::from_millis);
                    sleep(defer.saturating_sub(self.backoff)).await;
                }
                Err(Error::Transport(_)) => {}
                Err(refused) => return Err(refused),
            }
        }
    }
}

impl Watcher for HttpWatcher {
    type Error = Error;

    async fn next(&mut self) -> Option<Result<Frame, Error>> {
        let mut ping_at = Instant::now() + PING_EVERY;
        loop {
            if self.ended {
                return None;
            }
            let Some(socket) = self.socket.as_mut() else {
                match self.reconnect().await {
                    Ok(socket) => {
                        self.socket = Some(socket);
                        ping_at = Instant::now() + PING_EVERY;
                    }
                    Err(refused) => {
                        self.ended = true;
                        return Some(Err(refused));
                    }
                }
                continue;
            };
            let message = match timeout_at(ping_at, socket.next()).await {
                Ok(message) => message,
                Err(_quiet) => {
                    ping_at = Instant::now() + PING_EVERY;
                    if socket.send(Message::text(PING)).await.is_err() {
                        self.lost(String::from("the ping could not be sent"));
                    }
                    continue;
                }
            };
            match message {
                Some(Ok(Message::Text(text))) if text.as_str() == PONG => {}
                Some(Ok(Message::Text(text))) => match serde_json::from_str::<Frame>(&text) {
                    Ok(frame) => {
                        if let Some(frame) = self.reader.keep(frame) {
                            self.backoff = BACKOFF_MIN;
                            return Some(Ok(frame));
                        }
                    }
                    Err(error) => {
                        self.ended = true;
                        let what = format!("a watch frame: {error}: {}", shorten(&text));
                        return Some(Err(Error::Transport(what)));
                    }
                },
                Some(Ok(Message::Close(frame))) => {
                    self.socket = None;
                    let (code, reason) = close_of(frame);
                    self.ended = !RECONNECT.contains(&code);
                    self.closed = Some((code, reason));
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => self.lost(error.to_string()),
                None => self.lost(String::from("the socket ended")),
            }
        }
    }

    fn cursor(&self) -> Option<Cursor> {
        self.reader.cursor()
    }
}

impl HttpWatcher {
    /// The socket dropped without a close frame: reconnect.
    fn lost(&mut self, reason: String) {
        self.socket = None;
        self.closed = Some((LOST, reason));
    }
}

fn close_of(frame: Option<CloseFrame>) -> (u16, String) {
    match frame {
        Some(frame) => (u16::from(frame.code), frame.reason.to_string()),
        // A close frame with no code (1005).
        None => (1005, String::new()),
    }
}

/// What a socket to `url` connects through: the shared TLS config for `wss`, none for `ws`.
fn connector(url: &str) -> Result<Option<Connector>, Error> {
    match url.starts_with("wss:") {
        true => Ok(Some(Connector::Rustls(tls()?))),
        false => Ok(None),
    }
}

/// The TLS config every `wss` socket shares, built at the first. Given none, tokio-tungstenite
/// builds one per socket, reading the platform's root certificates each time on the caller's
/// runtime (about 100 ms on macOS): 200 watches opened at once on one thread stalled for
/// seconds, and Cloudflare closed most of them mid-handshake.
fn tls() -> Result<Arc<ClientConfig>, Error> {
    static TLS: OnceLock<Result<Arc<ClientConfig>, String>> = OnceLock::new();
    let built = TLS.get_or_init(|| {
        let found = rustls_native_certs::load_native_certs();
        let mut roots = RootCertStore::empty();
        let (added, _) = roots.add_parsable_certificates(found.certs);
        if added == 0 {
            return Err(format!("no native root certificates: {:?}", found.errors));
        }
        Ok(Arc::new(ClientConfig::builder().with_root_certificates(roots).with_no_client_auth()))
    });
    built.clone().map_err(Error::Transport)
}

/// `/watch/…` of a watch's URL, for errors: the host stays out of them.
fn path_of(url: &str) -> String {
    url.find("/watch/").and_then(|at| url.get(at..)).unwrap_or(url).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_wss_watch_shares_one_tls_config() {
        let (Ok(Some(Connector::Rustls(first))), Ok(Some(Connector::Rustls(second)))) =
            (connector("wss://a.example/watch"), connector("wss://b.example/watch"))
        else {
            panic!("a wss watch connects through rustls");
        };
        assert!(Arc::ptr_eq(&first, &second));
        assert!(matches!(connector("ws://127.0.0.1:8787/watch"), Ok(None)));
    }
}
