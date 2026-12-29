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

use std::{collections::HashMap, rc::Rc};

use gesta_core::Millis;
use gesta_host::{
    Applied, Archive, HostError, Token,
    driver::{
        earliest,
        watch::{Channel, Fetch, Replay, dispatch},
    },
    watch::{
        Cursor, FAILED, Frame, Mode, PING, PONG, Pass, Socket, UNSUPPORTED, UNSUPPORTED_REASON,
    },
};
use worker::{
    Request, Response, WebSocket, WebSocketIncomingMessage, WebSocketPair,
    wasm_bindgen::JsValue,
    web_sys,
    worker_sys::{WebSocketRequestResponsePair, ext::WebSocketExt},
};

use super::{Failure, Host, follow::Opening, now};
use crate::{protocol::upgrades, rows::On, tx::js_message};
#[cfg(feature = "local-observe")]
use gesta_host::observe::{CloseReason, Declared, Fact, Operation, Outcome, Scope};

/// `readyState` of an open socket.
const OPEN: u16 = 1;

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
        #[cfg(feature = "local-observe")]
        let handshake = {
            let start = crate::observe::now();
            Scope::begin(move |outcome| {
                // Only use a type the serving path has already resolved.
                let target = self
                    .object
                    .borrow()
                    .as_ref()
                    .and_then(|object| Declared::target(object.model(), object.address()));
                crate::observe::emit(Fact::Operation {
                    operation: Operation::Watch,
                    target,
                    outcome,
                    elapsed: crate::observe::elapsed(start),
                });
            })
        };
        let accepted = self.accept_watch(req, query).await;
        #[cfg(feature = "local-observe")]
        handshake.finish(match &accepted {
            Ok(_) => Outcome::Accepted,
            Err(Failure::Host(error)) => Outcome::error(error),
            Err(Failure::BadRequest(_) | Failure::NotFound(_) | Failure::UpgradeRequired) => {
                Outcome::Invalid
            }
            Err(Failure::Call(error)) if error.retryable() => Outcome::Unavailable,
            Err(_) => Outcome::Failed,
        });
        let (pair, wrote, _opening) = accepted?;
        let server: &web_sys::WebSocket = pair.server.as_ref();
        if let Err(error) = self.push_pass() {
            close(server, FAILED, "watch failed");
            return Err(error);
        }
        #[cfg(feature = "local-observe")]
        let pending = Scope::begin(|outcome| {
            if outcome == Outcome::Cancelled {
                observed::closed(server, CloseReason::Client);
            }
        });
        let told = self.tell_if(wrote).await;
        #[cfg(feature = "local-observe")]
        pending.finish(Outcome::Succeeded);
        if let Err(error) = told {
            close(server, FAILED, "watch failed");
            return Err(error);
        }
        Response::from_websocket(pair.client).map_err(|e| Failure::Internal(e.to_string()))
    }

    async fn accept_watch(
        &self,
        req: &Request,
        query: &HashMap<String, String>,
    ) -> Result<(WebSocketPair, bool, Option<Opening<'_>>), Failure> {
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
        let opening = relay.then(|| Opening::new(&self.opening));
        let caught_up = match after {
            after if relay => self.join_for_watch(after.as_ref()).await?,
            Some(token) => {
                Some(self.caught_up_within(Rc::new(token), self.config.read_wait).await?.0)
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
        let attachment = socket.encode()?;
        let ping = WebSocketRequestResponsePair::new(PING, PONG).map_err(js)?;
        raw.accept_websocket_with_tags(server, vec![JsValue::from_str(mode.as_str())])
            .map_err(js)?;
        self.floor.set(None);
        #[cfg(feature = "local-observe")]
        if mode == Mode::Events {
            observed::replaying(server);
        }
        // Both the auto-response and attachment survive hibernation.
        let accepted = raw
            .set_websocket_auto_response(&ping)
            .and_then(|_| server.serialize_attachment(JsValue::from_str(&attachment)))
            .map_err(js);
        if let Err(error) = accepted {
            close(server, FAILED, "watch failed");
            return Err(error);
        }
        Ok((pair, wrote, opening))
    }

    /// The push pass, after a transaction that wrote ([`Host::tx`]) or a socket's accept: plan
    /// every open socket, send each what it is due, and keep its new attachment. Arms the alarm
    /// now if a socket is still behind, or for the earliest deadline if it moved earlier.
    pub(super) fn push(&self) {
        // Known to have no sockets: only `open_watch` adds one, and it clears the hint first.
        if self.floor.get() == Some(None) {
            return;
        }
        if self.push_pass().is_err() {
            crate::console::error("gesta.watch.push_failed");
        }
    }

    fn push_pass(&self) -> Result<(), Failure> {
        let watchers = self.watchers()?;
        if watchers.is_empty() {
            self.floor.set(Some(None));
            return Ok(());
        }
        let at = now();
        let pass = match self.plan(&watchers, at) {
            Ok(pass) => pass,
            Err(error) => {
                self.fail_all(&watchers);
                return Err(error);
            }
        };
        let next = Replay::new(pass.again).next(pass.deadline, at);
        for ((ws, _), push) in watchers.iter().zip(pass.pushes) {
            if dispatch(&mut Out(ws), push).is_err() {
                crate::console::error("gesta.watch.send_failed");
            }
        }
        self.floor.set(Some(next));
        if let Some(when) = next
            && let Err(error) = self.arm(when)
        {
            self.fail_all(&watchers);
            return Err(error);
        }
        Ok(())
    }

    /// The alarm gets one bounded pass even when the outbox spent the elapsed budget.
    /// Share each archive read among sockets replaying the same segment.
    pub(super) async fn watch_step(&self, started: Millis) -> Result<(), Failure> {
        let watchers = self.watchers()?;
        if watchers.is_empty() {
            self.floor.set(Some(None));
            return Ok(());
        }
        let pass = match self.plan(&watchers, now()) {
            Ok(pass) => pass,
            Err(_) => {
                self.fail_all(&watchers);
                return Ok(());
            }
        };
        let mut replay = Replay::new(Replay::behind(&pass));
        let mut fetches = Vec::new();
        for ((ws, socket), push) in watchers.into_iter().zip(pass.pushes) {
            match dispatch(&mut Out(&ws), push) {
                Ok(Some(segment)) => fetches.push((ws, Fetch { socket, segment })),
                Ok(None) => {}
                Err(_) => crate::console::error("gesta.watch.send_failed"),
            }
        }
        self.floor.set(Some(pass.deadline));
        let budget = u64::try_from(self.config.drain_budget.as_millis()).unwrap_or(u64::MAX);
        let archive = if fetches.is_empty() { None } else { self.archive()? };
        let mut segments: HashMap<String, Rc<Option<Vec<u8>>>> = HashMap::new();
        for (ws, fetch) in fetches {
            let key = &fetch.segment.key;
            let bytes = match segments.get(key) {
                Some(bytes) => Rc::clone(bytes),
                None => {
                    if !segments.is_empty() && now().saturating_sub(started) >= budget {
                        replay.more();
                        break;
                    }
                    let fetched = match &archive {
                        Some(archive) => {
                            #[cfg(feature = "local-observe")]
                            let step = observed::fetch();
                            let result = archive.get(key).await;
                            #[cfg(feature = "local-observe")]
                            step.finish(if matches!(result, Ok(Some(_))) {
                                Outcome::Succeeded
                            } else {
                                Outcome::Unavailable
                            });
                            result.map_err(|e| e.to_string())
                        }
                        None => Err("archived history, but no archive bound".to_string()),
                    };
                    let bytes = Rc::new(fetched.unwrap_or_else(|_| {
                        crate::console::error("gesta.watch.fetch_failed");
                        None
                    }));
                    segments.insert(key.clone(), Rc::clone(&bytes));
                    bytes
                }
            };
            if ws.ready_state() != OPEN {
                continue;
            }
            let current = match attachment(&ws) {
                Ok(socket) => socket,
                Err(_) => {
                    crate::console::error("gesta.watch.attachment_failed");
                    close(&ws, FAILED, "no attachment");
                    continue;
                }
            };
            let at = now();
            let step = self.transact(move |db, object| {
                fetch.resume(db, object, &current, bytes.as_ref().as_deref(), at).map(Applied::new)
            });
            match step {
                Ok((page, _)) => {
                    if page.again {
                        replay.more();
                    }
                    for push in page.pushes {
                        if dispatch(&mut Out(&ws), push).is_err() {
                            crate::console::error("gesta.watch.send_failed");
                        }
                    }
                }
                Err(_) => {
                    crate::console::error("gesta.watch.page_failed");
                    replay.failed();
                }
            }
        }
        let next = replay.next(self.watch_floor()?, now());
        self.floor.set(Some(next));
        if let Some(when) = next {
            self.arm(when)?;
        }
        Ok(())
    }

    /// Recover deadlines from hibernated attachments before replacing any alarm. A cold
    /// instance cannot know whether the last push finished, so request a pass as well.
    pub(super) fn watch_floor(&self) -> Result<Option<Millis>, Failure> {
        if let Some(floor) = self.floor.get() {
            return Ok(floor);
        }
        let deadline = self.watchers()?.iter().map(|(_, socket)| socket.deadline).min();
        let floor = deadline.map(|deadline| deadline.min(now()));
        self.floor.set(Some(floor));
        Ok(floor)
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
            WebSocketIncomingMessage::String(text) if text == PING => ws
                .send_with_str(PONG)
                .inspect_err(|_| close(ws, FAILED, "send failed"))
                .map_err(worker::Error::from),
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
        #[cfg(feature = "local-observe")]
        observed::closed(
            ws,
            if code == usize::from(gesta_host::watch::LOST) {
                CloseReason::Failure
            } else {
                CloseReason::Client
            },
        );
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

    pub async fn websocket_error(&self, ws: WebSocket, _: worker::Error) -> worker::Result<()> {
        crate::console::error("gesta.watch.socket_failed");
        close(ws.as_ref(), FAILED, "socket error");
        self.floor.set(None);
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
    fn watchers(&self) -> Result<Vec<Watcher>, Failure> {
        let sockets = self.open_sockets()?;
        let read = |ws: web_sys::WebSocket| match attachment(&ws) {
            Ok(socket) => Some((ws, socket)),
            Err(_) => {
                crate::console::error("gesta.watch.attachment_failed");
                close(&ws, FAILED, "no attachment");
                None
            }
        };
        Ok(sockets.into_iter().filter_map(read).collect())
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

    /// A pass failed: close every socket with 1011, so each client resumes from its cursor.
    fn fail_all(&self, watchers: &[Watcher]) {
        crate::console::error("gesta.watch.close_all");
        for (ws, _) in watchers {
            close(ws, FAILED, "push failed");
        }
        self.floor.set(None);
    }

    /// Make sure the alarm fires by `when`: set it for the earlier of `when` and the object's
    /// next job, unless the alarm this instance set already fires by then.
    pub(super) fn arm(&self, when: Millis) -> Result<(), Failure> {
        if self.armed.get().flatten().is_some_and(|at| at <= when) {
            return Ok(());
        }
        self.transact(move |db, object| {
            let alarm = earliest(object.next_due(db)?, Some(when));
            Ok(Applied { value: (), alarm })
        })?;
        Ok(())
    }
}

fn attachment(ws: &web_sys::WebSocket) -> Result<Socket, HostError> {
    let value = ws.deserialize_attachment().map_err(|e| HostError::Corrupt(js_message(&e)))?;
    let text = value.as_string().ok_or_else(|| HostError::Corrupt("no attachment".into()))?;
    Socket::decode(&text)
}

struct Out<'a>(&'a web_sys::WebSocket);

impl Channel for Out<'_> {
    type Error = String;

    fn send(&mut self, frames: Vec<Frame>) -> Result<(), String> {
        for frame in frames {
            let text = serde_json::to_string(&frame).map_err(|e| e.to_string())?;
            self.0.send_with_str(&text).map_err(|e| js_message(&e))?;
        }
        Ok(())
    }

    fn attach(&mut self, socket: Socket) -> Result<(), String> {
        let attachment = socket.encode().map_err(|e| e.to_string())?;
        self.0.serialize_attachment(JsValue::from_str(&attachment)).map_err(|e| js_message(&e))?;
        #[cfg(feature = "local-observe")]
        if socket.live {
            observed::live(self.0);
        }
        Ok(())
    }

    fn close(&mut self, code: u16, reason: &str) {
        close(self.0, code, reason);
    }
}

fn close(ws: &web_sys::WebSocket, code: u16, reason: &str) {
    #[cfg(feature = "local-observe")]
    observed::closed(ws, CloseReason::watch(code));
    // A socket already closing refuses another close: nothing more to do.
    let _closed = ws.close_with_code_and_reason(code, reason);
}

// Keep the probe out of hibernation attachments. Weak keys do not pin sockets.
// A cold isolate omits replay duration when it no longer knows the start.
#[cfg(feature = "local-observe")]
mod observed {
    use super::*;
    use worker::js_sys::WeakMap;

    thread_local! {
        // Number: replay start. True: close already counted, including a server
        // close followed by the platform's close callback. Absent: no replay.
        static WATCHES: WeakMap = WeakMap::new();
    }

    pub(super) fn fetch() -> Scope<impl FnOnce(Outcome)> {
        let start = crate::observe::now();
        Scope::begin(move |outcome| {
            crate::observe::emit(Fact::Progress {
                job: gesta_host::driver::Job::Watch,
                outcome,
                elapsed: crate::observe::elapsed(start),
                items: (outcome == Outcome::Succeeded).then_some(1),
            })
        })
    }

    pub(super) fn replaying(ws: &web_sys::WebSocket) {
        WATCHES.with(|watches| {
            watches.set(ws, &JsValue::from_f64(crate::observe::now() as f64));
        });
    }

    pub(super) fn live(ws: &web_sys::WebSocket) {
        WATCHES.with(|watches| {
            if let Some(start) = watches.get(ws).as_f64() {
                watches.delete(ws);
                replay(start, Outcome::Succeeded);
            }
        });
    }

    pub(super) fn closed(ws: &web_sys::WebSocket, reason: CloseReason) {
        WATCHES.with(|watches| {
            let prior = watches.get(ws);
            if prior.as_bool() == Some(true) {
                return;
            }
            watches.set(ws, &JsValue::TRUE);
            if let Some(start) = prior.as_f64() {
                replay(
                    start,
                    match reason {
                        CloseReason::Client | CloseReason::Reauthorize => Outcome::Cancelled,
                        _ => Outcome::Failed,
                    },
                );
            }
            crate::observe::emit(Fact::WatchClose(reason));
        });
    }

    fn replay(start: f64, outcome: Outcome) {
        crate::observe::emit(Fact::WatchReplay {
            outcome,
            elapsed: crate::observe::elapsed(start as Millis),
        });
    }
}

fn js(error: JsValue) -> Failure {
    Failure::Internal(js_message(&error))
}
