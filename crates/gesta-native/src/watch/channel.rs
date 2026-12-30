//! One FIFO per subscription. Admission is atomic for an entire push, including Live.
//! The byte reservation follows a page out of the queue until the writer finishes it.

use std::io::{self, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::observe::Adapter;
use futures_util::{SinkExt, StreamExt};
use gesta_host::driver::watch::Channel;
use gesta_host::observe::{CloseReason, Fact, Outcome};
use gesta_host::watch::{FAILED, Frame, Mode, PING, PONG, Socket, UNSUPPORTED, UNSUPPORTED_REASON};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::timeout;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::{Message, protocol::CloseFrame};

use super::Subscription;

const QUEUED_PAGES: usize = 64;
const SOCKET_BYTES: usize = 8 << 20;
const WRITE_WAIT: Duration = Duration::from_secs(5);

pub(super) type Closed = (u16, String);

pub(super) struct Batch {
    pub frames: std::vec::IntoIter<Frame>,
    _socket: OwnedSemaphorePermit,
    _stage: OwnedSemaphorePermit,
}

pub(super) struct Out {
    pub socket: Socket,
    send: mpsc::Sender<Batch>,
    close: Option<oneshot::Sender<Closed>>,
    bytes: Arc<Semaphore>,
    stage: Arc<Semaphore>,
    replay: Option<Replay>,
}

struct Replay {
    start: Instant,
    #[cfg(feature = "telemetry")]
    span: Option<crate::observe::ReplaySpan>,
}

pub(super) struct Writer<'a> {
    out: &'a mut Out,
    adapter: &'a Adapter,
    pressure: bool,
}

pub(super) struct Inbox {
    batches: mpsc::Receiver<Batch>,
    closed: oneshot::Receiver<Closed>,
}

impl Out {
    pub fn new(socket: Socket, stage: Arc<Semaphore>, adapter: &Adapter) -> (Self, Inbox) {
        let (send, batches) = mpsc::channel(QUEUED_PAGES);
        let (close, closed) = oneshot::channel();
        let bytes = Arc::new(Semaphore::new(SOCKET_BYTES));
        let replay = if socket.mode == Mode::Events {
            adapter.start().map(|start| Replay {
                start,
                #[cfg(feature = "telemetry")]
                span: adapter.replay(),
            })
        } else {
            None
        };
        (Self { socket, send, close: Some(close), bytes, stage, replay }, Inbox { batches, closed })
    }

    pub fn channel<'a>(&'a mut self, adapter: &'a Adapter) -> Writer<'a> {
        Writer { out: self, adapter, pressure: false }
    }

    fn finish_replay(&mut self, adapter: &Adapter, outcome: Outcome) {
        if let Some(replay) = self.replay.take() {
            #[cfg(feature = "telemetry")]
            if let Some(span) = replay.span {
                span.outcome(outcome);
            }
            adapter.isolate(|| {
                adapter.emit(Fact::WatchReplay { elapsed: replay.start.elapsed(), outcome })
            });
        }
    }

    // The close sender belongs to the first close, whether from dispatch or the reader.
    pub fn finish(
        &mut self,
        adapter: &Adapter,
        reason: CloseReason,
    ) -> Option<oneshot::Sender<Closed>> {
        let sender = self.close.take()?;
        if adapter.enabled() {
            self.finish_replay(
                adapter,
                match reason {
                    CloseReason::Client | CloseReason::Reauthorize => Outcome::Cancelled,
                    _ => Outcome::Failed,
                },
            );
            adapter.emit(Fact::WatchClose(reason));
        }
        Some(sender)
    }

    pub fn open(&self) -> bool {
        self.close.is_some() && !self.send.is_closed()
    }
}

// Count wire bytes without allocating a JSON buffer or decoding local calls back from JSON.
#[derive(Default)]
struct Size(u32);

impl Write for Size {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(u32::try_from(bytes.len()).unwrap_or(u32::MAX));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Channel for Writer<'_> {
    type Error = ();

    fn send(&mut self, frames: Vec<Frame>) -> Result<(), ()> {
        let slot = self.out.send.try_reserve().map_err(|error| {
            self.pressure = matches!(error, mpsc::error::TrySendError::Full(_));
        })?;
        if !self.out.socket.live && matches!(frames.first(), Some(Frame::Events { .. })) {
            crate::barrier("watch-replay");
        }
        let mut size = Size::default();
        for frame in &frames {
            serde_json::to_writer(&mut size, frame).map_err(|_| ())?;
        }
        let mut reserve = |pool: &Arc<Semaphore>| {
            Arc::clone(pool).try_acquire_many_owned(size.0).map_err(|_| self.pressure = true)
        };
        slot.send(Batch {
            frames: frames.into_iter(),
            _socket: reserve(&self.out.bytes)?,
            _stage: reserve(&self.out.stage)?,
        });
        crate::barrier("watch-send");
        if self.out.socket.live {
            crate::barrier("watch-live");
        }
        Ok(())
    }

    fn attach(&mut self, socket: Socket) -> Result<(), ()> {
        self.out.socket = socket;
        if self.out.socket.live {
            self.out.finish_replay(self.adapter, Outcome::Succeeded);
        }
        Ok(())
    }

    fn close(&mut self, code: u16, reason: &str) {
        let cause = if self.pressure { CloseReason::SlowReader } else { CloseReason::watch(code) };
        if let Some(close) = self.out.finish(self.adapter, cause) {
            let _ = close.send((code, reason.to_owned()));
        }
    }
}

impl Inbox {
    pub async fn recv(&mut self) -> Result<Batch, Closed> {
        let failed = || (FAILED, "watch lost".to_owned());
        tokio::select! {
            biased;
            closed = &mut self.closed => Err(closed.unwrap_or_else(|_| failed())),
            batch = self.batches.recv() => batch.ok_or_else(failed),
        }
    }
}

impl Subscription {
    fn written<E>(&mut self, result: Result<Result<(), E>, tokio::time::error::Elapsed>) -> bool {
        self.reason = match result {
            Ok(Ok(())) => return true,
            Ok(Err(_)) => CloseReason::Failure,
            Err(_) => CloseReason::SlowReader,
        };
        false
    }

    /// The subscription was reserved before 101. Include any changes during the handshake.
    pub(crate) async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
        mut self,
        mut ws: WebSocketStream<S>,
    ) {
        self.host.push_watches(&self.name);
        let (code, reason) = loop {
            let outgoing = tokio::select! {
                next = self.inbox.recv() => match next {
                    Err(close) => break close,
                    Ok(mut batch) => {
                        for frame in &mut batch.frames {
                            let Ok(text) = serde_json::to_string(&frame) else {
                                self.reason = CloseReason::Failure;
                                return;
                            };
                            if !self.written(timeout(WRITE_WAIT, ws.send(Message::text(text))).await) {
                                return;
                            }
                        }
                        continue;
                    }
                },
                message = ws.next() => match message {
                    Some(Ok(Message::Text(text))) if text.as_str() == PING => Message::text(PONG),
                    Some(Ok(Message::Pong(_))) => continue,
                    // Tungstenite has queued the protocol response. Flush idle sockets too.
                    Some(Ok(Message::Ping(_))) => {
                        if !self.written(timeout(WRITE_WAIT, ws.flush()).await) {
                            return;
                        }
                        continue;
                    }
                    Some(Ok(Message::Close(_))) => {
                        let _ = timeout(WRITE_WAIT, ws.flush()).await;
                        return;
                    }
                    Some(Ok(_)) => break (UNSUPPORTED, UNSUPPORTED_REASON.to_owned()),
                    Some(Err(_)) | None => {
                        self.reason = CloseReason::Failure;
                        return;
                    }
                },
            };
            if !self.written(timeout(WRITE_WAIT, ws.send(outgoing)).await) {
                return;
            }
        };
        let close = CloseFrame { code: code.into(), reason: reason.into() };
        let _ = timeout(WRITE_WAIT, ws.close(Some(close))).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gesta_host::driver::watch::dispatch;
    use gesta_host::watch::{Cursor, Mode, Push, SOCKET_VERSION};

    #[tokio::test]
    async fn overflow_closes_without_advancing_or_sending_half_a_batch() {
        let socket = Socket {
            v: SOCKET_VERSION,
            mode: Mode::Events,
            cursor: Some(Cursor::Events(0)),
            deadline: 10_000,
            live: false,
            caught_up: None,
        };
        let frame = Frame::Live { position: 1 };
        let budget = Arc::new(Semaphore::new(serde_json::to_vec(&frame).unwrap().len()));
        let adapter = Adapter::default();
        adapter.capture();
        let (mut out, mut inbox) = Out::new(socket.clone(), budget, &adapter);
        let push = Push::Send {
            frames: vec![Frame::Events { entries: Vec::new() }, frame],
            socket: Socket { cursor: Some(Cursor::Events(1)), live: true, ..socket.clone() },
        };
        assert!(dispatch(&mut out.channel(&adapter), push).is_err());
        assert!(out.finish(&adapter, CloseReason::Client).is_none());
        assert!(matches!(
            adapter.take().as_slice(),
            [
                Fact::WatchReplay { outcome: Outcome::Failed, .. },
                Fact::WatchClose(CloseReason::SlowReader)
            ]
        ));
        assert_eq!(out.socket, socket);
        assert!(inbox.batches.try_recv().is_err());
        assert!(matches!(inbox.recv().await, Err((FAILED, _))));
    }
}
