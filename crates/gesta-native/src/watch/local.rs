use gesta_core::Address;
use gesta_host::watch::{
    self, Cursor, Frame, LOST, Mode, PING, PONG, RECONNECT, Reader, UNSUPPORTED,
    UNSUPPORTED_REASON, Watch,
};
use gesta_host::{HostError, Token};

use super::{
    Subscription,
    channel::{Batch, Closed},
};
use crate::{Native, failure};

/// A local watch. The client cursor advances only when the caller receives a frame,
/// independently of how many pages the server has already queued.
pub struct Watcher {
    host: Native,
    target: Address,
    mode: Mode,
    reader: Reader,
    subscription: Option<Subscription>,
    pending: Option<Batch>,
    closed: Option<Closed>,
}

impl Watch for Native {
    type Error = HostError;
    type Watcher<'a> = Watcher;

    async fn watch(
        &self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Watcher, HostError> {
        let subscription = self.open_watch(target, mode, cursor, after).await?;
        Ok(Watcher {
            host: self.clone(),
            target: target.clone(),
            mode,
            reader: Reader::new(cursor),
            subscription: Some(subscription),
            pending: None,
            closed: None,
        })
    }
}

impl Watcher {
    fn close(&mut self, closed: Closed) {
        if let Some(mut subscription) = self.subscription.take() {
            subscription.reason = gesta_host::observe::CloseReason::watch(closed.0);
        }
        self.pending = None;
        self.closed = Some(closed);
    }

    /// The last socket close, including one followed by a successful reconnect.
    pub fn closed(&self) -> Option<(u16, &str)> {
        self.closed.as_ref().map(|(code, reason)| (*code, reason.as_str()))
    }

    /// Send a text message as a WebSocket client would.
    pub fn message(&mut self, text: &str) -> Option<String> {
        self.subscription.as_ref()?;
        if text == PING {
            return Some(PONG.to_owned());
        }
        self.close((UNSUPPORTED, UNSUPPORTED_REASON.to_owned()));
        None
    }

    /// Drop the socket and every unread frame without moving the client cursor.
    pub fn disconnect(&mut self) {
        if self.subscription.is_some() {
            self.close((LOST, String::new()));
        }
    }

    /// Resume from the last received cursor. Only the initial socket waits for a token.
    pub async fn reconnect(&mut self) -> Result<(), HostError> {
        self.disconnect();
        let sub = self.host.open_watch(&self.target, self.mode, self.reader.cursor(), None).await?;
        self.subscription = Some(sub);
        Ok(())
    }
}

impl watch::Watcher for Watcher {
    type Error = HostError;

    async fn next(&mut self) -> Option<Result<Frame, HostError>> {
        let mut retries = 0;
        loop {
            if let Some(batch) = &mut self.pending {
                let frame = batch.frames.find_map(|frame| self.reader.keep(frame));
                if batch.frames.len() == 0 {
                    self.pending = None;
                }
                if let Some(frame) = frame {
                    return Some(Ok(frame));
                }
            }
            if let Some(sub) = &mut self.subscription {
                match sub.inbox.recv().await {
                    Ok(batch) => self.pending = Some(batch),
                    Err(closed) => self.close(closed),
                }
                continue;
            }
            if !RECONNECT.contains(&self.closed.as_ref()?.0) {
                return None;
            }
            // Bound consecutive failures before any frame, e.g. a saturated stage queue.
            if retries == 3 {
                return Some(Err(failure("watch repeatedly disconnected")));
            }
            retries += 1;
            if let Err(error) = self.reconnect().await {
                return Some(Err(error));
            }
        }
    }

    fn cursor(&self) -> Option<Cursor> {
        self.reader.cursor()
    }
}
