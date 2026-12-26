//! A watch pass sends before publishing attachments. Only an alarm consumes its archive
//! reads. The same pass after a commit hands those reads off to the alarm.

use gesta_core::{Address, Millis};

use super::earliest;
use crate::follow::{Follower, Followers, Standing};
use crate::watch::{Cursor, FAILED, Frame, Pass, Push, Socket};
use crate::{HostError, Object, SegmentRef, SqlConn};

const FETCH_RETRY: Millis = 1_000;

/// The platform may queue attachment writes for a separate simulator step. Losing the queue
/// then leaves the old cursor in place, never a cursor past an unsent frame.
pub trait Channel {
    type Error;

    fn send(&mut self, frames: Vec<Frame>) -> Result<(), Self::Error>;
    fn attach(&mut self, socket: Socket) -> Result<(), Self::Error>;
    fn close(&mut self, code: u16, reason: &str);
}

/// Apply one push, returning the only work that needs external I/O.
pub fn dispatch<C: Channel>(channel: &mut C, push: Push) -> Result<Option<SegmentRef>, C::Error> {
    match push {
        Push::Idle => {}
        Push::Close { code, reason } => channel.close(code, reason),
        Push::Fetch(segment) => return Ok(Some(segment)),
        Push::Send { frames, socket } => {
            if let Err(error) = channel.send(frames).and_then(|()| channel.attach(socket)) {
                channel.close(FAILED, "send failed");
                return Err(error);
            }
        }
    }
    Ok(None)
}

/// An outstanding read, bound to the attachment and generation that requested it.
pub struct Fetch {
    pub socket: Socket,
    pub segment: SegmentRef,
}

impl Fetch {
    /// Replan in the transaction that consumes the bytes. A push may have overtaken the
    /// fetch, the socket may have expired, or a rewrite may have replaced this generation.
    /// In all three cases use the fresh plan, never the old bytes.
    pub fn resume(
        &self,
        db: &dyn SqlConn,
        object: &Object,
        current: &Socket,
        bytes: Option<&[u8]>,
        now: Millis,
    ) -> Result<Pass, HostError> {
        let plan = object.watch_plan(db, std::slice::from_ref(current), now)?;
        if self.matches(current, &plan) {
            object.watch_segment(db, current, &self.segment, bytes)
        } else {
            Ok(plan)
        }
    }

    fn matches(&self, current: &Socket, plan: &Pass) -> bool {
        current == &self.socket
            && matches!(plan.pushes.first(), Some(Push::Fetch(segment)) if segment == &self.segment)
    }
}

/// Replay work left after the alarm. An unresolved fetch must not send a missing segment
/// into a tight loop, or delay another socket whose local page is ready.
#[derive(Default)]
pub struct Replay {
    again: bool,
    failed: bool,
}

impl Replay {
    pub fn new(again: bool) -> Self {
        Self { again, failed: false }
    }

    /// The alarm will service the initial fetches itself. Count only other incomplete pages.
    pub fn behind(pass: &Pass) -> bool {
        pass.again
            && pass.pushes.iter().any(|push| {
                matches!(push, Push::Send { socket, .. }
                if matches!(socket.cursor, Some(Cursor::Events(at)) if at < pass.point.version))
            })
    }

    /// Another page remains, or the budget ran out before all fetches could run.
    pub fn more(&mut self) {
        self.again = true;
    }

    pub fn failed(&mut self) {
        self.failed = true;
    }

    /// Combine replay with the *current* socket deadline, not a hint from before the fetch.
    pub fn next(&self, deadline: Option<Millis>, now: Millis) -> Option<Millis> {
        let replay = if self.again {
            Some(now)
        } else {
            self.failed.then(|| now.saturating_add(FETCH_RETRY))
        };
        earliest(deadline, replay)
    }
}

/// A caller waits only for changes through its own goal. Subscribe to send completion
/// before polling so a concurrent sender cannot finish between the check and the wait.
#[derive(Debug, PartialEq, Eq)]
pub enum Tell {
    ReadStanding,
    Wait,
    /// Arm the outstanding retry before acknowledging, even on a duplicate delivery.
    Finish(Option<Millis>),
}

pub fn tell(followers: &Followers, goal: u64, now: Millis) -> Tell {
    if followers.due_for(goal, now) {
        Tell::ReadStanding
    } else if followers.waiting(goal, now) {
        Tell::Wait
    } else {
        Tell::Finish(followers.retry_at())
    }
}

pub fn target(address: &Address, to: Follower) -> Address {
    match to {
        Follower::Root => address.viewed(),
        Follower::Relay(relay) => Address::relay(&address.name, relay, &address.key),
    }
}

/// A concurrent join counts until the socket is attached. Forgetting the standing while
/// that join is open could let its older answer replace a push that already arrived.
pub fn relay_sockets(held: &mut Option<Standing>, open: usize, opening: u64) -> u64 {
    let sockets = u64::try_from(open).unwrap_or(u64::MAX).saturating_add(opening);
    if sockets == 0 {
        *held = None;
    }
    sockets
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::follow::Sent;
    use crate::watch::{Mode, Point, SOCKET_VERSION};
    use crate::{Limits, Log};

    fn socket(at: u64) -> Socket {
        Socket {
            v: SOCKET_VERSION,
            mode: Mode::Events,
            cursor: Some(Cursor::Events(at)),
            deadline: 10_000,
            live: false,
            caught_up: None,
        }
    }

    fn segment() -> SegmentRef {
        SegmentRef {
            log: Log::Events,
            first: 1,
            last: 2,
            count: 2,
            key: "events.g1.jsonl".into(),
            sha256: "abc".into(),
            bytes: 40,
        }
    }

    fn archived() -> Pass {
        Pass {
            point: Point { rev: 1, version: 3, rewrites: 0 },
            pushes: vec![Push::Fetch(segment())],
            again: true,
            deadline: Some(10_000),
        }
    }

    #[test]
    fn overtaken_attachment_and_rewritten_generation_discard_fetched_bytes() {
        let fetch = Fetch { socket: socket(0), segment: segment() };
        let mut pass = archived();
        assert!(fetch.matches(&socket(0), &pass));
        assert!(!fetch.matches(&socket(1), &pass));
        pass.pushes = vec![Push::Fetch(SegmentRef { key: "events.g2.jsonl".into(), ..segment() })];
        assert!(!fetch.matches(&socket(0), &pass));
    }

    #[test]
    fn missing_segment_waits_but_never_postpones_expiry_or_another_page() {
        let mut pass = archived();
        let mut replay = Replay::new(Replay::behind(&pass));
        replay.failed();
        assert_eq!(replay.next(pass.deadline, 50), Some(1_050));
        assert_eq!(replay.next(Some(900), 50), Some(900));
        pass.pushes.push(Push::Send { frames: Vec::new(), socket: socket(2) });
        let mut replay = Replay::new(Replay::behind(&pass));
        replay.failed();
        assert_eq!(replay.next(pass.deadline, 50), Some(50));
    }

    struct Client {
        sent: bool,
        attached: bool,
        closed: Option<u16>,
        fail_send: bool,
    }

    impl Channel for Client {
        type Error = ();

        fn send(&mut self, frames: Vec<Frame>) -> Result<(), ()> {
            assert!(!self.attached);
            assert_eq!(frames, [Frame::Live { position: 3 }]);
            self.sent = !self.fail_send;
            self.sent.then_some(()).ok_or(())
        }

        fn attach(&mut self, _: Socket) -> Result<(), ()> {
            assert!(self.sent);
            self.attached = true;
            Err(())
        }

        fn close(&mut self, code: u16, _: &str) {
            self.closed = Some(code);
        }
    }

    #[test]
    fn send_before_attachment_and_close_on_either_failure() {
        for fail_send in [true, false] {
            let mut client = Client { sent: false, attached: false, closed: None, fail_send };
            let push = Push::Send {
                frames: vec![Frame::Live { position: 3 }],
                socket: Socket { live: true, ..socket(3) },
            };
            assert!(dispatch(&mut client, push).is_err());
            assert_eq!(client.attached, !fail_send);
            assert_eq!(client.closed, Some(FAILED));
        }
    }

    #[test]
    fn duplicate_delivery_waits_for_inflight_send_then_inherits_retry() {
        let mut followers = Followers::new([Follower::Relay(1)], 2_000);
        let standing = Standing {
            point: archived().point,
            state: gesta_core::Json::from(1),
            merging: false,
            at: 10,
        };
        let goal = followers.change();
        let send = followers.start(&standing, 10).pop().unwrap();
        assert_eq!(tell(&followers, goal, 11), Tell::Wait);
        let limits = Limits::default();
        followers.ended(send, &standing, Sent::Failed { retryable: true }, &limits, 12);
        let retry = 12 + limits.base_backoff;
        assert_eq!(tell(&followers, goal, 12), Tell::Finish(Some(retry)));
        assert_eq!(tell(&followers, goal, retry), Tell::ReadStanding);
    }
}
