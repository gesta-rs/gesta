//! Watches: sockets that follow a view key or an aggregate instance.
//!
//! A watch is in one of two [`Mode`]s. In state mode a socket receives the target's state after
//! each transaction that moves its [`Point`]. In events mode it receives the target's log (an
//! aggregate's events, a view key's inbox) past a position, archived segments included, then
//! [`Frame::Live`], then each entry as it commits. A socket's attachment, [`Socket`], holds its
//! [`Cursor`]: what it has received. A client sends its cursor back to resume.
//!
//! Platforms run a pass ([`crate::Object::watch_plan`]) after every transaction on an object
//! with sockets, once the transaction has committed: each socket gets at most one [`Push`].
//! A socket's attachment is written after its frames are sent, so a crash between the two
//! repeats them: frames are at least once, in cursor order, and clients drop every frame their
//! cursor [covers](Cursor::covers).

use std::fmt;
use std::str::FromStr;

use gesta_core::{Address, Aggregate, Json, Millis, View};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::DeserializeOwned};

use crate::archive::{HistoryEntry, SegmentRef};
use crate::{CodecError, DomainError, HostError, Token, Versioned};

/// A model's view keys and aggregate instances, as a client watches them. It sits beside
/// [`crate::Domain`]: a watch is a stream of [`Frame`]s, not a request and its answer.
#[allow(async_fn_in_trait)]
pub trait Watch {
    type Error: DomainError;
    type Watcher<'a>: Watcher<Error = Self::Error>
    where
        Self: 'a;

    /// Watch `target`, a view key or an aggregate instance, in `mode`, resuming after `cursor`
    /// (from the start without one). `after`, on a view's state watch only, waits for the key
    /// to apply what a consistency token lists, as a read after it does; the first frame says
    /// whether it caught up.
    async fn watch(
        &self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Self::Watcher<'_>, Self::Error>;
}

/// One watch, from a client's side. It drops every frame its cursor covers ([`Reader`]), and
/// opens the watch again from its cursor after a close in [`RECONNECT`].
#[allow(async_fn_in_trait)]
pub trait Watcher {
    type Error: DomainError;

    /// The next frame. `None` once the watch ended: closed with a code outside [`RECONNECT`].
    /// In memory, also when nothing is due and no frame came.
    async fn next(&mut self) -> Option<Result<Frame, Self::Error>>;

    /// The cursor of the last frame it returned: where a new watch resumes.
    fn cursor(&self) -> Option<Cursor>;
}

/// The typed watches, for every [`Watch`].
#[allow(async_fn_in_trait)]
pub trait WatchExt: Watch {
    /// Watch view key `V/key`'s state ([`WatcherExt::next_state`]).
    async fn watch_view<V: View>(&self, key: &str) -> Result<Self::Watcher<'_>, Self::Error> {
        self.watch(&Address::view(V::NAME, key), Mode::State, None, None).await
    }

    /// Watch aggregate `A/id`'s events from its first ([`WatcherExt::next_events`]).
    async fn watch_events<A: Aggregate>(&self, id: &str) -> Result<Self::Watcher<'_>, Self::Error> {
        self.watch(&Address::aggregate(A::NAME, id), Mode::Events, None, None).await
    }
}

impl<W: Watch> WatchExt for W {}

/// The typed frames, for every [`Watcher`].
#[allow(async_fn_in_trait)]
pub trait WatcherExt: Watcher {
    /// The next state frame's state, decoded as `T`; other frames are skipped. A frame without
    /// `caught_up` counts as caught up.
    async fn next_state<T: DeserializeOwned>(
        &mut self,
    ) -> Option<Result<Versioned<T>, Self::Error>> {
        loop {
            match self.next().await? {
                Ok(Frame::State { version, state, caught_up, .. }) => {
                    let decoded = serde_json::from_value(state)
                        .map_err(|e| CodecError::Decode(format!("watched state: {e}")).into());
                    let caught_up = caught_up.unwrap_or(true);
                    return Some(decoded.map(|state| Versioned { version, state, caught_up }));
                }
                Ok(Frame::Events { .. } | Frame::Live { .. }) => {}
                Err(error) => return Some(Err(error)),
            }
        }
    }

    /// The next events frame's events, each with its position, decoded as `A`'s through its
    /// upcasters ([`gesta_core::decode_stored`]); other frames are skipped.
    async fn next_events<A: Aggregate>(
        &mut self,
    ) -> Option<Result<Vec<(u64, A::Event)>, Self::Error>> {
        loop {
            match self.next().await? {
                Ok(Frame::Events { entries }) => {
                    let decoded = entries
                        .iter()
                        .map(|entry| {
                            let event = &entry.event;
                            gesta_core::decode_stored::<A>(&event.kind, event.rev, &event.payload)
                                .map(|decoded| (entry.position, decoded))
                                .map_err(|e| CodecError::Decode(e.to_string()).into())
                        })
                        .collect();
                    return Some(decoded);
                }
                Ok(Frame::State { .. } | Frame::Live { .. }) => {}
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

impl<W: Watcher> WatcherExt for W {}

/// Close code: the socket reached its maximum age ([`crate::Limits::watch_max_age`]). The client
/// reconnects through the Worker front, which checks its credentials again, with its cursor.
pub const REAUTHORIZE: u16 = 4001;
/// The reason sent with [`REAUTHORIZE`].
pub const REAUTHORIZE_REASON: &str = "reauthorize";
/// Close code: the client sent a frame other than [`PING`].
pub const UNSUPPORTED: u16 = 1003;
/// The reason sent with [`UNSUPPORTED`].
pub const UNSUPPORTED_REASON: &str = "a watch accepts only ping";
/// What a client sends to keep its socket open. The platform answers [`PONG`] without waking
/// the object (on Cloudflare, the runtime's auto-response).
pub const PING: &str = "ping";
/// The answer to [`PING`].
pub const PONG: &str = "pong";
/// Close code: the server went away (a restart).
pub const GOING_AWAY: u16 = 1001;
/// Close code a client reports for a socket dropped without a close frame: a lost network or
/// `wrangler dev`'s reload drops sockets so. A deploy on Cloudflare keeps hibernated sockets.
pub const LOST: u16 = 1006;
/// Close code: a send or the pass failed. The client reconnects with its cursor.
pub const FAILED: u16 = 1011;
/// The close codes after which a client opens its watch again, from its cursor: the maximum
/// age, a restart, a dropped socket and a failed push.
pub const RECONNECT: [u16; 4] = [REAUTHORIZE, GOING_AWAY, LOST, FAILED];
/// The format of [`Socket`].
pub const SOCKET_VERSION: u32 = 1;
/// The maximum ages a platform accepts for [`crate::Limits::watch_max_age`]: 1 s to 24 h.
pub const MAX_AGE_RANGE: std::ops::RangeInclusive<Millis> = 1_000..=86_400_000;

/// What a socket receives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// The target's state after each transaction that moves its point.
    State,
    /// The target's log past the cursor, then each entry as it commits.
    Events,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::State => "state",
            Mode::Events => "events",
        }
    }
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Mode {
    type Err = HostError;

    fn from_str(text: &str) -> Result<Self, HostError> {
        match text {
            "state" => Ok(Mode::State),
            "events" => Ok(Mode::Events),
            other => Err(HostError::BadWatch(format!("mode {other:?} is not state or events"))),
        }
    }
}

/// Where a target stands: its state's revision (`STATE_REV`, or a view's `REV`), its version
/// (an aggregate's last `seq`, the events a view key applied, which is its inbox's last id) and
/// how many rewrites of its history it has folded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Point {
    pub rev: u32,
    pub version: u64,
    #[serde(default)]
    pub rewrites: u64,
}

/// What a socket has received, and what a client sends back to resume:
/// `{rev}.{version}.{rewrites}` in state mode (a refold changes `rev` and keeps `version`; a
/// rewrite's swap changes `rewrites` and keeps both), a position in events mode. A state cursor
/// of two parts reads as `rewrites` 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Cursor {
    State { rev: u32, version: u64, rewrites: u64 },
    Events(u64),
}

impl Cursor {
    /// The mode this cursor resumes.
    pub fn mode(&self) -> Mode {
        match self {
            Cursor::State { .. } => Mode::State,
            Cursor::Events(_) => Mode::Events,
        }
    }

    /// Whether a frame at `frame` holds nothing this cursor has not: a repeat, to drop. A state
    /// frame is covered at the same revision, no newer version and no more rewrites; a frame of
    /// another revision never is, since a refold changes the revision either way (a rollback
    /// lowers it). An events frame is covered at or below the cursor's position.
    pub fn covers(&self, frame: &Cursor) -> bool {
        match (self, frame) {
            (
                Cursor::State { rev, version, rewrites },
                Cursor::State { rev: other, version: at, rewrites: folded },
            ) => rev == other && at <= version && folded <= rewrites,
            (Cursor::Events(position), Cursor::Events(at)) => at <= position,
            _ => false,
        }
    }
}

impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Cursor::State { rev, version, rewrites } => write!(f, "{rev}.{version}.{rewrites}"),
            Cursor::Events(position) => write!(f, "{position}"),
        }
    }
}

impl FromStr for Cursor {
    type Err = HostError;

    fn from_str(text: &str) -> Result<Self, HostError> {
        let bad = || {
            HostError::BadWatch(format!(
                "cursor {text:?} is not REV.VERSION.REWRITES, REV.VERSION or POSITION"
            ))
        };
        let parts: Vec<&str> = text.split('.').collect();
        let number = |part: &str| part.parse::<u64>().map_err(|_| bad());
        match parts.as_slice() {
            [position] => number(position).map(Cursor::Events),
            [rev, version] | [rev, version, _] => Ok(Cursor::State {
                rev: rev.parse().map_err(|_| bad())?,
                version: number(version)?,
                rewrites: match parts.get(2) {
                    Some(rewrites) => number(rewrites)?,
                    None => 0,
                },
            }),
            _ => Err(bad()),
        }
    }
}

impl Serialize for Cursor {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Cursor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// One message to a watcher: a WebSocket text frame, as JSON tagged by `type`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Frame {
    /// The target's state at `rev.version`, with `rewrites` rewrites of its history folded.
    /// `merging`: a view key still merging a backfill's history, so `state` is a prefix.
    /// `caught_up`: in the first frame of a watch opened after a consistency token, whether the
    /// key had applied what the token says it was sent.
    State {
        rev: u32,
        version: u64,
        #[serde(default)]
        rewrites: u64,
        state: Json,
        #[serde(default)]
        merging: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caught_up: Option<bool>,
    },
    /// Log entries past the socket's cursor, oldest first, as stored (not upcast).
    Events { entries: Vec<HistoryEntry> },
    /// The socket's cursor reached the end of the log: entries now arrive as they commit.
    Live { position: u64 },
}

impl Frame {
    /// The cursor of a watcher that has received this frame.
    pub fn cursor(&self) -> Option<Cursor> {
        match self {
            Frame::State { rev, version, rewrites, .. } => {
                Some(Cursor::State { rev: *rev, version: *version, rewrites: *rewrites })
            }
            Frame::Events { entries } => entries.last().map(|entry| Cursor::Events(entry.position)),
            Frame::Live { position } => Some(Cursor::Events(*position)),
        }
    }
}

/// A client's end of a watch: what it has received, and which frames are repeats. Frames are
/// at least once, so every client reads them through one ([`Reader::keep`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reader {
    cursor: Option<Cursor>,
    /// The position of the last [`Frame::Live`] it kept.
    live_at: Option<u64>,
}

impl Reader {
    /// A reader that has received what `cursor` says.
    pub fn new(cursor: Option<Cursor>) -> Self {
        Self { cursor, live_at: None }
    }

    /// What it has received: send it back to resume.
    pub fn cursor(&self) -> Option<Cursor> {
        self.cursor
    }

    /// `frame` if it holds anything the reader has not, trimmed to what is new; `None` for a
    /// repeat. A state frame its cursor [covers](Cursor::covers) is a repeat, unless it says
    /// whether the key caught up (the first frame of a watch after a token). An events frame
    /// keeps the entries past the cursor. A [`Frame::Live`] is a repeat at the position of the
    /// last one kept.
    pub fn keep(&mut self, frame: Frame) -> Option<Frame> {
        let frame = match frame {
            Frame::State { caught_up: None, .. }
                if self.cursor.zip(frame.cursor()).is_some_and(|(at, new)| at.covers(&new)) =>
            {
                return None;
            }
            Frame::Events { entries } => {
                let after = match self.cursor {
                    Some(Cursor::Events(at)) => at,
                    _ => 0,
                };
                let entries: Vec<HistoryEntry> =
                    entries.into_iter().filter(|entry| entry.position > after).collect();
                if entries.is_empty() {
                    return None;
                }
                Frame::Events { entries }
            }
            Frame::Live { position } if self.live_at == Some(position) => return None,
            Frame::Live { position } => {
                self.live_at = Some(position);
                frame
            }
            frame => frame,
        };
        if let Some(cursor) = frame.cursor() {
            self.cursor = Some(cursor);
        }
        Some(frame)
    }
}

/// A socket's attachment: what it receives, what it has, and when it must reauthorize. Small
/// (a platform's attachments are 16 KiB at most) and kept by the platform, not in SQLite: a
/// watch writes no rows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Socket {
    /// [`SOCKET_VERSION`].
    pub v: u32,
    pub mode: Mode,
    /// In state mode, `None` until the first frame; in events mode, always a position.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Cursor>,
    /// When it closes with [`REAUTHORIZE`].
    pub deadline: Millis,
    /// Events mode: [`Frame::Live`] was sent.
    #[serde(default, skip_serializing_if = "is_false")]
    pub live: bool,
    /// A watch opened after a token, until its first frame: whether the key caught up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caught_up: Option<bool>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl Socket {
    /// The attachment as the platform keeps it.
    pub fn encode(&self) -> Result<String, HostError> {
        serde_json::to_string(self).map_err(HostError::corrupt)
    }

    /// An attachment the platform kept. A newer format is refused.
    pub fn decode(text: &str) -> Result<Socket, HostError> {
        let socket: Socket = serde_json::from_str(text).map_err(HostError::corrupt)?;
        if socket.v > SOCKET_VERSION {
            return Err(HostError::corrupt(format!("socket format {} is too new", socket.v)));
        }
        Ok(socket)
    }
}

/// What one socket is due ([`crate::Object::watch_plan`]).
#[derive(Debug, Clone, PartialEq)]
pub enum Push {
    /// Nothing.
    Idle,
    /// Send `frames` in order, then keep `socket` as its attachment.
    Send { frames: Vec<Frame>, socket: Socket },
    /// Its next entries are archived: fetch the segment between transactions, then
    /// [`crate::Object::watch_segment`].
    Fetch(SegmentRef),
    /// Close it with `code` and `reason`.
    Close { code: u16, reason: &'static str },
}

/// A pass over an object's sockets: one push each, in the order given.
#[derive(Debug, Clone, PartialEq)]
pub struct Pass {
    /// Where the target stands.
    pub point: Point,
    pub pushes: Vec<Push>,
    /// Some socket is still behind after its push (a page left, a segment to fetch): run
    /// another pass now, from the alarm.
    pub again: bool,
    /// The earliest deadline of the sockets left open: arm the alarm for it.
    pub deadline: Option<Millis>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursors_read_and_print_as_rev_dot_version_or_a_position() {
        let at = |rev, version, rewrites| Cursor::State { rev, version, rewrites };
        assert_eq!("2.41.3".parse::<Cursor>().unwrap(), at(2, 41, 3));
        assert_eq!("2.41".parse::<Cursor>().unwrap(), at(2, 41, 0), "two parts: no rewrites");
        assert_eq!("41".parse::<Cursor>().unwrap(), Cursor::Events(41));
        assert_eq!(at(2, 41, 3).to_string(), "2.41.3");
        assert_eq!(Cursor::Events(0).to_string(), "0");
        for bad in ["", "x", "2.", ".41", "1.2.3.4", "1.2.", "1..3", "-1", "2.-1", "2.1.-1"] {
            assert_eq!(bad.parse::<Cursor>().map_err(|e| e.status()), Err(400), "{bad:?}");
        }
        assert_eq!(serde_json::to_string(&Cursor::Events(7)).unwrap(), "\"7\"");
        let back: Cursor = serde_json::from_str("\"3.9\"").unwrap();
        assert_eq!(back, at(3, 9, 0));
    }

    #[test]
    fn a_cursor_covers_repeats_and_never_another_revision() {
        let state = |rev, version, rewrites| Cursor::State { rev, version, rewrites };
        let at = state(2, 41, 1);
        assert!(at.covers(&state(2, 41, 1)));
        assert!(at.covers(&state(2, 40, 1)));
        assert!(at.covers(&state(2, 41, 0)));
        assert!(!at.covers(&state(2, 42, 1)));
        // A rewrite's swap is news at the same version.
        assert!(!at.covers(&state(2, 41, 2)));
        // A refold, forwards or (after a rollback) backwards, is news at any version.
        assert!(!at.covers(&state(3, 41, 1)));
        assert!(!at.covers(&state(1, 41, 1)));
        assert!(Cursor::Events(9).covers(&Cursor::Events(9)));
        assert!(!Cursor::Events(9).covers(&Cursor::Events(10)));
        assert!(!Cursor::Events(9).covers(&state(1, 1, 0)));
    }

    #[test]
    fn frames_are_json_tagged_by_type() {
        let state = Frame::State {
            rev: 2,
            version: 41,
            rewrites: 1,
            state: serde_json::json!({ "balance": 25 }),
            merging: false,
            caught_up: None,
        };
        assert_eq!(
            serde_json::to_value(&state).unwrap(),
            serde_json::json!({
                "type": "state", "rev": 2, "version": 41, "rewrites": 1,
                "state": { "balance": 25 }, "merging": false,
            })
        );
        // A frame from a server that predates rewrites reads as none folded.
        let older: Frame = serde_json::from_value(serde_json::json!({
            "type": "state", "rev": 2, "version": 41, "state": null, "merging": false,
        }))
        .unwrap();
        assert_eq!(older.cursor(), Some(Cursor::State { rev: 2, version: 41, rewrites: 0 }));
        let live = Frame::Live { position: 41 };
        assert_eq!(
            serde_json::to_value(&live).unwrap(),
            serde_json::json!({ "type": "live", "position": 41 })
        );
        assert_eq!(live.cursor(), Some(Cursor::Events(41)));
        assert_eq!(state.cursor(), Some(Cursor::State { rev: 2, version: 41, rewrites: 1 }));
        assert_eq!(Frame::Events { entries: Vec::new() }.cursor(), None);
    }

    fn entry(position: u64) -> HistoryEntry {
        HistoryEntry {
            position,
            source: gesta_core::StreamId::new("Pot", "a"),
            event: gesta_core::StoredEvent {
                seq: position,
                kind: "In".into(),
                rev: 1,
                payload: serde_json::json!({ "n": 1 }),
                meta: gesta_core::EventMeta {
                    command_id: format!("c-{position}"),
                    correlation_id: format!("c-{position}"),
                    at: position,
                    hlc: 0,
                    decision: None,
                },
            },
        }
    }

    fn state(rev: u32, version: u64, caught_up: Option<bool>) -> Frame {
        Frame::State { rev, version, rewrites: 0, state: Json::Null, merging: false, caught_up }
    }

    #[test]
    fn a_reader_drops_repeats_and_keeps_what_is_new() {
        let mut reader = Reader::new(Some(Cursor::State { rev: 1, version: 2, rewrites: 0 }));
        assert_eq!(reader.keep(state(1, 2, None)), None);
        assert_eq!(reader.keep(state(1, 1, None)), None);
        assert!(reader.keep(state(1, 2, Some(true))).is_some(), "a caught_up frame is news");
        assert!(reader.keep(state(1, 3, None)).is_some());
        assert!(reader.keep(state(2, 3, None)).is_some(), "a new revision is news");
        assert_eq!(reader.cursor(), Some(Cursor::State { rev: 2, version: 3, rewrites: 0 }));

        let mut reader = Reader::new(Some(Cursor::Events(2)));
        let kept = reader.keep(Frame::Events { entries: (1..=4).map(entry).collect() });
        assert_eq!(kept, Some(Frame::Events { entries: vec![entry(3), entry(4)] }));
        assert_eq!(reader.keep(Frame::Events { entries: vec![entry(4)] }), None);
        assert_eq!(reader.keep(Frame::Live { position: 4 }), Some(Frame::Live { position: 4 }));
        assert_eq!(reader.keep(Frame::Live { position: 4 }), None);
        assert_eq!(reader.cursor(), Some(Cursor::Events(4)));
    }

    #[test]
    fn an_attachment_round_trips_and_a_newer_format_is_refused() {
        let socket = Socket {
            v: SOCKET_VERSION,
            mode: Mode::Events,
            cursor: Some(Cursor::Events(3)),
            deadline: 1_000,
            live: true,
            caught_up: None,
        };
        let text = socket.encode().unwrap();
        assert_eq!(text, r#"{"v":1,"mode":"events","cursor":"3","deadline":1000,"live":true}"#);
        assert_eq!(Socket::decode(&text).unwrap(), socket);
        let newer = text.replace(r#""v":1"#, r#""v":2"#);
        assert!(Socket::decode(&newer).is_err());
        assert_eq!("events".parse::<Mode>().unwrap(), Mode::Events);
        assert_eq!("watch".parse::<Mode>().map_err(|e| e.status()), Err(400));
    }
}
