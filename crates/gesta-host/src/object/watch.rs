//! Watches ([`crate::watch`]): what each socket on a view key or aggregate instance is due.
//!
//! Platforms call [`Object::watch_open`] in the transaction that accepts a socket,
//! [`Object::watch_plan`] after every transaction on an object with sockets, and
//! [`Object::watch_segment`] once a segment a socket needs is fetched. Planning reads and never
//! writes: the sockets' state is their attachments, which the platform keeps.

use std::collections::BTreeMap;

use gesta_core::{Json, Millis, ObjectKind};

use super::{HistoryPage, Meta, Object};
use crate::archive::{HistoryEntry, SegmentRef};
use crate::watch::{
    Cursor, Frame, Mode, Pass, Point, Push, REAUTHORIZE, REAUTHORIZE_REASON, SOCKET_VERSION, Socket,
};
use crate::{HostError, SqlConn};

impl Object {
    /// Whether this object can be watched: a view key, or a relay of one, or an aggregate
    /// instance.
    pub fn watchable(&self) -> bool {
        matches!(self.address.kind, ObjectKind::View | ObjectKind::Relay | ObjectKind::Aggregate)
    }

    /// Where this target stands. A target never written stands at version 0 under the code's
    /// revision, and reading it creates no storage.
    pub fn watch_point(&self, conn: &dyn SqlConn) -> Result<Point, HostError> {
        self.guard(|| Ok(self.watch_meta(conn)?.0))
    }

    /// Open a watch: check the target, the mode, the cursor and the count of sockets the object
    /// holds (`sockets`), and return the new socket's attachment. Run it in a transaction, as a
    /// read: a stale state refolds inline, or the watch is refused with
    /// [`HostError::Refolding`] while a staged refold runs. `caught_up` is set for a watch
    /// opened after a consistency token, which only a view's state watch may be; its first
    /// frame then says whether the key caught up.
    pub fn watch_open(
        &self,
        conn: &dyn SqlConn,
        mode: Mode,
        cursor: Option<Cursor>,
        caught_up: Option<bool>,
        sockets: usize,
        now: Millis,
    ) -> Result<Socket, HostError> {
        self.guard(|| {
            self.watch_check(mode, cursor, caught_up.is_some())?;
            if sockets >= self.limits.watch_max_sockets {
                let limit = self.limits.watch_max_sockets;
                return Err(HostError::TooManyWatchers { object: self.name.clone(), limit });
            }
            self.read(conn)?;
            let (point, _) = self.watch_meta(conn)?;
            let cursor = match (mode, cursor) {
                (Mode::Events, Some(Cursor::Events(at))) if at > point.version => {
                    let bad = format!("cursor {at} is past the end of the log ({})", point.version);
                    return Err(HostError::BadWatch(bad));
                }
                (Mode::Events, None) => Some(Cursor::Events(0)),
                (_, cursor) => cursor,
            };
            Ok(Socket {
                v: SOCKET_VERSION,
                mode,
                cursor,
                deadline: now.saturating_add(self.limits.watch_max_age),
                live: false,
                caught_up,
            })
        })
    }

    /// Check a watch's request before anything waits on it: a view key or aggregate instance,
    /// a cursor of the watch's mode, and a token (`after`) only on a view's state watch.
    /// [`Object::watch_open`] checks the same.
    pub fn watch_check(
        &self,
        mode: Mode,
        cursor: Option<Cursor>,
        after: bool,
    ) -> Result<(), HostError> {
        self.check_watchable()?;
        // A split view's key holds no inbox, and a relay carries states only.
        if mode == Mode::Events
            && (self.root_of().is_some() || self.address.kind == ObjectKind::Relay)
        {
            return Err(HostError::NotWatchable(format!("{}'s events", self.name)));
        }
        if let Some(cursor) = cursor
            && cursor.mode() != mode
        {
            let bad = format!("a {mode} watch cannot resume from cursor {cursor}");
            return Err(HostError::BadWatch(bad));
        }
        let view = matches!(self.address.kind, ObjectKind::View | ObjectKind::Relay);
        if after && !(view && mode == Mode::State) {
            let bad = "a watch waits for a token only as a view's state watch".to_string();
            return Err(HostError::BadWatch(bad));
        }
        Ok(())
    }

    /// What each of `sockets` is due now, in order: at most one [`Push`] each. Sockets whose
    /// deadline falls within a tenth of [`crate::Limits::watch_max_age`] of the earliest, once
    /// that one is due, close together, so an object wakes about ten times per maximum age to
    /// close sockets, however many it holds. Reads only.
    pub fn watch_plan(
        &self,
        conn: &dyn SqlConn,
        sockets: &[Socket],
        now: Millis,
    ) -> Result<Pass, HostError> {
        self.guard(|| {
            let (point, meta) = self.watch_meta(conn)?;
            let close_before = closing_before(sockets, self.limits.watch_max_age, now);
            let mut state = None;
            let mut pages = BTreeMap::new();
            let mut pass = Pass { point, pushes: Vec::new(), again: false, deadline: None };
            for socket in sockets {
                if socket.deadline <= close_before {
                    let reason = REAUTHORIZE_REASON;
                    pass.pushes.push(Push::Close { code: REAUTHORIZE, reason });
                    continue;
                }
                pass.deadline = Some(pass.deadline.unwrap_or(Millis::MAX).min(socket.deadline));
                let push = match socket.mode {
                    Mode::State => {
                        self.state_push(conn, socket, point, meta.as_ref(), &mut state)?
                    }
                    Mode::Events => {
                        let (push, behind) = self.events_push(conn, socket, point, &mut pages)?;
                        pass.again |= behind;
                        push
                    }
                };
                pass.pushes.push(push);
            }
            Ok(pass)
        })
    }

    /// What `socket` is due from the archived `segment` its plan asked for
    /// ([`Push::Fetch`]), once the platform fetched it: `bytes` is `None` if the archive does
    /// not hold it, an error the platform retries, since history is never skipped.
    pub fn watch_segment(
        &self,
        conn: &dyn SqlConn,
        socket: &Socket,
        segment: &SegmentRef,
        bytes: Option<&[u8]>,
    ) -> Result<Pass, HostError> {
        self.guard(|| {
            let (point, _) = self.watch_meta(conn)?;
            let at = events_position(socket);
            let entries = self.read_segment(segment, bytes, at, self.limits.watch_page_rows)?;
            let entries = self.trim_page(entries)?;
            if entries.first().is_some_and(|entry| entry.position != at.saturating_add(1)) {
                let gap = format!("segment {} has no entry {}", segment.key, at.saturating_add(1));
                return Err(HostError::corrupt(gap));
            }
            let (push, again) = events_send(socket, point, entries);
            Ok(Pass { point, pushes: vec![push], again, deadline: Some(socket.deadline) })
        })
    }

    fn check_watchable(&self) -> Result<(), HostError> {
        if self.watchable() { Ok(()) } else { Err(HostError::NotWatchable(self.name.clone())) }
    }

    /// The target's point, and its stored meta if it was ever written.
    fn watch_meta(&self, conn: &dyn SqlConn) -> Result<(Point, Option<Meta>), HostError> {
        self.check_watchable()?;
        self.point(conn)
    }

    /// Where this object stands, and its stored meta if it was ever written.
    pub(super) fn point(&self, conn: &dyn SqlConn) -> Result<(Point, Option<Meta>), HostError> {
        if !self.exists(conn)? {
            return Ok((Point { rev: self.state_rev()?, version: 0, rewrites: 0 }, None));
        }
        self.prepare(conn)?;
        let meta = self.load(conn)?;
        let point =
            Point { rev: meta.state_rev, version: meta.version, rewrites: self.rewrites(conn)? };
        Ok((point, Some(meta)))
    }

    fn state_push(
        &self,
        conn: &dyn SqlConn,
        socket: &Socket,
        point: Point,
        meta: Option<&Meta>,
        current: &mut Option<Option<(Json, bool)>>,
    ) -> Result<Push, HostError> {
        let at = Cursor::State { rev: point.rev, version: point.version, rewrites: point.rewrites };
        if socket.cursor == Some(at) && socket.caught_up.is_none() {
            return Ok(Push::Idle);
        }
        if current.is_none() {
            *current = Some(self.watch_state(conn, point, meta)?);
        }
        // While a staged refold runs, the stored state is the old revision's: its swap is a
        // transaction, and the pass after it pushes the new state.
        let Some(Some((state, merging))) = current.as_ref() else { return Ok(Push::Idle) };
        Ok(state_push(socket, point, state, *merging))
    }

    /// The state to push at `point`, and whether the key is merging; `None` while the stored
    /// state is another revision's.
    fn watch_state(
        &self,
        conn: &dyn SqlConn,
        point: Point,
        meta: Option<&Meta>,
    ) -> Result<Option<(Json, bool)>, HostError> {
        if point.rev != self.state_rev()? {
            return Ok(None);
        }
        match meta {
            None => Ok(Some((self.initial_state()?, false))),
            Some(meta) => Ok(Some((meta.state.clone(), self.merging(conn)?))),
        }
    }

    fn events_push(
        &self,
        conn: &dyn SqlConn,
        socket: &Socket,
        point: Point,
        pages: &mut BTreeMap<u64, HistoryPage>,
    ) -> Result<(Push, bool), HostError> {
        let at = events_position(socket);
        if at >= point.version {
            if socket.live {
                return Ok((Push::Idle, false));
            }
            let socket = Socket { cursor: Some(Cursor::Events(at)), live: true, ..socket.clone() };
            return Ok((Push::Send { frames: vec![Frame::Live { position: at }], socket }, false));
        }
        // Sockets at the same position share a page.
        let page = match pages.get(&at) {
            Some(page) => page.clone(),
            None => {
                let page = match self.history_page(conn, at, self.limits.watch_page_rows)? {
                    HistoryPage::Local(entries) => HistoryPage::Local(self.trim_page(entries)?),
                    archived => archived,
                };
                pages.insert(at, page.clone());
                page
            }
        };
        match page {
            HistoryPage::Archived(segment) => Ok((Push::Fetch(segment), true)),
            HistoryPage::Local(entries) => Ok(events_send(socket, point, entries)),
        }
    }

    /// `entries` cut to [`crate::Limits::watch_page_bytes`] past the first.
    fn trim_page(&self, entries: Vec<HistoryEntry>) -> Result<Vec<HistoryEntry>, HostError> {
        let mut bytes = 0usize;
        let mut kept = Vec::new();
        for entry in entries {
            let size = serde_json::to_string(&entry).map_err(HostError::corrupt)?.len();
            bytes = bytes.saturating_add(size);
            if !kept.is_empty() && bytes > self.limits.watch_page_bytes {
                break;
            }
            kept.push(entry);
        }
        Ok(kept)
    }
}

/// The deadline up to which a pass closes `sockets` that live `max_age`: once the earliest is
/// due, those within a tenth of the age of it close with it.
pub(super) fn closing_before(sockets: &[Socket], max_age: Millis, now: Millis) -> Millis {
    match sockets.iter().map(|socket| socket.deadline).min() {
        Some(earliest) if earliest <= now => earliest.saturating_add(max_age / 10),
        _ => now,
    }
}

/// `state`, at `point`, for `socket`.
pub(super) fn state_push(socket: &Socket, point: Point, state: &Json, merging: bool) -> Push {
    let Point { rev, version, rewrites } = point;
    let caught_up = socket.caught_up;
    let frame = Frame::State { rev, version, rewrites, state: state.clone(), merging, caught_up };
    let cursor = Some(Cursor::State { rev, version, rewrites });
    let socket = Socket { cursor, caught_up: None, ..socket.clone() };
    Push::Send { frames: vec![frame], socket }
}

/// An events socket's position (0 before anything).
fn events_position(socket: &Socket) -> u64 {
    match socket.cursor {
        Some(Cursor::Events(at)) => at,
        _ => 0,
    }
}

/// A page of `entries` for `socket`, then [`Frame::Live`] if it reaches the end of the log for
/// the first time; and whether the socket is still behind.
fn events_send(socket: &Socket, point: Point, entries: Vec<HistoryEntry>) -> (Push, bool) {
    let Some(last) = entries.last().map(|entry| entry.position) else {
        return (Push::Idle, false);
    };
    let behind = last < point.version;
    let mut frames = vec![Frame::Events { entries }];
    let mut socket = Socket { cursor: Some(Cursor::Events(last)), ..socket.clone() };
    if !behind && !socket.live {
        frames.push(Frame::Live { position: last });
        socket.live = true;
    }
    (Push::Send { frames, socket }, behind)
}
