//! Watches in memory: the sockets an object holds, the push pass after each of its
//! transactions, and the alarm's watch step, as the Cloudflare host runs them. A socket's
//! attachment is written after its frames are sent, each a step of the alarm's watch step, so a
//! crash between the two repeats frames, which the watcher drops.

use std::collections::{BTreeMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};

use gesta_core::{Address, Millis, ObjectKind};
use gesta_host::watch::{
    self as host_watch, Cursor, FAILED, Frame, LOST, Mode, PING, PONG, Pass, Push, RECONNECT,
    Reader, Socket, UNSUPPORTED, UNSUPPORTED_REASON,
};
use gesta_host::{
    Applied, Archive, HistoryEntry, HostError, Object, SegmentRef, Token, panic_message,
    projections,
};

use super::{Inner, MAX_ALARMS, Memory, MemoryError, Slot};
use crate::SqliteConn;

/// How long the alarm waits before fetching a segment again after a failed read.
const FETCH_RETRY: Millis = 1_000;

/// A socket an object holds: its attachment, the frames sent and not yet read, and how it
/// closed.
pub(super) struct Sock {
    id: u64,
    socket: Socket,
    sent: VecDeque<Frame>,
    closed: Option<(u16, String)>,
}

/// What a pass sent: the attachments to write next, and the segments sockets wait on.
pub(super) struct Sent {
    attach: Vec<(u64, Socket)>,
    fetches: Vec<(u64, SegmentRef)>,
}

impl Slot {
    /// Whether the object holds a socket that is open.
    pub(super) fn watched(&self) -> bool {
        self.open_sockets() > 0
    }

    pub(super) fn open_sockets(&self) -> usize {
        self.sockets.iter().filter(|sock| sock.closed.is_none()).count()
    }

    /// Record the state at the object's point, while it is watched ([`Memory::state_at`]): what
    /// a read would answer, and the point after that read. A read of a view the build must
    /// refold refolds it inline, so the point is read second, and the oracle's read is rolled
    /// back: it records the new revision without refolding the key before a request would.
    pub(super) fn record_point(&mut self) {
        if self.object.address().kind == ObjectKind::Relay || !(self.watched() || self.relayed()) {
            return;
        }
        let read = self.peek(|db, object| {
            let snapshot = object.read(db)?;
            Ok((object.watch_point(db)?, snapshot))
        });
        if let Ok((point, snapshot)) = read {
            self.points.insert((point.rev, snapshot.version), snapshot.state);
        }
    }

    /// `f` in a transaction that is always rolled back: an observer's read, which must not
    /// change what it observes.
    fn peek<T>(
        &mut self,
        f: impl FnOnce(&SqliteConn, &Object) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        self.db.begin()?;
        let result = catch_unwind(AssertUnwindSafe(|| f(&self.db, &self.object)))
            .unwrap_or_else(|panic| Err(HostError::Panicked(panic_message(panic.as_ref()))));
        let _ = self.db.rollback();
        // Nothing it wrote stayed, a heal included: the object must not think otherwise.
        self.object.rolled_back(&HostError::Corrupt("an observer's read is rolled back".into()));
        result
    }

    /// Drop every socket's connection, as a build that no longer hosts the object does.
    pub(super) fn drop_connections(&mut self) {
        for sock in &mut self.sockets {
            sock.closed.get_or_insert_with(|| (LOST, String::new()));
        }
    }

    /// A pass, its frames sent and its attachments written at once, after a transaction.
    pub(super) fn push_watches(&mut self) {
        if self.watched() {
            let sent = self.send_watches();
            self.attach(sent.attach);
        } else {
            self.watch_at = None;
        }
    }

    /// The pass: plan, then send each socket its frames (or close it). The attachments are
    /// returned, to be written by [`Slot::attach`]; a socket whose plan failed closes with
    /// [`FAILED`].
    pub(super) fn send_watches(&mut self) -> Sent {
        let mut sent = Sent { attach: Vec::new(), fetches: Vec::new() };
        let open: Vec<(u64, Socket)> = self
            .sockets
            .iter()
            .filter(|sock| sock.closed.is_none())
            .map(|sock| (sock.id, sock.socket.clone()))
            .collect();
        if open.is_empty() {
            return sent;
        }
        let sockets: Vec<Socket> = open.iter().map(|(_, socket)| socket.clone()).collect();
        let now = self.wall;
        let relay = self.object.address().kind == ObjectKind::Relay;
        let planned = match relay {
            true => Ok(self.object.relay_plan(self.following.held.as_ref(), &sockets, now)),
            false => self.read(|db, object| object.watch_plan(db, &sockets, now)),
        };
        match planned {
            Ok(pass) => {
                for ((id, _), push) in open.iter().zip(pass.pushes.iter().cloned()) {
                    self.send(*id, push, &mut sent);
                }
                self.watch_at = None;
                self.arm_watch(&pass);
            }
            Err(error) => {
                for (id, _) in &open {
                    self.close(*id, FAILED, &error.to_string());
                }
                self.watch_at = None;
            }
        }
        sent
    }

    /// Write the attachments a pass returned.
    pub(super) fn attach(&mut self, attach: Vec<(u64, Socket)>) {
        for (id, socket) in attach {
            if let Some(sock) = self.sockets.iter_mut().find(|sock| sock.id == id) {
                sock.socket = socket;
            }
        }
    }

    /// Send socket `id` a page of `segment`, fetched (`bytes`), returning its attachment to
    /// write next; `None` if the page could not be read from it, to fetch again later.
    pub(super) fn send_segment(
        &mut self,
        id: u64,
        segment: &SegmentRef,
        bytes: &[u8],
    ) -> Option<Sent> {
        let mut sent = Sent { attach: Vec::new(), fetches: Vec::new() };
        let Some(sock) = self.sockets.iter().find(|sock| sock.id == id && sock.closed.is_none())
        else {
            return Some(sent);
        };
        let socket = sock.socket.clone();
        let pass =
            self.read(|db, object| object.watch_segment(db, &socket, segment, Some(bytes))).ok()?;
        for push in pass.pushes.iter().cloned() {
            self.send(id, push, &mut sent);
        }
        self.arm_watch(&pass);
        Some(sent)
    }

    fn send(&mut self, id: u64, push: Push, sent: &mut Sent) {
        let Some(sock) = self.sockets.iter_mut().find(|sock| sock.id == id) else { return };
        match push {
            Push::Idle => {}
            Push::Send { frames, socket } => {
                sock.sent.extend(frames);
                sent.attach.push((id, socket));
            }
            Push::Fetch(segment) => sent.fetches.push((id, segment)),
            Push::Close { code, reason } => sock.closed = Some((code, reason.to_string())),
        }
    }

    fn close(&mut self, id: u64, code: u16, reason: &str) {
        if let Some(sock) = self.sockets.iter_mut().find(|sock| sock.id == id) {
            sock.closed = Some((code, reason.to_string()));
        }
    }

    /// Arm the watch step, and the alarm, for what `pass` left: now if a socket is behind,
    /// else the earliest deadline, unless either is due sooner.
    fn arm_watch(&mut self, pass: &Pass) {
        let at = if pass.again { Some(self.wall) } else { pass.deadline };
        if let Some(at) = at {
            self.watch_at = Some(self.watch_at.map_or(at, |due| due.min(at)));
            self.alarm = Some(self.alarm.map_or(at, |alarm| alarm.min(at)));
        }
    }

    /// Put the watch step off until `at`: a fetch failed.
    pub(super) fn retry_watch(&mut self, at: Millis) {
        self.watch_at = Some(at);
        self.alarm = Some(at);
    }

    /// `f` in a transaction of its own that writes nothing (unless the object's schema needs
    /// its first-touch upgrade), rolled back if it fails.
    pub(super) fn read<T>(
        &mut self,
        f: impl FnOnce(&SqliteConn, &Object) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        self.db.begin()?;
        let result = catch_unwind(AssertUnwindSafe(|| f(&self.db, &self.object)))
            .unwrap_or_else(|panic| Err(HostError::Panicked(panic_message(panic.as_ref()))));
        match result {
            Ok(value) => {
                self.db.commit()?;
                match self.object.take_healed() {
                    Some(table) => Err(HostError::Healed {
                        object: self.object.name().to_string(),
                        table: table.to_string(),
                    }),
                    None => Ok(value),
                }
            }
            Err(error) => {
                let _ = self.db.rollback();
                self.object.rolled_back(&error);
                Err(error)
            }
        }
    }
}

/// What a watcher finds at its socket.
enum Taken {
    Frame(Frame),
    Closed(u16, String),
    Nothing,
}

impl Inner {
    /// The alarm's watch step: a pass (its sends, then its attachments, a step each), then each
    /// segment a socket waits on, fetched (a step) and paged (its sends, then its attachment,
    /// a step each).
    pub(super) fn run_watch(&mut self, name: &str) -> Result<(), HostError> {
        if !self.slot(name)?.watched() {
            return Ok(());
        }
        let Some(sent) = self.step(name, |inner| Ok(inner.slot(name)?.send_watches()))? else {
            return Ok(());
        };
        let Sent { attach, fetches } = sent;
        if self.step(name, |inner| inner.slot(name).map(|slot| slot.attach(attach)))?.is_none() {
            return Ok(());
        }
        let mut failed = false;
        for (id, segment) in fetches {
            let read =
                self.step(name, |inner| Ok(projections::ready(inner.archive.get(&segment.key))))?;
            let Some(read) = read else { return Ok(()) };
            let Some(Some(bytes)) = read.and_then(Result::ok) else {
                failed = true;
                continue;
            };
            let sent =
                self.step(name, |inner| Ok(inner.slot(name)?.send_segment(id, &segment, &bytes)))?;
            let Some(sent) = sent else { return Ok(()) };
            let Some(sent) = sent else {
                failed = true;
                continue;
            };
            if self
                .step(name, |inner| inner.slot(name).map(|slot| slot.attach(sent.attach)))?
                .is_none()
            {
                return Ok(());
            }
        }
        if failed {
            let at = self.now.saturating_add(FETCH_RETRY);
            self.slot(name)?.retry_watch(at);
        }
        Ok(())
    }

    /// Open a socket on `target`'s object, or on one of its relays (each in turn), after waiting
    /// for `after` as a read does, and send it what it is due. The object that holds the socket,
    /// and the socket.
    fn open_watch(
        &mut self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<(String, u64), MemoryError> {
        let id = self.next_socket;
        self.next_socket += 1;
        let key = self.model.object_name(target);
        let pick = u32::try_from(id % u64::from(u32::MAX)).unwrap_or(0);
        let relay = self.model.relay_of(target, pick).filter(|_| mode == Mode::State);
        let now = self.now;
        if let Some(relay) = relay {
            let name = self.model.object_name(&relay);
            let number = relay.serves().map_or(0, |(number, _)| number);
            self.slot(&name)?.object.watch_check(mode, cursor, after.is_some())?;
            let caught_up = match after.is_some() || self.slot(&name)?.following.held.is_none() {
                true => self.join(&name, number, &key, after)?,
                false => None,
            };
            let slot = self.slot(&name)?;
            let socket = slot.object.relay_open(cursor, caught_up, slot.open_sockets(), now)?;
            slot.sockets.push(Sock { id, socket, sent: VecDeque::new(), closed: None });
            slot.push_watches();
            return Ok((name, id));
        }
        self.slot(&key)?.object.watch_check(mode, cursor, after.is_some())?;
        let caught_up = match after {
            Some(token) => Some(self.catch_up(&key, token)?),
            None => {
                self.ask_parts(&key, None)?;
                None
            }
        };
        let slot = self.slot(&key)?;
        let open = slot.open_sockets();
        let socket = slot.tx(|db, object| {
            object.watch_open(db, mode, cursor, caught_up, open, now).map(Applied::new)
        })?;
        slot.sockets.push(Sock { id, socket, sent: VecDeque::new(), closed: None });
        slot.record_point();
        slot.push_watches();
        Ok((key, id))
    }

    fn sock(&mut self, name: &str, id: u64) -> Option<&mut Sock> {
        let slot = match self.objects.get_mut(name) {
            Some(slot) => slot,
            None => self.orphans.get_mut(name)?,
        };
        slot.sockets.iter_mut().find(|sock| sock.id == id)
    }

    fn take(&mut self, name: &str, id: u64) -> Taken {
        let Some(sock) = self.sock(name, id) else {
            return Taken::Closed(LOST, String::new());
        };
        if let Some(frame) = sock.sent.pop_front() {
            return Taken::Frame(frame);
        }
        match &sock.closed {
            Some((code, reason)) => Taken::Closed(*code, reason.clone()),
            None => Taken::Nothing,
        }
    }

    fn drop_socket(&mut self, name: &str, id: u64) {
        for slots in [&mut self.objects, &mut self.orphans] {
            if let Some(slot) = slots.get_mut(name) {
                slot.sockets.retain(|sock| sock.id != id);
            }
        }
    }
}

impl Memory {
    /// The state `target` had at `rev.version`, if it reached that point while watched: the
    /// oracle for state frames.
    pub fn state_at(&self, target: &Address, rev: u32, version: u64) -> Option<gesta_core::Json> {
        let inner = self.inner.borrow();
        let name = inner.model.object_name(target);
        let slot = inner.objects.get(&name).or_else(|| inner.orphans.get(&name))?;
        slot.points.get(&(rev, version)).cloned()
    }

    /// Watch a view key or an aggregate instance, as a client's socket does: in state mode, the
    /// target's state after each transaction that moves it; in events mode, its log past
    /// `cursor`, then [`Frame::Live`], then each entry as it commits. `after` waits for a
    /// consistency token first, as [`Memory::read_after`] does (a view's state watch only), and
    /// the first frame says whether the key caught up.
    pub fn watch(
        &self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Watcher<'_>, MemoryError> {
        let after = after.map(|token| self.verify_token(token)).transpose()?;
        let mut inner = self.inner.borrow_mut();
        let (name, id) = inner.open_watch(target, mode, cursor, after.as_ref())?;
        Ok(Watcher {
            memory: self,
            target: target.clone(),
            name,
            mode,
            id: Some(id),
            reader: Reader::new(cursor),
            closed: None,
        })
    }
}

/// A client's end of a watch in memory ([`Memory::watch`]). It drops every frame its cursor
/// covers, so it never shows a repeat.
pub struct Watcher<'a> {
    memory: &'a Memory,
    target: Address,
    /// The object that holds its socket: the target's, or a relay of it.
    name: String,
    mode: Mode,
    /// Its socket at the object; `None` once closed or disconnected.
    id: Option<u64>,
    reader: Reader,
    closed: Option<(u16, String)>,
}

impl Watcher<'_> {
    /// The next frame, running due alarms until one arrives; `None` when nothing is due and
    /// none came, or once the socket closed ([`Watcher::closed`]).
    pub fn next_frame(&mut self) -> Result<Option<Frame>, MemoryError> {
        let Some(id) = self.id else { return Ok(None) };
        let mut alarms = 0;
        loop {
            let mut inner = self.memory.inner.borrow_mut();
            match inner.take(&self.name, id) {
                Taken::Frame(frame) => {
                    drop(inner);
                    if let Some(frame) = self.reader.keep(frame) {
                        return Ok(Some(frame));
                    }
                }
                Taken::Closed(code, reason) => {
                    inner.drop_socket(&self.name, id);
                    self.id = None;
                    self.closed = Some((code, reason));
                    return Ok(None);
                }
                Taken::Nothing => {
                    let Some(next) = inner.next_due(None) else { return Ok(None) };
                    alarms += 1;
                    if alarms >= MAX_ALARMS {
                        return Err(MemoryError::NotSettling(alarms));
                    }
                    inner.run_alarm(&next)?;
                }
            }
        }
    }

    /// What it has received: send it back to resume.
    pub fn cursor(&self) -> Option<Cursor> {
        self.reader.cursor()
    }

    /// How its socket closed: a code and a reason.
    pub fn closed(&self) -> Option<(u16, &str)> {
        self.closed.as_ref().map(|(code, reason)| (*code, reason.as_str()))
    }

    /// Send `text` on the socket, as a client does: [`PING`] is answered [`PONG`] without
    /// waking the object; anything else closes the socket with [`UNSUPPORTED`].
    pub fn message(&mut self, text: &str) -> Option<String> {
        self.id?;
        if text == PING {
            return Some(PONG.to_string());
        }
        if let Some(id) = self.id.take() {
            self.memory.inner.borrow_mut().drop_socket(&self.name, id);
        }
        self.closed = Some((UNSUPPORTED, UNSUPPORTED_REASON.to_string()));
        None
    }

    /// Drop the connection, as a lost network does; frames not yet read are lost.
    pub fn disconnect(&mut self) {
        if let Some(id) = self.id.take() {
            self.memory.inner.borrow_mut().drop_socket(&self.name, id);
            self.closed = Some((LOST, String::new()));
        }
    }

    /// Open a new socket from its cursor, as a client does after a close.
    pub fn reconnect(&mut self) -> Result<(), MemoryError> {
        self.disconnect();
        let cursor = self.reader.cursor();
        let opened =
            self.memory.inner.borrow_mut().open_watch(&self.target, self.mode, cursor, None)?;
        self.name = opened.0;
        self.id = Some(opened.1);
        self.closed = None;
        Ok(())
    }
}

impl host_watch::Watch for Memory {
    type Error = MemoryError;
    type Watcher<'a> = Watcher<'a>;

    async fn watch(
        &self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Watcher<'_>, MemoryError> {
        Memory::watch(self, target, mode, cursor, after)
    }
}

/// A watch reconnects at most this often in one call to `next`: a socket that keeps closing
/// is the caller's to see.
const RECONNECTS: usize = 3;

impl host_watch::Watcher for Watcher<'_> {
    type Error = MemoryError;

    /// [`Watcher::next_frame`], opening the socket again from its cursor after a close in
    /// [`RECONNECT`], as a client does.
    async fn next(&mut self) -> Option<Result<Frame, MemoryError>> {
        for _ in 0..=RECONNECTS {
            match self.next_frame() {
                Ok(Some(frame)) => return Some(Ok(frame)),
                Ok(None) => match self.closed {
                    Some((code, _)) if RECONNECT.contains(&code) => {
                        if let Err(error) = self.reconnect() {
                            return Some(Err(error));
                        }
                    }
                    _ => return None,
                },
                Err(error) => return Some(Err(error)),
            }
        }
        None
    }

    fn cursor(&self) -> Option<Cursor> {
        self.reader.cursor()
    }
}

impl Drop for Watcher<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id.take()
            && let Ok(mut inner) = self.memory.inner.try_borrow_mut()
        {
            inner.drop_socket(&self.name, id);
        }
    }
}

/// A watcher memory holds ([`crate::World::watch`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WatchId(usize);

/// A watcher memory holds for the explorer and stories: a client that reads its socket
/// whenever memory looks at it, and keeps every frame it kept.
pub(super) struct Held {
    target: Address,
    /// The object it watches.
    name: String,
    /// The object that holds its socket: the one it watches, or a relay of it.
    at: String,
    mode: Mode,
    /// Its socket; `None` once closed or disconnected.
    id: Option<u64>,
    reader: Reader,
    /// Its cursor when it first opened.
    start: Option<Cursor>,
    frames: Vec<Frame>,
    closed: Option<(u16, String)>,
}

impl Inner {
    /// Move each held watcher's frames from its socket, dropping repeats.
    fn pump(&mut self) {
        for index in 0..self.held.len() {
            let Some((name, Some(id))) =
                self.held.get(index).map(|held| (held.at.clone(), held.id))
            else {
                continue;
            };
            loop {
                let taken = self.take(&name, id);
                let Some(held) = self.held.get_mut(index) else { break };
                match taken {
                    Taken::Frame(frame) => {
                        if let Some(frame) = held.reader.keep(frame) {
                            held.frames.push(frame);
                        }
                    }
                    Taken::Closed(code, reason) => {
                        held.id = None;
                        held.closed = Some((code, reason));
                        self.drop_socket(&name, id);
                        break;
                    }
                    Taken::Nothing => break,
                }
            }
        }
    }

    /// What the held watchers show that they must not: a state frame unlike the key's state
    /// at its point, an events frame that skips or repeats an entry or differs from the stored
    /// history, a socket closed as failed; and once `settled`, a connected watcher short of the
    /// key's point.
    fn watch_violations(&mut self, settled: bool) -> Result<Vec<String>, HostError> {
        self.pump();
        let mut violations = Vec::new();
        let mut histories: BTreeMap<String, BTreeMap<u64, HistoryEntry>> = BTreeMap::new();
        for index in 0..self.held.len() {
            let Some(held) = self.held.get(index) else { continue };
            let (name, mode, start, connected) =
                (held.name.clone(), held.mode, held.start, held.id.is_some());
            let label = format!("watch {index} of {name}");
            if let Some((code, reason)) = held.closed.as_ref().filter(|(code, _)| *code == FAILED) {
                violations.push(format!("{label} closed with {code}: {reason}"));
            }
            let frames = held.frames.clone();
            let cursor = held.reader.cursor();
            if mode == Mode::Events && !histories.contains_key(&name) {
                let history = self.history(&name)?;
                histories
                    .insert(name.clone(), history.into_iter().map(|e| (e.position, e)).collect());
            }
            let slot = self.slot(&name)?;
            let mut at = match start {
                Some(Cursor::Events(at)) => at,
                _ => 0,
            };
            for frame in &frames {
                match frame {
                    Frame::State { rev, version, state, .. } => match slot
                        .points
                        .get(&(*rev, *version))
                    {
                        Some(held) if held == state => {}
                        Some(held) => violations.push(format!(
                            "{label} shows {state} at {rev}.{version}, where the key held {held}"
                        )),
                        None => violations.push(format!(
                            "{label} shows {rev}.{version}, a point the key never reached"
                        )),
                    },
                    Frame::Events { entries } => {
                        for entry in entries {
                            if entry.position != at.saturating_add(1) {
                                violations.push(format!(
                                    "{label} heard entry {} after {at}",
                                    entry.position
                                ));
                            }
                            let stored = histories.get(&name).and_then(|h| h.get(&entry.position));
                            if stored != Some(entry) {
                                violations.push(format!(
                                    "{label} heard entry {} unlike the stored one",
                                    entry.position
                                ));
                            }
                            at = entry.position;
                        }
                    }
                    Frame::Live { position } if *position != at => {
                        violations.push(format!("{label} went live at {position}, having {at}"));
                    }
                    Frame::Live { .. } => {}
                }
            }
            if settled && connected {
                let point = slot.read(|db, object| object.watch_point(db))?;
                let current = match mode {
                    Mode::State => Cursor::State {
                        rev: point.rev,
                        version: point.version,
                        rewrites: point.rewrites,
                    },
                    Mode::Events => Cursor::Events(point.version),
                };
                if cursor != Some(current) {
                    violations.push(format!("{label} settled at {cursor:?}, the key at {current}"));
                }
            }
        }
        Ok(violations)
    }
}

impl Memory {
    /// Open a watch that memory holds ([`crate::World::watch`]).
    pub(crate) fn hold_watch(&self, target: &Address, mode: Mode) -> Result<WatchId, HostError> {
        let mut inner = self.inner.borrow_mut();
        let name = inner.model.object_name(target);
        let (at, id) = inner.open_watch(target, mode, None, None).map_err(host_error)?;
        let start = (mode == Mode::Events).then_some(Cursor::Events(0));
        inner.held.push(Held {
            target: target.clone(),
            name,
            at,
            mode,
            id: Some(id),
            reader: Reader::new(start),
            start,
            frames: Vec::new(),
            closed: None,
        });
        Ok(WatchId(inner.held.len() - 1))
    }

    /// Drop a held watcher's connection.
    pub(crate) fn drop_held(&self, watch: WatchId) {
        let mut inner = self.inner.borrow_mut();
        inner.pump();
        let Some(held) = inner.held.get_mut(watch.0) else { return };
        let (name, id) = (held.at.clone(), held.id.take());
        held.closed = Some((LOST, String::new()));
        if let Some(id) = id {
            inner.drop_socket(&name, id);
        }
    }

    /// Open a held watcher's socket again, from its cursor.
    pub(crate) fn reconnect_held(&self, watch: WatchId) -> Result<(), HostError> {
        let mut inner = self.inner.borrow_mut();
        inner.pump();
        let Some(held) = inner.held.get(watch.0) else { return Ok(()) };
        if held.id.is_some() {
            return Ok(());
        }
        let (target, mode, cursor) = (held.target.clone(), held.mode, held.reader.cursor());
        let (at, id) = inner.open_watch(&target, mode, cursor, None).map_err(host_error)?;
        if let Some(held) = inner.held.get_mut(watch.0) {
            held.at = at;
            held.id = Some(id);
            held.closed = None;
        }
        Ok(())
    }

    /// The held watchers' violations ([`Inner::watch_violations`]), for the explorer.
    pub(crate) fn watch_violations(&self, settled: bool) -> Result<Vec<String>, HostError> {
        self.inner.borrow_mut().watch_violations(settled)
    }

    /// Every frame the held watchers of `target` kept ([`crate::World::watch`]), each
    /// watcher's in order, one watcher after another.
    pub fn watched(&self, target: &Address) -> Vec<Frame> {
        let mut inner = self.inner.borrow_mut();
        inner.pump();
        let name = inner.model.object_name(target);
        inner
            .held
            .iter()
            .filter(|held| held.name == name)
            .flat_map(|held| held.frames.clone())
            .collect()
    }
}

fn host_error(error: MemoryError) -> HostError {
    match error {
        MemoryError::Host(error) => error,
        other => HostError::Corrupt(other.to_string()),
    }
}
