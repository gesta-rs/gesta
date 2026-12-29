//! Volatile subscriptions are independent of the SQLite connection cache. A subscription
//! owns its reservation through upgrade, replay and delivery, including cancellation.

mod channel;
mod follow;
mod local;
#[cfg(test)]
mod tests;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use gesta_core::{Address, Millis, ObjectKind};
use gesta_host::driver::{
    earliest,
    watch::{Channel, Fetch, Replay, dispatch},
};
use gesta_host::follow::{Followers, Standing};
use gesta_host::observe::{CloseReason, Declared, Fact, Operation, Outcome, Scope};
use gesta_host::watch::{Cursor, FAILED, Mode};
use gesta_host::{Archive, HostError, Token};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{Native, PASS_BUDGET, barrier, failure, now, storage::Slot};
use channel::{Inbox, Out};
pub use local::Watcher;

const MAX_WATCHERS: usize = 4096;
// Leave at least 32 of the 128 file slots for ordinary turns and background calls.
const MAX_WATCHED_FILES: usize = 96;
const QUEUED_BYTES: usize = 64 << 20;
// A plan owns each outgoing snapshot. Bound temporary copies independently of the FIFO.
const PLAN_BATCH: usize = 8;

pub(crate) struct Watches {
    groups: RefCell<HashMap<String, Group>>,
    retries: RefCell<HashMap<String, Followers>>,
    next: Cell<u64>,
    slots: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

impl Default for Watches {
    fn default() -> Self {
        Self {
            groups: RefCell::default(),
            retries: RefCell::default(),
            next: Cell::default(),
            slots: Arc::new(Semaphore::new(MAX_WATCHERS)),
            bytes: Arc::new(Semaphore::new(QUEUED_BYTES)),
        }
    }
}

#[derive(Default)]
struct Group {
    sockets: BTreeMap<u64, Out>,
    held: Option<Standing>,
    pin: Option<Rc<Slot>>,
    replay: Option<Millis>,
    last_fetch: Option<String>,
}

impl Group {
    fn open(&self) -> usize {
        self.sockets.values().filter(|out| out.open()).count()
    }

    fn due(&self) -> Option<Millis> {
        let deadline =
            self.sockets.values().filter(|out| out.open()).map(|out| out.socket.deadline).min()?;
        earliest(Some(deadline), self.replay)
    }
}

pub(crate) struct Subscription {
    host: Native,
    name: String,
    id: u64,
    inbox: Inbox,
    reason: CloseReason,
    _slot: OwnedSemaphorePermit,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut groups = self.host.watches.groups.borrow_mut();
        if let Some(group) = groups.get_mut(&self.name) {
            if let Some(mut out) = group.sockets.remove(&self.id) {
                let _ = out.finish(&self.host.telemetry, self.reason);
            }
            if group.sockets.is_empty() {
                // A relay or unwritten target has no durable wake. Reconcile its entry
                // promptly instead of retaining every disconnected address for a full age.
                let volatile = group.pin.is_none();
                groups.remove(&self.name);
                if volatile {
                    self.host.arm(&self.name, now());
                }
            }
        }
    }
}

impl Native {
    pub(crate) async fn open_watch(
        &self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Subscription, HostError> {
        let sub = self
            .telemetry
            .serve(
                Operation::Watch,
                || Declared::target(&self.model, target),
                self.reserve_watch(target, mode, cursor, after),
                |_| Outcome::Accepted,
            )
            .await?;
        self.push_watches(&sub.name);
        Ok(sub)
    }

    async fn reserve_watch(
        &self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Subscription, HostError> {
        let after = after.map(|token| self.verify_token(token)).transpose()?;
        if !matches!(target.kind, ObjectKind::Aggregate | ObjectKind::View) {
            return Err(HostError::NotWatchable(target.to_string()));
        }
        let key = self.address(target, None)?;
        self.object(&key)?.watch_check(mode, cursor, after.is_some())?;
        let slot = Arc::clone(&self.watches.slots)
            .try_acquire_owned()
            .map_err(|_| HostError::TooManyWatchers { object: key.clone(), limit: MAX_WATCHERS })?;
        let caught_up = match after {
            Some(token) => Some(self.caught_up(&key, &token, || {}).await?),
            None => {
                self.ask_parts(&key, None)?;
                None
            }
        };

        // No await from the join through registration. A push cannot overtake a join's
        // answer, and the next commit sees the reservation even while HTTP upgrades.
        let id = self.watches.next.get();
        self.watches.next.set(id.checked_add(1).ok_or_else(|| failure("watch ids exhausted"))?);
        let pick = u32::try_from(id % u64::from(u32::MAX)).unwrap_or_default();
        let relay = self.model.relay_of(target, pick).filter(|_| mode == Mode::State);
        let name =
            relay.as_ref().map_or_else(|| key.clone(), |address| self.model.object_name(address));
        let open = {
            let groups = self.watches.groups.borrow();
            // Reserve capacity even for a never-written target, but only pin a real file.
            if relay.is_none()
                && !groups.contains_key(&name)
                && groups.values().filter(|g| g.held.is_none()).count() >= MAX_WATCHED_FILES
            {
                return Err(HostError::TooManyWatchers { object: name, limit: MAX_WATCHED_FILES });
            }
            groups.get(&name).map_or(0, Group::open)
        };
        let (socket, joined) = if let Some((relay, _)) = relay.as_ref().and_then(Address::serves) {
            let socket = self.object(&name)?.relay_open(cursor, caught_up, open, now())?;
            let joined = if open == 0 || caught_up.is_some() {
                Some(self.join_relay(&key, relay)?)
            } else {
                None
            };
            (socket, joined)
        } else {
            let socket = self.read_tx(&name, |db, object| {
                object.watch_open(db, mode, cursor, caught_up, open, now())
            })?;
            (socket, None)
        };
        let (out, inbox) = Out::new(socket, Arc::clone(&self.watches.bytes), &self.telemetry);
        {
            let mut groups = self.watches.groups.borrow_mut();
            let group = groups.entry(name.clone()).or_default();
            if let Some(standing) = joined {
                standing.hold_in(&mut group.held);
            }
            group.sockets.insert(id, out);
        }
        Ok(Subscription {
            host: self.clone(),
            name,
            id,
            inbox,
            reason: CloseReason::Client,
            _slot: slot,
        })
    }

    pub(crate) fn follower_due(&self, name: &str) -> Option<Millis> {
        self.watches.retries.borrow().get(name).and_then(Followers::retry_at)
    }

    pub(crate) fn watch_due(&self, name: &str) -> Option<Millis> {
        earliest(
            self.watches.groups.borrow().get(name).and_then(Group::due),
            self.follower_due(name),
        )
    }

    /// Plan and dispatch without yielding. Only the alarm collects archive reads.
    fn watch_pass(&self, name: &str, fetch: bool) -> (Replay, Vec<(u64, Fetch)>) {
        let mut replay = Replay::default();
        let mut fetches = Vec::new();
        let ids: Vec<_> = {
            let groups = self.watches.groups.borrow();
            let Some(group) = groups.get(name) else { return (replay, fetches) };
            group.sockets.iter().filter_map(|(&id, out)| out.open().then_some(id)).collect()
        };
        for batch in ids.chunks(PLAN_BATCH) {
            let plan = {
                let groups = self.watches.groups.borrow();
                let Some(group) = groups.get(name) else { break };
                let sockets: Vec<_> = batch
                    .iter()
                    .filter_map(|id| group.sockets.get(id).map(|out| out.socket.clone()))
                    .collect();
                if let Some(held) = &group.held {
                    self.object(name).map(|object| object.relay_plan(Some(held), &sockets, now()))
                } else {
                    self.observe(name, |db, object| object.watch_plan(db, &sockets, now()))
                }
            };
            let mut groups = self.watches.groups.borrow_mut();
            let Some(group) = groups.get_mut(name) else { break };
            let pass = match plan {
                Ok(pass) => pass,
                Err(_) => {
                    eprintln!("gesta.watch.plan_failed");
                    for out in group.sockets.values_mut() {
                        out.channel(&self.telemetry).close(FAILED, "watch failed");
                    }
                    break;
                }
            };
            let again = if fetch { Replay::behind(&pass) } else { pass.again };
            if again {
                replay.more();
            }
            for (&id, push) in batch.iter().zip(pass.pushes) {
                if let Some(out) = group.sockets.get_mut(&id)
                    && let Ok(Some(segment)) = dispatch(&mut out.channel(&self.telemetry), push)
                    && fetch
                {
                    fetches.push((id, Fetch { socket: out.socket.clone(), segment }));
                }
            }
        }
        (replay, fetches)
    }

    fn schedule_watch(&self, name: &str, replay: &Replay) {
        let due = {
            let mut groups = self.watches.groups.borrow_mut();
            let Some(group) = groups.get_mut(name) else { return };
            group.replay = earliest(group.replay, replay.next(None, now()));
            group.due()
        };
        if let Some(at) = due {
            self.arm(name, at);
        }
    }

    pub(crate) fn push_watches(&self, name: &str) {
        {
            let mut groups = self.watches.groups.borrow_mut();
            let Some(group) = groups.get_mut(name) else { return };
            if group.pin.is_none() && group.held.is_none() && group.open() > 0 {
                match self
                    .stage
                    .allocated(name)
                    .and_then(|exists| exists.then(|| self.slot(name)).transpose())
                {
                    Ok(pin) => group.pin = pin,
                    Err(_) => {
                        for out in group.sockets.values_mut() {
                            out.channel(&self.telemetry).close(FAILED, "watch storage unavailable");
                        }
                        return;
                    }
                }
            }
        }
        let (replay, _) = self.watch_pass(name, false);
        self.schedule_watch(name, &replay);
    }

    pub(crate) async fn watch_step(&self, name: &str) -> Result<(), HostError> {
        let previous = {
            let mut groups = self.watches.groups.borrow_mut();
            let Some(group) = groups.get_mut(name) else { return Ok(()) };
            group.replay = None;
            group.last_fetch.take()
        };
        let started = Instant::now();
        let (mut replay, mut fetches) = self.watch_pass(name, true);
        // Keep at most one segment in memory. No attachment or database borrow survives I/O.
        fetches.sort_unstable_by(|(_, a), (_, b)| a.segment.key.cmp(&b.segment.key));
        if let Some(previous) = previous {
            let offset = fetches.partition_point(|(_, fetch)| fetch.segment.key <= previous);
            fetches.rotate_left(offset);
        }
        let mut last = None::<&str>;
        for group in fetches.chunk_by(|(_, a), (_, b)| a.segment.key == b.segment.key) {
            if last.is_some() && started.elapsed() >= PASS_BUDGET {
                // Start with the next segment on the next pass, even if this one was missing.
                if let Some(group) = self.watches.groups.borrow_mut().get_mut(name) {
                    group.last_fetch = last.map(str::to_owned);
                }
                replay.more();
                break;
            }
            let Some((_, first)) = group.first() else { continue };
            last = Some(&first.segment.key);
            let bytes = match self.resources.archive() {
                Some(archive) => {
                    let scope = self.telemetry.start().map(|start| {
                        Scope::begin(move |outcome| {
                            self.telemetry.emit(Fact::Progress {
                                job: gesta_host::driver::Job::Watch,
                                outcome,
                                elapsed: start.elapsed(),
                                items: (outcome == Outcome::Succeeded).then_some(1),
                            });
                        })
                    });
                    let result = self
                        .trace_activity(
                            "gesta.archive.get",
                            archive.get(&first.segment.key),
                            Result::is_ok,
                        )
                        .await;
                    let bytes = result.ok().flatten();
                    if let Some(scope) = scope {
                        scope.finish(if bytes.is_some() {
                            Outcome::Succeeded
                        } else {
                            Outcome::Unavailable
                        });
                    }
                    bytes
                }
                None => None,
            };
            barrier("watch-fetch");
            for (id, fetch) in group {
                let current = self
                    .watches
                    .groups
                    .borrow()
                    .get(name)
                    .and_then(|group| group.sockets.get(id))
                    .filter(|out| out.open())
                    .map(|out| out.socket.clone());
                let Some(current) = current else { continue };
                let page = self.observe(name, |db, object| {
                    fetch.resume(db, object, &current, bytes.as_deref(), now())
                });
                match page {
                    Ok(page) => {
                        if page.again {
                            replay.more();
                        }
                        if let Some(out) = self
                            .watches
                            .groups
                            .borrow_mut()
                            .get_mut(name)
                            .and_then(|group| group.sockets.get_mut(id))
                        {
                            for push in page.pushes {
                                let _ = dispatch(&mut out.channel(&self.telemetry), push);
                            }
                        }
                    }
                    Err(_) => {
                        eprintln!("gesta.watch.replay_failed");
                        replay.failed();
                    }
                }
            }
            tokio::task::yield_now().await;
        }
        self.schedule_watch(name, &replay);
        Ok(())
    }
}
