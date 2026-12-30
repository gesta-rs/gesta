//! Compacting an aggregate instance ([`gesta_core::Compaction`]).
//!
//! A compaction has two parts. The **roll-up** is one transaction ([`Object::compact`]): the
//! events that rebuild the state are appended to the log, and the version before them becomes the
//! **base**, which every fold starts after. The **removal** follows in the background, by the
//! `compact` job: the events at or below the base go to the platform's keeper a page at a time,
//! and each page the keeper took is removed, raising the **floor**, which every reader of history
//! already answers dropped events below.
//!
//! A page takes up to four steps, each safe to repeat:
//!
//! 1. a transaction plans it ([`Object::compact_step`]);
//! 2. the platform fetches it, if it is an archived segment, and steps again with it;
//! 3. the platform hands it to the keeper, which may hear a page more than once;
//! 4. a transaction removes it ([`Object::compact_removed`]), unless what the plan read has
//!    changed since, or backs the job off if a call failed ([`Object::compact_retry_later`]).
//!
//! Removal never passes the **bound** ([`Object::bound`]): an event some route has yet to be sent,
//! or an outbox row still carries, stays. Whatever moves the bound wakes the job.
//!
//! No route that was, or will be, sent the removed events hears the roll-up that stands for them
//! ([`RouteBases::hears`]).

use std::collections::{BTreeMap, BTreeSet};

use gesta_core::{
    Address, CompactionKit, Millis, ObjectKind, Outgoing, RollUpInput, Route, StoredEvent,
    StreamId, hlc,
};

use super::reasons::LEFT_OUT;
use super::{Applied, Cols, Object, REFOLD_JOB};
use crate::archive::{HistoryEntry, Log, SegmentRef};
use crate::driver::Job;
use crate::observe::Outcome;
use crate::schema::TableGroup;
use crate::{
    Compacted, CompactionStatus, HELD_RETRY, HostError, REFOLDING_RETRY, SqlConn, SqlValue,
};

/// Job: roll the instance up if it is due, then remove what its last roll-up stands for.
pub(super) const COMPACT_JOB: &str = "compact";

/// What one step of a compaction did ([`Object::compact_step`]).
#[derive(Debug, Clone, PartialEq)]
pub enum CompactStep {
    /// Nothing to do now.
    Idle,
    /// A step was taken; there are more.
    More,
    /// The next page is this archived segment: fetch it, and step again with it.
    Fetch(SegmentRef),
    /// Hand this page to the keeper ([`crate::compaction::keep`]), then
    /// [`Object::compact_removed`], or [`Object::compact_retry_later`] if it did not take it.
    Keep(RemovedPage),
    /// Nothing more can be removed: what moves the bound makes the job due again.
    Done,
}

/// A page of history about to be removed ([`CompactStep::Keep`]).
#[derive(Debug, Clone, PartialEq)]
pub struct RemovedPage {
    pub stream: StreamId,
    /// The page's positions, both included.
    pub first: u64,
    pub last: u64,
    /// Its events, as stored. A dropped event holds nothing to keep, and is left out.
    pub events: Vec<StoredEvent>,
    /// The archived segment it is, by key; `None` for local rows.
    segment: Option<String>,
    /// The instance's rewrites when the page was read: one since may have changed it.
    rewrites: u64,
}

/// What the `gesta_compaction` row says: all zero for an instance never compacted.
#[derive(Default)]
struct Compactions {
    base: u64,
    rolled: u64,
    removed: u64,
    refused: u64,
    error: Option<String>,
}

/// How far removal may go now, and what keeps it from the base.
struct Bound {
    at: u64,
    pin: Option<String>,
}

/// Where the next page to remove is.
#[derive(PartialEq)]
enum Page {
    Segment(SegmentRef),
    /// Local rows from the floor through `last`.
    Rows {
        last: u64,
    },
}

/// The base each route of the instance started from: 0 for a route it had before its first
/// compaction.
pub(super) struct RouteBases(BTreeMap<String, u64>);

impl RouteBases {
    /// The base `route` started from: it was never sent an event at or below it.
    pub(super) fn of(&self, route: &str) -> u64 {
        self.0.get(route).copied().unwrap_or(0)
    }

    /// Whether `route` is ever sent `event`, by its place in the history. A route that started
    /// from a roll-up hears that one, and nothing before it. Any later roll-up stands for events
    /// the route was sent, or will be, so it never hears it: to the route it is a dropped event.
    pub(super) fn hears(&self, route: &str, event: &StoredEvent) -> bool {
        let base = self.of(route);
        event.seq > base && event.meta.rollup().is_none_or(|before| before <= base)
    }
}

impl Object {
    /// Replace this instance's history with a roll-up of its state: append the roll-up now, and
    /// remove the events before it in the background. Asked again with nothing appended since,
    /// it writes nothing and answers the same, so a lost answer costs nothing.
    ///
    /// Refused with 400 if the model declares no compaction for the aggregate, 422 if the
    /// roll-up does not rebuild the state ([`gesta_core::KitError::CompactionLossy`]), and 503
    /// while a decision holds the instance, a rewrite runs, or the state refolds. An instance at
    /// its storage budget may still be compacted: that is what makes room.
    pub fn compact(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<Applied<Compacted>, HostError> {
        self.guard(|| {
            let kit = self.compaction_kit()?;
            if !self.exists(conn)? {
                return Ok(Applied::new(Compacted::default()));
            }
            self.prepare(conn)?;
            self.refuse_if_held(conn)?;
            self.refuse_if_rewriting(conn)?;
            self.roll_up(conn, kit, now)?;
            self.wake_compaction(conn, now)?;
            let (done, floor) = (self.compactions(conn)?, self.floor(conn)?);
            let value = Compacted {
                version: self.version(conn)?,
                rolled: done.rolled.saturating_sub(done.base),
                base: done.base,
                floor,
            };
            Ok(Applied { value, alarm: self.next_alarm(conn)? })
        })
    }

    /// How this instance's compaction stands. An instance never written, or never compacted,
    /// answers zeros; nothing is written.
    pub fn compaction_status(&self, conn: &dyn SqlConn) -> Result<CompactionStatus, HostError> {
        self.guard(|| {
            self.compaction_kit()?;
            if !self.exists(conn)? {
                return Ok(CompactionStatus::default());
            }
            self.prepare(conn)?;
            let (log, floor) = (self.compactions(conn)?, self.floor(conn)?);
            let job =
                conn.query("SELECT 1 FROM gesta_jobs WHERE name = ?1", &[COMPACT_JOB.into()])?;
            let holders = self.query_in(
                conn,
                TableGroup::Compaction,
                "SELECT COUNT(*) FROM gesta_holders",
                &[],
            )?;
            Ok(CompactionStatus {
                version: self.version(conn)?,
                base: log.base,
                floor,
                removing: !job.is_empty(),
                removed: log.removed,
                holders: holders.first().map_or(Ok(0), |row| Cols::new(row, "holders").u64(0))?,
                pinned: self.bound(conn, &log, floor)?.pin,
                error: log.error,
            })
        })
    }

    /// One step of the instance's compaction, when its job is due: the roll-up, if enough events
    /// followed the last one ([`gesta_core::CompactionBuilder::after_events`]), or the next page
    /// to remove (local rows, or the archived segment `fetched` for an earlier
    /// [`CompactStep::Fetch`]). Each step is one transaction. If it fails, or panics, record it
    /// with [`Object::compact_failed`].
    pub fn compact_step(
        &self,
        conn: &dyn SqlConn,
        fetched: Option<(&SegmentRef, Option<&[u8]>)>,
        now: Millis,
    ) -> Result<Applied<CompactStep>, HostError> {
        self.guard(|| {
            if self.address.kind != ObjectKind::Aggregate || !self.exists(conn)? {
                return Ok(Applied::new(CompactStep::Idle));
            }
            self.prepare(conn)?;
            let job =
                conn.query("SELECT due_at FROM gesta_jobs WHERE name = ?1", &[COMPACT_JOB.into()])?;
            match job.first() {
                Some(row) if Cols::new(row, "compact job").u64(0)? <= now => {}
                _ => return Ok(Applied::new(CompactStep::Idle)),
            }
            self.job_step(Job::Compact, Outcome::Succeeded);
            if self.rewriting(conn)?.is_some() {
                // Its pages may still change. The rewrite's end wakes the job.
                self.job_outcome(Outcome::Deferred);
                return self.end_compaction(conn, CompactStep::Idle);
            }
            if let Some(kit) = self.roll_up_due(conn)? {
                return self.roll_up_step(conn, kit, now);
            }
            let floor = self.floor(conn)?;
            let Some(page) = self.next_page(conn)? else {
                return self.end_compaction(conn, CompactStep::Done);
            };
            let (last, segment, entries) = match page {
                Page::Segment(segment) => match fetched.filter(|(given, _)| **given == segment) {
                    None => return Ok(Applied::new(CompactStep::Fetch(segment))),
                    Some((_, bytes)) => {
                        let entries = self.read_segment(&segment, bytes, floor, usize::MAX)?;
                        (segment.last, Some(segment.key), entries)
                    }
                },
                Page::Rows { last } => (last, None, self.local_entries(conn, floor, last)?),
            };
            let first = floor.saturating_add(1);
            if entries.first().is_none_or(|entry| entry.position != first) {
                return Err(HostError::corrupt(format!("events has no entry {first}")));
            }
            Ok(Applied::new(CompactStep::Keep(RemovedPage {
                stream: self.stream()?,
                first,
                last,
                events: entries
                    .into_iter()
                    .map(|entry| entry.event)
                    .filter(|event| !event.is_dropped())
                    .collect(),
                segment,
                rewrites: self.rewrites(conn)?,
            })))
        })
    }

    /// The keeper took `page`: remove it, remember who holds copies of its events, and raise the
    /// floor, in one transaction. If a rewrite, archiving or a route has changed what the plan
    /// read, nothing is removed and the page is planned again. Repeating it does nothing.
    pub fn compact_removed(
        &self,
        conn: &dyn SqlConn,
        page: &RemovedPage,
        now: Millis,
    ) -> Result<Applied<CompactStep>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            self.job_step(Job::Compact, Outcome::Deferred);
            let again = || Ok(Applied { value: CompactStep::More, alarm: self.next_alarm(conn)? });
            if self.floor(conn)?.saturating_add(1) != page.first
                || self.rewriting(conn)?.is_some()
                || self.rewrites(conn)? != page.rewrites
            {
                return again();
            }
            match (self.next_page(conn)?, &page.segment) {
                (Some(Page::Segment(segment)), Some(key)) if segment.key == *key => {
                    self.change_in(
                        conn,
                        TableGroup::Archive,
                        "DELETE FROM gesta_segments WHERE log = ?1 AND first = ?2",
                        &[segment.log.as_str().into(), SqlValue::int(segment.first)],
                    )?;
                    self.queue_garbage(conn, key, now)?;
                }
                (Some(Page::Rows { last }), None) if last >= page.last => {
                    conn.exec(
                        "DELETE FROM gesta_events WHERE seq <= ?1",
                        &[SqlValue::int(page.last)],
                    )?;
                }
                _ => return again(),
            }
            self.job_outcome(Outcome::Succeeded);
            self.job_items(page.events.len() as u64);
            self.record_holders(conn, &page.events)?;
            conn.exec(
                "UPDATE gesta_meta SET floor = ?1 WHERE id = 1",
                &[SqlValue::int(page.last)],
            )?;
            self.change_in(
                conn,
                TableGroup::Compaction,
                "UPDATE gesta_compaction SET removed = removed + ?1, attempts = 0,
                     error = CASE WHEN attempts = 0 THEN error END
                 WHERE id = 1",
                &[SqlValue::int(page.events.len() as u64)],
            )?;
            let base = self.base(conn)?;
            if page.last >= base {
                // The roll-ups these routes started from are gone, and every event stored from
                // here on is one they hear or one no route does.
                self.change_in(
                    conn,
                    TableGroup::Compaction,
                    "DELETE FROM gesta_route_base WHERE base < ?1",
                    &[SqlValue::int(base)],
                )?;
            }
            if self.next_page(conn)?.is_none() {
                return self.end_compaction(conn, CompactStep::Done);
            }
            self.schedule_compaction(conn, now)?;
            Ok(Applied { value: CompactStep::More, alarm: self.next_alarm(conn)? })
        })
    }

    /// A step of the compaction failed with `error` and rolled back, in a transaction of its own.
    ///
    /// A roll-up the instance started by itself, and that failed for good (it is lossy, or it
    /// panicked), is refused until as many events again have followed: it is pure, and would fail
    /// the same way now. Anything else is tried again later ([`Object::compact_retry_later`]).
    pub fn compact_failed(
        &self,
        conn: &dyn SqlConn,
        error: &HostError,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            if error.retryable() || self.roll_up_due(conn)?.is_none() {
                return self.compact_later(conn, &error.to_string(), now);
            }
            self.job_step(Job::Compact, Outcome::Failed);
            self.ensure(conn, TableGroup::Compaction)?;
            conn.exec(
                "INSERT INTO gesta_compaction (id, refused, error) VALUES (1, ?1, ?2)
                 ON CONFLICT (id) DO UPDATE SET refused = excluded.refused,
                     error = excluded.error",
                &[SqlValue::int(self.version(conn)?), error.to_string().into()],
            )?;
            // What an earlier roll-up left to remove goes on.
            conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[COMPACT_JOB.into()])?;
            self.wake_compaction(conn, now)?;
            Ok(Applied { value: (), alarm: self.next_alarm(conn)? })
        })
    }

    /// A call the compaction's step needed failed with `error` (an archive read, the keeper): the
    /// step is taken again, without limit, after a wait that doubles as an outbox message's does.
    /// Nothing is removed meanwhile, and [`Object::compaction_status`] says why: `error`, unless
    /// it is the keeper's of a `page` that a rewrite has changed since, which it can quote.
    pub fn compact_retry_later(
        &self,
        conn: &dyn SqlConn,
        error: &str,
        page: Option<&RemovedPage>,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            let late = page.map_or(Ok(false), |page| self.late(conn, page.rewrites))?;
            self.compact_later(conn, if late { LEFT_OUT } else { error }, now)
        })
    }

    fn compact_later(
        &self,
        conn: &dyn SqlConn,
        error: &str,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        self.job_step(Job::Compact, Outcome::Retrying);
        let rows = self.query_in(
            conn,
            TableGroup::Compaction,
            "UPDATE gesta_compaction SET attempts = attempts + 1, error = ?1 WHERE id = 1
             RETURNING attempts",
            &[error.into()],
        )?;
        let attempts = rows.first().map_or(Ok(1), |row| Cols::new(row, "attempts").u64(0))?;
        let wait = self.limits.backoff(u32::try_from(attempts).unwrap_or(u32::MAX));
        conn.exec(
            "UPDATE gesta_jobs SET due_at = ?1 WHERE name = ?2",
            &[SqlValue::int(now.saturating_add(wait)), COMPACT_JOB.into()],
        )?;
        Ok(Applied { value: (), alarm: self.next_alarm(conn)? })
    }

    /// The compaction of this aggregate, if the model declares one.
    fn compaction_kit(&self) -> Result<&dyn CompactionKit, HostError> {
        let kit = match self.address.kind {
            ObjectKind::Aggregate => self.model.compaction(&self.address.name),
            _ => None,
        };
        kit.ok_or_else(|| HostError::WrongMessage {
            object: self.name.clone(),
            message: "a compaction: its model declares none for it",
        })
    }

    fn compactions(&self, conn: &dyn SqlConn) -> Result<Compactions, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Compaction,
            "SELECT base, rolled, removed, refused, error FROM gesta_compaction",
            &[],
        )?;
        let Some(row) = rows.first() else { return Ok(Compactions::default()) };
        let cols = Cols::new(row, "compaction");
        Ok(Compactions {
            base: cols.u64(0)?,
            rolled: cols.u64(1)?,
            removed: cols.u64(2)?,
            refused: cols.u64(3)?,
            error: match cols.get(4)? {
                SqlValue::Null => None,
                _ => Some(cols.str(4)?.to_string()),
            },
        })
    }

    /// The version the latest roll-up was computed at: 0 for an instance never compacted.
    pub(super) fn base(&self, conn: &dyn SqlConn) -> Result<u64, HostError> {
        Ok(self.compactions(conn)?.base)
    }

    /// The position every fold of this object's history starts after, from the initial state: past
    /// what a delete dropped, and past what a roll-up stands for. 0 for anything but a compacted
    /// or deleted aggregate instance.
    pub(super) fn fold_start(&self, conn: &dyn SqlConn) -> Result<u64, HostError> {
        match self.address.kind {
            ObjectKind::Aggregate => Ok(self.base(conn)?.max(self.floor(conn)?)),
            _ => Ok(0),
        }
    }

    /// Append the roll-up of the current state, unless no event followed the last one.
    fn roll_up(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn CompactionKit,
        now: Millis,
    ) -> Result<(), HostError> {
        let size = conn.database_size()?;
        let current = self.load_aggregate(conn, self.aggregate_kit()?)?;
        let before = current.version;
        if before <= self.compactions(conn)?.rolled.max(self.floor(conn)?) {
            return Ok(());
        }
        let events = kit.roll_up(RollUpInput {
            id: &self.address.key,
            state: Some(&current.state),
            version: before,
            now,
            hlc: hlc::next(now, current.hlc, 0),
        })?;
        let version = events.last().map_or(before, |event| event.seq);
        let stamp = events.last().map_or(0, |event| event.meta.stamp());
        // The state stays as it is, byte for byte: the roll-up says the same.
        let fenced = conn.query(
            "UPDATE gesta_meta SET version = ?1, hlc = MAX(hlc, ?2) WHERE id = 1 AND version = ?3
             RETURNING version",
            &[SqlValue::int(version), SqlValue::int(stamp), SqlValue::int(before)],
        )?;
        if fenced.is_empty() {
            return Err(HostError::Conflict { expected: before });
        }
        self.insert_events(conn, &events)?;
        // Delivered to no one, but every caught-up route's cursor passes it. A route first seen
        // here starts from the base as it was: it is sent the events, and not this roll-up.
        self.route_commit(conn, before, version, Vec::new(), now)?;
        // A refold a rollback left half-done would go on from below the new base.
        self.change_in(conn, TableGroup::Refold, "DELETE FROM gesta_refold", &[])?;
        self.ensure(conn, TableGroup::Compaction)?;
        conn.exec(
            "INSERT INTO gesta_compaction (id, base, rolled) VALUES (1, ?1, ?2)
             ON CONFLICT (id) DO UPDATE SET base = excluded.base, rolled = excluded.rolled,
                 refused = 0, error = CASE WHEN attempts > 0 THEN error END",
            &[SqlValue::int(before), SqlValue::int(version)],
        )?;
        self.schedule_archive(conn, now)?;
        let added = conn.database_size()?.saturating_sub(size);
        if added > self.limits.max_commit_bytes {
            return Err(HostError::TooLarge {
                what: format!("{} roll-up", self.name),
                bytes: usize::try_from(added).unwrap_or(usize::MAX),
                limit: usize::try_from(self.limits.max_commit_bytes).unwrap_or(usize::MAX),
            });
        }
        Ok(())
    }

    /// The compaction, if as many events as its threshold followed the last roll-up, the last
    /// one refused, or a delete.
    fn roll_up_due(&self, conn: &dyn SqlConn) -> Result<Option<&dyn CompactionKit>, HostError> {
        let kit = self.model.compaction(&self.address.name);
        let Some((kit, after)) = kit.and_then(|kit| Some((kit, kit.after_events()?))) else {
            return Ok(None);
        };
        let log = self.compactions(conn)?;
        let since = log.rolled.max(log.refused).max(self.floor(conn)?);
        let due = self.version(conn)?.saturating_sub(since) >= after;
        Ok(due.then_some(kit))
    }

    /// The job's roll-up. An instance that cannot be rolled up now waits as a sender would.
    fn roll_up_step(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn CompactionKit,
        now: Millis,
    ) -> Result<Applied<CompactStep>, HostError> {
        let wait = match self.is_held(conn)? {
            true => HELD_RETRY,
            false => match self.roll_up(conn, kit, now) {
                Ok(()) => {
                    return Ok(Applied { value: CompactStep::More, alarm: self.next_alarm(conn)? });
                }
                // Refused before anything was written: the refold runs first.
                Err(HostError::Refolding { .. }) => {
                    conn.exec(
                        "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
                         ON CONFLICT (name) DO NOTHING",
                        &[REFOLD_JOB.into(), SqlValue::int(now)],
                    )?;
                    REFOLDING_RETRY
                }
                Err(error) => return Err(error),
            },
        };
        conn.exec(
            "UPDATE gesta_jobs SET due_at = ?1 WHERE name = ?2",
            &[SqlValue::int(now.saturating_add(wait)), COMPACT_JOB.into()],
        )?;
        self.job_outcome(Outcome::Deferred);
        Ok(Applied { value: CompactStep::Idle, alarm: self.next_alarm(conn)? })
    }

    /// After a commit: make the compaction due if enough events have followed the last roll-up.
    /// Returns whether it is.
    pub(super) fn compact_if_due(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<bool, HostError> {
        let due = self.address.kind == ObjectKind::Aggregate && self.roll_up_due(conn)?.is_some();
        if due {
            self.schedule_compaction(conn, now)?;
        }
        Ok(due)
    }

    /// Something that may have held a compaction back has moved: make the job due if there is a
    /// page it can remove now, or a roll-up due. A job waiting after a failure keeps its time.
    pub(super) fn wake_compaction(&self, conn: &dyn SqlConn, now: Millis) -> Result<(), HostError> {
        if self.address.kind != ObjectKind::Aggregate || self.rewriting(conn)?.is_some() {
            return Ok(());
        }
        if !self.compact_if_due(conn, now)? && self.next_page(conn)?.is_some() {
            self.schedule_compaction(conn, now)?;
        }
        Ok(())
    }

    fn schedule_compaction(&self, conn: &dyn SqlConn, now: Millis) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2) ON CONFLICT (name) DO NOTHING",
            &[COMPACT_JOB.into(), SqlValue::int(now)],
        )?;
        Ok(())
    }

    fn end_compaction<T>(&self, conn: &dyn SqlConn, value: T) -> Result<Applied<T>, HostError> {
        conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[COMPACT_JOB.into()])?;
        Ok(Applied { value, alarm: self.next_alarm(conn)? })
    }

    /// How far events may be removed: up to the base, and never past
    ///
    /// - what a route has been sent;
    /// - the floor, while a route this build does not declare has a cursor: it holds copies that
    ///   only its own build can name as a holder's, and may have more to be sent. A rollback and a
    ///   roll forward lose nothing;
    /// - an event an outbox or held row still carries;
    /// - the floor, while a merge key this instance fed has not said that it merged: it may still
    ///   pull any of the history;
    /// - the floor, while a recall waits for the keeper: it hears of a rewrite before it is sent
    ///   the events the rewrite made.
    fn bound(&self, conn: &dyn SqlConn, log: &Compactions, floor: u64) -> Result<Bound, HostError> {
        let mut bound = Bound { at: log.base, pin: None };
        if log.base <= floor {
            return Ok(bound);
        }
        let mut pin = |at: u64, what: String| {
            if at < bound.at {
                bound = Bound { at, pin: Some(what) };
            }
        };
        let declared: BTreeSet<_> = self.tracked_routes()?.into_iter().map(|r| r.target).collect();
        for (target, cursor) in self.read_cursors(conn)? {
            pin(if declared.contains(&target) { cursor.sent() } else { floor }, target);
        }
        for (table, waiting) in [("gesta_outbox", "outbox"), ("gesta_held", "held")] {
            let carried = conn.query(
                &format!(
                    "SELECT MIN(CASE json_extract(body, '$.type')
                         WHEN 'event' THEN json_extract(body, '$.event.seq')
                         WHEN 'sink' THEN json_extract(body, '$.event.seq')
                         WHEN 'project' THEN json_extract(body, '$.seq')
                         WHEN 'control' THEN json_extract(body, '$.control.event.seq') END)
                     FROM {table}"
                ),
                &[],
            )?;
            if let Some(seq) = carried.first().and_then(|row| row.first()?.as_u64()) {
                pin(seq.saturating_sub(1), waiting.to_string());
            }
        }
        let fed = self.query_in(
            conn,
            TableGroup::Backfill,
            "SELECT target, key FROM gesta_fed LIMIT 1",
            &[],
        )?;
        if let Some(row) = fed.first() {
            let cols = Cols::new(row, "fed");
            // The key is an object's name; its cause's is what every other status calls it.
            let key = self.model.parse_object_name(cols.str(1)?);
            let key = key.and_then(|key| key.view_target());
            pin(floor, key.unwrap_or(cols.str(0)?.to_string()));
        }
        if let Some(kit) = self.model.compaction(&self.address.name) {
            let recalled = conn.query(
                "SELECT 1 FROM gesta_outbox WHERE lane = ?1 LIMIT 1",
                &[format!("{}{}", super::KEEPER, kit.name()).into()],
            )?;
            if !recalled.is_empty() {
                pin(floor, "keeper".to_string());
            }
        }
        Ok(bound)
    }

    /// The next page to remove: the archived segment after the floor, whole, or local rows, as
    /// far as the bound. `None` if the bound allows none now, or while the rows after the floor
    /// are being archived.
    fn next_page(&self, conn: &dyn SqlConn) -> Result<Option<Page>, HostError> {
        let log = self.compactions(conn)?;
        let floor = self.floor(conn)?;
        if log.base <= floor {
            return Ok(None);
        }
        let bound = self.bound(conn, &log, floor)?.at;
        if bound <= floor {
            return Ok(None);
        }
        let next = floor.saturating_add(1);
        let segments = self.query_in(
            conn,
            TableGroup::Archive,
            "SELECT log, first, last, count, key, sha256, bytes, sealed FROM gesta_segments
             WHERE log = ?1 AND first <= ?2 AND last >= ?2",
            &[Log::Events.as_str().into(), SqlValue::int(next)],
        )?;
        if let Some(row) = segments.first() {
            let sealed = Cols::new(row, "segment").u64(7)? == 1;
            let segment = Self::segment_from_row(row)?;
            // One that straddles the bound stays, whole, until a later roll-up passes it.
            return Ok((sealed && segment.last <= bound).then_some(Page::Segment(segment)));
        }
        let last = self.page_end(conn, Log::Events, floor, self.limits.compact_rows)?;
        Ok(last.map(|last| Page::Rows { last: last.min(bound) }))
    }

    /// The local events after `after` through `last`.
    fn local_entries(
        &self,
        conn: &dyn SqlConn,
        after: u64,
        last: u64,
    ) -> Result<Vec<HistoryEntry>, HostError> {
        let source = self.stream()?;
        self.log_rows(conn, Log::Events, after.saturating_add(1), last)?
            .iter()
            .map(|row| {
                let event = super::event_from_row(row)?;
                Ok(HistoryEntry { position: event.seq, source: source.clone(), event })
            })
            .collect()
    }

    /// Remember every consumer that was sent one of `events`, about to be removed: a rewrite can
    /// no longer find it from the event.
    fn record_holders(&self, conn: &dyn SqlConn, events: &[StoredEvent]) -> Result<(), HostError> {
        let bases = self.route_bases(conn)?;
        let kit = self.aggregate_kit()?;
        let routes = self.tracked_routes()?;
        let mut holders = BTreeSet::new();
        for event in events {
            let event = kit.upcast(event.clone())?;
            for route in &routes {
                for outgoing in self.routed_to(&bases, route, &event)? {
                    let key = outgoing.target.object().and_then(Address::view_target);
                    holders.insert(key.unwrap_or_else(|| route.target.clone()));
                }
            }
        }
        self.ensure(conn, TableGroup::Compaction)?;
        for holder in holders {
            conn.exec(
                "INSERT INTO gesta_holders (target) VALUES (?1) ON CONFLICT (target) DO NOTHING",
                &[holder.into()],
            )?;
        }
        Ok(())
    }

    pub(super) fn route_bases(&self, conn: &dyn SqlConn) -> Result<RouteBases, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Compaction,
            "SELECT target, base FROM gesta_route_base",
            &[],
        )?;
        let bases = rows.iter().map(|row| {
            let cols = Cols::new(row, "route base");
            Ok((cols.str(0)?.to_string(), cols.u64(1)?))
        });
        bases.collect::<Result<_, HostError>>().map(RouteBases)
    }

    /// What `route` is sent for `event` of this instance's history, read back through the
    /// upcasters: the one answer discovery, a merge key's pull and removal share.
    pub(super) fn routed_to(
        &self,
        bases: &RouteBases,
        route: &Route,
        event: &StoredEvent,
    ) -> Result<Vec<Outgoing>, HostError> {
        match bases.hears(&route.target, event) {
            true => Ok(self.aggregate_kit()?.route(&route.target, &self.address.key, event)?),
            false => Ok(Vec::new()),
        }
    }
}
