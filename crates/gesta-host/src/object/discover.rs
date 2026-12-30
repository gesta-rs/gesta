//! Catch-up cursors and discovery: how an aggregate instance brings a view or projection that
//! missed its history up to date.
//!
//! Each instance keeps a cursor per route (`gesta_routed`). A route with no cursor on an
//! instance with history, or whose cursor stopped short of the version (commits ran on a build
//! without it), is `lagging`: commits drop their deliveries to it, and a background job,
//! `discover`, reads the history after the cursor a page at a time, routes it for that route
//! alone, and stages the deliveries in the outbox. The step whose page reaches the version
//! switches the route live in the same transaction, so every later live delivery queues behind
//! the history in the same lane: the consumer sees neither a gap nor an overlap.
//!
//! A merge route (a view not keyed by source) differs: discovery pushes each key the first
//! [`crate::Limits::feed_page`] events of its share (`Feed`), the key pulls the rest, and the
//! switch makes the route `holding`, with a `FeedEnd` to each fed key. A holding route keeps its
//! live deliveries in `gesta_held` until the run's barrier has passed: then the instance
//! moves them to the outbox, sends `Go` to every key it fed, and turns live (`control.rs`). A
//! new instance starts holding for every merge route.

use std::collections::{BTreeMap, BTreeSet};

use gesta_core::{
    Address, Control, Counts, Message, Millis, ObjectKind, Outgoing, Path, Route, StreamId, Target,
};
use serde::{Deserialize, Serialize};

use super::{ARCHIVE_RETRY, Applied, Cols, HistoryPage, Object};
use crate::driver::Job;
use crate::observe::Outcome;
use crate::schema::TableGroup;
use crate::{HostError, STORAGE_FULL_RETRY, SqlConn, SqlValue, archive::SegmentRef};

/// Past every outbox id, and exact as the JavaScript number a Durable Object's SQL is given.
const EVERY_ENTRY: u64 = (1 << 53) - 1;

/// Job: route missing history to lagging routes.
pub(super) const DISCOVER_JOB: &str = "discover";

pub(super) const LAGGING: &str = "lagging";
pub(super) const HOLDING: &str = "holding";
pub(super) const LIVE: &str = "live";

/// A route's catch-up cursor in one aggregate instance ([`Object::cursors`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "lowercase")]
pub enum Cursor {
    /// History is missing at the route. Discovery has routed it through position `through`;
    /// commits drop their deliveries to it meanwhile.
    Lagging { through: u64 },
    /// Every event through version `seq` has been routed, those after discovery's end held until
    /// the route's run says its barrier has passed.
    Holding { seq: u64 },
    /// Every event through version `seq` has been routed.
    Live { seq: u64 },
}

impl Cursor {
    /// The last position the route may have been sent.
    pub(super) fn sent(self) -> u64 {
        match self {
            Cursor::Lagging { through } => through,
            Cursor::Holding { seq } | Cursor::Live { seq } => seq,
        }
    }
}

/// What one discovery step did ([`Object::discover`]).
#[derive(Debug, Clone, PartialEq)]
pub enum DiscoverStep {
    /// Nothing to discover, or the job is not due.
    Idle,
    /// A page was routed and more is left.
    More,
    /// The next page is archived: fetch the segment and call again with it.
    Fetch(SegmentRef),
    /// Every route is caught up.
    Done,
    /// Paused, the job due again later: every lagging route has [`crate::Limits::discover_rows`]
    /// messages pending (a drain resumes it), the instance is above [`crate::Limits::soft_mark`],
    /// an archived page could not be read, or a consumer the instance was filling is not declared
    /// by this build.
    Waiting,
}

impl Object {
    /// The routes backfill keeps cursors for: every view and projection this aggregate feeds.
    pub(super) fn tracked_routes(&self) -> Result<Vec<Route>, HostError> {
        Ok(self.aggregate_kit()?.routes())
    }

    fn stream_id(&self) -> StreamId {
        StreamId::new(self.address.name.as_str(), self.address.key.as_str())
    }

    pub(super) fn version(&self, conn: &dyn SqlConn) -> Result<u64, HostError> {
        let rows = conn.query("SELECT version FROM gesta_meta WHERE id = 1", &[])?;
        let row = rows.first().ok_or_else(|| HostError::corrupt("missing meta row"))?;
        Cols::new(row, "meta").u64(0)
    }

    /// Every route's cursor in this instance, by target. Empty for other objects.
    pub fn cursors(&self, conn: &dyn SqlConn) -> Result<BTreeMap<String, Cursor>, HostError> {
        self.guard(|| {
            if self.address.kind != ObjectKind::Aggregate || !self.exists(conn)? {
                return Ok(BTreeMap::new());
            }
            self.prepare(conn)?;
            self.read_cursors(conn)
        })
    }

    pub(super) fn read_cursors(
        &self,
        conn: &dyn SqlConn,
    ) -> Result<BTreeMap<String, Cursor>, HostError> {
        let rows = conn.query("SELECT target, state, seq, through FROM gesta_routed", &[])?;
        let mut cursors = BTreeMap::new();
        for row in &rows {
            let cols = Cols::new(row, "cursor");
            let cursor = match cols.str(1)? {
                LAGGING => Cursor::Lagging { through: cols.u64(3)? },
                HOLDING => Cursor::Holding { seq: cols.u64(2)? },
                LIVE => Cursor::Live { seq: cols.u64(2)? },
                other => return Err(HostError::corrupt(format!("cursor state {other:?}"))),
            };
            cursors.insert(cols.str(0)?.to_string(), cursor);
        }
        Ok(cursors)
    }

    /// The schema 4 upgrade: every route of the running build is live at the current version,
    /// and a view key is `done`. History before the upgrade reached the consumers that existed
    /// then.
    pub(super) fn mark_routes_live(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        if self.address.kind.folds_view() {
            self.ensure(conn, TableGroup::Merge)?;
            conn.exec(
                "INSERT INTO gesta_merging (id, state) VALUES (1, 'done') ON CONFLICT DO NOTHING",
                &[],
            )?;
        }
        if self.address.kind != ObjectKind::Aggregate {
            return Ok(());
        }
        let version = self.version(conn)?;
        for route in self.tracked_routes()? {
            conn.exec(
                "INSERT INTO gesta_routed (target, state, seq, through) VALUES (?1, ?2, ?3, ?3)
                 ON CONFLICT (target) DO NOTHING",
                &[route.target.as_str().into(), LIVE.into(), SqlValue::int(version)],
            )?;
        }
        Ok(())
    }

    /// Bring this instance in line with the running build, at version `before`. It lists
    /// itself in the directory once. A route with no cursor is lagging on an instance with
    /// history; on a new one, it is live (stream) or holding (merge: a key it reaches may still
    /// wait for other sources' history). A cursor that stopped short of `before` turns lagging
    /// from where it stopped. A route that turns lagging joins its run, and discovery is
    /// scheduled while any route lags. Returns the lagging routes, and whether it queued or
    /// scheduled anything (the alarm must be set).
    ///
    /// A route first seen on a compacted instance starts after the base: it is sent the roll-up in
    /// place of the events before it. A retired one loses its cursor ([`gesta_core::ModelBuilder::retire`]).
    fn reconcile_routes(
        &self,
        conn: &dyn SqlConn,
        before: u64,
        now: Millis,
    ) -> Result<(BTreeSet<String>, bool), HostError> {
        let mut cursors = self.read_cursors(conn)?;
        if cursors.keys().any(|target| self.model.retired(target)) {
            for (target, _) in cursors.extract_if(.., |target, _| self.model.retired(target)) {
                self.forget_route(conn, &target)?;
            }
            self.wake_compaction(conn, now)?;
        }
        let mut lagging = BTreeSet::new();
        let mut turned = Vec::new();
        let mut holding = Vec::new();
        for route in self.tracked_routes()? {
            let target = route.target.as_str();
            match cursors.get(target) {
                None => {
                    let state = match (before, route.path) {
                        (0, Path::Stream) => LIVE,
                        (0, Path::Merge) => HOLDING,
                        _ => LAGGING,
                    };
                    if state == HOLDING
                        && let Some(plan) = self.model.plan(target)
                    {
                        holding.push(plan);
                    }
                    let base = self.base(conn)?;
                    conn.exec(
                        "INSERT INTO gesta_routed (target, state, seq, through)
                         VALUES (?1, ?2, 0, ?3)",
                        &[target.into(), state.into(), SqlValue::int(base)],
                    )?;
                    if base > 0 {
                        self.ensure(conn, TableGroup::Compaction)?;
                        conn.exec(
                            "INSERT INTO gesta_route_base (target, base) VALUES (?1, ?2)
                             ON CONFLICT (target) DO UPDATE SET base = excluded.base",
                            &[target.into(), SqlValue::int(base)],
                        )?;
                    }
                    if before > 0 {
                        turned.push(route.target.clone());
                        lagging.insert(route.target);
                    }
                }
                Some(Cursor::Lagging { .. }) => {
                    lagging.insert(route.target);
                }
                Some(Cursor::Live { seq }) if *seq != before => {
                    conn.exec(
                        "UPDATE gesta_routed SET state = ?1, through = ?2 WHERE target = ?3",
                        &[LAGGING.into(), SqlValue::int(*seq), target.into()],
                    )?;
                    turned.push(route.target.clone());
                    lagging.insert(route.target);
                }
                // What it held was never sent: discovery routes it again, from where it ended.
                Some(Cursor::Holding { seq }) if *seq != before => {
                    conn.exec("DELETE FROM gesta_held WHERE route = ?1", &[target.into()])?;
                    conn.exec(
                        "UPDATE gesta_routed SET state = ?1 WHERE target = ?2",
                        &[LAGGING.into(), target.into()],
                    )?;
                    turned.push(route.target.clone());
                    lagging.insert(route.target);
                }
                Some(_) => {}
            }
        }
        let mut outbox = self.list_self(conn, holding, before, now)?;
        outbox.extend(self.join_runs(conn, &turned)?);
        if !lagging.is_empty() {
            // A job already there keeps its time: a commit must not pull a paused discovery
            // back to now.
            conn.exec(
                "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2) ON CONFLICT (name) DO NOTHING",
                &[DISCOVER_JOB.into(), SqlValue::int(now)],
            )?;
        }
        let queued = !outbox.is_empty() || !lagging.is_empty();
        self.enqueue(conn, &outbox, now)?;
        Ok((lagging, queued))
    }

    /// Drop everything kept for route `target`, which the model retired.
    fn forget_route(&self, conn: &dyn SqlConn, target: &str) -> Result<(), HostError> {
        conn.exec("DELETE FROM gesta_routed WHERE target = ?1", &[target.into()])?;
        conn.exec("DELETE FROM gesta_held WHERE route = ?1", &[target.into()])?;
        for (group, sql) in [
            (TableGroup::Backfill, "DELETE FROM gesta_fed WHERE target = ?1"),
            (TableGroup::Compaction, "DELETE FROM gesta_route_base WHERE target = ?1"),
        ] {
            self.change_in(conn, group, sql, &[target.into()])?;
        }
        Ok(())
    }

    /// Whether `route`'s history has been delivered from here: live or holding, with everything
    /// discovery staged for it delivered. Its counts if so.
    pub(super) fn route_settled(
        &self,
        conn: &dyn SqlConn,
        route: &Route,
    ) -> Result<Option<Counts>, HostError> {
        let target = route.target.as_str();
        let rows = conn.query(
            "SELECT state, staged, discovered FROM gesta_routed WHERE target = ?1",
            &[target.into()],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "cursor");
        if cols.str(0)? == LAGGING {
            return Ok(None);
        }
        let staged = cols.u64(1)?;
        if staged > 0 {
            if self.pending_through(conn, route, staged)? > 0 {
                return Ok(None);
            }
            conn.exec("UPDATE gesta_routed SET staged = 0 WHERE target = ?1", &[target.into()])?;
        }
        let keys = self.query_in(
            conn,
            TableGroup::Backfill,
            "SELECT COUNT(*) FROM gesta_fed WHERE target = ?1 AND pushed > 0",
            &[target.into()],
        )?;
        let keys = keys.first().map(|row| Cols::new(row, "fed").u64(0)).transpose()?.unwrap_or(0);
        Ok(Some(Counts { sources: 1, events: cols.u64(2)?, keys, ..Counts::default() }))
    }

    /// Messages still in the outbox on `route`'s lane (every lane, for a merge route, whose
    /// deliveries go to many keys) with ids through `through`.
    fn pending_through(
        &self,
        conn: &dyn SqlConn,
        route: &Route,
        through: u64,
    ) -> Result<u64, HostError> {
        let pending = match self.route_lane(route)? {
            Some(lane) => conn.query(
                "SELECT COUNT(*) FROM gesta_outbox WHERE lane = ?1 AND id <= ?2",
                &[lane.as_str().into(), SqlValue::int(through)],
            )?,
            // Local lanes (timers) deliver to no route: a timer due in a week must not hold
            // discovery back.
            None => conn.query(
                "SELECT COUNT(*) FROM gesta_outbox WHERE id <= ?1 AND lane NOT LIKE '~%'",
                &[SqlValue::int(through)],
            )?,
        };
        let row = pending.first().ok_or_else(|| HostError::corrupt("pending count"))?;
        Cols::new(row, "pending").u64(0)
    }

    /// At commit, from version `before` to `version`: drop the deliveries to lagging routes
    /// (discovery will route those events from history) and advance the others' cursors.
    /// Returns what is left to enqueue, and whether discovery was scheduled.
    pub(super) fn route_commit(
        &self,
        conn: &dyn SqlConn,
        before: u64,
        version: u64,
        outbox: Vec<Outgoing>,
        now: Millis,
    ) -> Result<(Vec<Outgoing>, bool), HostError> {
        if self.address.kind != ObjectKind::Aggregate {
            return Ok((outbox, false));
        }
        let (lagging, queued) = self.reconcile_routes(conn, before, now)?;
        if version != before {
            for route in self.tracked_routes()? {
                if !lagging.contains(&route.target) {
                    conn.exec(
                        "UPDATE gesta_routed SET seq = ?1 WHERE target = ?2",
                        &[SqlValue::int(version), route.target.as_str().into()],
                    )?;
                }
            }
        }
        let held: BTreeSet<String> = self
            .read_cursors(conn)?
            .into_iter()
            .filter(|(_, cursor)| matches!(cursor, Cursor::Holding { .. }))
            .map(|(target, _)| target)
            .collect();
        if lagging.is_empty() && held.is_empty() {
            return Ok((outbox, queued));
        }
        let mut kept = Vec::with_capacity(outbox.len());
        for outgoing in outbox {
            match outgoing.route() {
                Some(route) if lagging.contains(&route) => {}
                Some(route) if held.contains(&route) => self.hold(conn, &route, &outgoing)?,
                _ => kept.push(outgoing),
            }
        }
        Ok((kept, queued))
    }

    /// A delivery from a holding route, kept until the barrier has passed. Checked as the outbox
    /// checks it, so a message that could never be sent fails the commit now.
    fn hold(&self, conn: &dyn SqlConn, route: &str, outgoing: &Outgoing) -> Result<(), HostError> {
        let (target, body) = self.outbox_row(outgoing)?;
        conn.exec(
            "INSERT INTO gesta_held (route, target, body) VALUES (?1, ?2, ?3)",
            &[route.into(), target.into(), body.into()],
        )?;
        Ok(())
    }

    /// The barrier has passed for `route`: what it held moves to the outbox, in order.
    pub(super) fn release(
        &self,
        conn: &dyn SqlConn,
        route: &str,
        now: Millis,
    ) -> Result<(), HostError> {
        let moved = conn.query(
            "INSERT INTO gesta_outbox (target, lane, body, attempts, next_at)
             SELECT target, target, body, 0, ?2 FROM gesta_held WHERE route = ?1 ORDER BY id
             RETURNING id",
            &[route.into(), SqlValue::int(now)],
        )?;
        if moved.is_empty() {
            return Ok(());
        }
        conn.exec("DELETE FROM gesta_held WHERE route = ?1", &[route.into()])?;
        self.schedule_drain(conn, now)
    }

    /// At an alarm or a touch: list this instance if it never was, and start discovery for any
    /// route it has not caught up (one added by a new build, or one an older build skipped).
    /// Returns whether it queued or scheduled anything.
    pub(super) fn check_routes(&self, conn: &dyn SqlConn, now: Millis) -> Result<bool, HostError> {
        if self.address.kind != ObjectKind::Aggregate {
            return Ok(false);
        }
        let version = self.version(conn)?;
        Ok(self.reconcile_routes(conn, version, now)?.1)
    }

    /// Wake this object: an aggregate on an older schema upgrades, lists itself and starts
    /// discovery for any route it has not caught up, as an alarm does. An object that does not
    /// exist is left alone, and nothing is written. Returns whether it exists.
    pub fn touch(&self, conn: &dyn SqlConn, now: Millis) -> Result<Applied<bool>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Applied::new(false));
            }
            self.prepare(conn)?;
            self.check_routes(conn, now)?;
            self.wake_compaction(conn, now)?;
            Ok(Applied { value: true, alarm: self.next_alarm(conn)? })
        })
    }

    /// The outbox lane a stream route's deliveries from this instance take. `None` for a merge
    /// route: its deliveries take one lane per key.
    fn route_lane(&self, route: &Route) -> Result<Option<String>, HostError> {
        if route.path == Path::Merge {
            return Ok(None);
        }
        let target = match (route.target.strip_prefix("view:"), &route.lane) {
            (Some(view), _) => Target::Object(Address::view(view, &self.address.key)),
            (None, Some(lane)) => lane.clone(),
            (None, None) => return Err(HostError::corrupt(format!("route {}", route.target))),
        };
        Ok(Some(self.model.target_name(&target)))
    }

    /// Pause discovery until `until`.
    fn wait_discovery(
        &self,
        conn: &dyn SqlConn,
        until: Millis,
    ) -> Result<Applied<DiscoverStep>, HostError> {
        conn.exec(
            "UPDATE gesta_jobs SET due_at = ?1 WHERE name = ?2",
            &[SqlValue::int(until), DISCOVER_JOB.into()],
        )?;
        self.job_outcome(Outcome::Deferred);
        Ok(Applied { value: DiscoverStep::Waiting, alarm: self.next_alarm(conn)? })
    }

    /// After a drain took messages out of the outbox: a paused discovery may have room again.
    pub(super) fn resume_discovery(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<(), HostError> {
        conn.exec(
            "UPDATE gesta_jobs SET due_at = ?1 WHERE name = ?2 AND due_at > ?1",
            &[SqlValue::int(now), DISCOVER_JOB.into()],
        )?;
        Ok(())
    }

    /// The first lagging route with room in its lane, and where its cursor stands. Otherwise,
    /// when to look again.
    fn next_route(
        &self,
        conn: &dyn SqlConn,
        lagging: &BTreeSet<String>,
        now: Millis,
    ) -> Result<Result<(Route, u64), Millis>, HostError> {
        let cursors = self.read_cursors(conn)?;
        for route in self.tracked_routes()? {
            let Some(Cursor::Lagging { through }) = cursors.get(&route.target) else { continue };
            if !lagging.contains(&route.target) {
                continue;
            }
            let pending = self.pending_through(conn, &route, EVERY_ENTRY)?;
            let pending = usize::try_from(pending).unwrap_or(usize::MAX);
            if pending < self.limits.discover_rows.max(1) {
                return Ok(Ok((route, *through)));
            }
        }
        // Every lane is full: the drain that empties one resumes discovery
        // (`resume_discovery`); this is a backstop.
        Ok(Err(now.saturating_add(self.limits.max_backoff)))
    }

    /// One step of discovery, when its job is due: route the next page of history to the first
    /// lagging route with room in its lane, upcast to the current revisions, exactly as the
    /// commits that stored it would have routed it. The page is local, or read from `fetched`,
    /// the archived segment an earlier step asked for ([`DiscoverStep::Fetch`]), which the
    /// platform may keep passing while it holds pages still to read. The step that reaches the
    /// version switches the route live. Each step is one transaction, and commands commit
    /// between steps.
    pub fn discover(
        &self,
        conn: &dyn SqlConn,
        fetched: Option<(&SegmentRef, Option<&[u8]>)>,
        now: Millis,
    ) -> Result<Applied<DiscoverStep>, HostError> {
        self.guard(|| {
            if self.address.kind != ObjectKind::Aggregate || !self.exists(conn)? {
                return Ok(Applied::new(DiscoverStep::Idle));
            }
            self.prepare(conn)?;
            let job = conn
                .query("SELECT due_at FROM gesta_jobs WHERE name = ?1", &[DISCOVER_JOB.into()])?;
            match job.first() {
                Some(row) if Cols::new(row, "discover job").u64(0)? <= now => {}
                _ => return Ok(Applied::new(DiscoverStep::Idle)),
            }
            self.job_step(Job::Discover, Outcome::Succeeded);
            let version = self.version(conn)?;
            let (lagging, _) = self.reconcile_routes(conn, version, now)?;
            if lagging.is_empty() {
                if self.settle_pokes(conn, now)? {
                    // What it owes is for a consumer of another build: look again later.
                    let again = now.saturating_add(self.limits.max_backoff);
                    return self.wait_discovery(conn, again);
                }
                conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[DISCOVER_JOB.into()])?;
                return Ok(Applied { value: DiscoverStep::Done, alarm: self.next_alarm(conn)? });
            }
            // Backfill never takes an object to where commands are refused: above the soft mark
            // it waits for the drain or archiving to make room.
            if conn.database_size()? >= self.limits.soft_mark() {
                return self.wait_discovery(conn, now.saturating_add(STORAGE_FULL_RETRY));
            }
            let (route, through) = match self.next_route(conn, &lagging, now)? {
                Ok(next) => next,
                Err(until) => return self.wait_discovery(conn, until),
            };
            let rows = self.limits.discover_rows.max(1);
            let next = through.saturating_add(1);
            let cached =
                fetched.filter(|(segment, _)| (segment.first..=segment.last).contains(&next));
            let entries = match cached {
                // Nothing follows a roll-up of no events: the route is caught up as it starts.
                _ if through >= version => Vec::new(),
                Some((segment, bytes)) => match self.read_segment(segment, bytes, through, rows) {
                    Ok(entries) => entries,
                    // Missing or corrupt: try again later, never skip history.
                    Err(HostError::Archive(_)) => {
                        return self.wait_discovery(conn, now.saturating_add(ARCHIVE_RETRY));
                    }
                    Err(error) => return Err(error),
                },
                None => match self.history_page(conn, through, rows)? {
                    HistoryPage::Local(entries) => entries,
                    HistoryPage::Archived(segment) => {
                        return Ok(Applied::new(DiscoverStep::Fetch(segment)));
                    }
                },
            };
            let kit = self.aggregate_kit()?;
            let bases = self.route_bases(conn)?;
            let mut last = through;
            let mut outbox = Vec::new();
            for entry in entries {
                if entry.position != last.saturating_add(1) || entry.position > version {
                    return Err(HostError::corrupt(format!(
                        "discovery for {} expected position {}, read {}",
                        route.target,
                        last.saturating_add(1),
                        entry.position
                    )));
                }
                let event = kit.upcast(entry.event)?;
                for outgoing in self.routed_to(&bases, &route, &event)? {
                    if route.path == Path::Merge {
                        outbox.extend(self.feed(conn, &route.target, outgoing)?);
                    } else {
                        outbox.push(outgoing);
                    }
                }
                last = entry.position;
            }
            if last == through && through < version {
                return Err(HostError::corrupt(format!(
                    "discovery for {} found no history after {through}, version {version}",
                    route.target
                )));
            }
            self.enqueue(conn, &outbox, now)?;
            let target = route.target.as_str();
            conn.exec(
                "UPDATE gesta_routed SET discovered = discovered + ?1 WHERE target = ?2",
                &[SqlValue::int(last.saturating_sub(through)), target.into()],
            )?;
            if !outbox.is_empty() {
                // What a report waits for: everything up to here delivered.
                conn.exec(
                    "UPDATE gesta_routed SET staged = (SELECT MAX(id) FROM gesta_outbox)
                     WHERE target = ?1",
                    &[target.into()],
                )?;
            }
            let caught_up = last >= version;
            let done = caught_up && lagging.len() == 1;
            if done {
                // Before the pokes settle: one that waits for another build sets it again.
                conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[DISCOVER_JOB.into()])?;
            }
            if caught_up {
                // A merge route holds until its run's barrier has passed; each fed key learns
                // where this source's history ends.
                let state = if route.path == Path::Merge { HOLDING } else { LIVE };
                conn.exec(
                    "UPDATE gesta_routed SET state = ?1, seq = ?2, through = ?2 WHERE target = ?3",
                    &[state.into(), SqlValue::int(version), target.into()],
                )?;
                if route.path == Path::Merge {
                    let ends = self.feed_ends(conn, target, version)?;
                    if !ends.is_empty() {
                        self.enqueue(conn, &ends, now)?;
                        conn.exec(
                            "UPDATE gesta_routed SET staged = (SELECT MAX(id) FROM gesta_outbox)
                             WHERE target = ?1",
                            &[target.into()],
                        )?;
                    }
                }
                self.settle_pokes(conn, now)?;
                self.wake_compaction(conn, now)?;
            } else {
                conn.exec(
                    "UPDATE gesta_routed SET through = ?1 WHERE target = ?2",
                    &[SqlValue::int(last), target.into()],
                )?;
            }
            self.job_items(last.saturating_sub(through));
            let step = if done { DiscoverStep::Done } else { DiscoverStep::More };
            Ok(Applied { value: step, alarm: self.next_alarm(conn)? })
        })
    }

    /// A discovered delivery to a merge key: pushed as `Feed` while the key's share is under
    /// [`crate::Limits::feed_page`], else left for the key to pull.
    fn feed(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        outgoing: Outgoing,
    ) -> Result<Option<Outgoing>, HostError> {
        let Outgoing { target: key, message } = outgoing;
        let Message::Event { source, event, .. } = message else {
            return Ok(Some(Outgoing { target: key, message }));
        };
        let name = self.model.target_name(&key);
        let page = i64::try_from(self.limits.feed_page.max(1)).unwrap_or(i64::MAX);
        self.ensure(conn, TableGroup::Backfill)?;
        let pushed = conn.query(
            "INSERT INTO gesta_fed (target, key, pushed, last_pushed) VALUES (?1, ?2, 1, ?3)
             ON CONFLICT (target, key) DO UPDATE SET
                pushed = pushed + (pushed < ?4),
                last_pushed = CASE WHEN pushed < ?4 THEN excluded.last_pushed ELSE last_pushed END,
                more = more OR pushed >= ?4
             RETURNING more",
            &[target.into(), name.into(), SqlValue::int(event.seq), page.into()],
        )?;
        let more = pushed.first().map(|row| Cols::new(row, "fed").u64(0)).transpose()?.unwrap_or(0);
        if more > 0 {
            return Ok(None);
        }
        Ok(Some(Outgoing {
            target: key,
            message: Message::Control { control: Control::Feed { source, event } },
        }))
    }

    /// `FeedEnd` to every key discovery fed for `target`: its history from here runs through
    /// `until`, and the key pulls what it was not pushed.
    fn feed_ends(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        until: u64,
    ) -> Result<Vec<Outgoing>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Backfill,
            "SELECT key, last_pushed, more FROM gesta_fed WHERE target = ?1 AND pushed > 0
             ORDER BY key",
            &[target.into()],
        )?;
        let source = self.stream_id();
        let mut ends = Vec::new();
        for row in &rows {
            let cols = Cols::new(row, "fed");
            let key = self
                .model
                .parse_target(cols.str(0)?)
                .ok_or_else(|| HostError::corrupt("a fed key outside the model"))?;
            let more_after = (cols.u64(2)? > 0).then(|| cols.u64(1)).transpose()?;
            ends.push(Outgoing {
                target: key,
                message: Message::Control {
                    control: Control::FeedEnd { source: source.clone(), until, more_after },
                },
            });
        }
        Ok(ends)
    }
}
