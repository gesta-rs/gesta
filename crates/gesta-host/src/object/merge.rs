//! The merge: how a view key fed by several sources applies their history in one order.
//!
//! A key of a merge target is `new` (no row in `gesta_merging`), `waiting`, `merging` or
//! `done`:
//!
//! - A delivery to a `new` key applies at once and makes it `done`: it comes from a source past
//!   the barrier (a source holds its deliveries until then), when every feed has been
//!   delivered, so a key without feeds has no history.
//! - A feed (history pushed by a lagging source) makes it `waiting`, and is buffered. So is every
//!   delivery while it waits.
//! - The first `Go` (a source past the barrier) makes it `merging`: a background job applies the
//!   buffer in `(hlc, source, seq)` order, pulling a feed's next page from its source whenever a
//!   feed with history left has nothing buffered.
//! - A decision's events are one entry of that order, applied together. An entry one of whose
//!   events must wait (its cause is late, or an earlier event of its source is parked) is parked
//!   whole, as a group ([`super::park`]).
//! - Once every feed's history is applied and the buffer is empty, it is `done`: it answers
//!   `Merged` to every source that sent `Go`, and applies deliveries as they arrive.

use gesta_core::{
    Address, ConsumerKit, Control, DecisionTag, Group, Mark, Member, Message, Millis, ObjectKind,
    Outgoing, Path, StoredEvent, StreamId,
};

use super::{
    ARCHIVE_RETRY, Applied, Cols, HistoryPage, Object,
    park::{Arriving, Staged},
};
use crate::driver::Job;
use crate::observe::Outcome;
use crate::schema::TableGroup;
use crate::{HostError, Note, PullAnswer, PullRequest, SqlConn, SqlValue, archive::SegmentRef};

/// Job: apply a merging key's buffer.
pub(super) const MERGE_JOB: &str = "merge";

const WAITING: &str = "waiting";
const MERGING: &str = "merging";
const DONE: &str = "done";

/// What one merge step did ([`Object::merge`]).
#[derive(Debug, Clone, PartialEq)]
pub enum MergeStep {
    /// Nothing to merge, or the job is not due.
    Idle,
    /// Events were applied and more are left.
    More,
    /// A feed with history left has nothing buffered: pull its next page from the source, then
    /// call again with the answer.
    Pull(PullRequest),
    /// The key has merged every feed's history.
    Done,
}

/// What one pull step did at the source ([`Object::pull`]).
#[derive(Debug, Clone, PartialEq)]
pub enum PullStep {
    Answer(PullAnswer),
    /// The next history is archived: fetch the segment and call again with it.
    Fetch(SegmentRef),
}

impl Object {
    /// Events a view key holds in its merge buffer: history its feeds pushed or it pulled, and
    /// deliveries that arrived while it waited. 0 for any other object. A feed holds at most one
    /// page of history ([`crate::Limits::feed_page`]) at a time: the next is pulled only once
    /// the last is applied.
    pub fn merge_buffer(&self, conn: &dyn SqlConn) -> Result<u64, HostError> {
        self.guard(|| {
            if !self.address.kind.folds_view() || !self.exists(conn)? {
                return Ok(0);
            }
            self.prepare(conn)?;
            let rows =
                self.query_in(conn, TableGroup::Merge, "SELECT COUNT(*) FROM gesta_merge", &[])?;
            rows.first().map_or(Ok(0), |row| Cols::new(row, "merge").u64(0))
        })
    }

    fn merge_state(&self, conn: &dyn SqlConn) -> Result<Option<String>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Merge,
            "SELECT state FROM gesta_merging WHERE id = 1",
            &[],
        )?;
        rows.first().map(|row| Ok(Cols::new(row, "merging").str(0)?.to_string())).transpose()
    }

    fn set_merge_state(&self, conn: &dyn SqlConn, state: &str) -> Result<(), HostError> {
        self.ensure(conn, TableGroup::Merge)?;
        conn.exec(
            "INSERT INTO gesta_merging (id, state) VALUES (1, ?1)
             ON CONFLICT (id) DO UPDATE SET state = excluded.state",
            &[state.into()],
        )?;
        Ok(())
    }

    /// Whether reads of this view key see a prefix: it waits for, or is merging, history.
    pub(super) fn merging(&self, conn: &dyn SqlConn) -> Result<bool, HostError> {
        if self.root_of().is_some() {
            return self.parts_merging(conn);
        }
        if !self.address.kind.folds_view() {
            return Ok(false);
        }
        Ok(matches!(self.merge_state(conn)?.as_deref(), Some(WAITING | MERGING)))
    }

    /// The route target this view key belongs to.
    fn route_target(&self) -> String {
        format!("view:{}", self.address.name)
    }

    /// Whether this object is a key of a merge view: one not keyed by source.
    pub(super) fn is_merge_key(&self) -> bool {
        self.address.kind.folds_view()
            && self.model.plan(&self.route_target()).is_some_and(|plan| plan.path == Path::Merge)
    }

    /// Wake a merging key's job: what it waits for may have arrived.
    pub(super) fn wake_merge(&self, conn: &dyn SqlConn, now: Millis) -> Result<(), HostError> {
        if self.merge_state(conn)?.as_deref() == Some(MERGING) {
            self.schedule_merge(conn, now)?;
        }
        Ok(())
    }

    fn schedule_merge(&self, conn: &dyn SqlConn, now: Millis) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = MIN(due_at, excluded.due_at)",
            &[MERGE_JOB.into(), SqlValue::int(now)],
        )?;
        Ok(())
    }

    /// Buffer `event` of `source`, at its stamp: a decision's events all stand at its last
    /// stamp, so the merge reaches them together. An event the merge took and parked is left
    /// parked: buffered again (its ack was lost), it would be merged apart from its group.
    fn buffer(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        event: &StoredEvent,
        marks: &[Mark],
        group: Option<&Group>,
        history: bool,
    ) -> Result<(), HostError> {
        if self.is_parked(conn, source, event.seq)? {
            return Ok(());
        }
        if let Some(group) = group {
            self.keep_group(conn, source, event.seq, group)?;
        }
        if !marks.is_empty() {
            self.ensure(conn, TableGroup::Merge)?;
            conn.exec(
                "INSERT INTO gesta_merge_marks (source, seq, marks) VALUES (?1, ?2, ?3)
                 ON CONFLICT (source, seq) DO NOTHING",
                &[
                    source.to_string().into(),
                    SqlValue::int(event.seq),
                    serde_json::to_string(marks).map_err(HostError::corrupt)?.into(),
                ],
            )?;
        }
        let body = serde_json::to_string(event).map_err(HostError::corrupt)?;
        self.ensure(conn, TableGroup::Merge)?;
        conn.exec(
            "INSERT INTO gesta_merge (source, seq, hlc, history, event) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (source, seq) DO UPDATE SET history = MAX(history, excluded.history)",
            &[
                source.to_string().into(),
                SqlValue::int(event.seq),
                SqlValue::int(event.meta.stamp()),
                i64::from(history).into(),
                body.into(),
            ],
        )?;
        Ok(())
    }

    /// A delivery to a merge view's key: `None` if it applies now (the key is `done`, or `new`,
    /// which it makes `done`); else it is buffered.
    pub(super) fn buffer_unless_done(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        event: &StoredEvent,
        marks: &[Mark],
        group: Option<&Group>,
        now: Millis,
    ) -> Result<Option<Applied<Note>>, HostError> {
        match self.merge_state(conn)?.as_deref() {
            Some(DONE) => return Ok(None),
            None => {
                self.set_merge_state(conn, DONE)?;
                return Ok(None);
            }
            Some(MERGING) => self.schedule_merge(conn, now)?,
            Some(_) => {}
        }
        self.check_storage(conn)?;
        self.buffer(conn, source, event, marks, group, false)?;
        Ok(Some(Applied { value: Note::Applied, alarm: self.next_alarm(conn)? }))
    }

    /// The merge messages a view key receives: `Feed`, `FeedEnd`, `Go`.
    pub(super) fn merge_control(
        &self,
        conn: &dyn SqlConn,
        control: &Control,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        let kit = self.consumer_kit()?;
        self.prepare(conn)?;
        let state = self.merge_state(conn)?;
        let done = state.as_deref() == Some(DONE);
        match control {
            // A feed reaching a key that finished merging (a source listed late, or a rollback
            // gap) applies at once, out of merge order.
            Control::Feed { source, event } if done => self.apply_events(
                conn,
                kit,
                &[(source.clone(), event.clone(), Vec::new(), None)],
                now,
            ),
            Control::Feed { source, event } => {
                if self.is_duplicate(conn, source, event.seq)? {
                    return Ok(Applied::new(Note::Duplicate));
                }
                self.check_storage(conn)?;
                self.ensure(conn, TableGroup::Merge)?;
                conn.exec(
                    "INSERT INTO gesta_feeds (source, cursor) VALUES (?1, ?2)
                     ON CONFLICT (source) DO UPDATE SET cursor = MAX(cursor, excluded.cursor)",
                    &[source.to_string().into(), SqlValue::int(event.seq)],
                )?;
                self.buffer(conn, source, event, &[], None, true)?;
                match state.as_deref() {
                    None => self.set_merge_state(conn, WAITING)?,
                    Some(MERGING) => self.schedule_merge(conn, now)?,
                    Some(_) => {}
                }
                let feeds = self.query_in(
                    conn,
                    TableGroup::Merge,
                    "SELECT COUNT(*) FROM gesta_feeds",
                    &[],
                )?;
                let feeds = feeds.first().map(|row| Cols::new(row, "feeds").u64(0)).transpose()?;
                let outbox = self.hot_report(conn, feeds.unwrap_or(0))?;
                self.enqueue(conn, &outbox, now)?;
                Ok(Applied { value: Note::Applied, alarm: self.next_alarm(conn)? })
            }
            Control::FeedEnd { until, more_after, .. }
                if done && more_after.is_none_or(|after| after >= *until) =>
            {
                Ok(Applied::new(Note::Duplicate))
            }
            // A key that finished merging was pushed the first page of a longer history: it
            // merges again, to pull the rest.
            Control::FeedEnd { source, until, more_after } => {
                let (cursor, more) = match more_after {
                    Some(after) => (SqlValue::int(*after), i64::from(after < until)),
                    None => (SqlValue::Null, 0),
                };
                self.ensure(conn, TableGroup::Merge)?;
                conn.exec(
                    "INSERT INTO gesta_feeds (source, until, cursor, more)
                     VALUES (?1, ?2, COALESCE(?3, 0), ?4)
                     ON CONFLICT (source) DO UPDATE SET until = excluded.until,
                        cursor = COALESCE(?3, cursor), more = excluded.more",
                    &[source.to_string().into(), SqlValue::int(*until), cursor, more.into()],
                )?;
                match state.as_deref() {
                    None => self.set_merge_state(conn, WAITING)?,
                    Some(DONE) => {
                        self.set_merge_state(conn, MERGING)?;
                        self.schedule_merge(conn, now)?;
                    }
                    Some(MERGING) => self.schedule_merge(conn, now)?,
                    Some(_) => {}
                }
                Ok(Applied { value: Note::Applied, alarm: self.next_alarm(conn)? })
            }
            Control::Go { source } => {
                if done {
                    let alarm = self.enqueue(conn, &[self.merged_message(source)], now)?;
                    return Ok(Applied { value: Note::Applied, alarm });
                }
                self.ensure(conn, TableGroup::Merge)?;
                conn.exec(
                    "INSERT INTO gesta_gos (source) VALUES (?1) ON CONFLICT DO NOTHING",
                    &[source.to_string().into()],
                )?;
                // The first `Go` starts the merge: every feed this key will be given is here.
                self.set_merge_state(conn, MERGING)?;
                self.schedule_merge(conn, now)?;
                Ok(Applied { value: Note::Applied, alarm: self.next_alarm(conn)? })
            }
            _ => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "this backfill message",
            }),
        }
    }

    /// `Hot` to the run, once, when this key's feeds pass the threshold.
    fn hot_report(&self, conn: &dyn SqlConn, feeds: u64) -> Result<Vec<Outgoing>, HostError> {
        if feeds <= self.limits.hot_feeds {
            return Ok(Vec::new());
        }
        let first = self.query_in(
            conn,
            TableGroup::Merge,
            "UPDATE gesta_merging SET hot = 1 WHERE id = 1 AND hot = 0 RETURNING hot",
            &[],
        )?;
        let Some(run) = Address::run(&self.route_target()) else { return Ok(Vec::new()) };
        if first.is_empty() {
            return Ok(Vec::new());
        }
        Ok(vec![Outgoing {
            target: run.into(),
            message: Message::Control { control: Control::Hot { key: self.name.clone(), feeds } },
        }])
    }

    fn merged_message(&self, source: &StreamId) -> Outgoing {
        Outgoing {
            target: Address::aggregate(source.aggregate.as_str(), source.id.as_str()).into(),
            message: Message::Control {
                control: Control::Merged { target: self.route_target(), key: self.name.clone() },
            },
        }
    }

    /// One step of a merging key's job, when it is due: store `pulled` (a source's answer to the
    /// pull the last step asked for) if the feed is still where it asked from, then apply up to
    /// [`crate::Limits::merge_rows`] buffered events in `(hlc, source, seq)` order. It stops at a
    /// feed with history left and nothing buffered ([`MergeStep::Pull`]), and at a feed whose
    /// `FeedEnd` has not arrived. Once every feed's history is applied and the buffer is empty,
    /// the key is `done` and answers `Merged` to each source that sent `Go`.
    pub fn merge(
        &self,
        conn: &dyn SqlConn,
        pulled: Option<&PullAnswer>,
        now: Millis,
    ) -> Result<Applied<MergeStep>, HostError> {
        self.guard(|| {
            if !self.address.kind.folds_view() || !self.exists(conn)? {
                return Ok(Applied::new(MergeStep::Idle));
            }
            self.prepare(conn)?;
            let job =
                conn.query("SELECT due_at FROM gesta_jobs WHERE name = ?1", &[MERGE_JOB.into()])?;
            match job.first() {
                Some(row) if Cols::new(row, "merge job").u64(0)? <= now => {}
                _ => return Ok(Applied::new(MergeStep::Idle)),
            }
            if self.merge_state(conn)?.as_deref() != Some(MERGING) {
                conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[MERGE_JOB.into()])?;
                return Ok(Applied { value: MergeStep::Idle, alarm: self.next_alarm(conn)? });
            }
            self.job_step(Job::Merge, Outcome::Succeeded);
            if let Some(answer) = pulled {
                self.store_pull(conn, answer)?;
            }
            let kit = self.consumer_kit()?;
            let mut batch: Vec<Entry> = Vec::new();
            let mut taken = 0usize;
            let mut blocked = None;
            while taken < self.limits.merge_rows.max(1) {
                if let Some(feed) = self.blocking_feed(conn)? {
                    blocked = Some(feed);
                    break;
                }
                let next = self.query_in(
                    conn,
                    TableGroup::Merge,
                    "SELECT source, seq, event FROM gesta_merge ORDER BY hlc, source, seq LIMIT 1",
                    &[],
                )?;
                let Some(row) = next.first() else { break };
                let cols = Cols::new(row, "merge buffer");
                let source = StreamId::parse(cols.str(0)?)
                    .ok_or_else(|| HostError::corrupt("a buffered event's source"))?;
                let seq = cols.u64(1)?;
                // A decision's events are one entry, taken together whatever the cap: the batch
                // is one transaction, and an event left behind would show part of the decision.
                let event: StoredEvent = cols.decode(2)?;
                if let Some(decision) = &event.meta.decision {
                    match self.entry(conn, decision)? {
                        Ok(entry) => {
                            taken = taken.saturating_add(entry.events.len());
                            batch.push(entry);
                        }
                        Err(why) => {
                            blocked = Some(why);
                            break;
                        }
                    }
                    continue;
                }
                let Some(single) = self.unbuffer(conn, &source, seq)? else { break };
                taken = taken.saturating_add(1);
                batch.push(Entry { events: vec![single], group: None, held: false });
            }
            let mut alarm = if batch.is_empty() {
                None
            } else {
                self.apply_entries(conn, kit, &batch, now)?.alarm
            };
            let step = match blocked {
                Some(Blocked::Pull(request)) => MergeStep::Pull(request),
                Some(Blocked::FeedEnd | Blocked::Member) => {
                    // The `FeedEnd` or the member on its way reschedules the job.
                    self.job_outcome(Outcome::Deferred);
                    conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[MERGE_JOB.into()])?;
                    MergeStep::Idle
                }
                None if taken >= self.limits.merge_rows.max(1) => MergeStep::More,
                None => {
                    self.finish_merge(conn, now)?;
                    MergeStep::Done
                }
            };
            self.job_items(taken as u64);
            alarm = alarm.or(self.next_alarm(conn)?);
            Ok(Applied { value: step, alarm })
        })
    }

    /// The first feed the merge cannot pass: one whose `FeedEnd` has not arrived, or one with
    /// history left to pull and none of it buffered (its unbuffered history could order before
    /// anything else buffered).
    fn blocking_feed(&self, conn: &dyn SqlConn) -> Result<Option<Blocked>, HostError> {
        let waiting = self.query_in(
            conn,
            TableGroup::Merge,
            "SELECT 1 FROM gesta_feeds WHERE until IS NULL LIMIT 1",
            &[],
        )?;
        if !waiting.is_empty() {
            return Ok(Some(Blocked::FeedEnd));
        }
        let rows = self.query_in(
            conn,
            TableGroup::Merge,
            "SELECT f.source, f.cursor, f.until FROM gesta_feeds f
             WHERE f.more = 1 AND NOT EXISTS
                (SELECT 1 FROM gesta_merge m WHERE m.source = f.source AND m.history = 1)
             ORDER BY f.source LIMIT 1",
            &[],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "feed");
        let source =
            StreamId::parse(cols.str(0)?).ok_or_else(|| HostError::corrupt("a feed's source"))?;
        Ok(Some(Blocked::Pull(PullRequest {
            target: self.route_target(),
            key: self.name.clone(),
            source,
            after: cols.u64(1)?,
            until: cols.u64(2)?,
            limit: self.limits.feed_page.max(1),
        })))
    }

    /// Keep a pull's answer if the feed is still at the position it asked from: a retried or
    /// late answer finds the cursor moved, and is dropped. So is one the source gave before a
    /// rewrite the key has since heard of: it holds versions the rewrite replaced.
    fn store_pull(&self, conn: &dyn SqlConn, answer: &PullAnswer) -> Result<(), HostError> {
        let source = answer.source.to_string();
        let heard = self.query_in(
            conn,
            TableGroup::Merge,
            "SELECT ordinal FROM gesta_feed_rewrites WHERE source = ?1",
            &[source.as_str().into()],
        )?;
        if let Some(row) = heard.first()
            && Cols::new(row, "feed rewrites").u64(0)? > answer.rewrites
        {
            return Ok(());
        }
        let rows = self.query_in(
            conn,
            TableGroup::Merge,
            "SELECT cursor, until FROM gesta_feeds WHERE source = ?1 AND more = 1",
            &[source.as_str().into()],
        )?;
        let Some(row) = rows.first() else { return Ok(()) };
        let cols = Cols::new(row, "feed");
        let (cursor, until) = (cols.u64(0)?, cols.u64(1)?);
        if cursor != answer.after || answer.reached <= cursor {
            return Ok(());
        }
        self.check_storage(conn)?;
        for event in &answer.events {
            if event.seq > cursor && event.seq <= until {
                self.buffer(conn, &answer.source, event, &[], None, true)?;
            }
        }
        let more = !answer.done && answer.reached < until;
        self.change_in(
            conn,
            TableGroup::Merge,
            "UPDATE gesta_feeds SET cursor = ?1, more = ?2 WHERE source = ?3",
            &[SqlValue::int(answer.reached.min(until)), i64::from(more).into(), source.into()],
        )?;
        Ok(())
    }

    fn finish_merge(&self, conn: &dyn SqlConn, now: Millis) -> Result<(), HostError> {
        self.set_merge_state(conn, DONE)?;
        let gos =
            self.query_in(conn, TableGroup::Merge, "DELETE FROM gesta_gos RETURNING source", &[])?;
        let mut outbox = Vec::new();
        for row in &gos {
            let source = StreamId::parse(Cols::new(row, "go").str(0)?)
                .ok_or_else(|| HostError::corrupt("a go's source"))?;
            outbox.push(self.merged_message(&source));
        }
        self.change_in(conn, TableGroup::Merge, "DELETE FROM gesta_feeds", &[])?;
        self.change_in(conn, TableGroup::Merge, "DELETE FROM gesta_feed_rewrites", &[])?;
        conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[MERGE_JOB.into()])?;
        self.enqueue(conn, &outbox, now)?;
        Ok(())
    }

    /// A merge key's request for this source's history ([`PullRequest`]): read-only, and
    /// refused with `Rewriting` while the source rewrites its history, and with `UnknownTarget`
    /// by a build that does not declare the view: it cannot say which events are the key's. Reads at
    /// most [`crate::Limits::discover_rows`] history rows after `after` and through `until`,
    /// local or from `fetched` (the archived segment an earlier call asked for), upcasts and
    /// routes them as the commits did, and answers the key's events, at most `limit`. History
    /// through `until` never changes, so a repeated pull is harmless.
    pub fn pull(
        &self,
        conn: &dyn SqlConn,
        request: &PullRequest,
        fetched: Option<(&SegmentRef, Option<&[u8]>)>,
    ) -> Result<PullStep, HostError> {
        self.guard(|| {
            if self.address.kind != ObjectKind::Aggregate || !self.exists(conn)? {
                return Err(HostError::UnknownObject(self.name.clone()));
            }
            self.prepare(conn)?;
            // Half-rewritten history is no answer: the key asks again once the rewrite ends.
            self.refuse_if_rewriting(conn)?;
            if !self.declares(&request.target) {
                return Err(HostError::UnknownTarget {
                    object: self.name.clone(),
                    target: request.target.clone(),
                });
            }
            let rows = self.limits.discover_rows.max(1);
            let after = request.after;
            let next = after.saturating_add(1);
            let cached =
                fetched.filter(|(segment, _)| (segment.first..=segment.last).contains(&next));
            let entries = match cached {
                Some((segment, bytes)) => self.read_segment(segment, bytes, after, rows)?,
                None => match self.history_page(conn, after, rows)? {
                    HistoryPage::Local(entries) => entries,
                    HistoryPage::Archived(segment) => return Ok(PullStep::Fetch(segment)),
                },
            };
            let kit = self.aggregate_kit()?;
            let bases = self.route_bases(conn)?;
            let routes = self.tracked_routes()?;
            let route = routes.iter().find(|route| route.target == request.target);
            let mut events = Vec::new();
            let mut reached = after;
            for entry in entries {
                if entry.position > request.until {
                    break;
                }
                let event = kit.upcast(entry.event)?;
                let routed = match route {
                    Some(route) => self.routed_to(&bases, route, &event)?,
                    None => Vec::new(),
                };
                for outgoing in routed {
                    if self.model.target_name(&outgoing.target) == request.key
                        && let Message::Event { event, .. } = outgoing.message
                    {
                        events.push(event);
                    }
                }
                reached = entry.position;
                if events.len() >= request.limit.max(1) {
                    break;
                }
            }
            if reached == after && after < request.until {
                return Err(HostError::corrupt(format!(
                    "{} found no history after {after} for a pull through {}",
                    self.name, request.until
                )));
            }
            Ok(PullStep::Answer(PullAnswer {
                source: StreamId::new(self.address.name.as_str(), self.address.key.as_str()),
                after,
                events,
                reached,
                done: reached >= request.until,
                rewrites: self.rewrites(conn)?,
            }))
        })
    }

    /// A pull that could not read an archived segment: the merge waits and tries again.
    pub fn pull_failed(&self, conn: &dyn SqlConn, now: Millis) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            conn.exec(
                "UPDATE gesta_jobs SET due_at = ?1 WHERE name = ?2",
                &[SqlValue::int(now.saturating_add(ARCHIVE_RETRY)), MERGE_JOB.into()],
            )?;
            Ok(Applied { value: (), alarm: self.next_alarm(conn)? })
        })
    }

    /// Whether this consumer already applied event `seq` of `source`.
    pub(super) fn is_duplicate(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
    ) -> Result<bool, HostError> {
        let checkpoint = conn.query(
            "SELECT seq FROM gesta_checkpoints WHERE source = ?1",
            &[source.to_string().into()],
        )?;
        match checkpoint.first() {
            Some(row) => Ok(seq <= Cols::new(row, "checkpoint").u64(0)?),
            None => Ok(false),
        }
    }

    /// Apply `events` in order, in this transaction: each one not yet applied is folded into the
    /// state, recorded in the inbox (views) and checkpointed, and what it causes is staged. A
    /// view key parks an event whose causes it has not applied, and releases what becomes ready
    /// ([`super::park`]). `Duplicate` if every one had been applied.
    pub(super) fn apply_events(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        events: &[Arriving],
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        let applied = self.apply_each(conn, kit, events, now)?;
        let mut notes = applied.value.into_iter();
        let note = notes.find(|note| *note != Note::Duplicate).unwrap_or(Note::Duplicate);
        Ok(Applied { value: note, alarm: applied.alarm })
    }

    /// As [`Object::apply_events`]. Returns what became of each event: applied (or dead-lettered
    /// here), parked, or a duplicate.
    pub(super) fn apply_each(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        events: &[Arriving],
        now: Millis,
    ) -> Result<Applied<Vec<Note>>, HostError> {
        self.check_storage(conn)?;
        let mut current = self.load_consumer(conn, kit)?;
        let before = current.state.clone();
        let mut staged = Staged::default();
        let mut notes = Vec::with_capacity(events.len());
        for (source, event, marks, group) in events {
            let (applied, parked, dead) = (staged.applied, staged.parked, staged.dead);
            let group = group.as_ref();
            let staged = &mut staged;
            self.place(conn, kit, &mut current, staged, source, event, marks, group, false, now)?;
            notes.push(match () {
                () if staged.applied > applied || staged.dead > dead => Note::Applied,
                () if staged.parked > parked => Note::Parked,
                () => Note::Duplicate,
            });
        }
        if staged.applied > 0 || staged.dead > 0 {
            self.release_parked(conn, kit, &mut current, &mut staged, now)?;
        }
        let applied = self.finish_applying(conn, &current, &before, staged, now)?;
        Ok(Applied { value: notes, alarm: applied.alarm })
    }

    /// Apply the merge's `entries` in order, in this transaction, as [`Object::apply_each`] does
    /// deliveries, but the key holds them: it gives up what the view cannot apply. A decision's
    /// events are applied without their group, and so never parked, if all of them are ready;
    /// else each carries it, and the key applies, parks or dead-letters them together.
    fn apply_entries(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        entries: &[Entry],
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        self.check_storage(conn)?;
        let mut current = self.load_consumer(conn, kit)?;
        let before = current.state.clone();
        let mut staged = Staged::default();
        for entry in entries {
            let staged = &mut staged;
            if let Some(group) = &entry.group {
                if !entry.held && self.ready(conn, staged, &entry.events)? {
                    let mut events = Vec::with_capacity(entry.events.len());
                    for (source, event, marks, _) in &entry.events {
                        if !self.is_applied(conn, staged, source, event.seq)? {
                            events.push((source.clone(), event.clone(), marks.clone()));
                        }
                    }
                    let tx = Some(group.tx.as_str());
                    self.apply_held(conn, kit, &mut current, staged, events, tx, now)?;
                    continue;
                }
                self.regroup(conn, &entry.events, group)?;
            }
            let group = entry.group.as_ref();
            for (source, event, marks, _) in &entry.events {
                self.place(
                    conn,
                    kit,
                    &mut current,
                    staged,
                    source,
                    event,
                    marks,
                    group,
                    true,
                    now,
                )?;
            }
        }
        // An event dead-lettered here can leave parked ones of its decision to give up.
        if staged.applied > 0 || staged.dead > 0 {
            self.release_parked(conn, kit, &mut current, &mut staged, now)?;
        }
        self.finish_applying(conn, &current, &before, staged, now)
    }
}

/// What the merge takes from the buffer at once: one event, or a decision's events here.
struct Entry {
    /// In `(hlc, stream, seq)` order.
    events: Vec<Arriving>,
    /// A decision's: its events here, with those of it the key parked or was told are dead.
    group: Option<Group>,
    /// Some of the group is parked or dead already, so the events cannot be applied by
    /// themselves.
    held: bool,
}

impl Object {
    /// The decision `decision`'s events buffered here, in `(hlc, stream, seq)` order, once every
    /// one of them that reaches this key is here; else why not. A part's events are all here
    /// once its source's feed is past them (or holds no more history, or does not exist), and
    /// every member a live delivery's group names is here, parked, applied or dead-lettered.
    fn entry(
        &self,
        conn: &dyn SqlConn,
        decision: &DecisionTag,
    ) -> Result<Result<Entry, Blocked>, HostError> {
        for span in &decision.parts {
            let feed = self.query_in(
                conn,
                TableGroup::Merge,
                "SELECT cursor, until, more FROM gesta_feeds WHERE source = ?1",
                &[span.stream.to_string().into()],
            )?;
            let Some(row) = feed.first() else { continue };
            let cols = Cols::new(row, "feed");
            let (cursor, until, more) = (cols.u64(0)?, cols.u64(1)?, cols.u64(2)? == 1);
            if more && cursor < span.last {
                return Ok(Err(Blocked::Pull(PullRequest {
                    target: self.route_target(),
                    key: self.name.clone(),
                    source: span.stream.clone(),
                    after: cursor,
                    until,
                    limit: self.limits.feed_page.max(1),
                })));
            }
        }
        let rows = self.query_in(
            conn,
            TableGroup::Merge,
            "SELECT source, seq, event FROM gesta_merge WHERE hlc = ?1",
            &[SqlValue::int(decision.hlc)],
        )?;
        let mut members = Vec::with_capacity(rows.len());
        for row in &rows {
            let cols = Cols::new(row, "merge buffer");
            let event: StoredEvent = cols.decode(2)?;
            if event.meta.decision.as_ref().is_some_and(|tag| tag.tx == decision.tx) {
                let source = StreamId::parse(cols.str(0)?)
                    .ok_or_else(|| HostError::corrupt("a buffered event's source"))?;
                members.push((source, cols.u64(1)?));
            }
        }
        // Members a live delivery names that are not in the buffer, but parked or dead.
        let mut others: Vec<Member> = Vec::new();
        for (source, seq) in &members {
            let Some(group) = self.group_of(conn, source, *seq)? else { continue };
            for member in group.members {
                let (source, seq) = (&member.source, member.seq);
                let buffered = self.query_in(
                    conn,
                    TableGroup::Merge,
                    "SELECT 1 FROM gesta_merge WHERE source = ?1 AND seq = ?2",
                    &[source.to_string().into(), SqlValue::int(seq)],
                )?;
                if !buffered.is_empty()
                    || self.is_duplicate(conn, source, seq)?
                    || others.contains(&member)
                {
                    continue;
                }
                if !self.is_parked(conn, source, seq)? && !self.is_skipped(conn, source, seq)? {
                    return Ok(Err(Blocked::Member));
                }
                others.push(member);
            }
        }
        let mut events = Vec::with_capacity(members.len());
        for (source, seq) in &members {
            if let Some(event) = self.unbuffer(conn, source, *seq)? {
                events.push(event);
            }
        }
        events
            .sort_by(|(a, x, ..), (b, y, ..)| (x.meta.hlc, a, x.seq).cmp(&(y.meta.hlc, b, y.seq)));
        let held = !others.is_empty();
        let here = events
            .iter()
            .map(|(source, event, ..)| Member { source: source.clone(), seq: event.seq });
        let members: Vec<Member> = here.chain(others).collect();
        // An event alone here has nothing to wait for but its own causes.
        let group = (members.len() > 1).then(|| Group { tx: decision.tx.clone(), members });
        Ok(Ok(Entry { events, group, held }))
    }

    /// Take event `seq` of `source` out of the merge buffer, with its marks and its group.
    fn unbuffer(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
    ) -> Result<Option<Arriving>, HostError> {
        let taken = self.query_in(
            conn,
            TableGroup::Merge,
            "DELETE FROM gesta_merge WHERE source = ?1 AND seq = ?2 RETURNING event",
            &[source.to_string().into(), SqlValue::int(seq)],
        )?;
        let Some(row) = taken.first() else { return Ok(None) };
        let event: StoredEvent = Cols::new(row, "merge buffer").decode(0)?;
        let marks = self.query_in(
            conn,
            TableGroup::Merge,
            "DELETE FROM gesta_merge_marks WHERE source = ?1 AND seq = ?2 RETURNING marks",
            &[source.to_string().into(), SqlValue::int(seq)],
        )?;
        let marks: Vec<Mark> = match marks.first() {
            Some(row) => Cols::new(row, "buffered marks").decode(0)?,
            None => Vec::new(),
        };
        let group = self.query_in(
            conn,
            TableGroup::Park,
            "DELETE FROM gesta_grouped WHERE source = ?1 AND seq = ?2 RETURNING grp",
            &[source.to_string().into(), SqlValue::int(seq)],
        )?;
        let group = group.first().map(|row| Cols::new(row, "group").decode(0)).transpose()?;
        Ok(Some((source.clone(), event, marks, group)))
    }
}

/// Why a merge step stopped short.
enum Blocked {
    Pull(PullRequest),
    FeedEnd,
    /// A decision's live delivery names a member that has not arrived.
    Member,
}
