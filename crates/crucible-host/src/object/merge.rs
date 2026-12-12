//! The merge: how a view key fed by several sources applies their history in one order.
//!
//! A key of a merge target is `new` (no row in `crucible_merging`), `waiting`, `merging` or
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
//! - Once every feed's history is applied and the buffer is empty, it is `done`: it answers
//!   `Merged` to every source that sent `Go`, and applies deliveries as they arrive.

use crucible_core::{
    Address, ConsumerKit, Control, Message, Millis, ObjectKind, Outgoing, Path, StoredEvent,
    StreamId,
};

use super::{ARCHIVE_RETRY, Applied, Cols, HistoryPage, Object};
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
            if self.address.kind != ObjectKind::View || !self.exists(conn)? {
                return Ok(0);
            }
            self.prepare(conn)?;
            let rows = conn.query("SELECT COUNT(*) FROM crucible_merge", &[])?;
            let row = rows.first().ok_or_else(|| HostError::corrupt("merge count"))?;
            Cols::new(row, "merge").u64(0)
        })
    }

    fn merge_state(&self, conn: &dyn SqlConn) -> Result<Option<String>, HostError> {
        let rows = conn.query("SELECT state FROM crucible_merging WHERE id = 1", &[])?;
        rows.first().map(|row| Ok(Cols::new(row, "merging").str(0)?.to_string())).transpose()
    }

    fn set_merge_state(&self, conn: &dyn SqlConn, state: &str) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO crucible_merging (id, state) VALUES (1, ?1)
             ON CONFLICT (id) DO UPDATE SET state = excluded.state",
            &[state.into()],
        )?;
        Ok(())
    }

    /// Whether reads of this view key see a prefix: it waits for, or is merging, history.
    pub(super) fn merging(&self, conn: &dyn SqlConn) -> Result<bool, HostError> {
        if self.address.kind != ObjectKind::View {
            return Ok(false);
        }
        Ok(matches!(self.merge_state(conn)?.as_deref(), Some(WAITING | MERGING)))
    }

    /// The route target this view key belongs to.
    fn view_target(&self) -> String {
        format!("view:{}", self.address.name)
    }

    /// Whether this object is a key of a merge view: one not keyed by source.
    pub(super) fn is_merge_key(&self) -> bool {
        self.address.kind == ObjectKind::View
            && self.model.plan(&self.view_target()).is_some_and(|plan| plan.path == Path::Merge)
    }

    fn schedule_merge(&self, conn: &dyn SqlConn, now: Millis) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO crucible_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = MIN(due_at, excluded.due_at)",
            &[MERGE_JOB.into(), SqlValue::int(now)],
        )?;
        Ok(())
    }

    fn buffer(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        event: &StoredEvent,
        history: bool,
    ) -> Result<(), HostError> {
        let body = serde_json::to_string(event).map_err(HostError::corrupt)?;
        conn.exec(
            "INSERT INTO crucible_merge (source, seq, hlc, history, event) VALUES (?1, ?2, ?3, ?4, ?5)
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
        self.buffer(conn, source, event, false)?;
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
            Control::Feed { source, event } if done => {
                self.apply_events(conn, kit, &[(source.clone(), event.clone())], now)
            }
            Control::Feed { source, event } => {
                if self.is_duplicate(conn, source, event.seq)? {
                    return Ok(Applied::new(Note::Duplicate));
                }
                self.check_storage(conn)?;
                conn.exec(
                    "INSERT INTO crucible_feeds (source, cursor) VALUES (?1, ?2)
                     ON CONFLICT (source) DO UPDATE SET cursor = MAX(cursor, excluded.cursor)",
                    &[source.to_string().into(), SqlValue::int(event.seq)],
                )?;
                self.buffer(conn, source, event, true)?;
                match state.as_deref() {
                    None => self.set_merge_state(conn, WAITING)?,
                    Some(MERGING) => self.schedule_merge(conn, now)?,
                    Some(_) => {}
                }
                let feeds = conn.query("SELECT COUNT(*) FROM crucible_feeds", &[])?;
                let feeds = feeds.first().map(|row| Cols::new(row, "feeds").u64(0)).transpose()?;
                let outbox = self.hot_report(conn, feeds.unwrap_or(0))?;
                self.enqueue(conn, &outbox, now)?;
                Ok(Applied { value: Note::Applied, alarm: self.next_alarm(conn)? })
            }
            Control::FeedEnd { .. } if done => Ok(Applied::new(Note::Duplicate)),
            Control::FeedEnd { source, until, more_after } => {
                let (cursor, more) = match more_after {
                    Some(after) => (SqlValue::int(*after), i64::from(after < until)),
                    None => (SqlValue::Null, 0),
                };
                conn.exec(
                    "INSERT INTO crucible_feeds (source, until, cursor, more)
                     VALUES (?1, ?2, COALESCE(?3, 0), ?4)
                     ON CONFLICT (source) DO UPDATE SET until = excluded.until,
                        cursor = COALESCE(?3, cursor), more = excluded.more",
                    &[source.to_string().into(), SqlValue::int(*until), cursor, more.into()],
                )?;
                match state.as_deref() {
                    None => self.set_merge_state(conn, WAITING)?,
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
                conn.exec(
                    "INSERT INTO crucible_gos (source) VALUES (?1) ON CONFLICT DO NOTHING",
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
        let first = conn.query(
            "UPDATE crucible_merging SET hot = 1 WHERE id = 1 AND hot = 0 RETURNING hot",
            &[],
        )?;
        let Some(run) = Address::run(&self.view_target()) else { return Ok(Vec::new()) };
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
                control: Control::Merged { target: self.view_target(), key: self.name.clone() },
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
            if self.address.kind != ObjectKind::View || !self.exists(conn)? {
                return Ok(Applied::new(MergeStep::Idle));
            }
            self.prepare(conn)?;
            let job =
                conn.query("SELECT due_at FROM crucible_jobs WHERE name = ?1", &[MERGE_JOB.into()])?;
            match job.first() {
                Some(row) if Cols::new(row, "merge job").u64(0)? <= now => {}
                _ => return Ok(Applied::new(MergeStep::Idle)),
            }
            if self.merge_state(conn)?.as_deref() != Some(MERGING) {
                conn.exec("DELETE FROM crucible_jobs WHERE name = ?1", &[MERGE_JOB.into()])?;
                return Ok(Applied { value: MergeStep::Idle, alarm: self.next_alarm(conn)? });
            }
            if let Some(answer) = pulled {
                self.store_pull(conn, answer)?;
            }
            let kit = self.consumer_kit()?;
            let mut batch: Vec<(StreamId, StoredEvent)> = Vec::new();
            let mut blocked = None;
            while batch.len() < self.limits.merge_rows.max(1) {
                if let Some(feed) = self.blocking_feed(conn)? {
                    blocked = Some(feed);
                    break;
                }
                let next = conn.query(
                    "SELECT source, seq, event FROM crucible_merge ORDER BY hlc, source, seq LIMIT 1",
                    &[],
                )?;
                let Some(row) = next.first() else { break };
                let cols = Cols::new(row, "merge buffer");
                let source = StreamId::parse(cols.str(0)?)
                    .ok_or_else(|| HostError::corrupt("a buffered event's source"))?;
                let seq = cols.u64(1)?;
                let event: StoredEvent = cols.decode(2)?;
                conn.exec(
                    "DELETE FROM crucible_merge WHERE source = ?1 AND seq = ?2",
                    &[source.to_string().into(), SqlValue::int(seq)],
                )?;
                batch.push((source, event));
            }
            let mut alarm = if batch.is_empty() {
                None
            } else {
                self.apply_events(conn, kit, &batch, now)?.alarm
            };
            let step = match blocked {
                Some(Blocked::Pull(request)) => MergeStep::Pull(request),
                Some(Blocked::FeedEnd) => {
                    // The `FeedEnd` on its way reschedules the job.
                    conn.exec("DELETE FROM crucible_jobs WHERE name = ?1", &[MERGE_JOB.into()])?;
                    MergeStep::Idle
                }
                None if batch.len() >= self.limits.merge_rows.max(1) => MergeStep::More,
                None => {
                    self.finish_merge(conn, now)?;
                    MergeStep::Done
                }
            };
            alarm = alarm.or(self.next_alarm(conn)?);
            Ok(Applied { value: step, alarm })
        })
    }

    /// The first feed the merge cannot pass: one whose `FeedEnd` has not arrived, or one with
    /// history left to pull and none of it buffered (its unbuffered history could order before
    /// anything else buffered).
    fn blocking_feed(&self, conn: &dyn SqlConn) -> Result<Option<Blocked>, HostError> {
        let waiting =
            conn.query("SELECT 1 FROM crucible_feeds WHERE until IS NULL LIMIT 1", &[])?;
        if !waiting.is_empty() {
            return Ok(Some(Blocked::FeedEnd));
        }
        let rows = conn.query(
            "SELECT f.source, f.cursor, f.until FROM crucible_feeds f
             WHERE f.more = 1 AND NOT EXISTS
                (SELECT 1 FROM crucible_merge m WHERE m.source = f.source AND m.history = 1)
             ORDER BY f.source LIMIT 1",
            &[],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "feed");
        let source =
            StreamId::parse(cols.str(0)?).ok_or_else(|| HostError::corrupt("a feed's source"))?;
        Ok(Some(Blocked::Pull(PullRequest {
            target: self.view_target(),
            key: self.name.clone(),
            source,
            after: cols.u64(1)?,
            until: cols.u64(2)?,
            limit: self.limits.feed_page.max(1),
        })))
    }

    /// Keep a pull's answer if the feed is still at the position it asked from: a retried or
    /// late answer finds the cursor moved, and is dropped.
    fn store_pull(&self, conn: &dyn SqlConn, answer: &PullAnswer) -> Result<(), HostError> {
        let source = answer.source.to_string();
        let rows = conn.query(
            "SELECT cursor, until FROM crucible_feeds WHERE source = ?1 AND more = 1",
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
                self.buffer(conn, &answer.source, event, true)?;
            }
        }
        let more = !answer.done && answer.reached < until;
        conn.exec(
            "UPDATE crucible_feeds SET cursor = ?1, more = ?2 WHERE source = ?3",
            &[SqlValue::int(answer.reached.min(until)), i64::from(more).into(), source.into()],
        )?;
        Ok(())
    }

    fn finish_merge(&self, conn: &dyn SqlConn, now: Millis) -> Result<(), HostError> {
        self.set_merge_state(conn, DONE)?;
        let gos = conn.query("DELETE FROM crucible_gos RETURNING source", &[])?;
        let mut outbox = Vec::new();
        for row in &gos {
            let source = StreamId::parse(Cols::new(row, "go").str(0)?)
                .ok_or_else(|| HostError::corrupt("a go's source"))?;
            outbox.push(self.merged_message(&source));
        }
        conn.exec("DELETE FROM crucible_feeds", &[])?;
        conn.exec("DELETE FROM crucible_jobs WHERE name = ?1", &[MERGE_JOB.into()])?;
        self.enqueue(conn, &outbox, now)?;
        Ok(())
    }

    /// A merge key's request for this source's history ([`PullRequest`]): read-only. Reads at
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
            let mut events = Vec::new();
            let mut reached = after;
            for entry in entries {
                if entry.position > request.until {
                    break;
                }
                let event = kit.upcast(entry.event)?;
                for outgoing in kit.route(&request.target, &self.address.key, &event)? {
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
            }))
        })
    }

    /// A pull that could not read an archived segment: the merge waits and tries again.
    pub fn pull_failed(&self, conn: &dyn SqlConn, now: Millis) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            conn.exec(
                "UPDATE crucible_jobs SET due_at = ?1 WHERE name = ?2",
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
            "SELECT seq FROM crucible_checkpoints WHERE source = ?1",
            &[source.to_string().into()],
        )?;
        match checkpoint.first() {
            Some(row) => Ok(seq <= Cols::new(row, "checkpoint").u64(0)?),
            None => Ok(false),
        }
    }

    /// Apply `events` in order, in this transaction: each one not yet applied is folded into the
    /// state, recorded in the inbox (views) and checkpointed, and what it causes is staged.
    /// `Duplicate` if every one had been applied.
    pub(super) fn apply_events(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        events: &[(StreamId, StoredEvent)],
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        self.check_storage(conn)?;
        let mut current = self.load_consumer(conn, kit)?;
        let mut outgoing = Vec::new();
        let mut stamp = 0;
        let mut applied = 0usize;
        for (source, event) in events {
            if self.is_duplicate(conn, source, event.seq)? {
                continue;
            }
            let source_text = source.to_string();
            outgoing.extend(kit.apply(&self.address.key, &mut current.state, source, event)?);
            current.version = current.version.saturating_add(1);
            if kit.kind() == ObjectKind::View {
                let stored = serde_json::to_string(event).map_err(HostError::corrupt)?;
                // The id is the view's version after this row, so ids stay contiguous (and
                // are never reused) when old rows are archived.
                conn.exec(
                    "INSERT INTO crucible_inbox (id, source, seq, event) VALUES (?1, ?2, ?3, ?4)",
                    &[
                        SqlValue::int(current.version),
                        source_text.as_str().into(),
                        SqlValue::int(event.seq),
                        stored.into(),
                    ],
                )?;
            }
            conn.exec(
                "INSERT INTO crucible_checkpoints (source, seq) VALUES (?1, ?2)
                 ON CONFLICT (source) DO UPDATE SET seq = excluded.seq",
                &[source_text.into(), SqlValue::int(event.seq)],
            )?;
            stamp = stamp.max(event.meta.stamp());
            applied += 1;
        }
        if applied == 0 {
            return Ok(Applied::new(Note::Duplicate));
        }
        conn.exec(
            "UPDATE crucible_meta SET version = ?1, state = ?2, hlc = MAX(hlc, ?3) WHERE id = 1",
            &[
                SqlValue::int(current.version),
                self.encode("state", &current.state)?.into(),
                SqlValue::int(stamp),
            ],
        )?;
        let mut alarm = self.enqueue(conn, &outgoing, now)?;
        if self.schedule_archive(conn, now)? {
            alarm = self.next_alarm(conn)?;
        }
        Ok(Applied { value: Note::Applied, alarm })
    }
}

/// Why a merge step stopped short.
enum Blocked {
    Pull(PullRequest),
    FeedEnd,
}
