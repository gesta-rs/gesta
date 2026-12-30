//! A view key hears of a rewrite of events it was sent ([`Message::Rewritten`]): it patches
//! its copies of them in place, then refolds its state in a pass of its own.
//!
//! An entry whose inbox row is archived is kept as pending against each segment that may hold
//! it (`gesta_rewrite_pending`). The pass first writes each such segment's next generation
//! and swaps it in, as an aggregate's rewrite does, then refolds. A recall
//! ([`super::recall`]) goes through the same pass, before the pending rows.
//!
//! The pass runs as the key's `rewrite` job, a page a step, into a staged row
//! (`gesta_rewrite_pass`), while reads answer the state as it was. The step that folds the
//! inbox's last row swaps the state in, in the same transaction. A notice heard during a pass
//! joins the next one, so a rewrite counts as covered (`gesta_rewritten_at`) only once a pass
//! that began after its last notice with something to patch has swapped, and its `done`
//! notice has come.
//!
//! [`Message::Rewritten`]: gesta_core::Message::Rewritten

use std::collections::BTreeMap;

use gesta_core::{Json, Message, Millis, StoredEvent, StreamId};

use super::recall::{HOLDING, Recalling};
use super::rewrite::{REWRITE_JOB, RewriteStep, SegmentPut};
use super::{Applied, Cols, HistoryPage, Object, REFOLD_JOB};
use crate::archive::{self, Log, SegmentRef};
use crate::ingress::SealKeys;
use crate::schema::TableGroup;
use crate::{HostError, Note, SqlConn, SqlValue};

fn text_or_null(text: Option<&str>) -> SqlValue {
    text.map_or(SqlValue::Null, SqlValue::from)
}

/// A row of `gesta_rewrite_pending`: what an archived inbox segment's next generation applies.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Pending {
    segment: u64,
    source: String,
    low: u64,
    high: u64,
    /// The new version, or `None` for a dropped range.
    event: Option<String>,
}

impl Pending {
    /// The row's event, rewritten, if it covers `source`'s `seq`.
    fn apply(&self, source: &str, seq: u64, old: &str) -> Result<Option<String>, HostError> {
        if source != self.source || !(self.low..=self.high).contains(&seq) {
            return Ok(None);
        }
        match &self.event {
            Some(new) => Ok(Some(new.clone())),
            None => {
                let old: StoredEvent = serde_json::from_str(old).map_err(HostError::corrupt)?;
                serde_json::to_string(&old.dropped()).map(Some).map_err(HostError::corrupt)
            }
        }
    }
}

/// What a [`Message::Rewritten`] notice told a view key.
pub(super) struct Notice<'a> {
    pub(super) source: &'a StreamId,
    pub(super) rewrite: &'a str,
    pub(super) ordinal: u64,
    pub(super) entries: &'a [StoredEvent],
    pub(super) dropped_through: Option<u64>,
    pub(super) done: bool,
}

/// The key's tables that hold events by `(source, seq)`, each in an `event` column: what it
/// applied, what waits for a cause, what a merge buffered.
pub(super) const PATCHED: [&str; 3] = ["gesta_inbox", "gesta_parked", "gesta_merge"];

impl Object {
    /// Patch this key's copies of what `notice` says changed, wherever it holds them: an inbox
    /// row keeps its id, a parked or buffered event waits on as its new version, a dead letter
    /// replays it. A delete's events, through `dropped_through`, become dropped events in place.
    ///
    /// A merging key also remembers the notice's ordinal for the source's feed: an answer to a
    /// pull that the source gave before this rewrite is dropped ([`Object::merge`]).
    pub(super) fn rewritten(
        &self,
        conn: &dyn SqlConn,
        notice: &Notice<'_>,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        self.consumer_kit()?;
        self.prepare(conn)?;
        let text = notice.source.to_string();
        self.remember_ordinal(conn, &text, notice.ordinal)?;
        for entry in notice.entries {
            let event = serde_json::to_string(entry).map_err(HostError::corrupt)?;
            for table in PATCHED {
                if !self.holds(conn, table)? {
                    continue;
                }
                conn.exec(
                    &format!("UPDATE {table} SET event = ?3 WHERE source = ?1 AND seq = ?2"),
                    &[text.as_str().into(), SqlValue::int(entry.seq), event.as_str().into()],
                )?;
            }
            let local = conn.query(
                "SELECT 1 FROM gesta_inbox WHERE source = ?1 AND seq = ?2",
                &[text.as_str().into(), SqlValue::int(entry.seq)],
            )?;
            if local.is_empty() {
                self.pend(conn, &text, entry.seq, entry.seq, Some(&event))?;
            }
        }
        // A delete's notices come in seq order: each drops what the last one did not reach.
        let heard = self.query_in(
            conn,
            TableGroup::Heard,
            "SELECT dropped FROM gesta_rewrite_heard WHERE source = ?1 AND rewrite = ?2",
            &[text.as_str().into(), notice.rewrite.into()],
        )?;
        let reached = heard.first().map_or(Ok(0), |row| Cols::new(row, "heard").u64(0))?;
        let dropping = notice.dropped_through.filter(|through| *through > reached);
        if let Some(through) = dropping {
            self.drop_copies(conn, &text, reached.saturating_add(1), through)?;
        }
        let range = dropping.map(|through| (reached.saturating_add(1), through));
        self.patch_dead(conn, notice.source, notice.entries, range)?;
        self.replan_inbox(conn)?;
        let patched = u64::from(!notice.entries.is_empty() || dropping.is_some());
        self.ensure(conn, TableGroup::Heard)?;
        conn.exec(
            "INSERT INTO gesta_rewrite_heard (source, rewrite, heard, done, dropped)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (source, rewrite) DO UPDATE SET heard = heard + excluded.heard,
                 done = MAX(done, excluded.done), dropped = MAX(dropped, excluded.dropped)",
            &[
                text.as_str().into(),
                notice.rewrite.into(),
                SqlValue::int(patched),
                SqlValue::int(u64::from(notice.done)),
                SqlValue::int(dropping.unwrap_or(reached)),
            ],
        )?;
        self.record_covered(conn, now)?;
        if patched > 0 {
            conn.exec(
                "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2) ON CONFLICT (name) DO NOTHING",
                &[REWRITE_JOB.into(), SqlValue::int(now)],
            )?;
        }
        Ok(Applied { value: Note::Applied, alarm: self.next_alarm(conn)? })
    }

    /// A merging key drops an answer to a pull that `source` gave before the rewrite with this
    /// ordinal. Only a merge that feeds from the source keeps it: none, if no merge ran.
    pub(super) fn remember_ordinal(
        &self,
        conn: &dyn SqlConn,
        source: &str,
        ordinal: u64,
    ) -> Result<(), HostError> {
        self.change_in(
            conn,
            TableGroup::Merge,
            "INSERT INTO gesta_feed_rewrites (source, ordinal)
             SELECT ?1, ?2 WHERE EXISTS (SELECT 1 FROM gesta_feeds WHERE source = ?1)
             ON CONFLICT (source) DO UPDATE SET ordinal = MAX(ordinal, excluded.ordinal)",
            &[source.into(), SqlValue::int(ordinal)],
        )
    }

    /// Turn `source`'s events `low..=high` into dropped events wherever this key holds them
    /// locally, and keep the range pending against the archived inbox segments that may hold
    /// them.
    fn drop_copies(
        &self,
        conn: &dyn SqlConn,
        source: &str,
        low: u64,
        high: u64,
    ) -> Result<(), HostError> {
        for table in PATCHED {
            if !self.holds(conn, table)? {
                continue;
            }
            let rows = conn.query(
                &format!(
                    "SELECT seq, event FROM {table} WHERE source = ?1 AND seq BETWEEN ?2 AND ?3"
                ),
                &[source.into(), SqlValue::int(low), SqlValue::int(high)],
            )?;
            for row in &rows {
                let cols = Cols::new(row, "dropped copy");
                let event: StoredEvent = cols.decode(1)?;
                if event.is_dropped() {
                    continue;
                }
                let dropped =
                    serde_json::to_string(&event.dropped()).map_err(HostError::corrupt)?;
                conn.exec(
                    &format!("UPDATE {table} SET event = ?3 WHERE source = ?1 AND seq = ?2"),
                    &[source.into(), SqlValue::int(event.seq), dropped.into()],
                )?;
            }
        }
        self.pend(conn, source, low, high, None)
    }

    /// Keep `source`'s `low..=high` (one event's new version `event`, or a dropped range) as
    /// pending against every sealed inbox segment that may hold it ([`HOLDING`]).
    fn pend(
        &self,
        conn: &dyn SqlConn,
        source: &str,
        low: u64,
        high: u64,
        event: Option<&str>,
    ) -> Result<(), HostError> {
        if !self.has(conn, TableGroup::Archive)? {
            // Nothing archived: no segment to patch.
            return Ok(());
        }
        self.ensure(conn, TableGroup::Heard)?;
        conn.exec(
            &format!(
                "INSERT INTO gesta_rewrite_pending (segment, source, low, high, event)
                 SELECT s.first, ?1, ?2, ?3, ?4 FROM gesta_segments s WHERE {HOLDING}
                 ON CONFLICT (segment, source, low, high) DO UPDATE SET event = excluded.event"
            ),
            &[source.into(), SqlValue::int(low), SqlValue::int(high), text_or_null(event)],
        )?;
        Ok(())
    }

    /// A segment planned and not yet sealed records the hash of its rows: after a patch, plan
    /// it again from the rows as they are, so its write carries the new versions. A seal of
    /// the write planned before no longer matches, and is ignored.
    pub(super) fn replan_inbox(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        let Some(segment) = self.pending_segment(conn, Log::Inbox)? else { return Ok(()) };
        let rows = self.log_rows(conn, Log::Inbox, segment.first, segment.last)?;
        let bytes = archive::encode(&self.name, Log::Inbox, &rows)?;
        let sha256 = archive::sha256_hex(&bytes);
        if sha256 != segment.sha256 {
            self.change_in(conn, TableGroup::Archive,
                "UPDATE gesta_segments SET sha256 = ?2, bytes = ?3 WHERE log = 'inbox' AND first = ?1",
                &[SqlValue::int(segment.first), sha256.into(), SqlValue::int(bytes.len() as u64)],
            )?;
        }
        Ok(())
    }

    /// The archived inbox segment to rewrite next: the first with a pending row or a recall.
    fn next_pending(&self, conn: &dyn SqlConn) -> Result<Option<u64>, HostError> {
        let mut next = None;
        for (group, least) in [
            (TableGroup::Heard, "SELECT MIN(segment) FROM gesta_rewrite_pending"),
            (TableGroup::Recalls, "SELECT MIN(segment) FROM gesta_recall_segments"),
        ] {
            let least = self.query_in(conn, group, least, &[])?;
            let least = least.first().and_then(|row| row.first()?.as_u64());
            next = next.into_iter().chain(least).min();
        }
        Ok(next)
    }

    /// Nothing is left to change in archived inbox segment `first`.
    fn settle_segment(&self, conn: &dyn SqlConn, first: u64) -> Result<(), HostError> {
        let first = [SqlValue::int(first)];
        self.change_in(
            conn,
            TableGroup::Heard,
            "DELETE FROM gesta_rewrite_pending WHERE segment = ?1",
            &first,
        )?;
        self.change_in(
            conn,
            TableGroup::Recalls,
            "DELETE FROM gesta_recall_segments WHERE segment = ?1",
            &first,
        )
    }

    /// The pass's second stage: the next archived inbox segment with pending rows or recalls,
    /// fetched (`fetched`) and rewritten into its next generation for the platform to write
    /// ([`RewriteStep::Put`]). `None` once nothing is pending.
    fn pending_stage(
        &self,
        conn: &dyn SqlConn,
        fetched: Option<(&SegmentRef, Option<&[u8]>)>,
        keys: &SealKeys,
    ) -> Result<Option<RewriteStep>, HostError> {
        let segment = loop {
            let Some(first) = self.next_pending(conn)? else { return Ok(None) };
            let rows = self.query_in(
                conn,
                TableGroup::Archive,
                "SELECT log, first, last, count, key, sha256, bytes FROM gesta_segments
                 WHERE log = 'inbox' AND first = ?1 AND sealed = 1",
                &[SqlValue::int(first)],
            )?;
            match rows.first() {
                Some(row) => break Self::segment_from_row(row)?,
                // The segment is gone: nothing of it is left to rewrite.
                None => self.settle_segment(conn, first)?,
            }
        };
        let bytes = match fetched {
            None => return Ok(Some(RewriteStep::Fetch(segment))),
            Some((at, bytes)) if *at == segment => bytes,
            // A segment fetched for an earlier step: look again.
            Some(_) => return Ok(Some(RewriteStep::More)),
        };
        let entries = self.read_segment(&segment, bytes, 0, usize::MAX)?;
        let bytes = bytes.unwrap_or_default();
        self.index_entries(conn, segment.first, &entries)?;
        let rows = self.query_in(
            conn,
            TableGroup::Heard,
            "SELECT source, low, high, event FROM gesta_rewrite_pending WHERE segment = ?1",
            &[SqlValue::int(segment.first)],
        )?;
        let mut pending = Vec::with_capacity(rows.len());
        for row in &rows {
            let cols = Cols::new(row, "pending");
            pending.push(Pending {
                segment: segment.first,
                source: cols.str(0)?.to_string(),
                low: cols.u64(1)?,
                high: cols.u64(2)?,
                event: match cols.get(3)? {
                    SqlValue::Null => None,
                    _ => Some(cols.str(3)?.to_string()),
                },
            });
        }
        // A dropped range over an event's new version: dropped.
        pending.sort_by_key(|row| row.event.is_some());
        let recalls = self.segment_recalls(conn, segment.first)?;
        let sources: Vec<String> = recalls.iter().map(|recall| recall.source.to_string()).collect();
        let mut recalling = Recalling::new(keys);
        let (next, changed) = archive::replace_inbox(bytes, |source, seq, old| {
            let mut new = None;
            for row in &pending {
                new = row.apply(source, seq, old)?;
                if new.is_some() {
                    break;
                }
            }
            // An event with a new version was still at its source then. A recall of it came after.
            for (recall, from) in recalls.iter().zip(&sources) {
                if from != source || seq > recall.through {
                    continue;
                }
                let event = serde_json::from_str(new.as_deref().unwrap_or(old));
                let event = event.map_err(HostError::corrupt)?;
                if let Some(event) = self.recall_event(recall, &event, &mut recalling)? {
                    new = Some(serde_json::to_string(&event).map_err(HostError::corrupt)?);
                }
            }
            Ok(new)
        })?;
        if let Some(fetch) = recalling.fetch() {
            return Ok(Some(fetch));
        }
        self.recalled_with(&recalling);
        if changed == 0 {
            self.settle_segment(conn, segment.first)?;
            return Ok(Some(RewriteStep::More));
        }
        let segment = SegmentRef {
            key: archive::next_generation(&segment.key),
            sha256: archive::sha256_hex(&next),
            bytes: next.len() as u64,
            ..segment
        };
        Ok(Some(RewriteStep::Put(SegmentPut::pass(segment, next, pending, recalls))))
    }

    /// Index a segment sealed before segments had an index, from its entries, so the next
    /// rewrite of one of its sources fetches only what holds it.
    fn index_entries(
        &self,
        conn: &dyn SqlConn,
        first: u64,
        entries: &[crate::HistoryEntry],
    ) -> Result<(), HostError> {
        let indexed = self.query_in(
            conn,
            TableGroup::Archive,
            "SELECT 1 FROM gesta_segment_sources WHERE log = 'inbox' AND first = ?1 LIMIT 1",
            &[SqlValue::int(first)],
        )?;
        if !indexed.is_empty() {
            return Ok(());
        }
        let mut held: BTreeMap<String, (u64, u64)> = BTreeMap::new();
        for entry in entries {
            let seq = entry.event.seq;
            let (low, high) = held.entry(entry.source.to_string()).or_insert((seq, seq));
            (*low, *high) = ((*low).min(seq), (*high).max(seq));
        }
        for (source, (low, high)) in held {
            self.ensure(conn, TableGroup::Archive)?;
            conn.exec(
                "INSERT INTO gesta_segment_sources (log, first, source, low, high)
                 VALUES ('inbox', ?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING",
                &[SqlValue::int(first), source.into(), SqlValue::int(low), SqlValue::int(high)],
            )?;
        }
        Ok(())
    }

    /// A pass's segment write succeeded: swap the generation in, queue the old key as
    /// garbage, and settle the pending rows and the recalls it applied. A row a later notice
    /// changed stays, for another generation, and so does a recall heard since. A repeated or
    /// stale swap does nothing, so no recall is applied to a segment twice.
    pub(super) fn pass_swap(
        &self,
        conn: &dyn SqlConn,
        put: &SegmentPut,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        let segment = &put.segment;
        let rows = self.query_in(
            conn,
            TableGroup::Archive,
            "SELECT key FROM gesta_segments WHERE log = 'inbox' AND first = ?1 AND sealed = 1",
            &[SqlValue::int(segment.first)],
        )?;
        let Some(row) = rows.first() else {
            // The segment went (a delete dropped it) while its generation was written.
            self.queue_garbage(conn, &segment.key, now)?;
            return Ok(RewriteStep::More);
        };
        let old = Cols::new(row, "segment").str(0)?.to_string();
        if archive::next_generation(&old) != segment.key {
            return Ok(RewriteStep::More);
        }
        self.change_in(
            conn,
            TableGroup::Archive,
            "UPDATE gesta_segments SET key = ?2, sha256 = ?3, bytes = ?4
             WHERE log = 'inbox' AND first = ?1",
            &[
                SqlValue::int(segment.first),
                segment.key.as_str().into(),
                segment.sha256.as_str().into(),
                SqlValue::int(segment.bytes),
            ],
        )?;
        self.queue_garbage(conn, &old, now)?;
        for row in put.pending() {
            self.change_in(
                conn,
                TableGroup::Heard,
                "DELETE FROM gesta_rewrite_pending
                 WHERE segment = ?1 AND source = ?2 AND low = ?3 AND high = ?4 AND event IS ?5",
                &[
                    SqlValue::int(row.segment),
                    row.source.as_str().into(),
                    SqlValue::int(row.low),
                    SqlValue::int(row.high),
                    text_or_null(row.event.as_deref()),
                ],
            )?;
        }
        for recall in put.recalls() {
            self.change_in(
                conn,
                TableGroup::Recalls,
                "DELETE FROM gesta_recall_segments WHERE segment = ?1 AND recall = ?2",
                &[SqlValue::int(segment.first), SqlValue::int(recall.id)],
            )?;
        }
        Ok(RewriteStep::More)
    }

    /// Rewrites heard whole and folded whole are covered: recorded in `gesta_rewritten_at`, for
    /// tokens that wait on them.
    fn record_covered(&self, conn: &dyn SqlConn, now: Millis) -> Result<(), HostError> {
        let covering = self.query_in(
            conn,
            TableGroup::Heard,
            "SELECT 1 FROM gesta_rewrite_heard WHERE done = 1 AND folded >= heard",
            &[],
        )?;
        if covering.is_empty() {
            return Ok(());
        }
        // Kept for the retention window, for reads after the rewrite's token; then pruned.
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = MIN(due_at, excluded.due_at)",
            &[super::PRUNE_JOB.into(), SqlValue::int(now.saturating_add(self.limits.retention()))],
        )?;
        self.ensure(conn, TableGroup::Heard)?;
        conn.exec(
            "INSERT INTO gesta_rewritten_at (source, rewrite, at)
             SELECT source, rewrite, ?1 FROM gesta_rewrite_heard WHERE done = 1 AND folded >= heard
             ON CONFLICT (source, rewrite) DO NOTHING",
            &[SqlValue::int(now)],
        )?;
        self.change_in(
            conn,
            TableGroup::Heard,
            "DELETE FROM gesta_rewrite_heard WHERE done = 1 AND folded >= heard",
            &[],
        )?;
        Ok(())
    }

    /// The pass panicked: the view's `evolve` cannot fold a new version (a bug), and would
    /// panic the same way at every retry. The key keeps the state it had, counts what it heard
    /// as folded so the pass does not start again by itself, and leaves the rewrites uncovered,
    /// so a read after their token times out rather than pass. A later notice tries again.
    /// Copies the key has yet to change, which it heard of during the pass, it still changes.
    pub(super) fn give_up_pass(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        self.change_in(conn, TableGroup::Heard, "DELETE FROM gesta_rewrite_pass", &[])?;
        self.change_in(
            conn,
            TableGroup::Heard,
            "UPDATE gesta_rewrite_heard SET folded = heard",
            &[],
        )?;
        self.blank_recalls(conn)?;
        if self.next_pending(conn)?.is_none() && !self.recalls_left(conn)? {
            conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[REWRITE_JOB.into()])?;
        }
        Ok(())
    }

    /// One step of the key's pass: the next page of its inbox (local, or the archived segment
    /// `fetched` for an earlier [`RewriteStep::Fetch`]) folded into the staged state, swapped in
    /// by the step that folds the last row. A refold of a new `REV` goes first: it folds the
    /// patched inbox too.
    pub(super) fn rewrite_pass(
        &self,
        conn: &dyn SqlConn,
        fetched: Option<(&SegmentRef, Option<&[u8]>)>,
        keys: &SealKeys,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        let refolding =
            conn.query("SELECT due_at FROM gesta_jobs WHERE name = ?1", &[REFOLD_JOB.into()])?;
        if let Some(row) = refolding.first() {
            let at = Cols::new(row, "refold job").u64(0)?;
            conn.exec(
                "UPDATE gesta_jobs SET due_at = ?2 WHERE name = ?1",
                &[REWRITE_JOB.into(), SqlValue::int(at.max(now.saturating_add(1)))],
            )?;
            return Ok(RewriteStep::Idle);
        }
        let staged = self.query_in(
            conn,
            TableGroup::Heard,
            "SELECT through, state, rewrites FROM gesta_rewrite_pass",
            &[],
        )?;
        if staged.is_empty() {
            if let Some(step) = self.recall_stage(conn, keys, now)? {
                return Ok(step);
            }
            if let Some(step) = self.pending_stage(conn, fetched, keys)? {
                return Ok(step);
            }
        }
        let (through, mut state, rewrites) =
            match staged.first() {
                Some(row) => {
                    let cols = Cols::new(row, "rewrite pass");
                    (cols.u64(0)?, cols.json(1)?, cols.str(2)?.to_string())
                }
                None => {
                    let heard = self.query_in(conn, TableGroup::Heard,
                    "SELECT source, rewrite, heard FROM gesta_rewrite_heard WHERE heard > folded",
                    &[],
                )?;
                    if heard.is_empty() {
                        self.blank_recalls(conn)?;
                        conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[REWRITE_JOB.into()])?;
                        return Ok(RewriteStep::Done);
                    }
                    let mut covering = Vec::with_capacity(heard.len());
                    for row in &heard {
                        let cols = Cols::new(row, "heard");
                        covering.push(Json::from(vec![
                            Json::from(cols.str(0)?),
                            Json::from(cols.str(1)?),
                            Json::from(cols.u64(2)?),
                        ]));
                    }
                    let rewrites = serde_json::to_string(&covering).map_err(HostError::corrupt)?;
                    (0, self.initial_state()?, rewrites)
                }
            };
        let entries = match fetched {
            Some((segment, bytes)) if (segment.first..=segment.last).contains(&(through + 1)) => {
                self.read_segment(segment, bytes, through, usize::MAX)?
            }
            // A segment for another position (a stale fetch): read on from where it is.
            Some(_) => return Ok(RewriteStep::More),
            None => match self.history_page(conn, through, self.limits.segment_rows as usize)? {
                HistoryPage::Local(entries) => entries,
                HistoryPage::Archived(segment) => return Ok(RewriteStep::Fetch(segment)),
            },
        };
        let kit = self.consumer_kit()?;
        for entry in &entries {
            kit.apply(self.consumer_key(), &mut state, &entry.source, &entry.event, &[])?;
        }
        self.job_items(entries.len() as u64);
        let through = entries.last().map_or(through, |entry| entry.position);
        if through < self.load(conn)?.version {
            self.ensure(conn, TableGroup::Heard)?;
            conn.exec(
                "INSERT INTO gesta_rewrite_pass (id, through, state, rewrites)
                 VALUES (1, ?1, ?2, ?3)
                 ON CONFLICT (id) DO UPDATE SET through = excluded.through,
                     state = excluded.state",
                &[SqlValue::int(through), self.encode("state", &state)?.into(), rewrites.into()],
            )?;
            return Ok(RewriteStep::More);
        }
        // The last row: swap, in this transaction, so no delivery comes between.
        conn.exec(
            "UPDATE gesta_meta SET state = ?1, rewrites = rewrites + 1 WHERE id = 1",
            &[self.encode("state", &state)?.into()],
        )?;
        let covering: Vec<(String, String, u64)> =
            serde_json::from_str(&rewrites).map_err(HostError::corrupt)?;
        for (source, rewrite, heard) in covering {
            self.change_in(
                conn,
                TableGroup::Heard,
                "UPDATE gesta_rewrite_heard SET folded = MAX(folded, ?3)
                 WHERE source = ?1 AND rewrite = ?2",
                &[source.into(), rewrite.into(), SqlValue::int(heard)],
            )?;
        }
        self.record_covered(conn, now)?;
        self.blank_recalls(conn)?;
        self.change_in(conn, TableGroup::Heard, "DELETE FROM gesta_rewrite_pass", &[])?;
        // Notices heard during the pass join the next one.
        Ok(RewriteStep::More)
    }

    /// The key's dead letters of events of `source` among `entries`, rewritten.
    fn patch_dead(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        entries: &[StoredEvent],
        dropped: Option<(u64, u64)>,
    ) -> Result<(), HostError> {
        let by_seq: BTreeMap<u64, &StoredEvent> = entries.iter().map(|e| (e.seq, e)).collect();
        for row in &conn.query("SELECT id, body FROM gesta_dead", &[])? {
            let cols = Cols::new(row, "dead letter");
            let mut message: Message = cols.decode(1)?;
            let Message::Event { source: from, event, .. } = &mut message else { continue };
            if from != source {
                continue;
            }
            match (by_seq.get(&event.seq), dropped) {
                (Some(new), _) => *event = (*new).clone(),
                (None, Some((low, high)))
                    if (low..=high).contains(&event.seq) && !event.is_dropped() =>
                {
                    *event = event.dropped();
                }
                _ => continue,
            }
            let body = serde_json::to_string(&message).map_err(HostError::corrupt)?;
            conn.exec(
                "UPDATE gesta_dead SET body = ?2 WHERE id = ?1",
                &[SqlValue::int(cols.u64(0)?), body.into()],
            )?;
        }
        Ok(())
    }
}
