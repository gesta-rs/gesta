//! Causal parking at a view key.
//!
//! A delivery to a view key carries marks: causes in other streams the key must apply first
//! ([`crucible_core::Mark`]). A key that has not applied one of them parks the event in
//! `crucible_parked` (answering `Note::Parked`, so the source's lane moves on) and releases it,
//! in the same transaction as whatever covers it. An event also parks behind an earlier parked
//! event of its own stream, so each source is still applied in order.
//!
//! A cause can be dead-lettered on its way here. Its source then sends `Message::Skipped` in its
//! place: the key records it in `crucible_skipped` and dead-letters what waits on it, rather than
//! park it forever or apply it out of order.
//!
//! A cause can also never come: a client's token is not authenticated, so a mark in it may name
//! an event that does not exist. An event parked longer than [`crate::Limits::park_timeout`] is
//! applied out of order, and the platform warns of it ([`crate::Warnings::overdue`]). The
//! `release` job wakes the key for it.

use crucible_core::{ConsumerKit, Json, Mark, Message, Millis, ObjectKind, StoredEvent, StreamId};

use super::{Applied, Cols, Meta, Object};
use crate::{HostError, Note, SqlConn, SqlValue};

/// Job: release parked events a transaction had no room for.
pub(super) const RELEASE_JOB: &str = "release";

/// What applying a batch of events did, and what it staged.
#[derive(Default)]
pub(super) struct Staged {
    pub outgoing: Vec<crucible_core::Outgoing>,
    pub timers: Vec<crucible_core::TimerOp>,
    pub stamp: u64,
    pub applied: usize,
    pub parked: usize,
    pub dead: usize,
    pub dropped_marks: usize,
}

impl Object {
    /// Apply `event` of `source` now, park it, or dead-letter it (a cause of it was
    /// dead-lettered): only view keys park. Duplicates are ignored.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn place(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        current: &mut Meta,
        staged: &mut Staged,
        source: &StreamId,
        event: &StoredEvent,
        marks: &[Mark],
        now: Millis,
    ) -> Result<(), HostError> {
        if self.is_duplicate(conn, source, event.seq)? || self.is_parked(conn, source, event.seq)? {
            return Ok(());
        }
        if self.address.kind == ObjectKind::View {
            let marks = self.own_marks(marks);
            if let Some(error) = self.dead_cause(conn, &marks)? {
                self.dead_at_key(conn, source, event, &marks, &error, now)?;
                staged.dead += 1;
                return Ok(());
            }
            if self.parked_before(conn, source, event.seq)? || !self.covered(conn, &marks)? {
                self.park(conn, source, event, &marks, now)?;
                staged.parked += 1;
                return Ok(());
            }
        }
        self.apply_one(conn, kit, current, staged, source, event, marks)
    }

    /// Fold one event into `current`, record it, checkpoint it, and stage what it causes.
    #[allow(clippy::too_many_arguments)]
    fn apply_one(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        current: &mut Meta,
        staged: &mut Staged,
        source: &StreamId,
        event: &StoredEvent,
        marks: &[Mark],
    ) -> Result<(), HostError> {
        let source_text = source.to_string();
        let reaction = kit.apply(&self.address.key, &mut current.state, source, event, marks)?;
        staged.outgoing.extend(reaction.outbox);
        staged.timers.extend(reaction.timers);
        staged.dropped_marks += reaction.dropped_marks;
        current.version = current.version.saturating_add(1);
        if kit.kind() == ObjectKind::View {
            let stored = serde_json::to_string(event).map_err(HostError::corrupt)?;
            // The id is the view's version after this row, so ids stay contiguous (and are
            // never reused) when old rows are archived.
            conn.exec(
                "INSERT INTO crucible_inbox (id, source, seq, event) VALUES (?1, ?2, ?3, ?4)",
                &[
                    SqlValue::int(current.version),
                    source_text.as_str().into(),
                    SqlValue::int(event.seq),
                    stored.into(),
                ],
            )?;
            // Skipped once, applied now (a later backfill round can): no longer a dead cause.
            conn.exec(
                "DELETE FROM crucible_skipped WHERE source = ?1 AND seq = ?2",
                &[source_text.as_str().into(), SqlValue::int(event.seq)],
            )?;
        }
        conn.exec(
            "INSERT INTO crucible_checkpoints (source, seq) VALUES (?1, ?2)
             ON CONFLICT (source) DO UPDATE SET seq = excluded.seq",
            &[source_text.into(), SqlValue::int(event.seq)],
        )?;
        staged.stamp = staged.stamp.max(event.meta.stamp());
        staged.applied += 1;
        Ok(())
    }

    /// Release parked heads (the lowest `seq` per source) whose causes are now applied, or that
    /// waited past `park_timeout`, oldest stamp first, until none is; dead-letter those whose
    /// cause was. At most `merge_rows` per transaction: the `release` job continues, and else
    /// falls due at the next deadline.
    pub(super) fn release_parked(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        current: &mut Meta,
        staged: &mut Staged,
        now: Millis,
    ) -> Result<(), HostError> {
        if self.address.kind != ObjectKind::View {
            return Ok(());
        }
        let cap = self.limits.merge_rows.max(1);
        let mut released = 0usize;
        loop {
            let mut progress = false;
            for (source, event, marks, at) in self.parked_heads(conn)? {
                if released >= cap {
                    return self.set_release_job(conn, Some(now));
                }
                let overdue = at.saturating_add(self.limits.park_timeout) <= now;
                if let Some(error) = self.dead_cause(conn, &marks)? {
                    self.unpark(conn, &source, event.seq)?;
                    self.dead_at_key(conn, &source, &event, &marks, &error, now)?;
                    staged.dead += 1;
                    progress = true;
                } else if self.covered(conn, &marks)? {
                    self.unpark(conn, &source, event.seq)?;
                    self.apply_one(conn, kit, current, staged, &source, &event, &marks)?;
                    released += 1;
                    progress = true;
                } else if overdue {
                    self.unpark(conn, &source, event.seq)?;
                    self.apply_one(conn, kit, current, staged, &source, &event, &marks)?;
                    self.overdue(1);
                    released += 1;
                    progress = true;
                }
            }
            if !progress {
                break;
            }
        }
        // Wake at the next deadline, or never: nothing is parked.
        let next = conn.query("SELECT MIN(at) FROM crucible_parked", &[])?;
        let next = next.first().and_then(|row| Cols::new(row, "parked").u64(0).ok());
        self.set_release_job(conn, next.map(|at| at.saturating_add(self.limits.park_timeout)))
    }

    /// Set the `release` job to fall due at `at`, or delete it.
    fn set_release_job(&self, conn: &dyn SqlConn, at: Option<Millis>) -> Result<(), HostError> {
        match at {
            Some(at) => conn.exec(
                "INSERT INTO crucible_jobs (name, due_at) VALUES (?1, ?2)
                 ON CONFLICT (name) DO UPDATE SET due_at = excluded.due_at",
                &[RELEASE_JOB.into(), SqlValue::int(at)],
            )?,
            None => {
                conn.exec("DELETE FROM crucible_jobs WHERE name = ?1", &[RELEASE_JOB.into()])?
            }
        };
        Ok(())
    }

    /// The `release` job, if due: release what an earlier transaction had no room for, and what
    /// waited past [`crate::Limits::park_timeout`]. False if it was not due.
    pub fn release_job(&self, conn: &dyn SqlConn, now: Millis) -> Result<Applied<bool>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Applied::new(false));
            }
            self.prepare(conn)?;
            let released = self.release_if_due(conn, now)?;
            Ok(Applied { value: released, alarm: self.next_alarm(conn)? })
        })
    }

    /// `Message::Skipped` at a view key: event `seq` of `source` was dead-lettered on its way
    /// here. Record it, dead-letter what waits on it, and release what that unblocks.
    pub(super) fn skipped(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
        error: &str,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        let kit = self.consumer_kit()?;
        self.prepare(conn)?;
        self.skip(conn, source, seq, error)?;
        let mut current = self.load_consumer(conn, kit)?;
        let before = current.state.clone();
        let mut staged = Staged::default();
        // What waits on a waiter dead-lettered here dies too: repeat until a pass finds none.
        loop {
            let dead_before = staged.dead;
            let parked =
                conn.query("SELECT source, seq, event, marks, at FROM crucible_parked", &[])?;
            for row in &parked {
                let (source, event, marks, _) = parked_row(row)?;
                if let Some(error) = self.dead_cause(conn, &marks)? {
                    self.unpark(conn, &source, event.seq)?;
                    self.dead_at_key(conn, &source, &event, &marks, &error, now)?;
                    staged.dead += 1;
                }
            }
            if staged.dead == dead_before {
                break;
            }
        }
        self.release_parked(conn, kit, &mut current, &mut staged, now)?;
        let applied = self.finish_applying(conn, &current, &before, staged, now)?;
        Ok(Applied { value: Note::Applied, alarm: applied.alarm })
    }

    /// If the `release` job is due: release what an earlier transaction had no room for, and
    /// what waited too long. False if it was not due.
    pub(super) fn release_if_due(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<bool, HostError> {
        let due = conn.query(
            "SELECT 1 FROM crucible_jobs WHERE name = ?1 AND due_at <= ?2",
            &[RELEASE_JOB.into(), SqlValue::int(now)],
        )?;
        if due.is_empty() {
            return Ok(false);
        }
        conn.exec("DELETE FROM crucible_jobs WHERE name = ?1", &[RELEASE_JOB.into()])?;
        let kit = self.consumer_kit()?;
        let mut current = self.load_consumer(conn, kit)?;
        let before = current.state.clone();
        let mut staged = Staged::default();
        self.release_parked(conn, kit, &mut current, &mut staged, now)?;
        self.finish_applying(conn, &current, &before, staged, now)?;
        Ok(true)
    }

    /// The marks addressed to this key: the only ones it can cover.
    fn own_marks(&self, marks: &[Mark]) -> Vec<Mark> {
        let target = Mark::view_target(&self.address.name, &self.address.key);
        marks.iter().filter(|mark| mark.target == target).cloned().collect()
    }

    fn checkpoint(&self, conn: &dyn SqlConn, source: &StreamId) -> Result<u64, HostError> {
        let rows = conn.query(
            "SELECT seq FROM crucible_checkpoints WHERE source = ?1",
            &[source.to_string().into()],
        )?;
        match rows.first() {
            Some(row) => Cols::new(row, "checkpoint").u64(0),
            None => Ok(0),
        }
    }

    /// Whether every cause in `marks` is applied.
    fn covered(&self, conn: &dyn SqlConn, marks: &[Mark]) -> Result<bool, HostError> {
        for mark in marks {
            if self.checkpoint(conn, &mark.source)? < mark.seq {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// If a cause in `marks` will never be applied here (that event, not merely one before or
    /// after it): why, for the dead letter.
    fn dead_cause(&self, conn: &dyn SqlConn, marks: &[Mark]) -> Result<Option<String>, HostError> {
        for mark in marks {
            let rows = conn.query(
                "SELECT error FROM crucible_skipped WHERE source = ?1 AND seq = ?2",
                &[mark.source.to_string().into(), SqlValue::int(mark.seq)],
            )?;
            if let Some(row) = rows.first() {
                return Ok(Some(format!(
                    "its cause {}:{} was dead-lettered: {}",
                    mark.source,
                    mark.seq,
                    Cols::new(row, "skipped").str(0)?
                )));
            }
        }
        Ok(None)
    }

    /// Record that event `seq` of `source` will never be applied here.
    fn skip(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
        error: &str,
    ) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO crucible_skipped (source, seq, error) VALUES (?1, ?2, ?3)
             ON CONFLICT (source, seq) DO NOTHING",
            &[source.to_string().into(), SqlValue::int(seq), error.into()],
        )?;
        Ok(())
    }

    fn is_parked(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
    ) -> Result<bool, HostError> {
        let rows = conn.query(
            "SELECT 1 FROM crucible_parked WHERE source = ?1 AND seq = ?2",
            &[source.to_string().into(), SqlValue::int(seq)],
        )?;
        Ok(!rows.is_empty())
    }

    /// Whether an earlier event of `source` is parked: this one stays behind it.
    fn parked_before(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
    ) -> Result<bool, HostError> {
        let rows = conn.query(
            "SELECT 1 FROM crucible_parked WHERE source = ?1 AND seq < ?2 LIMIT 1",
            &[source.to_string().into(), SqlValue::int(seq)],
        )?;
        Ok(!rows.is_empty())
    }

    fn park(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        event: &StoredEvent,
        marks: &[Mark],
        now: Millis,
    ) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO crucible_parked (source, seq, hlc, event, marks, at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT (source, seq) DO NOTHING",
            &[
                source.to_string().into(),
                SqlValue::int(event.seq),
                SqlValue::int(event.meta.stamp()),
                serde_json::to_string(event).map_err(HostError::corrupt)?.into(),
                serde_json::to_string(marks).map_err(HostError::corrupt)?.into(),
                SqlValue::int(now),
            ],
        )?;
        // Wake for its deadline, unless the job falls due sooner.
        conn.exec(
            "INSERT INTO crucible_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = MIN(due_at, excluded.due_at)",
            &[RELEASE_JOB.into(), SqlValue::int(now.saturating_add(self.limits.park_timeout))],
        )?;
        Ok(())
    }

    fn unpark(&self, conn: &dyn SqlConn, source: &StreamId, seq: u64) -> Result<(), HostError> {
        conn.exec(
            "DELETE FROM crucible_parked WHERE source = ?1 AND seq = ?2",
            &[source.to_string().into(), SqlValue::int(seq)],
        )?;
        Ok(())
    }

    /// The lowest parked event of each source, oldest stamp first.
    fn parked_heads(&self, conn: &dyn SqlConn) -> Result<Vec<Parked>, HostError> {
        let rows = conn.query(
            "SELECT p.source, p.seq, p.event, p.marks, p.at FROM crucible_parked p
             WHERE p.seq = (SELECT MIN(q.seq) FROM crucible_parked q WHERE q.source = p.source)
             ORDER BY p.hlc, p.source, p.seq",
            &[],
        )?;
        rows.iter().map(parked_row).collect()
    }

    /// Give up on `event`, which waits on a cause that was dead-lettered: into this key's own
    /// dead letters, with the reason. Never applied out of order.
    fn dead_at_key(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        event: &StoredEvent,
        marks: &[Mark],
        error: &str,
        now: Millis,
    ) -> Result<(), HostError> {
        let message =
            Message::Event { source: source.clone(), event: event.clone(), marks: marks.to_vec() };
        let body = serde_json::to_string(&message).map_err(HostError::corrupt)?;
        // A redelivery of the same message finds it dead already.
        conn.exec(
            "INSERT INTO crucible_dead (target, body, attempts, error, at)
             SELECT ?1, ?2, 0, ?3, ?4
             WHERE NOT EXISTS (SELECT 1 FROM crucible_dead WHERE target = ?1 AND body = ?2)",
            &[self.name.as_str().into(), body.into(), error.into(), SqlValue::int(now)],
        )?;
        // It will never be applied here, so what waits on it is dead-lettered too.
        self.skip(conn, source, event.seq, error)
    }

    /// Store what a batch applied: the consumer's version, state and clock, and what it staged.
    /// `Duplicate` if it applied nothing, `Parked` if it only parked.
    pub(super) fn finish_applying(
        &self,
        conn: &dyn SqlConn,
        current: &Meta,
        before: &Json,
        staged: Staged,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        self.dropped_marks(staged.dropped_marks);
        if staged.applied == 0 {
            let note = match (staged.parked, staged.dead) {
                (0, 0) => Note::Duplicate,
                (0, _) => Note::Applied,
                _ => Note::Parked,
            };
            return Ok(Applied { value: note, alarm: self.next_alarm(conn)? });
        }
        conn.exec(
            "UPDATE crucible_meta SET version = ?1, state = ?2, hlc = MAX(hlc, ?3) WHERE id = 1",
            &[
                SqlValue::int(current.version),
                self.encode("state", &current.state)?.into(),
                SqlValue::int(staged.stamp),
            ],
        )?;
        let mut alarm = self.enqueue(conn, &staged.outgoing, now)?;
        if !staged.timers.is_empty() {
            self.stage_timers(conn, &staged.timers, now)?;
            alarm = self.next_alarm(conn)?;
        }
        self.saga_finished(conn, before, &current.state, now)?;
        if self.schedule_archive(conn, now)? || alarm.is_none() {
            alarm = self.next_alarm(conn)?;
        }
        Ok(Applied { value: Note::Applied, alarm })
    }
}

/// A parked event: its source, the event, its marks, and when it parked.
type Parked = (StreamId, StoredEvent, Vec<Mark>, Millis);

fn parked_row(row: &crate::Row) -> Result<Parked, HostError> {
    let cols = Cols::new(row, "parked event");
    let source = StreamId::parse(cols.str(0)?)
        .ok_or_else(|| HostError::corrupt("a parked event's source"))?;
    let event: StoredEvent = cols.decode(2)?;
    let marks: Vec<Mark> = cols.decode(3)?;
    Ok((source, event, marks, cols.u64(4)?))
}
