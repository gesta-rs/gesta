//! Causal parking at a view key.
//!
//! A delivery to a view key carries marks: causes in other streams the key must apply first
//! ([`gesta_core::Mark`]). A key that has not applied one of them parks the event in
//! `gesta_parked` (answering `Note::Parked`, so the source's lane moves on) and releases it,
//! in the same transaction as whatever covers it. An event also parks behind an earlier parked
//! event of its own stream, so each source is still applied in order.
//!
//! A cause can be dead-lettered on its way here. Its source then sends `Message::Skipped` in its
//! place: the key records it in `gesta_skipped` and dead-letters what waits on it, rather than
//! park it forever or apply it out of order.
//!
//! A cause can also be lost. An event parked longer than [`crate::Limits::park_timeout`] is
//! applied out of order, and the platform warns of it ([`crate::Warnings::overdue`]). The
//! `release` job wakes the key for it.
//!
//! A decision's events at one key form a [`Group`], made by its primary, or by a merge that takes
//! them from its buffer before all can apply. The key parks each member until every
//! member is parked, at the head of its source and with its causes applied, then applies them all
//! in one transaction, in `(hlc, source, seq)` order: no read shows part of a decision. A group
//! never times out (a client cannot make one), and a member dead-lettered on its way
//! dead-letters the rest: the key shows none of the decision rather than part of it.
//!
//! An event the key holds (parked, or buffered for a merge) is the key's to give up: its source's
//! lane has moved on. If the view cannot apply it (its `evolve` panics, it does not decode, or it
//! makes a state that cannot be stored), the key dead-letters it, records it in `gesta_skipped`,
//! and carries on. A decision's events are given up together. An event being delivered is its
//! source's: its failure fails the delivery.

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

use gesta_core::{
    ConsumerKit, Group, Json, Mark, Message, Millis, ObjectKind, Reaction, StoredEvent, StreamId,
};

use super::{Applied, Cols, Meta, Object};
use crate::schema::TableGroup;
use crate::{HostError, Note, SqlConn, SqlValue};

/// Job: release parked events a transaction had no room for.
pub(super) const RELEASE_JOB: &str = "release";

/// What a dead letter says of an event the view could not apply. The reason can quote other
/// instances' events, which no rewrite of theirs would find here: it goes to the platform's log
/// ([`Object::take_refused`]).
const REFUSED: &str = "refused: see the Worker's log";

/// An event the key holds: its source, the event and its marks.
pub(super) type HeldEvent = (StreamId, StoredEvent, Vec<Mark>);

/// An event on its way into a consumer: its source, the event, its marks and its group.
pub(super) type Arriving = (StreamId, StoredEvent, Vec<Mark>, Option<Group>);

/// What applying a batch of events did, and what it staged.
#[derive(Default)]
pub(super) struct Staged {
    pub outgoing: Vec<gesta_core::Outgoing>,
    pub timers: Vec<gesta_core::TimerOp>,
    pub stamp: u64,
    pub applied: usize,
    pub parked: usize,
    pub dead: usize,
    pub dropped_marks: usize,
    /// The last event applied of each source: its checkpoint, written once, with the rest.
    pub reached: BTreeMap<String, u64>,
}

impl Object {
    /// Apply `event` of `source` now, park it, or dead-letter it (a cause of it was
    /// dead-lettered): only view keys park. A member of a `group` parks until the group is
    /// complete. Duplicates are ignored. `held`: the key had taken the event (a merge's), so if
    /// the view cannot apply it, the key gives it up; else that is an error.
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
        group: Option<&Group>,
        held: bool,
        now: Millis,
    ) -> Result<(), HostError> {
        if self.is_applied(conn, staged, source, event.seq)?
            || self.is_parked(conn, source, event.seq)?
        {
            return Ok(());
        }
        if self.address.kind.folds_view() {
            let marks = self.own_marks(marks);
            if let Some(error) = self.dead_reason(conn, &marks, group, source, event.seq)? {
                self.dead_at_key(conn, source, event, &marks, &error, now)?;
                staged.dead += 1;
                return Ok(());
            }
            if let Some(group) = group {
                self.park(conn, source, event, &marks, false, now)?;
                self.keep_group(conn, source, event.seq, group)?;
                staged.parked += 1;
                self.release_group(conn, kit, current, staged, group, now)?;
                return Ok(());
            }
            if self.parked_before(conn, source, event.seq)?
                || !self.covered(conn, staged, &marks)?
            {
                self.park(conn, source, event, &marks, true, now)?;
                staged.parked += 1;
                return Ok(());
            }
        }
        if held {
            let event = (source.clone(), event.clone(), marks.to_vec());
            self.apply_held(conn, kit, current, staged, vec![event], None, now)?;
            return Ok(());
        }
        self.apply_one(conn, kit, current, staged, source, event, marks)
    }

    /// Whether a decision's `events`, in order, can all be applied now: the causes of each are
    /// applied (or are earlier events of `events`) and none was given up, and no earlier event of
    /// its source is parked.
    pub(super) fn ready(
        &self,
        conn: &dyn SqlConn,
        staged: &Staged,
        events: &[Arriving],
    ) -> Result<bool, HostError> {
        for (index, (source, event, marks, _)) in events.iter().enumerate() {
            let earlier = events.get(..index).unwrap_or_default();
            let mut marks = self.own_marks(marks);
            marks.retain(|mark| {
                !earlier
                    .iter()
                    .any(|(source, event, ..)| *source == mark.source && event.seq == mark.seq)
            });
            if self.parked_before(conn, source, event.seq)?
                || self.dead_cause(conn, &marks)?.is_some()
                || !self.covered(conn, staged, &marks)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Before `events` are placed as members of `group`: tie to it a member parked without one
    /// (history carries no group), and forget that one of `events` was once skipped on its way,
    /// since it is here after all.
    pub(super) fn regroup(
        &self,
        conn: &dyn SqlConn,
        events: &[Arriving],
        group: &Group,
    ) -> Result<(), HostError> {
        for (source, event, ..) in events {
            self.change_in(
                conn,
                TableGroup::Park,
                "DELETE FROM gesta_skipped WHERE source = ?1 AND seq = ?2",
                &[source.to_string().into(), SqlValue::int(event.seq)],
            )?;
        }
        for member in &group.members {
            if self.is_parked(conn, &member.source, member.seq)? {
                self.keep_group(conn, &member.source, member.seq, group)?;
            }
        }
        Ok(())
    }

    /// Apply `group` if it is complete: every member parked here, at the head of its source but
    /// for earlier members, with its causes applied but for other members. Then all of them, in
    /// one transaction, in `(hlc, source, seq)` order, or none if the view cannot apply one. A
    /// member already applied (by a merge that took it from history) counts as here. False if it
    /// is not complete.
    fn release_group(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        current: &mut Meta,
        staged: &mut Staged,
        group: &Group,
        now: Millis,
    ) -> Result<bool, HostError> {
        let mut members = Vec::with_capacity(group.members.len());
        for member in &group.members {
            let rows = self.query_in(
                conn,
                TableGroup::Park,
                "SELECT event, marks FROM gesta_parked WHERE source = ?1 AND seq = ?2",
                &[member.source.to_string().into(), SqlValue::int(member.seq)],
            )?;
            let Some(row) = rows.first() else {
                if self.is_applied(conn, staged, &member.source, member.seq)? {
                    continue;
                }
                return Ok(false);
            };
            let cols = Cols::new(row, "parked member");
            let event: StoredEvent = cols.decode(0)?;
            let marks: Vec<Mark> = cols.decode(1)?;
            let outside: Vec<Mark> =
                marks.iter().filter(|mark| !group.has(&mark.source, mark.seq)).cloned().collect();
            if !self.covered(conn, staged, &outside)? {
                return Ok(false);
            }
            let before = self.query_in(
                conn,
                TableGroup::Park,
                "SELECT seq FROM gesta_parked WHERE source = ?1 AND seq < ?2",
                &[member.source.to_string().into(), SqlValue::int(member.seq)],
            )?;
            for row in &before {
                if !group.has(&member.source, Cols::new(row, "parked").u64(0)?) {
                    return Ok(false);
                }
            }
            members.push((member.source.clone(), event, marks));
        }
        members.sort_by(|(a, x, _), (b, y, _)| (x.meta.hlc, a, x.seq).cmp(&(y.meta.hlc, b, y.seq)));
        self.apply_held(conn, kit, current, staged, members, Some(&group.tx), now)?;
        Ok(true)
    }

    /// Keep the group of member `seq` of `source` while the key holds it.
    pub(super) fn keep_group(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
        group: &Group,
    ) -> Result<(), HostError> {
        self.ensure(conn, TableGroup::Park)?;
        conn.exec(
            "INSERT INTO gesta_grouped (source, seq, tx, grp) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (source, seq) DO NOTHING",
            &[
                source.to_string().into(),
                SqlValue::int(seq),
                group.tx.as_str().into(),
                serde_json::to_string(group).map_err(HostError::corrupt)?.into(),
            ],
        )?;
        Ok(())
    }

    /// The group of event `seq` of `source`, if the key holds it as a member.
    pub(super) fn group_of(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
    ) -> Result<Option<Group>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Park,
            "SELECT grp FROM gesta_grouped WHERE source = ?1 AND seq = ?2",
            &[source.to_string().into(), SqlValue::int(seq)],
        )?;
        rows.first().map(|row| Cols::new(row, "group").decode(0)).transpose()
    }

    /// Why event `seq` of `source` will never be applied here, if it will not: a cause of it
    /// was dead-lettered, or another member of its group was.
    fn dead_reason(
        &self,
        conn: &dyn SqlConn,
        marks: &[Mark],
        group: Option<&Group>,
        source: &StreamId,
        seq: u64,
    ) -> Result<Option<String>, HostError> {
        if let Some(error) = self.dead_cause(conn, marks)? {
            return Ok(Some(error));
        }
        let Some(group) = group else { return Ok(None) };
        for member in &group.members {
            if member.source == *source && member.seq == seq {
                continue;
            }
            let rows = self.query_in(
                conn,
                TableGroup::Park,
                "SELECT error FROM gesta_skipped WHERE source = ?1 AND seq = ?2",
                &[member.source.to_string().into(), SqlValue::int(member.seq)],
            )?;
            if let Some(row) = rows.first() {
                let at = format!("{}:{}", member.source, member.seq);
                let error = Cols::new(row, "skipped").str(0)?;
                return Ok(Some(dead_member(&at, &group.tx, error)));
            }
        }
        Ok(None)
    }

    /// Apply `events` the key holds, in order, all or none: one event, or decision `tx`'s events
    /// here. They are folded over one copy of the state, and nothing is written until all have
    /// folded and the state they make can be stored. If the view cannot apply one, the key gives
    /// all of them up, and the state stays as it was. False if it did.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn apply_held(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        current: &mut Meta,
        staged: &mut Staged,
        events: Vec<HeldEvent>,
        tx: Option<&str>,
        now: Millis,
    ) -> Result<bool, HostError> {
        if events.is_empty() {
            return Ok(true);
        }
        for (source, event, _) in &events {
            self.unpark(conn, source, event.seq)?;
        }
        let mut state = current.state.clone();
        match self.fold_held(kit, &mut state, &events) {
            Ok(reactions) => {
                current.state = state;
                for ((source, event, _), reaction) in events.iter().zip(reactions) {
                    self.record_applied(conn, kit, current, staged, source, event, reaction)?;
                }
                Ok(true)
            }
            Err((failed, reason)) => {
                let refused = events.get(failed).map(|(source, event, _)| (source, event.seq));
                let at = refused.map(|(source, seq)| format!("{source}:{seq}")).unwrap_or_default();
                for (index, (source, event, marks)) in events.iter().enumerate() {
                    let error = match tx {
                        Some(tx) if index != failed => dead_member(&at, tx, REFUSED),
                        _ => REFUSED.to_string(),
                    };
                    self.dead_at_key(conn, source, event, &self.own_marks(marks), &error, now)?;
                    staged.dead += 1;
                }
                self.refused.borrow_mut().push(format!("{at}: {reason}"));
                Ok(false)
            }
        }
    }

    /// Fold `events` into `state`, and check that what they make can be stored. If not: which
    /// event the view could not apply (the last, if it is the state), and why.
    fn fold_held(
        &self,
        kit: &dyn ConsumerKit,
        state: &mut Json,
        events: &[HeldEvent],
    ) -> Result<Vec<Reaction>, (usize, String)> {
        let mut reactions = Vec::with_capacity(events.len());
        for (index, (source, event, marks)) in events.iter().enumerate() {
            let fold = || kit.apply(self.consumer_key(), state, source, event, marks);
            match catch_unwind(AssertUnwindSafe(fold)) {
                Ok(Ok(reaction)) => reactions.push(reaction),
                Ok(Err(error)) => return Err((index, HostError::from(error).to_string())),
                Err(panic) => {
                    let error = HostError::Panicked(crate::panic_message(panic.as_ref()));
                    return Err((index, error.to_string()));
                }
            }
        }
        match self.encode("state", state) {
            Ok(_) => Ok(reactions),
            Err(error) => Err((events.len().saturating_sub(1), error.to_string())),
        }
    }

    /// Fold one delivered event into `current`, and record it. An event the view cannot apply is
    /// an error, for its source to retry or give up.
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
        let reaction = kit.apply(self.consumer_key(), &mut current.state, source, event, marks)?;
        self.record_applied(conn, kit, current, staged, source, event, reaction)
    }

    /// Record an event folded into `current`, checkpoint it, and stage what it causes.
    #[allow(clippy::too_many_arguments)]
    fn record_applied(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        current: &mut Meta,
        staged: &mut Staged,
        source: &StreamId,
        event: &StoredEvent,
        reaction: Reaction,
    ) -> Result<(), HostError> {
        let source_text = source.to_string();
        staged.outgoing.extend(reaction.outbox);
        staged.timers.extend(reaction.timers);
        staged.dropped_marks += reaction.dropped_marks;
        current.version = current.version.saturating_add(1);
        if kit.kind() == ObjectKind::View {
            let stored = serde_json::to_string(event).map_err(HostError::corrupt)?;
            // The id is the view's version after this row, so ids stay contiguous (and are
            // never reused) when old rows are archived.
            conn.exec(
                "INSERT INTO gesta_inbox (id, source, seq, event) VALUES (?1, ?2, ?3, ?4)",
                &[
                    SqlValue::int(current.version),
                    source_text.as_str().into(),
                    SqlValue::int(event.seq),
                    stored.into(),
                ],
            )?;
            // Skipped once, applied now (a later backfill round can): no longer a dead cause.
            self.change_in(
                conn,
                TableGroup::Park,
                "DELETE FROM gesta_skipped WHERE source = ?1 AND seq = ?2",
                &[source_text.as_str().into(), SqlValue::int(event.seq)],
            )?;
        }
        staged.reached.insert(source_text, event.seq);
        staged.stamp = staged.stamp.max(event.meta.stamp());
        staged.applied += 1;
        Ok(())
    }

    /// Release parked heads (the lowest `seq` per source) whose causes are now applied, or that
    /// waited past `park_timeout`, oldest stamp first, until none is; dead-letter those whose
    /// cause was, and those the view cannot apply. At most `merge_rows` per transaction: the
    /// `release` job continues, and else falls due at the next deadline.
    pub(super) fn release_parked(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        current: &mut Meta,
        staged: &mut Staged,
        now: Millis,
    ) -> Result<(), HostError> {
        if !self.address.kind.folds_view() {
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
                // Applied with a group released earlier in this pass.
                if !self.is_parked(conn, &source, event.seq)? {
                    continue;
                }
                // A member: applied with its group, or dead-lettered with it; never overdue.
                if let Some(group) = self.group_of(conn, &source, event.seq)? {
                    let dead = self.dead_reason(conn, &marks, Some(&group), &source, event.seq)?;
                    if let Some(error) = dead {
                        self.unpark(conn, &source, event.seq)?;
                        self.dead_at_key(conn, &source, &event, &marks, &error, now)?;
                        staged.dead += 1;
                        progress = true;
                    } else if self.release_group(conn, kit, current, staged, &group, now)? {
                        released += group.members.len();
                        progress = true;
                    }
                    continue;
                }
                let overdue = at.saturating_add(self.limits.park_timeout) <= now;
                if let Some(error) = self.dead_cause(conn, &marks)? {
                    self.unpark(conn, &source, event.seq)?;
                    self.dead_at_key(conn, &source, &event, &marks, &error, now)?;
                    staged.dead += 1;
                    progress = true;
                } else if self.covered(conn, staged, &marks)? {
                    let events = vec![(source, event, marks)];
                    self.apply_held(conn, kit, current, staged, events, None, now)?;
                    released += 1;
                    progress = true;
                } else if overdue {
                    let events = vec![(source, event, marks)];
                    if self.apply_held(conn, kit, current, staged, events, None, now)? {
                        self.overdue(1);
                    }
                    released += 1;
                    progress = true;
                }
            }
            if !progress {
                break;
            }
        }
        // Wake at the next head's deadline. Members of groups are never overdue, and neither is
        // what waits behind one: it waits until its group is applied or given up.
        let next = self.query_in(
            conn,
            TableGroup::Park,
            "SELECT MIN(p.at) FROM gesta_parked p
             WHERE p.seq = (SELECT MIN(q.seq) FROM gesta_parked q WHERE q.source = p.source)
               AND NOT EXISTS
                (SELECT 1 FROM gesta_grouped g WHERE g.source = p.source AND g.seq = p.seq)",
            &[],
        )?;
        let next = next.first().and_then(|row| Cols::new(row, "parked").u64(0).ok());
        self.set_release_job(conn, next.map(|at| at.saturating_add(self.limits.park_timeout)))
    }

    /// Set the `release` job to fall due at `at`, or delete it.
    fn set_release_job(&self, conn: &dyn SqlConn, at: Option<Millis>) -> Result<(), HostError> {
        match at {
            Some(at) => conn.exec(
                "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
                 ON CONFLICT (name) DO UPDATE SET due_at = excluded.due_at",
                &[RELEASE_JOB.into(), SqlValue::int(at)],
            )?,
            None => conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[RELEASE_JOB.into()])?,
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
        // A merge may wait on it: a decision's live member, now dead.
        self.wake_merge(conn, now)?;
        let mut current = self.load_consumer(conn, kit)?;
        let before = current.state.clone();
        let mut staged = Staged::default();
        // What waits on a waiter dead-lettered here dies too: repeat until a pass finds none.
        loop {
            let dead_before = staged.dead;
            let parked = self.query_in(
                conn,
                TableGroup::Park,
                "SELECT source, seq, event, marks, at FROM gesta_parked",
                &[],
            )?;
            for row in &parked {
                let (source, event, marks, _) = parked_row(row)?;
                let group = self.group_of(conn, &source, event.seq)?;
                let dead = self.dead_reason(conn, &marks, group.as_ref(), &source, event.seq)?;
                if let Some(error) = dead {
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
            "SELECT 1 FROM gesta_jobs WHERE name = ?1 AND due_at <= ?2",
            &[RELEASE_JOB.into(), SqlValue::int(now)],
        )?;
        if due.is_empty() {
            return Ok(false);
        }
        conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[RELEASE_JOB.into()])?;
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
        let target = self.address.view_target();
        marks.iter().filter(|mark| Some(&mark.target) == target.as_ref()).cloned().collect()
    }

    /// Whether event `seq` of `source` is applied here: before this batch, or in it.
    pub(super) fn is_applied(
        &self,
        conn: &dyn SqlConn,
        staged: &Staged,
        source: &StreamId,
        seq: u64,
    ) -> Result<bool, HostError> {
        match staged.reached.get(&source.to_string()) {
            Some(reached) if seq <= *reached => Ok(true),
            _ => self.is_duplicate(conn, source, seq),
        }
    }

    /// Whether every cause in `marks` is applied: before this batch, or in it.
    fn covered(
        &self,
        conn: &dyn SqlConn,
        staged: &Staged,
        marks: &[Mark],
    ) -> Result<bool, HostError> {
        for mark in marks {
            // A mark of `seq` 0 names no event.
            if mark.seq > 0 && !self.is_applied(conn, staged, &mark.source, mark.seq)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// If a cause in `marks` will never be applied here (that event, not merely one before or
    /// after it): why, for the dead letter.
    fn dead_cause(&self, conn: &dyn SqlConn, marks: &[Mark]) -> Result<Option<String>, HostError> {
        for mark in marks {
            let rows = self.query_in(
                conn,
                TableGroup::Park,
                "SELECT error FROM gesta_skipped WHERE source = ?1 AND seq = ?2",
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
        self.ensure(conn, TableGroup::Park)?;
        conn.exec(
            "INSERT INTO gesta_skipped (source, seq, error) VALUES (?1, ?2, ?3)
             ON CONFLICT (source, seq) DO NOTHING",
            &[source.to_string().into(), SqlValue::int(seq), error.into()],
        )?;
        Ok(())
    }

    /// Whether event `seq` of `source` was given up, here or on its way.
    pub(super) fn is_skipped(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
    ) -> Result<bool, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Park,
            "SELECT 1 FROM gesta_skipped WHERE source = ?1 AND seq = ?2",
            &[source.to_string().into(), SqlValue::int(seq)],
        )?;
        Ok(!rows.is_empty())
    }

    pub(super) fn is_parked(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
    ) -> Result<bool, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Park,
            "SELECT 1 FROM gesta_parked WHERE source = ?1 AND seq = ?2",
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
        let rows = self.query_in(
            conn,
            TableGroup::Park,
            "SELECT 1 FROM gesta_parked WHERE source = ?1 AND seq < ?2 LIMIT 1",
            &[source.to_string().into(), SqlValue::int(seq)],
        )?;
        Ok(!rows.is_empty())
    }

    /// Park `event`; with a `deadline`, the `release` job wakes for it at the park timeout.
    fn park(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        event: &StoredEvent,
        marks: &[Mark],
        deadline: bool,
        now: Millis,
    ) -> Result<(), HostError> {
        self.ensure(conn, TableGroup::Park)?;
        conn.exec(
            "INSERT INTO gesta_parked (source, seq, hlc, event, marks, at)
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
        if !deadline {
            return Ok(());
        }
        // Wake for its deadline, unless the job falls due sooner.
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = MIN(due_at, excluded.due_at)",
            &[RELEASE_JOB.into(), SqlValue::int(now.saturating_add(self.limits.park_timeout))],
        )?;
        Ok(())
    }

    fn unpark(&self, conn: &dyn SqlConn, source: &StreamId, seq: u64) -> Result<(), HostError> {
        if !self.has(conn, TableGroup::Park)? {
            return Ok(());
        }
        for table in ["gesta_parked", "gesta_grouped"] {
            conn.exec(
                &format!("DELETE FROM {table} WHERE source = ?1 AND seq = ?2"),
                &[source.to_string().into(), SqlValue::int(seq)],
            )?;
        }
        Ok(())
    }

    /// The lowest parked event of each source, oldest stamp first.
    fn parked_heads(&self, conn: &dyn SqlConn) -> Result<Vec<Parked>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Park,
            "SELECT p.source, p.seq, p.event, p.marks, p.at FROM gesta_parked p
             WHERE p.seq = (SELECT MIN(q.seq) FROM gesta_parked q WHERE q.source = p.source)
             ORDER BY p.hlc, p.source, p.seq",
            &[],
        )?;
        rows.iter().map(parked_row).collect()
    }

    /// Give up on `event`, which waits on a cause that was dead-lettered, or which the view cannot
    /// apply: into this key's own dead letters, with the reason. Never applied out of order.
    fn dead_at_key(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        event: &StoredEvent,
        marks: &[Mark],
        error: &str,
        now: Millis,
    ) -> Result<(), HostError> {
        let message = Message::Event {
            source: source.clone(),
            event: event.clone(),
            marks: marks.to_vec(),
            group: None,
        };
        // A redelivery finds it dead already, whatever marks it carries.
        if !self.has_letter(conn, source, event.seq)? {
            let body = serde_json::to_string(&message).map_err(HostError::corrupt)?;
            conn.exec(
                "INSERT INTO gesta_dead (target, body, attempts, error, at)
                 VALUES (?1, ?2, 0, ?3, ?4)",
                &[self.name.as_str().into(), body.into(), error.into(), SqlValue::int(now)],
            )?;
        }
        self.change_in(
            conn,
            TableGroup::Park,
            "DELETE FROM gesta_grouped WHERE source = ?1 AND seq = ?2",
            &[source.to_string().into(), SqlValue::int(event.seq)],
        )?;
        // It will never be applied here, so what waits on it is dead-lettered too.
        self.skip(conn, source, event.seq, error)
    }

    /// Whether this key's own dead letters hold event `seq` of `source`.
    fn has_letter(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
    ) -> Result<bool, HostError> {
        let rows = conn
            .query("SELECT body FROM gesta_dead WHERE target = ?1", &[self.name.as_str().into()])?;
        for row in &rows {
            let message: Message = Cols::new(row, "dead letter").decode(0)?;
            if let Message::Event { source: from, event, .. } = message
                && from == *source
                && event.seq == seq
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether this key gave event `seq` of `source` up: a redelivery (its ack was lost) is
    /// acknowledged, not tried again. One only skipped on its way is not: if its source sends it
    /// after all, it is applied.
    pub(super) fn gave_up(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        seq: u64,
    ) -> Result<bool, HostError> {
        Ok(self.is_skipped(conn, source, seq)? && self.has_letter(conn, source, seq)?)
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
        for (source, seq) in &staged.reached {
            conn.exec(
                "INSERT INTO gesta_checkpoints (source, seq) VALUES (?1, ?2)
                 ON CONFLICT (source) DO UPDATE SET seq = excluded.seq",
                &[source.as_str().into(), SqlValue::int(*seq)],
            )?;
        }
        conn.exec(
            "UPDATE gesta_meta SET version = ?1, state = ?2, hlc = MAX(hlc, ?3) WHERE id = 1",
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

/// Why a decision's event is dead-lettered with member `at` of it (`{source}:{seq}`).
fn dead_member(at: &str, tx: &str, error: &str) -> String {
    format!("{at} of its decision {tx} was dead-lettered: {error}")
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
