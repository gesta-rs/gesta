//! Recalling the copies of events an instance has removed ([`gesta_core::Compaction`]).
//!
//! A rewrite tells each consumer what became of every event it changed. It cannot for an event
//! the instance no longer holds. So the instance remembers who holds copies of what it removed
//! (`gesta_holders`), and a rewrite's `recall` step sends each holder the rewrite itself, to
//! apply to its own copies ([`Message::Recall`]): a view key, a handler projection's store, and
//! the compaction's keeper. A SQL projection is sent the statements its recall handler makes, and
//! a delete tells a view key to drop everything through the floor, as it does anyway.
//!
//! A view key records a recall and applies it in its `rewrite` job, which can fetch the keys a
//! replacement seals under. One transaction changes every local copy and marks the archived
//! segments that may hold others, so no copy is given to the handler twice: a rewrite is pure, but
//! need not leave its own output alone.
//!
//! A holder this build does not declare cannot be told, unless the model retired it
//! ([`gesta_core::ModelBuilder::retire`]). A rewrite is refused while there is one, as it is for any
//! consumer out of reach ([`Object::out_of_reach`]), and ends failed if a rollback comes once it
//! runs: it never says it is done while a copy it knows of is left.
//!
//! A recall erases: a copy its handler cannot decide (it fails, panics, or makes something that
//! cannot be stored) becomes a dropped event.

use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};

use gesta_core::{
    Address, DELETE_REWRITE, Json, KitError, MadeFrom, Message, Millis, Outgoing, Recalled,
    StoredEvent, StreamId, Target,
};

use super::reasons::SEND_AGAIN;
use super::rewrite::{Active, COPIES, REWRITE_JOB, RewriteStep, view_target};
use super::rewritten::PATCHED;
use super::{Applied, Cols, Cursor, Object};
use crate::ingress::{self, SealKeys, SealPlan, Site};
use crate::schema::TableGroup;
use crate::vault::DataKey;
use crate::{BUILD_RETRY, HostError, Note, SqlConn, SqlValue};

/// The position a projection's recall statements are fenced at: no event has it.
const NO_EVENT: u64 = 0;

/// A rewrite to apply to copies of `source`'s events through `through`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Recall {
    /// Its `gesta_recalls` row, at a view key.
    pub(super) id: u64,
    pub(super) source: StreamId,
    /// The rewrite's id.
    pub(super) rewrite: String,
    /// The rewrite's name.
    pub(super) name: String,
    pub(super) input: Json,
    pub(super) through: u64,
}

/// The data keys a recall seals its replacements under, and what applying it has come to so far.
pub(super) struct Recalling<'a> {
    keys: &'a SealKeys,
    /// The subjects whose keys are not in hand, `o:{instance}` for the source's own: what was
    /// made without them is not to be stored.
    missing: BTreeSet<String>,
    /// Copies dropped because the handler could not decide them.
    undecided: usize,
    /// Whether a value was sealed under the source's own subject.
    pub(super) sealed_own: bool,
}

impl<'a> Recalling<'a> {
    pub(super) fn new(keys: &'a SealKeys) -> Self {
        Self { keys, missing: BTreeSet::new(), undecided: 0, sealed_own: false }
    }

    /// The keys to fetch before anything can be stored, if any are missing.
    pub(super) fn fetch(&self) -> Option<RewriteStep> {
        (!self.missing.is_empty())
            .then(|| RewriteStep::Keys(self.missing.iter().cloned().collect()))
    }

    fn give_up(&mut self, event: &StoredEvent) -> StoredEvent {
        self.undecided += 1;
        event.dropped()
    }
}

// -------------------------------------------------------------------------------------------------
// At the instance.
// -------------------------------------------------------------------------------------------------

impl Object {
    /// The next holders of events this instance removed, each sent the rewrite; after the last,
    /// the keeper, and on to the copies here. A projection is a step of its own: its recall
    /// handler is domain code, and one that fails is recorded and passed over, so the rewrite
    /// ends failed with every other holder told.
    pub(super) fn rewrite_recall(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        let holders = self.query_in(
            conn,
            TableGroup::Compaction,
            "SELECT id, target FROM gesta_holders WHERE id > ?1 ORDER BY id LIMIT ?2",
            &[SqlValue::int(active.cursor), SqlValue::int(self.limits.segment_rows)],
        )?;
        let floor = self.floor(conn)?;
        let (mut messages, mut last) = (Vec::new(), active.cursor);
        for row in &holders {
            let cols = Cols::new(row, "holder");
            let (id, holder) = (cols.u64(0)?, cols.str(1)?);
            if let Some(target) = self.undeclared(holder)? {
                last = id;
                if !self.model.retired(&target) {
                    self.recall_failed(conn, active, &format!(
                        "{target} holds copies of events this instance removed, and this build does \
                         not declare it: declare or retire it, {SEND_AGAIN}"
                    ))?;
                }
                continue;
            }
            if let Some(projection) = holder.strip_prefix("projection:") {
                if last > active.cursor {
                    break;
                }
                last = id;
                match self.recall_projection(active, projection, floor) {
                    Ok(message) => messages.extend(message),
                    Err(error) => self.recall_failed(conn, active, &error.to_string())?,
                }
                break;
            }
            last = id;
            messages.push(self.recall_key(active, holder, floor)?);
        }
        if holders.is_empty() {
            self.stage(conn, self.recall_keeper(conn, active)?.as_slice(), now)?;
            self.set_rewrite(conn, active, COPIES, 0)?;
            return Ok(RewriteStep::More);
        }
        self.stage_notices(conn, &messages, now)?;
        self.set_rewrite(conn, active, &active.state, last)?;
        Ok(RewriteStep::More)
    }

    /// A step of the recall panicked: only a projection's recall handler can. Record it, and pass
    /// over that projection.
    pub(super) fn recall_panicked(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        error: &str,
    ) -> Result<(), HostError> {
        self.recall_failed(conn, active, error)?;
        let at_fault = self.query_in(
            conn,
            TableGroup::Compaction,
            "SELECT MIN(id) FROM gesta_holders WHERE id > ?1",
            &[SqlValue::int(active.cursor)],
        )?;
        let next = at_fault.first().and_then(|row| row.first()?.as_u64());
        self.set_rewrite(conn, active, &active.state, next.unwrap_or(active.cursor))
    }

    fn recall_failed(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        error: &str,
    ) -> Result<(), HostError> {
        self.change_in(
            conn,
            TableGroup::Rewrites,
            "UPDATE gesta_rewrites SET error = COALESCE(error, ?2) WHERE id = ?1",
            &[active.id.as_str().into(), error.into()],
        )?;
        Ok(())
    }

    /// Rewrite `active`, for whoever holds copies of the events through `through`.
    fn recall_of(&self, active: &Active, through: u64) -> Result<Message, HostError> {
        Ok(Message::Recall {
            source: self.stream()?,
            rewrite: active.id.clone(),
            ordinal: active.ordinal,
            name: active.rewrite.clone(),
            input: active.input.clone(),
            through,
        })
    }

    /// The consumer `holder` belongs to (`view:{View}` or `projection:{Name}`), if this build
    /// does not declare it.
    fn undeclared(&self, holder: &str) -> Result<Option<String>, HostError> {
        if holder.starts_with("projection:") {
            let declared = self.tracked_routes()?.iter().any(|route| route.target == holder);
            return Ok((!declared).then(|| holder.to_string()));
        }
        let key = view_target(holder)?;
        Ok((!self.model.contains(&key)).then(|| format!("view:{}", key.name)))
    }

    /// A consumer that may hold copies of this instance's events and that this build cannot tell of
    /// a rewrite: it was sent events, the build does not declare that it reads them, and the
    /// model has not retired it. Which of its keys hold a copy, only its own code can say, from
    /// the events as they are now: while there is one, no rewrite or delete may start.
    pub(super) fn out_of_reach(&self, conn: &dyn SqlConn) -> Result<Option<String>, HostError> {
        if let Some(target) = self.events_out_of_reach(conn)? {
            return Ok(Some(target));
        }
        let holders = self.query_in(
            conn,
            TableGroup::Compaction,
            "SELECT target FROM gesta_holders ORDER BY id",
            &[],
        )?;
        for row in &holders {
            let undeclared = self.undeclared(Cols::new(row, "holder").str(0)?)?;
            if let Some(target) = undeclared.filter(|target| !self.model.retired(target)) {
                return Ok(Some(target));
            }
        }
        Ok(None)
    }

    /// [`Object::out_of_reach`], for the events the instance still has. A rewrite asks again
    /// before each page: a rollback may have come since the last. The holders of events removed
    /// are its recall's to tell, or to fail for ([`Object::rewrite_recall`]).
    pub(super) fn events_out_of_reach(
        &self,
        conn: &dyn SqlConn,
    ) -> Result<Option<String>, HostError> {
        let declared: BTreeSet<_> = self.tracked_routes()?.into_iter().map(|r| r.target).collect();
        let mut missing = self.read_cursors(conn)?;
        missing.retain(|target, _| !declared.contains(target) && !self.model.retired(target));
        if missing.is_empty() {
            return Ok(None);
        }
        let (floor, bases) = (self.floor(conn)?, self.route_bases(conn)?);
        // At the floor, it was told of the delete, or is a holder; at its base, sent nothing yet.
        let holds =
            |(target, cursor): &(String, Cursor)| cursor.sent() > floor.max(bases.of(target));
        Ok(missing.into_iter().find(holds).map(|(target, _)| target))
    }

    /// What view key `holder` (`view:{View}/{key}`) is sent.
    fn recall_key(&self, active: &Active, holder: &str, floor: u64) -> Result<Outgoing, HostError> {
        if active.deletes() {
            let source = self.stream()?;
            return self.notice(&source, active, holder, Vec::new(), Some(floor), false);
        }
        let target = Target::Object(view_target(holder)?);
        Ok(Outgoing { target, message: self.recall_of(active, floor)? })
    }

    /// What projection `name` is sent: its recall handler's statements, applied once, or the
    /// recall itself, for a handler projection.
    fn recall_projection(
        &self,
        active: &Active,
        name: &str,
        floor: u64,
    ) -> Result<Option<Outgoing>, HostError> {
        let kit = self.aggregate_kit()?;
        if kit.handlers().contains(&name) {
            let target = Target::Sink(name.to_string());
            return Ok(Some(Outgoing { target, message: self.recall_of(active, floor)? }));
        }
        let what = Recalled::new(&active.rewrite, &active.input);
        let Some(sql) = kit.recall_projection(name, &self.address.key, floor, &what)? else {
            return Ok(None);
        };
        Ok(Some(Outgoing {
            target: sql.target,
            message: Message::RewriteProject {
                projection: sql.projection,
                source: self.stream()?,
                seq: NO_EVENT,
                rewrite: active.id.clone(),
                statements: sql.statements,
                made_from: Some(MadeFrom::Recall {
                    name: active.rewrite.clone(),
                    input: active.input.clone(),
                    through: floor,
                }),
            },
        }))
    }

    /// What the keeper is sent: the rewrite, through the base. It may hold events past the floor:
    /// it takes a page before the instance removes it. A build without the compaction has no
    /// keeper to tell, so the rewrite fails.
    fn recall_keeper(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
    ) -> Result<Option<Outgoing>, HostError> {
        let base = self.base(conn)?;
        if base == 0 {
            return Ok(None);
        }
        let Some(kit) = self.model.compaction(&self.address.name) else {
            self.recall_failed(
                conn,
                active,
                &format!(
                    "a keeper was handed events this instance removed, and this build declares no \
                 compaction of {}: declare it, {SEND_AGAIN}",
                    self.address.name
                ),
            )?;
            return Ok(None);
        };
        let target = Target::Keeper(kit.name().to_string());
        Ok(Some(Outgoing { target, message: self.recall_of(active, base)? }))
    }
}

// -------------------------------------------------------------------------------------------------
// A copy.
// -------------------------------------------------------------------------------------------------

impl Object {
    /// What `recall` makes of a copy of `event`: `None` to leave it, or what to store in its
    /// place, sealed. A key it lacks is recorded in `at`, and nothing made then may be stored.
    ///
    /// The replacement stays where the copy is, wherever its view keys now point: the instance
    /// can no longer refuse one that moved ([`KitError::RewriteMovesEvent`]).
    pub(super) fn recall_event(
        &self,
        recall: &Recall,
        event: &StoredEvent,
        at: &mut Recalling<'_>,
    ) -> Result<Option<StoredEvent>, HostError> {
        if event.is_dropped() {
            return Ok(None);
        }
        if recall.name == DELETE_REWRITE {
            return Ok(Some(event.dropped()));
        }
        let kit = self.model.rewrite(&recall.name);
        let kit = kit.ok_or_else(|| KitError::UnknownRewrite { rewrite: recall.name.clone() })?;
        let mut new = match catch_unwind(AssertUnwindSafe(|| kit.rewrite(&recall.input, event))) {
            Ok(Ok(None)) => return Ok(None),
            Ok(Ok(Some(new))) => new,
            Ok(Err(_)) | Err(_) => return Ok(Some(at.give_up(event))),
        };
        if new.is_dropped() {
            return Ok(Some(new));
        }
        let Ok(plan) = ingress::plan_stored(&new.payload, self.limits.max_subjects) else {
            return Ok(Some(at.give_up(event)));
        };
        if plan.seals() {
            if self.model.vault().is_none() {
                return Ok(Some(at.give_up(event)));
            }
            let address = Address::aggregate(&*recall.source.aggregate, &*recall.source.id);
            let source = self.model.object_name(&address);
            let own = format!("o:{source}");
            let sealing = plan.named().chain(plan.own().then_some(own.as_str()));
            let missing: Vec<_> =
                sealing.filter(|to| !at.keys.has(to)).map(str::to_string).collect();
            if !missing.is_empty() {
                at.missing.extend(missing);
                return Ok(None);
            }
            at.sealed_own |= plan.own();
            let key = at.keys.held(&own);
            self.seal_replacement(&recall.rewrite, &source, key, &mut new, &plan, at.keys)?;
        }
        match self.encode("event", &new.payload) {
            Ok(_) => Ok(Some(new)),
            Err(_) => Ok(Some(at.give_up(event))),
        }
    }

    /// Seal the plain values of a rewrite's replacement of an event of instance `source` (its
    /// object's name), as a command's are sealed at ingress. `own` is the instance's own key,
    /// `None` once its subject is forgotten. A subject that was forgotten gets a key made for the
    /// one value and dropped at once: the box never opens.
    pub(super) fn seal_replacement(
        &self,
        rewrite: &str,
        source: &str,
        own: Option<&DataKey>,
        new: &mut StoredEvent,
        plan: &SealPlan,
        keys: &SealKeys,
    ) -> Result<(), HostError> {
        let vault = self.unlocked()?;
        let model = self.model.name();
        let place = format!("{}\0{rewrite}\0{}", self.name, new.seq);
        let mut sealing = keys.clone();
        if plan.own() {
            let key = match own {
                Some(key) => key.clone(),
                None => DataKey::discarded(model, &format!("o:{source}"), &place, vault.entropy())?,
            };
            sealing.insert("own", key);
        }
        for to in plan.named().filter(|to| keys.is_forgotten(to)) {
            sealing.insert(to, DataKey::discarded(model, to, &place, vault.entropy())?);
        }
        let command_id = match self.name == source {
            true => format!("{rewrite}\0{}", new.seq),
            false => format!("{rewrite}\0{}\0{}", new.seq, self.name),
        };
        let site = Site { model, object: source, command_id: &command_id };
        ingress::seal(&mut new.payload, &site, &sealing, vault.entropy())
    }

    /// Report the copies `at` dropped undecided, once what it made is stored.
    pub(super) fn recalled_with(&self, at: &Recalling<'_>) {
        let mut warnings = self.warnings.get();
        warnings.undecided = warnings.undecided.saturating_add(at.undecided);
        self.warnings.set(warnings);
    }
}

// -------------------------------------------------------------------------------------------------
// At a view key.
// -------------------------------------------------------------------------------------------------

/// A copy a recall changed, where a view key keeps it.
struct Changed {
    /// The table, one of [`PATCHED`], or `None` for a dead letter.
    table: Option<&'static str>,
    /// The event's position, or the dead letter's row id.
    at: u64,
    /// The new event, or the dead letter's new body.
    text: String,
}

/// The archived inbox segments that may hold source `?1`'s events `?2..=?3`: one whose index says
/// so, or one with no index (sealed before segments had one).
pub(super) const HOLDING: &str = "s.log = 'inbox' AND s.sealed = 1 AND (
     EXISTS (SELECT 1 FROM gesta_segment_sources x
             WHERE x.log = s.log AND x.first = s.first AND x.source = ?1
               AND x.low <= ?3 AND x.high >= ?2)
     OR NOT EXISTS (SELECT 1 FROM gesta_segment_sources x
                    WHERE x.log = s.log AND x.first = s.first))";

impl Object {
    /// A recall reached this key: record it, for the key's `rewrite` job to apply. One heard
    /// again is ignored for as long as commands are deduplicated. A build that does not know the
    /// rewrite, or cannot read its input, answers [`HostError::UnknownTarget`]: a rollout is in
    /// progress, and the recall comes again.
    pub(super) fn recalled(
        &self,
        conn: &dyn SqlConn,
        recall: &Recall,
        ordinal: u64,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        self.consumer_kit()?;
        let known = self.model.rewrite(&recall.name);
        if known.is_none_or(|kit| kit.check_input(&recall.input).is_err()) {
            return Err(HostError::UnknownTarget {
                object: self.name.clone(),
                target: format!("rewrite {}", recall.name),
            });
        }
        self.prepare(conn)?;
        let (source, rewrite) = (recall.source.to_string(), recall.rewrite.as_str());
        self.remember_ordinal(conn, &source, ordinal)?;
        let covered = self.query_in(
            conn,
            TableGroup::Heard,
            "SELECT 1 FROM gesta_rewritten_at WHERE source = ?1 AND rewrite = ?2",
            &[source.as_str().into(), rewrite.into()],
        )?;
        self.ensure(conn, TableGroup::Recalls)?;
        let recorded = match covered.is_empty() {
            false => Vec::new(),
            true => conn.query(
                "INSERT INTO gesta_recalls (source, rewrite, name, input, through)
                 VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT (source, rewrite) DO NOTHING
                 RETURNING id",
                &[
                    source.as_str().into(),
                    rewrite.into(),
                    recall.name.as_str().into(),
                    serde_json::to_string(&recall.input).map_err(HostError::corrupt)?.into(),
                    SqlValue::int(recall.through),
                ],
            )?,
        };
        if recorded.is_empty() {
            return Ok(Applied { value: Note::Duplicate, alarm: self.next_alarm(conn)? });
        }
        self.ensure(conn, TableGroup::Heard)?;
        conn.exec(
            "INSERT INTO gesta_rewrite_heard (source, rewrite, heard) VALUES (?1, ?2, 1)
             ON CONFLICT (source, rewrite) DO UPDATE SET heard = heard + 1",
            &[source.into(), rewrite.into()],
        )?;
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2) ON CONFLICT (name) DO NOTHING",
            &[REWRITE_JOB.into(), SqlValue::int(now)],
        )?;
        Ok(Applied { value: Note::Applied, alarm: self.next_alarm(conn)? })
    }

    /// The first stage of a key's pass: apply the oldest recall not yet applied to every copy
    /// kept here, and mark the archived segments that may hold others, in one transaction.
    /// `None` once every recall is applied. A recall this build does not know (a rollback) waits.
    pub(super) fn recall_stage(
        &self,
        conn: &dyn SqlConn,
        keys: &SealKeys,
        now: Millis,
    ) -> Result<Option<RewriteStep>, HostError> {
        let recalls = self.recalls(conn, "r.input IS NOT NULL", &[])?;
        if recalls.iter().any(|(recall, _)| self.model.rewrite(&recall.name).is_none()) {
            conn.exec(
                "UPDATE gesta_jobs SET due_at = ?2 WHERE name = ?1",
                &[REWRITE_JOB.into(), SqlValue::int(now.saturating_add(BUILD_RETRY))],
            )?;
            return Ok(Some(RewriteStep::Idle));
        }
        let Some((recall, _)) = recalls.into_iter().find(|(_, applied)| !applied) else {
            return Ok(None);
        };
        let mut at = Recalling::new(keys);
        let changed = self.recall_copies(conn, &recall, &mut at)?;
        if let Some(fetch) = at.fetch() {
            return Ok(Some(fetch));
        }
        let source = recall.source.to_string();
        for Changed { table, at, text } in changed {
            match table {
                Some(table) => conn.exec(
                    &format!("UPDATE {table} SET event = ?3 WHERE source = ?1 AND seq = ?2"),
                    &[source.as_str().into(), SqlValue::int(at), text.into()],
                )?,
                None => conn.exec(
                    "UPDATE gesta_dead SET body = ?2 WHERE id = ?1",
                    &[SqlValue::int(at), text.into()],
                )?,
            };
        }
        self.recalled_with(&at);
        self.replan_inbox(conn)?;
        if self.has(conn, TableGroup::Archive)? {
            conn.exec(
                &format!(
                    "INSERT INTO gesta_recall_segments (segment, recall)
                     SELECT s.first, ?4 FROM gesta_segments s WHERE {HOLDING}"
                ),
                &[
                    source.into(),
                    SqlValue::int(1),
                    SqlValue::int(recall.through),
                    SqlValue::int(recall.id),
                ],
            )?;
        }
        self.change_in(
            conn,
            TableGroup::Recalls,
            "UPDATE gesta_recalls SET applied = 1 WHERE id = ?1",
            &[SqlValue::int(recall.id)],
        )?;
        Ok(Some(RewriteStep::More))
    }

    /// What `recall` changes of the copies in this key's tables, a page read at a time.
    fn recall_copies(
        &self,
        conn: &dyn SqlConn,
        recall: &Recall,
        at: &mut Recalling<'_>,
    ) -> Result<Vec<Changed>, HostError> {
        let source = recall.source.to_string();
        let mut changed = Vec::new();
        for table in PATCHED {
            if !self.holds(conn, table)? {
                continue;
            }
            let mut after = 0;
            loop {
                let rows = conn.query(
                    &format!(
                        "SELECT seq, event FROM {table} WHERE source = ?1 AND seq > ?2
                             AND seq <= ?3 ORDER BY seq LIMIT ?4"
                    ),
                    &[
                        source.as_str().into(),
                        SqlValue::int(after),
                        SqlValue::int(recall.through),
                        SqlValue::int(self.limits.segment_rows.max(1)),
                    ],
                )?;
                if rows.is_empty() {
                    break;
                }
                for row in &rows {
                    let cols = Cols::new(row, "copy");
                    after = cols.u64(0)?;
                    if let Some(new) = self.recall_event(recall, &cols.decode(1)?, at)? {
                        let text = serde_json::to_string(&new).map_err(HostError::corrupt)?;
                        changed.push(Changed { table: Some(table), at: after, text });
                    }
                }
            }
        }
        for row in &conn.query("SELECT id, body FROM gesta_dead", &[])? {
            let cols = Cols::new(row, "dead letter");
            let mut message: Message = cols.decode(1)?;
            let Message::Event { source, event, .. } = &mut message else { continue };
            if *source != recall.source || event.seq > recall.through {
                continue;
            }
            if let Some(new) = self.recall_event(recall, event, at)? {
                *event = new;
                let text = serde_json::to_string(&message).map_err(HostError::corrupt)?;
                changed.push(Changed { table: None, at: cols.u64(0)?, text });
            }
        }
        Ok(changed)
    }

    /// The recalls to apply to archived inbox segment `segment` (its `first`), in the order they
    /// were heard.
    pub(super) fn segment_recalls(
        &self,
        conn: &dyn SqlConn,
        segment: u64,
    ) -> Result<Vec<Recall>, HostError> {
        let marked = "r.id IN (SELECT recall FROM gesta_recall_segments WHERE segment = ?1)";
        let recalls = self.recalls(conn, marked, &[SqlValue::int(segment)])?;
        Ok(recalls.into_iter().map(|(recall, _)| recall).collect())
    }

    /// The recalls `filter` picks, oldest first, and whether each was applied here.
    fn recalls(
        &self,
        conn: &dyn SqlConn,
        filter: &str,
        params: &[SqlValue],
    ) -> Result<Vec<(Recall, bool)>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Recalls,
            &format!(
                "SELECT r.id, r.source, r.rewrite, r.name, r.input, r.through, r.applied
                 FROM gesta_recalls r WHERE {filter} ORDER BY r.id"
            ),
            params,
        )?;
        rows.iter()
            .map(|row| {
                let cols = Cols::new(row, "recall");
                let recall = Recall {
                    id: cols.u64(0)?,
                    source: StreamId::parse(cols.str(1)?)
                        .ok_or_else(|| HostError::corrupt("recall source"))?,
                    rewrite: cols.str(2)?.to_string(),
                    name: cols.str(3)?.to_string(),
                    input: cols.json(4)?,
                    through: cols.u64(5)?,
                };
                Ok((recall, cols.u64(6)? == 1))
            })
            .collect()
    }

    /// Whether a recall has copies left to change: here, or in an archived segment.
    pub(super) fn recalls_left(&self, conn: &dyn SqlConn) -> Result<bool, HostError> {
        let left = self.query_in(
            conn,
            TableGroup::Recalls,
            "SELECT 1 FROM gesta_recalls WHERE applied = 0
             UNION ALL SELECT 1 FROM gesta_recall_segments LIMIT 1",
            &[],
        )?;
        Ok(!left.is_empty())
    }

    /// Blank the input of every recall with nothing left to change, so nothing keeps what it
    /// looked for.
    pub(super) fn blank_recalls(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        self.change_in(
            conn,
            TableGroup::Recalls,
            "UPDATE gesta_recalls SET input = NULL WHERE applied = 1 AND input IS NOT NULL
                 AND id NOT IN (SELECT recall FROM gesta_recall_segments)",
            &[],
        )?;
        Ok(())
    }

    /// Forget the recalls of rewrites this key no longer remembers covering: none comes again.
    pub(super) fn prune_recalls(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        self.change_in(
            conn,
            TableGroup::Recalls,
            "DELETE FROM gesta_recalls WHERE input IS NULL
                 AND NOT EXISTS (SELECT 1 FROM gesta_rewrite_heard h
                                 WHERE h.source = gesta_recalls.source
                                   AND h.rewrite = gesta_recalls.rewrite)
                 AND NOT EXISTS (SELECT 1 FROM gesta_rewritten_at a
                                 WHERE a.source = gesta_recalls.source
                                   AND a.rewrite = gesta_recalls.rewrite)",
            &[],
        )?;
        Ok(())
    }
}
