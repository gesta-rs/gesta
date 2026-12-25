//! Backfill's control messages: the directory that lists every aggregate instance, the run that
//! walks it, and an instance's side of both.
//!
//! - An instance lists itself at its first commit or alarm: `List` to its leaf node, naming the
//!   merge targets a new instance holds for.
//! - A run sends `Pass` to each root; each node records it, forwards it to its children and the
//!   instances it lists, and reports up once each has reported. An empty leaf answers at once,
//!   in the delivery's reply, and writes nothing.
//! - A node that forwards a pass to no one answers `empty`, and its parent skips it from then
//!   on. A node announces itself to its parent (`Occupied`) the first time it holds something,
//!   and again for an instance first written earlier than any it announced. The parent stops
//!   skipping it and replays to it each pass it skipped that such an instance could need: one
//!   that began no earlier than `max_drift` before the instance was first written.
//! - A node waits for its child nodes by bit (`gesta_pass.waiting`) and for its instances by
//!   row (`gesta_waits`).
//! - A rewrite run's `Close` walks only the directory. Each node forgets the input and fences
//!   the run, even at an empty leaf. `Closed` travels back up once every child has answered.
//!   A fenced node replays none of the run's passes.
//! - A poked instance brings its cursors up to date (a lagging target starts discovery) and
//!   reports once the target's history is delivered.
//! - A merge target's run follows its discovery pass with a `go` pass: the barrier has passed.
//!   Each source releases the deliveries it held, sends `Go` to every key it fed, turns live,
//!   and reports once each key has answered `Merged`. A node that has seen the `go` pass answers
//!   a new instance's listing `Settled`, which does the same without a pass.
//! - An instance that finds a target lagging sends the run `Begin` (it starts the run if there
//!   is none) and reports to the run directly once caught up: the run is complete when its last
//!   pass is done and every such source has reported.

use gesta_core::{
    Address, Control, Counts, Joiner, Json, MAX_RUN_FAILURES, Message, Millis, ObjectKind,
    Outgoing, Path, Plan, Report, RunFailure, Target,
    directory::{self, MAX_DEPTH},
    rewrite_of_target, run_rewrite_id,
};

use serde::{Deserialize, Serialize};

use super::{
    Applied, Cols, Object,
    discover::{DISCOVER_JOB, HOLDING, LIVE},
    reasons,
};
use crate::schema::TableGroup;
use crate::{
    BUILD_RETRY, HostError, HotKey, Note, PassStatus, RewriteRequest, RunState, RunStatus,
    SealKeys, SqlConn, SqlValue, archive::Log,
};

const DISCOVERING: &str = "discovering";
const COMPLETE: &str = "complete";
const ASKED: &str = "asked";
const PASSED: &str = "passed";
/// Of a pass `p` at this node: 1 if its rewrite run was closed here, 0 if not.
const FENCES: &str = "(SELECT COUNT(*) FROM gesta_close c WHERE c.target = p.target)";
/// Hot keys a run's status lists.
const HOT_SHOWN: i64 = 20;

/// What a directory node keeps in its `gesta_meta.state`. Child nodes are bits, by their last
/// hex digit. The masks are only ever set, so their messages may arrive in any order: a child is
/// skipped while it is `empty` and not `occupied`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct NodeState {
    /// The node listed more than its leaf size and handed every listing down.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    split: bool,
    /// Child nodes that answered a pass `empty`.
    #[serde(skip_serializing_if = "is_none16")]
    empty: u16,
    /// Child nodes that announced themselves ([`Control::Occupied`]).
    #[serde(skip_serializing_if = "is_none16")]
    occupied: u16,
    /// The oldest `since` this node has announced to its parent.
    #[serde(skip_serializing_if = "Option::is_none")]
    announced: Option<Millis>,
}

fn is_none16(mask: &u16) -> bool {
    *mask == 0
}

impl NodeState {
    /// The child nodes a pass skips.
    fn skips(&self) -> u16 {
        self.empty & !self.occupied
    }
}

/// Why this build does not have the consumer a message is for ([`Object::absent`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Absent {
    /// It is not declared: the deployment was rolled back past it, or it was removed and never
    /// retired. A later build may have it, so the message waits.
    Undeclared,
    /// It was removed for good ([`gesta_core::ModelBuilder::retire`]): nothing is owed to it.
    Retired,
}

/// A child node of a directory node, and its bit in the node's masks.
struct ChildNode {
    path: String,
    target: Target,
    name: String,
    bit: u16,
}

impl Object {
    /// Process a backfill control message ([`Message::Control`]).
    pub(super) fn control(
        &self,
        conn: &dyn SqlConn,
        control: &Control,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        match (self.address.kind, control) {
            (ObjectKind::Directory, Control::List { id, moved, holding, since }) => {
                self.list(conn, id, *moved, holding, *since, now)
            }
            (ObjectKind::Directory, Control::Pass { target, pass, from, go, input, served }) => {
                self.node_pass(conn, target, *pass, from, *go, input, *served, now)
            }
            (ObjectKind::Directory, Control::Occupied { path, since }) => {
                self.occupied(conn, path, *since, now)
            }
            (ObjectKind::Directory, Control::Close { target, from })
                if rewrite_of_target(target).is_some() =>
            {
                self.node_close(conn, target, from, now)
            }
            (ObjectKind::Directory | ObjectKind::Run, Control::Closed { target, from }) => {
                self.receive_closed(conn, target, from, now)
            }
            (ObjectKind::Directory, Control::Settled { target }) => {
                self.node_settled(conn, target, now)
            }
            (ObjectKind::Aggregate, Control::Pass { target, pass, from, go, input, served }) => {
                self.poke(conn, target, *pass, from, *go, input, *served, now)
            }
            (ObjectKind::Aggregate, Control::Settled { target }) => {
                self.prepare(conn)?;
                self.check_routes(conn, now)?;
                self.ensure(conn, TableGroup::Backfill)?;
                conn.exec(
                    "INSERT INTO gesta_pokes (target, pass, sender, go) VALUES (?1, 0, '', 1)
                     ON CONFLICT DO NOTHING",
                    &[target.as_str().into()],
                )?;
                self.settle_pokes(conn, now)?;
                Ok(Applied { value: Note::Applied, alarm: self.next_alarm(conn)? })
            }
            (ObjectKind::Aggregate, Control::Merged { target, key }) => {
                self.prepare(conn)?;
                self.change_in(
                    conn,
                    TableGroup::Backfill,
                    "DELETE FROM gesta_fed WHERE target = ?1 AND key = ?2",
                    &[target.as_str().into(), key.as_str().into()],
                )?;
                self.settle_pokes(conn, now)?;
                self.wake_compaction(conn, now)?;
                Ok(Applied { value: Note::Applied, alarm: self.next_alarm(conn)? })
            }
            (ObjectKind::Directory | ObjectKind::Run, Control::Report { report }) => {
                self.prepare(conn)?;
                let alarm = self.receive_report(conn, report, now)?;
                Ok(Applied { value: Note::Applied, alarm: alarm.or(self.next_alarm(conn)?) })
            }
            (ObjectKind::Run, Control::Begin { plan, by }) => {
                let applied = self.begin_in(conn, plan, by, now)?;
                Ok(Applied { value: Note::Applied, alarm: applied.alarm })
            }
            (ObjectKind::Run, Control::Hot { key, feeds }) => {
                self.prepare(conn)?;
                conn.exec(
                    "INSERT INTO gesta_hot (key, feeds) VALUES (?1, ?2)
                     ON CONFLICT (key) DO UPDATE SET feeds = MAX(feeds, excluded.feeds)",
                    &[key.as_str().into(), SqlValue::int(*feeds)],
                )?;
                Ok(Applied::new(Note::Applied))
            }
            (
                ObjectKind::View | ObjectKind::Part,
                Control::Feed { .. } | Control::FeedEnd { .. } | Control::Go { .. },
            ) => self.merge_control(conn, control, now),
            _ => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "this backfill message",
            }),
        }
    }

    /// A report for this object: from a child or instance it waits for, or (at a run) from a
    /// source that joined it. A child node's report clears its bit in the pass's `waiting`; an
    /// instance's deletes its wait row (as does a child's, for a pass begun before the bits). A
    /// report nothing waits for (a duplicate, or an answer to a replay) counts nothing. A child
    /// node that answered `empty` is skipped from then on, unless it has announced itself.
    /// Returns the alarm if it reported up in turn.
    pub(super) fn receive_report(
        &self,
        conn: &dyn SqlConn,
        report: &Report,
        now: Millis,
    ) -> Result<Option<Millis>, HostError> {
        if self.address.kind == ObjectKind::Run && report.pass == 0 {
            let joined = conn.query(
                "DELETE FROM gesta_late WHERE source = ?1 RETURNING source",
                &[report.from.as_str().into()],
            )?;
            if !joined.is_empty() {
                conn.exec(
                    "UPDATE gesta_run SET sources = sources + ?1, events = events + ?2,
                        keys = keys + ?3",
                    &[
                        SqlValue::int(report.counts.sources),
                        SqlValue::int(report.counts.events),
                        SqlValue::int(report.counts.keys),
                    ],
                )?;
                return self.settle_run(conn, now);
            }
            return Ok(None);
        }
        let counts = [
            SqlValue::int(report.counts.sources),
            SqlValue::int(report.counts.events),
            SqlValue::int(report.counts.keys),
        ];
        let mut counted = false;
        if self.address.kind == ObjectKind::Directory {
            let mut state = self.node_state(conn)?;
            if let Some(child) =
                self.child_nodes(&state).into_iter().find(|child| child.name == report.from)
            {
                let bit = SqlValue::int(u64::from(child.bit));
                let [sources, events, keys] = counts.clone();
                // An empty child served nothing, so what it lists later still needs a rewrite
                // run's pass: record it as skipped, for its announcement to replay.
                let missed = report.empty && rewrite_of_target(&report.target).is_some();
                let missed = SqlValue::int(if missed { u64::from(child.bit) } else { 0 });
                let cleared = conn.query(
                    "UPDATE gesta_pass SET waiting = waiting & ~?1, sources = sources + ?2,
                        events = events + ?3, keys = keys + ?4, skipped = skipped | ?7
                     WHERE target = ?5 AND pass = ?6 AND waiting & ?1 != 0
                     RETURNING 1",
                    &[
                        bit,
                        sources,
                        events,
                        keys,
                        report.target.as_str().into(),
                        SqlValue::int(report.pass),
                        missed,
                    ],
                )?;
                counted = !cleared.is_empty();
                // Occupied wins: an empty answer that arrives after the child announced itself
                // was given before it held anything.
                if report.empty && (state.empty | state.occupied) & child.bit == 0 {
                    state.empty |= child.bit;
                    self.set_node_state(conn, &state)?;
                }
            }
        }
        if !counted {
            let waited = conn.query(
                "DELETE FROM gesta_waits WHERE target = ?1 AND pass = ?2 AND child = ?3
                 RETURNING child",
                &[
                    report.target.as_str().into(),
                    SqlValue::int(report.pass),
                    report.from.as_str().into(),
                ],
            )?;
            // A duplicate, or a late instance's answer that nobody waits for.
            if waited.is_empty() {
                return Ok(None);
            }
            let [sources, events, keys] = counts;
            conn.exec(
                "UPDATE gesta_pass SET sources = sources + ?1, events = events + ?2,
                    keys = keys + ?3
                 WHERE target = ?4 AND pass = ?5",
                &[sources, events, keys, report.target.as_str().into(), SqlValue::int(report.pass)],
            )?;
        }
        if report.counts.failed > 0 {
            let failures = serde_json::to_string(&report.failures).map_err(HostError::corrupt)?;
            conn.exec(
                "INSERT INTO gesta_run_failed (target, pass, child, failed, failures)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                &[
                    report.target.as_str().into(),
                    SqlValue::int(report.pass),
                    report.from.as_str().into(),
                    SqlValue::int(report.counts.failed),
                    failures.into(),
                ],
            )?;
        }
        self.pass_done_if_complete(conn, &report.target, report.pass, now)
    }

    /// A rewrite run's failures reported for pass `pass` here: how many, and the first
    /// [`MAX_RUN_FAILURES`] by id.
    fn run_failures(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        pass: u64,
    ) -> Result<(u64, Vec<RunFailure>), HostError> {
        let rows = conn.query(
            "SELECT failed, failures FROM gesta_run_failed WHERE target = ?1 AND pass = ?2",
            &[target.into(), SqlValue::int(pass)],
        )?;
        let (mut failed, mut failures) = (0u64, Vec::new());
        for row in &rows {
            let cols = Cols::new(row, "run failed");
            failed = failed.saturating_add(cols.u64(0)?);
            failures.extend(cols.decode::<Vec<RunFailure>>(1)?);
        }
        failures.sort();
        failures.truncate(MAX_RUN_FAILURES);
        Ok((failed, failures))
    }

    /// Finish pass `pass` of `target` if nothing is left to wait for: report up, or (at a run)
    /// settle it.
    fn pass_done_if_complete(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        pass: u64,
        now: Millis,
    ) -> Result<Option<Millis>, HostError> {
        let left = conn.query(
            "SELECT COUNT(*) FROM gesta_waits WHERE target = ?1 AND pass = ?2",
            &[target.into(), SqlValue::int(pass)],
        )?;
        let row = left.first().ok_or_else(|| HostError::corrupt("waits count"))?;
        if Cols::new(row, "waits").u64(0)? > 0 {
            return Ok(None);
        }
        let done = conn.query(
            "UPDATE gesta_pass SET finished = ?1
             WHERE target = ?2 AND pass = ?3 AND finished IS NULL AND waiting = 0
             RETURNING parent, sources, events, keys",
            &[SqlValue::int(now), target.into(), SqlValue::int(pass)],
        )?;
        let Some(row) = done.first() else { return Ok(None) };
        if self.address.kind == ObjectKind::Run {
            return self.settle_run(conn, now);
        }
        let cols = Cols::new(row, "pass");
        let parent = cols.str(0)?;
        let (failed, failures) = self.run_failures(conn, target, pass)?;
        let counts =
            Counts { sources: cols.u64(1)?, events: cols.u64(2)?, keys: cols.u64(3)?, failed };
        let report = Report {
            target: target.into(),
            pass,
            from: self.name.clone(),
            counts,
            failures,
            empty: false,
        };
        self.send_report(conn, parent, Control::Report { report }, now)
    }

    /// Queue a report for node or run `to`. A run this build does not declare is named all the
    /// same: the report waits in the outbox until a build that declares it is back
    /// ([`Object::absent`]).
    fn send_report(
        &self,
        conn: &dyn SqlConn,
        to: &str,
        control: Control,
        now: Millis,
    ) -> Result<Option<Millis>, HostError> {
        let target = Address::parse(self.model.name(), to)
            .ok_or_else(|| HostError::corrupt(format!("report to {to}, not an object")))?;
        let message = Message::Control { control };
        self.enqueue(conn, &[Outgoing { target: target.into(), message }], now)
    }

    /// What becomes of `message`, which could not be delivered to `target`, if it is for a
    /// consumer or a rewrite run this build does not declare. `None`: it is not, and fails as any
    /// other does.
    ///
    /// Backfill's own messages wait, whatever refused them. So does what tells a consumer of a
    /// rewrite, if the build cannot name where it goes: the rewrite may have said that it is done,
    /// and nothing would tell the consumer again. So does a consumer's history, if this instance's
    /// backfill of the consumer is not over: the run would count history that was given up on. A
    /// `d1:` or `pg:` lane this build does name serves other projections too, and nothing waits at
    /// its head. What is on its way to a retired consumer is dropped: a `sink:` lane would stop at
    /// it, with no projection left to replay.
    pub(super) fn absent(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        message: &Message,
    ) -> Result<Option<Absent>, HostError> {
        let address = Address::parse(self.model.name(), target);
        let consumer = match message {
            Message::Control { control } => match control {
                Control::Pass { target, .. }
                | Control::Close { target, .. }
                | Control::Closed { target, .. }
                | Control::Settled { target }
                | Control::Merged { target, .. } => Some(target.clone()),
                Control::Report { report } => Some(report.target.clone()),
                Control::Begin { plan, .. } => Some(plan.target.clone()),
                Control::Hot { .. } => address.and_then(|run| run.run_target()),
                Control::Feed { .. } | Control::FeedEnd { .. } | Control::Go { .. } => {
                    address.map(|key| format!("view:{}", key.name))
                }
                // Between directory nodes and instances, about no consumer.
                Control::List { .. } | Control::Occupied { .. } => None,
            },
            _ if self.model.parse_target(target).is_some() => None,
            Message::Event { .. } | Message::Rewritten { .. } | Message::Recall { .. } => {
                match target.strip_prefix(super::SINK) {
                    Some(projection) => Some(format!("projection:{projection}")),
                    None => address
                        .filter(|address| address.kind.folds_view())
                        .map(|key| format!("view:{}", key.name)),
                }
            }
            Message::Project { projection, .. }
            | Message::Sink { projection, .. }
            | Message::RewriteProject { projection, .. }
            | Message::RewriteSink { projection, .. } => Some(format!("projection:{projection}")),
            _ => None,
        };
        let Some(consumer) = consumer.filter(|consumer| !self.declares(consumer)) else {
            return Ok(None);
        };
        if self.model.retired(&consumer) {
            return Ok(Some(Absent::Retired));
        }
        if matches!(
            message,
            Message::Control { .. }
                | Message::Rewritten { .. }
                | Message::Recall { .. }
                | Message::RewriteProject { .. }
                | Message::RewriteSink { .. }
        ) {
            return Ok(Some(Absent::Undeclared));
        }
        let owed = self.query_in(
            conn,
            TableGroup::Backfill,
            "SELECT 1 FROM gesta_pokes WHERE target = ?1 LIMIT 1",
            &[consumer.as_str().into()],
        )?;
        Ok((!owed.is_empty()).then_some(Absent::Undeclared))
    }

    /// Whether this build has the consumer or the rewrite that run target `target` names.
    pub(super) fn declares(&self, target: &str) -> bool {
        match rewrite_of_target(target) {
            Some((rewrite, _)) => self.model.rewrite(rewrite).is_some(),
            None => self.model.plan(target).is_some(),
        }
    }

    // -----------------------------------------------------------------------------------------
    // Directory nodes
    // -----------------------------------------------------------------------------------------

    fn path(&self) -> &str {
        &self.address.key
    }

    fn node_state(&self, conn: &dyn SqlConn) -> Result<NodeState, HostError> {
        let rows = conn.query("SELECT state FROM gesta_meta WHERE id = 1", &[])?;
        let row = rows.first().ok_or_else(|| HostError::corrupt("missing meta row"))?;
        let state: serde_json::Value = Cols::new(row, "meta").decode(0)?;
        if state.is_null() {
            return Ok(NodeState::default());
        }
        serde_json::from_value(state).map_err(HostError::corrupt)
    }

    fn set_node_state(&self, conn: &dyn SqlConn, state: &NodeState) -> Result<(), HostError> {
        let text = serde_json::to_string(state).map_err(HostError::corrupt)?;
        conn.exec("UPDATE gesta_meta SET state = ?1 WHERE id = 1", &[text.into()])?;
        Ok(())
    }

    /// This node's child nodes: all 16 above the listing depth or once split, none otherwise.
    fn child_nodes(&self, state: &NodeState) -> Vec<ChildNode> {
        if !self.limits.directory.is_inner(self.path()) && !state.split {
            return Vec::new();
        }
        directory::children(self.path())
            .zip(0u32..)
            .map(|(path, digit)| {
                let target = self.dir_target(path.as_str());
                let name = self.model.target_name(&target);
                ChildNode { path, target, name, bit: 1u16.checked_shl(digit).unwrap_or(0) }
            })
            .collect()
    }

    /// The node this one reports to and announces itself to, if it is not the root.
    fn parent_target(&self) -> Option<Target> {
        let mut parent = self.path().to_string();
        parent.pop().map(|_| self.dir_target(parent))
    }

    /// Announce to the parent that this node holds something first written at `since`, the
    /// first time and whenever `since` is older than any it announced.
    fn announce(&self, state: &mut NodeState, since: Millis, outbox: &mut Vec<Outgoing>) {
        if state.announced.is_some_and(|announced| announced <= since) {
            return;
        }
        state.announced = Some(since);
        if let Some(parent) = self.parent_target() {
            let control = Control::Occupied { path: self.path().to_string(), since };
            outbox.push(Outgoing { target: parent, message: Message::Control { control } });
        }
    }

    fn dir_target(&self, path: impl Into<String>) -> Target {
        Address::directory(self.address.name.as_str(), path).into()
    }

    fn list_message(id: &str, moved: bool, holding: &[Plan], since: Millis) -> Message {
        Message::Control {
            control: Control::List { id: id.into(), moved, holding: holding.to_vec(), since },
        }
    }

    /// List an instance here, or hand it down if this node has split. Either way this node sends
    /// it the passes that went by ([`Object::send_passes`]), unless the listing was `moved`: the
    /// node an instance lists itself at has recorded every pass, and a child made by a later split
    /// has not. A new instance holding for a merge target is answered `Settled` if this node has
    /// seen the target's barrier pass, every time it asks (an answer is lost with its
    /// acknowledgement); if this node has seen no pass of that run, it asks the run to begin
    /// (once). A new listing announces this node to its parent if it is the first, or first written
    /// earlier than any announced ([`Object::announce`]). A node over its leaf size splits in the
    /// same transaction: it hands every row down, each first written no earlier than it announced.
    #[allow(clippy::too_many_arguments)]
    fn list(
        &self,
        conn: &dyn SqlConn,
        id: &str,
        moved: bool,
        holding: &[Plan],
        since: Millis,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        self.prepare(conn)?;
        let mut state = self.node_state(conn)?;
        let before = state.clone();
        let hash = directory::hash_of(&self.address.name, id);
        if !hash.starts_with(self.path()) {
            return Err(HostError::corrupt(format!("{id} listed at {}, hash {hash}", self.name)));
        }
        let mut outbox = Vec::new();
        let mut answers = Vec::new();
        for plan in holding {
            match self.barrier(conn, &plan.target)?.as_deref() {
                Some(PASSED) => answers.push(Control::Settled { target: plan.target.clone() }),
                Some(_) => {}
                None if self.served(conn, &plan.target)? => {}
                None => {
                    let Some(run) = Address::run(&plan.target) else { continue };
                    conn.exec(
                        "INSERT INTO gesta_barrier (target, state) VALUES (?1, ?2)",
                        &[plan.target.as_str().into(), ASKED.into()],
                    )?;
                    outbox.push(Outgoing {
                        target: run.into(),
                        message: Message::Control {
                            control: Control::Begin {
                                plan: plan.clone(),
                                by: Joiner::Leaf(self.name.clone()),
                            },
                        },
                    });
                }
            }
        }
        let value = if answers.is_empty() { Note::Applied } else { Note::Answered { answers } };
        if state.split {
            let child = directory::child_for(self.path(), &hash)
                .ok_or_else(|| HostError::corrupt("a full-depth node split"))?;
            outbox.push(Outgoing {
                target: self.dir_target(child),
                message: Self::list_message(id, true, &[], since),
            });
            if !moved {
                self.send_passes(conn, id, &mut outbox)?;
            }
            let alarm = self.enqueue(conn, &outbox, now)?;
            return Ok(Applied { value, alarm });
        }
        let inserted = conn.query(
            "INSERT INTO gesta_dir (id) VALUES (?1) ON CONFLICT (id) DO NOTHING RETURNING id",
            &[id.into()],
        )?;
        if inserted.is_empty() {
            let alarm = self.enqueue(conn, &outbox, now)?;
            let value = if matches!(value, Note::Applied) { Note::Duplicate } else { value };
            return Ok(Applied { value, alarm });
        }
        self.announce(&mut state, since, &mut outbox);
        if !moved {
            self.send_passes(conn, id, &mut outbox)?;
        }
        let count = conn.query("SELECT COUNT(*) FROM gesta_dir", &[])?;
        let row = count.first().ok_or_else(|| HostError::corrupt("dir count"))?;
        if Cols::new(row, "dir").u64(0)? > self.limits.directory.leaf
            && self.path().len() < MAX_DEPTH
        {
            state.split = true;
            let oldest = state.announced.unwrap_or(0);
            let rows = conn.query("SELECT id FROM gesta_dir ORDER BY id", &[])?;
            for row in &rows {
                let listed = Cols::new(row, "dir").str(0)?;
                let hash = directory::hash_of(&self.address.name, listed);
                let child = directory::child_for(self.path(), &hash)
                    .ok_or_else(|| HostError::corrupt("a full-depth node split"))?;
                outbox.push(Outgoing {
                    target: self.dir_target(child),
                    message: Self::list_message(listed, true, &[], oldest),
                });
            }
            conn.exec("DELETE FROM gesta_dir", &[])?;
        }
        if state != before {
            self.set_node_state(conn, &state)?;
        }
        let alarm = self.enqueue(conn, &outbox, now)?;
        Ok(Applied { value, alarm })
    }

    /// Queue for a listed instance each pass this node has recorded, in order, except those of
    /// rewrite runs already closed here and of retired consumers.
    fn send_passes(
        &self,
        conn: &dyn SqlConn,
        id: &str,
        outbox: &mut Vec<Outgoing>,
    ) -> Result<(), HostError> {
        let fences = self.sum_in(conn, TableGroup::Close, FENCES)?;
        let passes = conn.query(
            &format!(
                "SELECT p.target, p.pass, p.go, i.input, p.began FROM gesta_pass p
                 LEFT JOIN gesta_run_input i ON i.target = p.target
                 WHERE {fences} = 0
                 ORDER BY p.began, p.target, p.pass"
            ),
            &[],
        )?;
        for row in &passes {
            let cols = Cols::new(row, "pass");
            if self.model.retired(cols.str(0)?) {
                continue;
            }
            let input = match cols.get(3)? {
                SqlValue::Null => Json::Null,
                _ => cols.decode(3)?,
            };
            outbox.push(Outgoing {
                target: Address::aggregate(self.address.name.as_str(), id).into(),
                message: Message::Control {
                    control: Control::Pass {
                        target: cols.str(0)?.into(),
                        pass: cols.u64(1)?,
                        from: self.name.clone(),
                        go: cols.u64(2)? > 0,
                        input,
                        served: cols.u64(4)?,
                    },
                },
            });
        }
        Ok(())
    }

    /// When this instance was first written, as its rows tell: the commit time of the first
    /// event it keeps, 0 if any is archived or was removed (earlier than it can say), none with
    /// no events, here or in the copies of what it removed: a holder's, or the keeper's.
    fn first_written(&self, conn: &dyn SqlConn) -> Result<Option<Millis>, HostError> {
        let archived = self.query_in(
            conn,
            TableGroup::Archive,
            "SELECT 1 FROM gesta_segments WHERE log = ?1 LIMIT 1",
            &[Log::Events.as_str().into()],
        )?;
        if !archived.is_empty() {
            return Ok(Some(0));
        }
        let first = conn.query("SELECT at FROM gesta_events ORDER BY seq LIMIT 1", &[])?;
        if self.floor(conn)? > 0 {
            let copied = self.query_in(
                conn,
                TableGroup::Compaction,
                "SELECT 1 FROM gesta_holders LIMIT 1",
                &[],
            )?;
            let copied = !copied.is_empty() || self.base(conn)? > 0;
            return Ok((!first.is_empty() || copied).then_some(0));
        }
        first.first().map(|row| Cols::new(row, "events").u64(0)).transpose()
    }

    /// Whether every event this instance stores was committed after `bound`: none is archived,
    /// and the first one kept here is later (or there is none).
    fn written_only_after(&self, conn: &dyn SqlConn, bound: Millis) -> Result<bool, HostError> {
        Ok(self.first_written(conn)?.is_none_or(|first| first > bound))
    }

    /// What this node knows of `target`'s barrier: `asked`, `passed`, or nothing.
    fn barrier(&self, conn: &dyn SqlConn, target: &str) -> Result<Option<String>, HostError> {
        let rows =
            conn.query("SELECT state FROM gesta_barrier WHERE target = ?1", &[target.into()])?;
        rows.first().map(|row| Ok(Cols::new(row, "barrier").str(0)?.to_string())).transpose()
    }

    /// Whether this node has served any pass of `target`'s run.
    fn served(&self, conn: &dyn SqlConn, target: &str) -> Result<bool, HostError> {
        let rows =
            conn.query("SELECT 1 FROM gesta_pass WHERE target = ?1 LIMIT 1", &[target.into()])?;
        Ok(!rows.is_empty())
    }

    /// Whether `target`'s rewrite run was closed here.
    fn fenced(&self, conn: &dyn SqlConn, target: &str) -> Result<bool, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Close,
            "SELECT 1 FROM gesta_close WHERE target = ?1",
            &[target.into()],
        )?;
        Ok(!rows.is_empty())
    }

    fn pass_barrier(&self, conn: &dyn SqlConn, target: &str) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO gesta_barrier (target, state) VALUES (?1, ?2)
             ON CONFLICT (target) DO UPDATE SET state = excluded.state",
            &[target.into(), PASSED.into()],
        )?;
        Ok(())
    }

    /// A pass reaching this node: record it, and forward it to the child nodes it does not skip
    /// and the listed instances, each of which it then waits for: a child node by its bit, an
    /// instance by its row. A node that forwards it to no one reports `empty` at once: an empty
    /// leaf in its reply, writing nothing; a node that records the pass, through its outbox. A
    /// rewrite run's input is kept, for instances listed later. `served`, set on a replayed pass,
    /// goes on down.
    ///
    /// A rewrite run skips no child. A child's announcement can still be on its way, and nothing
    /// but the pass reaches a rewrite's instances: a consumer's join its run themselves. The run
    /// would complete without one that was listed before it began, and could be closed.
    #[allow(clippy::too_many_arguments)]
    fn node_pass(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        pass: u64,
        from: &str,
        go: bool,
        input: &Json,
        served: Millis,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        let empty = || Report {
            target: target.into(),
            pass,
            from: self.name.clone(),
            counts: Counts::default(),
            failures: Vec::new(),
            empty: true,
        };
        let answered =
            |report| Applied::new(Note::Answered { answers: vec![Control::Report { report }] });
        if !self.limits.directory.is_inner(self.path()) && !self.exists(conn)? {
            // Nothing was ever listed here, and nothing is written now.
            return Ok(answered(empty()));
        }
        self.prepare(conn)?;
        let served_here = conn.query(
            "SELECT 1 FROM gesta_pass WHERE target = ?1 AND pass = ?2",
            &[target.into(), SqlValue::int(pass)],
        )?;
        if !served_here.is_empty() || self.fenced(conn, target)? {
            // A redelivery, possibly to a leaf that was empty during the pass and later fenced.
            return Ok(Applied::new(Note::Duplicate));
        }
        let state = self.node_state(conn)?;
        let children = self.child_nodes(&state);
        let listed = conn.query("SELECT id FROM gesta_dir ORDER BY id", &[])?;
        if children.is_empty() && listed.is_empty() {
            // A fence for another run does not turn an empty leaf into a served one.
            return Ok(answered(empty()));
        }
        if go {
            self.pass_barrier(conn, target)?;
        }
        if rewrite_of_target(target).is_some() {
            conn.exec(
                "INSERT INTO gesta_run_input (target, input) VALUES (?1, ?2)
                 ON CONFLICT (target) DO NOTHING",
                &[target.into(), serde_json::to_string(input).map_err(HostError::corrupt)?.into()],
            )?;
        }
        let message = || Message::Control {
            control: Control::Pass {
                target: target.into(),
                pass,
                from: self.name.clone(),
                go,
                input: input.clone(),
                served,
            },
        };
        let skips = if rewrite_of_target(target).is_some() { 0 } else { state.skips() };
        let (mut waiting, mut skipped) = (0u16, 0u16);
        let mut outbox = Vec::new();
        for child in children {
            if skips & child.bit != 0 {
                skipped |= child.bit;
            } else {
                waiting |= child.bit;
                outbox.push(Outgoing { target: child.target, message: message() });
            }
        }
        conn.exec(
            "INSERT INTO gesta_pass (target, pass, parent, began, go, waiting, skipped)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            &[
                target.into(),
                SqlValue::int(pass),
                from.into(),
                SqlValue::int(now),
                i64::from(go).into(),
                SqlValue::int(u64::from(waiting)),
                SqlValue::int(u64::from(skipped)),
            ],
        )?;
        for row in &listed {
            let id = Cols::new(row, "dir").str(0)?;
            let instance: Target = Address::aggregate(self.address.name.as_str(), id).into();
            conn.exec(
                "INSERT INTO gesta_waits (target, pass, child) VALUES (?1, ?2, ?3)",
                &[target.into(), SqlValue::int(pass), self.model.target_name(&instance).into()],
            )?;
            outbox.push(Outgoing { target: instance, message: message() });
        }
        if outbox.is_empty() {
            // Recorded, so a redelivery is a duplicate: the report goes through the outbox, not
            // in a reply that a lost acknowledgement would lose.
            conn.exec(
                "UPDATE gesta_pass SET finished = ?1 WHERE target = ?2 AND pass = ?3",
                &[SqlValue::int(now), target.into(), SqlValue::int(pass)],
            )?;
            let alarm = self.send_report(conn, from, Control::Report { report: empty() }, now)?;
            return Ok(Applied { value: Note::Applied, alarm });
        }
        let alarm = self.enqueue(conn, &outbox, now)?;
        Ok(Applied { value: Note::Applied, alarm })
    }

    /// A child node announcing that it holds something first written at `since`. It is not
    /// skipped again, and each pass that skipped it is sent to it now if an instance first
    /// written then could need it: the pass began no earlier than `max_drift` before `since`.
    /// One first written later was written by code that knew the pass's target, so the pass has
    /// nothing for it. A rewrite run's pass still waiting for the child is sent again: the child
    /// may have answered `empty` before it listed anything, and that answer may still be on its
    /// way. A child that served the pass takes the copy for a duplicate. A closed rewrite run's
    /// pass is not sent: its input is gone from here. The announcement goes on up if `since` is
    /// older than this node announced.
    /// A node that does not exist has served no pass and skipped nothing: it writes nothing.
    fn occupied(
        &self,
        conn: &dyn SqlConn,
        path: &str,
        since: Millis,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        if !self.exists(conn)? {
            return Ok(Applied::new(Note::Applied));
        }
        self.prepare(conn)?;
        let mut state = self.node_state(conn)?;
        let before = state.clone();
        let child =
            self.child_nodes(&state).into_iter().find(|child| child.path == path).ok_or_else(
                || HostError::corrupt(format!("{path} announced itself to {}", self.name)),
            )?;
        state.occupied |= child.bit;
        let bit = SqlValue::int(u64::from(child.bit));
        let (since_value, drift) = (SqlValue::int(since), SqlValue::int(self.limits.max_drift));
        let fences = self.sum_in(conn, TableGroup::Close, FENCES)?;
        let missed = conn.query(
            &format!(
                "SELECT p.target, p.pass, p.go, i.input, p.began FROM gesta_pass p
                 LEFT JOIN gesta_run_input i ON i.target = p.target
                 WHERE (p.skipped & ?1 != 0 OR (p.waiting & ?1 != 0 AND i.target IS NOT NULL))
                   AND ?2 <= p.began + ?3 AND {fences} = 0
                 ORDER BY p.began, p.target, p.pass"
            ),
            &[bit.clone(), since_value.clone(), drift.clone()],
        )?;
        let mut outbox = Vec::new();
        for row in &missed {
            let cols = Cols::new(row, "pass");
            let input = match cols.get(3)? {
                SqlValue::Null => Json::Null,
                _ => cols.decode(3)?,
            };
            outbox.push(Outgoing {
                target: child.target.clone(),
                message: Message::Control {
                    control: Control::Pass {
                        target: cols.str(0)?.into(),
                        pass: cols.u64(1)?,
                        from: self.name.clone(),
                        go: cols.u64(2)? > 0,
                        input,
                        served: cols.u64(4)?,
                    },
                },
            });
        }
        if !missed.is_empty() {
            conn.exec(
                "UPDATE gesta_pass SET skipped = skipped & ~?1
                 WHERE skipped & ?1 != 0 AND ?2 <= began + ?3",
                &[bit, since_value, drift],
            )?;
        }
        self.announce(&mut state, since, &mut outbox);
        if state != before {
            self.set_node_state(conn, &state)?;
        }
        let alarm = self.enqueue(conn, &outbox, now)?;
        Ok(Applied { value: Note::Applied, alarm })
    }

    /// The run's answer to this node's `Begin`: the barrier has passed. Every instance listed
    /// here (or below, if it split since) learns it.
    fn node_settled(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        if !self.exists(conn)? {
            return Ok(Applied::new(Note::Applied));
        }
        self.prepare(conn)?;
        self.pass_barrier(conn, target)?;
        let settled =
            || Message::Control { control: Control::Settled { target: target.to_string() } };
        let mut outbox = Vec::new();
        if self.node_state(conn)?.split {
            for path in directory::children(self.path()) {
                outbox.push(Outgoing { target: self.dir_target(path), message: settled() });
            }
        }
        let listed = conn.query("SELECT id FROM gesta_dir ORDER BY id", &[])?;
        for row in &listed {
            let id = Cols::new(row, "dir").str(0)?;
            outbox.push(Outgoing {
                target: Address::aggregate(self.address.name.as_str(), id).into(),
                message: settled(),
            });
        }
        let alarm = self.enqueue(conn, &outbox, now)?;
        Ok(Applied { value: Note::Applied, alarm })
    }

    // -----------------------------------------------------------------------------------------
    // Aggregate instances
    // -----------------------------------------------------------------------------------------

    /// List this instance in the directory, once: at its first commit or alarm. `holding`: the
    /// merge targets it holds for. `before`: its version before this commit; 0 means it is
    /// first written now.
    pub(super) fn list_self(
        &self,
        conn: &dyn SqlConn,
        holding: Vec<Plan>,
        before: u64,
        now: Millis,
    ) -> Result<Vec<Outgoing>, HostError> {
        let listed = conn.query(
            "INSERT INTO gesta_listed (id, at) VALUES (1, ?1) ON CONFLICT (id) DO NOTHING
             RETURNING at",
            &[SqlValue::int(now)],
        )?;
        if listed.is_empty() {
            return Ok(Vec::new());
        }
        let since = match before {
            0 => now,
            _ => self.first_written(conn)?.unwrap_or(now),
        };
        let hash = directory::hash_of(&self.address.name, &self.address.key);
        Ok(vec![Outgoing {
            target: self.dir_target(self.limits.directory.leaf_path(&hash)),
            message: Self::list_message(&self.address.key, false, &holding, since),
        }])
    }

    /// Join the run of each newly lagging target: `Begin` (which starts it if absent), and a
    /// report owed to it once caught up.
    pub(super) fn join_runs(
        &self,
        conn: &dyn SqlConn,
        targets: &[String],
    ) -> Result<Vec<Outgoing>, HostError> {
        let mut outbox = Vec::new();
        for target in targets {
            let (Some(plan), Some(run)) = (self.model.plan(target), Address::run(target)) else {
                continue;
            };
            self.ensure(conn, TableGroup::Backfill)?;
            conn.exec(
                "INSERT INTO gesta_pokes (target, pass, sender) VALUES (?1, 0, ?2)
                 ON CONFLICT DO NOTHING",
                &[target.as_str().into(), self.model.object_name(&run).into()],
            )?;
            outbox.push(Outgoing {
                target: run.into(),
                message: Message::Control {
                    control: Control::Begin { plan, by: Joiner::Source(self.name.clone()) },
                },
            });
        }
        Ok(outbox)
    }

    /// A pass reaching this instance: bring the cursors up to date (a lagging target starts
    /// discovery), or, for a rewrite run, accept its rewrite. Then report at once if the pass is
    /// done here, or once it is. A rewrite run's late poke (`served`, when its leaf served the
    /// pass) skips an instance first written more than `max_drift` after it: its history holds
    /// nothing from before the run, and taking the rewrite would only refuse its commands.
    ///
    /// A pass for a consumer this build does not declare is taken, and owed until a build that
    /// declares it is back. Refused, it would stay at the head of the node's lane to this instance,
    /// and every later run would wait behind it: for good, if the consumer was removed.
    #[allow(clippy::too_many_arguments)]
    fn poke(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        pass: u64,
        from: &str,
        go: bool,
        input: &Json,
        served: Millis,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        self.prepare(conn)?;
        if let Some((rewrite, run)) = rewrite_of_target(target) {
            let request = RewriteRequest {
                rewrite: rewrite.into(),
                input: input.clone(),
                id: run_rewrite_id(rewrite, run),
            };
            // One this build cannot run is the instance's failure, not a delivery to retry.
            let failed = |error: HostError| {
                let counts = Counts { sources: 1, failed: 1, ..Counts::default() };
                let failures = vec![RunFailure {
                    id: self.address.key.clone(),
                    error: reasons::refused(&error),
                }];
                let report = Report {
                    target: target.into(),
                    pass,
                    from: self.name.clone(),
                    counts,
                    failures,
                    empty: false,
                };
                let answers = vec![Control::Report { report }];
                Applied::new(Note::Answered { answers })
            };
            if let Err(error) = self.check_rewrite(&request) {
                return Ok(failed(error));
            }
            if served > 0
                && self.written_only_after(conn, served.saturating_add(self.limits.max_drift))?
            {
                let counts = Counts { sources: 1, ..Counts::default() };
                let report = Report {
                    target: target.into(),
                    pass,
                    from: self.name.clone(),
                    counts,
                    failures: Vec::new(),
                    empty: false,
                };
                let answers = vec![Control::Report { report }];
                return Ok(Applied::new(Note::Answered { answers }));
            }
            // Never inline: a handler that panics fails the rewrite in the background.
            match self.rewrite_sent(conn, &request, &SealKeys::default(), false, now) {
                // It could last as long as the deployment: the run says so, and goes on.
                Err(error @ HostError::Undeclared { .. }) => return Ok(failed(error)),
                sent => sent?,
            };
        } else if self.declares(target) {
            if !self.aggregate_kit()?.routes().iter().any(|route| route.target == target) {
                return Err(HostError::UnknownTarget {
                    object: self.name.clone(),
                    target: target.into(),
                });
            }
            self.check_routes(conn, now)?;
        } else {
            self.await_build(conn, now)?;
        }
        if let Some((counts, failures)) = self.poke_ready(conn, target, pass, go, now)? {
            let report = Report {
                target: target.into(),
                pass,
                from: self.name.clone(),
                counts,
                failures,
                empty: false,
            };
            let answers = vec![Control::Report { report }];
            return Ok(Applied {
                value: Note::Answered { answers },
                alarm: self.next_alarm(conn)?,
            });
        }
        self.ensure(conn, TableGroup::Backfill)?;
        conn.exec(
            "INSERT INTO gesta_pokes (target, pass, sender, go) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT DO NOTHING",
            &[target.into(), SqlValue::int(pass), from.into(), i64::from(go).into()],
        )?;
        Ok(Applied { value: Note::Applied, alarm: self.next_alarm(conn)? })
    }

    /// Whether a poke for `target` can report, its counts and its failures. A stream target,
    /// and a merge target's discovery pass, report once its history is delivered from here.
    /// Past a merge target's barrier (a `go` pass, a `Settled`), a holding source whose history
    /// is delivered first releases what it held, sends `Go` to every key it fed, and turns live;
    /// it reports, as a source that joined the run does, once live and every such key has
    /// merged. A rewrite run's poke reports once the run's rewrite is done or failed here.
    fn poke_ready(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        pass: u64,
        go: bool,
        now: Millis,
    ) -> Result<Option<(Counts, Vec<RunFailure>)>, HostError> {
        if let Some((rewrite, run)) = rewrite_of_target(target) {
            return self.rewrite_report(conn, rewrite, run);
        }
        Ok(self.route_ready(conn, target, pass, go, now)?.map(|counts| (counts, Vec::new())))
    }

    /// What this instance reports of rewrite run `run`, once its rewrite has ended.
    fn rewrite_report(
        &self,
        conn: &dyn SqlConn,
        rewrite: &str,
        run: &str,
    ) -> Result<Option<(Counts, Vec<RunFailure>)>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Rewrites,
            "SELECT state, changed, error FROM gesta_rewrites WHERE id = ?1",
            &[run_rewrite_id(rewrite, run).into()],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "rewrite");
        let counts = Counts { sources: 1, events: cols.u64(1)?, ..Counts::default() };
        Ok(match cols.str(0)? {
            super::rewrite::DONE => Some((counts, Vec::new())),
            super::rewrite::FAILED => {
                let error = reasons::stopped(rewrite, cols.str(2).unwrap_or(""));
                let failure = RunFailure { id: self.address.key.clone(), error: error.into() };
                Some((Counts { failed: 1, ..counts }, vec![failure]))
            }
            _ => None,
        })
    }

    /// [`Object::poke_ready`] for a route target. One this build does not declare is not ready:
    /// its history may not have been delivered, and a run told otherwise would read complete
    /// without it. A consumer that no longer reads this aggregate is owed nothing more.
    fn route_ready(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        pass: u64,
        go: bool,
        now: Millis,
    ) -> Result<Option<Counts>, HostError> {
        let Some(route) = self.tracked_routes()?.into_iter().find(|r| r.target == target) else {
            let left = Counts { sources: 1, ..Counts::default() };
            return Ok(self.declares(target).then_some(left));
        };
        let settled = self.route_settled(conn, &route)?;
        if route.path == Path::Stream || (pass > 0 && !go) {
            return Ok(settled);
        }
        let Some(counts) = settled else { return Ok(None) };
        let state =
            conn.query("SELECT state FROM gesta_routed WHERE target = ?1", &[target.into()])?;
        let state = state
            .first()
            .map(|row| Ok::<_, HostError>(Cols::new(row, "cursor").str(0)?.to_string()))
            .transpose()?;
        if go && state.as_deref() == Some(HOLDING) {
            self.send_go(conn, target, now)?;
        } else if state.as_deref() != Some(LIVE) {
            return Ok(None);
        }
        let fed = self.query_in(
            conn,
            TableGroup::Backfill,
            "SELECT 1 FROM gesta_fed WHERE target = ?1 LIMIT 1",
            &[target.into()],
        )?;
        Ok(fed.is_empty().then_some(counts))
    }

    /// Past the barrier: what the route held goes out, then `Go` to every key it fed, and the
    /// route turns live.
    fn send_go(&self, conn: &dyn SqlConn, target: &str, now: Millis) -> Result<(), HostError> {
        self.release(conn, target, now)?;
        let keys = self.query_in(
            conn,
            TableGroup::Backfill,
            "UPDATE gesta_fed SET go = 1 WHERE target = ?1 AND go = 0 RETURNING key",
            &[target.into()],
        )?;
        let source =
            gesta_core::StreamId::new(self.address.name.as_str(), self.address.key.as_str());
        let mut outbox = Vec::new();
        for row in &keys {
            let key = Cols::new(row, "fed").str(0)?;
            let key = self
                .model
                .parse_target(key)
                .ok_or_else(|| HostError::corrupt(format!("fed key {key} not in this model")))?;
            outbox.push(Outgoing {
                target: key,
                message: Message::Control { control: Control::Go { source: source.clone() } },
            });
        }
        conn.exec(
            "UPDATE gesta_routed SET state = ?1 WHERE target = ?2",
            &[LIVE.into(), target.into()],
        )?;
        self.enqueue(conn, &outbox, now)?;
        Ok(())
    }

    /// Report to every poke that can ([`Object::poke_ready`]), and drop those of a retired
    /// consumer. Returns whether any waits for a build that declares its consumer
    /// ([`Object::await_build`]).
    pub(super) fn settle_pokes(&self, conn: &dyn SqlConn, now: Millis) -> Result<bool, HostError> {
        if self.address.kind != ObjectKind::Aggregate {
            return Ok(false);
        }
        let pokes = self.query_in(
            conn,
            TableGroup::Backfill,
            "SELECT target, pass, sender, go FROM gesta_pokes ORDER BY pass",
            &[],
        )?;
        let mut waits = false;
        for row in &pokes {
            let cols = Cols::new(row, "poke");
            let (target, pass, sender) = (cols.str(0)?, cols.u64(1)?, cols.str(2)?);
            let go = cols.u64(3)? > 0;
            if self.model.retired(target) {
                self.change_in(
                    conn,
                    TableGroup::Backfill,
                    "DELETE FROM gesta_pokes WHERE target = ?1",
                    &[target.into()],
                )?;
                continue;
            }
            let Some((counts, failures)) = self.poke_ready(conn, target, pass, go, now)? else {
                waits |= !self.declares(target);
                continue;
            };
            self.change_in(
                conn,
                TableGroup::Backfill,
                "DELETE FROM gesta_pokes WHERE target = ?1 AND pass = ?2 AND sender = ?3",
                &[target.into(), SqlValue::int(pass), sender.into()],
            )?;
            // A `Settled` owes no report.
            if sender.is_empty() {
                continue;
            }
            let report = Report {
                target: target.into(),
                pass,
                from: self.name.clone(),
                counts,
                failures,
                empty: false,
            };
            self.send_report(conn, sender, Control::Report { report }, now)?;
        }
        if waits {
            self.await_build(conn, now)?;
        }
        Ok(waits)
    }

    /// This instance owes a report about a consumer its build does not declare. Nothing tells it
    /// when one that does is back, so its discovery job looks: in [`BUILD_RETRY`], long enough for
    /// a rollout, then every [`crate::Limits::max_backoff`].
    fn await_build(&self, conn: &dyn SqlConn, now: Millis) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2) ON CONFLICT (name) DO NOTHING",
            &[DISCOVER_JOB.into(), SqlValue::int(now.saturating_add(BUILD_RETRY))],
        )?;
        Ok(())
    }

    // -----------------------------------------------------------------------------------------
    // Runs
    // -----------------------------------------------------------------------------------------

    fn run_target(&self) -> Result<String, HostError> {
        self.address.run_target().ok_or_else(|| HostError::UnknownObject(self.name.clone()))
    }

    /// Start this run with `plan` if absent ([`Control::Begin`]). A source joins a backfill,
    /// reopening it if complete. An admin starts another round over a complete backfill.
    /// A source or leaf that asks after a merge target's barrier gets `Settled`.
    /// A rewrite run never restarts, even after close. A different plan always returns
    /// [`HostError::PlanChanged`].
    pub fn begin(
        &self,
        conn: &dyn SqlConn,
        plan: &Plan,
        by: &Joiner,
        now: Millis,
    ) -> Result<Applied<RunStatus>, HostError> {
        self.guard(|| {
            let applied = self.begin_in(conn, plan, by, now)?;
            Ok(Applied { value: self.read_run(conn)?, alarm: applied.alarm })
        })
    }

    fn begin_in(
        &self,
        conn: &dyn SqlConn,
        plan: &Plan,
        by: &Joiner,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        let target = self.run_target()?;
        if plan.target != target {
            return Err(HostError::corrupt(format!("{} begun for {}", self.name, plan.target)));
        }
        self.prepare(conn)?;
        let rows = conn.query("SELECT plan, state, pass FROM gesta_run WHERE id = 1", &[])?;
        let mut outbox = Vec::new();
        let (state, existed) = match rows.first() {
            None => {
                // The run never needs a rewrite's input again once its pass is sent.
                let text = serde_json::to_string(&plan.kept()).map_err(HostError::corrupt)?;
                conn.exec(
                    "INSERT INTO gesta_run (id, plan, state, pass, began) VALUES (1, ?1, ?2, 1, ?3)",
                    &[text.into(), DISCOVERING.into(), SqlValue::int(now)],
                )?;
                self.start_pass(conn, plan, 1, false, now, &mut outbox)?;
                (DISCOVERING.to_string(), false)
            }
            Some(row) => {
                let cols = Cols::new(row, "run");
                let stored: Plan = cols.decode(0)?;
                if stored != plan.kept() {
                    return Err(HostError::PlanChanged { target });
                }
                // A rewrite run is one pass: begun again with its input, it changes nothing.
                if rewrite_of_target(&target).is_some() {
                    return Ok(Applied::new(()));
                }
                let (state, pass) = (cols.str(1)?.to_string(), cols.u64(2)?);
                if *by == Joiner::Admin && state == COMPLETE {
                    let next = pass.saturating_add(1);
                    conn.exec(
                        "UPDATE gesta_run SET state = ?1, pass = ?2, finished = NULL WHERE id = 1",
                        &[DISCOVERING.into(), SqlValue::int(next)],
                    )?;
                    self.start_pass(conn, plan, next, false, now, &mut outbox)?;
                    (DISCOVERING.to_string(), true)
                } else {
                    (state, true)
                }
            }
        };
        let passed = existed && plan.path == Path::Merge && self.barrier_passed(conn, &state)?;
        let settled = |to: &str| -> Result<Outgoing, HostError> {
            let target = self
                .model
                .parse_target(to)
                .ok_or_else(|| HostError::corrupt(format!("{to} is not in this model")))?;
            let control = Control::Settled { target: plan.target.clone() };
            Ok(Outgoing { target, message: Message::Control { control } })
        };
        match by {
            Joiner::Source(source) => {
                conn.exec(
                    "INSERT INTO gesta_late (source) VALUES (?1) ON CONFLICT DO NOTHING",
                    &[source.as_str().into()],
                )?;
                if state == COMPLETE {
                    conn.exec(
                        "UPDATE gesta_run SET state = ?1, finished = NULL WHERE id = 1",
                        &[DISCOVERING.into()],
                    )?;
                }
                if passed {
                    outbox.push(settled(source)?);
                }
            }
            Joiner::Leaf(leaf) if passed => outbox.push(settled(leaf)?),
            Joiner::Leaf(_) | Joiner::Admin => {}
        }
        let alarm = self.enqueue(conn, &outbox, now)?;
        Ok(Applied { value: (), alarm })
    }

    /// Whether this merge run's barrier has passed once: it is complete, or a `go` pass began.
    fn barrier_passed(&self, conn: &dyn SqlConn, state: &str) -> Result<bool, HostError> {
        if state == COMPLETE {
            return Ok(true);
        }
        let go = conn.query("SELECT 1 FROM gesta_pass WHERE go = 1 LIMIT 1", &[])?;
        Ok(!go.is_empty())
    }

    fn start_pass(
        &self,
        conn: &dyn SqlConn,
        plan: &Plan,
        pass: u64,
        go: bool,
        now: Millis,
        outbox: &mut Vec<Outgoing>,
    ) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO gesta_pass (target, pass, parent, began, go) VALUES (?1, ?2, '', ?3, ?4)",
            &[
                plan.target.as_str().into(),
                SqlValue::int(pass),
                SqlValue::int(now),
                i64::from(go).into(),
            ],
        )?;
        for aggregate in &plan.aggregates {
            let root = Address::directory(aggregate.as_str(), "");
            conn.exec(
                "INSERT INTO gesta_waits (target, pass, child) VALUES (?1, ?2, ?3)",
                &[
                    plan.target.as_str().into(),
                    SqlValue::int(pass),
                    self.model.object_name(&root).into(),
                ],
            )?;
            outbox.push(Outgoing {
                target: root.into(),
                message: Message::Control {
                    control: Control::Pass {
                        target: plan.target.clone(),
                        pass,
                        from: self.name.clone(),
                        go,
                        input: plan.input.clone(),
                        served: 0,
                    },
                },
            });
        }
        Ok(())
    }

    /// Once the current pass is done: a merge target's discovery pass is followed by its `go`
    /// pass; otherwise the run is complete when every source that joined has reported.
    fn settle_run(&self, conn: &dyn SqlConn, now: Millis) -> Result<Option<Millis>, HostError> {
        let target = self.run_target()?;
        let rows = conn.query(
            "SELECT r.state, r.pass, r.plan,
                    (SELECT finished FROM gesta_pass p WHERE p.target = ?1 AND p.pass = r.pass),
                    (SELECT go FROM gesta_pass p WHERE p.target = ?1 AND p.pass = r.pass),
                    (SELECT COUNT(*) FROM gesta_late)
             FROM gesta_run r WHERE r.id = 1",
            &[target.as_str().into()],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "run");
        let done = !matches!(cols.get(3)?, SqlValue::Null);
        if cols.str(0)? == COMPLETE || !done {
            return Ok(None);
        }
        let plan: Plan = cols.decode(2)?;
        if plan.path == Path::Merge && cols.u64(4)? == 0 {
            let next = cols.u64(1)?.saturating_add(1);
            conn.exec("UPDATE gesta_run SET pass = ?1 WHERE id = 1", &[SqlValue::int(next)])?;
            let mut outbox = Vec::new();
            self.start_pass(conn, &plan, next, true, now, &mut outbox)?;
            return self.enqueue(conn, &outbox, now);
        }
        if cols.u64(5)? == 0 {
            conn.exec(
                "UPDATE gesta_run SET state = ?1, finished = ?2 WHERE id = 1",
                &[COMPLETE.into(), SqlValue::int(now)],
            )?;
        }
        Ok(None)
    }

    /// Stop a completed rewrite run from poking instances listed later. Each directory node
    /// forgets its input when it receives the close. Pokes already queued still take effect.
    /// Repeating the call returns progress or the final result without starting another walk.
    pub fn close_rewrite_run(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<Applied<RunStatus>, HostError> {
        self.guard(|| {
            let mut run = self.run_status(conn)?;
            if rewrite_of_target(&run.target).is_none() {
                return Err(HostError::UnknownTarget {
                    object: self.name.clone(),
                    target: run.target,
                });
            }
            match run.state {
                RunState::Closing | RunState::Closed => return Ok(Applied::new(run)),
                RunState::Complete => {}
                _ => return Err(HostError::RunNotComplete),
            }
            let plan = run.plan.as_ref().ok_or_else(|| HostError::corrupt("missing run plan"))?;
            let roots =
                plan.aggregates.iter().map(|name| Address::directory(name.as_str(), "").into());
            let alarm = self.close_children(conn, &run.target, "", roots, now)?;
            run.state = RunState::Closing;
            Ok(Applied { value: run, alarm })
        })
    }

    /// A run waits for its roots. An inner node waits for its directory children, never the
    /// instances the original pass visited. The fence and all waits commit with the outbox.
    fn close_children(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        parent: &str,
        children: impl Iterator<Item = Target>,
        now: Millis,
    ) -> Result<Option<Millis>, HostError> {
        self.ensure(conn, TableGroup::Close)?;
        conn.exec(
            "INSERT INTO gesta_close (target, parent) VALUES (?1, ?2)",
            &[target.into(), parent.into()],
        )?;
        let mut outbox = Vec::with_capacity(children.size_hint().0);
        for child in children {
            conn.exec(
                "INSERT INTO gesta_close_waits (target, child) VALUES (?1, ?2)",
                &[target.into(), self.model.target_name(&child).into()],
            )?;
            let control = Control::Close { target: target.into(), from: self.name.clone() };
            outbox.push(Outgoing { target: child, message: Message::Control { control } });
        }
        self.enqueue(conn, &outbox, now)
    }

    fn closed(&self, target: &str) -> Control {
        Control::Closed { target: target.into(), from: self.name.clone() }
    }

    /// Fence even a leaf that answered the pass without writing. A delayed pass must not
    /// install the input there after the first listing. Repeat a finished answer on retry.
    fn node_close(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        from: &str,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        let answer = || Applied::new(Note::Answered { answers: vec![self.closed(target)] });
        if !self.limits.directory.is_inner(self.path()) && !self.exists(conn)? {
            // No listing or pass has written here. Keep only the fence until the first listing.
            conn.exec(crate::schema::CLOSE, &[])?;
            self.close_leaf(conn, target, from, now)?;
            return Ok(answer());
        }
        self.prepare(conn)?;
        let rows = self.query_in(
            conn,
            TableGroup::Close,
            "SELECT closed_at FROM gesta_close WHERE target = ?1",
            &[target.into()],
        )?;
        if let Some(row) = rows.first() {
            return Ok(match Cols::new(row, "close").get(0)? {
                SqlValue::Null => Applied::new(Note::Duplicate),
                _ => answer(),
            });
        }
        conn.exec("DELETE FROM gesta_run_input WHERE target = ?1", &[target.into()])?;
        let children = self.child_nodes(&self.node_state(conn)?);
        if !children.is_empty() {
            let children = children.into_iter().map(|child| child.target);
            let alarm = self.close_children(conn, target, from, children, now)?;
            return Ok(Applied { value: Note::Applied, alarm });
        }
        self.ensure(conn, TableGroup::Close)?;
        self.close_leaf(conn, target, from, now)?;
        Ok(answer())
    }

    fn close_leaf(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        from: &str,
        now: Millis,
    ) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO gesta_close (target, parent, closed_at) VALUES (?1, ?2, ?3)
             ON CONFLICT (target) DO NOTHING",
            &[target.into(), from.into(), SqlValue::int(now)],
        )?;
        Ok(())
    }

    /// Only the last child closes this node. Its acknowledgement and the report up commit
    /// together. At the run, `closed_at` finishes the walk without changing the pass result.
    fn receive_closed(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        from: &str,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        self.prepare(conn)?;
        let waited = self.query_in(
            conn,
            TableGroup::Close,
            "DELETE FROM gesta_close_waits WHERE target = ?1 AND child = ?2 RETURNING 1",
            &[target.into(), from.into()],
        )?;
        if waited.is_empty() {
            return Ok(Applied::new(Note::Duplicate));
        }
        let done = conn.query(
            "UPDATE gesta_close SET closed_at = ?1 WHERE target = ?2
             AND NOT EXISTS (SELECT 1 FROM gesta_close_waits WHERE target = ?2)
             RETURNING parent",
            &[SqlValue::int(now), target.into()],
        )?;
        if self.address.kind == ObjectKind::Directory
            && let Some(row) = done.first()
        {
            let parent = Cols::new(row, "close").str(0)?;
            let alarm = self.send_report(conn, parent, self.closed(target), now)?;
            return Ok(Applied { value: Note::Applied, alarm });
        }
        Ok(Applied::new(Note::Applied))
    }

    /// Where this run stands ([`RunState::Idle`] if it never started). Reads only.
    pub fn run_status(&self, conn: &dyn SqlConn) -> Result<RunStatus, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return self.idle_run();
            }
            self.prepare(conn)?;
            self.read_run(conn)
        })
    }

    /// A directory node or run, read: a node's split flag and listing count, or the run's
    /// status ([`Object::run_status`]).
    pub(super) fn read_framework(&self, conn: &dyn SqlConn) -> Result<crate::Snapshot, HostError> {
        let exists = self.exists(conn)?;
        if exists {
            self.prepare(conn)?;
        }
        let state = match self.address.kind {
            ObjectKind::Run if exists => serde_json::to_value(self.read_run(conn)?),
            ObjectKind::Run => serde_json::to_value(self.idle_run()?),
            ObjectKind::Key => Ok(gesta_core::Json::Null),
            ObjectKind::Projection => serde_json::to_value(self.projection_status(conn)?),
            _ if !exists => Ok(serde_json::json!({ "split": false, "listed": 0 })),
            _ => {
                let count = conn.query("SELECT COUNT(*) FROM gesta_dir", &[])?;
                let row = count.first().ok_or_else(|| HostError::corrupt("dir count"))?;
                let listed = Cols::new(row, "dir").u64(0)?;
                Ok(serde_json::json!({ "split": self.node_state(conn)?.split, "listed": listed }))
            }
        }
        .map_err(HostError::corrupt)?;
        Ok(crate::Snapshot::new(0, state))
    }

    fn idle_run(&self) -> Result<RunStatus, HostError> {
        Ok(RunStatus {
            target: self.run_target()?,
            state: RunState::Idle,
            plan: None,
            began: None,
            finished: None,
            closed_at: None,
            passes: Vec::new(),
            late: 0,
            joined: Counts::default(),
            hot: Vec::new(),
            failures: Vec::new(),
        })
    }

    pub(super) fn read_run(&self, conn: &dyn SqlConn) -> Result<RunStatus, HostError> {
        let target = self.run_target()?;
        let rows = conn.query(
            "SELECT plan, state, began, finished, sources, events, keys,
                    (SELECT COUNT(*) FROM gesta_late)
             FROM gesta_run WHERE id = 1",
            &[],
        )?;
        let Some(row) = rows.first() else { return self.idle_run() };
        let cols = Cols::new(row, "run");
        let optional = |index: usize| -> Result<Option<Millis>, HostError> {
            match cols.get(index)? {
                SqlValue::Null => Ok(None),
                _ => cols.u64(index).map(Some),
            }
        };
        let complete = cols.str(1)? == COMPLETE;
        let passes = conn.query(
            "SELECT pass, began, finished, sources, events, keys, go FROM gesta_pass
             WHERE target = ?1 ORDER BY pass",
            &[target.as_str().into()],
        )?;
        let mut statuses = Vec::new();
        let mut failures = Vec::new();
        for row in &passes {
            let pass = Cols::new(row, "pass");
            let (failed, first) = self.run_failures(conn, &target, pass.u64(0)?)?;
            failures = first;
            statuses.push(PassStatus {
                pass: pass.u64(0)?,
                go: pass.u64(6)? > 0,
                began: pass.u64(1)?,
                finished: match pass.get(2)? {
                    SqlValue::Null => None,
                    _ => Some(pass.u64(2)?),
                },
                counts: Counts {
                    sources: pass.u64(3)?,
                    events: pass.u64(4)?,
                    keys: pass.u64(5)?,
                    failed,
                },
            });
        }
        let close = self.query_in(
            conn,
            TableGroup::Close,
            "SELECT closed_at FROM gesta_close WHERE target = ?1",
            &[target.as_str().into()],
        )?;
        let closed_at = match close.first().map(|row| Cols::new(row, "close")) {
            Some(cols) if !cols.get(0)?.is_null() => Some(cols.u64(0)?),
            _ => None,
        };
        let state = match statuses.last() {
            _ if closed_at.is_some() => RunState::Closed,
            _ if !close.is_empty() => RunState::Closing,
            _ if complete => RunState::Complete,
            _ if rewrite_of_target(&target).is_some() => RunState::Rewriting,
            Some(pass) if pass.go => RunState::Merging,
            _ => RunState::Discovering,
        };
        let hot = conn.query(
            "SELECT key, feeds FROM gesta_hot ORDER BY feeds DESC, key LIMIT ?1",
            &[HOT_SHOWN.into()],
        )?;
        let hot = hot
            .iter()
            .map(|row| {
                let cols = Cols::new(row, "hot");
                Ok(HotKey { key: cols.str(0)?.to_string(), feeds: cols.u64(1)? })
            })
            .collect::<Result<Vec<_>, HostError>>()?;
        Ok(RunStatus {
            target,
            state,
            // Neither a rewrite's input nor its fingerprint.
            plan: Some(Plan { input_print: None, ..cols.decode::<Plan>(0)?.kept() }),
            began: optional(2)?,
            finished: optional(3)?,
            closed_at,
            passes: statuses,
            late: cols.u64(7)?,
            joined: Counts {
                sources: cols.u64(4)?,
                events: cols.u64(5)?,
                keys: cols.u64(6)?,
                failed: 0,
            },
            hot,
            failures,
        })
    }
}
