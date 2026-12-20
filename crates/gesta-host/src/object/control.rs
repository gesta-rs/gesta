//! Backfill's control messages: the directory that lists every aggregate instance, the run that
//! walks it, and an instance's side of both.
//!
//! - An instance lists itself at its first commit or alarm: `List` to its leaf node, naming the
//!   merge targets a new instance holds for.
//! - A run sends `Pass` to each root; each node records it, forwards it to its children and the
//!   instances it lists, and reports up once each has reported. An empty leaf answers at once,
//!   in the delivery's reply, and writes nothing.
//! - A rewrite run's `Close` walks only the directory. Each node forgets the input and fences
//!   the run, even at an empty leaf. `Closed` travels back up once every child has answered.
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

use super::{
    Applied, Cols, Object,
    discover::{HOLDING, LIVE},
};
use crate::{
    HostError, HotKey, Note, PassStatus, RewriteRequest, RunState, RunStatus, SealKeys, SqlConn,
    SqlValue, archive::Log,
};

const DISCOVERING: &str = "discovering";
const COMPLETE: &str = "complete";
const ASKED: &str = "asked";
const PASSED: &str = "passed";
/// Hot keys a run's status lists.
const HOT_SHOWN: i64 = 20;

impl Object {
    /// Process a backfill control message ([`Message::Control`]).
    pub(super) fn control(
        &self,
        conn: &dyn SqlConn,
        control: &Control,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        match (self.address.kind, control) {
            (ObjectKind::Directory, Control::List { id, moved, holding }) => {
                self.list(conn, id, *moved, holding, now)
            }
            (ObjectKind::Directory, Control::Pass { target, pass, from, go, input, .. }) => {
                self.node_pass(conn, target, *pass, from, *go, input, now)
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
                conn.exec(
                    "DELETE FROM gesta_fed WHERE target = ?1 AND key = ?2",
                    &[target.as_str().into(), key.as_str().into()],
                )?;
                self.settle_pokes(conn, now)?;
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
                ObjectKind::View,
                Control::Feed { .. } | Control::FeedEnd { .. } | Control::Go { .. },
            ) => self.merge_control(conn, control, now),
            _ => Err(HostError::WrongMessage {
                object: self.name.clone(),
                message: "this backfill message",
            }),
        }
    }

    /// A report for this object: from a child or instance it waits for, or (at a run) from a
    /// source that joined it. Returns the alarm if it reported up in turn.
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
        conn.exec(
            "UPDATE gesta_pass SET sources = sources + ?1, events = events + ?2, keys = keys + ?3
             WHERE target = ?4 AND pass = ?5",
            &[
                SqlValue::int(report.counts.sources),
                SqlValue::int(report.counts.events),
                SqlValue::int(report.counts.keys),
                report.target.as_str().into(),
                SqlValue::int(report.pass),
            ],
        )?;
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
             WHERE target = ?2 AND pass = ?3 AND finished IS NULL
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
        let report =
            Report { target: target.into(), pass, from: self.name.clone(), counts, failures };
        self.send_report(conn, parent, Control::Report { report }, now)
    }

    fn send_report(
        &self,
        conn: &dyn SqlConn,
        to: &str,
        control: Control,
        now: Millis,
    ) -> Result<Option<Millis>, HostError> {
        let target = self
            .model
            .parse_target(to)
            .ok_or_else(|| HostError::corrupt(format!("report to {to}, not in this model")))?;
        let message = Message::Control { control };
        self.enqueue(conn, &[Outgoing { target, message }], now)
    }

    // -----------------------------------------------------------------------------------------
    // Directory nodes
    // -----------------------------------------------------------------------------------------

    fn path(&self) -> &str {
        &self.address.key
    }

    fn is_split(&self, conn: &dyn SqlConn) -> Result<bool, HostError> {
        let rows = conn.query("SELECT state FROM gesta_meta WHERE id = 1", &[])?;
        let row = rows.first().ok_or_else(|| HostError::corrupt("missing meta row"))?;
        let state: serde_json::Value = Cols::new(row, "meta").decode(0)?;
        Ok(state.get("split").and_then(serde_json::Value::as_bool).unwrap_or(false))
    }

    fn has_children(&self, conn: &dyn SqlConn) -> Result<bool, HostError> {
        Ok(self.limits.directory.is_inner(self.path()) || self.is_split(conn)?)
    }

    fn dir_target(&self, path: impl Into<String>) -> Target {
        Address::directory(self.address.name.as_str(), path).into()
    }

    fn list_message(id: &str, moved: bool, holding: &[Plan]) -> Message {
        Message::Control {
            control: Control::List { id: id.into(), moved, holding: holding.to_vec() },
        }
    }

    /// List an instance here, or hand it down if this node has split. A delayed listing gets
    /// each pass in order, except those of rewrite runs already fenced here. A new
    /// instance holding for a merge target is answered `Settled` if this node has seen the
    /// target's barrier pass, every time it asks (an answer is lost with its acknowledgement); if
    /// this node has seen no pass of that run, it asks the run to begin (once). A node over its
    /// leaf size splits in the same transaction: it hands every row down.
    fn list(
        &self,
        conn: &dyn SqlConn,
        id: &str,
        moved: bool,
        holding: &[Plan],
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        self.prepare(conn)?;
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
        if self.is_split(conn)? {
            let child = directory::child_for(self.path(), &hash)
                .ok_or_else(|| HostError::corrupt("a full-depth node split"))?;
            outbox.push(Outgoing {
                target: self.dir_target(child),
                message: Self::list_message(id, moved, &[]),
            });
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
        if !moved {
            let passes = conn.query(
                "SELECT p.target, p.pass, p.go, i.input, p.began FROM gesta_pass p
                 LEFT JOIN gesta_run_input i ON i.target = p.target
                 WHERE NOT EXISTS (SELECT 1 FROM gesta_close c WHERE c.target = p.target)
                 ORDER BY p.began, p.target, p.pass",
                &[],
            )?;
            for row in &passes {
                let cols = Cols::new(row, "pass");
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
        }
        let count = conn.query("SELECT COUNT(*) FROM gesta_dir", &[])?;
        let row = count.first().ok_or_else(|| HostError::corrupt("dir count"))?;
        if Cols::new(row, "dir").u64(0)? > self.limits.directory.leaf
            && self.path().len() < MAX_DEPTH
        {
            conn.exec(
                "UPDATE gesta_meta SET state = ?1 WHERE id = 1",
                &[r#"{"split":true}"#.into()],
            )?;
            let rows = conn.query("SELECT id FROM gesta_dir ORDER BY id", &[])?;
            for row in &rows {
                let listed = Cols::new(row, "dir").str(0)?;
                let hash = directory::hash_of(&self.address.name, listed);
                let child = directory::child_for(self.path(), &hash)
                    .ok_or_else(|| HostError::corrupt("a full-depth node split"))?;
                outbox.push(Outgoing {
                    target: self.dir_target(child),
                    message: Self::list_message(listed, true, &[]),
                });
            }
            conn.exec("DELETE FROM gesta_dir", &[])?;
        }
        let alarm = self.enqueue(conn, &outbox, now)?;
        Ok(Applied { value, alarm })
    }

    /// Whether every event this instance stores was committed after `bound`: none is archived,
    /// and the first one kept here is later (or there is none).
    fn written_only_after(&self, conn: &dyn SqlConn, bound: Millis) -> Result<bool, HostError> {
        let archived = conn.query(
            "SELECT 1 FROM gesta_segments WHERE log = ?1 LIMIT 1",
            &[Log::Events.as_str().into()],
        )?;
        if !archived.is_empty() {
            return Ok(false);
        }
        let first = conn.query("SELECT at FROM gesta_events ORDER BY seq LIMIT 1", &[])?;
        match first.first() {
            Some(row) => Ok(Cols::new(row, "events").u64(0)? > bound),
            None => Ok(true),
        }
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

    fn pass_barrier(&self, conn: &dyn SqlConn, target: &str) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO gesta_barrier (target, state) VALUES (?1, ?2)
             ON CONFLICT (target) DO UPDATE SET state = excluded.state",
            &[target.into(), PASSED.into()],
        )?;
        Ok(())
    }

    /// A pass reaching this node: record it, and forward it to the children and listed
    /// instances, each of which it then waits for. An empty leaf answers at once. A rewrite
    /// run's input is kept, for instances listed later.
    #[allow(clippy::too_many_arguments)]
    fn node_pass(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        pass: u64,
        from: &str,
        go: bool,
        input: &Json,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        let empty = || {
            let report = Report {
                target: target.into(),
                pass,
                from: self.name.clone(),
                counts: Counts::default(),
                failures: Vec::new(),
            };
            Applied::new(Note::Answered { answers: vec![Control::Report { report }] })
        };
        if !self.limits.directory.is_inner(self.path()) && !self.exists(conn)? {
            return Ok(empty());
        }
        self.prepare(conn)?;
        let served = conn.query(
            "SELECT 1 FROM gesta_pass WHERE target = ?1 AND pass = ?2
             UNION ALL SELECT 1 FROM gesta_close WHERE target = ?1 LIMIT 1",
            &[target.into(), SqlValue::int(pass)],
        )?;
        if !served.is_empty() {
            // A redelivery, possibly to a leaf that was empty during the pass and later fenced.
            return Ok(Applied::new(Note::Duplicate));
        }
        let inner = self.has_children(conn)?;
        let listed = conn.query("SELECT id FROM gesta_dir ORDER BY id", &[])?;
        if !inner && listed.is_empty() {
            // A fence for another run does not turn an empty leaf into a served one.
            return Ok(empty());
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
        let mut children: Vec<Target> = Vec::new();
        if inner {
            children.extend(directory::children(self.path()).map(|path| self.dir_target(path)));
        }
        for row in &listed {
            let id = Cols::new(row, "dir").str(0)?;
            children.push(Address::aggregate(self.address.name.as_str(), id).into());
        }
        conn.exec(
            "INSERT INTO gesta_pass (target, pass, parent, began, go) VALUES (?1, ?2, ?3, ?4, ?5)",
            &[
                target.into(),
                SqlValue::int(pass),
                from.into(),
                SqlValue::int(now),
                i64::from(go).into(),
            ],
        )?;
        let mut outbox = Vec::new();
        for child in children {
            conn.exec(
                "INSERT INTO gesta_waits (target, pass, child) VALUES (?1, ?2, ?3)",
                &[target.into(), SqlValue::int(pass), self.model.target_name(&child).into()],
            )?;
            outbox.push(Outgoing {
                target: child,
                message: Message::Control {
                    control: Control::Pass {
                        target: target.into(),
                        pass,
                        from: self.name.clone(),
                        go,
                        input: input.clone(),
                        served: 0,
                    },
                },
            });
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
        if self.is_split(conn)? {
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
    /// merge targets it holds for.
    pub(super) fn list_self(
        &self,
        conn: &dyn SqlConn,
        holding: Vec<Plan>,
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
        let hash = directory::hash_of(&self.address.name, &self.address.key);
        Ok(vec![Outgoing {
            target: self.dir_target(self.limits.directory.leaf_path(&hash)),
            message: Self::list_message(&self.address.key, false, &holding),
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
            if let Err(error) = self.check_rewrite(&request) {
                let counts = Counts { sources: 1, failed: 1, ..Counts::default() };
                let failures =
                    vec![RunFailure { id: self.address.key.clone(), error: error.to_string() }];
                let report = Report {
                    target: target.into(),
                    pass,
                    from: self.name.clone(),
                    counts,
                    failures,
                };
                let answers = vec![Control::Report { report }];
                return Ok(Applied::new(Note::Answered { answers }));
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
                };
                let answers = vec![Control::Report { report }];
                return Ok(Applied::new(Note::Answered { answers }));
            }
            // Never inline: a handler that panics fails the rewrite in the background.
            self.rewrite_sent(conn, &request, &SealKeys::default(), false, now)?;
        } else {
            if !self.aggregate_kit()?.routes().iter().any(|route| route.target == target) {
                return Err(HostError::UnknownTarget {
                    object: self.name.clone(),
                    target: target.into(),
                });
            }
            self.check_routes(conn, now)?;
        }
        if let Some((counts, failures)) = self.poke_ready(conn, target, pass, go, now)? {
            let report =
                Report { target: target.into(), pass, from: self.name.clone(), counts, failures };
            let answers = vec![Control::Report { report }];
            return Ok(Applied {
                value: Note::Answered { answers },
                alarm: self.next_alarm(conn)?,
            });
        }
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
        let rows = conn.query(
            "SELECT state, changed, error FROM gesta_rewrites WHERE id = ?1",
            &[run_rewrite_id(rewrite, run).into()],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "rewrite");
        let counts = Counts { sources: 1, events: cols.u64(1)?, ..Counts::default() };
        Ok(match cols.str(0)? {
            super::rewrite::DONE => Some((counts, Vec::new())),
            super::rewrite::FAILED => {
                let error = cols.str(2).unwrap_or("").to_string();
                let failure = RunFailure { id: self.address.key.clone(), error };
                Some((Counts { failed: 1, ..counts }, vec![failure]))
            }
            _ => None,
        })
    }

    /// [`Object::poke_ready`] for a route target.
    fn route_ready(
        &self,
        conn: &dyn SqlConn,
        target: &str,
        pass: u64,
        go: bool,
        now: Millis,
    ) -> Result<Option<Counts>, HostError> {
        let Some(route) = self.tracked_routes()?.into_iter().find(|r| r.target == target) else {
            return Ok(Some(Counts { sources: 1, ..Counts::default() }));
        };
        let settled = self.route_settled(conn, target)?;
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
        let fed =
            conn.query("SELECT 1 FROM gesta_fed WHERE target = ?1 LIMIT 1", &[target.into()])?;
        Ok(fed.is_empty().then_some(counts))
    }

    /// Past the barrier: what the route held goes out, then `Go` to every key it fed, and the
    /// route turns live.
    fn send_go(&self, conn: &dyn SqlConn, target: &str, now: Millis) -> Result<(), HostError> {
        self.release(conn, target, now)?;
        let keys = conn.query(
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

    /// Report to every poke that can ([`Object::poke_ready`]). Returns whether it queued a
    /// report.
    pub(super) fn settle_pokes(&self, conn: &dyn SqlConn, now: Millis) -> Result<bool, HostError> {
        if self.address.kind != ObjectKind::Aggregate {
            return Ok(false);
        }
        let pokes =
            conn.query("SELECT target, pass, sender, go FROM gesta_pokes ORDER BY pass", &[])?;
        let mut sent = false;
        for row in &pokes {
            let cols = Cols::new(row, "poke");
            let (target, pass, sender) = (cols.str(0)?, cols.u64(1)?, cols.str(2)?);
            let go = cols.u64(3)? > 0;
            let Some((counts, failures)) = self.poke_ready(conn, target, pass, go, now)? else {
                continue;
            };
            conn.exec(
                "DELETE FROM gesta_pokes WHERE target = ?1 AND pass = ?2 AND sender = ?3",
                &[target.into(), SqlValue::int(pass), sender.into()],
            )?;
            // A `Settled` owes no report.
            if sender.is_empty() {
                continue;
            }
            let report =
                Report { target: target.into(), pass, from: self.name.clone(), counts, failures };
            self.send_report(conn, sender, Control::Report { report }, now)?;
            sent = true;
        }
        Ok(sent)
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
        let rows =
            conn.query("SELECT closed_at FROM gesta_close WHERE target = ?1", &[target.into()])?;
        if let Some(row) = rows.first() {
            return Ok(match Cols::new(row, "close").get(0)? {
                SqlValue::Null => Applied::new(Note::Duplicate),
                _ => answer(),
            });
        }
        conn.exec("DELETE FROM gesta_run_input WHERE target = ?1", &[target.into()])?;
        if self.has_children(conn)? {
            let children = directory::children(self.path()).map(|path| self.dir_target(path));
            let alarm = self.close_children(conn, target, from, children, now)?;
            return Ok(Applied { value: Note::Applied, alarm });
        }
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
        let waited = conn.query(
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
                Ok(serde_json::json!({ "split": self.is_split(conn)?, "listed": listed }))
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
                    (SELECT COUNT(*) FROM gesta_late), c.closed_at, c.target IS NOT NULL
             FROM gesta_run LEFT JOIN gesta_close c ON c.target = ?1 WHERE id = 1",
            &[target.as_str().into()],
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
        let closed_at = optional(8)?;
        let state = match statuses.last() {
            _ if closed_at.is_some() => RunState::Closed,
            _ if cols.u64(9)? != 0 => RunState::Closing,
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
