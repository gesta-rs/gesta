use std::{
    collections::{BTreeSet, HashMap},
    time::{Duration, Instant},
};

use gesta_core::Millis;
use gesta_host::{
    Applied, DrainPlan, DrainSummary, HostError, Lane, LaneReport, LocalStep, Object, SqlConn,
    compaction,
    driver::{
        self, Alarm, Job, Store,
        delivery::{self, Route},
        earliest,
    },
    handlers,
    observe::{AlarmPhase, Fact, Outcome},
};
use tokio::{
    task::{JoinHandle, JoinSet, yield_now},
    time::{sleep, timeout},
};

use crate::{
    CALL_TIMEOUT, Native, PASS_BUDGET, barrier, failure, now,
    storage::{registration, set_wake},
};

const CONCURRENT: usize = 16;

// A turn reached from an alarm can also arm a different object. Only the current object's
// own intermediate hints may be superseded by the final read of its jobs.
tokio::task_local! {static OWNER: String;}

#[derive(Default)]
struct Running {
    external: Option<Millis>,
    again: bool,
}

#[derive(Default)]
pub(crate) struct Schedule {
    by_time: BTreeSet<(Millis, u64, String)>,
    by_name: HashMap<String, (Millis, u64, bool)>,
    running: HashMap<String, Running>,
    ticket: u64,
}

impl Running {
    fn reconcile(&self, at: Millis, jobs: Option<Millis>, failed: bool) -> Option<Millis> {
        let pending = earliest(self.external, jobs);
        earliest(pending, driver::handoff(at, pending, self.again, failed))
    }
}

impl Schedule {
    fn next(&self) -> Option<Millis> {
        self.by_time.first().map(|entry| entry.0)
    }
    pub(crate) fn insert(&mut self, name: &str, at: Millis, recovered: bool) -> bool {
        if let Some(&(old, ticket, _)) = self.by_name.get(name) {
            if old <= at {
                return false;
            }
            self.by_time.remove(&(old, ticket, name.to_owned()));
        }
        self.ticket = self.ticket.wrapping_add(1);
        self.by_name.insert(name.to_owned(), (at, self.ticket, recovered));
        self.by_time.insert((at, self.ticket, name.to_owned()));
        true
    }
    fn claim(&mut self, at: Millis) -> Option<(String, Option<Millis>)> {
        if self.next()? > at {
            return None;
        }
        let (_, _, name) = self.by_time.pop_first()?;
        let (due, _, recovered) = self.by_name.remove(&name)?;
        self.running.insert(name.clone(), Running::default());
        // Recovery schedules an immediate pass. The interrupted pass lost its deadline.
        Some((name, (!recovered).then_some(due)))
    }
}

impl Native {
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn recovery_index(&self) -> (usize, Option<Millis>, usize) {
        let schedule = self.schedule.borrow();
        (schedule.by_time.len(), schedule.next(), schedule.running.len())
    }

    pub(crate) fn arm(&self, name: &str, at: Millis) {
        let mut schedule = self.schedule.borrow_mut();
        if let Some(live) = schedule.running.get_mut(name) {
            if at <= now() {
                live.again = true;
            }
        } else if schedule.insert(name, at, false) {
            self.changed.notify_waiters();
        }
    }
    pub(crate) fn record_arm(&self, name: &str, at: Millis) {
        let mut schedule = self.schedule.borrow_mut();
        if let Some(live) = schedule.running.get_mut(name) {
            if !OWNER.try_with(|owner| owner == name).unwrap_or(false) {
                live.external = earliest(live.external, Some(at));
                live.again |= at <= now();
            }
        } else if schedule.insert(name, at, false) {
            self.changed.notify_waiters();
        }
    }

    /// Start exactly one scheduler on the current `LocalSet`. Stop serving on any exit,
    /// including cancellation or panic. Restarting rebuilds it from the registration rows.
    pub fn start(&self) -> JoinHandle<Result<(), HostError>> {
        let host = self.clone();
        let duplicate = self.started.replace(true);
        tokio::task::spawn_local(async move {
            if duplicate || !host.stage.activated.get() {
                return Err(failure("expected a newly activated stage"));
            }
            let guard = Supervisor(host);
            guard.0.run().await
        })
    }

    async fn run(&self) -> Result<(), HostError> {
        let mut jobs = JoinSet::new();
        let mut rotation_retry = 0;
        loop {
            self.check_live()?;
            let changed = self.changed.notified();
            let at = now();
            let rotation = self.rotation_due()?.then_some(rotation_retry);
            if rotation.is_some_and(|due| due <= at) {
                rotation_retry = if self.rotate_step().await.is_err() {
                    now().saturating_add(driver::DRAIN_RETRY_MS)
                } else {
                    0
                };
            }
            let queue = self.resources.queue_due()?;
            if queue.is_some_and(|due| due <= at) {
                self.resources.consume().await?;
            }
            while jobs.len() < CONCURRENT {
                let at = now();
                let Some((name, due)) = self.schedule.borrow_mut().claim(at) else { break };
                let pass = Pass::claim(self.clone(), name.clone(), at, due);
                jobs.spawn_local(OWNER.scope(name, pass.run()));
            }
            let alarm = if jobs.len() < CONCURRENT { self.schedule.borrow().next() } else { None };
            let next = earliest(alarm, earliest(queue, rotation));
            let delay = async {
                match next {
                    Some(due) => match due.saturating_sub(now()) {
                        0 => yield_now().await,
                        ms => sleep(Duration::from_millis(ms.min(1000))).await,
                    },
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                Some(result)=jobs.join_next(),if !jobs.is_empty()=>result.map_err(|_|failure("native driver task exited unexpectedly"))??,
                _=changed=>{},
                _=delay=>{},
            }
        }
    }

    fn finish_pass(&self, name: &str) -> Result<Running, HostError> {
        self.schedule.borrow_mut().running.remove(name).ok_or_else(|| failure("lost alarm claim"))
    }
}

struct Timing {
    start: Instant,
    lateness: Option<Duration>,
    phase: AlarmPhase,
}

impl Pass {
    pub(crate) fn claim(host: Native, name: String, at: Millis, due: Option<Millis>) -> Self {
        let timing = host.telemetry.start().map(|start| Timing {
            start,
            lateness: due.map(|due| Duration::from_millis(at.saturating_sub(due))),
            phase: AlarmPhase::Claim,
        });
        Self { host, name, timing }
    }

    fn phase(&mut self, phase: AlarmPhase) {
        if let Some(timing) = &mut self.timing {
            timing.phase = phase;
        }
    }

    fn finish(&mut self, outcome: Outcome) {
        if let Some(timing) = self.timing.take() {
            self.host.telemetry.isolate(|| {
                if outcome != Outcome::Succeeded {
                    self.host.telemetry.emit(Fact::AlarmFailure(timing.phase));
                }
                self.host.telemetry.emit(Fact::Alarm {
                    outcome,
                    elapsed: timing.start.elapsed(),
                    lateness: timing.lateness,
                });
            });
        }
    }

    async fn run(mut self) -> Result<(), HostError> {
        #[cfg(feature = "telemetry")]
        if self.host.telemetry.enabled() {
            let host = self.host.clone();
            let span = host.telemetry.alarm();
            return span
                .during(host.telemetry.pass(async {
                    let result = self.drive().await;
                    let outcome = result.as_ref().copied().unwrap_or(Outcome::Failed);
                    self.finish(outcome);
                    span.outcome(outcome);
                    result.map(|_| ())
                }))
                .await;
        }
        let result = self.drive().await;
        self.finish(result.as_ref().copied().unwrap_or(Outcome::Failed));
        result.map(|_| ())
    }

    async fn drive(&mut self) -> Result<Outcome, HostError> {
        if !self.host.stage.allocated(&self.name)? {
            // A relay or a watch of a never-written address has no durable work.
            self.phase(AlarmPhase::Background);
            self.host.watch_step(&self.name).await?;
            self.phase(AlarmPhase::Handoff);
            let live = self.host.finish_pass(&self.name)?;
            if let Some(at) = earliest(self.host.watch_due(&self.name), live.external) {
                self.host.arm(&self.name, at);
            }
            return Ok(Outcome::Succeeded);
        }
        let slot = self.host.slot(&self.name)?;
        let future = self.host.transaction(&slot.db, |db| {
            let (due, running) = registration(db)?;
            if running {
                return Err(failure("object already claimed"));
            }
            let future = due.filter(|at| *at > now());
            set_wake(db, future, true)?;
            Ok(future)
        })?;
        barrier("claimed");
        self.phase(AlarmPhase::Drain);
        let rows = self.host.limits.rows_per_lane;
        let result = Box::pin(driver::run(self, rows, PASS_BUDGET.as_millis() as u64)).await;
        self.host.check_live()?;
        let failed_phase = self.timing.as_ref().map(|t| t.phase);
        self.phase(AlarmPhase::Handoff);
        barrier("before-handoff");
        let name = &self.name;
        let live = self.host.finish_pass(name)?;
        let at = now();
        let due = self
            .host
            .transaction(&slot.db, |db| {
                let jobs = if result.is_ok() { slot.object.next_due(db)? } else { future };
                let due = live.reconcile(
                    at,
                    earliest(jobs, self.host.follower_due(name)),
                    result.is_err(),
                );
                set_wake(db, due, false)?;
                Ok(due)
            })
            .inspect_err(|error| slot.object.rolled_back(error))?;
        barrier("handed-off");
        if let Some(at) = earliest(due, self.host.watch_due(name)) {
            self.host.arm(name, at);
        }
        if result.is_err() {
            if let Some(phase) = failed_phase {
                self.phase(phase);
            }
            if !self.host.telemetry.enabled() {
                eprintln!("native alarm pass failed; retry scheduled");
            }
            return Ok(Outcome::Failed);
        }
        Ok(Outcome::Succeeded)
    }
}

// The task owns the claim even before its first poll.
impl Drop for Pass {
    fn drop(&mut self) {
        self.finish(Outcome::Cancelled);
    }
}

struct Supervisor(Native);
impl Drop for Supervisor {
    fn drop(&mut self) {
        self.0.poison();
    }
}

pub(crate) struct Pass {
    timing: Option<Timing>,
    pub host: Native,
    pub name: String,
}
impl Store for Pass {
    type Error = HostError;
    fn now(&self) -> Millis {
        now()
    }
    fn transaction<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, HostError> {
        self.host.tx(&self.name, work)
    }
}

#[cfg(feature = "test-hooks")]
pub(crate) fn roll(key: &str) -> bool {
    let Some(rate) = std::env::var(key).ok().and_then(|value| value.parse::<f64>().ok()) else {
        return false;
    };
    let mut random = [0; 4];
    getrandom::fill(&mut random).is_ok()
        && f64::from(u32::from_be_bytes(random)) < rate * 4294967296.0
}

impl Pass {
    async fn route(&self, lane: &Lane, route: Route<'_>) -> LaneReport {
        let host = &self.host;
        match route {
            Route::Object(call) => self.deliver_object(call).await,
            Route::Sink => {
                handlers::deliver_observed(&host.handlers, &host.model, lane, |entries| {
                    host.batch(lane, entries)
                })
                .await
            }
            Route::Keeper => {
                compaction::deliver_observed(&host.handlers, &host.model, lane, |entries| {
                    host.batch(lane, entries)
                })
                .await
            }
            Route::Unknown => delivery::unknown(lane),
            route => {
                let queue = matches!(route, Route::Queue(_));
                let report = host.resources.deliver(host, route, lane).await;
                if queue {
                    host.changed.notify_waiters();
                }
                report
            }
        }
    }
    async fn send_lane(&self, lane: &Lane) -> LaneReport {
        #[cfg(feature = "telemetry")]
        if self.host.telemetry.enabled() {
            let span = self.host.telemetry.delivery(lane, &self.host.model);
            let report = span.during(self.send_inner(lane)).await;
            let outcome = match Fact::send(&self.host.model, lane, &report, Duration::ZERO) {
                Some(Fact::Send { outcome, .. }) => outcome,
                _ => Outcome::Succeeded,
            };
            span.outcome(outcome);
            return report;
        }
        self.send_inner(lane).await
    }

    async fn send_inner(&self, lane: &Lane) -> LaneReport {
        let route = delivery::route(&self.host.model, &self.name, lane);
        let separate_batches =
            matches!(route, Route::Sink | Route::Keeper | Route::Sqlite(_) | Route::Postgres(_));
        let known = !matches!(route, Route::Unknown);
        let start = if known && !separate_batches { self.host.telemetry.start() } else { None };
        #[cfg(feature = "test-hooks")]
        {
            if roll("GESTA_FAULT_OVERLOADED") {
                return self.injected(
                    lane,
                    known,
                    LaneReport::unavailable(lane, "injected overload"),
                );
            }
            if roll("GESTA_FAULT_DELIVER") {
                return self.injected(
                    lane,
                    known,
                    LaneReport::failed(lane, "injected failure", true),
                );
            }
        }
        let report = timeout(CALL_TIMEOUT, self.route(lane, route))
            .await
            .unwrap_or_else(|_| LaneReport::failed(lane, "delivery timed out", true));
        #[cfg(feature = "test-hooks")]
        let report = if report.failure.is_none() && roll("GESTA_FAULT_ACK") {
            LaneReport::failed(lane, "lost acknowledgement", true)
        } else {
            report
        };
        if let Some(start) = start {
            self.sent(lane, &report, start.elapsed());
        }
        report
    }

    #[cfg(feature = "test-hooks")]
    fn injected(&self, lane: &Lane, known: bool, report: LaneReport) -> LaneReport {
        if known {
            self.sent(lane, &report, Duration::ZERO);
        }
        report
    }

    fn sent(&self, lane: &Lane, report: &LaneReport, elapsed: Duration) {
        self.host.telemetry.isolate(|| {
            if let Some(fact) = Fact::send(&self.host.model, lane, report, elapsed) {
                self.host.telemetry.emit(fact);
            }
        });
    }
}

impl Alarm for Pass {
    #[cfg(feature = "telemetry")]
    async fn drain(&mut self, at: Millis) -> Result<(Option<DrainSummary>, Millis), HostError> {
        if !self.host.telemetry.enabled() {
            return driver::drain(self, at).await;
        }
        let host = self.host.clone();
        let span = host.telemetry.drain();
        let result = span.during(driver::drain(self, at)).await;
        span.outcome(match &result {
            Ok((Some(_), _)) => Outcome::Succeeded,
            Ok((None, _)) => Outcome::Cancelled,
            Err(_) => Outcome::Failed,
        });
        result
    }
    fn observing(&self) -> bool {
        self.host.telemetry.enabled()
    }

    fn lap(&mut self, elapsed: Duration, outcome: Outcome) {
        self.host.telemetry.emit(Fact::Drain { elapsed, outcome });
    }

    async fn deliver(&mut self, plan: &DrainPlan) -> Vec<LaneReport> {
        let reports =
            futures_util::future::join_all(plan.lanes.iter().map(|lane| self.send_lane(lane)))
                .await;
        if !plan.lanes.is_empty() {
            // Local sends can all finish synchronously. Let other writers run between laps.
            yield_now().await;
        }
        reports
    }
    fn observed(&mut self, summary: DrainSummary) {
        self.host.telemetry.isolate(|| {
            Fact::drain(&self.host.model, &summary, |fact| self.host.telemetry.emit(fact))
        });
        if !summary.dead.is_empty() {
            eprintln!("native delivery dead-lettered {} entries", summary.dead.len());
        }
        if !summary.not_erased.is_empty() {
            eprintln!("projection refused erasure; retry scheduled");
        }
    }
    async fn background(&mut self, job: Job) -> Result<bool, HostError> {
        self.phase(AlarmPhase::Background);
        match job {
            Job::Local => {
                for _ in 0..self.host.limits.rows_per_lane.max(1) {
                    let due = self.host.read_tx(&self.name, |db, o| o.due_local(db, now()))?;
                    let Some(lane) = due.into_iter().next() else { break };
                    match driver::local(self, lane, |e| e)? {
                        driver::Local::Ran(LocalStep::Idle) => break,
                        driver::Local::Failed(Some(_)) => {
                            eprintln!("native local step dead-lettered")
                        }
                        _ => {}
                    }
                }
            }
            Job::Decisions => self.recover_decisions().await?,
            Job::Followers => self.host.follow_step(&self.name).await?,
            Job::Watch => self.host.watch_step(&self.name).await?,
            other => self.history(other).await?,
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_reply_cannot_postpone_an_interleaved_turn_even_when_overdue() {
        let mut live = Running::default();
        for at in [30, 15, 25] {
            live.external = earliest(live.external, Some(at));
        }
        for reply in [12, 16] {
            for failed in [false, true] {
                assert_eq!(live.reconcile(reply, Some(40), failed), Some(15));
            }
        }
        live.again = true;
        assert_eq!(live.reconcile(12, None, false), Some(12));
    }

    #[test]
    fn advancing_one_deadline_does_not_starve_an_equal_peer() {
        let mut schedule = Schedule::default();
        schedule.insert("a", 90, false);
        schedule.insert("a", 10, false);
        schedule.insert("b", 10, false);
        assert_eq!(schedule.claim(9), None);
        assert_eq!(schedule.claim(10), Some(("a".into(), Some(10))));
        schedule.running.remove("a");
        schedule.insert("a", 10, true);
        assert_eq!(schedule.claim(10), Some(("b".into(), Some(10))));
        assert_eq!(schedule.claim(10), Some(("a".into(), None)));
        assert_eq!(schedule.next(), None);
    }
}
