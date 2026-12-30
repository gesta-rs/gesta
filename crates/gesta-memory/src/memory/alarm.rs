use super::*;
#[cfg(test)]
mod tests;
use gesta_host::{
    DrainPlan, DrainSummary,
    driver::{Alarm, Job, Store},
};

pub(super) struct Pass<'a> {
    pub inner: &'a mut Inner,
    name: &'a str,
    pub phase: AlarmPhase,
    pub interrupted: bool,
    pub deadline: Option<Millis>,
}

impl<'a> Pass<'a> {
    pub(super) fn new(inner: &'a mut Inner, name: &'a str) -> Self {
        Self { inner, name, phase: AlarmPhase::Claim, interrupted: false, deadline: None }
    }

    pub(super) fn run(&mut self) -> Result<usize, HostError> {
        let slot = self.inner.slot(self.name)?;
        self.deadline = slot.alarm.take();
        slot.watch_at = slot.watch_at.filter(|at| *at > slot.wall);
        self.phase = AlarmPhase::Drain;
        let result = projections::ready(driver::run(self, 1, 0))
            .ok_or_else(|| HostError::Corrupt("memory alarm suspended".into()))
            .and_then(std::convert::identity);
        if result.is_err() {
            let at = self.inner.now;
            let slot =
                self.inner.slot(self.name).inspect_err(|_| self.phase = AlarmPhase::Handoff)?;
            if let Some(when) = driver::handoff(at, slot.alarm, false, true) {
                slot.alarm = Some(when);
            }
        }
        result
    }
}

impl Store for Pass<'_> {
    type Error = HostError;
    fn now(&self) -> Millis {
        self.inner.now
    }
    fn transaction<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, HostError> {
        self.inner.slot(self.name)?.tx(|db, object| work(db, object))
    }
}

impl Alarm for Pass<'_> {
    fn observing(&self) -> bool {
        self.inner.observations.is_some()
    }

    fn lap(&mut self, elapsed: Duration, outcome: Outcome) {
        self.inner.record(|_| Fact::Drain { elapsed, outcome });
    }

    async fn deliver(&mut self, plan: &DrainPlan) -> Vec<LaneReport> {
        plan.lanes.iter().map(|lane| self.inner.deliver_lane(self.name, lane)).collect()
    }

    fn complete(
        &mut self,
        plan: &DrainPlan,
        reports: Vec<LaneReport>,
        now: Millis,
    ) -> Result<Option<DrainSummary>, HostError> {
        let name = self.name;
        let tracked = plan.lanes.iter().any(|lane| {
            lane.items.iter().any(|item| {
                is_lane_or_close_report(&item.message)
                    || matches!(
                        &item.message,
                        Message::Project { .. }
                            | Message::RewriteProject { .. }
                            | Message::Sink { .. }
                            | Message::RewriteSink { .. }
                            | Message::Recall { .. }
                            | Message::Skipped { projection: Some(_), .. }
                    )
            })
        });
        let summary = if tracked {
            self.inner.step(name, |inner| inner.complete(name, &reports, now))?
        } else {
            Some(self.inner.complete(name, &reports, now)?)
        };
        self.interrupted = summary.is_none();
        Ok(summary)
    }

    fn observed(&mut self, summary: DrainSummary) {
        self.inner.observed_drain(self.name, summary);
    }

    async fn background(&mut self, job: Job) -> Result<bool, HostError> {
        self.phase = AlarmPhase::Background;
        let inner = &mut self.inner;
        let name = self.name;
        let finished = match job {
            Job::Local => inner.run_local(name),
            Job::Decisions => inner.run_decisions(name),
            Job::Refold => inner.run_refold(name),
            Job::Discover => inner.run_discover(name),
            Job::Merge => inner.run_merge(name),
            Job::Archive => inner.run_archive(name),
            Job::Rewrite => inner.run_rewrite(name),
            Job::Compact => inner.run_compact(name),
            Job::Garbage => inner.run_garbage(name),
            Job::Followers => inner.tell(name),
            Job::Watch => inner.run_watch(name),
        }?;
        self.interrupted = !finished;
        Ok(finished)
    }
}
