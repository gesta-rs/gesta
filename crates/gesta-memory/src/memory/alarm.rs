use super::*;
#[cfg(test)]
mod tests;
use gesta_host::{
    DrainPlan, DrainSummary,
    driver::{Alarm, Job, Store},
};

pub(super) struct Pass<'a> {
    pub inner: &'a mut Inner,
    pub name: &'a str,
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
        if tracked {
            self.inner.step(name, |inner| inner.complete(name, &reports, now))
        } else {
            self.inner.complete(name, &reports, now).map(Some)
        }
    }

    fn observed(&mut self, summary: DrainSummary) {
        for dead in summary.dead {
            self.inner
                .journal
                .push(JournalEntry::DeadLettered { from: self.name.to_string(), dead });
        }
    }

    async fn background(&mut self, job: Job) -> Result<bool, HostError> {
        let inner = &mut self.inner;
        let name = self.name;
        match job {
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
            Job::Watch => inner.run_watch(name).map(|()| true),
        }
    }
}
