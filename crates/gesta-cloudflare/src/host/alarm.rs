use super::*;
use gesta_host::{
    DrainPlan, DrainSummary, SqlConn,
    driver::{self, Alarm, Job, Store},
};

struct Pass<'a> {
    host: &'a Host,
    namespace: ObjectNamespace,
    object: Rc<Object>,
    archive: Option<R2Archive>,
    started: Millis,
    background_start: Millis,
    budget: Millis,
}

impl Host {
    pub(super) async fn run_pass(&self, started: Millis) -> Result<(), Failure> {
        let budget = u64::try_from(self.config.drain_budget.as_millis()).unwrap_or(u64::MAX);
        let mut pass = Pass {
            host: self,
            namespace: self.namespace()?,
            object: self.object()?,
            archive: None,
            started,
            background_start: started,
            budget,
        };
        driver::run(&mut pass, self.config.limits.rows_per_lane, budget).await?;
        Ok(())
    }
}

impl Store for Pass<'_> {
    type Error = Failure;
    fn now(&self) -> Millis {
        now()
    }
    fn transaction<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, Failure> {
        self.host.tx(move |db, object| work(db, object))
    }
}

impl Alarm for Pass<'_> {
    async fn deliver(&mut self, plan: &DrainPlan) -> Vec<LaneReport> {
        join_all(
            plan.lanes
                .iter()
                .map(|lane| self.host.deliver(&self.namespace, self.object.name(), lane)),
        )
        .await
    }

    fn observed(&mut self, summary: DrainSummary) {
        let from = self.object.name();
        for dead in &summary.dead {
            console_error!(
                "{from}: dead-lettered a message to {} after {} attempts: {}",
                dead.target,
                dead.attempts,
                dead.error
            );
        }
        for refused in &summary.not_erased {
            console_error!(
                "{from}: projection {}'s database refused a batch of rewrite {} and still \
                     holds what it erases; it is sent again until taken: {}",
                refused.projection,
                refused.rewrite,
                refused.error
            );
        }
        for LaneChange { lane, change } in &summary.changes {
            match change {
                Change::BreakerOpened => console_error!(
                    "{from}: lane {lane}'s breaker opened: nothing more is dead-lettered \
                         until a batch applies"
                ),
                Change::BreakerClosed => console_warn!("{from}: lane {lane}'s breaker closed"),
                Change::Stopped => console_error!(
                    "{from}: lane {lane} stopped behind a dead-lettered entry: replay or skip it"
                ),
                Change::Resumed => console_warn!("{from}: lane {lane} resumed"),
                Change::Outage { elapsed } => {
                    console_error!("{from}: lane {lane} outage: unavailable for {elapsed} ms")
                }
                Change::Recovered { elapsed } => {
                    console_warn!("{from}: lane {lane} recovered after {elapsed} ms")
                }
            }
        }
    }

    async fn background(&mut self, job: Job) -> Result<bool, Failure> {
        let host = self.host;
        let pages = host.config.limits.refold_pages.max(1);
        let started = self.background_start;
        let budget = self.budget;
        match job {
            Job::Local => {
                self.background_start = now();
                for _ in 0..host.config.limits.rows_per_lane.max(1) {
                    let at = now();
                    let due =
                        host.tx(move |db, object| object.due_local(db, at).map(Applied::new))?;
                    let Some(lane) = due.into_iter().next() else { break };
                    match driver::local(self, lane, Failure::into_host)? {
                        driver::Local::Ran(LocalStep::Idle) => break,
                        driver::Local::Failed(Some(dead)) => console_error!(
                            "{}: dead-lettered a local step for {} after {} attempts: {}",
                            host.label(),
                            dead.target,
                            dead.attempts,
                            dead.error
                        ),
                        _ => {}
                    }
                }
            }
            Job::Decisions => host.decision_jobs().await?,
            Job::Refold => {
                self.archive = host.archive()?;
                host.refold(self.archive.as_ref()).await?;
            }
            Job::Discover => host.discover(self.archive.as_ref(), started, budget).await?,
            Job::Merge => host.merge(started, budget).await?,
            Job::Archive | Job::Garbage => {
                if let Some(archive) = &self.archive {
                    for page in 0..pages {
                        if page > 0 && now().saturating_sub(started) >= budget {
                            break;
                        }
                        let more = if job == Job::Archive {
                            host.archive_segment(archive).await?
                        } else {
                            host.collect_garbage(archive).await?
                        };
                        if !more {
                            break;
                        }
                    }
                }
            }
            Job::Rewrite => host.rewrite(self.archive.as_ref(), started, budget).await?,
            Job::Compact => host.compact(self.archive.as_ref(), started, budget).await?,
            Job::Followers => host.tell().await?,
            Job::Watch => host.watch_step(self.started).await?,
        }
        Ok(true)
    }
}
