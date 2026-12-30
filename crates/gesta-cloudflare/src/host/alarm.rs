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
    phase: &'a mut AlarmPhase,
}

impl Host {
    pub(super) async fn run_pass(
        &self,
        started: Millis,
        phase: &mut AlarmPhase,
    ) -> Result<(), Failure> {
        let budget = u64::try_from(self.config.drain_budget.as_millis()).unwrap_or(u64::MAX);
        let mut pass = Pass {
            host: self,
            namespace: self.namespace()?,
            object: self.object()?,
            archive: None,
            started,
            background_start: started,
            budget,
            phase,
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
    #[cfg(feature = "local-observe")]
    fn observing(&self) -> bool {
        true
    }

    #[cfg(feature = "local-observe")]
    fn lap(&mut self, elapsed: Duration, outcome: Outcome) {
        emit(Fact::Drain { elapsed, outcome });
    }

    async fn deliver(&mut self, plan: &DrainPlan) -> Vec<LaneReport> {
        join_all(
            plan.lanes
                .iter()
                .map(|lane| self.host.deliver(&self.namespace, self.object.name(), lane)),
        )
        .await
    }

    fn observed(&mut self, summary: DrainSummary) {
        Fact::drain(self.object.model(), &summary, emit);
    }

    async fn background(&mut self, job: Job) -> Result<bool, Failure> {
        *self.phase = AlarmPhase::Background;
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
                        #[cfg(not(feature = "local-observe"))]
                        driver::Local::Failed(Some(_)) => emit(Fact::Entries {
                            class: gesta_host::observe::EntryClass::Dead,
                            count: 1,
                        }),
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
