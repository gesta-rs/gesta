use gesta_core::{Address, Joiner, Json, ObjectKind, Plan, StreamId};
use gesta_host::{
    CompactionStatus, DeadLetter, HostError, LaneChange, ProjectionStatus, Resume, RunStatus,
    Touched, observe::Fact,
};

use super::refused;
use crate::{Native, now};

const MAX_TOUCH_IDS: usize = 100;

impl Native {
    /// Derive a stage-local opaque id without opening or allocating storage.
    pub fn id_of(&self, target: &Address) -> Result<String, HostError> {
        Ok(self.object_id(&self.address(target, None)?))
    }

    /// Upgrade and relist existing objects. Never reserve storage for an opaque id.
    pub async fn touch(&self, ids: &[String]) -> Result<Touched, HostError> {
        if ids.len() > MAX_TOUCH_IDS {
            return Err(refused(400, format!("too many object ids: at most {MAX_TOUCH_IDS}")));
        }
        if ids.iter().any(|id| {
            id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        }) {
            return Err(refused(400, "not an object id".into()));
        }
        let mut counts = Touched::default();
        for id in ids {
            let touched = match self.name_for_id(id)? {
                Some(name) => self.tx(&name, |db, object| object.touch(db, now()))?,
                None => false,
            };
            if touched {
                counts.touched += 1;
            } else {
                counts.missing += 1;
            }
            tokio::task::yield_now().await;
        }
        Ok(counts)
    }

    pub(super) fn check_projection(&self, name: &str) -> Result<(), HostError> {
        if self.model.projections().any(|known| known == name) {
            Ok(())
        } else {
            Err(HostError::UnknownObject(format!("projection {name}")))
        }
    }

    /// The most recent reports from a projection's source lanes.
    pub async fn projection_status(&self, name: &str) -> Result<ProjectionStatus, HostError> {
        self.check_projection(name)?;
        let target = self.address(&Address::projection(name), Some(ObjectKind::Projection))?;
        self.read_tx(&target, |db, object| object.projection_status(db))
    }

    /// Replay or skip the entry blocking a handler lane.
    pub async fn resume(
        &self,
        name: &str,
        stream: &StreamId,
        resume: Resume,
    ) -> Result<LaneChange, HostError> {
        self.check_projection(name)?;
        let source = self.source(stream)?;
        let lane = format!("sink:{name}");
        if !self.stage.allocated(&source)? {
            return Err(HostError::NotStopped { lane });
        }
        let change = self.tx(&source, |db, object| object.resume_lane(db, &lane, resume, now()))?;
        self.telemetry
            .isolate(|| self.telemetry.emit(Fact::transition(&self.model, &change, Some(resume))));
        Ok(change)
    }

    /// Messages this object gave up delivering, oldest first.
    pub async fn dead_letters(&self, target: &Address) -> Result<Vec<DeadLetter>, HostError> {
        self.read_tx(&self.address(target, None)?, |db, object| object.dead_letters(db))
    }

    /// Count messages waiting in this object's outbox.
    pub async fn pending(&self, target: &Address) -> Result<u64, HostError> {
        self.read_tx(&self.address(target, None)?, |db, object| object.pending(db))
    }

    /// Live database bytes charged to this object's storage budget.
    pub async fn storage(&self, target: &Address) -> Result<u64, HostError> {
        self.read_tx(&self.address(target, None)?, |db, _| Ok(db.database_size()?))
    }

    pub(super) fn compactable(&self, target: &Address) -> Result<String, HostError> {
        let name = self.address(target, Some(ObjectKind::Aggregate))?;
        if !self.model.can_compact(&target.name) {
            return Err(HostError::UnknownObject(format!("a compaction of {}", target.name)));
        }
        Ok(name)
    }

    /// The roll-up and removal progress of a compactable aggregate.
    pub async fn compaction_status(&self, target: &Address) -> Result<CompactionStatus, HostError> {
        self.read_tx(&self.compactable(target)?, |db, object| object.compaction_status(db))
    }

    fn run_address(&self, target: &str) -> Result<String, HostError> {
        let address =
            Address::run(target).ok_or_else(|| HostError::UnknownObject(target.into()))?;
        self.address(&address, Some(ObjectKind::Run))
    }

    fn backfill_plan(&self, target: &str) -> Result<Plan, HostError> {
        self.model.plan(target).ok_or_else(|| HostError::UnknownObject(target.into()))
    }

    fn begin_run(&self, target: &str, plan: &Plan) -> Result<RunStatus, HostError> {
        self.tx(&self.run_address(target)?, |db, object| {
            object.begin(db, plan, &Joiner::Admin, now())
        })
    }

    /// Begin a view or projection backfill, or rejoin a run already in progress.
    pub async fn backfill(&self, target: &str) -> Result<RunStatus, HostError> {
        self.begin_run(target, &self.backfill_plan(target)?)
    }

    /// Report the backfill without starting it.
    pub async fn backfill_status(&self, target: &str) -> Result<RunStatus, HostError> {
        self.backfill_plan(target)?;
        self.read_tx(&self.run_address(target)?, |db, object| object.run_status(db))
    }

    /// Begin a directory-wide rewrite. Reuse the same run id and input to rejoin it.
    pub async fn rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<RunStatus, HostError> {
        let target = gesta_core::rewrite_target(rewrite, run);
        let plan = self
            .model
            .rewrite_plan(rewrite, run, input)?
            .ok_or_else(|| HostError::UnknownObject(target.clone()))?;
        self.begin_run(&target, &plan)
    }

    fn rewrite_run_address(&self, rewrite: &str, run: &str) -> Result<String, HostError> {
        gesta_core::check_run(run)?;
        let target = gesta_core::rewrite_target(rewrite, run);
        if self.model.rewrite(rewrite).is_none() {
            return Err(HostError::UnknownObject(target));
        }
        self.run_address(&target)
    }

    /// Report the rewrite run without submitting its input again.
    pub async fn rewrite_run_status(
        &self,
        rewrite: &str,
        run: &str,
    ) -> Result<RunStatus, HostError> {
        let name = self.rewrite_run_address(rewrite, run)?;
        self.read_tx(&name, |db, object| object.run_status(db))
    }

    /// Stop applying a completed rewrite run to late directory listings.
    pub async fn close_rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
    ) -> Result<RunStatus, HostError> {
        gesta_core::check_name(rewrite).map_err(|_| HostError::InvalidRewriteName)?;
        let name = self.rewrite_run_address(rewrite, run)?;
        if !self.stage.allocated(&name)? {
            return Err(HostError::RunNotComplete);
        }
        self.tx(&name, |db, object| object.close_rewrite_run(db, now()))
    }
}
