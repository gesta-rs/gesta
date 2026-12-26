//! First-key registration and coordinator recovery. A shard or holder call must finish
//! outside the coordinator transaction, including calls to holders absent from the model.

use gesta_core::Millis;

use super::DRAIN_RETRY_MS;
use crate::{
    Applied, HostError, SqlConn,
    rotation::{self, Start, Status, Step},
    vault::Unlocked,
};

/// One key-creating operation. Ask for a fresh permission only after rollback, then rerun
/// the entire operation through [`crate::Object::with_registration`].
#[derive(Default)]
pub struct Sealing {
    registrations: u8,
}

impl Sealing {
    /// A visit may fence the first permission before its holder can use it. A second such
    /// race ends this request. A storage failure never authorizes replaying user code.
    pub fn retry(&mut self, error: HostError) -> Result<(), HostError> {
        if !matches!(error, HostError::RegistrationRequired) {
            return Err(error);
        }
        if self.registrations == 2 {
            return Err(HostError::VaultUnavailable(
                "the vault moved past the registration".into(),
            ));
        }
        self.registrations += 1;
        Ok(())
    }
}

/// Start or resume a pass, arming its first wake in the coordinator transaction.
pub fn start(
    db: &dyn SqlConn,
    start: &Start,
    vault: &Unlocked,
    now: Millis,
) -> Result<Applied<Status>, HostError> {
    let value = rotation::start(db, start, vault.roots())?;
    let alarm = (!value.complete).then_some(now);
    Ok(Applied { value, alarm })
}

/// The index partition to address, also checked by the receiving shard.
pub fn shard(step: &Step) -> u8 {
    let (Step::Advance { shard, .. } | Step::Page { shard, .. }) = step;
    *shard
}

/// Run one request in the addressed shard's transaction, never in a holder's database.
pub fn apply_shard(db: &dyn SqlConn, step: &Step) -> Result<Vec<String>, HostError> {
    match step {
        Step::Advance { .. } => {
            rotation::advance(db, step)?;
            Ok(Vec::new())
        }
        Step::Page { .. } => rotation::page(db, step),
    }
}

/// Maximum number of holder requests outstanding at once, independent of page size.
pub const FAN_OUT: usize = 6;
const STEPS_PER_ALARM: usize = 16;

/// An alarm's remaining coordinator budget. A zero time budget takes one explicit step.
pub struct Pass {
    started: Millis,
    budget: Millis,
    steps: usize,
}

impl Pass {
    pub fn new(started: Millis, budget: Millis) -> Self {
        Self { started, budget, steps: 0 }
    }

    /// Always reread the durable cursor, even when continuing in the same alarm.
    pub fn next(self, db: &dyn SqlConn) -> Result<Option<Rotation>, HostError> {
        Ok(rotation::next(db)?.map(|step| Rotation { pass: self, step }))
    }
}

/// One shard request and, for a page, all of its holder visits.
pub struct Rotation {
    pass: Pass,
    step: Step,
}

/// A failed effect is returned only after recording its failure and retry wake.
pub struct Progress<E> {
    pub result: Result<Status, E>,
    pub more: Option<Pass>,
}

impl Rotation {
    /// Revalidate the deployment's namespace before sending the alarm's first request.
    pub fn needs_origin(&self) -> bool {
        self.pass.steps == 0
    }

    pub fn request(&self, vault: &Unlocked) -> Result<&Step, HostError> {
        let (Step::Advance { target, .. } | Step::Page { target, .. }) = &self.step;
        if vault.roots().active_id() != target {
            return Err(HostError::RotationConflict);
        }
        Ok(&self.step)
    }

    /// Visit every id in the shard reply with this epoch and target before reporting success.
    pub fn visits(&self) -> Option<(u64, &str)> {
        match &self.step {
            Step::Advance { .. } => None,
            Step::Page { epoch, target, .. } => Some((*epoch, target)),
        }
    }

    /// Commit the whole page or leave its cursor untouched. Even a productive step keeps
    /// a recovery alarm while the next request is in flight.
    pub fn finish<E>(
        self,
        db: &dyn SqlConn,
        visits: Result<Vec<String>, E>,
        now: Millis,
    ) -> Result<Applied<Progress<E>>, HostError> {
        let retry = now.saturating_add(DRAIN_RETRY_MS);
        let ids = match visits {
            Ok(ids) => ids,
            Err(error) => {
                let status = rotation::fail(db, &self.step)?;
                let value = Progress { result: Err(error), more: None };
                return Ok(Applied { value, alarm: (!status.complete).then_some(retry) });
            }
        };
        let status = rotation::ack(db, &self.step, &ids)?;
        let mut pass = self.pass;
        pass.steps += 1;
        let handoff =
            pass.steps >= STEPS_PER_ALARM || now.saturating_sub(pass.started) >= pass.budget;
        let alarm = (!status.complete).then_some(if handoff { now } else { retry });
        let more = (!status.complete && !handoff).then_some(pass);
        Ok(Applied { value: Progress { result: Ok(status), more }, alarm })
    }
}
