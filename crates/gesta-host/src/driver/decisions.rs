//! Resume a primary's held plan or a participant's intent. The alarm runs the same
//! transitions that the explorer schedules one at a time.

use gesta_core::Millis;

use super::continuation::Continuation;
use crate::{
    Applied, DecisionCalls, DecisionJobs, DecisionPlan, HostError, Object, PrepareAnswer, SqlConn,
    Verdict, decision,
};

pub const DECIDE: &str = "decide";
pub const ASK: &str = "ask";

/// The local transactions and addressed calls of a recovery pass. The adapter can interrupt
/// a local step through `Error`. A lost remote answer leaves the local writer alive.
#[allow(async_fn_in_trait)]
pub trait Recovery {
    type Error;

    /// A held primary attempt was found. Idle probes and participant inquiries do not count.
    fn resumed(&mut self) {}

    /// One planning transaction, with the current scheduling time. It re-arms the job
    /// before the driver can make a call.
    fn plan<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn SqlConn, &Object, Millis) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, Self::Error>;

    /// Use the request's prepare, commit and abort operations for this attempt.
    fn calls<'a>(&'a mut self, plan: &'a DecisionPlan) -> impl DecisionCalls + 'a;

    /// Report a failed finish. `aborted` means a commit refusal was followed by a
    /// successful abort. Otherwise the re-armed job will check storage on its next turn.
    fn failed(&mut self, tx: &str, error: HostError, aborted: bool) -> Result<(), Self::Error>;

    /// Ask the primary. No reply means leave the intent for its next wake.
    async fn verdict(&mut self, primary: &str, tx: &str) -> Result<Option<Verdict>, Self::Error>;

    /// Apply the verdict against the current intent, tracing any events under `tx`.
    fn answer(&mut self, tx: String, verdict: Verdict) -> Result<(), Self::Error>;
}

/// Begin preparing a newly held or recovered plan. A primary alone is ready to commit.
pub fn held(plan: DecisionPlan) -> Continuation {
    if plan.parts.len() <= 1 {
        Continuation::DecideFinish(plan, true)
    } else {
        Continuation::DecidePrepare(plan, 0)
    }
}

/// Advance by one scheduling boundary. A known refusal at the commit point is rolled
/// back and aborted in the same turn, in separate transactions.
pub async fn step<R: Recovery>(
    recovery: &mut R,
    job: &str,
    next: Option<Continuation>,
) -> Result<Option<Continuation>, R::Error> {
    use Continuation::{AskAnswer, AskPrimary, DecideFinish, DecidePrepare};

    Ok(match next {
        None if job == DECIDE => recovery.plan(|db, o, now| o.held_attempt(db, now))?.map(|plan| {
            recovery.resumed();
            held(plan)
        }),
        None if job == ASK => recovery
            .plan(|db, o, now| o.plan_ask(db, now))?
            .map(|(primary, tx)| AskPrimary { primary, tx }),
        Some(DecidePrepare(plan, index)) => {
            let prepared = match plan.prepares().nth(index) {
                Some(prepare) => {
                    let calls = recovery.calls(&plan);
                    match calls.prepare(&prepare).await {
                        Ok(PrepareAnswer::Prepared) => true,
                        Ok(PrepareAnswer::Conflict { .. } | PrepareAnswer::Held) => {
                            calls.prepare_conflict();
                            false
                        }
                        Err(_) => false,
                    }
                }
                None => false,
            };
            if prepared && index + 2 < plan.parts.len() {
                Some(DecidePrepare(plan, index + 1))
            } else {
                Some(DecideFinish(plan, prepared))
            }
        }
        Some(DecideFinish(plan, prepared)) => {
            let result =
                decision::finish_prepared(&plan.tx, prepared, &recovery.calls(&plan)).await;
            match result {
                Ok(None) => {}
                Ok(Some(error)) => recovery.failed(&plan.tx, error, true)?,
                Err(error) => recovery.failed(&plan.tx, error, false)?,
            }
            None
        }
        Some(AskPrimary { primary, tx }) => {
            recovery.verdict(&primary, &tx).await?.map(|verdict| AskAnswer { tx, verdict })
        }
        Some(AskAnswer { tx, verdict }) => {
            recovery.answer(tx, verdict)?;
            None
        }
        other => other,
    })
}

/// Finish due primary work before asking about an intent. The due check itself is not a
/// recovery step: an idle object makes no call and has no interruption point.
pub async fn run<R: Recovery>(recovery: &mut R, due: DecisionJobs) -> Result<(), R::Error> {
    for (job, enabled) in [(DECIDE, due.decide), (ASK, due.ask)] {
        if enabled {
            let mut next = None;
            loop {
                next = step(recovery, job, next).await?;
                if next.is_none() {
                    break;
                }
            }
        }
    }
    Ok(())
}
