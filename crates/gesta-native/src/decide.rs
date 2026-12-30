//! A decision holds rows, never a database connection, between calls. A dropped request
//! leaves the same held plan and participant intents that the alarm driver resumes.

use std::{panic::AssertUnwindSafe, time::Duration};

use futures_util::FutureExt;
use gesta_core::{Json, Millis, SendMeta};
use gesta_host::{
    Applied, CommandResponse, DecideRequest, DecisionCalls, DecisionPlan, Finished, Hold,
    HostError, InstanceRead, Note, Object, Prepare, PrepareAnswer, ReadAnswer, Sender, SqlConn,
    Verdict, decision,
    driver::{Store, decisions},
    observe::Fact,
    panic_message,
};

use crate::{Native, Pass, barrier, now};

struct Calls<'a> {
    host: &'a Native,
    primary: &'a str,
    command_id: &'a str,
    sender: Sender<'a>,
}

// The driver aborts a refused commit. A lost commit answer must never take that branch.
fn primary_error(command_id: &str, error: HostError) -> HostError {
    match error {
        HostError::Unreachable { .. } => HostError::Pending { command_id: command_id.into() },
        other => other,
    }
}

impl DecisionCalls for Calls<'_> {
    fn attempts(&self, count: u32) {
        self.host.telemetry.emit(Fact::Attempts { recovery: false, count });
    }

    fn prepare_conflict(&self) {
        self.host.telemetry.emit(Fact::PrepareConflict);
    }

    async fn read(&self, name: &str) -> Result<ReadAnswer, HostError> {
        tokio::task::yield_now().await;
        self.host.read_tx(name, |db, object| Ok(object.decision_read(db, now())?.value))
    }

    async fn hold(
        &self,
        request: &DecideRequest,
        reads: Option<&[InstanceRead]>,
    ) -> Result<Hold, HostError> {
        self.host
            .tx(self.primary, |db, object| {
                object.hold_decision(db, request, reads, self.sender, now())
            })
            .map_err(|error| primary_error(self.command_id, error))
    }

    async fn prepare(&self, prepare: &Prepare) -> Result<PrepareAnswer, HostError> {
        let work = async {
            tokio::task::yield_now().await;
            self.host
                .tx(&prepare.part.object, |db, object| object.prepare_decision(db, prepare, now()))
        };
        #[cfg(feature = "telemetry")]
        let answer = {
            use gesta_host::observe::Outcome;
            let span = self.host.telemetry.activity("gesta.decision.prepare");
            let result = span.during(work).await;
            span.outcome(match &result {
                Ok(PrepareAnswer::Prepared) => Outcome::Succeeded,
                Ok(_) => Outcome::Conflict,
                Err(error) => Outcome::error(error),
            });
            result?
        };
        #[cfg(not(feature = "telemetry"))]
        let answer = work.await?;
        if answer == PrepareAnswer::Prepared {
            barrier("participant-prepared");
        }
        Ok(answer)
    }

    async fn commit(&self, tx: &str) -> Result<Finished, HostError> {
        let result = self
            .host
            .tx(self.primary, |db, object| object.commit_decision(db, tx, now()))
            .map_err(|error| primary_error(self.command_id, error))?;
        if matches!(result, Finished::Committed(_)) {
            barrier("primary-committed");
        }
        Ok(result)
    }

    async fn abort(&self, tx: &str) -> Result<(), HostError> {
        self.host
            .tx(self.primary, |db, object| object.abort_decision(db, tx, now()))
            .map_err(|error| primary_error(self.command_id, error))
    }

    async fn pause(&self, attempt: u32) {
        let delay = decision::backoff(attempt);
        let jittered = getrandom::u64().map_or(delay, |r| delay / 2 + r % delay);
        tokio::time::sleep(Duration::from_millis(jittered)).await;
    }
}

impl Native {
    pub(crate) async fn decide(
        &self,
        request: &DecideRequest,
    ) -> Result<CommandResponse, HostError> {
        let request = self.tokens.decision(self.model.name(), request)?;
        let response = self.drive_decision(&request, None).await?;
        self.tokens.sign_response(self.model.name(), response)
    }

    pub(crate) async fn deliver_decide(
        &self,
        target: &str,
        decision: &str,
        payload: &Json,
        meta: &SendMeta,
    ) -> Result<Note, HostError> {
        let request = DecideRequest {
            decision: decision.into(),
            payload: payload.clone(),
            meta: meta.clone(),
        };
        let response = self.drive_decision(&request, Some(target)).await;
        decision::note(&self.model, &request, response)
    }

    // `involves` runs domain code outside storage, both when routing and inside `drive`.
    async fn drive_decision(
        &self,
        request: &DecideRequest,
        delivered_to: Option<&str>,
    ) -> Result<CommandResponse, HostError> {
        AssertUnwindSafe(async {
            let name;
            let keys;
            let (primary, sender) = match delivered_to {
                Some(at) => {
                    decision::participants_at(&self.model, &self.limits, request, at)?;
                    (at, Sender::Model)
                }
                None => {
                    name = decision::involved(&self.model, &self.limits, request)?
                        .into_iter()
                        .next()
                        .ok_or_else(|| HostError::UnknownObject(String::new()))?;
                    let plan = self.object(&name)?.plan(&request.payload)?;
                    let subjects: Vec<_> = plan.named().map(str::to_owned).collect();
                    keys = self.seal_keys(&subjects)?;
                    (name.as_str(), Sender::Client(&keys))
                }
            };
            let calls = Calls { host: self, primary, command_id: &request.meta.command_id, sender };
            decision::drive(&self.model, &self.limits, request, &calls).await
        })
        .catch_unwind()
        .await
        .map_err(|panic| HostError::Panicked(panic_message(&*panic)))?
    }
}

impl decisions::Recovery for Pass {
    type Error = HostError;

    fn resumed(&mut self) {
        self.host.telemetry.emit(Fact::Attempts { recovery: true, count: 1 });
    }

    fn plan<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn SqlConn, &Object, Millis) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, HostError> {
        self.transaction(move |db, object| work(db, object, now()))
    }

    fn calls<'a>(&'a mut self, plan: &'a DecisionPlan) -> impl DecisionCalls + 'a {
        Calls {
            host: &self.host,
            primary: &self.name,
            command_id: &plan.meta.command_id,
            sender: Sender::Model,
        }
    }

    fn failed(&mut self, _: &str, error: HostError, aborted: bool) -> Result<(), HostError> {
        // A known refusal followed by a successful abort already scheduled the verdicts.
        if aborted { Ok(()) } else { Err(error) }
    }

    async fn verdict(&mut self, primary: &str, tx: &str) -> Result<Option<Verdict>, HostError> {
        tokio::task::yield_now().await;
        match self.host.read_tx(primary, |db, object| object.decision_outcome(db, tx)) {
            Ok(verdict) => Ok(Some(verdict)),
            // plan_ask already committed the next deadline. Never infer an abort from silence.
            Err(HostError::Unreachable { .. } | HostError::Answered { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn answer(&mut self, tx: String, verdict: Verdict) -> Result<(), HostError> {
        self.transaction(move |db, object| object.answer_ask(db, &tx, verdict, now()))
    }
}

impl Pass {
    pub(crate) async fn recover_decisions(&mut self) -> Result<(), HostError> {
        let due = self.transaction(|db, object| object.decision_jobs(db, now()))?;
        if !due.decide && !due.ask {
            return Ok(());
        }
        let Some(start) = self.host.telemetry.start() else {
            return decisions::run(self, due).await;
        };
        use gesta_host::observe::{Outcome, Scope};
        let host = self.host.clone();
        #[cfg(feature = "telemetry")]
        let span = host.telemetry.activity(gesta_host::driver::Job::Decisions.span());
        let scope = Scope::begin(|outcome| {
            #[cfg(feature = "telemetry")]
            span.outcome(outcome);
            host.telemetry.emit(Fact::Progress {
                job: gesta_host::driver::Job::Decisions,
                outcome,
                elapsed: start.elapsed(),
                items: None,
            });
        });
        let work = decisions::run(self, due);
        #[cfg(feature = "telemetry")]
        let work = span.during(work);
        let result = work.await;
        scope.finish(result.as_ref().err().map_or(Outcome::Succeeded, Outcome::error));
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lost_commit_requires_receipt_lookup_but_known_refusal_allows_abort() {
        let lost = HostError::Unreachable { object: "primary".into(), error: "commit".into() };
        let pending = primary_error("move-7", lost);
        assert_eq!(pending, HostError::Pending { command_id: "move-7".into() });
        let full = HostError::StorageFull { size: 20, budget: 19 };
        assert_eq!(primary_error("move-7", full.clone()), full);
    }
}
