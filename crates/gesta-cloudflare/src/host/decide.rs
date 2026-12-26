//! Decisions on Durable Objects: the shared driver ([`gesta_host::decision::drive`]) over
//! calls between objects. It runs in the primary's fetch handler (a client's `/decide`, a
//! policy's or saga's delivered decision) or its alarm (the `decide` and `ask` jobs), always
//! between transactions: each step is one transaction here or one call to another object.

use std::{rc::Rc, time::Duration};

use gesta_core::{Json, Millis, SendMeta};
use gesta_host::{
    Applied, CommandResponse, DecideRequest, DecisionCalls, DecisionPlan, Finished, Hold,
    HostError, InstanceRead, Note, Object, Prepare, PrepareAnswer, ReadAnswer, SealKeys, Sender,
    SqlConn, Verdict, decision, driver::decisions,
};
use serde::{Serialize, de::DeserializeOwned};
use worker::{Delay, Method, console_error, js_sys};

use super::{Failure, Host, now};
use crate::protocol::{self, CallError, OutcomeRequest, call};

/// A request's calls: the primary's own steps as transactions here, each participant's as a
/// call to its object, with the object-to-object timeout.
struct Calls<'a> {
    host: &'a Host,
    /// A client's keys, fetched before the first transaction; `None` for the model's own
    /// decisions, which carry boxes only.
    keys: Option<Rc<SealKeys>>,
}

/// Another object's answer as a host error. No answer, or one that does not decode, is
/// `Unreachable`: the attempt aborts and tries again. An error it answered is passed on as it
/// answered it, with its status and wait.
fn remote(object: &str, error: CallError) -> HostError {
    match error {
        CallError::Status { status, error, retryable, defer } => {
            HostError::Answered { object: object.into(), status, error, retryable, defer }
        }
        other => HostError::Unreachable { object: object.into(), error: other.to_string() },
    }
}

impl Calls<'_> {
    async fn call<B: Serialize, R: DeserializeOwned>(
        &self,
        object: &str,
        path: &str,
        body: Option<&B>,
    ) -> Result<R, HostError> {
        let unreachable = |error: String| HostError::Unreachable { object: object.into(), error };
        let namespace = self.host.namespace().map_err(|failure| unreachable(failure.describe()))?;
        let stub = namespace.get_by_name(object).map_err(|error| unreachable(error.to_string()))?;
        call(&stub, Method::Post, path, body, self.host.config.call_timeout)
            .await
            .map_err(|error| remote(object, error))
    }
}

impl DecisionCalls for Calls<'_> {
    async fn read(&self, object: &str) -> Result<ReadAnswer, HostError> {
        self.call::<(), _>(object, protocol::DECISION_READ, None).await
    }

    async fn hold(
        &self,
        request: &DecideRequest,
        reads: Option<&[InstanceRead]>,
    ) -> Result<Hold, HostError> {
        let (request, reads) = (request.clone(), reads.map(<[InstanceRead]>::to_vec));
        let (keys, at) = (self.keys.clone(), now());
        self.host
            .tx(move |db, object| {
                let from = match &keys {
                    Some(keys) => Sender::Client(keys),
                    None => Sender::Model,
                };
                object.hold_decision(db, &request, reads.as_deref(), from, at)
            })
            .map_err(Failure::into_host)
    }

    async fn prepare(&self, prepare: &Prepare) -> Result<PrepareAnswer, HostError> {
        self.call(&prepare.part.object, protocol::PREPARE, Some(prepare)).await
    }

    async fn commit(&self, tx: &str) -> Result<Finished, HostError> {
        let (tx, at) = (tx.to_string(), now());
        self.host
            .tx(move |db, object| object.commit_decision(db, &tx, at))
            .map_err(Failure::into_host)
    }

    async fn abort(&self, tx: &str) -> Result<(), HostError> {
        let (tx, at) = (tx.to_string(), now());
        self.host
            .tx(move |db, object| object.abort_decision(db, &tx, at))
            .map_err(Failure::into_host)
    }

    async fn pause(&self, attempt: u32) {
        // Between half and one and a half times the backoff, so contenders drift apart.
        let spread = 0.5 + js_sys::Math::random();
        let wait = (decision::backoff(attempt) as f64 * spread) as u64;
        Delay::from(Duration::from_millis(wait)).await;
    }
}

impl decisions::Recovery for Calls<'_> {
    type Error = Failure;

    fn plan<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn SqlConn, &Object, Millis) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, Failure> {
        let at = now();
        self.host.tx(move |db, object| work(db, object, at))
    }

    fn calls<'a>(&'a mut self, _: &'a DecisionPlan) -> impl DecisionCalls + 'a {
        Calls { host: self.host, keys: None }
    }

    fn failed(&mut self, tx: &str, error: HostError, _: bool) -> Result<(), Failure> {
        console_error!("{}: decision {tx} not finished yet: {error}", self.host.label());
        Ok(())
    }

    async fn verdict(&mut self, primary: &str, tx: &str) -> Result<Option<Verdict>, Failure> {
        let asked = OutcomeRequest { tx: tx.into() };
        match self.call(primary, protocol::OUTCOME, Some(&asked)).await {
            Ok(verdict) => Ok(Some(verdict)),
            Err(error) => {
                console_error!(
                    "{}: {primary} did not say what became of {tx}, asking again later: {error}",
                    self.host.label()
                );
                Ok(None)
            }
        }
    }

    fn answer(&mut self, tx: String, verdict: Verdict) -> Result<(), Failure> {
        let at = now();
        self.host.tx(move |db, object| object.answer_ask(db, &tx, verdict, at))
    }
}

impl Host {
    /// A client's decision (`/decide`), here at its primary: the named subjects' keys fetched
    /// first, as for a command, then every attempt driven.
    pub(super) async fn decide(&self, request: DecideRequest) -> Result<CommandResponse, Failure> {
        let model = self.model()?;
        let limits = self.config.limits;
        let at = self.object()?.name().to_string();
        decision::participants_at(&model, &limits, &request, &at)?;
        let (keys, _) = self.fetch_keys(&request.payload).await?;
        let calls = Calls { host: self, keys: Some(Rc::new(keys)) };
        Ok(decision::drive(&model, &limits, &request, &calls).await?)
    }

    /// A policy's or saga's decision, delivered here, its primary ([`gesta_core::Message::Decide`]):
    /// driven as a client's is, and answered as a delivery. `Pending` or `Held` defers the
    /// sender's lane without counting an attempt; its retry finds the receipt.
    pub(super) async fn deliver_decide(
        &self,
        decision: &str,
        payload: &Json,
        meta: &SendMeta,
    ) -> Result<Note, HostError> {
        let request = DecideRequest {
            decision: decision.into(),
            payload: payload.clone(),
            meta: meta.clone(),
        };
        let model = self.model().map_err(Failure::into_host)?;
        let limits = self.config.limits;
        let at = self.object().map_err(Failure::into_host)?.name().to_string();
        decision::participants_at(&model, &limits, &request, &at)?;
        let calls = Calls { host: self, keys: None };
        let response = decision::drive(&model, &limits, &request, &calls).await;
        decision::note(&model, &request, response)
    }

    /// The due check and each local recovery step run in separate transactions.
    pub(super) async fn decision_jobs(&self) -> Result<(), Failure> {
        let at = now();
        let due = self.tx(move |db, object| object.decision_jobs(db, at))?;
        decisions::run(&mut Calls { host: self, keys: None }, due).await
    }
}
