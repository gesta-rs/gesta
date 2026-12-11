use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    rc::Rc,
    sync::Arc,
};

use crucible_core::{Millis, Model};
use crucible_host::{
    Applied, CommandRequest, DeliverRequest, DeliverResponse, HostError, Lane, LaneReport, Object,
};
use futures_util::future::join_all;
use serde::{Serialize, de::DeserializeOwned};
use worker::{
    Date, Env, Method, ObjectNamespace, Request, Response, State, console_error, js_sys,
    worker_sys::DurableObjectStorage,
};

use crate::{
    Config, ModelFn, load_model,
    models::install_panic_hook,
    protocol::{self, Pending, RecordRequest, call, error_response, json_response, status_of},
    sql::DoSql,
    tx::{set_alarm, transaction},
};

/// After a failed drain (storage error, not a delivery failure), try again this much later.
const DRAIN_RETRY_MS: Millis = 5_000;

/// The Durable Object side: one instance per object (aggregate instance, view key, policy key),
/// all of one class per model. Use it through [`crate::export_model!`].
///
/// The object learns its identity from `state.id().name()`, so it must be addressed by name
/// (`namespace.get_by_name`), which is what [`crate::Client`] does.
pub struct Host {
    state: State,
    env: Env,
    model: ModelFn,
    config: Config,
    object: RefCell<Option<Rc<Object>>>,
    draining: Cell<bool>,
    again: Cell<bool>,
}

// `panic = "unwind"` builds (`worker-build --panic-unwind`) require the exported class to be
// unwind-safe: a panic in one call must not leave state that later calls misread. `Host`'s
// interior mutability is safe across a panic:
// - `object` caches an `Object` (itself only a schema-ready flag), replaced under a short borrow,
//   and invalidated by `tx` when work fails, which a caught panic does;
// - `draining` is reset by `DrainLease`'s `Drop`, which runs while unwinding;
// - `again` is a hint, reset at the start of every lap.
impl std::panic::UnwindSafe for Host {}
impl std::panic::RefUnwindSafe for Host {}

/// Holds the per-object drain lease; releases it on drop, including while unwinding.
struct DrainLease<'a>(&'a Cell<bool>);

impl Drop for DrainLease<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

/// Why a request to an object failed, before it becomes an error response.
enum Failure {
    Host(HostError),
    BadRequest(String),
    NotFound(String),
    Internal(String),
}

impl From<HostError> for Failure {
    fn from(error: HostError) -> Self {
        Failure::Host(error)
    }
}

impl Failure {
    fn respond(&self) -> worker::Result<Response> {
        match self {
            Failure::Host(error) => {
                error_response(status_of(error), &error.to_string(), error.retryable())
            }
            Failure::BadRequest(error) => error_response(400, error, false),
            Failure::NotFound(error) => error_response(404, error, false),
            Failure::Internal(error) => error_response(500, error, false),
        }
    }

    /// As a host error, for per-message outcomes. Non-host failures here are platform hiccups
    /// (no storage handle), so they are reported as retryable storage errors.
    fn into_host(self) -> HostError {
        match self {
            Failure::Host(error) => error,
            other => HostError::Sql(crucible_host::SqlError(other.describe())),
        }
    }

    fn describe(&self) -> String {
        match self {
            Failure::Host(error) => error.to_string(),
            Failure::BadRequest(e) | Failure::NotFound(e) | Failure::Internal(e) => e.clone(),
        }
    }
}

fn now() -> Millis {
    Date::now().as_millis()
}

/// True with probability `p` (chaos testing).
fn roll(p: f64) -> bool {
    p > 0.0 && js_sys::Math::random() < p
}

async fn body<T: DeserializeOwned>(req: &mut Request) -> Result<T, Failure> {
    let text = req.text().await.map_err(|e| Failure::BadRequest(e.to_string()))?;
    serde_json::from_str(&text).map_err(|e| Failure::BadRequest(format!("bad request body: {e}")))
}

fn ok(value: &impl Serialize) -> Result<Response, Failure> {
    json_response(value, 200).map_err(|e| Failure::Internal(e.to_string()))
}

impl Host {
    pub fn new(state: State, env: Env, model: ModelFn) -> Self {
        install_panic_hook();
        let config = Config::from_env(&env);
        Self {
            state,
            env,
            model,
            config,
            object: RefCell::new(None),
            draining: Cell::new(false),
            again: Cell::new(false),
        }
    }

    pub async fn fetch(&self, mut req: Request) -> worker::Result<Response> {
        match self.dispatch(&mut req).await {
            Ok(response) => Ok(response),
            Err(failure) => failure.respond(),
        }
    }

    /// Drain the outbox: deliver due lanes, record the outcome, repeat while it makes progress.
    /// Never fails: a failed drain re-arms the alarm and logs.
    pub async fn alarm(&self) -> worker::Result<Response> {
        // One drain at a time per object. If another alarm arrives meanwhile, the running drain
        // takes another lap instead of the two planning the same rows.
        if self.draining.replace(true) {
            self.again.set(true);
            return Response::ok("already draining");
        }
        let outcome = {
            let _lease = DrainLease(&self.draining);
            self.drain().await
        };
        if let Err(failure) = outcome {
            console_error!("{}: drain failed: {}", self.label(), failure.describe());
            if let Err(error) = self
                .raw_storage()
                .and_then(|raw| set_alarm(&raw, now() + DRAIN_RETRY_MS).map_err(Failure::Host))
            {
                console_error!("{}: cannot re-arm the alarm: {}", self.label(), error.describe());
            }
        }
        Response::ok("drained")
    }

    // -----------------------------------------------------------------------------------------

    async fn dispatch(&self, req: &mut Request) -> Result<Response, Failure> {
        let url = req.url().map_err(|e| Failure::BadRequest(e.to_string()))?;
        let query: HashMap<String, String> = url.query_pairs().into_owned().collect();
        let now = now();
        match (req.method(), url.path()) {
            (Method::Post, protocol::COMMAND) => {
                let request: CommandRequest = body(req).await?;
                ok(&self.tx(move |db, object| object.handle(db, &request, now))?)
            }
            (Method::Post, protocol::RECORD) => {
                let request: RecordRequest = body(req).await?;
                ok(&self
                    .tx(move |db, object| object.record(db, &request.events, &request.meta, now))?)
            }
            (Method::Post, protocol::DELIVER) => {
                let request: DeliverRequest = body(req).await?;
                // An unknown or misaddressed object fails the whole delivery, not item by item.
                self.object()?;
                // One transaction per message, in order, stopping at the first failure.
                let response = DeliverResponse::collect(&request.items, |message| {
                    let message = message.clone();
                    self.tx(move |db, object| object.receive(db, &message, now))
                        .map_err(Failure::into_host)
                });
                ok(&response)
            }
            (Method::Get, protocol::READ) => {
                ok(&self.tx(|db, object| object.read(db).map(Applied::new))?)
            }
            (Method::Get, protocol::EVENTS) => {
                let number = |name: &str, default: u64| {
                    query.get(name).map_or(Ok(default), |v| {
                        v.parse().map_err(|_| Failure::BadRequest(format!("bad {name}: {v}")))
                    })
                };
                let after = number("after", 0)?;
                let limit = usize::try_from(number("limit", 1_000)?).unwrap_or(usize::MAX);
                ok(&self.tx(move |db, object| object.events(db, after, limit).map(Applied::new))?)
            }
            (Method::Get, protocol::DEAD) => {
                ok(&self.tx(|db, object| object.dead_letters(db).map(Applied::new))?)
            }
            (Method::Get, protocol::PENDING) => ok(&self.tx(|db, object| {
                object.pending(db).map(|pending| Applied::new(Pending { pending }))
            })?),
            (method, path) => Err(Failure::NotFound(format!("no route {method:?} {path}"))),
        }
    }

    async fn drain(&self) -> Result<(), Failure> {
        let started = now();
        let budget = u64::try_from(self.config.drain_budget.as_millis()).unwrap_or(u64::MAX);
        let from = self.object()?.name().to_string();
        let namespace = self.namespace()?;
        loop {
            self.again.set(false);
            let planned_at = now();
            let plan = self.tx(move |db, object| object.plan_drain(db, planned_at))?;
            let deliveries = plan.lanes.iter().map(|lane| self.deliver(&namespace, &from, lane));
            let reports: Vec<LaneReport> = join_all(deliveries).await;
            let finished = now();
            // Always completed, even for an empty plan: it re-arms the alarm for backed-off rows.
            let summary =
                self.tx(move |db, object| object.complete_drain(db, &reports, finished))?;
            for dead in &summary.dead {
                console_error!(
                    "{from}: dead-lettered a message to {} after {} attempts: {}",
                    dead.target,
                    dead.attempts,
                    dead.error
                );
            }
            let more = summary.remaining > 0 && summary.retrying == 0 && summary.delivered > 0;
            let in_budget = finished.saturating_sub(started) < budget;
            if !(self.again.get() || more && in_budget) {
                return Ok(());
            }
        }
    }

    /// Deliver one lane to its target in one call; the target applies the items in order.
    async fn deliver(&self, namespace: &ObjectNamespace, from: &str, lane: &Lane) -> LaneReport {
        let faults = self.config.faults;
        if roll(faults.fail_delivery) {
            return LaneReport::failed(lane, "injected fault: delivery failed", true);
        }
        let stub = match namespace.get_by_name(&lane.target) {
            Ok(stub) => stub,
            Err(error) => return LaneReport::failed(lane, error.to_string(), true),
        };
        let request = DeliverRequest { from: from.to_string(), items: lane.items.clone() };
        let timeout = self.config.call_timeout;
        match call::<_, DeliverResponse>(
            &stub,
            Method::Post,
            protocol::DELIVER,
            Some(&request),
            timeout,
        )
        .await
        {
            Ok(_) if roll(faults.lose_ack) => {
                LaneReport::failed(lane, "injected fault: acknowledgement lost", true)
            }
            Ok(response) => LaneReport::from_outcomes(lane, &response.outcomes),
            Err(error) => LaneReport::failed(lane, error.to_string(), error.retryable()),
        }
    }

    /// Run `work` in one storage transaction (see [`transaction`]).
    fn tx<T: 'static>(
        &self,
        work: impl FnOnce(&DoSql, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, Failure> {
        let object = self.object()?;
        let db = DoSql::new(self.state.storage().sql());
        let storage = self.raw_storage()?;
        let alarms = self.raw_storage()?;
        let inner = object.clone();
        let result = transaction(&storage, alarms, move || work(&db, &inner));
        if result.is_err() {
            // Rolled back: cached schema state may be stale.
            object.invalidate();
        }
        Ok(result?)
    }

    fn object(&self) -> Result<Rc<Object>, Failure> {
        if let Some(object) = self.object.borrow().as_ref() {
            return Ok(object.clone());
        }
        let name = self.state.id().name().ok_or_else(|| {
            Failure::BadRequest("objects must be addressed by name (get_by_name)".into())
        })?;
        let object =
            Rc::new(Object::from_name(self.model()?, &name)?.with_limits(self.config.limits));
        *self.object.borrow_mut() = Some(object.clone());
        Ok(object)
    }

    fn model(&self) -> Result<Arc<Model>, Failure> {
        load_model(self.model).map_err(Failure::Internal)
    }

    fn namespace(&self) -> Result<ObjectNamespace, Failure> {
        let model = self.model()?;
        self.env
            .durable_object(model.binding())
            .map_err(|e| Failure::Internal(format!("binding {}: {e}", model.binding())))
    }

    /// An owned handle on the raw JS storage object (the worker-sys type is not `Clone`).
    fn raw_storage(&self) -> Result<DurableObjectStorage, Failure> {
        self.state.as_raw().storage().map_err(|e| Failure::Internal(crate::tx::js_message(&e)))
    }

    fn label(&self) -> String {
        self.state.id().name().unwrap_or_else(|| self.state.id().to_string())
    }
}
