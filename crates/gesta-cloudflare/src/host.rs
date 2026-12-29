use std::{
    cell::{Cell, OnceCell, RefCell},
    collections::HashMap,
    pin::pin,
    rc::Rc,
    sync::Arc,
    time::Duration,
};

use futures_util::future::{join_all, select};
use gesta_core::{Address, Dialect, Joiner, Json, Message, Millis, Model, Plan, Target};
use gesta_host::{
    Applied, Archive, CommandRequest, DecideRequest, DeliverItem, DeliverRequest, DeliverResponse,
    HistoryPage, HostError, ItemOutcome, KeyAnswer, Lane, LaneReport, LocalStep, Object, Prepare,
    Projected, PullAnswer, PullRequest, PullStep, ReadAfter, RemovedPage, Resume, RewriteRequest,
    RewriteResponse, RewriteStep, SealKeys, SegmentRef, Token,
    compaction::{self, KeepError},
    follow::{Followers, Report, Standing},
    handlers::{self, Handlers},
    projections::Schema,
    vault::{KEY_CACHE_CAPACITY, KeyCache, Unlocked},
};
use serde::{Serialize, de::DeserializeOwned};
use worker::{
    Date, Delay, Env, Method, ObjectNamespace, Request, Response, State, js_sys,
    worker_sys::DurableObjectStorage,
};

use crate::{
    Config, HandlersFn, ModelFn,
    archive::R2Archive,
    config::MAX_READ_WAIT,
    console::{self, emit},
    d1, load_model,
    models::{install_panic_hook, load_handlers},
    protocol::{
        self, CallError, OutcomeRequest, Pending, RecordRequest, RevealBoxes, Storage, TouchAnswer,
        call, error_response, json_response,
    },
    queues,
    rows::{On, RowCount, row_line},
    sql::DoSql,
    tx::{set_alarm, transaction},
    vault,
    waiters::Deliveries,
};

#[cfg(feature = "local-observe")]
use crate::observe::elapsed;
use gesta_host::observe::{AlarmPhase, Fact, Warning};
#[cfg(feature = "local-observe")]
use gesta_host::observe::{Lane as ObservedLane, Operation, Outcome, Scope, Transaction};

mod alarm;
mod decide;
mod follow;
mod rotate;
mod watch;

use gesta_host::driver::{self, Committed};
/// The error of a watch asked for without `Upgrade: websocket` (426).
const UPGRADE_REQUIRED: &str = "a watch needs a websocket upgrade (Upgrade: websocket)";

/// The Durable Object side: one instance per object (aggregate instance, view key, policy key),
/// all of one class per model. Use it through [`crate::export_model!`].
///
/// The object learns its identity from `state.id().name()`, so it is addressed by name
/// (`namespace.get_by_name`), which is what [`crate::Client`] does. [`crate::Client::touch`]
/// and vault maintenance reach objects by id and read their stored identity. A touch or a vault
/// probe of a missing object leaves it empty. A rotation visit fences even an unused registration.
pub struct Host {
    state: State,
    env: Env,
    model: ModelFn,
    /// Builds the Worker's handlers (`export_model!`'s `handlers =`), if it has any.
    handlers: Option<HandlersFn>,
    config: Config,
    object: RefCell<Option<Rc<Object>>>,
    /// The model's vault once its roots loaded ([`crate::vault::load`]).
    vault: OnceCell<Option<Rc<Unlocked>>>,
    /// Only a holder-index shard uses this. The coordinator's original root id never changes.
    origin: OnceCell<Rc<str>>,
    /// Named subjects' keys fetched for sealing, for `GESTA_KEY_CACHE_MS`.
    keys: RefCell<KeyCache>,
    draining: Cell<bool>,
    again: Cell<bool>,
    deliveries: Deliveries,
    /// The object's followers and what each was told, once read from its tables.
    followers: RefCell<Option<Followers>>,
    /// Counts ended sends, and wakes the calls waiting for one.
    told: Deliveries,
    /// At a relay: the key's standing, held only here.
    held: RefCell<Option<Standing>>,
    /// At a relay: the watches being opened.
    opening: Cell<u64>,
    /// The earliest deadline among the object's sockets (`Some(None)`: no sockets), or `None`
    /// until read from their attachments. No alarm is set later than it.
    floor: Cell<Option<Option<Millis>>>,
    /// The alarm this instance set last (`Some(None)`: none pending), or `None` if unknown.
    armed: Cell<Option<Option<Millis>>>,
    /// Rows and alarms since the last call ended, for the row log ([`crate::rows`]).
    rows: Rc<RowCount>,
    /// True until the instance's first call ends.
    fresh: Cell<bool>,
}

// `panic = "unwind"` builds (`worker-build --panic-unwind`) require the exported class to be
// unwind-safe: a panic in one call must not leave state that later calls misread. `Host`'s
// interior mutability is safe across a panic:
// - `object` caches an `Object` (itself only a schema-ready flag), replaced under a short borrow,
//   and invalidated by `tx` when work fails, which a caught panic does;
// - `vault` is set once, whole; `keys` is a cache, changed under short borrows;
// - `draining` is reset by `DrainLease`'s `Drop`, which runs while unwinding;
// - `again` is a hint, reset at the start of every lap;
// - `deliveries` and `told` only count and wake: a stale count or waker costs a spurious
//   re-check;
// - `followers` and `held` change under short borrows, each replaced whole or by a call that
//   does not panic; a send whose end was lost is taken for lost after twice its timeout;
// - `opening` is counted down by a guard's `Drop`, which runs while unwinding;
// - `floor` and `armed` are hints: a stale one costs an early alarm or one more `setAlarm`;
// - `rows` and `fresh` only count: a panic misattributes at most one call's rows.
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
    /// Another object of the class did not answer, or refused: answered as it was.
    Call(CallError),
    /// A watch asked for without `Upgrade: websocket`.
    UpgradeRequired,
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
                let response = error_response(
                    error.status(),
                    &error.to_string(),
                    error.retryable(),
                    error.defer(),
                )?;
                #[cfg(feature = "local-observe")]
                if let Some(class) = match error {
                    HostError::Pending { .. } => Some("pending"),
                    HostError::Contended { .. } => Some("conflict"),
                    _ => None,
                } {
                    let _ = response.headers().set(protocol::DECISION_HEADER, class);
                }
                Ok(response)
            }
            Failure::BadRequest(error) => error_response(400, error, false, None),
            Failure::NotFound(error) => error_response(404, error, false, None),
            Failure::Internal(error) => error_response(500, error, false, None),
            Failure::Call(error) => {
                error_response(error.status(), &error.to_string(), error.retryable(), error.defer())
            }
            Failure::UpgradeRequired => error_response(426, UPGRADE_REQUIRED, false, None),
        }
    }

    /// As a host error, for per-message outcomes. Non-host failures here are platform hiccups
    /// (no storage handle), so they are reported as retryable storage errors.
    fn into_host(self) -> HostError {
        match self {
            Failure::Host(error) => error,
            other => HostError::Sql(gesta_host::SqlError(other.describe())),
        }
    }

    fn describe(&self) -> String {
        match self {
            Failure::Host(error) => error.to_string(),
            Failure::BadRequest(e) | Failure::NotFound(e) | Failure::Internal(e) => e.clone(),
            Failure::Call(error) => error.to_string(),
            Failure::UpgradeRequired => UPGRADE_REQUIRED.to_string(),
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
        let keys = KeyCache::new(config.limits.key_cache, KEY_CACHE_CAPACITY);
        Self {
            state,
            env,
            model,
            handlers: None,
            config,
            object: RefCell::new(None),
            vault: OnceCell::new(),
            origin: OnceCell::new(),
            keys: RefCell::new(keys),
            draining: Cell::new(false),
            again: Cell::new(false),
            deliveries: Deliveries::default(),
            followers: RefCell::new(None),
            told: Deliveries::default(),
            held: RefCell::new(None),
            opening: Cell::new(0),
            floor: Cell::new(None),
            armed: Cell::new(None),
            rows: Rc::default(),
            fresh: Cell::new(true),
        }
    }

    /// Write handler projections' events with what `handlers` builds, once per isolate.
    pub fn with_handlers(mut self, handlers: HandlersFn) -> Self {
        self.handlers = Some(handlers);
        self
    }

    pub async fn fetch(&self, mut req: Request) -> worker::Result<Response> {
        let response = match self.dispatch(&mut req).await {
            Ok(response) => Ok(response),
            Err(failure) => failure.respond(),
        };
        self.log_rows(On::Fetch);
        response
    }

    /// Drain the outbox, then log what the alarm wrote.
    pub async fn alarm(&self) -> worker::Result<Response> {
        let mut phase = AlarmPhase::Drain;
        #[cfg(feature = "local-observe")]
        let scope = {
            let start = now();
            let lateness = self
                .armed
                .get()
                .flatten()
                .map(|at| Duration::from_millis(start.saturating_sub(at)));
            Scope::begin(move |outcome| {
                emit(Fact::Alarm { outcome, elapsed: elapsed(start), lateness })
            })
        };
        let response = console::pass(self.drain_alarm(&mut phase)).await;
        if response.is_err() {
            emit(Fact::AlarmFailure(AlarmPhase::Handoff));
        }
        #[cfg(feature = "local-observe")]
        scope.finish(match &response {
            Err(_) | Ok((_, true)) => Outcome::Failed,
            Ok((_, false)) => Outcome::Succeeded,
        });
        self.log_rows(On::Alarm);
        response.map(|(response, _)| response)
    }

    fn replace_alarm(&self, at: Millis) -> worker::Result<()> {
        let failed = || worker::Error::RustError("gesta.alarm.failed".into());
        let raw = self.raw_storage().map_err(|_| failed())?;
        set_alarm(&raw, at).map_err(|_| failed())?;
        self.rows.add_alarm();
        self.armed.set(Some(Some(at)));
        Ok(())
    }

    // A failed pass that handed off a retry still answers the platform successfully.
    async fn drain_alarm(&self, phase: &mut AlarmPhase) -> worker::Result<(Response, bool)> {
        self.armed.set(Some(None));
        if self.draining.replace(true) {
            self.again.set(true);
            self.replace_alarm(now())?;
            return Ok((Response::ok("already draining")?, false));
        }
        let _lease = DrainLease(&self.draining);
        self.again.set(false);
        self.load_vault().await;
        let started = now();
        let outcome = match self.is_coordinator() {
            Ok(true) => {
                *phase = AlarmPhase::Background;
                self.rotation_alarm(started).await
            }
            Ok(false) => self.run_pass(started, phase).await,
            Err(error) => Err(error),
        };
        if outcome.is_err() {
            emit(Fact::AlarmFailure(*phase));
        }
        if let Some(at) = driver::handoff(
            now(),
            self.armed.get().flatten(),
            self.again.replace(false),
            outcome.is_err(),
        ) {
            self.replace_alarm(at)?;
        }
        Ok((Response::ok("drained")?, outcome.is_err()))
    }

    // -----------------------------------------------------------------------------------------

    async fn dispatch(&self, req: &mut Request) -> Result<Response, Failure> {
        self.load_vault().await;
        let url = req.url().map_err(|e| Failure::BadRequest(e.to_string()))?;
        let query: HashMap<String, String> = url.query_pairs().into_owned().collect();
        let now = now();
        match (req.method(), url.path()) {
            (Method::Post, protocol::VAULT_ADMIN) => self.vault_admin(body(req).await?).await,
            (Method::Post, protocol::VAULT_RPC) => self.vault_rpc(req).await,
            (Method::Post, protocol::COMMAND) => {
                let request: CommandRequest = body(req).await?;
                let (keys, own) = self.fetch_keys(&request.payload).await?;
                ok(&self
                    .key_tx(own, move |db, object| {
                        object.handle_with_keys(db, &request, &keys, now)
                    })
                    .await?)
            }
            (Method::Post, protocol::RECORD) => {
                let request: RecordRequest = body(req).await?;
                let (keys, own) = self.fetch_keys(&Json::Array(request.events.clone())).await?;
                ok(&self
                    .key_tx(own, move |db, object| {
                        object.record_with_keys(db, &request.events, &[], &request.meta, &keys, now)
                    })
                    .await?)
            }
            (Method::Post, protocol::KEY) => {
                ok(&self.key_tx(true, move |db, object| object.key_get(db, now)).await?)
            }
            (Method::Post, protocol::REWRITE) => {
                let request: RewriteRequest = body(req).await?;
                let wait = match query.get("wait") {
                    Some(ms) => Duration::from_millis(
                        ms.parse().map_err(|_| Failure::BadRequest(format!("bad wait: {ms}")))?,
                    ),
                    None => Duration::ZERO,
                };
                ok(&self.rewrite_within(Rc::new(request), wait.min(MAX_READ_WAIT)).await?)
            }
            (Method::Post, protocol::COMPACT) => {
                ok(&self.tx(move |db, object| object.compact(db, now))?)
            }
            (Method::Get, protocol::COMPACT) => {
                ok(&self.tx(|db, object| object.compaction_status(db).map(Applied::new))?)
            }
            (Method::Post, protocol::DELIVER) => {
                let request: DeliverRequest = body(req).await?;
                // An unknown or misaddressed object fails the whole delivery, not item by item.
                match self.object() {
                    Ok(_) => {}
                    Err(Failure::Host(HostError::UnknownObject(name))) => {
                        let outcomes = vec![ItemOutcome::not_hosted(&name)];
                        return ok(&DeliverResponse { outcomes });
                    }
                    Err(failure) => return Err(failure),
                }
                // Each delivery that wrote woke the reads waiting here ([`Host::tx`]).
                let answer = self.receive_all(&request.items, now).await;
                // An instance that stops before this ends answers nothing, and is sent the items
                // again.
                self.tell().await?;
                ok(&answer)
            }
            (Method::Post, protocol::FOLLOW) => ok(&self.follow(body(req).await?).await?),
            (Method::Post, protocol::PUSH) => ok(&self.pushed(body(req).await?)?),
            (Method::Post, protocol::REPORT) => {
                let report: Report = body(req).await?;
                self.tx(move |db, object| object.reported(db, &report))?;
                self.tell().await?;
                ok(&())
            }
            (Method::Get, protocol::HOT) => {
                ok(&self.tx(|db, object| object.hot_status(db).map(Applied::new))?)
            }
            (Method::Post, protocol::DECIDE) => {
                let request: DecideRequest = body(req).await?;
                ok(&self.decide(request).await?)
            }
            (Method::Post, protocol::DECISION_READ) => {
                ok(&self.tx(move |db, object| object.decision_read(db, now))?)
            }
            (Method::Post, protocol::PREPARE) => {
                let prepare: Prepare = body(req).await?;
                ok(&self.tx(move |db, object| object.prepare_decision(db, &prepare, now))?)
            }
            (Method::Post, protocol::OUTCOME) => {
                let asked: OutcomeRequest = body(req).await?;
                ok(&self.tx(move |db, object| {
                    object.decision_outcome(db, &asked.tx).map(Applied::new)
                })?)
            }
            (Method::Get, protocol::READ) => match query.get("after") {
                None => {
                    self.ask_stale_parts().await?;
                    let (snapshot, wrote) =
                        self.tx_wrote(|db, object| object.read(db).map(Applied::new))?;
                    self.tell_if(wrote).await?;
                    ok(&snapshot)
                }
                Some(token) => {
                    let token =
                        Token::decode(token).map_err(|e| Failure::BadRequest(e.to_string()))?;
                    let wait = match query.get("wait") {
                        Some(ms) => Duration::from_millis(
                            ms.parse()
                                .map_err(|_| Failure::BadRequest(format!("bad wait: {ms}")))?,
                        ),
                        None => self.config.read_wait,
                    };
                    ok(&self.read_after(Rc::new(token), wait.min(MAX_READ_WAIT)).await?)
                }
            },
            (Method::Get, protocol::PROJECTED) => {
                let projection = query
                    .get("projection")
                    .ok_or_else(|| Failure::BadRequest("no ?projection=".into()))?
                    .clone();
                let seq = query.get("seq").map_or(Ok(0), |seq| {
                    seq.parse().map_err(|_| Failure::BadRequest(format!("bad seq: {seq}")))
                })?;
                let wait = match query.get("wait") {
                    Some(ms) => Duration::from_millis(
                        ms.parse().map_err(|_| Failure::BadRequest(format!("bad wait: {ms}")))?,
                    ),
                    None => self.config.read_wait,
                };
                ok(&self
                    .projected_within(Rc::from(projection), seq, wait.min(MAX_READ_WAIT))
                    .await?)
            }
            (Method::Post, protocol::RESUME) => {
                let projection = query
                    .get("projection")
                    .ok_or_else(|| Failure::BadRequest("no ?projection=".into()))?;
                let resume = match query.get("action").map(String::as_str) {
                    Some("replay") => Resume::Replay,
                    Some("skip") => Resume::Skip,
                    other => {
                        return Err(Failure::BadRequest(format!(
                            "action must be replay or skip, not {other:?}"
                        )));
                    }
                };
                let lane = format!("sink:{projection}");
                let change =
                    self.tx(move |db, object| object.resume_lane(db, &lane, resume, now))?;
                let transition = self.object.try_borrow().ok().and_then(|loaded| {
                    loaded
                        .as_ref()
                        .map(|object| Fact::transition(object.model(), &change, Some(resume)))
                });
                if let Some(transition) = transition {
                    emit(transition);
                }
                ok(&change)
            }
            (Method::Get, protocol::WATCH) => self.open_watch(req, &query).await,
            (Method::Get, protocol::EVENTS) => {
                let number = |name: &str, default: u64| {
                    query.get(name).map_or(Ok(default), |v| {
                        v.parse().map_err(|_| Failure::BadRequest(format!("bad {name}: {v}")))
                    })
                };
                let after = number("after", 0)?;
                let limit = usize::try_from(number("limit", 1_000)?).unwrap_or(usize::MAX);
                let entries = self.history(after, limit).await?;
                let events: Vec<_> = entries.into_iter().map(|entry| entry.event).collect();
                ok(&events)
            }
            (Method::Post, protocol::BEGIN) => {
                let plan: Plan = body(req).await?;
                ok(&self.tx(move |db, object| object.begin(db, &plan, &Joiner::Admin, now))?)
            }
            (Method::Post, protocol::CLOSE) => {
                ok(&self.tx(move |db, object| object.close_rewrite_run(db, now))?)
            }
            (Method::Get, protocol::RUN) => {
                ok(&self.tx(|db, object| object.run_status(db).map(Applied::new))?)
            }
            (Method::Post, protocol::TOUCH) => {
                let (touched, wrote) = match self.object_if_any()? {
                    Some(_) => self.tx_wrote(move |db, object| object.touch(db, now))?,
                    None => (false, false),
                };
                self.tell_if(wrote).await?;
                ok(&TouchAnswer { touched })
            }
            (Method::Post, protocol::PULL) => {
                let request: PullRequest = body(req).await?;
                ok(&self.answer_pull(Rc::new(request)).await?)
            }
            (Method::Post, protocol::REVEAL) => {
                let request: RevealBoxes = body(req).await?;
                ok(&self
                    .tx(move |db, object| object.reveal(db, &request.boxes).map(Applied::new))?)
            }
            (Method::Post, protocol::FORGET) => {
                ok(&self.tx(move |db, object| object.key_forget(db, now))?)
            }
            (Method::Get, protocol::DEAD) => {
                ok(&self.tx(|db, object| object.dead_letters(db).map(Applied::new))?)
            }
            (Method::Get, protocol::PENDING) => ok(&self.tx(|db, object| {
                object.pending(db).map(|pending| Applied::new(Pending { pending }))
            })?),
            (Method::Get, protocol::STORAGE) => ok(&self.tx(|db, _| {
                let bytes = gesta_host::SqlConn::database_size(db)?;
                Ok(Applied::new(Storage { bytes }))
            })?),
            (method, path) => Err(Failure::NotFound(format!("no route {method:?} {path}"))),
        }
    }

    /// Apply delivered `items` in order: at a view key in one transaction, and elsewhere, or if
    /// that fails, each in a transaction of its own (a decision, driven in steps of its own),
    /// stopping at the first failure.
    async fn receive_all(&self, items: &[DeliverItem], now: Millis) -> DeliverResponse {
        use gesta_host::driver::delivery;

        let batches = self.object().is_ok_and(|object| object.takes_batches());
        let mut receive = delivery::Receive::start(items, batches, |items| {
            let messages = delivery::messages(items);
            self.tx(move |db, object| object.receive_batch(db, &messages, now))
                .map_err(Failure::into_host)
        });
        while let Some(item) = receive.next_item() {
            let received = match &item.message {
                Message::Decide { decision, payload, meta } => {
                    self.deliver_decide(decision, payload, meta).await
                }
                message => {
                    let message = message.clone();
                    self.tx(move |db, object| object.receive(db, &message, now))
                        .map_err(Failure::into_host)
                }
            };
            match received {
                Ok(note) => receive.accept(note),
                Err(error) => {
                    let object = self.object().map_err(Failure::into_host);
                    if receive.refuse(object.as_deref(), &error).is_some() {
                        emit(Fact::Warning { kind: Warning::RefusedView, count: 1 });
                    }
                }
            }
        }
        receive.finish()
    }

    /// Wait until this view key has applied what `token` lists, or `wait` runs out; then read.
    async fn read_after(&self, token: Rc<Token>, wait: Duration) -> Result<ReadAfter, Failure> {
        let (caught_up, expired) = self.caught_up_within(token, wait).await?;
        #[cfg(feature = "local-observe")]
        if expired {
            emit(Fact::WaitExpired(Operation::ReadAfter));
        }
        #[cfg(not(feature = "local-observe"))]
        let _ = expired;
        let (snapshot, wrote) = self.tx_wrote(|db, object| object.read(db).map(Applied::new))?;
        self.tell_if(wrote).await?;
        Ok(ReadAfter { snapshot, caught_up })
    }

    /// Whether this view key applies what `token` lists within `wait`. Deliveries keep arriving
    /// meanwhile: Durable Objects interleave requests at awaits that are not storage operations,
    /// and each transaction that writes wakes the wait for a re-check ([`Host::tx`]). An
    /// overflowed token ([`Token::overflowed`]) never catches up: it answers at once. A split
    /// view's root asks the partitions the token names, which wait.
    /// The second flag means this waiter expired. Partition answers carry no expiry reason.
    async fn caught_up_within(
        &self,
        token: Rc<Token>,
        wait: Duration,
    ) -> Result<(bool, bool), Failure> {
        if self.object()?.root_of().is_some() {
            let overflowed = token.overflowed();
            let named = (!overflowed).then_some(token);
            return Ok((self.ask_parts(named, wait).await? && !overflowed, false));
        }
        let deadline = now().saturating_add(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX));
        loop {
            let applied = self.deliveries.next();
            let check = token.clone();
            let caught_up =
                self.tx(move |db, object| object.caught_up(db, &check).map(Applied::new))?;
            let remaining = deadline.saturating_sub(now());
            if caught_up || remaining == 0 || token.overflowed() {
                return Ok((caught_up, !caught_up && !token.overflowed() && !wait.is_zero()));
            }
            select(pin!(applied), pin!(Delay::from(Duration::from_millis(remaining)))).await;
        }
    }

    /// Whether `projection` has this stream's events through `seq` within `wait`. The drain's
    /// transactions write, so each wakes the wait for a re-check, as a view key's read after a
    /// token does ([`Host::caught_up_within`]).
    async fn projected_within(
        &self,
        projection: Rc<str>,
        seq: u64,
        wait: Duration,
    ) -> Result<Projected, Failure> {
        let deadline = now().saturating_add(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX));
        loop {
            let written = self.deliveries.next();
            let asked = projection.clone();
            let answer =
                self.tx(move |db, object| object.projected(db, &asked, seq).map(Applied::new))?;
            let remaining = deadline.saturating_sub(now());
            if answer.caught_up || remaining == 0 {
                #[cfg(feature = "local-observe")]
                if !answer.caught_up && !wait.is_zero() {
                    emit(Fact::WaitExpired(Operation::Projected));
                }
                return Ok(answer);
            }
            select(pin!(written), pin!(Delay::from(Duration::from_millis(remaining)))).await;
        }
    }

    /// Accept or resend `request`; while the rewrite runs in the background, send it again
    /// after each transaction that writes (the alarm's rewrite steps among them), until it ends
    /// or `wait` runs out, then answer.
    async fn rewrite_within(
        &self,
        request: Rc<RewriteRequest>,
        wait: Duration,
    ) -> Result<RewriteResponse, Failure> {
        let deadline = now().saturating_add(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX));
        // The named subjects a rewrite that runs here seals under: their keys first, fetched
        // before the transaction. A resend is answered before any key is used.
        let asked = request.clone();
        let subjects =
            self.tx(move |db, object| object.rewrite_subjects(db, &asked).map(Applied::new))?;
        let keys = Rc::new(self.fetch_named(&subjects, true).await?);
        loop {
            let written = self.deliveries.next();
            let (sent, keys) = (request.clone(), keys.clone());
            let at = now();
            let answer =
                self.key_tx(true, move |db, object| object.rewrite(db, &sent, &keys, at)).await?;
            let remaining = deadline.saturating_sub(now());
            if !matches!(answer, RewriteResponse::Accepted { .. }) || remaining == 0 {
                return Ok(answer);
            }
            select(pin!(written), pin!(Delay::from(Duration::from_millis(remaining)))).await;
        }
    }

    /// A `pg:` lane, through Hyperdrive binding `name` (the `postgres` feature).
    async fn deliver_to_postgres(&self, model: &Model, name: &str, lane: &Lane) -> LaneReport {
        #[cfg(feature = "postgres")]
        {
            let setup = model.setup(name);
            let schema = Schema { dialect: Dialect::Postgres, setup };
            crate::postgres::apply_lane(
                &self.env,
                name,
                &schema,
                lane,
                self.config.call_timeout,
                #[cfg(feature = "local-observe")]
                ObservedLane::classify(model, &lane.target),
            )
            .await
        }
        #[cfg(not(feature = "postgres"))]
        {
            let _ = (model, name);
            let error = "this Worker was built without gesta-cloudflare's `postgres` feature";
            console::error("gesta.postgres.disabled");
            LaneReport::unavailable(lane, error)
        }
    }

    /// The handlers and keepers [`crate::export_model!`] was given, checked against the model.
    fn load_handlers(&self, model: &Model) -> Result<Rc<Handlers>, String> {
        match self.handlers {
            Some(build) => load_handlers(build, &self.env, model),
            None => Err("this Worker has no handlers: pass `handlers =` to export_model!".into()),
        }
    }

    /// Deliver one lane: to an object in one call (it applies the items in order), or to a queue.
    async fn deliver(&self, namespace: &ObjectNamespace, from: &str, lane: &Lane) -> LaneReport {
        let faults = &self.config.faults;
        // Faults aimed elsewhere (`GESTA_FAULT_TARGETS`) never strike this lane.
        let aimed = faults.aimed_at(&lane.target);
        let roll = |probability: f64| aimed && roll(probability);
        #[cfg(feature = "local-observe")]
        let dispatch = now();
        let injected = if roll(faults.fail_delivery) {
            Some(LaneReport::failed(lane, "injected fault: delivery failed", true))
        } else if roll(faults.overloaded) {
            Some(LaneReport::unavailable(lane, "injected fault: the target is overloaded"))
        } else {
            None
        };
        if let Some(report) = injected {
            #[cfg(feature = "local-observe")]
            if let Ok(model) = self.model()
                && !matches!(delivery::route(&model, from, lane), Route::Unknown)
                && let Some(fact) = Fact::send(&model, lane, &report, elapsed(dispatch))
            {
                emit(fact);
            }
            return report;
        }
        use gesta_host::driver::delivery::{self, CallError as DeliveryError, Route};

        let Ok(model) = self.model() else { return delivery::unknown(lane) };
        let timeout = self.config.call_timeout;
        let route = delivery::route(&model, from, lane);
        let report = match route {
            Route::Object(addressed) => {
                let stub = match namespace.get_by_name(&addressed.lane.target) {
                    Ok(stub) => stub,
                    Err(error) => {
                        return addressed.report(Err(DeliveryError::Transport(error.to_string())));
                    }
                };
                #[cfg(feature = "local-observe")]
                let start = now();
                let result = call::<_, DeliverResponse>(
                    &stub,
                    Method::Post,
                    protocol::DELIVER,
                    Some(&addressed.request()),
                    timeout,
                )
                .await;
                let report = addressed.report(match result {
                    Ok(_) if roll(faults.lose_ack) => {
                        Err(DeliveryError::Transport("injected fault: acknowledgement lost".into()))
                    }
                    Ok(response) => Ok(response),
                    Err(CallError::Status { status, error, retryable, defer }) => {
                        Err(DeliveryError::Refused { status, error, retryable, defer })
                    }
                    Err(error @ CallError::Overloaded(_)) => {
                        Err(DeliveryError::Overloaded(error.to_string()))
                    }
                    Err(error @ CallError::Decode(_)) => {
                        Err(DeliveryError::Invalid(error.to_string()))
                    }
                    Err(error @ (CallError::Transport(_) | CallError::Timeout(_))) => {
                        Err(DeliveryError::Transport(error.to_string()))
                    }
                });
                #[cfg(feature = "local-observe")]
                if let Some(fact) = Fact::send(&model, lane, &report, elapsed(start)) {
                    emit(fact);
                }
                return report;
            }
            Route::Queue(name) => {
                queues::send_lane(
                    &self.env,
                    &name,
                    lane,
                    timeout,
                    #[cfg(feature = "local-observe")]
                    ObservedLane::classify(&model, &lane.target),
                )
                .await
            }
            Route::Sqlite(name) => {
                let schema = Schema { dialect: Dialect::Sqlite, setup: model.setup(&name) };
                d1::apply_lane(
                    &self.env,
                    &name,
                    &schema,
                    lane,
                    timeout,
                    #[cfg(feature = "local-observe")]
                    ObservedLane::classify(&model, &lane.target),
                )
                .await
            }
            Route::Postgres(name) => self.deliver_to_postgres(&model, &name, lane).await,
            to @ (Route::Sink | Route::Keeper) => {
                let handlers = match self.load_handlers(&model) {
                    Ok(handlers) => handlers,
                    // A deployment mistake: no attempt is spent, and a fixed deploy carries on.
                    Err(error) => {
                        console::error("gesta.handlers.unavailable");
                        return LaneReport::unavailable(lane, error);
                    }
                };
                #[cfg(not(feature = "local-observe"))]
                match to {
                    Route::Keeper => compaction::deliver(&handlers, &model, lane).await,
                    _ => handlers::deliver(&handlers, &model, lane).await,
                }
                #[cfg(feature = "local-observe")]
                {
                    let observed = ObservedLane::classify(&model, &lane.target);
                    let begin = |entries| Some(crate::observe::send(observed, entries));
                    match to {
                        Route::Keeper => {
                            compaction::deliver_observed(&handlers, &model, lane, begin).await
                        }
                        _ => handlers::deliver_observed(&handlers, &model, lane, begin).await,
                    }
                }
            }
            Route::Unknown => return delivery::unknown(lane),
        };
        if report.failure.is_none() && roll(faults.lose_ack) {
            LaneReport::failed(lane, "injected fault: acknowledgement lost", true)
        } else {
            report
        }
    }

    /// Run `work` in one storage transaction (see [`transaction`]). Once it commits, if it
    /// wrote, the reads waiting here re-check, and the push pass sends watchers what is due:
    /// a rolled-back state is never pushed.
    fn tx<T: 'static>(
        &self,
        work: impl FnOnce(&DoSql, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, Failure> {
        self.tx_wrote(work).map(|(value, _)| value)
    }

    /// [`Host::tx`], and whether it wrote.
    fn tx_wrote<T: 'static>(
        &self,
        work: impl FnOnce(&DoSql, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<(T, bool), Failure> {
        let committed = self.commit(work)?;
        let wrote = committed.wrote;
        let value = committed.publish(|| {
            self.deliveries.applied();
            self.moved();
            self.push();
        });
        Ok((value, wrote))
    }

    /// Run `work` in one storage transaction, its alarm no later than the earliest socket
    /// deadline, or the next try of a push that failed. Returns its value and whether it wrote. Runs no push pass: the pass itself
    /// runs in these.
    fn transact<T: 'static>(
        &self,
        work: impl FnOnce(&DoSql, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<(T, bool), Failure> {
        self.commit(work).map(|result| (result.value, result.wrote))
    }

    fn commit<T: 'static>(
        &self,
        work: impl FnOnce(&DoSql, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<Committed<T>, Failure> {
        let object = self.object()?;
        let floor = driver::earliest(self.watch_floor()?, self.follow_floor());
        let db = self.sql();
        let written = db.written();
        let storage = self.raw_storage()?;
        let alarms = self.raw_storage()?;
        let inner = object.clone();
        #[cfg(feature = "local-observe")]
        let (capture, start) = (Transaction::begin(&object), now());
        let result = transaction(&storage, alarms, floor, move || work(&db, &inner)).map(
            |(value, alarm)| {
                if let Some(at) = alarm {
                    self.rows.add_alarm();
                    self.armed.set(Some(Some(at)));
                }
                Committed { value, wrote: written.get() > 0, armed: alarm }
            },
        );
        #[cfg(feature = "local-observe")]
        capture.finish(written.get() > 0, result.as_ref().err(), elapsed(start), emit);
        self.diagnostics(&object, result.as_ref().err());
        match result {
            Ok(committed) => Ok(committed),
            Err(error) => {
                object.rolled_back(&error);
                driver::after_rollback(error, || {
                    let (db, at) = (self.sql(), now());
                    let inner = object.clone();
                    let raw = || self.raw_storage().map_err(Failure::into_host);
                    let (storage, alarms) = (raw()?, raw()?);
                    #[cfg(feature = "local-observe")]
                    let (capture, written, start) =
                        (Transaction::begin(&object), db.written(), now());
                    let result = transaction(&storage, alarms, floor, move || {
                        inner.schedule_refold(&db, at)
                    });
                    #[cfg(feature = "local-observe")]
                    capture.finish(written.get() > 0, result.as_ref().err(), elapsed(start), emit);
                    self.diagnostics(&object, result.as_ref().err());
                    match result {
                        Ok((_, Some(at))) => {
                            self.rows.add_alarm();
                            self.armed.set(Some(Some(at)));
                        }
                        Ok((_, None)) => {}
                        Err(error) => {
                            object.rolled_back(&error);
                            return Err(error);
                        }
                    }
                    Ok(())
                })
                .map_err(Failure::Host)
            }
        }
    }

    fn diagnostics(&self, object: &Object, error: Option<&HostError>) {
        let warnings = object.take_warnings();
        let refused = object.take_refused();
        // On rollback the object must still see a failed repair so it can schedule it again.
        let repaired = error.is_none() && object.take_healed().is_some();
        // Transaction::finish already published these counts when recording local facts.
        #[cfg(feature = "local-observe")]
        let _ = (warnings, refused, repaired);
        #[cfg(not(feature = "local-observe"))]
        match error {
            Some(HostError::StorageFull { .. }) => emit(Fact::StorageRefused),
            Some(_) => {}
            None => {
                if repaired {
                    emit(Fact::Warning { kind: Warning::RepairedSchema, count: 1 });
                }
                Fact::warnings(warnings, refused.len(), emit);
            }
        }
    }

    /// The model's archive, if it has one.
    fn archive(&self) -> Result<Option<R2Archive>, Failure> {
        let model = self.model()?;
        let Some(binding) = model.archive() else { return Ok(None) };
        let archive = R2Archive::new(&self.env, binding, self.config.call_timeout)
            .map_err(|e| Failure::Host(HostError::Archive(e.to_string())))?;
        Ok(Some(archive))
    }

    /// Up to `limit` entries of this object's history after `after`, as stored: one page, from
    /// local storage or from the archived segment that holds the next entry.
    async fn history(
        &self,
        after: u64,
        limit: usize,
    ) -> Result<Vec<gesta_host::HistoryEntry>, Failure> {
        let page =
            self.tx(move |db, object| object.history_page(db, after, limit).map(Applied::new))?;
        let segment = match page {
            HistoryPage::Local(entries) => return Ok(entries),
            HistoryPage::Archived(segment) => segment,
        };
        let archive = self.archive()?.ok_or_else(|| {
            Failure::Host(HostError::Archive("archived history, but no archive bound".into()))
        })?;
        let bytes = archive
            .get(&segment.key)
            .await
            .map_err(|e| Failure::Host(HostError::Archive(e.to_string())))?;
        Ok(self.object()?.read_segment(&segment, bytes.as_deref(), after, limit)?)
    }

    /// A merge key's pull ([`Object::pull`]): read-only. An archived range is read from the
    /// archive between the two steps; one that cannot be read fails the pull, and the key
    /// retries later.
    async fn answer_pull(&self, request: Rc<PullRequest>) -> Result<PullAnswer, Failure> {
        let mut fetched: Option<Rc<(SegmentRef, Option<Vec<u8>>)>> = None;
        loop {
            let (asked, page) = (request.clone(), fetched.clone());
            let step = self.tx(move |db, object| {
                let page = page.as_deref().map(|(segment, bytes)| (segment, bytes.as_deref()));
                object.pull(db, &asked, page).map(Applied::new)
            })?;
            let segment = match step {
                PullStep::Answer(answer) => return Ok(answer),
                PullStep::Fetch(segment) => segment,
            };
            if fetched.as_ref().is_some_and(|held| held.0 == segment) {
                return Err(Failure::Host(HostError::Archive(format!(
                    "segment {} asked for twice",
                    segment.key
                ))));
            }
            let archive = self.archive()?.ok_or_else(|| {
                Failure::Host(HostError::Archive("archived history, but no archive bound".into()))
            })?;
            let bytes = archive
                .get(&segment.key)
                .await
                .map_err(|e| Failure::Host(HostError::Archive(e.to_string())))?;
            fetched = Some(Rc::new((segment, bytes)));
        }
    }

    async fn rewrite(
        &self,
        archive: Option<&R2Archive>,
        started: Millis,
        budget: Millis,
    ) -> Result<(), Failure> {
        let mut runner = Erasure { host: self, archive };
        gesta_host::driver::erasure::Job::Rewrite
            .run(&mut runner, self.config.limits.refold_pages, || {
                now().saturating_sub(started) < budget
            })
            .await
    }

    async fn compact(
        &self,
        archive: Option<&R2Archive>,
        started: Millis,
        budget: Millis,
    ) -> Result<(), Failure> {
        let mut runner = Erasure { host: self, archive };
        gesta_host::driver::erasure::Job::Compact
            .run(&mut runner, self.config.limits.refold_pages, || {
                now().saturating_sub(started) < budget
            })
            .await
    }

    /// Hand `page` to the keeper. Injected faults strike it as they do the `keeper:` lane.
    async fn keep(&self, page: &RemovedPage) -> Result<(), KeepError> {
        let model = self.model().map_err(|failure| KeepError(failure.describe()))?;
        let faults = &self.config.faults;
        let aimed = model
            .compaction(&page.stream.aggregate)
            .is_some_and(|kit| faults.aimed_at(&Target::Keeper(kit.name().into()).to_string()));
        if aimed && roll(faults.fail_delivery) {
            return Err("injected fault: the keeper failed".into());
        }
        let handlers = self.load_handlers(&model).map_err(KeepError)?;
        compaction::keep(&handlers, &model, page).await?;
        match aimed && roll(faults.lose_ack) {
            true => Err("injected fault: acknowledgement lost".into()),
            false => Ok(()),
        }
    }
}

struct Erasure<'a> {
    host: &'a Host,
    archive: Option<&'a R2Archive>,
}

impl gesta_host::driver::Store for Erasure<'_> {
    type Error = Failure;

    fn now(&self) -> Millis {
        now()
    }

    fn transaction<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn gesta_host::SqlConn, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, Failure> {
        self.host
            .tx(move |db, object| work(db, object))
            .inspect_err(|_| console::error("gesta.erasure.transaction_failed"))
    }
}

impl gesta_host::driver::erasure::Runner for Erasure<'_> {
    fn rolled_back(error: Failure) -> Result<HostError, Failure> {
        match error {
            Failure::Host(error) => Ok(error),
            other => Err(other),
        }
    }

    async fn rewrite_tx(
        &mut self,
        input: gesta_host::driver::erasure::RewriteInput,
    ) -> Result<(RewriteStep, gesta_host::driver::erasure::RewriteInput), Failure> {
        let at = now();
        let input = Rc::new(input);
        let page = input.clone();
        let step = self
            .host
            .key_tx(true, move |db, object| page.apply(db, object, at))
            .await
            .inspect_err(|_| console::error("gesta.rewrite.step_failed"))?;
        // key_tx has dropped every one-shot registration callback by this point.
        Ok((step, Rc::unwrap_or_clone(input)))
    }

    async fn keys(&mut self, subjects: &[String]) -> Result<SealKeys, Failure> {
        self.host.fetch_named(subjects, true).await.map_err(|failure| {
            let problem = failure.describe();
            console::error("gesta.rewrite.keys_failed");
            HostError::VaultUnavailable(problem).into()
        })
    }

    async fn get(&mut self, key: &str) -> Result<Result<Option<Vec<u8>>, String>, Failure> {
        let result = match self.archive {
            Some(archive) => archive.get(key).await.map_err(|error| error.to_string()),
            None => Err("archived history, but no archive bound".into()),
        };
        if result.is_err() {
            console::error("gesta.archive.read_failed");
        }
        Ok(result)
    }

    async fn put(&mut self, key: &str, bytes: Vec<u8>, sha256: [u8; 32]) -> Result<bool, Failure> {
        let result = match self.archive {
            Some(archive) => {
                archive.put(key, bytes, sha256).await.map_err(|error| error.to_string())
            }
            None => Err("archived history, but no archive bound".into()),
        };
        if result.is_err() {
            console::error("gesta.rewrite.put_failed");
        }
        Ok(result.is_ok())
    }

    async fn keep(&mut self, page: &RemovedPage) -> Result<Result<(), KeepError>, Failure> {
        let kept = self.host.keep(page).await;
        if kept.is_err() {
            console::error("gesta.keeper.failed");
        }
        Ok(kept)
    }
}

impl Host {
    fn history_tx(
        &self,
        tx: gesta_host::driver::history::Transaction,
    ) -> Result<gesta_host::driver::history::Progress, Failure> {
        use gesta_host::driver::history::Transaction;

        let folding = matches!(tx, Transaction::Refold(_));
        let at = now();
        match self.tx(move |db, object| tx.run(db, object, at)) {
            Err(Failure::Host(error)) if folding => {
                console::error("gesta.refold.failed");
                let retry = Transaction::recover_refold(error)?;
                let at = now();
                self.tx(move |db, object| retry.run(db, object, at))
            }
            other => other,
        }
    }

    /// Finish the first page even if its archive or pull call consumed the elapsed budget.
    /// Each later page is one transaction with at most one preceding call. A second fetch
    /// requested by that transaction belongs to the next page.
    async fn history_pages(
        &self,
        job: &str,
        archive: Option<&R2Archive>,
        pages: usize,
        started: Millis,
        budget: Millis,
    ) -> Result<bool, Failure> {
        use gesta_host::driver::history::{self, Action};

        let mut action = Action::start(job)?;
        let mut pages = history::Pages::new(pages);
        loop {
            let progress = match action {
                Action::Tx(tx) => self.history_tx(tx)?,
                Action::Archive(call) => {
                    call.execute(archive, |_| console::error("gesta.archive.failed")).await
                }
                Action::Pull(request) => {
                    let answer = self
                        .pull(&request)
                        .await
                        .inspect_err(|_| console::error("gesta.pull.failed"));
                    history::pulled(answer.ok(), |tx| self.history_tx(tx))?
                }
            };
            let more = progress.more;
            let Some(next) =
                pages.advance(job, progress, || now().saturating_sub(started) < budget)?
            else {
                return Ok(more);
            };
            action = next;
        }
    }

    async fn refold(&self, archive: Option<&R2Archive>) -> Result<(), Failure> {
        let budget = u64::try_from(self.config.drain_budget.as_millis()).unwrap_or(u64::MAX);
        self.history_pages(
            "refold",
            archive,
            self.config.limits.refold_pages.max(1),
            now(),
            budget,
        )
        .await?;
        Ok(())
    }

    async fn discover(
        &self,
        archive: Option<&R2Archive>,
        started: Millis,
        budget: Millis,
    ) -> Result<(), Failure> {
        self.history_pages(
            "discover",
            archive,
            self.config.limits.refold_pages.max(1),
            started,
            budget,
        )
        .await?;
        Ok(())
    }

    async fn merge(&self, started: Millis, budget: Millis) -> Result<(), Failure> {
        self.history_pages("merge", None, self.config.limits.refold_pages.max(1), started, budget)
            .await?;
        Ok(())
    }

    /// Ask the source a pull names for its next page.
    async fn pull(&self, request: &PullRequest) -> Result<PullAnswer, String> {
        let model = self.model().map_err(|failure| failure.describe())?;
        let source =
            Address::aggregate(request.source.aggregate.as_str(), request.source.id.as_str());
        let stub = self
            .namespace()
            .map_err(|failure| failure.describe())?
            .get_by_name(&model.object_name(&source))
            .map_err(|error| error.to_string())?;
        call(&stub, Method::Post, protocol::PULL, Some(request), self.config.call_timeout)
            .await
            .map_err(|error| error.to_string())
    }

    /// Archive one segment if the archive job is due: plan, write, seal (or back off). Returns
    /// whether it sealed one.
    async fn archive_segment(&self, archive: &R2Archive) -> Result<bool, Failure> {
        self.history_pages("archive", Some(archive), 1, 0, 0).await
    }

    /// Delete one obsolete key, then remove its row or record a retry.
    async fn collect_garbage(&self, archive: &R2Archive) -> Result<bool, Failure> {
        self.history_pages("garbage", Some(archive), 1, 0, 0).await
    }

    fn object(&self) -> Result<Rc<Object>, Failure> {
        self.object_if_any()?.ok_or_else(|| {
            Failure::NotFound("no object has this id (address objects by name)".into())
        })
    }

    /// The object this instance hosts: named by its id, or, for an instance reached by id, by
    /// its own database's identity row. `None` for an id with no object behind it.
    fn object_if_any(&self) -> Result<Option<Rc<Object>>, Failure> {
        if let Some(object) = self.object.borrow().as_ref() {
            return Ok(Some(object.clone()));
        }
        let model = self.model()?;
        let object = match self.state.id().name() {
            // A namespace listing also includes the vault coordinator and index shards.
            Some(name)
                if name.strip_prefix(model.name()).is_some_and(|s| s.starts_with(".vault:")) =>
            {
                return Ok(None);
            }
            Some(name) => Object::from_name(model, &name)?,
            None => match Object::stored(model, &self.sql())? {
                Some(object) => object,
                None => return Ok(None),
            },
        };
        let object = object.with_limits(self.config.limits);
        let object = match self.vault.get().cloned().flatten() {
            Some(vault) => object.with_vault(vault),
            None => object,
        };
        let object = Rc::new(object);
        *self.object.borrow_mut() = Some(object.clone());
        Ok(Some(object))
    }

    fn model(&self) -> Result<Arc<Model>, Failure> {
        load_model(self.model).map_err(Failure::Internal)
    }

    /// Load the vault's roots, once per isolate. A failure is logged and tried again on the next
    /// request; meanwhile sealing, unwrapping and reveals answer 503.
    async fn load_vault(&self) {
        if self.vault.get().is_some() {
            return;
        }
        let model = match self.model() {
            Ok(model) => model,
            Err(_) => return,
        };
        match vault::load(&self.env, &model).await {
            Ok(loaded) => {
                if self.vault.set(loaded).is_ok() {
                    // Built before the roots loaded: build again with them.
                    *self.object.borrow_mut() = None;
                }
            }
            Err(_) => console::error("gesta.vault.unavailable"),
        }
    }

    /// The keys of the named subjects `payload` seals under, before the transaction: each from
    /// the cache, or from its key object, unwrapped here. A subject forgotten answers 410.
    /// The flag says whether the transaction may also need to create an own key.
    async fn fetch_keys(&self, payload: &Json) -> Result<(SealKeys, bool), Failure> {
        let plan = self.object()?.plan(payload)?;
        let named: Vec<String> = plan.named().map(str::to_owned).collect();
        Ok((self.fetch_named(&named, false).await?, plan.own()))
    }

    /// The keys of subjects `named`, as [`Host::fetch_keys`] fetches them: each `s:{subject}` from
    /// its key object, and each `o:{instance}` from the instance, for a recall's replacements at
    /// a view key. A forgotten subject answers 410, or, with `forgotten_ok`, is listed as forgotten: a
    /// rewrite seals under it with a key no one keeps ([`SealKeys::forgotten`]).
    async fn fetch_named(&self, named: &[String], forgotten_ok: bool) -> Result<SealKeys, Failure> {
        let mut keys = SealKeys::default();
        if named.is_empty() {
            return Ok(keys);
        }
        let unavailable = || HostError::VaultUnavailable("the vault's roots are not loaded".into());
        let vault = self.vault.get().cloned().flatten().ok_or_else(unavailable)?;
        let model = self.model()?;
        let namespace = self.namespace()?;
        for to in named {
            let now = now();
            if let Some(key) = self.keys.borrow_mut().get(to, now) {
                keys.insert(to, key);
                continue;
            }
            let holder = match to.strip_prefix("o:") {
                Some(instance) => instance.to_string(),
                None => model.object_name(&Address::key(to.strip_prefix("s:").unwrap_or(to))),
            };
            let stub = namespace
                .get_by_name(&holder)
                .map_err(|e| HostError::VaultUnavailable(format!("{holder}: {e}")))?;
            let timeout = self.config.call_timeout;
            let answer = call::<(), KeyAnswer>(&stub, Method::Post, protocol::KEY, None, timeout)
                .await
                .map_err(|e| HostError::VaultUnavailable(format!("{holder}: {e}")))?;
            let wrapped = match answer {
                KeyAnswer::Key(wrapped) => wrapped,
                KeyAnswer::Forgotten if forgotten_ok => {
                    keys.forgotten(to.as_str());
                    continue;
                }
                KeyAnswer::Forgotten => {
                    return Err(HostError::Forgotten { subject: to.clone() }.into());
                }
                KeyAnswer::Absent => {
                    return Err(HostError::Corrupt(format!("{holder} made no key")).into());
                }
            };
            let key = vault.roots().unwrap(&wrapped, model.name(), to).map_err(HostError::from)?;
            self.keys.borrow_mut().put(to, key.clone(), now);
            keys.insert(to, key);
        }
        Ok(keys)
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

    /// A connection to the object's database whose statements count toward the row log.
    fn sql(&self) -> DoSql {
        DoSql::counted(self.state.storage().sql(), self.rows.clone())
    }

    /// Take what this call wrote and, with `GESTA_ROW_LOG` on, log it. A socket handler writes
    /// nothing, so it leaves the count to the fetch or alarm it may have interleaved with, and
    /// logs only an instance's first call.
    fn log_rows(&self, on: On) {
        let counted = if on == On::Socket { (0, 0) } else { self.rows.take() };
        #[cfg(feature = "local-observe")]
        if on != On::Socket {
            emit(Fact::WorkerRows { rows: counted.0, alarms: counted.1 });
        }
        let fresh = self.fresh.replace(false);
        if self.config.row_log {
            let line = {
                let loaded = self.object.try_borrow().ok();
                let object = loaded.as_deref().and_then(Option::as_deref);
                let target = object.map(|object| (object.model().as_ref(), object.address()));
                row_line(target, on, counted, fresh)
            };
            if let Some(line) = line {
                console::rows(&line);
            }
        }
    }
}
