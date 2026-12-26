use std::{
    cell::{Cell, OnceCell, RefCell},
    collections::HashMap,
    pin::pin,
    rc::Rc,
    sync::Arc,
    time::Duration,
};

use futures_util::future::{join_all, select};
use gesta_core::{
    Address, BindingKind, Dialect, Joiner, Json, Message, Millis, Model, Plan, Target,
};
use gesta_host::{
    Applied, Archive, Change, CommandRequest, CompactStep, DecideRequest, DeliverItem,
    DeliverRequest, DeliverResponse, DiscoverStep, HistoryPage, HostError, ItemOutcome, KeyAnswer,
    Lane, LaneChange, LaneReport, LocalStep, MergeStep, Object, Prepare, Projected, PullAnswer,
    PullRequest, PullStep, ReadAfter, RefoldStep, RemovedPage, Resume, RewriteRequest,
    RewriteResponse, RewriteStep, SealKeys, SegmentPlan, SegmentRef, Token,
    compaction::{self, KeepError},
    follow::{Followers, Report, Standing},
    handlers::{self, Handlers},
    projections::Schema,
    vault::{KEY_CACHE_CAPACITY, KeyCache, Unlocked},
};
use serde::{Serialize, de::DeserializeOwned};
use worker::{
    Date, Delay, Env, Method, ObjectNamespace, Request, Response, State, console_error,
    console_log, console_warn, js_sys, worker_sys::DurableObjectStorage,
};

use crate::{
    Config, HandlersFn, ModelFn,
    archive::R2Archive,
    config::MAX_READ_WAIT,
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

mod decide;
mod follow;
mod rotate;
mod watch;

/// After a failed drain (storage error, not a delivery failure), try again this much later.
const DRAIN_RETRY_MS: Millis = 5_000;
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
                error_response(error.status(), &error.to_string(), error.retryable(), error.defer())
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
        let response = self.drain_alarm().await;
        self.log_rows(On::Alarm);
        response
    }

    /// Drain the outbox: deliver due lanes, record the outcome, repeat while it makes progress.
    /// Never fails: a failed drain re-arms the alarm and logs.
    async fn drain_alarm(&self) -> worker::Result<Response> {
        // One drain at a time per object. If another alarm arrives meanwhile, the running drain
        // takes another lap instead of the two planning the same rows.
        // This alarm fired: none is pending until something sets one.
        self.armed.set(Some(None));
        if self.draining.replace(true) {
            self.again.set(true);
            return Response::ok("already draining");
        }
        let outcome = {
            let _lease = DrainLease(&self.draining);
            self.load_vault().await;
            let started = now();
            match self.is_coordinator() {
                Ok(true) => self.rotation_alarm(started).await,
                Ok(false) => match self.drain().await {
                    Ok(()) => match self.background().await {
                        Ok(()) => {
                            self.tell_step().await;
                            self.watch_step(started).await
                        }
                        failed => failed,
                    },
                    failed => failed,
                },
                Err(error) => Err(error),
            }
        };
        if let Err(failure) = outcome {
            console_error!("{}: alarm failed: {}", self.label(), failure.describe());
            let at = now() + DRAIN_RETRY_MS;
            match self.raw_storage().and_then(|raw| set_alarm(&raw, at).map_err(Failure::Host)) {
                Ok(()) => {
                    self.rows.add_alarm();
                    self.armed.set(Some(Some(at)));
                }
                Err(error) => {
                    console_error!(
                        "{}: cannot re-arm the alarm: {}",
                        self.label(),
                        error.describe()
                    )
                }
            }
        }
        Response::ok("drained")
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
                self.tell().await;
                ok(&answer)
            }
            (Method::Post, protocol::FOLLOW) => ok(&self.follow(body(req).await?).await?),
            (Method::Post, protocol::PUSH) => ok(&self.pushed(body(req).await?)?),
            (Method::Post, protocol::REPORT) => {
                let report: Report = body(req).await?;
                self.tx(move |db, object| object.reported(db, &report))?;
                self.tell().await;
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
                    self.tell_if(wrote).await;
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
                ok(&self.tx(move |db, object| object.resume_lane(db, &lane, resume, now))?)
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
                self.tell_if(wrote).await;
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
        if items.len() > 1 && self.object().is_ok_and(|object| object.takes_batches()) {
            let messages: Vec<Message> = items.iter().map(|item| item.message.clone()).collect();
            if let Ok(notes) = self.tx(move |db, object| object.receive_batch(db, &messages, now)) {
                return DeliverResponse {
                    outcomes: notes.into_iter().map(ItemOutcome::from_note).collect(),
                };
            }
        }
        let mut outcomes = Vec::with_capacity(items.len());
        for item in items {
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
            let outcome = match received {
                Ok(note) => ItemOutcome::from_note(note),
                Err(error) => self.refused(&item.message, &error),
            };
            let failed = !matches!(outcome, ItemOutcome::Delivered { .. });
            outcomes.push(outcome);
            if failed {
                break;
            }
        }
        DeliverResponse { outcomes }
    }

    /// How to answer `message`, which failed here with `error`. What the answer leaves out is
    /// logged.
    fn refused(&self, message: &Message, error: &HostError) -> ItemOutcome {
        let refusal = match self.object() {
            Ok(object) => object.refusal(message, error),
            Err(failure) => return ItemOutcome::from_error(&failure.into_host()),
        };
        if let Some(reason) = refusal.withheld {
            console_error!("{}: refused {reason}", self.label());
        }
        refusal.outcome
    }

    /// Wait until this view key has applied what `token` lists, or `wait` runs out; then read.
    async fn read_after(&self, token: Rc<Token>, wait: Duration) -> Result<ReadAfter, Failure> {
        let caught_up = self.caught_up_within(token, wait).await?;
        let (snapshot, wrote) = self.tx_wrote(|db, object| object.read(db).map(Applied::new))?;
        self.tell_if(wrote).await;
        Ok(ReadAfter { snapshot, caught_up })
    }

    /// Whether this view key applies what `token` lists within `wait`. Deliveries keep arriving
    /// meanwhile: Durable Objects interleave requests at awaits that are not storage operations,
    /// and each transaction that writes wakes the wait for a re-check ([`Host::tx`]). An
    /// overflowed token ([`Token::overflowed`]) never catches up: it answers at once. A split
    /// view's root asks the partitions the token names, which wait.
    async fn caught_up_within(&self, token: Rc<Token>, wait: Duration) -> Result<bool, Failure> {
        if self.object()?.root_of().is_some() {
            let overflowed = token.overflowed();
            let named = (!overflowed).then_some(token);
            return Ok(self.ask_parts(named, wait).await? && !overflowed);
        }
        let deadline = now().saturating_add(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX));
        loop {
            let applied = self.deliveries.next();
            let check = token.clone();
            let caught_up =
                self.tx(move |db, object| object.caught_up(db, &check).map(Applied::new))?;
            let remaining = deadline.saturating_sub(now());
            if caught_up || remaining == 0 || token.overflowed() {
                return Ok(caught_up);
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
            let more = summary.remaining > 0 && summary.retrying == 0 && summary.delivered > 0;
            let in_budget = finished.saturating_sub(started) < budget;
            if !(self.again.get() || more && in_budget) {
                return Ok(());
            }
        }
    }

    /// A `pg:` lane, through Hyperdrive binding `name` (the `postgres` feature).
    async fn deliver_to_postgres(
        &self,
        model: Option<&Model>,
        name: &str,
        lane: &Lane,
    ) -> LaneReport {
        #[cfg(feature = "postgres")]
        {
            let setup = model.map_or(&[][..], |model| model.setup(name));
            let schema = Schema { dialect: Dialect::Postgres, setup };
            crate::postgres::apply_lane(&self.env, name, &schema, lane, self.config.call_timeout)
                .await
        }
        #[cfg(not(feature = "postgres"))]
        {
            let _ = (model, name);
            let error = "this Worker was built without gesta-cloudflare's `postgres` feature";
            console_error!("lane {}: {error}", lane.target);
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
        if roll(faults.fail_delivery) {
            return LaneReport::failed(lane, "injected fault: delivery failed", true);
        }
        if roll(faults.overloaded) {
            return LaneReport::unavailable(lane, "injected fault: the target is overloaded");
        }
        let model = self.model().ok();
        let target = model.as_ref().and_then(|model| model.parse_target(&lane.target));
        match target {
            Some(Target::Object(_)) => {}
            Some(Target::Binding { kind: BindingKind::Queue, name }) => {
                let report =
                    queues::send_lane(&self.env, &name, lane, self.config.call_timeout).await;
                return if report.failure.is_none() && roll(faults.lose_ack) {
                    LaneReport::failed(lane, "injected fault: acknowledgement lost", true)
                } else {
                    report
                };
            }
            Some(Target::Binding { kind: BindingKind::Sql(Dialect::Sqlite), name }) => {
                let setup = model.as_ref().map_or(&[][..], |model| model.setup(&name));
                let schema = Schema { dialect: Dialect::Sqlite, setup };
                let timeout = self.config.call_timeout;
                let report = d1::apply_lane(&self.env, &name, &schema, lane, timeout).await;
                return if report.failure.is_none() && roll(faults.lose_ack) {
                    LaneReport::failed(lane, "injected fault: acknowledgement lost", true)
                } else {
                    report
                };
            }
            Some(Target::Binding { kind: BindingKind::Sql(Dialect::Postgres), name }) => {
                let report = self.deliver_to_postgres(model.as_deref(), &name, lane).await;
                return if report.failure.is_none() && roll(faults.lose_ack) {
                    LaneReport::failed(lane, "injected fault: acknowledgement lost", true)
                } else {
                    report
                };
            }
            Some(to @ (Target::Sink(_) | Target::Keeper(_))) => {
                let Some(model) = model.as_deref() else {
                    return LaneReport::unavailable(lane, "the model did not build");
                };
                let handlers = match self.load_handlers(model) {
                    Ok(handlers) => handlers,
                    // A deployment mistake: no attempt is spent, and a fixed deploy carries on.
                    Err(error) => {
                        console_error!("{from}: lane {}: {error}", lane.target);
                        return LaneReport::unavailable(lane, error);
                    }
                };
                let report = match to {
                    Target::Keeper(_) => compaction::deliver(&handlers, model, lane).await,
                    _ => handlers::deliver(&handlers, model, lane).await,
                };
                return if report.failure.is_none() && roll(faults.lose_ack) {
                    LaneReport::failed(lane, "injected fault: acknowledgement lost", true)
                } else {
                    report
                };
            }
            // R2 buckets are archives and secrets are read, never outbox targets.
            Some(Target::Binding {
                kind: BindingKind::BlobStore | BindingKind::Secret, ..
            })
            | None => {
                return LaneReport::failed(lane, format!("unknown target {}", lane.target), false);
            }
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
            Err(error @ CallError::Overloaded(_)) => {
                LaneReport::unavailable(lane, error.to_string())
            }
            Err(error) => match error.defer() {
                Some(wait) => LaneReport::deferred(lane, error.to_string(), wait),
                None => LaneReport::failed(lane, error.to_string(), error.retryable()),
            },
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
        let (value, wrote) = self.transact(work)?;
        if wrote {
            self.deliveries.applied();
            self.moved();
            self.push();
        }
        Ok((value, wrote))
    }

    /// Run `work` in one storage transaction, its alarm no later than the earliest socket
    /// deadline, or the next try of a push that failed. Returns its value and whether it wrote. Runs no push pass: the pass itself
    /// runs in these.
    fn transact<T: 'static>(
        &self,
        work: impl FnOnce(&DoSql, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<(T, bool), Failure> {
        let object = self.object()?;
        let floor = [self.watch_floor(), self.follow_floor()].into_iter().flatten().min();
        let db = self.sql();
        let written = db.written();
        let storage = self.raw_storage()?;
        let alarms = self.raw_storage()?;
        let inner = object.clone();
        let result = transaction(&storage, alarms, floor, move || work(&db, &inner)).map(
            |(value, alarm)| {
                if let Some(at) = alarm {
                    self.rows.add_alarm();
                    self.armed.set(Some(Some(at)));
                }
                value
            },
        );
        let warnings = object.take_warnings();
        if result.is_ok() {
            for reason in object.take_refused() {
                console_error!("{}: refused {reason}", self.label());
            }
        }
        if let (Ok(_), Some(table)) = (&result, object.take_healed()) {
            console_warn!(
                "{}: {table} was missing, so this call created every table: a group created \
                 too late",
                self.label()
            );
        }
        if result.is_ok() && warnings.dropped_marks > 0 {
            console_warn!(
                "{}: dropped {} marks over the cap of {}: causal order for their targets is no \
                 longer guaranteed",
                self.label(),
                warnings.dropped_marks,
                gesta_core::MAX_MARKS
            );
        }
        if result.is_ok() && warnings.overdue > 0 {
            console_warn!(
                "{}: applied {} parked events out of order: their causes never came",
                self.label(),
                warnings.overdue
            );
        }
        if result.is_ok() && warnings.oversized_parts > 0 {
            console_warn!(
                "{}: recorded {} decided parts past GESTA_MAX_COMMIT_BYTES: a participant \
                 does not refuse what was decided",
                self.label(),
                warnings.oversized_parts
            );
        }
        if result.is_ok() && warnings.undecided > 0 {
            console_warn!(
                "{}: dropped {} copies of removed events that a rewrite could not decide",
                self.label(),
                warnings.undecided
            );
        }
        if let Err(error) = &result {
            // Rolled back: cached schema state may be stale.
            object.rolled_back(error);
            if matches!(error, HostError::Refolding { .. }) {
                // The refold runs in the background; its job must outlive the rollback.
                let (db, at) = (self.sql(), now());
                let inner = object.clone();
                let (storage, alarms) = (self.raw_storage()?, self.raw_storage()?);
                match transaction(&storage, alarms, floor, move || inner.schedule_refold(&db, at)) {
                    Ok((_, Some(at))) => {
                        self.rows.add_alarm();
                        self.armed.set(Some(Some(at)));
                    }
                    Ok((_, None)) => {}
                    Err(error) => {
                        console_error!("{}: cannot schedule the refold: {error}", self.label())
                    }
                }
            }
        }
        Ok((result?, written.get() > 0))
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

    /// After a drain: local steps (timers, saga steps) and the decision jobs, then the
    /// background jobs, each bounded per alarm. A refold first (commands wait for it), then
    /// backfill discovery, a view key's merge and archiving, while time is left. Each
    /// reschedules itself if unfinished.
    async fn background(&self) -> Result<(), Failure> {
        let started = now();
        self.local_steps()?;
        self.decision_jobs().await?;
        let archive = self.archive()?;
        self.refold(archive.as_ref()).await?;
        let budget = u64::try_from(self.config.drain_budget.as_millis()).unwrap_or(u64::MAX);
        self.discover(archive.as_ref(), started, budget).await?;
        self.merge(started, budget).await?;
        if let Some(archive) = archive.as_ref() {
            while now().saturating_sub(started) < budget {
                if !self.archive_segment(archive).await? {
                    break;
                }
            }
        }
        // After archiving: a rewrite waits for a pending segment to seal.
        self.rewrite(archive.as_ref(), started, budget).await?;
        // After a rewrite, which it waits for; before the garbage a removal leaves.
        self.compact(archive.as_ref(), started, budget).await?;
        if let Some(archive) = archive.as_ref() {
            while now().saturating_sub(started) < budget {
                if !self.collect_garbage(archive).await? {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Up to `refold_pages` pages of a rewrite while time is left. A page is up to five
    /// steps: its segment read, the keys its replacements seal under fetched, its transaction,
    /// and for a segment it changed, the new generation written and then swapped in. A call that
    /// fails (an archive read or write, a key object) backs the job off; a step that panics ends
    /// the rewrite failed, since a pure handler panics the same way at every retry.
    async fn rewrite(
        &self,
        archive: Option<&R2Archive>,
        started: Millis,
        budget: Millis,
    ) -> Result<(), Failure> {
        let mut keys = Rc::new(SealKeys::default());
        for _ in 0..self.config.limits.refold_pages.max(1) {
            if now().saturating_sub(started) >= budget {
                return Ok(());
            }
            let mut fetched: Option<Rc<(SegmentRef, Option<Vec<u8>>)>> = None;
            let mut asked = false;
            loop {
                let (at, page, given) = (now(), fetched.clone(), keys.clone());
                let step = self
                    .key_tx(true, move |db, object| {
                        let page =
                            page.as_deref().map(|(segment, bytes)| (segment, bytes.as_deref()));
                        object.rewrite_step(db, page, &given, at)
                    })
                    .await;
                let step = match step {
                    Ok(step) => step,
                    Err(Failure::Host(HostError::Archive(problem))) => {
                        return self.rewrite_later(&problem);
                    }
                    Err(Failure::Host(HostError::Panicked(panic))) => {
                        console_error!("{}: the rewrite panicked: {panic}", self.label());
                        let at = now();
                        return self.tx(move |db, object| object.rewrite_panicked(db, &panic, at));
                    }
                    Err(failure) => return Err(failure),
                };
                match step {
                    RewriteStep::More => break,
                    RewriteStep::Idle | RewriteStep::Done => return Ok(()),
                    // Keys asked again with keys in hand: try the page at the next alarm.
                    RewriteStep::Keys(_) if asked => return Ok(()),
                    RewriteStep::Keys(subjects) => match self.fetch_named(&subjects, true).await {
                        Ok(given) => (keys, asked) = (Rc::new(given), true),
                        Err(failure) => return self.rewrite_later(&failure.describe()),
                    },
                    // Another segment asked for right after one was given: the next page.
                    RewriteStep::Fetch(_) if fetched.is_some() => break,
                    RewriteStep::Fetch(segment) => {
                        let Some(archive) = archive else {
                            return self.rewrite_later("archived history, but no archive bound");
                        };
                        match archive.get(&segment.key).await {
                            Ok(bytes) => fetched = Some(Rc::new((segment, bytes))),
                            Err(error) => return self.rewrite_later(&error.to_string()),
                        }
                    }
                    RewriteStep::Put(put) => {
                        let Some(archive) = archive else {
                            return self.rewrite_later("archived history, but no archive bound");
                        };
                        let written =
                            archive.put(&put.segment.key, put.bytes.clone(), put.sha256()).await;
                        if let Err(error) = written {
                            return self.rewrite_later(&error.to_string());
                        }
                        let at = now();
                        self.tx(move |db, object| object.rewrite_swap(db, &put, at))?;
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    /// A call a rewrite's step needed failed: the step is taken again later.
    fn rewrite_later(&self, problem: &str) -> Result<(), Failure> {
        console_error!("{}: rewrite step failed, retrying later: {problem}", self.label());
        let at = now();
        self.tx(move |db, object| object.rewrite_retry_later(db, at))
    }

    /// Up to `refold_pages` pages of a compaction while time is left: a page is read (an
    /// archived segment fetched first), handed to the keeper, and then removed. A call that
    /// fails (an archive read, the keeper) backs the job off, and nothing is removed until it
    /// succeeds.
    async fn compact(
        &self,
        archive: Option<&R2Archive>,
        started: Millis,
        budget: Millis,
    ) -> Result<(), Failure> {
        for _ in 0..self.config.limits.refold_pages.max(1) {
            if now().saturating_sub(started) >= budget {
                return Ok(());
            }
            let mut fetched: Option<Rc<(SegmentRef, Option<Vec<u8>>)>> = None;
            let page = loop {
                let (at, page) = (now(), fetched.clone());
                let step = self.tx(move |db, object| {
                    let page = page.as_deref().map(|(segment, bytes)| (segment, bytes.as_deref()));
                    object.compact_step(db, page, at)
                });
                match step {
                    Ok(CompactStep::Idle | CompactStep::Done) => return Ok(()),
                    Ok(CompactStep::More) => break None,
                    Ok(CompactStep::Keep(page)) => break Some(page),
                    // Another segment asked for right after one was given: the next page.
                    Ok(CompactStep::Fetch(_)) if fetched.is_some() => break None,
                    Ok(CompactStep::Fetch(segment)) => {
                        let Some(archive) = archive else {
                            let problem = "archived history, but no archive bound";
                            return self.compact_later(problem, None);
                        };
                        match archive.get(&segment.key).await {
                            Ok(bytes) => fetched = Some(Rc::new((segment, bytes))),
                            Err(error) => return self.compact_later(&error.to_string(), None),
                        }
                    }
                    Err(Failure::Host(error)) => {
                        console_error!("{}: compaction failed: {error}", self.label());
                        let at = now();
                        return self.tx(move |db, object| object.compact_failed(db, &error, at));
                    }
                    Err(failure) => return Err(failure),
                }
            };
            let Some(page) = page else { continue };
            if let Err(KeepError(error)) = self.keep(&page).await {
                return self.compact_later(&error, Some(page));
            }
            let at = now();
            if self.tx(move |db, object| object.compact_removed(db, &page, at))?
                == CompactStep::Done
            {
                return Ok(());
            }
        }
        Ok(())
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

    /// A call the compaction's step needed failed: the step is taken again later.
    fn compact_later(&self, problem: &str, page: Option<RemovedPage>) -> Result<(), Failure> {
        console_error!("{}: compaction step failed, retrying later: {problem}", self.label());
        let (at, problem) = (now(), problem.to_string());
        self.tx(move |db, object| object.compact_retry_later(db, &problem, page.as_ref(), at))
    }

    /// Up to `rows_per_lane` local steps, oldest first, each in a transaction of its own. A step
    /// that fails rolls back and is recorded in another: retried with backoff, or
    /// dead-lettered.
    fn local_steps(&self) -> Result<(), Failure> {
        for _ in 0..self.config.limits.rows_per_lane.max(1) {
            let at = now();
            let due = self.tx(move |db, object| object.due_local(db, at).map(Applied::new))?;
            let Some(lane) = due.into_iter().next() else { return Ok(()) };
            let step_lane = lane.clone();
            let step = self.tx(move |db, object| object.run_local(db, &step_lane, at));
            match step {
                Ok(LocalStep::Handled { .. } | LocalStep::Moved { .. } | LocalStep::Stepped) => {}
                // Not due after all (another alarm ran it): nothing more to do this time.
                Ok(LocalStep::Idle) => return Ok(()),
                Err(failure) => {
                    let error = failure.into_host();
                    let dead =
                        self.tx(move |db, object| object.local_failed(db, &lane, &error, now()))?;
                    if let Some(dead) = dead {
                        console_error!(
                            "{}: dead-lettered a local step for {} after {} attempts: {}",
                            self.label(),
                            dead.target,
                            dead.attempts,
                            dead.error
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Up to `refold_pages` pages of a background refold. An archived page is two steps (the
    /// object names the segment, then folds it once fetched), counted as one page. A page that
    /// cannot be read or folded backs the refold off; it is never skipped.
    async fn refold(&self, archive: Option<&R2Archive>) -> Result<(), Failure> {
        for _ in 0..self.config.limits.refold_pages.max(1) {
            let mut fetched: Option<(SegmentRef, Option<Vec<u8>>)> = None;
            loop {
                let (at, page) = (now(), fetched.take());
                let had_page = page.is_some();
                let step = self.tx(move |db, object| {
                    let page = page.as_ref().map(|(segment, bytes)| (segment, bytes.as_deref()));
                    object.refold(db, page, at)
                });
                let problem = match step {
                    Ok(RefoldStep::Idle | RefoldStep::Done) => return Ok(()),
                    Ok(RefoldStep::More) => break,
                    Ok(RefoldStep::Fetch(_)) if had_page => break,
                    Ok(RefoldStep::Fetch(segment)) => match archive {
                        Some(archive) => match archive.get(&segment.key).await {
                            Ok(bytes) => {
                                fetched = Some((segment, bytes));
                                continue;
                            }
                            Err(error) => error.to_string(),
                        },
                        None => "archived history, but no archive bound".to_string(),
                    },
                    Err(failure) => failure.describe(),
                };
                console_error!("{}: refold step failed, retrying later: {problem}", self.label());
                let at = now();
                return self.tx(move |db, object| object.refold_failed(db, at));
            }
        }
        Ok(())
    }

    /// Discovery while time is left: a page per step, each archived segment read once and kept
    /// while it has pages to route. Discovery pauses itself (a full lane, the storage mark, a
    /// segment it could not read) until a later alarm.
    async fn discover(
        &self,
        archive: Option<&R2Archive>,
        started: Millis,
        budget: Millis,
    ) -> Result<(), Failure> {
        let mut fetched: Option<Rc<(SegmentRef, Option<Vec<u8>>)>> = None;
        while now().saturating_sub(started) < budget {
            let (at, page) = (now(), fetched.clone());
            let step = self.tx(move |db, object| {
                let page = page.as_deref().map(|(segment, bytes)| (segment, bytes.as_deref()));
                object.discover(db, page, at)
            })?;
            match step {
                DiscoverStep::More => {}
                DiscoverStep::Fetch(segment) => {
                    // A segment that cannot be read is passed on as missing: discovery waits it
                    // out, and never skips it.
                    let bytes = match archive {
                        Some(archive) => archive.get(&segment.key).await.unwrap_or_else(|error| {
                            console_error!("{}: archive read failed: {error}", self.label());
                            None
                        }),
                        None => None,
                    };
                    fetched = Some(Rc::new((segment, bytes)));
                }
                DiscoverStep::Idle | DiscoverStep::Done | DiscoverStep::Waiting => break,
            }
        }
        Ok(())
    }

    /// A view key's merge while time is left: a step applies buffered events; a step that needs
    /// a source's next page asks the source (`/pull`) and is taken again with the answer. A
    /// pull that fails defers the merge; it never skips history.
    async fn merge(&self, started: Millis, budget: Millis) -> Result<(), Failure> {
        let mut pulled: Option<Rc<PullAnswer>> = None;
        while now().saturating_sub(started) < budget {
            let (at, answer) = (now(), pulled.take());
            let step = self.tx(move |db, object| object.merge(db, answer.as_deref(), at))?;
            match step {
                MergeStep::More => {}
                MergeStep::Pull(request) => match self.pull(&request).await {
                    Ok(answer) => pulled = Some(Rc::new(answer)),
                    Err(error) => {
                        console_error!(
                            "{}: pull from {} failed, retrying later: {error}",
                            self.label(),
                            request.source
                        );
                        let at = now();
                        self.tx(move |db, object| object.pull_failed(db, at))?;
                        break;
                    }
                },
                MergeStep::Idle | MergeStep::Done => break,
            }
        }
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
        let at = now();
        let Some(plan) = self.tx(move |db, object| object.plan_archive(db, at))? else {
            return Ok(false);
        };
        let sha256 = plan.sha256();
        let SegmentPlan { segment, bytes } = plan;
        let written = archive.put(&segment.key, bytes, sha256).await;
        let at = now();
        match written {
            Ok(()) => {
                self.tx(move |db, object| object.seal_segment(db, &segment, at))?;
                Ok(true)
            }
            Err(error) => {
                console_error!("{}: archive write failed, retrying later: {error}", self.label());
                self.tx(move |db, object| object.archive_failed(db, at))?;
                Ok(false)
            }
        }
    }

    /// Delete one archive key queued as garbage, if one is due: plan, delete, then remove its
    /// row (or back off). Returns whether it collected one.
    async fn collect_garbage(&self, archive: &R2Archive) -> Result<bool, Failure> {
        let at = now();
        let Some(key) = self.tx(move |db, object| object.plan_garbage(db, at))? else {
            return Ok(false);
        };
        let deleted = archive.delete(&key).await;
        let at = now();
        match deleted {
            Ok(()) => {
                self.tx(move |db, object| object.collected(db, &key))?;
                Ok(true)
            }
            Err(error) => {
                console_error!("{}: archive delete failed, retrying later: {error}", self.label());
                self.tx(move |db, object| object.garbage_failed(db, &key, at))?;
                Ok(false)
            }
        }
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
            Err(error) => console_error!("{}: {error}", self.label()),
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

    /// The object's name for the row log: its id's name, else, for an instance reached by id,
    /// the name its database holds once loaded.
    fn row_name(&self) -> String {
        let loaded = self.object.try_borrow().ok().and_then(|object| object.clone());
        match loaded {
            Some(object) => object.name().to_owned(),
            None => self.label(),
        }
    }

    /// Take what this call wrote and, with `GESTA_ROW_LOG` on, log it. A socket handler writes
    /// nothing, so it leaves the count to the fetch or alarm it may have interleaved with, and
    /// logs only an instance's first call.
    fn log_rows(&self, on: On) {
        let counted = if on == On::Socket { (0, 0) } else { self.rows.take() };
        let fresh = self.fresh.replace(false);
        if self.config.row_log
            && let Some(line) = row_line(&self.row_name(), on, counted, fresh)
        {
            console_log!("{line}");
        }
    }
}
