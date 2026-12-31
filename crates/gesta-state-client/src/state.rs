//! Remote state over the `gesta-state` protocol.
//!
//! A run takes the stage's lease, and a heartbeat thread renews it every TTL / 3 until the
//! session ends. Every write carries the lease's fencing token and a request id; the store refuses
//! any token but the current one, and applies a repeated request once. Requests that get no
//! answer, or a 429 or 5xx, are retried with backoff: every request is idempotent.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread::JoinHandle;
use std::time::Duration;

use futures_util::future::LocalBoxFuture;
use gesta_iac::{Entry, History, Lock, Op, StageAddress, StateStore, StoreError};
use gesta_state::http::{LEASE_HEADER, Method, PROTOCOL_HEADER, REQUEST_HEADER, Request, Response};
use gesta_state::wire::{
    Broken, HistoryPage, Lease, RowsPage, Stages, Summary, TakeLease, Version,
};
use gesta_state::{PROTOCOL, encode_segment};
use serde::de::DeserializeOwned;

/// How long a lease lasts unless renewed.
pub const DEFAULT_TTL: Duration = Duration::from_secs(60);

/// Attempts per request, with backoff from 100 ms doubling to 2 s between them.
const ATTEMPTS: u32 = 6;

/// Carries the store's requests. [`HttpTransport`] is the real one; tests run the store in
/// process.
pub trait StateTransport {
    /// Send one request, without retrying. `Err` means no answer came: the request may or may
    /// not have taken effect.
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>>;

    /// Wait before retrying.
    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'static, ()>;
}

/// Makes a transport. Each lease's heartbeat thread calls it to make its own, on the thread's own
/// runtime.
pub type Connect = Arc<dyn Fn() -> Box<dyn StateTransport> + Send + Sync>;

/// The state service over HTTPS.
pub struct HttpTransport {
    base: String,
    client: Result<reqwest::Client, String>,
}

impl HttpTransport {
    /// A transport to the state service at `base`.
    pub fn new(base: &str) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| e.without_url().to_string());
        Self { base: base.trim_end_matches('/').to_owned(), client }
    }

    /// Makes an [`HttpTransport`] to `base` wherever it is called.
    pub fn connect(base: &str) -> Connect {
        let base = base.to_owned();
        Arc::new(move || Box::new(Self::new(&base)))
    }
}

impl fmt::Debug for HttpTransport {
    // Never the URL: it can identify an account.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HttpTransport")
    }
}

impl StateTransport for HttpTransport {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        Box::pin(async move {
            let client = self.client.as_ref().map_err(Clone::clone)?;
            let method = match request.method {
                Method::Get => reqwest::Method::GET,
                Method::Post => reqwest::Method::POST,
                Method::Put => reqwest::Method::PUT,
                Method::Delete => reqwest::Method::DELETE,
                Method::Other => return Err("unsupported method".to_owned()),
            };
            let mut builder = client.request(method, format!("{}{}", self.base, request.target()));
            for (name, value) in &request.headers {
                builder = builder.header(name, value);
            }
            let response = builder
                .body(request.body.clone())
                .send()
                .await
                .map_err(|e| e.without_url().to_string())?;
            let status = response.status().as_u16();
            let content_type = response
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            let body = response.bytes().await.map_err(|e| e.without_url().to_string())?.to_vec();
            Ok(Response { status, content_type, body })
        })
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// Send `request`, retrying a lost answer, a 429 or a 5xx. Returns the last answer, or the last
/// failure to get one.
pub(crate) async fn exchange(
    transport: &dyn StateTransport,
    request: &Request,
) -> Result<Response, String> {
    let mut wait = Duration::from_millis(100);
    let mut last = Err("no attempt was made".to_owned());
    for attempt in 0..ATTEMPTS {
        if attempt > 0 {
            transport.sleep(wait).await;
            wait = (wait * 2).min(Duration::from_secs(2));
        }
        last = transport.send(request).await;
        match &last {
            Ok(response) if response.status == 429 || response.status >= 500 => {}
            Ok(_) => return last,
            Err(_) => {}
        }
    }
    last
}

/// A client of a `gesta-state` service.
pub struct DurableStateStore {
    transport: Box<dyn StateTransport>,
    heartbeat: Connect,
    token: Arc<str>,
    ttl: Duration,
    leases: RefCell<BTreeMap<StageAddress, Held>>,
}

/// A lease this client holds.
struct Held {
    token: u64,
    nonce: String,
    requests: Cell<u64>,
}

impl fmt::Debug for DurableStateStore {
    // Never the token.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableStateStore").field("ttl", &self.ttl).finish_non_exhaustive()
    }
}

impl DurableStateStore {
    /// A client sending requests through `transport`; heartbeat threads make their own with
    /// `heartbeat`. `token` is the store's `GESTA_STATE_TOKEN`.
    pub fn new(
        transport: impl StateTransport + 'static,
        heartbeat: Connect,
        token: impl Into<String>,
    ) -> Self {
        Self {
            transport: Box::new(transport),
            heartbeat,
            token: Arc::from(token.into()),
            ttl: DEFAULT_TTL,
            leases: RefCell::new(BTreeMap::new()),
        }
    }

    /// A client of the state service at `url`.
    pub fn http(url: &str, token: impl Into<String>) -> Self {
        Self::new(HttpTransport::new(url), HttpTransport::connect(url), token)
    }

    /// Take leases for `ttl` (1 s to 10 min; the store refuses others). The heartbeat renews
    /// every third of it.
    #[must_use]
    pub fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// The protocol the store speaks: one call without the token, which also tells whether a
    /// service answers at all (`None`: nothing there).
    pub async fn version(&self) -> Result<Option<u32>, StoreError> {
        let request = Request::new(Method::Get, "/v1/version");
        match exchange(&*self.transport, &request).await {
            Ok(response) if response.status == 200 => {
                let version: Version =
                    serde_json::from_slice(&response.body).map_err(|_| StoreError::Corrupt {
                        at: at(&request),
                        message: "not a state service's answer".into(),
                    })?;
                Ok(Some(version.protocol))
            }
            Ok(response) if response.status == 404 => Ok(None),
            outcome => Err(refusal(&"the state store", &request, outcome)),
        }
    }

    /// Check authenticated access after deployment. Only a missing inventory route (404)
    /// returns `false`. A rejected token or invalid page is an error.
    pub async fn inventory_ready(&self) -> Result<bool, StoreError> {
        let request = self.stages_request(None, 1);
        let outcome = exchange(&*self.transport, &request).await;
        if matches!(&outcome, Ok(response) if response.status == 404) {
            return Ok(false);
        }
        Self::decode_stages(&request, outcome)?;
        Ok(true)
    }

    /// One page of the stages that have ever taken a lease, in name order, after `after`
    /// (`STACK/STAGE`), and the `after` of the next page when more follow.
    pub async fn stages(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<StageAddress>, Option<String>), StoreError> {
        let request = self.stages_request(after, limit);
        Self::decode_stages(&request, exchange(&*self.transport, &request).await)
    }

    fn stages_request(&self, after: Option<&str>, limit: usize) -> Request {
        let mut request = Request::new(Method::Get, "/v1/stages")
            .header("authorization", format!("Bearer {}", self.token))
            .header(PROTOCOL_HEADER, PROTOCOL.to_string())
            .query("limit", limit);
        if let Some(after) = after {
            request = request.query("after", after);
        }
        request
    }

    fn decode_stages(
        request: &Request,
        outcome: Result<Response, String>,
    ) -> Result<(Vec<StageAddress>, Option<String>), StoreError> {
        let response = match outcome {
            Ok(response) if response.status == 200 => response,
            outcome => return Err(refusal(&"the state store", request, outcome)),
        };
        let page: Stages = serde_json::from_slice(&response.body).map_err(|_| {
            StoreError::Corrupt { at: at(request), message: "invalid stage index".into() }
        })?;
        let stages = page
            .stages
            .into_iter()
            .map(|name| {
                StageAddress::in_default(&name.stack, &name.stage)
                    .map_err(|e| StoreError::Corrupt { at: at(request), message: e.to_string() })
            })
            .collect::<Result<_, _>>()?;
        Ok((stages, page.next))
    }

    /// What `stage` holds: its rows, its live lease's holder and expiry, and its moved marker.
    pub async fn summary(&self, stage: &StageAddress) -> Result<Summary, StoreError> {
        self.json(stage, &self.request(Method::Get, stage, "/summary")?).await
    }

    fn request(
        &self,
        method: Method,
        stage: &StageAddress,
        rest: &str,
    ) -> Result<Request, StoreError> {
        stage.require_default()?;
        let path = format!("/v1/s/{}/{}{rest}", stage.stack_name(), stage.stage());
        Ok(Request::new(method, path)
            .header("authorization", format!("Bearer {}", self.token))
            .header(PROTOCOL_HEADER, PROTOCOL.to_string()))
    }

    /// Send `request`: a success or 404 is returned, anything else becomes the error it means.
    async fn call(&self, stage: &StageAddress, request: &Request) -> Result<Response, StoreError> {
        match exchange(&*self.transport, request).await {
            Ok(response) if (200..300).contains(&response.status) || response.status == 404 => {
                Ok(response)
            }
            outcome => Err(refusal(stage, request, outcome)),
        }
    }

    async fn json<T: DeserializeOwned>(
        &self,
        stage: &StageAddress,
        request: &Request,
    ) -> Result<T, StoreError> {
        let response = self.call(stage, request).await?;
        if response.status != 200 {
            return Err(refusal(stage, request, Ok(response)));
        }
        serde_json::from_slice(&response.body).map_err(|_| StoreError::Corrupt {
            at: at(request),
            message: "invalid state service response".into(),
        })
    }

    /// A write under the stage's lease, with a fresh request id.
    async fn write(
        &self,
        stage: &StageAddress,
        method: Method,
        rest: &str,
        body: &[u8],
    ) -> Result<(), StoreError> {
        let request = self.request(method, stage, rest)?;
        let (token, id) = {
            let leases = self.leases.borrow();
            let held = leases
                .get(stage)
                .ok_or_else(|| StoreError::LeaseLost { stage: stage.to_string(), holder: None })?;
            let n = held.requests.get() + 1;
            held.requests.set(n);
            (held.token, format!("{}-{n}", held.nonce))
        };
        let request = request
            .header(LEASE_HEADER, token.to_string())
            .header(REQUEST_HEADER, id)
            .body(body.to_vec());
        let response = self.call(stage, &request).await?;
        match response.status {
            204 | 200 => Ok(()),
            _ => Err(refusal(stage, &request, Ok(response))),
        }
    }
}

/// Where a request went, for errors: its method and path, never the store's URL.
fn at(request: &Request) -> String {
    format!("{} {} on the state store", request.method, request.path)
}

/// The error an answer (or its absence) means.
fn refusal(
    stage: &dyn fmt::Display,
    request: &Request,
    outcome: Result<Response, String>,
) -> StoreError {
    let response = match outcome {
        Ok(response) => response,
        // A transport error can include the endpoint or request headers.
        Err(_) => return StoreError::Io { at: at(request), message: "no answer".into() },
    };
    let body = response.error_body();
    // A server's free-form message may echo credentials. Use only protocol fields.
    let kind = body.as_ref().map_or("", |b| b.error.as_str());
    match (response.status, kind) {
        (401, _) => StoreError::Unauthorized,
        (426, _) => StoreError::Protocol { ours: PROTOCOL, theirs: body.and_then(|b| b.protocol) },
        (409, "lease_held") => StoreError::Locked {
            stage: stage.to_string(),
            holder: body.and_then(|b| b.holder).unwrap_or_else(|| "an unknown holder".into()),
            at: "the state store".into(),
        },
        (409, "lease_lost") => {
            StoreError::LeaseLost { stage: stage.to_string(), holder: body.and_then(|b| b.holder) }
        }
        (status, _) => StoreError::Io { at: at(request), message: format!("HTTP {status}") },
    }
}

fn nonce() -> Result<String, StoreError> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| StoreError::Io {
        at: "the state store".into(),
        message: format!("cannot make a nonce: {e}"),
    })?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

impl StateStore for DurableStateStore {
    async fn lock(&self, stage: &StageAddress, holder: &str) -> Result<Lock<'_>, StoreError> {
        let take = self.request(Method::Post, stage, "/lease")?;
        let nonce = nonce()?;
        let ttl_ms = u64::try_from(self.ttl.as_millis()).unwrap_or(u64::MAX);
        let take =
            take.json(&TakeLease { holder: holder.to_owned(), nonce: nonce.clone(), ttl_ms });
        let lease: Lease = self.json(stage, &take).await?;
        let lease_path = format!("/lease/{}", lease.token);
        let release = self.request(Method::Delete, stage, &lease_path)?;
        let heartbeat = match Heartbeat::start(
            self.heartbeat.clone(),
            self.request(Method::Put, stage, &lease_path)?,
            release.clone(),
            self.ttl / 3,
        ) {
            Ok(heartbeat) => heartbeat,
            Err(e) => {
                let _ = self.call(stage, &release).await;
                return Err(StoreError::Io {
                    at: "the state store".into(),
                    message: format!("cannot start the lease's heartbeat: {e}"),
                });
            }
        };
        self.leases
            .borrow_mut()
            .insert(stage.clone(), Held { token: lease.token, nonce, requests: Cell::new(0) });
        let heartbeat = Rc::new(RefCell::new(Some(heartbeat)));
        let (dropped, closed) = (heartbeat.clone(), heartbeat);
        let (on_drop, on_close) = (stage.clone(), stage.clone());
        Ok(Lock::new(move || {
            self.leases.borrow_mut().remove(&on_drop);
            if let Some(heartbeat) = dropped.borrow_mut().take() {
                heartbeat.release();
            }
        })
        .with_close(move || {
            Box::pin(async move {
                self.leases.borrow_mut().remove(&on_close);
                let heartbeat = closed.borrow_mut().take();
                if let Some(heartbeat) = heartbeat {
                    heartbeat.stop();
                }
                self.call(&on_close, &release).await.map(|_| ())
            })
        }))
    }

    async fn list(&self, stage: &StageAddress) -> Result<BTreeMap<String, Vec<u8>>, StoreError> {
        let mut rows = BTreeMap::new();
        let mut after: Option<String> = None;
        loop {
            let mut request = self.request(Method::Get, stage, "/rows")?;
            if let Some(after) = &after {
                request = request.query("after", after);
            }
            let page: RowsPage = self.json(stage, &request).await?;
            rows.extend(page.rows.into_iter().map(|row| (row.fqn, row.bytes)));
            match page.next {
                Some(next) => after = Some(next),
                None => return Ok(rows),
            }
        }
    }

    async fn put(&self, stage: &StageAddress, fqn: &str, row: &[u8]) -> Result<(), StoreError> {
        self.write(stage, Method::Put, &format!("/rows/{}", encode_segment(fqn)), row).await
    }

    async fn delete(&self, stage: &StageAddress, fqn: &str) -> Result<(), StoreError> {
        self.write(stage, Method::Delete, &format!("/rows/{}", encode_segment(fqn)), &[]).await
    }

    async fn keyring(&self, stage: &StageAddress) -> Result<Option<Vec<u8>>, StoreError> {
        let request = self.request(Method::Get, stage, "/keyring")?;
        let response = self.call(stage, &request).await?;
        Ok((response.status == 200).then_some(response.body))
    }

    async fn put_keyring(&self, stage: &StageAddress, keyring: &[u8]) -> Result<(), StoreError> {
        self.write(stage, Method::Put, "/keyring", keyring).await
    }

    async fn outputs(&self, stage: &StageAddress) -> Result<Option<Vec<u8>>, StoreError> {
        let request = self.request(Method::Get, stage, "/outputs")?;
        let response = self.call(stage, &request).await?;
        Ok((response.status == 200).then_some(response.body))
    }

    async fn put_outputs(&self, stage: &StageAddress, record: &[u8]) -> Result<(), StoreError> {
        self.write(stage, Method::Put, "/outputs", record).await
    }

    async fn delete_outputs(&self, stage: &StageAddress) -> Result<(), StoreError> {
        self.write(stage, Method::Delete, "/outputs", &[]).await
    }

    async fn moved(&self, stage: &StageAddress) -> Result<Option<String>, StoreError> {
        let request = self.request(Method::Get, stage, "/moved")?;
        let response = self.call(stage, &request).await?;
        if response.status != 200 {
            return Ok(None);
        }
        String::from_utf8(response.body).map(Some).map_err(|_| StoreError::Corrupt {
            at: at(&request),
            message: "the moved marker is not UTF-8".into(),
        })
    }

    async fn set_moved(&self, stage: &StageAddress, to: Option<&str>) -> Result<(), StoreError> {
        match to {
            Some(to) => self.write(stage, Method::Put, "/moved", to.as_bytes()).await,
            None => self.write(stage, Method::Delete, "/moved", &[]).await,
        }
    }

    async fn migrated(&self, stage: &StageAddress, from: &str) -> Result<(), StoreError> {
        self.write(stage, Method::Put, "/migrated", from.as_bytes()).await
    }

    async fn force_unlock(&self, stage: &StageAddress) -> Result<Option<String>, StoreError> {
        // An id of its own, so a retry after a lost answer still names the holder it broke.
        let request =
            self.request(Method::Delete, stage, "/lease")?.header(REQUEST_HEADER, nonce()?);
        let broken: Broken = self.json(stage, &request).await?;
        Ok(broken.holder)
    }

    async fn history(
        &self,
        stage: &StageAddress,
        before: Option<u64>,
        limit: usize,
    ) -> Result<Option<History>, StoreError> {
        let mut request = self
            .request(Method::Get, stage, "/history")?
            .query("limit", limit.clamp(1, gesta_state::stage::PAGE_ROWS));
        if let Some(before) = before {
            request = request.query("before", before);
        }
        let page: HistoryPage = self.json(stage, &request).await?;
        let mut entries = Vec::with_capacity(page.entries.len());
        for entry in page.entries {
            let op = Op::parse(&entry.op).ok_or_else(|| StoreError::Corrupt {
                at: at(&request),
                message: format!("log entry {} has an unknown op {}", entry.seq, entry.op),
            })?;
            entries.push(Entry {
                seq: entry.seq,
                at_ms: entry.at,
                holder: entry.holder,
                op,
                fqn: entry.fqn,
                bytes: entry.bytes,
            });
        }
        Ok(Some(History { entries, next: page.next, restorable_from: page.restorable_from }))
    }

    async fn reseal_entry(
        &self,
        stage: &StageAddress,
        seq: u64,
        bytes: &[u8],
    ) -> Result<(), StoreError> {
        self.write(stage, Method::Put, &format!("/history/{seq}"), bytes).await
    }
}

enum Signal {
    /// End the heartbeat; the client releases the lease itself.
    Stop,
    /// Release the lease, then end.
    Release,
}

/// Renews a lease every TTL / 3 from its own thread, with its own runtime and transport, so a
/// run that blocks its own thread (a build, a prompt) keeps its lease.
struct Heartbeat {
    signals: Sender<Signal>,
    thread: Option<JoinHandle<()>>,
}

impl Heartbeat {
    fn start(
        connect: Connect,
        renew: Request,
        release: Request,
        every: Duration,
    ) -> std::io::Result<Self> {
        let (signals, received) = mpsc::channel();
        let thread = std::thread::Builder::new().name("gesta-lease".into()).spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread().enable_all().build()
            else {
                return;
            };
            runtime.block_on(beat(&*connect(), &received, &renew, &release, every));
        })?;
        Ok(Self { signals, thread: Some(thread) })
    }

    fn stop(mut self) {
        self.finish(Signal::Stop);
    }

    fn release(mut self) {
        self.finish(Signal::Release);
    }

    fn finish(&mut self, signal: Signal) {
        let _ = self.signals.send(signal);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Heartbeat {
    fn drop(&mut self) {
        self.finish(Signal::Release);
    }
}

async fn beat(
    transport: &dyn StateTransport,
    received: &Receiver<Signal>,
    renew: &Request,
    release: &Request,
    every: Duration,
) {
    loop {
        match received.recv_timeout(every) {
            Err(RecvTimeoutError::Timeout) => {
                // A lost lease ends the heartbeat; the run's next write reports it.
                if matches!(exchange(transport, renew).await, Ok(r) if r.status == 409) {
                    return;
                }
            }
            Ok(Signal::Stop) => return,
            Ok(Signal::Release) | Err(RecvTimeoutError::Disconnected) => {
                let _ = exchange(transport, release).await;
                return;
            }
        }
    }
}
