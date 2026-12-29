//! How the Worker front and objects talk: JSON over `stub.fetch`, every call raced against a
//! timeout. (Rust Durable Objects cannot be JS-RPC targets.)
//! The front verifies consistency tokens before it sends a request. Only trusted claims cross
//! this boundary. Objects return the stored claims, never a signature tied to a deployment key.

use std::{pin::pin, time::Duration};

use futures_util::future::{Either, select};
use gesta_core::{Json, SendMeta};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use worker::{
    Delay, Headers, Method, Request, RequestInit, Response, Stub, js_sys::Reflect,
    wasm_bindgen::JsValue,
};

/// Origin of requests to objects. Objects ignore it; only the path matters.
const ORIGIN: &str = "https://object.gesta";

pub(crate) const COMMAND: &str = "/command";
pub(crate) const RECORD: &str = "/record";
pub(crate) const DELIVER: &str = "/deliver";
pub(crate) const READ: &str = "/read";
pub(crate) const EVENTS: &str = "/events";
/// Open a watch: the client's upgrade request, passed through ([`forward`]).
pub(crate) const WATCH: &str = "/watch";
pub(crate) const DEAD: &str = "/dead";
pub(crate) const PENDING: &str = "/pending";
pub(crate) const STORAGE: &str = "/storage";
/// A merge key asks a source for its next page of history ([`gesta_host::PullRequest`]).
pub(crate) const PULL: &str = "/pull";
/// A run: start it, or another round over a complete one (the admin route).
pub(crate) const BEGIN: &str = "/begin";
/// Close a completed rewrite run without sending its input.
pub(crate) const CLOSE: &str = "/close";
/// A run: where it stands.
pub(crate) const RUN: &str = "/run";
/// Wake an object (an aggregate upgrades, lists itself and starts any discovery it needs).
pub(crate) const TOUCH: &str = "/touch";
/// A subject's holder (a key object or an aggregate) opens boxes sealed under it
/// ([`gesta_host::Object::reveal`]).
pub(crate) const REVEAL: &str = "/reveal";
/// A key object's key, made on first use ([`gesta_host::Object::key_get`]): answered as
/// [`gesta_host::KeyAnswer`], wrapped by the vault's root.
pub(crate) const KEY: &str = "/key";
/// A key object forgets its subject ([`gesta_host::Object::key_forget`]).
pub(crate) const FORGET: &str = "/forget";
/// A client's decision, at its primary, which drives it ([`gesta_host::decision::drive`]):
/// answered as a command is.
pub(crate) const DECIDE: &str = "/decide";
/// A decision's read of a participant ([`gesta_host::Object::decision_read`]).
pub(crate) const DECISION_READ: &str = "/decision/read";
/// A participant prepares its part of an attempt ([`gesta_host::Object::prepare_decision`]).
pub(crate) const PREPARE: &str = "/prepare";
/// A participant asks the primary what became of an attempt
/// ([`gesta_host::Object::decision_outcome`]).
pub(crate) const OUTCOME: &str = "/outcome";
/// Rewrite an aggregate instance's history ([`gesta_host::Object::rewrite`]): answered as
/// [`gesta_host::RewriteResponse`].
pub(crate) const REWRITE: &str = "/rewrite";
/// `POST` rolls an aggregate instance up; `GET` answers how its compaction stands.
pub(crate) const COMPACT: &str = "/compact";
/// A source: whether a projection has its events through `?seq=` (`?projection=`, `?wait=`),
/// answered as [`gesta_host::Projected`] ([`gesta_host::Object::projected`]).
pub(crate) const PROJECTED: &str = "/projected";
/// A source: replay or skip the entry its lane to a handler stopped behind (`?projection=`,
/// `?action=replay|skip`; [`gesta_host::Object::resume_lane`]).
pub(crate) const RESUME: &str = "/resume";
/// A relay joins a view key, or the root of a split view's key asks a partition where it stands
/// ([`gesta_host::follow::Follow`]), answered as [`gesta_host::follow::Followed`].
pub(crate) const FOLLOW: &str = "/follow";
/// A view key sends a relay where it stands ([`gesta_host::follow::Standing`]), answered as
/// [`gesta_host::follow::Pushed`].
pub(crate) const PUSH: &str = "/push";
/// A partition reports to its root ([`gesta_host::follow::Report`]).
pub(crate) const REPORT: &str = "/report";
/// A view key's relays and partitions ([`gesta_host::follow::HotStatus`]).
pub(crate) const HOT: &str = "/hot";
/// Most object ids one touch request takes.
pub const MAX_TOUCH_IDS: usize = 100;

/// The coordinator's operator requests. Shard and holder RPCs use a separate route and body.
pub(crate) const VAULT_ADMIN: &str = "/vault/admin";
pub(crate) const VAULT_RPC: &str = "/vault/rpc";

pub(crate) fn coordinator(model: &str) -> String {
    format!("{model}.vault:rotation")
}

pub use gesta_host::http::ErrorBody;
pub(crate) use gesta_host::http::{Bootstrap, VaultAdmin};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RecordRequest {
    pub events: Vec<Json>,
    pub meta: SendMeta,
}

/// Boxes sealed under the subject of the object asked ([`REVEAL`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RevealBoxes {
    pub boxes: Vec<String>,
}

/// The attempt a participant asks about ([`OUTCOME`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct OutcomeRequest {
    pub tx: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Pending {
    pub pending: u64,
}

/// Whether a touched object exists ([`gesta_host::Object::touch`]).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct TouchAnswer {
    pub touched: bool,
}

/// An object's storage in use, as `databaseSize` reports it.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Storage {
    pub bytes: u64,
}

/// Why a call to an object failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallError {
    #[error("no response within {0} ms")]
    Timeout(u128),
    #[error("transport: {0}")]
    Transport(String),
    /// Cloudflare refused the call: the object has more requests waiting than it takes.
    #[error("overloaded: {0}")]
    Overloaded(String),
    #[error("{error} (status {status})")]
    Status { status: u16, error: String, retryable: bool, defer: Option<u64> },
    #[error("unreadable response: {0}")]
    Decode(String),
}

impl CallError {
    /// Why the platform did not deliver a call: Cloudflare sets `overloaded` on the error it
    /// throws for an object that has too many requests waiting.
    fn transport(error: &worker::Error) -> Self {
        let thrown = match error {
            worker::Error::UnknownJsError { original, .. } => {
                Reflect::get(original, &JsValue::from_str("overloaded")).ok()
            }
            _ => None,
        };
        match thrown.is_some_and(|overloaded| overloaded.is_truthy()) {
            true => CallError::Overloaded(error.to_string()),
            false => CallError::Transport(error.to_string()),
        }
    }

    pub fn retryable(&self) -> bool {
        match self {
            CallError::Timeout(_) | CallError::Transport(_) | CallError::Overloaded(_) => true,
            CallError::Status { retryable, .. } => *retryable,
            CallError::Decode(_) => false,
        }
    }

    /// The status the front answers with.
    pub fn status(&self) -> u16 {
        match self {
            CallError::Timeout(_) | CallError::Transport(_) | CallError::Overloaded(_) => 503,
            CallError::Status { status, .. } => *status,
            CallError::Decode(_) => 502,
        }
    }

    /// The object said "not yet": retry after this many ms, without counting an attempt.
    pub fn defer(&self) -> Option<u64> {
        match self {
            CallError::Status { defer, .. } => *defer,
            _ => None,
        }
    }
}

pub(crate) fn error_response(
    status: u16,
    error: &str,
    retryable: bool,
    defer: Option<u64>,
) -> worker::Result<Response> {
    let body = ErrorBody { error: error.to_string(), retryable, defer };
    let response = Response::from_json(&body)?.with_status(status);
    if let Some(ms) = defer {
        response.headers().set("retry-after", &ms.div_ceil(1_000).to_string())?;
    }
    Ok(response)
}

pub(crate) fn json_response(value: &impl Serialize, status: u16) -> worker::Result<Response> {
    Ok(Response::from_json(value)?.with_status(status))
}

/// Call an object: `path` with an optional JSON body, expecting a 2xx JSON answer within `timeout`.
pub(crate) fn call<B: Serialize, R: DeserializeOwned>(
    stub: &Stub,
    method: Method,
    path: &str,
    body: Option<&B>,
    timeout: Duration,
) -> impl Future<Output = Result<R, CallError>> {
    exchange(
        stub,
        method,
        path,
        body,
        timeout,
        #[cfg(feature = "local-observe")]
        None,
    )
}

// Pending, held and contended all cross the private object boundary as 503.
// The local fixture carries just the missing class, never an error message.
#[cfg(feature = "local-observe")]
pub(crate) const DECISION_HEADER: &str = "x-gesta-local-decision";

pub(crate) async fn exchange<B: Serialize, R: DeserializeOwned>(
    stub: &Stub,
    method: Method,
    path: &str,
    body: Option<&B>,
    timeout: Duration,
    #[cfg(feature = "local-observe")] decision: Option<&mut Option<gesta_host::observe::Outcome>>,
) -> Result<R, CallError> {
    let request =
        build_request(method, path, body).map_err(|e| CallError::Transport(e.to_string()))?;
    let exchange = async {
        let mut response = stub.fetch_with_request(request).await?;
        let status = response.status_code();
        let text = response.text().await?;
        #[cfg(feature = "local-observe")]
        if status == 503
            && let Some(decision) = decision
        {
            use gesta_host::observe::Outcome;
            *decision = match response.headers().get(DECISION_HEADER).ok().flatten().as_deref() {
                Some("pending") => Some(Outcome::Pending),
                Some("conflict") => Some(Outcome::Conflict),
                _ => None,
            };
        }
        Ok::<_, worker::Error>((status, text))
    };
    let (status, text) = match select(pin!(exchange), pin!(Delay::from(timeout))).await {
        Either::Left((result, _)) => result.map_err(|e| CallError::transport(&e))?,
        Either::Right(((), _)) => return Err(CallError::Timeout(timeout.as_millis())),
    };
    if (200..300).contains(&status) {
        // A receipt may contain private claims. Never echo the response into an error.
        return serde_json::from_str(&text).map_err(|e| CallError::Decode(e.to_string()));
    }
    let (error, retryable, defer) = match serde_json::from_str::<ErrorBody>(&text) {
        Ok(body) => (body.error, body.retryable, body.defer),
        Err(_) => (format!("{text:.200}"), status >= 500, None),
    };
    Err(CallError::Status { status, error, retryable, defer })
}

/// Whether `req` asks for a WebSocket (`Upgrade: websocket`).
pub(crate) fn upgrades(req: &Request) -> bool {
    let upgrade = req.headers().get("upgrade").ok().flatten();
    upgrade.is_some_and(|value| value.eq_ignore_ascii_case("websocket"))
}

/// Pass a client's request through to an object at `path`, its headers with it (a WebSocket
/// upgrade's `Upgrade` and `Sec-WebSocket-*`), and return the object's answer untouched: a `101`
/// with its socket, or a refusal.
pub(crate) async fn forward(
    stub: &Stub,
    req: &Request,
    path: &str,
    timeout: Duration,
) -> Result<Response, CallError> {
    let mut init = RequestInit::new();
    init.with_method(Method::Get).with_headers(req.headers().clone());
    let request = Request::new_with_init(&format!("{ORIGIN}{path}"), &init)
        .map_err(|e| CallError::Transport(e.to_string()))?;
    match select(pin!(stub.fetch_with_request(request)), pin!(Delay::from(timeout))).await {
        Either::Left((answer, _)) => answer.map_err(|e| CallError::transport(&e)),
        Either::Right(((), _)) => Err(CallError::Timeout(timeout.as_millis())),
    }
}

fn build_request<B: Serialize>(
    method: Method,
    path: &str,
    body: Option<&B>,
) -> worker::Result<Request> {
    let mut init = RequestInit::new();
    init.with_method(method);
    if let Some(body) = body {
        let headers = Headers::new();
        headers.set("content-type", "application/json")?;
        init.with_headers(headers)
            .with_body(Some(JsValue::from_str(&serde_json::to_string(body)?)));
    }
    Request::new_with_init(&format!("{ORIGIN}{path}"), &init)
}
