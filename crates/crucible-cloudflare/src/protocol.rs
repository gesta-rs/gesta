//! How the Worker front and objects talk: JSON over `stub.fetch`, every call raced against a
//! timeout. (Rust Durable Objects cannot be JS-RPC targets.)

use std::{pin::pin, time::Duration};

use crucible_core::{Json, SendMeta};
use crucible_host::HostError;
use futures_util::future::{Either, select};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use worker::{Delay, Headers, Method, Request, RequestInit, Response, Stub, wasm_bindgen::JsValue};

/// Origin of requests to objects. Objects ignore it; only the path matters.
const ORIGIN: &str = "https://object.crucible";

pub(crate) const COMMAND: &str = "/command";
pub(crate) const RECORD: &str = "/record";
pub(crate) const DELIVER: &str = "/deliver";
pub(crate) const READ: &str = "/read";
pub(crate) const EVENTS: &str = "/events";
pub(crate) const DEAD: &str = "/dead";
pub(crate) const PENDING: &str = "/pending";
pub(crate) const STORAGE: &str = "/storage";

/// The body of every non-2xx response, from objects and from the front.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    pub error: String,
    /// Whether sending the same request again could succeed.
    pub retryable: bool,
    /// "Not yet": retry after this many ms ([`HostError::defer`]); also sent as `Retry-After`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defer: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RecordRequest {
    pub events: Vec<Json>,
    pub meta: SendMeta,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Pending {
    pub pending: u64,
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
    #[error("{error} (status {status})")]
    Status { status: u16, error: String, retryable: bool, defer: Option<u64> },
    #[error("unreadable response: {0}")]
    Decode(String),
}

impl CallError {
    pub fn retryable(&self) -> bool {
        match self {
            CallError::Timeout(_) | CallError::Transport(_) => true,
            CallError::Status { retryable, .. } => *retryable,
            CallError::Decode(_) => false,
        }
    }

    /// The status the front answers with.
    pub fn status(&self) -> u16 {
        match self {
            CallError::Timeout(_) | CallError::Transport(_) => 503,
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

/// The status an object answers a failed request with.
pub fn status_of(error: &HostError) -> u16 {
    use crucible_core::KitError;
    match error {
        HostError::InvalidCommandId(_)
        | HostError::ClockDrift { .. }
        | HostError::WrongMessage { .. }
        | HostError::Kit(KitError::Decode { .. } | KitError::UnknownCommand { .. }) => 400,
        HostError::UnknownObject(_) => 404,
        HostError::Conflict { .. } | HostError::CommandIdReused { .. } => 409,
        HostError::TooLarge { .. } => 413,
        HostError::StorageFull { .. } => 507,
        HostError::Sql(_) | HostError::Archive(_) | HostError::Refolding { .. } => 503,
        HostError::Kit(_)
        | HostError::Identity { .. }
        | HostError::SchemaTooNew { .. }
        | HostError::Corrupt(_)
        | HostError::Panicked(_) => 500,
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
pub(crate) async fn call<B: Serialize, R: DeserializeOwned>(
    stub: &Stub,
    method: Method,
    path: &str,
    body: Option<&B>,
    timeout: Duration,
) -> Result<R, CallError> {
    let request =
        build_request(method, path, body).map_err(|e| CallError::Transport(e.to_string()))?;
    let exchange = async {
        let mut response = stub.fetch_with_request(request).await?;
        let status = response.status_code();
        let text = response.text().await?;
        Ok::<_, worker::Error>((status, text))
    };
    let (status, text) = match select(pin!(exchange), pin!(Delay::from(timeout))).await {
        Either::Left((result, _)) => result.map_err(|e| CallError::Transport(e.to_string()))?,
        Either::Right(((), _)) => return Err(CallError::Timeout(timeout.as_millis())),
    };
    if (200..300).contains(&status) {
        return serde_json::from_str(&text)
            .map_err(|e| CallError::Decode(format!("{e}: {text:.200}")));
    }
    let (error, retryable, defer) = match serde_json::from_str::<ErrorBody>(&text) {
        Ok(body) => (body.error, body.retryable, body.defer),
        Err(_) => (format!("{text:.200}"), status >= 500, None),
    };
    Err(CallError::Status { status, error, retryable, defer })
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
