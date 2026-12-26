//! The Cloudflare REST API: account-scoped requests, the `{success, errors, result}` envelope,
//! retries and pagination, over a [`Transport`] that tests can replace.

use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;
use std::time::Duration;

use futures_util::future::LocalBoxFuture;
use serde::Deserialize;
use serde_json::Value as Json;

/// The API's base URL.
pub const API_BASE: &str = "https://api.cloudflare.com/client/v4";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
    Put,
    Patch,
    Delete,
}

impl fmt::Display for Method {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
        })
    }
}

/// One file of a multipart body.
#[derive(Clone, PartialEq, Eq)]
pub struct Part {
    pub name: String,
    pub file_name: Option<String>,
    pub content_type: String,
    pub bytes: Vec<u8>,
}

impl fmt::Debug for Part {
    // Never the bytes: a Worker's metadata part carries its secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Part({:?}, {}, {} bytes)", self.name, self.content_type, self.bytes.len())
    }
}

#[derive(Clone, PartialEq)]
pub enum Body {
    Empty,
    Json(Json),
    Multipart(Vec<Part>),
    /// A query to the GraphQL Analytics API. The transport adds the account's tag as
    /// `accountTag` when the query uses it.
    GraphQl {
        query: String,
        variables: Json,
    },
}

impl fmt::Debug for Body {
    // Never what it holds: a Worker's version carries its secrets as JSON, as other bodies
    // carry passwords and keys.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(f, "Empty"),
            Self::Json(json) => write!(f, "Json({} bytes)", json.to_string().len()),
            Self::Multipart(parts) => write!(f, "Multipart({parts:?})"),
            Self::GraphQl { query, .. } => write!(f, "GraphQl({} bytes)", query.len()),
        }
    }
}

/// What a request's `path` follows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Base {
    /// `/accounts/{account}`: every endpoint but a zone's.
    #[default]
    Account,
    /// The API's root, for `/zones` and `/zones/{zone}/…`. The transport filters a listing of
    /// zones to the account.
    Zones,
}

/// A request to the API. `path` follows `/accounts/{account}` unless the request is
/// [`zoned`](Request::zoned), so the account id never appears in requests or errors built from
/// them.
#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    pub method: Method,
    pub path: String,
    pub query: Vec<(String, String)>,
    pub body: Body,
    pub base: Base,
}

impl Request {
    fn new(method: Method, path: impl Into<String>, body: Body) -> Self {
        Self { method, path: path.into(), query: Vec::new(), body, base: Base::Account }
    }

    /// A request whose path follows the API's root and starts with `/zones`: zones are not
    /// under an account.
    #[must_use]
    pub fn zoned(mut self) -> Self {
        self.base = Base::Zones;
        self
    }

    /// The path as errors show it: a zone's id left out.
    fn shown_path(&self) -> String {
        match (self.base, self.path.strip_prefix("/zones/")) {
            (Base::Zones, Some(rest)) => match rest.split_once('/') {
                Some((_, tail)) => format!("/zones/{{zone}}/{tail}"),
                None => "/zones/{zone}".to_owned(),
            },
            _ => self.path.clone(),
        }
    }

    pub fn get(path: impl Into<String>) -> Self {
        Self::new(Method::Get, path, Body::Empty)
    }

    pub fn delete(path: impl Into<String>) -> Self {
        Self::new(Method::Delete, path, Body::Empty)
    }

    /// A DELETE with a JSON body (deleting R2 objects by key).
    pub fn delete_json(path: impl Into<String>, json: Json) -> Self {
        Self::new(Method::Delete, path, Body::Json(json))
    }

    pub fn post(path: impl Into<String>, json: Json) -> Self {
        Self::new(Method::Post, path, Body::Json(json))
    }

    pub fn put(path: impl Into<String>, json: Json) -> Self {
        Self::new(Method::Put, path, Body::Json(json))
    }

    pub fn patch(path: impl Into<String>, json: Json) -> Self {
        Self::new(Method::Patch, path, Body::Json(json))
    }

    pub fn multipart(method: Method, path: impl Into<String>, parts: Vec<Part>) -> Self {
        Self::new(method, path, Body::Multipart(parts))
    }

    /// A query to the GraphQL Analytics API (`POST /client/v4/graphql`, not account-scoped).
    /// A query that declares `$accountTag` gets the account's tag from the transport, so the
    /// account id never appears in the request, its errors or its logs.
    pub fn graphql(query: impl Into<String>, variables: Json) -> Self {
        Self::new(Method::Post, "/graphql", Body::GraphQl { query: query.into(), variables })
    }

    #[must_use]
    pub fn query(mut self, name: &str, value: impl ToString) -> Self {
        self.query.push((name.to_owned(), value.to_string()));
        self
    }
}

/// What came back: the status, the JSON body (`null` if it was not JSON), and any
/// `Retry-After` hint.
#[derive(Clone, Debug, PartialEq)]
pub struct Response {
    pub status: u16,
    pub body: Json,
    pub retry_after: Option<Duration>,
}

/// Carries requests to the API. [`Http`] is the real one; tests use a fake cloud.
pub trait Transport {
    /// Send one request, without retrying. `Err` means no response was received (the request
    /// may or may not have taken effect).
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>>;

    /// Wait before retrying.
    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'static, ()>;

    /// Fetch fresh completion evidence from this Worker's admin route. A transport without
    /// access to that route cannot retire roots. Never send the Cloudflare API token.
    fn vault_status<'a>(
        &'a self,
        _url: &'a str,
        _key: &'a gesta_iac::Secret,
    ) -> LocalBoxFuture<'a, Result<Json, String>> {
        Box::pin(async { Err("vault status unavailable".into()) })
    }
}

/// One entry of the envelope's `errors`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Message {
    #[serde(default)]
    pub code: u32,
    #[serde(default)]
    pub message: String,
    /// Structured detail some errors carry: an `exports` refusal (code 100402) lists each class's
    /// reason in `meta.details`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Json>,
}

/// A request that did not succeed, after any retries.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub struct ApiError {
    pub method: Method,
    pub path: String,
    /// The HTTP status, or 0 if no response was received.
    pub status: u16,
    pub errors: Vec<Message>,
    /// An earlier attempt of this request got no answer, so it may have taken effect: a create
    /// refused because the name is taken may have been refused because of that attempt.
    pub unanswered: bool,
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}: ", self.method, self.path)?;
        if self.status == 0 {
            f.write_str("no response")?;
        } else {
            write!(f, "HTTP {}", self.status)?;
        }
        for (i, e) in self.errors.iter().enumerate() {
            let sep = if i == 0 { ": " } else { "; " };
            if e.code == 0 {
                write!(f, "{sep}{}", e.message)?;
            } else {
                write!(f, "{sep}[{}] {}", e.code, e.message)?;
            }
            // Each class's reason an `exports` refusal gives.
            let details = e.meta.as_ref().and_then(|m| m.get("details")?.as_array());
            for detail in details.into_iter().flatten() {
                let text = |key: &str| detail.get(key).and_then(Json::as_str).unwrap_or_default();
                write!(f, "; [{}] {}: {}", text("scenario"), text("class"), text("message"))?;
                if let Some(suggestion) = detail.get("suggestion").and_then(Json::as_str) {
                    write!(f, " ({suggestion})")?;
                }
            }
        }
        Ok(())
    }
}

impl ApiError {
    /// Whether the request may have taken effect although it failed: no attempt was answered, or
    /// an earlier one was not.
    pub fn may_have_taken_effect(&self) -> bool {
        self.status == 0 || self.unanswered
    }

    pub fn has_code(&self, code: u32) -> bool {
        self.errors.iter().any(|e| e.code == code)
    }

    pub fn is_not_found(&self) -> bool {
        self.status == 404
    }

    /// Whether any error message contains `text` (case-insensitive), for errors whose codes
    /// are not documented.
    pub fn mentions(&self, text: &str) -> bool {
        let text = text.to_ascii_lowercase();
        self.errors.iter().any(|e| e.message.to_ascii_lowercase().contains(&text))
    }
}

impl From<ApiError> for gesta_iac::ProviderError {
    fn from(e: ApiError) -> Self {
        Self::new(e.to_string())
    }
}

/// How failed requests are retried: throttling (429, code 971), server errors (5xx) and
/// requests that got no response, with exponential backoff and jitter. Retrying a request that
/// may have taken effect is safe because providers look for what an earlier attempt made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retry {
    /// Retries after the first attempt.
    pub retries: u32,
    pub base: Duration,
    pub cap: Duration,
    /// The longest `Retry-After` honoured.
    pub hint_cap: Duration,
}

impl Default for Retry {
    fn default() -> Self {
        Self {
            retries: 6,
            base: Duration::from_millis(250),
            cap: Duration::from_secs(5),
            hint_cap: Duration::from_secs(60),
        }
    }
}

impl Retry {
    /// No retries (for tests that inject every failure themselves).
    pub fn none() -> Self {
        Self { retries: 0, ..Self::default() }
    }

    fn delay(&self, attempt: u32, hint: Option<Duration>) -> Duration {
        if let Some(hint) = hint {
            return hint.min(self.hint_cap);
        }
        let exp = self.base.saturating_mul(1u32.checked_shl(attempt).unwrap_or(u32::MAX));
        // Up to 1/8 extra, from the clock: enough to spread concurrent retries apart.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos());
        let jitter = exp / 8 * (nanos % 1000) / 1000;
        (exp + jitter).min(self.cap)
    }
}

/// Set `key` on a JSON object (built with `json!`, so always an object).
pub(crate) fn set(object: &mut Json, key: &str, value: Json) {
    if let Some(map) = object.as_object_mut() {
        map.insert(key.to_owned(), value);
    }
}

/// Workers' "an unknown error occurred", which a retry gets past.
const UNKNOWN_ERROR: u32 = 10013;

fn retryable(request: &Request, response: Option<&Response>) -> bool {
    // Workers KV numbers its own errors: there, 10013 is "namespace not found".
    let kv = request.path.starts_with("/storage/kv/");
    match response {
        None => true,
        Some(r) => {
            r.status == 429
                || r.status >= 500
                || errors_of(&r.body)
                    .iter()
                    .any(|e| e.code == 971 || (e.code == UNKNOWN_ERROR && !kv))
        }
    }
}

fn errors_of(body: &Json) -> Vec<Message> {
    body.get("errors")
        .and_then(|e| serde_json::from_value::<Vec<Message>>(e.clone()).ok())
        .unwrap_or_default()
}

struct Inner {
    transport: Box<dyn Transport>,
    retry: Retry,
    /// The account's workers.dev subdomain, once looked up (Cloudflare throttles repeats).
    subdomain: RefCell<Option<String>>,
    /// The account's zones, once listed: a run reads them for each route and custom domain.
    zones: RefCell<Option<Vec<crate::zones::Zone>>>,
    admin_key: RefCell<Option<gesta_iac::Secret>>,
}

/// A Cloudflare account's API. Cheap to clone; clones share the transport.
#[derive(Clone)]
pub struct Api {
    inner: Rc<Inner>,
}

impl fmt::Debug for Api {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Api").field("retry", &self.inner.retry).finish_non_exhaustive()
    }
}

impl Api {
    pub fn new(transport: impl Transport + 'static) -> Self {
        Self::with_retry(transport, Retry::default())
    }

    pub fn with_retry(transport: impl Transport + 'static, retry: Retry) -> Self {
        Self {
            inner: Rc::new(Inner {
                transport: Box::new(transport),
                retry,
                subdomain: RefCell::new(None),
                zones: RefCell::new(None),
                admin_key: RefCell::new(None),
            }),
        }
    }

    /// The account named by `CLOUDFLARE_ACCOUNT_ID`, with the token in `CLOUDFLARE_API_TOKEN`.
    /// Missing variables are reported by the first request, so commands that make none (such
    /// as `plan`) work without them.
    pub fn from_env() -> Self {
        Self::new(Http::from_env())
    }

    /// Set the bearer credential for checking a vault rotation before dropping older roots.
    /// [`crate::Runner`] supplies this through its configured secret sources.
    pub fn set_admin_key(&self, key: gesta_iac::Secret) {
        self.inner.admin_key.replace(Some(key));
    }

    pub(crate) async fn vault_status(&self, url: &str) -> Result<Json, gesta_iac::ProviderError> {
        let key = self.inner.admin_key.borrow().clone().ok_or_else(|| {
            gesta_iac::ProviderError::new("retiring vault roots requires the Worker's admin key")
        })?;
        self.inner.transport.vault_status(url, &key).await.map_err(|_| {
            gesta_iac::ProviderError::new("cannot verify vault rotation with the running Worker")
        })
    }

    /// Send `request`, retrying as [`Retry`] says, and return the whole response body.
    pub async fn send(&self, request: &Request) -> Result<Json, ApiError> {
        self.send_with_retry(request, self.inner.retry).await
    }

    /// A name-based destructive request must not retry without checking ownership again.
    pub(crate) async fn send_once(&self, request: &Request) -> Result<Json, ApiError> {
        self.send_with_retry(request, Retry::none()).await
    }

    async fn send_with_retry(&self, request: &Request, retry: Retry) -> Result<Json, ApiError> {
        let mut attempt = 0;
        let mut unanswered = false;
        loop {
            let response = self.inner.transport.send(request).await;
            let ok = response.as_ref().ok();
            if let Some(r) = ok
                && (200..300).contains(&r.status)
                && r.body.get("success").and_then(Json::as_bool) != Some(false)
            {
                return Ok(r.body.clone());
            }
            if attempt < retry.retries && retryable(request, ok) {
                unanswered |= response.is_err();
                let delay = retry.delay(attempt, ok.and_then(|r| r.retry_after));
                self.inner.transport.sleep(delay).await;
                attempt += 1;
                continue;
            }
            return Err(match response {
                Ok(r) => ApiError {
                    method: request.method,
                    path: request.shown_path(),
                    status: r.status,
                    errors: errors_of(&r.body),
                    unanswered,
                },
                Err(message) => ApiError {
                    method: request.method,
                    path: request.shown_path(),
                    status: 0,
                    errors: vec![Message { code: 0, message, meta: None }],
                    unanswered,
                },
            });
        }
    }

    /// Send `request` and return the envelope's `result`.
    pub async fn call(&self, request: &Request) -> Result<Json, ApiError> {
        let mut body = self.send(request).await?;
        Ok(body.get_mut("result").map(Json::take).unwrap_or(Json::Null))
    }

    /// Every item of a list endpoint, following page numbers or cursors. Pages hold 100 items
    /// unless `request` sets its own `per_page` (zones take at most 50).
    pub async fn list(&self, request: &Request) -> Result<Vec<Json>, ApiError> {
        let mut items = Vec::new();
        let mut page = 1u32;
        let mut cursor: Option<String> = None;
        let sized = request.query.iter().any(|(name, _)| name == "per_page");
        // A bound, in case an endpoint keeps answering with a next page.
        for _ in 0..200 {
            let mut paged = request.clone();
            match &cursor {
                Some(cursor) => paged = paged.query("cursor", cursor),
                None if sized => paged = paged.query("page", page),
                None => paged = paged.query("page", page).query("per_page", 100),
            }
            let body = self.send(&paged).await?;
            let batch = body.get("result").and_then(Json::as_array).cloned().unwrap_or_default();
            let empty = batch.is_empty();
            items.extend(batch);
            let info = body.get("result_info");
            if let Some(next) =
                info.and_then(|i| i.get("cursor")).and_then(Json::as_str).filter(|c| !c.is_empty())
            {
                if cursor.as_deref() == Some(next) || empty {
                    break;
                }
                cursor = Some(next.to_owned());
                continue;
            }
            let total = info.and_then(|i| i.get("total_pages")).and_then(Json::as_u64);
            match total {
                Some(total) if u64::from(page) < total && !empty => page += 1,
                _ => break,
            }
        }
        Ok(items)
    }

    /// The account's workers.dev subdomain (looked up once per `Api`).
    pub async fn workers_subdomain(&self) -> Result<String, ApiError> {
        if let Some(subdomain) = self.inner.subdomain.borrow().clone() {
            return Ok(subdomain);
        }
        let request = Request::get("/workers/subdomain");
        let result = self.call(&request).await?;
        let Some(subdomain) = result.get("subdomain").and_then(Json::as_str).map(str::to_owned)
        else {
            return Err(ApiError {
                method: request.method,
                path: request.path,
                status: 404,
                errors: vec![Message {
                    code: 0,
                    message: "this account has no workers.dev subdomain; choose one in the \
                              Cloudflare dashboard (Workers & Pages), then deploy again"
                        .into(),
                    meta: None,
                }],
                unanswered: false,
            });
        };
        *self.inner.subdomain.borrow_mut() = Some(subdomain.clone());
        Ok(subdomain)
    }

    /// The zones a run already listed, kept for its later lookups.
    pub(crate) fn listed_zones(&self) -> &RefCell<Option<Vec<crate::zones::Zone>>> {
        &self.inner.zones
    }

    pub(crate) async fn pause(&self, duration: Duration) {
        self.inner.transport.sleep(duration).await;
    }
}

/// The real transport: HTTPS to [`API_BASE`] with a bearer token.
pub struct Http {
    client: reqwest::Client,
    base: String,
    token: Option<String>,
    account: Option<String>,
}

impl fmt::Debug for Http {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Http")
            .field("base", &self.base)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("account", &self.account.as_ref().map(|_| "<redacted>"))
            .finish_non_exhaustive()
    }
}

impl Http {
    pub fn new(token: Option<String>, account: Option<String>) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .user_agent(concat!("gesta-iac-cloudflare/", env!("CARGO_PKG_VERSION")))
            .build()
            .unwrap_or_default();
        Self { client, base: API_BASE.to_owned(), token, account }
    }

    pub fn from_env() -> Self {
        let var = |name| std::env::var(name).ok().filter(|v: &String| !v.is_empty());
        Self::new(var("CLOUDFLARE_API_TOKEN"), var("CLOUDFLARE_ACCOUNT_ID"))
    }

    async fn exchange(&self, request: &Request) -> Result<Response, String> {
        let (Some(token), Some(account)) = (&self.token, &self.account) else {
            return Err(
                "set CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID to reach Cloudflare".into()
            );
        };
        let url = self.url(account, request);
        let method = match request.method {
            Method::Get => reqwest::Method::GET,
            Method::Post => reqwest::Method::POST,
            Method::Put => reqwest::Method::PUT,
            Method::Patch => reqwest::Method::PATCH,
            Method::Delete => reqwest::Method::DELETE,
        };
        let mut builder = self
            .client
            .request(method, url)
            .bearer_auth(token)
            .query(&Self::query(account, request));
        match &request.body {
            Body::Empty => {}
            Body::Json(json) => {
                builder = builder
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(json.to_string());
            }
            Body::GraphQl { query, variables } => {
                builder = builder
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(graphql_body(query, variables, account).to_string());
            }
            Body::Multipart(parts) => {
                let mut form = reqwest::multipart::Form::new();
                for part in parts {
                    let mut file = reqwest::multipart::Part::bytes(part.bytes.clone())
                        .mime_str(&part.content_type)
                        .map_err(|e| format!("content type {}: {e}", part.content_type))?;
                    if let Some(name) = &part.file_name {
                        file = file.file_name(name.clone());
                    }
                    form = form.part(part.name.clone(), file);
                }
                builder = builder.multipart(form);
            }
        }
        // `without_url`: the URL holds the account id.
        let response = builder.send().await.map_err(|e| e.without_url().to_string())?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(Duration::from_secs);
        let text = response.text().await.map_err(|e| e.without_url().to_string())?;
        let body = serde_json::from_str(&text).unwrap_or(Json::Null);
        Ok(Response { status, body, retry_after })
    }
}

impl Http {
    /// The URL `request` goes to: account-scoped, except a GraphQL query and a zone's.
    fn url(&self, account: &str, request: &Request) -> String {
        match (&request.body, request.base) {
            (Body::GraphQl { .. }, _) => format!("{}/graphql", self.base),
            (_, Base::Zones) => format!("{}{}", self.base, request.path),
            (_, Base::Account) => format!("{}/accounts/{account}{}", self.base, request.path),
        }
    }

    /// The query `request` goes with. A listing of zones is filtered to the account here, so
    /// the request itself never holds the account id.
    fn query(account: &str, request: &Request) -> Vec<(String, String)> {
        let mut query = request.query.clone();
        if request.base == Base::Zones && request.path == "/zones" {
            query.push(("account.id".to_owned(), account.to_owned()));
        }
        query
    }
}

/// A GraphQL request body, with the account's tag added when the query declares it.
fn graphql_body(query: &str, variables: &Json, account: &str) -> Json {
    let mut variables =
        if variables.is_object() { variables.clone() } else { serde_json::json!({}) };
    if query.contains("$accountTag") {
        set(&mut variables, "accountTag", Json::String(account.to_owned()));
    }
    serde_json::json!({ "query": query, "variables": variables })
}

impl Transport for Http {
    fn vault_status<'a>(
        &'a self,
        url: &'a str,
        key: &'a gesta_iac::Secret,
    ) -> LocalBoxFuture<'a, Result<Json, String>> {
        Box::pin(async move {
            crate::admin::rotation_status(url, key.reveal().map_err(|e| e.to_string())?).await
        })
    }

    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        Box::pin(self.exchange(request))
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::VecDeque;

    use serde_json::json;

    use super::*;

    #[test]
    fn a_request_never_prints_what_its_body_holds() {
        let version =
            json!({ "bindings": [{ "type": "secret_text", "name": "KEY", "text": "s3cret" }] });
        let request = Request::post("/workers/workers/w/versions", version);
        let shown = format!("{request:?}");
        assert!(!shown.contains("s3cret") && !shown.contains("KEY"), "{shown}");
        assert!(shown.contains("Json(") && shown.contains("bytes"), "{shown}");
    }

    #[test]
    fn an_exports_refusal_shows_each_class_reason() {
        let body = json!({ "success": false, "errors": [{
            "code": 100402,
            "message": "Durable Object exports reconciliation failed",
            "meta": { "details": [
                { "class": "Legacy", "scenario": "tombstone_delete_class_still_in_code",
                  "message": "remove the class from code first",
                  "suggestion": "stop exporting Legacy" },
                { "class": "W", "scenario": "transferred_pending_not_found",
                  "message": "the target does not expect W" },
            ] },
        }] });
        let error = ApiError {
            method: Method::Put,
            path: "/workers/scripts/s".into(),
            status: 400,
            errors: errors_of(&body),
            unanswered: false,
        };
        assert_eq!(
            error.to_string(),
            "PUT /workers/scripts/s: HTTP 400: [100402] Durable Object exports reconciliation \
             failed; [tombstone_delete_class_still_in_code] Legacy: remove the class from code \
             first (stop exporting Legacy); [transferred_pending_not_found] W: the target does not \
             expect W"
        );
    }

    /// Answers from a script, recording requests and sleeps.
    #[derive(Default)]
    struct Scripted {
        answers: RefCell<VecDeque<Result<Response, String>>>,
        seen: Rc<RefCell<Vec<Request>>>,
        slept: Rc<RefCell<Vec<Duration>>>,
    }

    impl Transport for Scripted {
        fn send<'a>(&'a self, r: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
            self.seen.borrow_mut().push(r.clone());
            let answer = self.answers.borrow_mut().pop_front().unwrap();
            Box::pin(async move { answer })
        }
        fn sleep(&self, d: Duration) -> LocalBoxFuture<'static, ()> {
            self.slept.borrow_mut().push(d);
            Box::pin(async {})
        }
    }

    fn ok(body: Json) -> Result<Response, String> {
        Ok(Response { status: 200, body, retry_after: None })
    }

    fn status(status: u16, body: Json) -> Result<Response, String> {
        Ok(Response { status, body, retry_after: None })
    }

    #[test]
    fn throttling_and_server_errors_are_retried_and_client_errors_are_not() {
        let t = Scripted::default();
        let (seen, slept) = (t.seen.clone(), t.slept.clone());
        t.answers.borrow_mut().extend([
            Ok(Response {
                status: 429,
                body: Json::Null,
                retry_after: Some(Duration::from_secs(3)),
            }),
            status(503, Json::Null),
            Err("connection reset".into()),
            ok(json!({ "success": true, "result": { "id": "x" } })),
            status(
                400,
                json!({ "success": false, "errors": [{ "code": 7502, "message": "exists" }] }),
            ),
        ]);
        let api = Api::new(t);
        let result = pollster::block_on(api.call(&Request::get("/d1/database/x"))).unwrap();
        assert_eq!(result, json!({ "id": "x" }));
        assert_eq!(seen.borrow().len(), 4);
        let slept = slept.borrow().clone();
        assert_eq!(slept[0], Duration::from_secs(3), "Retry-After is honoured");
        assert!(slept[1] >= Duration::from_millis(500) && slept[2] >= Duration::from_secs(1));

        let error =
            pollster::block_on(api.call(&Request::post("/d1/database", json!({})))).unwrap_err();
        assert_eq!(error.status, 400);
        assert!(error.has_code(7502) && error.mentions("EXISTS"));
        assert_eq!(error.to_string(), "POST /d1/database: HTTP 400: [7502] exists");
        assert_eq!(seen.borrow().len(), 5, "a 400 is not retried");
    }

    #[test]
    fn retries_give_up_and_report_what_went_wrong() {
        let t = Scripted::default();
        t.answers.borrow_mut().extend([Err("timed out".to_string()), Err("timed out".to_string())]);
        let api = Api::with_retry(t, Retry { retries: 1, ..Retry::default() });
        let error = pollster::block_on(api.send(&Request::get("/queues"))).unwrap_err();
        assert_eq!(error.to_string(), "GET /queues: no response: timed out");
        // `success: false` with a 200 is a failure too.
        let t = Scripted::default();
        t.answers.borrow_mut().push_back(ok(json!({ "success": false, "errors": [] })));
        let error = pollster::block_on(Api::new(t).send(&Request::get("/x"))).unwrap_err();
        assert_eq!(error.status, 200);
    }

    #[test]
    fn lists_follow_pages_and_cursors() {
        let t = Scripted::default();
        let seen = t.seen.clone();
        t.answers.borrow_mut().extend([
            ok(json!({ "result": [1, 2], "result_info": { "page": 1, "total_pages": 2 } })),
            ok(json!({ "result": [3], "result_info": { "page": 2, "total_pages": 2 } })),
        ]);
        let api = Api::new(t);
        let items = pollster::block_on(api.list(&Request::get("/queues"))).unwrap();
        assert_eq!(items, [json!(1), json!(2), json!(3)]);
        assert!(seen.borrow()[1].query.contains(&("page".into(), "2".into())));

        let t = Scripted::default();
        let seen = t.seen.clone();
        t.answers.borrow_mut().extend([
            ok(json!({ "result": ["a"], "result_info": { "cursor": "c1" } })),
            ok(json!({ "result": ["b"], "result_info": { "cursor": "" } })),
        ]);
        let items = pollster::block_on(Api::new(t).list(&Request::get("/x"))).unwrap();
        assert_eq!(items, [json!("a"), json!("b")]);
        assert!(seen.borrow()[1].query.contains(&("cursor".into(), "c1".into())));
    }

    #[test]
    fn debug_output_hides_credentials_and_upload_contents() {
        let http = Http::new(Some("tok-123".into()), Some("acct-456".into()));
        let shown = format!("{http:?}");
        assert!(!shown.contains("tok-123") && !shown.contains("acct-456"), "{shown}");
        let part = Part {
            name: "metadata".into(),
            file_name: None,
            content_type: "application/json".into(),
            bytes: br#"{"bindings":[{"type":"secret_text","text":"s3cret"}]}"#.to_vec(),
        };
        let shown = format!("{:?}", Request::multipart(Method::Put, "/x", vec![part]));
        assert!(!shown.contains("s3cret"), "{shown}");
    }

    #[test]
    fn a_graphql_query_goes_to_the_analytics_endpoint_with_the_accounts_tag() {
        let http = Http::new(Some("t".into()), Some("acct".into()));
        let query = Request::graphql(
            "query ($accountTag: string!) { viewer { __typename } }",
            json!({ "date": "2026-12-19" }),
        );
        assert_eq!(query.path, "/graphql");
        assert_eq!(http.url("acct", &query), format!("{API_BASE}/graphql"));
        assert_eq!(
            http.url("acct", &Request::get("/queues")),
            format!("{API_BASE}/accounts/acct/queues")
        );
        let Body::GraphQl { query: text, variables } = &query.body else { panic!("{query:?}") };
        let body = graphql_body(text, variables, "acct");
        assert_eq!(body["variables"], json!({ "date": "2026-12-19", "accountTag": "acct" }));
        assert_eq!(body["query"], json!(text));
    }

    #[test]
    fn a_query_that_names_no_account_gets_no_tag() {
        let body = graphql_body("{ __schema { types { name } } }", &json!({}), "acct");
        assert_eq!(body["variables"], json!({}));
    }

    #[test]
    fn a_zoned_request_leaves_the_account_and_a_zone_listing_is_filtered_to_it() {
        let http = Http::new(Some("token".into()), Some("acct".into()));
        let listing = Request::get("/zones").query("per_page", 50).zoned();
        assert_eq!(http.url("acct", &listing), format!("{API_BASE}/zones"));
        assert_eq!(
            Http::query("acct", &listing),
            [
                ("per_page".to_owned(), "50".to_owned()),
                ("account.id".to_owned(), "acct".to_owned())
            ]
        );
        // The request itself never holds the account id.
        assert!(!format!("{listing:?}").contains("acct"));

        let routes = Request::get("/zones/z1/workers/routes").zoned();
        assert_eq!(http.url("acct", &routes), format!("{API_BASE}/zones/z1/workers/routes"));
        assert!(Http::query("acct", &routes).is_empty());
        // An account's own endpoint is not filtered, whatever its path.
        assert!(Http::query("acct", &Request::get("/zones")).is_empty());
    }

    #[test]
    fn an_error_from_a_zone_leaves_its_id_out() {
        let t = Scripted::default();
        t.answers.borrow_mut().extend([
            status(
                404,
                json!({ "success": false, "errors": [{ "code": 10009, "message": "gone" }] }),
            ),
            status(
                403,
                json!({ "success": false, "errors": [{ "code": 10000, "message": "no" }] }),
            ),
        ]);
        let api = Api::with_retry(t, Retry::none());
        let route = Request::get("/zones/0123abcd/workers/routes/r1").zoned();
        let error = pollster::block_on(api.call(&route)).unwrap_err();
        assert_eq!(
            error.to_string(),
            "GET /zones/{zone}/workers/routes/r1: HTTP 404: [10009] gone"
        );
        let error = pollster::block_on(api.call(&Request::get("/zones").zoned())).unwrap_err();
        assert_eq!(error.to_string(), "GET /zones: HTTP 403: [10000] no");
    }

    #[test]
    fn a_missing_kv_namespace_is_not_retried_as_workers_unknown_error_is() {
        let missing = || {
            status(404, json!({ "success": false, "errors": [{ "code": 10013, "message": "x" }] }))
        };
        let t = Scripted::default();
        let seen = t.seen.clone();
        t.answers.borrow_mut().extend([missing(), missing(), ok(json!({ "success": true }))]);
        let api = Api::new(t);
        let error =
            pollster::block_on(api.call(&Request::get("/storage/kv/namespaces/n1"))).unwrap_err();
        assert!(error.is_not_found() && error.has_code(10013));
        assert_eq!(seen.borrow().len(), 1, "KV's 10013 is an answer");
        pollster::block_on(api.call(&Request::get("/workers/scripts/s/settings"))).unwrap();
        assert_eq!(seen.borrow().len(), 3, "Workers' 10013 is retried");
    }

    #[test]
    fn a_list_keeps_the_page_size_its_request_sets() {
        let t = Scripted::default();
        let seen = t.seen.clone();
        t.answers.borrow_mut().extend([ok(json!({ "success": true, "result": [] }))]);
        let api = Api::new(t);
        pollster::block_on(api.list(&Request::get("/zones").query("per_page", 50).zoned()))
            .unwrap();
        let sent = seen.borrow()[0].query.clone();
        assert_eq!(
            sent,
            [("per_page".to_owned(), "50".to_owned()), ("page".to_owned(), "1".to_owned())]
        );
    }
}
