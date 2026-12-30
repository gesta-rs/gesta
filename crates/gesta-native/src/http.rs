//! HTTP/1.1 on a Tokio LocalSet. Authenticate before handling custom routes or calling Router.
use std::{convert::Infallible, io, rc::Rc, time::Duration};

use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use gesta_core::{Address, Json, Model, StoredEvent, StreamId};
use gesta_host::{
    CaughtUp, CompactionStatus, DeadLetter, LaneChange, ProjectionRead, ProjectionStatus, Resume,
    RunStatus, Token, Touched,
    follow::HotStatus,
    http::{self, Adapter, Failure, Reply, VaultAdmin},
    watch::{Cursor, Mode},
};

use crate::Native;
use http_body_util::{BodyExt, Full};
use hyper::{
    HeaderMap, Method, StatusCode, Version, body::Incoming, header, server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::Serialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, sync::Semaphore, task::spawn_local, time::timeout};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        handshake::derive_accept_key,
        protocol::{Role, WebSocketConfig},
    },
};
use url::Url;

pub type Request = hyper::Request<Incoming>;
pub type Response = hyper::Response<Full<Bytes>>;
pub type Router<'a> = http::Router<'a, Native>;

/// Start the single server span for an HTTP request under the application's dispatch.
/// Pass `true` only for an ingress that authenticated the peer independently of headers.
/// Public, missing, invalid or repeated parents start a fresh trace. No baggage is imported.
/// Instrument the request future, not the lifetime of an upgraded socket.
#[cfg(feature = "telemetry")]
pub fn server_span(headers: &HeaderMap, trusted_peer: bool) -> tracing::Span {
    use opentelemetry::{Context, trace::TraceContextExt};
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    let span = tracing::info_span!(target: "gesta", parent: None, "gesta.http",
        otel.kind = "server", http.response.status_code = tracing::field::Empty);
    if trusted_peer && let Some(parent) = trace_parent(headers) {
        let _ = span.set_parent(Context::new().with_remote_span_context(parent));
    }
    span
}

#[cfg(feature = "telemetry")]
fn trace_parent(headers: &HeaderMap) -> Option<opentelemetry::trace::SpanContext> {
    use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};
    let mut values = headers.get_all("traceparent").iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() || value.len() != 55 || value.bytes().any(|b| b.is_ascii_uppercase())
    {
        return None;
    }
    let mut fields = value.split('-');
    if fields.next()? != "00" {
        return None;
    }
    let trace = fields.next()?;
    let span = fields.next()?;
    let flags = fields.next()?;
    if trace.len() != 32
        || span.len() != 16
        || flags.len() != 2
        || !trace.bytes().chain(span.bytes()).chain(flags.bytes()).all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    let context = SpanContext::new(
        TraceId::from_hex(trace).ok()?,
        SpanId::from_hex(span).ok()?,
        TraceFlags::new(u8::from_str_radix(flags, 16).ok()? & 1),
        true,
        TraceState::default(),
    );
    context.is_valid().then_some(context)
}

const CONNECTIONS: usize = 256;
const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Serve a bound listener on the same LocalSet as the host. An upgrade relinquishes its HTTP
/// permit only once the watch has reserved its own capacity.
pub async fn serve<F, Fut>(listener: TcpListener, handler: F) -> io::Result<()>
where
    F: Fn(Request) -> Fut + 'static,
    Fut: Future<Output = Response> + 'static,
{
    let handler = Rc::new(handler);
    let capacity = std::sync::Arc::new(Semaphore::new(CONNECTIONS));
    let busy = Reply::error(503, "server busy".into(), true, Some(1000));
    let mut overload=format!("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Type: application/json\r\nRetry-After: 1\r\nContent-Length: {}\r\n\r\n",busy.bytes.len()).into_bytes();
    overload.extend_from_slice(&busy.bytes);
    loop {
        let (socket, _) = listener.accept().await?;
        let Ok(permit) = capacity.clone().try_acquire_owned() else {
            // Do not spawn another task or block the accept loop behind a slow peer on overload.
            // Tokio's readiness cache may still be empty on a newly accepted socket.
            // Use a single nonblocking OS write without waiting for a readiness notification.
            if let Ok(mut socket) = socket.into_std() {
                let _ = io::Write::write(&mut socket, &overload);
            }
            continue;
        };
        let handler = handler.clone();
        spawn_local(async move {
            let _permit = permit;
            let service = service_fn(move |req| {
                let answer = handler(req);
                async move { Ok::<_, Infallible>(answer.await) }
            });
            let _ = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(READ_TIMEOUT)
                .serve_connection(TokioIo::new(socket), service)
                .with_upgrades()
                .await;
        });
    }
}

/// Match one bearer credential. Hash both sides before comparing to avoid exposing the
/// configured credential's length or the position of the first mismatch.
pub fn bearer(req: &Request, secret: &str) -> bool {
    authorized(req.headers(), secret)
}
fn authorized(headers: &HeaderMap, secret: &str) -> bool {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let Some((scheme, token)) =
        values.next().and_then(|h| h.to_str().ok()).and_then(|s| s.split_once(' '))
    else {
        return false;
    };
    !secret.is_empty()
        && values.next().is_none()
        && scheme.eq_ignore_ascii_case("Bearer")
        && bool::from(Sha256::digest(token).ct_eq(&Sha256::digest(secret)))
}

fn reply(reply: Reply) -> Response {
    let mut response = hyper::Response::new(Full::new(Bytes::from(reply.bytes)));
    *response.status_mut() =
        StatusCode::from_u16(reply.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, header::HeaderValue::from_static("application/json"));
    if let Some(seconds) = reply.retry_after {
        headers.insert(header::RETRY_AFTER, seconds.into());
    }
    if reply.no_store {
        headers.insert(header::CACHE_CONTROL, header::HeaderValue::from_static("no-store"));
    }
    response
}

/// Encode a custom route's answer the same way as a domain response.
pub fn json(status: u16, value: &impl Serialize) -> Response {
    reply(Reply::json(status, value).unwrap_or_else(Failure::reply))
}
pub fn error(status: u16, message: &str) -> Response {
    reply(Reply::error(status, message.to_owned(), status >= 500, None))
}
/// Read a custom route's request with a byte limit, including when sent chunked.
pub async fn body(req: &mut Request, limit: usize) -> Result<Vec<u8>, Response> {
    Native::bytes(req, limit).await.map_err(|e| reply(e.reply()))
}

async fn read(req: &mut Request, input: &mut http::Input<'_>) -> Result<(), Failure> {
    while let Some(frame) = req.body_mut().frame().await {
        let frame = frame.map_err(|_| Failure::BadRequest("invalid JSON body".into()))?;
        if let Some(data) = frame.data_ref() {
            input.push(data)?;
        }
    }
    Ok(())
}

fn handshake(version: Version, headers: &HeaderMap) -> Result<Response, Failure> {
    let invalid = || Failure::BadRequest("invalid websocket handshake".into());
    let connection = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|v| v.trim().eq_ignore_ascii_case("upgrade"));
    let mut keys = headers.get_all(header::SEC_WEBSOCKET_KEY).iter();
    let key = keys.next().ok_or_else(invalid)?.as_bytes();
    if version != Version::HTTP_11
        || !connection
        || !headers.contains_key(header::HOST)
        || keys.next().is_some()
        || !STANDARD.decode(key).is_ok_and(|data| data.len() == 16)
        || headers.get(header::SEC_WEBSOCKET_VERSION).is_none_or(|v| v != "13")
        || headers.get_all(header::SEC_WEBSOCKET_VERSION).iter().count() != 1
    {
        return Err(invalid());
    }
    hyper::Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, "Upgrade")
        .header(header::UPGRADE, "websocket")
        .header(header::SEC_WEBSOCKET_ACCEPT, derive_accept_key(key))
        .body(Full::default())
        .map_err(|_| invalid())
}

impl Adapter for Native {
    type Request = Request;
    type Upgrade = Response;
    type Output = Response;
    fn respond(answer: http::Response<Response>) -> Response {
        match answer {
            http::Response::Json(value) => reply(value),
            http::Response::Upgrade(response) => response,
        }
    }
    fn model(&self) -> &Model {
        Native::model(self)
    }
    fn method(req: &Request) -> http::Method {
        match *req.method() {
            Method::GET => http::Method::Get,
            Method::POST => http::Method::Post,
            _ => http::Method::Other(req.method().to_string()),
        }
    }
    fn url(req: &Request) -> Result<Url, Failure> {
        let target = req.uri().path_and_query().map_or("/", |s| s.as_str());
        Url::parse(&format!("http://localhost{target}"))
            .map_err(|e| Failure::BadRequest(e.to_string()))
    }
    fn header(req: &Request, name: &str) -> Result<Option<String>, Failure> {
        let invalid = || Failure::BadRequest(format!("invalid {name} header"));
        let mut values = req.headers().get_all(name).iter();
        let Some(first) = values.next() else { return Ok(None) };
        let mut result = first.to_str().map_err(|_| invalid())?.to_owned();
        // Fetch joins repeated fields with a comma and space.
        for value in values {
            result.push_str(", ");
            result.push_str(value.to_str().map_err(|_| invalid())?);
        }
        Ok(Some(result))
    }
    async fn collect(req: &mut Request, input: &mut http::Input<'_>) -> Result<(), Failure> {
        timeout(READ_TIMEOUT, read(req, input))
            .await
            .map_err(|_| Failure::BadRequest("request body timed out".into()))?
    }
    async fn upgrade(
        &self,
        req: &mut Request,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Response, Failure> {
        let response = handshake(req.version(), req.headers())?;
        let subscription = self.open_watch(target, mode, cursor, after).await?;
        let upgraded = hyper::upgrade::on(req);
        spawn_local(async move {
            if let Ok(Ok(stream)) = timeout(READ_TIMEOUT, upgraded).await {
                // The only application message accepted by the watch protocol is a text ping.
                let config = WebSocketConfig::default()
                    .max_message_size(Some(16384))
                    .max_frame_size(Some(16384));
                let socket = WebSocketStream::from_raw_socket(
                    TokioIo::new(stream),
                    Role::Server,
                    Some(config),
                )
                .await;
                subscription.serve(socket).await;
            }
        });
        Ok(response)
    }
    async fn backfill(&self, target: &str) -> Result<RunStatus, Self::Error> {
        Native::backfill(self, target).await
    }
    async fn backfill_status(&self, target: &str) -> Result<RunStatus, Self::Error> {
        Native::backfill_status(self, target).await
    }
    async fn rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<RunStatus, Self::Error> {
        Native::rewrite_run(self, rewrite, run, input).await
    }
    async fn rewrite_run_status(&self, rewrite: &str, run: &str) -> Result<RunStatus, Self::Error> {
        Native::rewrite_run_status(self, rewrite, run).await
    }
    async fn close_rewrite_run(&self, rewrite: &str, run: &str) -> Result<RunStatus, Self::Error> {
        Native::close_rewrite_run(self, rewrite, run).await
    }
    async fn vault_admin(&self, request: &VaultAdmin) -> Result<Json, Self::Error> {
        Native::vault_admin(self, request).await
    }
    async fn projection_status(&self, name: &str) -> Result<ProjectionStatus, Self::Error> {
        Native::projection_status(self, name).await
    }
    async fn resume(
        &self,
        name: &str,
        stream: &StreamId,
        resume: Resume,
    ) -> Result<LaneChange, Self::Error> {
        Native::resume(self, name, stream, resume).await
    }
    async fn touch(&self, ids: &[String]) -> Result<Touched, Self::Error> {
        Native::touch(self, ids).await
    }
    async fn hot_status(&self, target: &Address) -> Result<HotStatus, Self::Error> {
        Native::hot_status(self, target).await
    }
    async fn compaction_status(&self, target: &Address) -> Result<CompactionStatus, Self::Error> {
        Native::compaction_status(self, target).await
    }
    async fn events(
        &self,
        stream: &StreamId,
        after: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, Self::Error> {
        Native::events(self, stream, after, limit).await
    }
    async fn dead_letters(&self, target: &Address) -> Result<Vec<DeadLetter>, Self::Error> {
        Native::dead_letters(self, target).await
    }
    async fn storage(&self, target: &Address) -> Result<u64, Self::Error> {
        Native::storage(self, target).await
    }
    async fn pending(&self, target: &Address) -> Result<u64, Self::Error> {
        Native::pending(self, target).await
    }
    async fn projected_if(
        &self,
        projection: &str,
        token: &Token,
        allow: impl FnOnce(&ProjectionRead) -> bool,
    ) -> Result<CaughtUp, Self::Error> {
        Native::projected_if(self, projection, token, allow).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ambiguous_authentication_is_not_authorization() {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Bearer key".parse().unwrap());
        assert!(authorized(&headers, "key"));
        assert!(!authorized(&headers, "keys"));
        headers.append(header::AUTHORIZATION, "Bearer key".parse().unwrap());
        assert!(!authorized(&headers, "key"));
    }
    #[test]
    fn a_websocket_needs_one_valid_nonce() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, "localhost".parse().unwrap());
        headers.insert(header::CONNECTION, "keep-alive, Upgrade".parse().unwrap());
        headers.insert(header::UPGRADE, "websocket".parse().unwrap());
        headers.insert(header::SEC_WEBSOCKET_VERSION, "13".parse().unwrap());
        headers.insert(header::SEC_WEBSOCKET_KEY, "short".parse().unwrap());
        assert!(handshake(Version::HTTP_11, &headers).is_err());
        headers.insert(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==".parse().unwrap());
        let response = handshake(Version::HTTP_11, &headers).unwrap();
        assert_eq!(
            response.headers()[header::SEC_WEBSOCKET_ACCEPT],
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
        headers.append(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==".parse().unwrap());
        assert!(handshake(Version::HTTP_11, &headers).is_err());
    }
}
