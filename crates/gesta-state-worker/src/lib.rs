//! # gesta-state-worker
//!
//! Gesta's remote state store as a Worker. It runs the [`gesta_state`] protocol on Durable
//! Object SQLite:
//!
//! - The fetch handler is the front: it checks the protocol and the bearer token
//!   (`GESTA_STATE_TOKEN`, a Worker secret), and forwards each request to the object that
//!   answers it.
//! - `StateStage`, one object per stack and stage, named `{stack}/{stage}`, keeps the stage's rows,
//!   keyring, outputs record, lease and version log.
//! - `StateIndex`, one object named `index`, lists every stage that has taken a lease.
//!
//! Each request to an object runs in one `transactionSync`: a write and its log entry commit
//! together, or neither does. `state init` deploys it; the bindings and vars it reads are the
//! constants below. With `GESTA_ROW_LOG` on, each object request that wrote rows logs the line
//! the domain host logs, `{"gesta":"rows",…}`, for measuring a run under `wrangler dev`.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod sql;
mod tx;

use std::cell::Cell;

use gesta_state::front::{Route, route};
use gesta_state::http::{Method, Request as StateRequest, Response as StateResponse};
use gesta_state::stage::{self, Config};
use gesta_state::wire::ErrorBody;
use gesta_state::{index, sql::SqlError, v2};
use worker::{
    Context, DurableObject, Env, Headers, Method as HttpMethod, Request, RequestInit, Response,
    Result, State, Stub, durable_object, event, wasm_bindgen,
};

/// The Durable Object binding of the stage objects.
pub const STAGE_BINDING: &str = "STATE_STAGE";
/// The Durable Object binding of the index object.
pub const INDEX_BINDING: &str = "STATE_INDEX";
/// The store's bearer token, a Worker secret.
pub const TOKEN_VAR: &str = "GESTA_STATE_TOKEN";
/// How many days of history each stage keeps (1 to 3,650; 30 when unset).
pub const HISTORY_DAYS_VAR: &str = "GESTA_STATE_HISTORY_DAYS";
/// For tests under `wrangler dev`: the share of object requests (0 to 1) that run, then roll back
/// and answer 500, as a failed transaction would.
pub const FAULT_ROLLBACK_VAR: &str = "GESTA_STATE_FAULT_ROLLBACK";
/// For tests under `wrangler dev`: the share of object requests (0 to 1) that commit, then answer
/// 500, as a lost answer would.
pub const FAULT_LOST_VAR: &str = "GESTA_STATE_FAULT_LOST";
/// Logs one line per object request that wrote rows, as the domain host does (any value but
/// empty, `0` or `false`).
pub const ROW_LOG_VAR: &str = "GESTA_ROW_LOG";
/// The name of the one index object.
const INDEX_NAME: &str = "index";

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let request = from_worker(req).await?;
    let token = env.secret(TOKEN_VAR).map(|s| s.to_string()).ok();
    let token = token.or_else(|| env.var(TOKEN_VAR).map(|v| v.to_string()).ok());
    let route = if cfg!(feature = "v2-test-store") { gesta_state::front::route_v2 } else { route };
    let response = match route(&request, token.as_deref()) {
        Route::Respond(response) => response,
        Route::Index if cfg!(feature = "v2-test-store") => {
            registered(&env, &request).await.unwrap_or_else(|_| v2::unavailable())
        }
        Route::Index => forward(&stub(&env, INDEX_BINDING, INDEX_NAME)?, &request).await?,
        Route::Stage { stack, stage, register } => {
            if register {
                let index = stub(&env, INDEX_BINDING, INDEX_NAME)?;
                let listed = forward(&index, &index::register_request(&stack, &stage)).await?;
                if listed.status != 204 {
                    return to_worker(&listed);
                }
            }
            forward(&stub(&env, STAGE_BINDING, &format!("{stack}/{stage}"))?, &request).await?
        }
    };
    to_worker(&response)
}

async fn registered(env: &Env, request: &StateRequest) -> Result<StateResponse> {
    let index = stub(env, INDEX_BINDING, INDEX_NAME)?;
    let routed = match v2::writer::routed(request) {
        Ok(routed) => routed,
        Err(reply) => return Ok(reply),
    };
    let reply = forward(&index, &routed.request).await?;
    let mut reply = routed.forward(reply);
    while reply.status == 202 {
        let Ok(rpc) = v2::continuation(&reply) else { return Ok(v2::unavailable()) };
        let message = StateRequest::new(Method::Post, v2::PARTICIPANT).body(reply.body);
        reply = match rpc.locator {
            None => forward(&index, &message).await?,
            Some(locator) => forward(&stub(env, STAGE_BINDING, &locator)?, &message).await?,
        };
    }
    Ok(reply)
}

fn stub(env: &Env, binding: &str, name: &str) -> Result<Stub> {
    env.durable_object(binding)?.id_from_name(name)?.get_stub()
}

/// Send `request` to an object and read its answer back.
async fn forward(stub: &Stub, request: &StateRequest) -> Result<StateResponse> {
    let headers = Headers::new();
    for (name, value) in &request.headers {
        headers.append(name, value)?;
    }
    let mut init = RequestInit::new();
    init.with_method(match request.method {
        Method::Get => HttpMethod::Get,
        Method::Post => HttpMethod::Post,
        Method::Put => HttpMethod::Put,
        Method::Delete => HttpMethod::Delete,
        Method::Other => HttpMethod::Options,
    });
    init.with_headers(headers);
    if !request.body.is_empty() {
        init.with_body(Some(worker::js_sys::Uint8Array::from(request.body.as_slice()).into()));
    }
    // Objects are reached only through their stubs; the host is a placeholder.
    let url = format!("https://state.invalid{}", request.target());
    let mut answer = stub.fetch_with_request(Request::new_with_init(&url, &init)?).await?;
    let content_type = answer.headers().get("content-type")?.unwrap_or_default();
    Ok(StateResponse { status: answer.status_code(), content_type, body: answer.bytes().await? })
}

/// The protocol's view of a request: the path still percent-encoded, the query decoded, header
/// names lowercase.
async fn from_worker(mut req: Request) -> Result<StateRequest> {
    let url = req.url()?;
    let mut request = StateRequest::new(Method::parse(req.method().as_ref()), url.path());
    request.query = url.query_pairs().map(|(k, v)| (k.into_owned(), v.into_owned())).collect();
    request.headers =
        req.headers().entries().map(|(name, value)| (name.to_ascii_lowercase(), value)).collect();
    request.body = match req.method() {
        HttpMethod::Get | HttpMethod::Head => Vec::new(),
        _ => req.bytes().await?,
    };
    Ok(request)
}

fn to_worker(response: &StateResponse) -> Result<Response> {
    let headers = Headers::new();
    if !response.content_type.is_empty() {
        headers.set("content-type", &response.content_type)?;
    }
    let built = if response.body.is_empty() {
        Response::empty()?
    } else {
        Response::from_bytes(response.body.clone())?
    };
    Ok(built.with_status(response.status).with_headers(headers))
}

/// The injected faults, both off unless a test sets their vars.
#[derive(Clone, Copy, Default)]
struct Faults {
    rollback: f64,
    lost: f64,
}

impl Faults {
    fn from_env(env: &Env) -> Self {
        let share = |name: &str| {
            let value = env.var(name).ok().and_then(|v| v.to_string().parse::<f64>().ok());
            value.filter(|p| p.is_finite()).unwrap_or(0.0).clamp(0.0, 1.0)
        };
        Self { rollback: share(FAULT_ROLLBACK_VAR), lost: share(FAULT_LOST_VAR) }
    }

    fn strikes(share: f64) -> bool {
        share > 0.0 && worker::js_sys::Math::random() < share
    }
}

fn row_log_on(value: Option<&str>) -> bool {
    value
        .map(str::trim)
        .is_some_and(|v| !v.is_empty() && v != "0" && !v.eq_ignore_ascii_case("false"))
}

/// The domain host's row line (`gesta-cloudflare`'s `rows.rs`), for one request.
fn row_line(object: &str, rows: u64, fresh: bool) -> Option<String> {
    if rows == 0 && !fresh {
        return None;
    }
    let object = serde_json::to_string(object).ok()?;
    Some(format!(
        r#"{{"gesta":"rows","object":{object},"on":"fetch","rows":{rows},"alarms":0,"fresh":{fresh}}}"#
    ))
}

/// Whether `env` turns the row log on.
fn row_log(env: &Env) -> bool {
    row_log_on(env.var(ROW_LOG_VAR).ok().map(|v| v.to_string()).as_deref())
}

/// The row log's name for an object: its id's name, else `fallback`.
fn object_name(state: &State, fallback: &str) -> String {
    state.id().name().unwrap_or_else(|| fallback.to_owned())
}

/// What [`transact`] logs for the row log: the object's name, whether its first request is
/// still to end, and whether the log is on.
struct RowLog<'a> {
    name: String,
    fresh: &'a Cell<bool>,
    on: bool,
}

/// Answer `request` from `handle`, run in one transaction: committed on `Ok`, rolled back and
/// answered 500 on `Err`.
fn transact(
    state: &State,
    faults: Faults,
    log: RowLog<'_>,
    handle: impl FnOnce(&sql::DoSql) -> std::result::Result<StateResponse, SqlError> + 'static,
) -> Result<Response> {
    let db = sql::DoSql::new(state.storage().sql());
    let written = db.written();
    let response = match state.as_raw().storage() {
        Ok(storage) => tx::transaction(&storage, move || {
            let response = handle(&db)?;
            if Faults::strikes(faults.rollback) {
                return Err(SqlError("injected fault: rolled back".into()));
            }
            Ok(response)
        }),
        Err(error) => Err(SqlError(tx::js_message(&error))),
    };
    let response = response.and_then(|response| {
        if Faults::strikes(faults.lost) {
            return Err(SqlError("injected fault: committed, answer lost".into()));
        }
        Ok(response)
    });
    let response = response.unwrap_or_else(|error| {
        StateResponse::error(500, &ErrorBody::new("internal", error.to_string()))
    });
    let fresh = log.fresh.replace(false);
    if log.on
        && let Some(line) = row_line(&log.name, written.get(), fresh)
    {
        worker::console_log!("{line}");
    }
    to_worker(&response)
}

/// One stage's object, named `{stack}/{stage}`.
#[durable_object]
pub struct StateStage {
    state: State,
    env: Env,
    /// True until the instance's first request ends (the row log).
    fresh: Cell<bool>,
}

impl DurableObject for StateStage {
    fn new(state: State, env: Env) -> Self {
        Self { state, env, fresh: Cell::new(true) }
    }

    async fn fetch(&self, req: Request) -> Result<Response> {
        let request = from_worker(req).await?;
        let days = self.env.var(HISTORY_DAYS_VAR).ok().and_then(|v| v.to_string().parse().ok());
        let config = days.and_then(Config::with_history_days).unwrap_or_default();
        // Durable Objects advance Date.now() across I/O only, which a lease's expiry tolerates:
        // each request is read at its start.
        let now = worker::Date::now().as_millis();
        let faults = Faults::from_env(&self.env);
        let name = object_name(&self.state, "stage");
        let log = RowLog { name, fresh: &self.fresh, on: row_log(&self.env) };
        transact(&self.state, faults, log, move |db| {
            if cfg!(feature = "v2-test-store") {
                if request.path != v2::PARTICIPANT {
                    return Ok(v2::unavailable());
                }
                v2::participant(db, &request.body, true, now)
            } else {
                stage::handle(db, now, &config, &request)
            }
        })
    }
}

/// The index object, named `index`.
#[durable_object]
pub struct StateIndex {
    state: State,
    env: Env,
    /// True until the instance's first request ends (the row log).
    fresh: Cell<bool>,
}

impl DurableObject for StateIndex {
    fn new(state: State, env: Env) -> Self {
        Self { state, env, fresh: Cell::new(true) }
    }

    async fn fetch(&self, req: Request) -> Result<Response> {
        let request = from_worker(req).await?;
        let faults = Faults::from_env(&self.env);
        let log = RowLog {
            name: object_name(&self.state, INDEX_NAME),
            fresh: &self.fresh,
            on: row_log(&self.env),
        };
        transact(&self.state, faults, log, move |db| {
            if cfg!(feature = "v2-test-store") {
                let now = worker::Date::now().as_millis();
                if request.path == v2::PARTICIPANT {
                    v2::participant(db, &request.body, false, now)
                } else {
                    v2::index(db, &request, now)
                }
            } else {
                index::handle(db, &request)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_that_wrote_logs_the_hosts_line() {
        assert_eq!(
            row_line("bank/m16st", 6, false).as_deref(),
            Some(
                r#"{"gesta":"rows","object":"bank/m16st","on":"fetch","rows":6,"alarms":0,"fresh":false}"#
            )
        );
        assert_eq!(row_line("index", 0, false), None);
        assert!(row_line("index", 0, true).is_some());
    }

    #[test]
    fn the_row_log_var_is_read_as_the_hosts() {
        for (value, on) in [("1", true), ("0", false), ("false", false), ("", false)] {
            assert_eq!(row_log_on(Some(value)), on, "{value:?}");
        }
        assert!(!row_log_on(None));
    }
}
