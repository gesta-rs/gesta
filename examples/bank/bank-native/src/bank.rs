//! Bind the same model, policies and queries as the Worker to local resources.

use std::{env, net::SocketAddr, rc::Rc, sync::Arc};

use bank_domain::{
    ACCESS_KEY, ALERTS, ARCHIVE, Alert, BringForward, LEDGER, MIGRATIONS, VAULT_ROOT,
    http::{self, Query},
};
use gesta_core::{Json, Model, Queued, Statement, StreamId};
use gesta_deploy_native::Application;
use gesta_host::Limits;
use gesta_native::{
    Native,
    http::{Request, Response, Router, bearer, error, json},
    resources::{NativeFetch, Plan},
};
use serde::Deserialize;

use crate::{param, recorder};

pub fn model() -> Result<Arc<Model>, String> {
    if option_env!("BANK_COMPACT_AFTER").is_some_and(|s| !s.parse::<u64>().is_ok_and(|v| v > 0)) {
        return Err("BANK_COMPACT_AFTER must be a positive event count at build time".into());
    }
    #[cfg(feature = "late-consumers")]
    let definition = bank_domain::definition_with_late_consumers();
    #[cfg(not(feature = "late-consumers"))]
    let definition = bank_domain::definition();
    definition
        .map(Arc::new)
        .map_err(|errors| errors.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n"))
}

fn required(name: &str) -> Result<String, String> {
    env::var(name).ok().filter(|v| !v.trim().is_empty()).ok_or_else(|| format!("{name} required"))
}

pub fn access_key() -> Result<String, String> {
    let key = required(ACCESS_KEY.name())?;
    if !key.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err("BANK_ACCESS_KEY must contain only visible ASCII, without spaces".into());
    }
    Ok(key)
}

fn number<T: std::str::FromStr>(name: &str, default: T) -> Result<T, String> {
    match env::var(name) {
        Err(env::VarError::NotPresent) => Ok(default),
        value => value
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| format!("invalid number for {name}")),
    }
}

fn limits() -> Result<Limits, String> {
    let defaults = Limits::default();
    Ok(Limits {
        base_backoff: 20,
        max_backoff: 500,
        max_attempts: 50,
        #[cfg(feature = "test-hooks")]
        projection_outage: number("GESTA_PROJECTION_OUTAGE_MS", defaults.projection_outage)?,
        archive_keep: number("BANK_ARCHIVE_KEEP", defaults.archive_keep)?,
        segment_rows: number("BANK_SEGMENT_ROWS", defaults.segment_rows)?,
        watch_max_age: number("BANK_WATCH_MAX_AGE_MS", defaults.watch_max_age)?,
        watch_max_sockets: number("BANK_WATCH_MAX_SOCKETS", defaults.watch_max_sockets)?,
        ..defaults
    })
}

/// Commit before the spool deletes the message. The ledger ignores duplicate ids.
fn alert(message: &Queued) -> Result<Vec<Statement>, String> {
    let alert = Queued {
        id: message.id.clone(),
        correlation_id: message.correlation_id.clone(),
        body: Alert::deserialize(&message.body).map_err(|e| e.to_string())?,
    };
    Ok(vec![bank_domain::record_alert(&alert)])
}

pub fn application(
    model: Arc<Model>,
    key: &str,
    listen: SocketAddr,
    recorder: SocketAddr,
) -> Result<Application, String> {
    let plan = Plan::default()
        .sqlite(LEDGER.name(), MIGRATIONS)
        .queue(ALERTS.name(), LEDGER.name(), alert)
        .archive(ARCHIVE.name())
        .recorder(recorder::STORE, recorder::SCHEMA);
    #[cfg(feature = "postgres")]
    let plan = plan.postgres(bank_domain::PG.name(), &required("BANK_POSTGRES_URL")?);
    let keeper = plan.blobs().ok_or("missing archive")?;
    let url = format!("http://{recorder}/entries");
    let fetch = NativeFetch::new().map_err(|e| e.to_string())?;
    #[cfg(feature = "late-consumers")]
    let audit = fetch.clone();
    #[cfg(feature = "test-hooks")]
    let fetch = recorder::ScriptedFetch::new(fetch);
    let handlers = bank_domain::feed(fetch, &url, Some(key)).keeper::<BringForward, _>(keeper);
    #[cfg(feature = "late-consumers")]
    let handlers = bank_domain::audit(handlers, audit, &url, Some(key));
    let mut app = Application::new(model, handlers, plan)
        .listen(listen)
        .listen(recorder)
        .limits(limits()?)
        .read_wait(number("GESTA_READ_WAIT_MS", 5_000)?)
        .secret(ACCESS_KEY.name(), key)
        .secret("GESTA_TOKEN_KEY", required("BANK_TOKEN_KEY")?)
        .secret(VAULT_ROOT.name(), required(VAULT_ROOT.name())?);
    if env::var_os("BANK_TOKEN_OLDER").is_some() {
        app = app.secret("GESTA_TOKEN_OLDER", required("BANK_TOKEN_OLDER")?);
    }
    #[cfg(feature = "vault-overlap")]
    {
        let older = bank_domain::VAULT_OLDER.name();
        app = app.secret(older, required(older)?);
    }
    Ok(app)
}

pub async fn route(req: Request, host: Native, key: Rc<str>, admin: bool) -> Response {
    if !bearer(&req, &key) {
        return error(401, "unauthorized");
    }
    if req.method() == "GET" {
        let ledger = |sql: &Statement| host.resources().sqlite(LEDGER.name())?.query(sql);
        match http::query(req.uri().path(), |name| param(&req, name)) {
            Some(Query::Ledger(sql)) => return rows(ledger(&sql)),
            Some(Query::Holder(sql)) => {
                let values = match ledger(&sql) {
                    Ok(values) => values,
                    Err(e) => return error(500, &e.to_string()),
                };
                return match http::holder(&host, &values).await {
                    Ok(value) => json(200, &value),
                    Err((status, message)) => error(status, &message),
                };
            }
            Some(Query::Compacted(stream)) => return compacted(&host, &stream),
            #[cfg(feature = "postgres")]
            Some(Query::Postgres(sql)) => {
                return match host.resources().postgres(bank_domain::PG.name()) {
                    Ok(pg) => rows(pg.query(&sql).await),
                    Err(e) => error(500, &e.to_string()),
                };
            }
            _ => {}
        }
    }
    Router::new(&host)
        .admin(admin)
        .reveal_views(http::reveal_view)
        .watch_aggregates(http::watch_aggregate)
        .rewrites(http::rewrite)
        .projection_reads(http::projection_read)
        .serve(req)
        .await
}

fn rows(result: Result<Vec<Json>, gesta_host::HostError>) -> Response {
    match result {
        Ok(values) => json(200, &values),
        Err(e) => error(500, &e.to_string()),
    }
}

fn compacted(host: &Native, stream: &StreamId) -> Response {
    let Some(archive) = host.resources().archive() else {
        return error(500, "missing archive");
    };
    let pages = match archive.pages(stream) {
        Ok(pages) => pages,
        Err(e) => return error(500, &e.to_string()),
    };
    let mut events = Vec::new();
    for page in pages {
        match serde_json::from_slice::<Vec<Json>>(&page) {
            Ok(values) => events.extend(values),
            Err(_) => return error(500, "invalid compacted page"),
        }
    }
    json(200, &events)
}
