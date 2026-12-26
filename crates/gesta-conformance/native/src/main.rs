//! Local conformance fixture with public test keys and open admin routes. Loopback only.
//! `cargo run -p gesta-conformance-native -- serve --data ./fixture --listen 127.0.0.1:8787`
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

#[cfg(test)]
mod direct;
mod recorder;

use std::{
    env,
    net::SocketAddr,
    path::{Path, PathBuf},
    rc::Rc,
    sync::Arc,
};

use gesta_conformance::fixture::{
    self, Ledger,
    profile::{Profile, Profiles},
    till::Till,
};
use gesta_core::{Address, Aggregate, ObjectKind, View};
use gesta_deploy_native::Application;
use gesta_host::{HostError, Limits};
use gesta_native::{
    Native,
    http::{self, Request, Response, Router, error, json},
    resources::Plan,
};
use serde_json::json;
use tokio::{net::TcpListener, task::LocalSet};

// The same public fixture values as worker/wrangler.toml. Never use them in a deployment.
const TOKEN: &str = "lqji9ALgBg5kuWfHO6py1qV5ZtrRMGV29qytcvhQVtI";
const ROOT: &str = "iOs_h34TthLuyJ-3rqPIzJI1U9nmztYPVdPu_VvUT8Y";

struct Fixture {
    host: Native,
    recorder: recorder::Recorder,
}

impl Fixture {
    fn open(dir: &Path, listen: Option<SocketAddr>, rolled_back: bool) -> Result<Self, String> {
        let model = if rolled_back { fixture::rolled_back() } else { fixture::model() }
            .map_err(|errors| format!("invalid fixture: {errors:?}"))?;
        let stores = Plan::default()
            .archive(fixture::ARCHIVE.name())
            .recorder(recorder::NAME, recorder::SCHEMA);
        #[cfg(feature = "postgres")]
        let stores = stores.postgres(
            fixture::PG.name(),
            &env::var("GESTA_PG").map_err(|_| "GESTA_PG is required")?,
        );
        let recorder = recorder::Endpoint::default();
        let app = Application::new(Arc::new(model), recorder.handlers(), stores)
            .secret("GESTA_TOKEN_KEY", TOKEN)
            .secret(fixture::VAULT_ROOT.name(), ROOT)
            .read_wait(5_000)
            .limits(Limits {
                max_attempts: 50,
                base_backoff: 20,
                max_backoff: 500,
                projection_outage: 40,
                ..Limits::default()
            });
        let app = match listen {
            Some(addr) => app.listen(addr),
            None => app,
        };
        let host = app.open(dir)?;
        let db = host.resources().recorder(recorder::NAME).map_err(|e| e.to_string())?;
        Ok(Self { host, recorder: recorder.bind(db)? })
    }

    #[cfg(feature = "postgres")]
    async fn balances(&self, ledger: &str) -> Result<Option<gesta_core::Json>, HostError> {
        let sql = format!(
            "SELECT credited, debited, entries FROM {} WHERE ledger = $1",
            fixture::BALANCES_TABLE
        );
        let statement = gesta_core::Statement::new(&sql, [ledger.into()]);
        let db = self.host.resources().postgres(fixture::PG.name())?;
        match db.query(&statement).await {
            Ok(rows) => Ok(rows.into_iter().next()),
            // The first projection batch creates the table.
            Err(e) if e.to_string().contains("42P01") => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn route(&self, req: Request) -> Response {
        let param = |name: &str| {
            url::form_urlencoded::parse(req.uri().query().unwrap_or_default().as_bytes())
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.into_owned())
        };
        match (req.method().as_str(), req.uri().path()) {
            ("GET", "/id") => {
                let (Some(kind), Some(name), Some(key)) =
                    (param("kind"), param("name"), param("key"))
                else {
                    return error(400, "kind, name and key are required");
                };
                let Some(kind) = ObjectKind::from_tag(&kind) else {
                    return error(400, &format!("no object kind {kind}"));
                };
                return match self.host.id_of(&Address::new(kind, name, key)) {
                    Ok(id) => json(200, &json!({"id": id})),
                    Err(e) => host_error(e),
                };
            }
            ("GET", "/recorder/held") => {
                return recorded(self.recorder.held(&param("stream").unwrap_or_default()));
            }
            ("POST", "/recorder/down") => {
                let Some(stream) = param("stream") else {
                    return error(400, "stream is required");
                };
                return recorded(
                    self.recorder
                        .down(&stream, param("down").as_deref() != Some("false"))
                        .map(|()| json!({})),
                );
            }
            ("POST", "/recorder/refuse") => {
                let Some(key) = param("key") else {
                    return error(400, "key is required");
                };
                return recorded(
                    self.recorder
                        .refuse(&key, param("refused").as_deref() != Some("false"))
                        .map(|()| json!({})),
                );
            }
            #[cfg(feature = "postgres")]
            ("GET", "/pg/balances") => {
                let Some(ledger) = param("ledger") else {
                    return error(400, "ledger is required");
                };
                return match self.balances(&ledger).await {
                    Ok(row) => json(200, &row),
                    Err(e) => host_error(e),
                };
            }
            _ => {}
        }
        Router::new(&self.host)
            .admin(true)
            .reveal_views(|_, _, _| true)
            .watch_aggregates(|_, aggregate, _| aggregate != Profile::NAME)
            .watch_view_events(|_, view, _| view != Profiles::NAME)
            .rewrites(|_, aggregate, id, _| {
                [Ledger::NAME, Profile::NAME, Till::NAME].contains(&aggregate)
                    && !id.ends_with(":refused")
            })
            .projection_reads(|_, _, streams| streams.iter().all(|s| !s.id.ends_with(":hidden")))
            .serve(req)
            .await
    }
}

fn host_error(e: HostError) -> Response {
    error(e.status(), &e.to_string())
}

fn recorded(value: rusqlite::Result<impl serde::Serialize>) -> Response {
    match value {
        Ok(value) => json(200, &value),
        Err(e) => error(500, &e.to_string()),
    }
}

async fn serve(dir: &Path, addr: SocketAddr) -> Result<(), String> {
    if !addr.ip().is_loopback() {
        return Err("the fixture listens on loopback only".into());
    }
    let fixture = Rc::new(Fixture::open(dir, Some(addr), cfg!(feature = "rolled-back"))?);
    let listener = TcpListener::bind(addr).await.map_err(|e| e.to_string())?;
    let bound = listener.local_addr().map_err(|e| e.to_string())?;
    let scheduler = fixture.host.start();
    let server = http::serve(listener, move |req| {
        let fixture = fixture.clone();
        async move { fixture.route(req).await }
    });
    println!("READY http://{bound}");
    tokio::select! {
        result = scheduler => {
            result.map_err(|e| e.to_string())?.map_err(|e| e.to_string())?;
            Err("scheduler stopped".into())
        }
        result = server => result.map_err(|e| e.to_string()),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), String> {
    const USAGE: &str =
        "usage: gesta-conformance-native serve --data DIR [--listen 127.0.0.1:8787]";
    let mut args = env::args_os().skip(1);
    if args.next().as_deref() != Some("serve".as_ref()) {
        return Err(USAGE.into());
    }
    let mut dir = None;
    let mut addr = None;
    while let Some(option) = args.next() {
        let value = args.next().ok_or(USAGE)?;
        match option.to_str() {
            Some("--data") if dir.is_none() && !value.is_empty() => {
                dir = Some(PathBuf::from(value))
            }
            Some("--listen") if addr.is_none() => {
                addr = Some(value.to_str().ok_or(USAGE)?.parse().map_err(|_| USAGE)?)
            }
            _ => return Err(USAGE.into()),
        }
    }
    LocalSet::new()
        .run_until(serve(
            &dir.ok_or(USAGE)?,
            addr.unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 8787))),
        ))
        .await
}
