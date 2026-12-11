//! Phase 0 spike host (S0.1–S0.3). Throwaway code that answers three questions:
//!
//! - S0.1: can a *dependency* crate's `macro_rules!` export a `#[durable_object]` class that wraps a
//!   non-generic host? (`export_host!`)
//! - S0.2: does `storage.transactionSync` called through `js_sys` give atomic SQL + alarm writes, and
//!   what happens on `Err`, on a panic, and without it (implicit write coalescing)? (`/tx/*`, `/implicit/*`)
//! - S0.3: can an alarm drain an outbox in ordered per-target lanes over `stub.fetch`, and can
//!   deliveries chain A→B→C through alarms without call-depth errors? (`/outbox/fill`, `/chain/start`)

use std::{cell::RefCell, collections::HashMap, rc::Rc};

use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use worker::{
    Date, Env, Headers, Method, Request, RequestInit, Response, Result, SqlCursor, SqlStorage,
    SqlStorageValue, State, console_error, js_sys,
    wasm_bindgen::{JsCast, JsValue, closure::Closure},
    worker_sys::DurableObjectStorage,
};

/// Durable Object namespace binding name used by the spike worker.
pub const BINDING: &str = "SPIKE";
/// The worker tells each object its own name (DOs can't always read it from `state.id()`).
pub const NAME_HEADER: &str = "x-crucible-name";

const MAX_LANES: i64 = 6;
const MAX_ROWS_PER_LANE: i64 = 128;
const DRAIN_BUDGET_MS: u64 = 5_000;

/// Expands in the *user* crate: a `#[durable_object]` struct delegating to the non-generic [`Host`].
/// The user crate must depend on `worker` directly because the attribute emits `::worker::` paths.
#[macro_export]
macro_rules! export_host {
    (class = $class:ident) => {
        #[::worker::durable_object]
        pub struct $class {
            host: $crate::Host,
        }

        impl ::worker::DurableObject for $class {
            fn new(state: ::worker::State, env: ::worker::Env) -> Self {
                Self { host: $crate::Host::new(state, env) }
            }

            async fn fetch(&self, req: ::worker::Request) -> ::worker::Result<::worker::Response> {
                self.host.fetch(req).await
            }

            async fn alarm(&self) -> ::worker::Result<::worker::Response> {
                self.host.alarm().await
            }
        }
    };
}

pub struct Host {
    state: State,
    env: Env,
    name: RefCell<Option<String>>,
}

#[derive(Serialize, Deserialize)]
struct Batch {
    source: String,
    rows: Vec<Row>,
}

#[derive(Serialize, Deserialize)]
struct Row {
    seq: i64,
    body: Value,
}

/// SQLite integers arrive in JS as numbers; deserialise through f64.
#[derive(Deserialize)]
struct Scalar {
    v: Option<f64>,
}

#[derive(Deserialize)]
struct LaneHead {
    target: String,
}

#[derive(Deserialize)]
struct OutRow {
    id: f64,
    body: String,
}

enum TxError {
    /// The closure returned `Err` (thrown as a JS Error) or transactionSync itself threw.
    Js(JsValue),
    /// A wasm trap (Rust panic) unwound through transactionSync. The instance is poisoned.
    Trap(JsValue),
    Missing(String),
}

impl Host {
    pub fn new(state: State, env: Env) -> Self {
        let host = Self { state, env, name: RefCell::new(None) };
        host.migrate();
        host
    }

    fn sql(&self) -> SqlStorage {
        self.state.storage().sql()
    }

    /// An owned handle on the raw JS storage object (the worker-sys extern type is not `Clone`),
    /// so it can move into a `'static` transactionSync callback.
    fn raw_storage(&self) -> Result<DurableObjectStorage> {
        self.state.as_raw().storage().map_err(worker::Error::from)
    }

    fn migrate(&self) {
        const SCHEMA: &[&str] = &[
            "CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY CHECK (id = 1), n INTEGER NOT NULL)",
            "INSERT OR IGNORE INTO counter (id, n) VALUES (1, 0)",
            "CREATE TABLE IF NOT EXISTS log (id INTEGER PRIMARY KEY AUTOINCREMENT, note TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS alarms (id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER NOT NULL)",
            "CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY AUTOINCREMENT, target TEXT NOT NULL, body TEXT NOT NULL)",
            "CREATE INDEX IF NOT EXISTS outbox_lane ON outbox (target, id)",
            "CREATE TABLE IF NOT EXISTS checkpoints (source TEXT PRIMARY KEY, seq INTEGER NOT NULL)",
            "CREATE TABLE IF NOT EXISTS received (source TEXT NOT NULL, seq INTEGER NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (source, seq))",
            "CREATE TABLE IF NOT EXISTS drains (id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER NOT NULL, lanes INTEGER NOT NULL, rows INTEGER NOT NULL, ms INTEGER NOT NULL, failures INTEGER NOT NULL)",
        ];
        let sql = self.sql();
        for stmt in SCHEMA {
            if let Err(e) = exec(&sql, stmt, vec![]) {
                console_error!("migrate failed: {stmt}: {e}");
            }
        }
    }

    fn remember_name(&self, name: &str) {
        if self.name.borrow().as_deref() == Some(name) {
            return;
        }
        let _ = exec(
            &self.sql(),
            "INSERT OR IGNORE INTO meta (k, v) VALUES ('name', ?)",
            vec![name.into()],
        );
        *self.name.borrow_mut() = Some(name.to_string());
    }

    fn name(&self) -> String {
        if let Some(name) = self.name.borrow().clone() {
            return name;
        }
        #[derive(Deserialize)]
        struct NameRow {
            v: String,
        }
        let rows: Vec<NameRow> = exec(&self.sql(), "SELECT v FROM meta WHERE k = 'name'", vec![])
            .and_then(|c| c.to_array())
            .unwrap_or_default();
        rows.into_iter().next().map(|r| r.v).unwrap_or_else(|| "unknown".into())
    }

    pub async fn fetch(&self, mut req: Request) -> Result<Response> {
        if let Some(name) = req.headers().get(NAME_HEADER)? {
            self.remember_name(&name);
        }
        let url = req.url()?;
        let path = url.path().to_string();
        let query: HashMap<String, String> = url.query_pairs().into_owned().collect();
        match (req.method(), path.as_str()) {
            (Method::Get, "/state") => self.state_json(),
            (Method::Post, p) if p.starts_with("/tx/") => self.tx(&p["/tx/".len()..]),
            (Method::Post, p) if p.starts_with("/implicit/") => self.implicit(&p["/implicit/".len()..]),
            (Method::Post, "/outbox/fill") => self.fill(&query),
            (Method::Post, "/chain/start") => self.chain_start(&query),
            (Method::Post, "/deliver") => {
                let batch: Batch = req.json().await?;
                self.deliver(batch)
            }
            _ => Response::error(format!("no route {path}"), 404),
        }
    }

    fn state_json(&self) -> Result<Response> {
        let sql = self.sql();
        let drains: Vec<Value> =
            exec(&sql, "SELECT at, lanes, rows, ms, failures FROM drains ORDER BY id", vec![])?
                .to_array()?;
        let checkpoints: Vec<Value> =
            exec(&sql, "SELECT source, seq FROM checkpoints ORDER BY source", vec![])?.to_array()?;
        Response::from_json(&json!({
            "name": self.name(),
            "id_name": self.state.id().name(),
            "counter": scalar(&sql, "SELECT n AS v FROM counter WHERE id = 1", vec![])?,
            "log_rows": scalar(&sql, "SELECT COUNT(*) AS v FROM log", vec![])?,
            "alarms_fired": scalar(&sql, "SELECT COUNT(*) AS v FROM alarms", vec![])?,
            "outbox_rows": scalar(&sql, "SELECT COUNT(*) AS v FROM outbox", vec![])?,
            "received_rows": scalar(&sql, "SELECT COUNT(*) AS v FROM received", vec![])?,
            "checkpoints": checkpoints,
            "drains": drains,
            "db_bytes": sql.database_size(),
        }))
    }

    /// S0.2: writes inside `transactionSync`, then succeed / fail / panic / set an alarm.
    fn tx(&self, mode: &str) -> Result<Response> {
        let storage = self.state.storage();
        let raw = self.raw_storage()?;
        let raw_for_alarm = self.raw_storage()?;
        let sql = storage.sql();
        let mode_owned = mode.to_string();
        let result = transaction_sync(&raw, move || {
            write_pair(&sql, &format!("tx/{mode_owned}"))?;
            match mode_owned.as_str() {
                "ok" => Ok("committed"),
                "err" => Err("deliberate error after writes".to_string()),
                "panic" => panic!("deliberate panic after writes inside transactionSync"),
                "alarm" => {
                    set_alarm(&raw_for_alarm, 50.0)?;
                    Ok("committed with alarm")
                }
                "alarm-err" => {
                    set_alarm(&raw_for_alarm, 50.0)?;
                    Err("deliberate error after setAlarm".to_string())
                }
                other => Err(format!("unknown mode {other}")),
            }
        });
        match result {
            Ok(outcome) => Response::from_json(&json!({ "mode": mode, "outcome": outcome })),
            // Re-throw the original RuntimeError so worker-build's shim marks the instance critical
            // and re-initialises wasm on the next request.
            Err(TxError::Trap(e)) => Err(worker::Error::Internal(e)),
            Err(TxError::Js(e)) => Response::from_json(&json!({
                "mode": mode,
                "outcome": "threw",
                "error": format!("{e:?}"),
            })),
            Err(TxError::Missing(m)) => Response::error(m, 500),
        }
    }

    /// S0.2 control: the same writes with no explicit transaction (implicit write coalescing).
    fn implicit(&self, mode: &str) -> Result<Response> {
        let storage = self.state.storage();
        let sql = storage.sql();
        write_pair(&sql, &format!("implicit/{mode}")).map_err(worker::Error::RustError)?;
        match mode {
            "ok" => {}
            "panic" => panic!("deliberate panic after implicit writes"),
            "err" => {
                return Err(worker::Error::RustError("deliberate error after implicit writes".into()));
            }
            "alarm" => set_alarm(storage.as_raw(), 50.0).map_err(worker::Error::RustError)?,
            other => return Response::error(format!("unknown mode {other}"), 400),
        }
        Response::from_json(&json!({ "mode": mode, "outcome": "returned" }))
    }

    /// S0.3: stage `rows` outbox rows spread over `lanes` targets named `{prefix}-{i}`, then wake the alarm.
    fn fill(&self, q: &HashMap<String, String>) -> Result<Response> {
        let rows: i64 = q.get("rows").and_then(|v| v.parse().ok()).unwrap_or(768);
        let lanes: i64 = q.get("lanes").and_then(|v| v.parse().ok()).unwrap_or(MAX_LANES);
        let prefix = q.get("prefix").cloned().unwrap_or_else(|| "sink".into());
        let storage = self.state.storage();
        let raw = self.raw_storage()?;
        let raw_for_alarm = self.raw_storage()?;
        let sql = storage.sql();
        let staged = transaction_sync(&raw, move || {
            for i in 0..rows {
                let target = format!("{prefix}-{}", i % lanes);
                let body = json!({ "n": i }).to_string();
                exec(&sql, "INSERT INTO outbox (target, body) VALUES (?, ?)", vec![target.into(), body.into()])
                    .map_err(|e| e.to_string())?;
            }
            set_alarm(&raw_for_alarm, 0.0)?;
            Ok(rows)
        });
        tx_response(staged.map(|n| json!({ "staged": n })))
    }

    /// S0.3: deliver one row along `hops` (comma separated), each hop forwarding via its own alarm.
    fn chain_start(&self, q: &HashMap<String, String>) -> Result<Response> {
        let hops: Vec<String> = q
            .get("hops")
            .map(|h| h.split(',').map(str::to_string).collect())
            .unwrap_or_else(|| vec!["chain-b".into(), "chain-c".into(), "chain-d".into()]);
        let storage = self.state.storage();
        let raw = self.raw_storage()?;
        let raw_for_alarm = self.raw_storage()?;
        let sql = storage.sql();
        let staged = transaction_sync(&raw, move || {
            let (first, rest) = hops.split_first().ok_or("no hops")?;
            let body = json!({ "hops": rest, "started_at": Date::now().as_millis() }).to_string();
            exec(&sql, "INSERT INTO outbox (target, body) VALUES (?, ?)", vec![first.clone().into(), body.into()])
                .map_err(|e| e.to_string())?;
            set_alarm(&raw_for_alarm, 0.0)?;
            Ok(first.clone())
        });
        tx_response(staged.map(|first| json!({ "first_hop": first })))
    }

    /// Receiver side: dedupe by (source, seq) against a per-source checkpoint; forward chain hops.
    fn deliver(&self, batch: Batch) -> Result<Response> {
        let storage = self.state.storage();
        let raw = self.raw_storage()?;
        let raw_for_alarm = self.raw_storage()?;
        let sql = storage.sql();
        let outcome = transaction_sync(&raw, move || {
            let err = |e: worker::Error| e.to_string();
            let mut checkpoint = scalar(
                &sql,
                "SELECT seq AS v FROM checkpoints WHERE source = ?",
                vec![batch.source.clone().into()],
            )
            .map_err(err)?;
            let now = Date::now().as_millis() as i64;
            let (mut accepted, mut duplicates, mut forwarded) = (0, 0, 0);
            for row in batch.rows {
                if row.seq <= checkpoint {
                    duplicates += 1;
                    continue;
                }
                exec(
                    &sql,
                    "INSERT INTO received (source, seq, at) VALUES (?, ?, ?)",
                    vec![batch.source.clone().into(), row.seq.into(), now.into()],
                )
                .map_err(err)?;
                checkpoint = row.seq;
                accepted += 1;
                if let Some((next, rest)) =
                    row.body.get("hops").and_then(Value::as_array).and_then(|h| h.split_first())
                {
                    let next = next.as_str().ok_or("hop is not a string")?.to_string();
                    let mut body = row.body.clone();
                    body["hops"] = Value::Array(rest.to_vec());
                    exec(
                        &sql,
                        "INSERT INTO outbox (target, body) VALUES (?, ?)",
                        vec![next.into(), body.to_string().into()],
                    )
                    .map_err(err)?;
                    forwarded += 1;
                }
            }
            exec(
                &sql,
                "INSERT INTO checkpoints (source, seq) VALUES (?, ?) \
                 ON CONFLICT (source) DO UPDATE SET seq = excluded.seq",
                vec![batch.source.clone().into(), checkpoint.into()],
            )
            .map_err(err)?;
            if forwarded > 0 {
                set_alarm(&raw_for_alarm, 0.0)?;
            }
            Ok(json!({ "accepted": accepted, "duplicates": duplicates, "forwarded": forwarded }))
        });
        tx_response(outcome)
    }

    /// Drain the outbox: up to 6 lanes in parallel, up to 128 ordered rows per lane, delete after 2xx.
    pub async fn alarm(&self) -> Result<Response> {
        let started = Date::now().as_millis();
        let storage = self.state.storage();
        let sql = storage.sql();
        exec(&sql, "INSERT INTO alarms (at) VALUES (?)", vec![(started as i64).into()])?;
        let source = self.name();
        let namespace = self.env.durable_object(BINDING)?;
        loop {
            let lanes: Vec<LaneHead> = exec(
                &sql,
                "SELECT target, MIN(id) AS first FROM outbox GROUP BY target ORDER BY first LIMIT ?",
                vec![MAX_LANES.into()],
            )?
            .to_array()?;
            if lanes.is_empty() {
                break;
            }
            let lap = Date::now().as_millis();
            let mut sends = Vec::with_capacity(lanes.len());
            for lane in lanes {
                let rows: Vec<OutRow> = exec(
                    &sql,
                    "SELECT id, body FROM outbox WHERE target = ? ORDER BY id LIMIT ?",
                    vec![lane.target.clone().into(), MAX_ROWS_PER_LANE.into()],
                )?
                .to_array()?;
                let max_id = rows.last().map(|r| r.id as i64).unwrap_or(0);
                let count = rows.len() as i64;
                let batch = Batch {
                    source: source.clone(),
                    rows: rows
                        .into_iter()
                        .map(|r| Row {
                            seq: r.id as i64,
                            body: serde_json::from_str(&r.body).unwrap_or(Value::Null),
                        })
                        .collect(),
                };
                let stub = namespace.get_by_name(&lane.target)?;
                let req = post_json("https://object/deliver", &lane.target, &batch)?;
                let target = lane.target;
                sends.push(async move { (target, max_id, count, stub.fetch_with_request(req).await) });
            }
            let (mut rows_sent, mut failures, lanes_sent) = (0i64, 0i64, sends.len() as i64);
            for (target, max_id, count, result) in join_all(sends).await {
                match result {
                    Ok(res) if (200..300).contains(&res.status_code()) => {
                        exec(
                            &sql,
                            "DELETE FROM outbox WHERE target = ? AND id <= ?",
                            vec![target.into(), max_id.into()],
                        )?;
                        rows_sent += count;
                    }
                    Ok(res) => {
                        failures += 1;
                        console_error!("deliver to {target} returned {}", res.status_code());
                    }
                    Err(e) => {
                        failures += 1;
                        console_error!("deliver to {target} failed: {e}");
                    }
                }
            }
            let ms = (Date::now().as_millis() - lap) as i64;
            exec(
                &sql,
                "INSERT INTO drains (at, lanes, rows, ms, failures) VALUES (?, ?, ?, ?, ?)",
                vec![(lap as i64).into(), lanes_sent.into(), rows_sent.into(), ms.into(), failures.into()],
            )?;
            if failures > 0 {
                set_alarm(storage.as_raw(), 1_000.0).map_err(worker::Error::RustError)?;
                break;
            }
            if Date::now().as_millis() - started > DRAIN_BUDGET_MS {
                set_alarm(storage.as_raw(), 0.0).map_err(worker::Error::RustError)?;
                break;
            }
        }
        Response::ok("drained")
    }
}

fn exec(sql: &SqlStorage, query: &str, args: Vec<SqlStorageValue>) -> Result<SqlCursor> {
    sql.exec(query, args)
}

fn scalar(sql: &SqlStorage, query: &str, args: Vec<SqlStorageValue>) -> Result<i64> {
    let rows: Vec<Scalar> = exec(sql, query, args)?.to_array()?;
    Ok(rows.first().and_then(|r| r.v).unwrap_or(0.0) as i64)
}

fn write_pair(sql: &SqlStorage, note: &str) -> std::result::Result<(), String> {
    exec(sql, "INSERT INTO log (note) VALUES (?)", vec![note.into()]).map_err(|e| e.to_string())?;
    exec(sql, "UPDATE counter SET n = n + 1 WHERE id = 1", vec![]).map_err(|e| e.to_string())?;
    Ok(())
}

/// Calls the raw `setAlarm` synchronously and drops the promise, so it can run inside a sync section.
/// (`worker::Storage::set_alarm` is an `async fn`: its body would not run until polled.)
fn set_alarm(storage: &DurableObjectStorage, delay_ms: f64) -> std::result::Result<(), String> {
    let when = js_sys::Date::new(&JsValue::from_f64(js_sys::Date::now() + delay_ms));
    storage
        .set_alarm(when, js_sys::Object::new())
        .map(|_promise| ())
        .map_err(|e| format!("setAlarm threw: {e:?}"))
}

/// `ctx.storage.transactionSync(fn)` through `js_sys` (workers-rs 0.9 has no binding; PR #1153).
fn transaction_sync<T: 'static>(
    storage: &DurableObjectStorage,
    f: impl FnOnce() -> std::result::Result<T, String> + 'static,
) -> std::result::Result<T, TxError> {
    let out: Rc<RefCell<Option<T>>> = Rc::new(RefCell::new(None));
    let slot = out.clone();
    let callback = Closure::once_into_js(move || -> std::result::Result<JsValue, JsValue> {
        match f() {
            Ok(value) => {
                *slot.borrow_mut() = Some(value);
                Ok(JsValue::UNDEFINED)
            }
            Err(message) => Err(js_sys::Error::new(&message).into()),
        }
    });
    let func: js_sys::Function = js_sys::Reflect::get(storage, &JsValue::from_str("transactionSync"))
        .map_err(TxError::Js)?
        .dyn_into()
        .map_err(|v| TxError::Missing(format!("transactionSync is not a function: {v:?}")))?;
    func.call1(storage, &callback).map_err(|e| {
        if e.is_instance_of::<js_sys::WebAssembly::RuntimeError>() {
            TxError::Trap(e)
        } else {
            TxError::Js(e)
        }
    })?;
    let value = out.borrow_mut().take();
    value.ok_or_else(|| TxError::Missing("transactionSync returned without running the callback".into()))
}

fn tx_response(result: std::result::Result<Value, TxError>) -> Result<Response> {
    match result {
        Ok(value) => Response::from_json(&value),
        Err(TxError::Trap(e)) => Err(worker::Error::Internal(e)),
        Err(TxError::Js(e)) => Response::error(format!("transaction threw: {e:?}"), 500),
        Err(TxError::Missing(m)) => Response::error(m, 500),
    }
}

fn post_json(url: &str, target: &str, body: &impl Serialize) -> Result<Request> {
    let headers = Headers::new();
    headers.set("content-type", "application/json")?;
    headers.set(NAME_HEADER, target)?;
    let mut init = RequestInit::new();
    init.with_method(Method::Post)
        .with_headers(headers)
        .with_body(Some(JsValue::from_str(&serde_json::to_string(body)?)));
    Request::new_with_init(url, &init)
}
