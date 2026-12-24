//! The recorder: what `Recorded`'s handler posts to, kept in a Durable Object's SQLite. It reads
//! the built-in `HttpHandler`'s body (`entries`, `rewrites`) and keeps each entry once, by key,
//! as the endpoint in memory does (`gesta_memory::FakeEndpoint`). The tills' keeper posts to it
//! as well.

use gesta_conformance::fixture::{
    self, Ledger, Recorded,
    till::{CashUp, Drawer},
};
use gesta_host::{
    fetch::{Fetch, HttpHandler, HttpRequest, HttpResponse},
    handlers::Handlers,
};
use serde_json::Value as Json;
use worker::{
    DurableObject, Env, Method, ObjectNamespace, Request, RequestInit, Response, Result,
    SqlStorage, SqlStorageValue, State, durable_object, wasm_bindgen, wasm_bindgen::JsValue,
};

const BINDING: &str = "RECORDER";

/// The Worker's handlers: `Recorded`'s posts go to the recorder object.
pub fn handlers(env: &Env) -> std::result::Result<Handlers, String> {
    let namespace = env.durable_object(BINDING).map_err(|e| e.to_string())?;
    let recorder = ToRecorder { namespace };
    let handler = HttpHandler::<_, Recorded>::new(recorder.clone(), fixture::RECORDER_URL);
    Ok(Handlers::new().with::<Ledger, _>(handler).keeper::<CashUp, _>(Drawer(recorder)))
}

/// [`Fetch`] to the recorder object: the body goes to its `/entries`, whatever the URL.
#[derive(Clone)]
struct ToRecorder {
    namespace: ObjectNamespace,
}

impl Fetch for ToRecorder {
    async fn post(&self, request: HttpRequest) -> std::result::Result<HttpResponse, String> {
        let body = JsValue::from_str(&request.body);
        let mut init = RequestInit::new();
        init.with_method(Method::Post).with_body(Some(body));
        let request =
            Request::new_with_init("https://recorder/entries", &init).map_err(|e| e.to_string())?;
        let mut answer = call(&self.namespace, request).await.map_err(|e| e.to_string())?;
        let body = answer.text().await.unwrap_or_default();
        Ok(HttpResponse { status: answer.status_code(), body })
    }
}

async fn call(namespace: &ObjectNamespace, request: Request) -> Result<Response> {
    let stub = namespace.id_from_name("recorder")?.get_stub()?;
    stub.fetch_with_request(request).await
}

/// `/recorder/{rest}` from the suite, to the recorder's `/{rest}`.
pub async fn forward(env: &Env, req: Request) -> Result<Response> {
    let url = req.url()?;
    let rest = url.path().trim_start_matches("/recorder");
    let query = url.query().map(|q| format!("?{q}")).unwrap_or_default();
    let mut init = RequestInit::new();
    init.with_method(req.method());
    let request = Request::new_with_init(&format!("https://recorder{rest}{query}"), &init)?;
    call(&env.durable_object(BINDING)?, request).await
}

#[durable_object]
pub struct Recorder {
    state: State,
}

impl DurableObject for Recorder {
    fn new(state: State, _env: Env) -> Self {
        Self { state }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        let sql = self.state.storage().sql();
        sql.exec(
            "CREATE TABLE IF NOT EXISTS entries (key TEXT PRIMARY KEY, stream TEXT NOT NULL,
               seq INTEGER NOT NULL, arrived INTEGER NOT NULL)",
            None,
        )?;
        sql.exec("CREATE TABLE IF NOT EXISTS refused (key TEXT PRIMARY KEY)", None)?;
        sql.exec("CREATE TABLE IF NOT EXISTS unavailable (stream TEXT PRIMARY KEY)", None)?;
        let url = req.url()?;
        let param =
            |name: &str| url.query_pairs().find(|(k, _)| k == name).map(|(_, v)| v.into_owned());
        match (req.method(), url.path()) {
            (Method::Post, "/entries") => {
                let body: Json = req.json().await?;
                post(&sql, &body)
            }
            (Method::Get, "/held") => {
                let stream = param("stream").unwrap_or_default();
                Response::from_json(&held(&sql, &stream)?)
            }
            (Method::Post, "/down") => {
                let Some(stream) = param("stream") else {
                    return Response::error("stream is required", 400);
                };
                let query = if param("down").as_deref() == Some("false") {
                    "DELETE FROM unavailable WHERE stream = ?"
                } else {
                    "INSERT OR IGNORE INTO unavailable (stream) VALUES (?)"
                };
                sql.exec(query, vec![SqlStorageValue::String(stream)])?;
                Response::from_json(&serde_json::json!({}))
            }
            (Method::Post, "/refuse") => {
                let Some(key) = param("key") else {
                    return Response::error("key is required", 400);
                };
                let text = SqlStorageValue::String(key);
                if param("refused").as_deref() == Some("false") {
                    sql.exec("DELETE FROM refused WHERE key = ?", vec![text])?;
                } else {
                    sql.exec("INSERT OR IGNORE INTO refused (key) VALUES (?)", vec![text])?;
                }
                Response::from_json(&serde_json::json!({}))
            }
            _ => Response::error("not found", 404),
        }
    }
}

/// A batch for a down stream gets `503`. A refused key rejects the whole batch with `422`.
/// Otherwise keep each entry once and apply each rewrite (a `null` new drops the entry).
fn post(sql: &SqlStorage, body: &Json) -> Result<Response> {
    let items = |name: &str| body.get(name).and_then(Json::as_array).cloned().unwrap_or_default();
    let (entries, rewrites) = (items("entries"), items("rewrites"));
    if let Some(stream) = entries.first().and_then(|e| e.get("stream")).and_then(Json::as_str) {
        let found = sql.exec("SELECT 1 FROM unavailable WHERE stream = ?", vec![stream.into()])?;
        if found.raw().next().is_some() {
            return Response::error("recorder unavailable", 503);
        }
    }
    for item in entries.iter().chain(&rewrites) {
        let key = item.get("key").and_then(Json::as_str).unwrap_or_default().to_string();
        let found = sql.exec("SELECT 1 FROM refused WHERE key = ?", vec![key.into()])?;
        if found.raw().next().is_some() {
            return Response::error("that entry is refused", 422);
        }
    }
    for entry in &entries {
        let text = |name: &str| entry.get(name).and_then(Json::as_str).unwrap_or_default();
        let seq = entry.get("seq").and_then(Json::as_i64).unwrap_or_default();
        sql.exec(
            "INSERT INTO entries (key, stream, seq, arrived)
             VALUES (?, ?, ?, (SELECT COALESCE(MAX(arrived), 0) + 1 FROM entries))
             ON CONFLICT (key) DO NOTHING",
            vec![text("key").into(), text("stream").into(), SqlStorageValue::Integer(seq)],
        )?;
    }
    for rewrite in &rewrites {
        let key = rewrite.get("key").and_then(Json::as_str).unwrap_or_default();
        if rewrite.get("new").is_none_or(Json::is_null) {
            sql.exec("DELETE FROM entries WHERE key = ?", vec![key.into()])?;
        }
    }
    Response::from_json(&serde_json::json!({}))
}

fn held(sql: &SqlStorage, stream: &str) -> Result<Vec<i64>> {
    let rows =
        sql.exec("SELECT seq FROM entries WHERE stream = ? ORDER BY arrived", vec![stream.into()])?;
    let mut seqs = Vec::new();
    for row in rows.raw() {
        if let Some(SqlStorageValue::Integer(seq)) = row?.into_iter().next() {
            seqs.push(seq);
        }
    }
    Ok(seqs)
}
