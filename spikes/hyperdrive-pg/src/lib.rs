//! M15 spike: tokio-postgres through Hyperdrive, from a Rust Durable Object's fetch and alarm.
//!
//! Routes: `/obj/{name}/{route}`, forwarded to the object `{name}`:
//! - `run`: connect through the `PG` binding and run every check, answering the report;
//! - `alarm`: arm the alarm, which runs the same checks and stores the report;
//! - `result`: the report the alarm stored;
//! - `ping`: connect and `SELECT 1` only, timed (for an origin that is down).
//!
//! Every check records what happened, so one failure never hides the others.
use serde_json::Value;
use worker::*;

#[cfg(feature = "pg")]
mod pg {
    use std::error::Error as StdError;

    use bytes::BytesMut;
    use serde_json::{Value, json};
    use tokio_postgres::types::{Format, IsNull, Kind, ToSql, Type, to_sql_checked};
    use tokio_postgres::{Client, Config, Error};
    use worker::postgres_tls::PassthroughTls;
    use worker::{Date, Env, Socket, console_error};

    /// A parameter sent in text format, whatever type the statement declares for it.
    #[derive(Debug)]
    pub struct Text(pub Option<&'static str>);

    impl ToSql for Text {
        fn to_sql(
            &self,
            _ty: &Type,
            out: &mut BytesMut,
        ) -> Result<IsNull, Box<dyn StdError + Sync + Send>> {
            match self.0 {
                None => Ok(IsNull::Yes),
                Some(text) => {
                    out.extend_from_slice(text.as_bytes());
                    Ok(IsNull::No)
                }
            }
        }

        fn accepts(_ty: &Type) -> bool {
            true
        }

        fn encode_format(&self, _ty: &Type) -> Format {
            Format::Text
        }

        to_sql_checked!();
    }

    /// A parameter type the server infers: OID 0, "unspecified" in the protocol.
    fn unspecified() -> Type {
        Type::new("unspecified".into(), 0, Kind::Pseudo, "pg_catalog".into())
    }

    fn now() -> u64 {
        Date::now().as_millis()
    }

    fn describe(error: &Error) -> Value {
        match error.as_db_error() {
            Some(db) => json!({
                "code": db.code().code(),
                "table": db.table(),
                "column": db.column(),
                "constraint": db.constraint(),
                "message": db.message(),
            }),
            None => json!({ "not_db": error.to_string(), "closed": error.is_closed() }),
        }
    }

    pub async fn connect(env: &Env, via: &str) -> Result<(Client, Value), String> {
        let started = now();
        let hyperdrive = env.hyperdrive("PG").map_err(|e| format!("binding: {e}"))?;
        let config: Config = hyperdrive
            .connection_string()
            .parse()
            .map_err(|e: Error| format!("connection string: {e}"))?;
        let socket = match via {
            "builder" => Socket::builder()
                .connect(hyperdrive.host(), hyperdrive.port())
                .map_err(|e| format!("socket: {e}"))?,
            _ => hyperdrive.connect().map_err(|e| format!("hyperdrive.connect: {e}"))?,
        };
        let (client, connection) = config
            .connect_raw(socket, PassthroughTls)
            .await
            .map_err(|e| format!("connect_raw: {e} {}", describe(&e)))?;
        worker::wasm_bindgen_futures::spawn_local(async move {
            if let Err(error) = connection.await {
                console_error!("connection ended: {error}");
            }
        });
        let info = json!({
            "via": via,
            "ms": now() - started,
            "ssl_mode": format!("{:?}", config.get_ssl_mode()),
            "host_is_local": hyperdrive.host().starts_with("127.") || hyperdrive.host() == "localhost",
        });
        Ok((client, info))
    }

    async fn insert(client: &Client, id: &'static str, ty: &Type) -> Value {
        let args = [
            Text(Some(id)),
            Text(Some("42")),
            Text(Some(r#"{"a": 1}"#)),
            Text(Some("2026-12-18T00:00:00Z")),
            Text(Some("9007199254740993")),
            Text(Some("1.5")),
            Text(Some("hello")),
        ];
        let params: Vec<(&(dyn ToSql + Sync), Type)> =
            args.iter().map(|arg| (arg as &(dyn ToSql + Sync), ty.clone())).collect();
        match client
            .query_typed(
                "INSERT INTO spike_t (id, n, j, at, big, r, s) VALUES ($1, $2, $3, $4, $5, $6, $7)",
                &params,
            )
            .await
        {
            Ok(_) => json!({ "ok": true }),
            Err(error) => json!({ "ok": false, "error": describe(&error) }),
        }
    }

    async fn exec(client: &Client, sql: &str, args: &[Text]) -> Result<u64, Value> {
        let ty = unspecified();
        let params: Vec<(&(dyn ToSql + Sync), Type)> =
            args.iter().map(|arg| (arg as &(dyn ToSql + Sync), ty.clone())).collect();
        client
            .query_typed(sql, &params)
            .await
            .map(|rows| rows.len() as u64)
            .map_err(|error| describe(&error))
    }

    async fn count(client: &Client, id: &'static str) -> Value {
        match client
            .query_typed(
                "SELECT count(*)::text FROM spike_t WHERE id = $1",
                &[(&Text(Some(id)) as &(dyn ToSql + Sync), unspecified())],
            )
            .await
        {
            Ok(rows) => json!(rows.first().map(|row| row.get::<_, String>(0))),
            Err(error) => describe(&error),
        }
    }

    pub async fn run(env: &Env) -> Value {
        let mut report = serde_json::Map::new();
        let (client, info) = match connect(env, "hyperdrive").await {
            Ok(pair) => pair,
            Err(error) => {
                report.insert("connect".into(), json!({ "ok": false, "error": error }));
                match connect(env, "builder").await {
                    Ok(pair) => pair,
                    Err(error) => {
                        report.insert("connect_builder".into(), json!({ "ok": false, "error": error }));
                        return Value::Object(report);
                    }
                }
            }
        };
        report.insert("connect".into(), json!({ "ok": true, "info": info }));

        let who = client.simple_query("SELECT current_user, current_setting('server_version')").await;
        report.insert(
            "simple_query".into(),
            match who {
                Ok(messages) => json!({ "ok": true, "messages": messages.len() }),
                Err(error) => json!({ "ok": false, "error": describe(&error) }),
            },
        );

        let setup = client
            .batch_execute(
                "DROP TABLE IF EXISTS spike_t; DROP TABLE IF EXISTS spike_fence;
                 CREATE TABLE spike_t (id integer PRIMARY KEY, n integer, j jsonb, at timestamptz,
                   big bigint, r double precision, s text NOT NULL);
                 CREATE TABLE spike_fence (k text PRIMARY KEY, seq bigint NOT NULL);",
            )
            .await;
        report.insert(
            "setup".into(),
            match setup {
                Ok(()) => json!({ "ok": true }),
                Err(error) => json!({ "ok": false, "error": describe(&error) }),
            },
        );

        // Untyped text parameters: OID 0, then the `unknown` pseudo-type, then TEXT.
        report.insert("params_oid0".into(), insert(&client, "1", &unspecified()).await);
        report.insert("params_unknown705".into(), insert(&client, "2", &Type::UNKNOWN).await);
        report.insert("params_text".into(), insert(&client, "3", &Type::TEXT).await);
        report.insert(
            "params_null".into(),
            match exec(&client, "INSERT INTO spike_t (id, n, s) VALUES ($1, $2, $3)", &[
                Text(Some("4")),
                Text(None),
                Text(Some("null n")),
            ])
            .await
            {
                Ok(_) => json!({ "ok": true }),
                Err(error) => json!({ "ok": false, "error": error }),
            },
        );
        report.insert(
            "params_overflow".into(),
            match exec(&client, "INSERT INTO spike_t (id, n, s) VALUES ($1, $2, $3)", &[
                Text(Some("5")),
                Text(Some("99999999999")),
                Text(Some("too big for integer")),
            ])
            .await
            {
                Ok(_) => json!({ "ok": true }),
                Err(error) => json!({ "ok": false, "error": error }),
            },
        );
        report.insert(
            "read_back".into(),
            match client
                .query_typed(
                    "SELECT id::text, n::text, j::text, at::text, big::text, r::text, s FROM spike_t ORDER BY id",
                    &[],
                )
                .await
            {
                Ok(rows) => json!(
                    rows.iter()
                        .map(|row| (0..7)
                            .map(|i| row.get::<_, Option<String>>(i))
                            .collect::<Vec<_>>())
                        .collect::<Vec<_>>()
                ),
                Err(error) => describe(&error),
            },
        );

        // A transaction that commits.
        let commit = async {
            client.batch_execute("BEGIN").await.map_err(|e| describe(&e))?;
            exec(&client, "INSERT INTO spike_t (id, s) VALUES ($1, $2)", &[
                Text(Some("10")),
                Text(Some("committed")),
            ])
            .await?;
            client.batch_execute("COMMIT").await.map_err(|e| describe(&e))?;
            Ok::<_, Value>(())
        }
        .await;
        report.insert(
            "transaction_commit".into(),
            json!({ "result": format!("{commit:?}"), "rows_with_id_10": count(&client, "10").await }),
        );

        // A transaction whose second statement fails: the error, what a third statement gets,
        // then ROLLBACK, and whether the first insert survived.
        let mut rollback = serde_json::Map::new();
        let _ = client.batch_execute("BEGIN").await;
        rollback.insert(
            "first".into(),
            json!(format!(
                "{:?}",
                exec(&client, "INSERT INTO spike_t (id, s) VALUES ($1, $2)", &[
                    Text(Some("20")),
                    Text(Some("rolled back")),
                ])
                .await
            )),
        );
        rollback.insert(
            "duplicate".into(),
            match exec(&client, "INSERT INTO spike_t (id, s) VALUES ($1, $2)", &[
                Text(Some("20")),
                Text(Some("again")),
            ])
            .await
            {
                Ok(_) => json!("accepted?"),
                Err(error) => error,
            },
        );
        rollback.insert(
            "after_error".into(),
            match exec(&client, "SELECT 1", &[]).await {
                Ok(_) => json!("accepted"),
                Err(error) => error,
            },
        );
        rollback.insert(
            "rollback".into(),
            json!(format!("{:?}", client.batch_execute("ROLLBACK").await.map_err(|e| describe(&e)))),
        );
        rollback.insert("rows_with_id_20".into(), count(&client, "20").await);
        report.insert("transaction_rollback".into(), Value::Object(rollback));

        // The fence: a NOT NULL refusal when the checkpoint is already at or past the seq.
        let fence = "INSERT INTO spike_fence (k, seq) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE
            SET seq = CASE WHEN excluded.seq > spike_fence.seq THEN excluded.seq END";
        report.insert(
            "fence".into(),
            json!({
                "advance_to_5": format!("{:?}", exec(&client, fence, &[Text(Some("p/s")), Text(Some("5"))]).await),
                "again_at_3": match exec(&client, fence, &[Text(Some("p/s")), Text(Some("3"))]).await {
                    Ok(_) => json!("accepted?"),
                    Err(error) => error,
                },
            }),
        );

        report.insert(
            "missing_table".into(),
            match exec(&client, "INSERT INTO no_such_table (x) VALUES ($1)", &[Text(Some("1"))]).await
            {
                Ok(_) => json!("accepted?"),
                Err(error) => error,
            },
        );

        // Ten statements in one transaction, one after another.
        let started = now();
        let _ = client.batch_execute("BEGIN").await;
        let mut failures = 0;
        for i in 0..10 {
            let id: &'static str = Box::leak(format!("{}", 100 + i).into_boxed_str());
            if exec(&client, "INSERT INTO spike_t (id, s) VALUES ($1, $2)", &[Text(Some(id)), Text(Some("seq"))])
                .await
                .is_err()
            {
                failures += 1;
            }
        }
        let _ = client.batch_execute("COMMIT").await;
        report.insert(
            "ten_sequential".into(),
            json!({ "ms": now() - started, "failures": failures }),
        );

        Value::Object(report)
    }

    /// Open `n` connections at once, hold them all, and run a 300 ms query on each together.
    pub async fn many(env: &Env, n: usize) -> Value {
        let started = now();
        let connects = futures_util::future::join_all((0..n).map(|_| connect(env, "hyperdrive"))).await;
        let mut clients = Vec::new();
        let mut errors = Vec::new();
        for result in connects {
            match result {
                Ok((client, _)) => clients.push(client),
                Err(error) => errors.push(error),
            }
        }
        let queries = futures_util::future::join_all(
            clients.iter().map(|client| client.simple_query("SELECT pg_sleep(0.3)")),
        )
        .await;
        let failed: Vec<String> =
            queries.iter().filter_map(|q| q.as_ref().err().map(|e| e.to_string())).collect();
        json!({
            "asked": n,
            "connected": clients.len(),
            "connect_errors": errors,
            "query_errors": failed,
            "ms": now() - started,
        })
    }

    pub async fn ping(env: &Env) -> Value {
        let started = now();
        match connect(env, "hyperdrive").await {
            Ok((client, info)) => match client.simple_query("SELECT 1").await {
                Ok(_) => json!({ "ok": true, "info": info, "ms": now() - started }),
                Err(error) => json!({ "ok": false, "query": describe(&error), "ms": now() - started }),
            },
            Err(error) => json!({ "ok": false, "connect": error, "ms": now() - started }),
        }
    }
}

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let url = req.url()?;
    let segments: Vec<String> =
        url.path_segments().map(|s| s.map(str::to_string).collect()).unwrap_or_default();
    match segments.as_slice() {
        [obj, name, _route] if obj == "obj" => {
            env.durable_object("SPIKE")?.get_by_name(name)?.fetch_with_request(req).await
        }
        _ => Response::error("use /obj/{name}/{run|alarm|result|ping}", 404),
    }
}

#[durable_object]
pub struct PgSpike {
    state: State,
    env: Env,
}

impl DurableObject for PgSpike {
    fn new(state: State, env: Env) -> Self {
        Self { state, env }
    }

    async fn fetch(&self, req: Request) -> Result<Response> {
        let url = req.url()?;
        let route = url.path_segments().and_then(|mut s| s.next_back()).unwrap_or("").to_string();
        match route.as_str() {
            "run" => Response::from_json(&checks(&self.env).await),
            "ping" => Response::from_json(&ping(&self.env).await),
            #[cfg(feature = "pg")]
            "many" => {
                let n = url
                    .query_pairs()
                    .find(|(k, _)| k == "n")
                    .and_then(|(_, v)| v.parse().ok())
                    .unwrap_or(8);
                Response::from_json(&pg::many(&self.env, n).await)
            }
            "alarm" => {
                self.state.storage().delete("report").await?;
                self.state.storage().set_alarm(std::time::Duration::from_millis(10)).await?;
                Response::ok("armed")
            }
            "result" => {
                let report: Option<Value> = self.state.storage().get("report").await?;
                Response::from_json(&report)
            }
            _ => Response::error("unknown route", 404),
        }
    }

    async fn alarm(&self) -> Result<Response> {
        let report = checks(&self.env).await;
        self.state.storage().put("report", &report).await?;
        Response::ok("done")
    }
}

#[cfg(feature = "pg")]
async fn checks(env: &Env) -> Value {
    pg::run(env).await
}

#[cfg(feature = "pg")]
async fn ping(env: &Env) -> Value {
    pg::ping(env).await
}

#[cfg(not(feature = "pg"))]
async fn checks(_env: &Env) -> Value {
    serde_json::json!({ "pg": "off" })
}

#[cfg(not(feature = "pg"))]
async fn ping(_env: &Env) -> Value {
    serde_json::json!({ "pg": "off" })
}
