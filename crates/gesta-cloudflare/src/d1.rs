//! D1: where an object's drain applies projections' statements, and typed binding lookups.

use std::{pin::pin, time::Duration};

use futures_util::future::{Either, select};
use gesta_core::{
    Json, SqlArg, Statement,
    bindings::{Binding, Queue, Sqlite},
};
use gesta_host::{
    Lane, LaneReport,
    projections::{self, Database, DbError, Schema},
};
use worker::{D1Database, Delay, Env, wasm_bindgen::JsValue};

/// Typed lookups of the bindings a model declares (`env.d1_of(LEDGER)`), so a binding's name
/// and kind come from the same const the model and the deployment use.
pub trait Bindings {
    fn d1_of(&self, binding: Binding<Sqlite>) -> worker::Result<D1Database>;
    fn queue_of<M>(&self, binding: Binding<Queue<M>>) -> worker::Result<worker::Queue>;
}

impl Bindings for Env {
    fn d1_of(&self, binding: Binding<Sqlite>) -> worker::Result<D1Database> {
        self.d1(binding.name())
    }

    fn queue_of<M>(&self, binding: Binding<Queue<M>>) -> worker::Result<worker::Queue> {
        self.queue(binding.name())
    }
}

/// A D1 error's message and cause, as text (`worker::Error`'s `Display` prints a debug dump).
pub fn error_text(error: worker::Error) -> String {
    match error {
        worker::Error::D1(error) => {
            let message: String = AsRef::<worker::js_sys::Error>::as_ref(&error).message().into();
            match error.cause() {
                cause if cause == "unknown error" || message.contains(&cause) => message,
                cause => format!("{message}: {cause}"),
            }
        }
        other => other.to_string(),
    }
}

fn arg(value: &SqlArg) -> JsValue {
    match value {
        SqlArg::Null => JsValue::NULL,
        // Sql::exec refuses integers a JavaScript number cannot hold.
        #[allow(clippy::cast_precision_loss)]
        SqlArg::Integer(n) => JsValue::from_f64(*n as f64),
        SqlArg::Real(x) => JsValue::from_f64(*x),
        SqlArg::Text(text) => JsValue::from_str(text),
    }
}

struct Db {
    db: D1Database,
    timeout: Duration,
}

impl Database for Db {
    async fn batch(&self, statements: Vec<Statement>) -> Result<Vec<Vec<Json>>, DbError> {
        let failed = |error| DbError::sqlite(error_text(error));
        let mut prepared = Vec::with_capacity(statements.len());
        for statement in &statements {
            let params: Vec<JsValue> = statement.params.iter().map(arg).collect();
            let bound = self.db.prepare(&statement.sql).bind(&params).map_err(failed)?;
            prepared.push(bound);
        }
        let batch = self.db.batch(prepared);
        let results = match select(pin!(batch), pin!(Delay::from(self.timeout))).await {
            Either::Left((results, _)) => results.map_err(failed)?,
            Either::Right(((), _)) => {
                let waited = self.timeout.as_millis();
                return Err(DbError::unreachable(format!("no answer in {waited} ms")));
            }
        };
        let mut rows = Vec::with_capacity(results.len());
        for result in &results {
            if let Some(error) = result.error() {
                return Err(DbError::sqlite(error));
            }
            rows.push(result.results::<Json>().map_err(failed)?);
        }
        Ok(rows)
    }
}

/// Apply a `d1:` lane to the database bound as `name` (see `gesta_host::projections`).
pub(crate) async fn apply_lane(
    env: &Env,
    name: &str,
    schema: &Schema<'_>,
    lane: &Lane,
    timeout: Duration,
    #[cfg(feature = "local-observe")] observed: gesta_host::observe::Lane,
) -> LaneReport {
    match env.d1(name) {
        #[cfg(not(feature = "local-observe"))]
        Ok(db) => projections::apply_lane(&Db { db, timeout }, schema, lane).await,
        #[cfg(feature = "local-observe")]
        Ok(db) => {
            projections::apply_lane_observed(&Db { db, timeout }, schema, lane, |entries| {
                Some(crate::observe::send(observed, entries))
            })
            .await
        }
        // A missing binding is a deployment mistake; retry, so fixing the binding recovers.
        Err(error) => LaneReport::failed(lane, format!("D1 binding {name}: {error}"), true),
    }
}

/// Run one statement on `db` and return its rows as JSON objects.
pub async fn query(db: &D1Database, statement: &Statement) -> Result<Vec<Json>, String> {
    let params: Vec<JsValue> = statement.params.iter().map(arg).collect();
    let bound = db.prepare(&statement.sql).bind(&params).map_err(error_text)?;
    let result = bound.all().await.map_err(error_text)?;
    if let Some(error) = result.error() {
        return Err(error);
    }
    result.results::<Json>().map_err(error_text)
}
