//! The bank's external handler destination, behind a separate loopback listener.

use std::rc::Rc;

use gesta_core::{DELETE_REWRITE, Json};
use gesta_native::http::{Request, Response, bearer, body, error, json};
use rusqlite::{Connection, Result, params};
use serde::Deserialize;
use serde_json::json;

pub const STORE: &str = "RECORDER";
pub const SCHEMA: &str = "
    CREATE TABLE entries (
        arrived INTEGER PRIMARY KEY, key TEXT NOT NULL UNIQUE, projection TEXT NOT NULL,
        stream TEXT NOT NULL, seq INTEGER NOT NULL, kind TEXT NOT NULL, event TEXT NOT NULL);
    CREATE INDEX first_arrival ON entries(projection, stream, arrived);
    CREATE TABLE arrivals (
        n INTEGER PRIMARY KEY, projection TEXT NOT NULL, stream TEXT NOT NULL, seq INTEGER NOT NULL);
    CREATE INDEX every_arrival ON arrivals(projection, stream, n);
    CREATE TABLE refused (key TEXT PRIMARY KEY);";

#[derive(Deserialize)]
struct Batch {
    projection: String,
    #[serde(default)]
    entries: Vec<Entry>,
    #[serde(default)]
    rewrites: Vec<Rewrite>,
    recall: Option<Recall>,
}

#[derive(Deserialize)]
struct Entry {
    key: String,
    stream: String,
    seq: u64,
    kind: String,
    event: Json,
}

#[derive(Deserialize)]
struct Rewrite {
    key: String,
    // Only an explicit null means delete. Don't treat a malformed rewrite as one.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    new: Option<Replacement>,
}

#[derive(Deserialize)]
struct Replacement {
    kind: String,
    event: Json,
}

#[derive(Deserialize)]
struct Recall {
    stream: String,
    through: u64,
    name: String,
}

fn write(db: &Connection, batch: Batch) -> Result<Response> {
    let tx = db.unchecked_transaction()?;
    let keys = batch.entries.iter().map(|e| &e.key).chain(batch.rewrites.iter().map(|r| &r.key));
    for key in keys {
        if tx.prepare_cached("SELECT 1 FROM refused WHERE key=?")?.exists([key])? {
            return Ok(error(422, &format!("entry {key} is refused")));
        }
    }
    for entry in &batch.entries {
        tx.prepare_cached("INSERT INTO arrivals(projection,stream,seq) VALUES(?,?,?)")?
            .execute(params![batch.projection, entry.stream, entry.seq])?;
        tx.prepare_cached(
            "INSERT INTO entries(key,projection,stream,seq,kind,event) VALUES(?,?,?,?,?,?)
             ON CONFLICT(key) DO NOTHING",
        )?
        .execute(params![
            entry.key,
            batch.projection,
            entry.stream,
            entry.seq,
            entry.kind,
            entry.event.to_string(),
        ])?;
    }
    for rewrite in &batch.rewrites {
        if let Some(new) = &rewrite.new {
            tx.execute(
                "UPDATE entries SET kind=?,event=? WHERE key=?",
                params![new.kind, new.event.to_string(), rewrite.key],
            )?;
        } else {
            tx.execute("DELETE FROM entries WHERE key=?", [&rewrite.key])?;
        }
    }
    if let Some(recall) = batch.recall {
        let sql = if recall.name == DELETE_REWRITE {
            "DELETE FROM entries WHERE projection=? AND stream=? AND seq<=?"
        } else {
            "UPDATE entries SET event=json_remove(event, '$.note')
             WHERE projection=? AND stream=? AND seq<=? AND json_type(event, '$.note')='text'"
        };
        tx.execute(sql, params![batch.projection, recall.stream, recall.through])?;
    }
    tx.commit()?;
    gesta_native::barrier("recorder-commit");
    Ok(json(200, &json!({"written":batch.entries.len(),"rewritten":batch.rewrites.len()})))
}

fn list(db: &Connection, arrivals: bool, stream: &str, projection: &str) -> Result<Vec<Json>> {
    let sql = if arrivals {
        "SELECT seq FROM arrivals WHERE stream=? AND projection=? ORDER BY n"
    } else {
        "SELECT seq,key,kind,event FROM entries WHERE stream=? AND projection=? ORDER BY arrived"
    };
    let mut statement = db.prepare(sql)?;
    statement
        .query_map([stream, projection], |row| {
            let seq: u64 = row.get(0)?;
            if arrivals {
                return Ok(Json::from(seq));
            }
            let key: String = row.get(1)?;
            let kind: String = row.get(2)?;
            let bytes = row.get_ref(3)?.as_bytes().map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    3,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })?;
            let event: Json = serde_json::from_slice(bytes).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    3,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })?;
            Ok(json!({"key":key,"seq":seq,"kind":kind,"event":event}))
        })?
        .collect()
}

fn refuse(db: &Connection, key: &str, refused: bool) -> Result<Response> {
    let sql = if refused {
        "INSERT OR IGNORE INTO refused(key) VALUES(?)"
    } else {
        "DELETE FROM refused WHERE key=?"
    };
    db.execute(sql, [key])?;
    Ok(json(200, &json!({"key":key})))
}

pub async fn route(mut req: Request, db: Rc<Connection>, key: Rc<str>) -> Response {
    if !bearer(&req, &key) {
        return error(401, "unauthorized");
    }
    let param = |name| super::param(&req, name);
    let result = match (req.method().as_str(), req.uri().path()) {
        ("POST", "/entries") => {
            let bytes = match body(&mut req, 32 * 1024 * 1024).await {
                Ok(bytes) => bytes,
                Err(response) => return response,
            };
            match serde_json::from_slice(&bytes) {
                Ok(batch) => write(&db, batch),
                Err(_) => return error(400, "invalid batch"),
            }
        }
        ("GET", path @ ("/entries" | "/arrivals")) => list(
            &db,
            path == "/arrivals",
            &param("stream").unwrap_or_default(),
            param("projection").as_deref().unwrap_or("Feed"),
        )
        .map(|rows| json(200, &rows)),
        ("POST", "/refuse") => refuse(
            &db,
            &param("key").unwrap_or_default(),
            param("refused").as_deref() != Some("false"),
        ),
        _ => return error(404, "not found"),
    };
    result.unwrap_or_else(|_| error(500, "recorder database error"))
}

// A private, per-process script for the Feed transport. The parent arms it after catch-up
// and restores service only after observing the refund. Neither listener exposes a fault API.
#[cfg(feature = "test-hooks")]
pub(crate) use script::ScriptedFetch;

#[cfg(feature = "test-hooks")]
mod script {
    use std::{fs, io::Write, path::PathBuf};

    use gesta_host::fetch::{Fetch, HttpRequest, HttpResponse};
    use gesta_native::resources::NativeFetch;

    pub(crate) struct ScriptedFetch {
        fetch: NativeFetch,
        dir: Option<PathBuf>,
    }

    impl ScriptedFetch {
        pub(crate) fn new(fetch: NativeFetch) -> Self {
            Self { fetch, dir: std::env::var_os("BANK_TEST_FEED_FAULT").map(PathBuf::from) }
        }
    }

    impl Fetch for ScriptedFetch {
        async fn post(&self, request: HttpRequest) -> Result<HttpResponse, String> {
            let Some(dir) = &self.dir else {
                return self.fetch.post(request).await;
            };
            if dir.join("down").exists() {
                fs::OpenOptions::new()
                    .append(true)
                    .create(true)
                    .open(dir.join("unavailable"))
                    .and_then(|mut file| file.write_all(b"x"))
                    .map_err(|_| "fault journal failed")?;
                return Ok(HttpResponse { status: 503, body: String::new() });
            }
            let armed = dir.join("armed");
            let debit = if armed.exists() {
                let stream = fs::read_to_string(&armed).map_err(|_| "fault script failed")?;
                let batch: super::Batch =
                    serde_json::from_str(&request.body).map_err(|_| "invalid Feed batch")?;
                batch.entries.iter().any(|entry| entry.stream == stream && entry.kind == "Debited")
            } else {
                false
            };
            let answer = self.fetch.post(request).await?;
            if debit && (200..300).contains(&answer.status) {
                fs::rename(armed, dir.join("down")).map_err(|_| "fault script failed")?;
                return Err("canary-lost-feed-answer".into());
            }
            Ok(answer)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_explicit_null_deletes_an_entry() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let batch = |rewrite| {
            serde_json::from_value::<Batch>(json!({
                "projection":"Feed", "rewrites":[rewrite]
            }))
        };
        assert!(batch(json!({"key":"a"})).is_err());
        write(
            &db,
            serde_json::from_value(json!({"projection":"Feed","entries":[
                {"key":"a","stream":"s","seq":1,"kind":"Deposit","event":{"note":"plain"}}
            ]}))
            .unwrap(),
        )
        .unwrap();
        let replacement = json!({"key":"a","new":{"kind":"Sealed","event":{"note":{"box":1}}}});
        write(&db, batch(replacement).unwrap()).unwrap();
        assert_eq!(
            list(&db, false, "s", "Feed").unwrap(),
            [json!({"key":"a","seq":1,"kind":"Sealed","event":{"note":{"box":1}}})]
        );
        write(&db, batch(json!({"key":"a","new":null})).unwrap()).unwrap();
        assert!(list(&db, false, "s", "Feed").unwrap().is_empty());
        assert_eq!(list(&db, true, "s", "Feed").unwrap(), [Json::from(1)]);
    }
    #[test]
    fn refused_batches_are_atomic_and_retries_only_repeat_arrivals() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let batch = || {
            serde_json::from_value(json!({"projection":"Feed","entries":[
                {"key":"a","stream":"s","seq":2,"kind":"Deposit","event":{"note":"plain"}},
                {"key":"b","stream":"s","seq":1,"kind":"Deposit","event":{"note":{"box":1}}}
            ]}))
            .unwrap()
        };
        refuse(&db, "b", true).unwrap();
        assert_eq!(write(&db, batch()).unwrap().status(), 422);
        assert!(list(&db, true, "s", "Feed").unwrap().is_empty());
        refuse(&db, "b", false).unwrap();
        write(&db, batch()).unwrap();
        write(&db, batch()).unwrap();
        assert_eq!(list(&db, true, "s", "Feed").unwrap(), [2, 1, 2, 1].map(Json::from));
        let recall = |name| {
            serde_json::from_value(json!({"projection":"Feed",
            "recall":{"stream":"s","through":2,"name":name}}))
            .unwrap()
        };
        write(&db, recall("SealNotes")).unwrap();
        assert_eq!(
            list(&db, false, "s", "Feed").unwrap(),
            [
                json!({"key":"a","seq":2,"kind":"Deposit","event":{}}),
                json!({"key":"b","seq":1,"kind":"Deposit","event":{"note":{"box":1}}}),
            ]
        );
        write(&db, recall(DELETE_REWRITE)).unwrap();
        assert!(list(&db, false, "s", "Feed").unwrap().is_empty());
    }
}
