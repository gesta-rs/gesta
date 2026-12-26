//! The fixture's private Fetch endpoint. Like the Worker recorder, stores positions, not payloads.

use std::{cell::OnceCell, rc::Rc};

use gesta_conformance::fixture::{
    self, Ledger, Recorded,
    till::{CashUp, Drawer},
};
use gesta_host::{
    fetch::{Fetch, HttpHandler, HttpRequest, HttpResponse},
    handlers::Handlers,
};
use rusqlite::{Connection, Result, params};
use serde::Deserialize;

pub const NAME: &str = "RECORDER";
pub const SCHEMA: &str = "
    CREATE TABLE entries (arrival INTEGER PRIMARY KEY, key TEXT NOT NULL UNIQUE,
                          stream TEXT NOT NULL, seq INTEGER NOT NULL);
    CREATE INDEX arrival_per_stream ON entries(stream, arrival);
    CREATE TABLE refused (key TEXT PRIMARY KEY);
    CREATE TABLE unavailable (stream TEXT PRIMARY KEY);";

// The application validates handler coverage before it provisions the recorder file.
#[derive(Clone, Default)]
pub struct Endpoint(Rc<OnceCell<Recorder>>);

impl Endpoint {
    pub fn handlers(&self) -> Handlers {
        let handler = HttpHandler::<_, Recorded>::new(self.clone(), fixture::RECORDER_URL);
        Handlers::new().with::<Ledger, _>(handler).keeper::<CashUp, _>(Drawer(self.clone()))
    }

    pub fn bind(self, db: Rc<Connection>) -> std::result::Result<Recorder, String> {
        let recorder = Recorder(db);
        self.0.set(recorder.clone()).map_err(|_| "recorder already bound")?;
        Ok(recorder)
    }
}

impl Fetch for Endpoint {
    async fn post(&self, request: HttpRequest) -> std::result::Result<HttpResponse, String> {
        let recorder = self.0.get().ok_or("recorder not bound")?;
        let batch = serde_json::from_str(&request.body).map_err(|e| e.to_string())?;
        let status = recorder.post(batch).map_err(|e| e.to_string())?;
        Ok(HttpResponse { status, body: String::new() })
    }
}

#[derive(Deserialize)]
struct Batch {
    #[serde(default)]
    entries: Vec<Entry>,
    #[serde(default)]
    rewrites: Vec<Rewrite>,
}

#[derive(Deserialize)]
struct Entry {
    key: String,
    stream: String,
    seq: u64,
}

#[derive(Deserialize)]
struct Rewrite {
    key: String,
    new: Option<serde::de::IgnoredAny>,
}

#[cfg(test)]
#[test]
fn a_refused_recall_leaves_no_marker_and_retries_atomically_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("recorder.sqlite");
    let db = Connection::open(&file).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let recorder = Recorder(Rc::new(db));
    let keep = r#"{"entries":[{"stream":"kept","seq":1,"key":"sale"}]}"#;
    let recall = r#"{
        "entries":[{"stream":"recalled","seq":1,"key":"recall"}],
        "rewrites":[{"key":"sale","new":null}]
    }"#;
    assert_eq!(recorder.post(serde_json::from_str(keep).unwrap()).unwrap(), 200);
    recorder.refuse("sale", true).unwrap();
    drop(recorder);

    let recorder = Recorder(Rc::new(Connection::open(&file).unwrap()));
    assert_eq!(recorder.post(serde_json::from_str(recall).unwrap()).unwrap(), 422);
    assert_eq!(recorder.held("kept").unwrap(), [1]);
    assert!(recorder.held("recalled").unwrap().is_empty());
    recorder.refuse("sale", false).unwrap();
    for _ in 0..2 {
        assert_eq!(recorder.post(serde_json::from_str(recall).unwrap()).unwrap(), 200);
    }
    assert!(recorder.held("kept").unwrap().is_empty());
    assert_eq!(recorder.held("recalled").unwrap(), [1]);
}

#[derive(Clone)]
pub struct Recorder(Rc<Connection>);

impl Recorder {
    fn post(&self, batch: Batch) -> Result<u16> {
        let tx = self.0.unchecked_transaction()?;
        for entry in &batch.entries {
            if tx
                .prepare_cached("SELECT 1 FROM unavailable WHERE stream = ?")?
                .exists([&entry.stream])?
            {
                return Ok(503);
            }
        }
        let keys =
            batch.entries.iter().map(|e| &e.key).chain(batch.rewrites.iter().map(|r| &r.key));
        for key in keys {
            if tx.prepare_cached("SELECT 1 FROM refused WHERE key = ?")?.exists([key])? {
                return Ok(422);
            }
        }
        for entry in batch.entries {
            tx.prepare_cached("INSERT INTO entries(key, stream, seq) VALUES (?, ?, ?) ON CONFLICT(key) DO NOTHING")?
                .execute(params![entry.key, entry.stream, entry.seq])?;
        }
        for rewrite in batch.rewrites {
            if rewrite.new.is_none() {
                tx.prepare_cached("DELETE FROM entries WHERE key = ?")?.execute([rewrite.key])?;
            }
        }
        tx.commit()?;
        gesta_native::barrier("fixture-recorder-commit");
        Ok(200)
    }

    pub fn held(&self, stream: &str) -> Result<Vec<u64>> {
        self.0
            .prepare_cached("SELECT seq FROM entries WHERE stream = ? ORDER BY arrival")?
            .query_map([stream], |row| row.get(0))?
            .collect()
    }

    pub fn refuse(&self, key: &str, refused: bool) -> Result<()> {
        let sql = if refused {
            "INSERT OR IGNORE INTO refused VALUES (?)"
        } else {
            "DELETE FROM refused WHERE key = ?"
        };
        self.0.execute(sql, [key])?;
        Ok(())
    }

    pub fn down(&self, stream: &str, down: bool) -> Result<()> {
        let sql = if down {
            "INSERT OR IGNORE INTO unavailable VALUES (?)"
        } else {
            "DELETE FROM unavailable WHERE stream = ?"
        };
        self.0.execute(sql, [stream])?;
        Ok(())
    }
}
