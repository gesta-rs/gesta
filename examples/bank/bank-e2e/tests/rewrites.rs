//! Rewriting history end to end: notes the base build stored plain, sealed by the `sealed-notes`
//! build's `SealNotes` run, and an account's delete. Two phases over two builds of the Worker,
//! ignored by default:
//!
//! ```text
//! BANK_FEATURES=late-consumers BANK_ARCHIVE_KEEP=4 BANK_SEGMENT_ROWS=5 \
//!   cargo run -p bank-infra -- dev --stage m18 --port 8798
//! BANK_URL=http://127.0.0.1:8798 cargo test -p bank-e2e --test rewrites -- --ignored write_notes
//! # Restart the Worker sealing notes, over the same local state:
//! BANK_FEATURES=late-consumers,sealed-notes BANK_ARCHIVE_KEEP=4 BANK_SEGMENT_ROWS=5 \
//!   cargo run -p bank-infra -- dev --stage m18 --port 8798
//! BANK_URL=http://127.0.0.1:8798 cargo test -p bank-e2e --features sealed-notes \
//!   --test rewrites -- --ignored --test-threads 1
//! # Then search the stage's rows and R2 files as guides/retrofitting-sealing shows: none holds
//! # a note, and the control, an account id, is found.
//! ```
//!
//! With `BANK_NOTES_COMPACT=1` in both phases, phase one also compacts every second account: its
//! plain notes are gone from its history, and phase two must reach the copies.
//!
//! `BANK_NOTES_ACCOUNTS` (default 200) sets how many accounts phase one opens, each with
//! [`NOTES`] deposits whose notes start with [`MARKER`]; `BANK_NOTES_RUN` (default `n1`) names
//! the accounts (`{run}a{i}`) and the rewrite run. `BANK_PATIENCE_SECS` (default 600) bounds the
//! waits. The delete test runs against either build.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bank_domain::{Account, AccountState, Deposit, NoteText, Open, WELCOME_BONUS};
use gesta_client::{DomainExt, Http, RewriteResponse};
use gesta_core::{DROPPED_KIND, StreamId};
use serde_json::Value;

/// What every note in this suite starts with.
const MARKER: &str = "note-marker";
/// Deposits with a note per account. With `Opened` and the welcome bonus, an account holds 10
/// events, past `BANK_ARCHIVE_KEEP=4` plus `BANK_SEGMENT_ROWS=5`, so its oldest notes are
/// archived and the run rewrites segments as well as rows.
const NOTES: u64 = 8;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
}

fn base() -> String {
    env("BANK_URL", "http://127.0.0.1:8788".to_string()).trim_end_matches('/').to_string()
}

fn bank() -> Http {
    let http = Http::new(base()).timeout(Duration::from_secs(60));
    match std::env::var("BANK_ACCESS_KEY") {
        Ok(key) => http.bearer(key),
        Err(_) => http,
    }
}

fn run() -> String {
    env("BANK_NOTES_RUN", "n1".to_string())
}

fn patience() -> Duration {
    Duration::from_secs(env("BANK_PATIENCE_SECS", 600))
}

/// A unique id per call: run start (ms) plus a counter.
fn fresh(prefix: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let started = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
    format!("{prefix}{started}x{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

/// A note, as this build sends it: plain in the base build, to be sealed by the account in the
/// `sealed-notes` build.
#[cfg(not(feature = "sealed-notes"))]
fn note(text: String) -> Option<NoteText> {
    Some(text)
}

#[cfg(feature = "sealed-notes")]
fn note(text: String) -> Option<NoteText> {
    Some(gesta_core::Sealed::own(text))
}

/// Whether phase one compacts account `i` once its notes are written.
fn compacts(i: u64) -> bool {
    env("BANK_NOTES_COMPACT", 0) == 1 && i % 2 == 1
}

fn note_text(run: &str, account: u64, n: u64) -> String {
    format!("{MARKER} {run} {account} {n}")
}

/// `GET path` on the bank's own routes, with the access key when one is set.
fn get(path: &str) -> (u16, Value) {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(60)))
        .build()
        .into();
    let mut request = agent.get(format!("{}{path}", base()));
    if let Ok(key) = std::env::var("BANK_ACCESS_KEY") {
        request = request.header("authorization", format!("Bearer {key}"));
    }
    let response = request.call().unwrap();
    let status = response.status().as_u16();
    let text = response.into_body().read_to_string().unwrap();
    (status, serde_json::from_str(&text).unwrap_or(Value::String(text)))
}

/// `GET path` until `done` holds of its answer, waiting up to `patience`.
fn get_until(path: &str, done: impl Fn(u16, &Value) -> bool) -> Value {
    let deadline = Instant::now() + patience();
    loop {
        let (status, body) = get(path);
        if done(status, &body) {
            return body;
        }
        assert!(Instant::now() < deadline, "{path}: {status} {body}");
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// An account's movements, once `count` deposits are among them. The welcome bonus is one, with
/// no note.
fn deposits(account: &str, count: usize) -> Vec<Value> {
    let path = format!("/movements?account={account}");
    let rows = get_until(&path, |status, rows| {
        status == 200
            && rows.as_array().is_some_and(|rows| {
                rows.iter().filter(|row| row["kind"] == "Deposited").count() >= count
            })
    });
    rows.as_array().cloned().unwrap_or_default()
}

async fn open(bank: &Http, id: &str) {
    let opened = bank
        .send::<Account, Open>(id, &Open { owner: id.into(), holder: None }, format!("open-{id}"))
        .await;
    assert!(opened.is_ok(), "open {id}: {opened:?}");
}

async fn deposit(bank: &Http, id: &str, amount: u64, text: String, command_id: String) {
    let deposit = Deposit { amount, note: note(text) };
    let sent = bank.send::<Account, Deposit>(id, &deposit, command_id).await;
    assert!(sent.is_ok(), "deposit to {id}: {sent:?}");
}

// ANCHOR: write-notes
/// Phase one, on the base build: accounts whose deposits carry notes, stored plain, and copied
/// plain into the ledger.
#[cfg(not(feature = "sealed-notes"))]
#[tokio::test(flavor = "current_thread")]
#[ignore = "needs a running bank Worker; see the module docs"]
async fn write_notes() {
    use futures_util::{StreamExt, stream};

    let (bank, run) = (bank(), run());
    let accounts: u64 = env("BANK_NOTES_ACCOUNTS", 200);
    let started = Instant::now();
    stream::iter(0..accounts)
        .for_each_concurrent(16, |i| {
            let (bank, run) = (&bank, &run);
            async move {
                let id = format!("{run}a{i}");
                open(bank, &id).await;
                for n in 1..=NOTES {
                    deposit(bank, &id, n, note_text(run, i, n), format!("dep-{id}-{n}")).await;
                }
            }
        })
        .await;
    println!("{accounts} accounts with {NOTES} notes each in {:?}", started.elapsed());
    for id in (0..accounts).filter(|i| compacts(*i)).map(|i| format!("{run}a{i}")) {
        // Its events go once every consumer has them.
        let compacted = bank.compact::<bank_domain::BringForward>(&id).await.unwrap();
        let account = gesta_core::Address::aggregate("Account", &id);
        let deadline = Instant::now() + patience();
        while bank.compaction_status(&account).await.unwrap().floor != compacted.base {
            assert!(Instant::now() < deadline, "{id} still holds its events");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let rows = deposits(&format!("{run}a0"), NOTES as usize + 1);
    let notes: Vec<Value> =
        rows.iter().map(|row| row["note"].clone()).filter(|n| !n.is_null()).collect();
    let written: Vec<Value> = (1..=NOTES).map(|n| Value::from(note_text(&run, 0, n))).collect();
    assert_eq!(notes, written);
}
// ANCHOR_END: write-notes

/// Phase two, on the `sealed-notes` build: one run seals every note phase one stored, in history
/// (archived segments included), every copy, and the ledger. Each sealed note opens to its text.
#[cfg(feature = "sealed-notes")]
#[tokio::test(flavor = "current_thread")]
#[ignore = "needs a running bank Worker; see the module docs"]
async fn seal_notes() {
    use bank_domain::SealNotes;
    use gesta_client::{Domain, Revealed, RunState};
    use gesta_core::Rewrite;

    let (bank, run) = (bank(), run());
    let accounts: u64 = env("BANK_NOTES_ACCOUNTS", 200);
    let started = Instant::now();
    // ANCHOR: run-seal-notes
    let mut status = bank.rewrite_run(SealNotes::NAME, &run, &Value::Null).await.unwrap();
    let deadline = Instant::now() + patience();
    while status.state != RunState::Complete {
        assert!(Instant::now() < deadline, "{status:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
        status = bank.rewrite_run_status(SealNotes::NAME, &run).await.unwrap();
    }
    assert!(status.failures.is_empty(), "{status:?}");
    // ANCHOR_END: run-seal-notes
    println!("SealNotes run {run} complete in {:?}: {:?}", started.elapsed(), status.passes);

    for i in 0..accounts {
        let id = format!("{run}a{i}");
        // History: no deposit is still stored with a plain note.
        let events = bank.events(&StreamId::new("Account", id.clone()), 0, 1_000).await.unwrap();
        for event in &events {
            let plain = event.payload.get("note").and_then(Value::as_str);
            assert!(plain.is_none(), "{id}/{}: {:?}", event.seq, event.payload);
        }
        // The ledger: each note a box, which the account opens to the note written.
        let rows = deposits(&id, NOTES as usize + 1);
        if compacts(i) {
            // Their events are gone, so their rows are blanked; the keeper's copies are deleted.
            get_until(&format!("/movements?account={id}"), |_, rows| {
                rows.as_array().is_some_and(|rows| rows.iter().all(|row| row["note"].is_null()))
            });
            get_until(&format!("/accounts/{id}/compacted"), |_, kept| {
                kept == &Value::Array(vec![])
            });
            continue;
        }
        let boxes: Vec<Value> = rows
            .iter()
            .filter_map(|row| row["note"].as_str())
            .map(|text| serde_json::from_str(text).unwrap_or_else(|e| panic!("{id}: {text}: {e}")))
            .collect();
        assert_eq!(boxes.len(), NOTES as usize, "{id}: {rows:?}");
        let opened = bank.reveal(&boxes).await.unwrap();
        let texts: Vec<Value> = (1..=NOTES).map(|n| Value::from(note_text(&run, i, n))).collect();
        let revealed: Vec<Value> = opened
            .into_iter()
            .map(|answer| match answer {
                Ok(Revealed::Value(value)) => value,
                other => panic!("{id}: {other:?}"),
            })
            .collect();
        assert_eq!(revealed, texts, "{id}");
    }

    // A new deposit's note is sealed at ingress.
    let id = format!("{run}a0");
    deposit(&bank, &id, 9, note_text(&run, 0, 9), fresh("dep")).await;
    let rows = deposits(&id, NOTES as usize + 2);
    let last = rows.iter().rev().find(|row| row["kind"] == "Deposited").unwrap();
    assert!(last["note"].as_str().is_some_and(|text| text.contains("$gesta:sealed")), "{last}");
}

// ANCHOR: delete-e2e
/// An account deleted: its history dropped, its ledger rows removed, and its id free to open
/// again, its version going on.
#[tokio::test(flavor = "current_thread")]
#[ignore = "needs a running bank Worker; see the module docs"]
async fn an_account_is_deleted_with_its_history_and_ledger_rows() {
    let bank = bank();
    let id = fresh("del");
    open(&bank, &id).await;
    deposit(&bank, &id, 5, format!("{MARKER} deleted"), fresh("dep")).await;
    // The welcome bonus and the deposit, in the ledger.
    deposits(&id, 2);

    let deleted = bank.delete::<Account>(&id, fresh("delete")).await.unwrap();
    let RewriteResponse::Done { receipt } = deleted else { panic!("{deleted:?}") };
    assert_eq!(receipt.changed, 3, "Opened, the bonus and the deposit");

    let state = bank.state::<Account>(&id).await.unwrap();
    assert_eq!((state.state, state.version), (AccountState::default(), 3));
    let events = bank.events(&StreamId::new("Account", id.clone()), 0, 100).await.unwrap();
    assert!(events.iter().all(|event| event.kind == DROPPED_KIND), "{events:?}");
    get_until(&format!("/accounts?id={id}"), |status, rows| {
        status == 200 && rows == &Value::Array(vec![])
    });
    get_until(&format!("/movements?account={id}"), |status, rows| {
        status == 200 && rows == &Value::Array(vec![])
    });

    // A new command id: the first `Open`'s stays used.
    let again = Open { owner: id.clone(), holder: None };
    let opened = bank.send::<Account, Open>(&id, &again, fresh("reopen")).await;
    assert!(opened.is_ok(), "{opened:?}");
    let deadline = Instant::now() + patience();
    loop {
        let state = bank.state::<Account>(&id).await.unwrap();
        if state.state.balance == WELCOME_BONUS {
            assert_eq!(state.version, 5, "the version goes on");
            break;
        }
        assert!(Instant::now() < deadline, "{state:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
// ANCHOR_END: delete-e2e
