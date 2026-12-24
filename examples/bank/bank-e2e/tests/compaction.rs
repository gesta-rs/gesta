//! Compacting an account end to end: its events handed to the keeper, removed, and still reached
//! by a delete. Needs the bank's `late-consumers` build, whose ledger lists movements, and its
//! recorder. Ignored by default:
//!
//! ```text
//! BANK_FEATURES=late-consumers cargo run -p bank-infra -- dev --port 8788
//! BANK_FEATURES=late-consumers cargo run -p bank-infra -- dev --worker recorder --port 8789
//! BANK_URL=http://127.0.0.1:8788 BANK_RECORDER_URL=http://127.0.0.1:8789 \
//!   cargo test -p bank-e2e --test compaction -- --ignored
//! ```
//!
//! `BANK_COMPACT_DEPOSITS` (default 60) sets how much history the account gets first. With
//! `BANK_ARCHIVE_KEEP` and `BANK_SEGMENT_ROWS` small at deploy, most of it comes from the archive.
//! With the Worker built with `BANK_COMPACT_AFTER`, set the same here: accounts then compact
//! themselves, and the test of that runs in place of the one that asks. `BANK_PATIENCE_SECS`
//! (default 60) bounds the waits.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bank_domain::{Account, AccountSummary, BringForward, Deposit, Open, Summary, WELCOME_BONUS};
use futures_util::{StreamExt, stream};
use gesta_client::{DomainExt, Http, RewriteResponse, Sent};
use gesta_core::{Address, DROPPED_KIND, StreamId};
use serde_json::{Value, json};

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
}

fn url(name: &str, default: &str) -> String {
    env(name, default.to_string()).trim_end_matches('/').to_string()
}

fn base() -> String {
    url("BANK_URL", "http://127.0.0.1:8788")
}

fn bank() -> Http {
    let http = Http::new(base()).timeout(Duration::from_secs(60));
    match std::env::var("BANK_ACCESS_KEY") {
        Ok(key) => http.bearer(key),
        Err(_) => http,
    }
}

/// A unique id per call: run start (ms) plus a counter.
fn fresh(prefix: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let started = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
    format!("{prefix}{started}x{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

/// `GET url`, with the access key when one is set.
fn get(url: &str) -> Value {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(60)))
        .build()
        .into();
    let mut request = agent.get(url);
    if let Ok(key) = std::env::var("BANK_ACCESS_KEY") {
        request = request.header("authorization", format!("Bearer {key}"));
    }
    let text = request.call().unwrap().into_body().read_to_string().unwrap();
    serde_json::from_str(&text).unwrap_or(Value::String(text))
}

/// `read` until it answers `expected`.
async fn until<T: PartialEq + std::fmt::Debug>(what: &str, expected: T, read: impl AsyncFn() -> T) {
    let deadline = Instant::now() + Duration::from_secs(env("BANK_PATIENCE_SECS", 60));
    loop {
        let found = read().await;
        if found == expected {
            return;
        }
        assert!(Instant::now() < deadline, "{what}: {found:?}, not {expected:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn seqs(rows: &Value) -> Vec<u64> {
    rows.as_array().into_iter().flatten().filter_map(|row| row["seq"].as_u64()).collect()
}

fn movements(id: &str) -> Vec<u64> {
    seqs(&get(&format!("{}/movements?account={id}", base())))
}

/// The seqs the recorder holds of account `id` from the feed, first to last.
fn fed(id: &str) -> Vec<u64> {
    let recorder = url("BANK_RECORDER_URL", "http://127.0.0.1:8789");
    let mut seqs = seqs(&get(&format!("{recorder}/entries?stream=Account/{id}")));
    seqs.sort_unstable();
    seqs
}

fn kept(id: &str) -> Vec<u64> {
    seqs(&get(&format!("{}/accounts/{id}/compacted", base())))
}

fn ledger_row(id: &str) -> Value {
    let rows = get(&format!("{}/accounts?id={id}", base()));
    let row = &rows[0];
    json!([row["balance"], row["transactions"]])
}

async fn summary(bank: &Http, id: &str) -> (u64, u32) {
    let Summary { balance, transactions, .. } =
        bank.view::<AccountSummary>(id).await.unwrap().state;
    (balance, transactions)
}

async fn deposit(bank: &Http, id: &str, amount: u64) {
    let deposit = Deposit { amount, note: None };
    let sent = bank.send::<Account, Deposit>(id, &deposit, fresh("dep")).await;
    assert!(matches!(sent, Ok(Sent::Accepted { .. })), "deposit to {id}: {sent:?}");
}

/// Opens account `id`, pays its bonus and deposits 1 `deposits` times: `deposits + 2` events.
async fn with_history(bank: &Http, id: &str, deposits: u64) {
    let open = Open { owner: id.into(), holder: None };
    let sent = bank.send::<Account, Open>(id, &open, fresh("open")).await;
    assert!(matches!(sent, Ok(Sent::Accepted { .. })), "open {id}: {sent:?}");
    stream::iter(0..deposits).for_each_concurrent(16, |_| deposit(bank, id, 1)).await;
}

/// The Worker's `BANK_COMPACT_AFTER`, if it was built with one.
fn compact_after() -> Option<u64> {
    std::env::var("BANK_COMPACT_AFTER").ok()?.parse().ok()
}

/// How many of account `id`'s events its history still holds, and the kind of the first.
async fn history(bank: &Http, id: &str) -> (usize, String) {
    let stream = StreamId::new("Account", id);
    let (mut held, mut after) = (Vec::new(), 0);
    loop {
        let page = bank.events(&stream, after, 1_000).await.unwrap();
        let Some(last) = page.last() else { break };
        after = last.seq;
        held.extend(page.into_iter().filter(|event| event.kind != DROPPED_KIND));
    }
    (held.len(), held.first().map(|event| event.kind.clone()).unwrap_or_default())
}

// ANCHOR: compact-e2e
/// An account compacted: every consumer keeps what it built, the keeper holds what the account
/// removed, and what comes after reaches them all. Then deleted: nothing of it is left anywhere.
#[tokio::test(flavor = "current_thread")]
#[ignore = "needs the bank's late-consumers build and its recorder; see the module docs"]
async fn an_account_is_compacted_and_a_delete_still_reaches_every_copy() {
    if compact_after().is_some() {
        println!("skipped: accounts compact themselves (BANK_COMPACT_AFTER)");
        return;
    }
    let (bank, id) = (bank(), fresh("cmp"));
    let deposits: u64 = env("BANK_COMPACT_DEPOSITS", 60);
    let events = deposits + 2;
    let balance = WELCOME_BONUS + deposits;
    with_history(&bank, &id, deposits).await;
    until("the feed", events as usize, async || fed(&id).len()).await;
    until("the movements", deposits as usize + 1, async || movements(&id).len()).await;

    let started = Instant::now();
    let compacted = bank.compact::<BringForward>(&id).await.unwrap();
    assert_eq!((compacted.version, compacted.rolled, compacted.base), (events + 1, 1, events));
    let account = Address::aggregate("Account", &id);
    let removed = async || {
        let status = bank.compaction_status(&account).await.unwrap();
        (status.floor, status.removed, status.removing)
    };
    until("the removal", (events, events, false), removed).await;
    println!("{events} events removed in {:?}", started.elapsed());
    println!("{:?}", bank.compaction_status(&account).await.unwrap());

    assert_eq!(history(&bank, &id).await, (1, "BroughtForward".to_string()));
    assert_eq!(kept(&id), (1..=events).collect::<Vec<_>>());
    assert_eq!(bank.state::<Account>(&id).await.unwrap().state.balance, balance);
    assert_eq!(summary(&bank, &id).await, (balance, deposits as u32 + 1));
    assert_eq!(ledger_row(&id), json!([balance, deposits + 1]));

    // A deposit after it reaches every consumer, and none of them hears the roll-up.
    deposit(&bank, &id, 5).await;
    let after = (balance + 5, deposits as u32 + 2);
    until("the summary", after, async || summary(&bank, &id).await).await;
    until("the ledger", json!([after.0, after.1]), async || ledger_row(&id)).await;
    let heard: Vec<u64> = (1..=events).chain([events + 2]).collect();
    until("the feed", heard, async || fed(&id)).await;

    let started = Instant::now();
    let deleted = bank.delete::<Account>(&id, fresh("delete")).await.unwrap();
    println!("deleted in {:?}: {deleted:?}", started.elapsed());
    let started_or_done =
        matches!(deleted, RewriteResponse::Done { .. } | RewriteResponse::Accepted { .. });
    assert!(started_or_done, "{deleted:?}");
    until("the ledger", json!([null, null]), async || ledger_row(&id)).await;
    until("the movements", vec![], async || movements(&id)).await;
    until("the feed", vec![], async || fed(&id)).await;
    until("the keeper", vec![], async || kept(&id)).await;
    until("the summary", (0, 0), async || summary(&bank, &id).await).await;
    assert_eq!(history(&bank, &id).await.0, 0);
}
// ANCHOR_END: compact-e2e

/// With the Worker built to compact by count, an account does so unasked.
#[tokio::test(flavor = "current_thread")]
#[ignore = "needs the bank built with BANK_COMPACT_AFTER; see the module docs"]
async fn an_account_compacts_itself_once_it_holds_enough_events() {
    let Some(after) = compact_after() else {
        println!("skipped: BANK_COMPACT_AFTER is not set");
        return;
    };
    let (bank, id) = (bank(), fresh("cnt"));
    with_history(&bank, &id, after).await;
    let account = Address::aggregate("Account", &id);
    let compacted = async || {
        let status = bank.compaction_status(&account).await.unwrap();
        status.base >= after && status.floor == status.base && !status.removing
    };
    until("a compaction nobody asked for", true, compacted).await;
    let state = bank.state::<Account>(&id).await.unwrap().state;
    assert_eq!(state.balance, WELCOME_BONUS + after);
    println!("{:?}", bank.compaction_status(&account).await.unwrap());
}
