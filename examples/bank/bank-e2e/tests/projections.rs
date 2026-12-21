//! External projections end to end: the bank's `Feed` handler projection, which posts each
//! account's events to the recorder, and with the `postgres` build, `PgAccounts` through
//! Hyperdrive. Ignored by default:
//!
//! ```text
//! cargo run -p bank-infra -- dev --port 8788
//! cargo run -p bank-infra -- dev --worker recorder --port 8789
//! BANK_URL=http://127.0.0.1:8788 cargo test -p bank-e2e --test projections -- --ignored
//! # With a local Postgres (BANK_POSTGRES_LOCAL set for both `dev`s, as `.env` sets it: each
//! # builds the bank's Worker), the Postgres test too:
//! BANK_URL=http://127.0.0.1:8788 cargo test -p bank-e2e --features postgres \
//!   --test projections -- --ignored
//! ```
//!
//! `BANK_RECORDER_URL` (default `http://127.0.0.1:8789`) is where the recorder is; deployed, it is
//! the stack's `recorder_url` output, behind the bank's access key. `BANK_PATIENCE_SECS` bounds
//! each wait: a refused entry stops its lane once its attempts run out, which `dev`'s backoff
//! (20 ms to 500 ms, 50 attempts) makes about 25 s, and a deployed stage's (1 s to 5 minutes,
//! 10 attempts) about 8.5 minutes. It defaults to 60 for a local `BANK_URL` and 600 otherwise,
//! so the stop test takes about 17 minutes against a deployment.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bank_domain::{Account, Deposit, Feed, Open, WELCOME_BONUS};
#[cfg(feature = "postgres")]
use bank_domain::{PgAccounts, Withdraw};
use gesta_client::{DomainExt, Http, Sent, Token};
use gesta_core::{Handler, StreamId};
use serde_json::Value;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
}

fn base() -> String {
    env("BANK_URL", "http://127.0.0.1:8788".to_string()).trim_end_matches('/').to_string()
}

fn recorder_url() -> String {
    env("BANK_RECORDER_URL", "http://127.0.0.1:8789".to_string()).trim_end_matches('/').to_string()
}

/// `dev` retries in 20 ms to 500 ms, so a refused entry stops its lane in about 25 s. A deployed
/// stage keeps the defaults, 1 s doubling to 5 minutes over 10 attempts: 511 s of backoff (the
/// account took 515 s), so its default covers that with room.
fn patience() -> Duration {
    let local = base().starts_with("http://127.0.0.1") || base().starts_with("http://localhost");
    Duration::from_secs(env("BANK_PATIENCE_SECS", if local { 60 } else { 600 }))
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

/// `method path` at `url`, with the access key when one is set.
fn call(method: &str, url: String) -> (u16, Value) {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(30)))
        .build()
        .into();
    let key = std::env::var("BANK_ACCESS_KEY").ok().map(|key| format!("Bearer {key}"));
    let response = match method {
        "POST" => {
            let mut request = agent.post(&url);
            if let Some(key) = &key {
                request = request.header("authorization", key);
            }
            request.send_empty()
        }
        _ => {
            let mut request = agent.get(&url);
            if let Some(key) = &key {
                request = request.header("authorization", key);
            }
            request.call()
        }
    };
    let response = response.unwrap();
    let status = response.status().as_u16();
    let text = response.into_body().read_to_string().unwrap();
    (status, serde_json::from_str(&text).unwrap_or(Value::String(text)))
}

/// The seqs the recorder holds of account `id`, each once, in the order they first arrived.
fn held(id: &str) -> Vec<u64> {
    let (status, rows) = call("GET", format!("{}/entries?stream=Account/{id}", recorder_url()));
    assert_eq!(status, 200, "the recorder's entries of {id}: {rows}");
    rows.as_array().unwrap().iter().map(|row| row["seq"].as_u64().unwrap()).collect()
}

/// Make the recorder refuse every batch holding account `id`'s entry `seq`, or take it again.
fn refuse(id: &str, seq: u64, refused: bool) {
    let key = format!("{}/Account/{id}/{seq}", Feed::NAME);
    let url = format!("{}/refuse?key={key}&refused={refused}", recorder_url());
    let (status, body) = call("POST", url);
    assert_eq!(status, 200, "refuse {key}: {body}");
}

/// Wait until `check` holds, up to the patience.
async fn until<T>(what: &str, mut check: impl AsyncFnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + patience();
    loop {
        if let Some(done) = check().await {
            return done;
        }
        assert!(Instant::now() < deadline, "gave up waiting for {what}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn token<C: gesta_core::Command>(sent: Sent<C>) -> Token {
    match sent {
        Sent::Accepted { receipt, .. } => Token::decode(&receipt.token).unwrap(),
        other => panic!("not accepted: {other:?}"),
    }
}

/// Open account `id` and deposit `1..=deposits`; the last receipt's token. The welcome bonus
/// lands first, so it is seq 2 and the last token covers it.
async fn trade(bank: &Http, id: &str, deposits: u64) -> Token {
    let open = Open { owner: id.into(), holder: None };
    let mut last = token(bank.send::<Account, Open>(id, &open, fresh("o")).await.unwrap());
    until("the welcome bonus", async || {
        let account = bank.state::<Account>(id).await.unwrap();
        (account.state.balance == WELCOME_BONUS).then_some(())
    })
    .await;
    for amount in 1..=deposits {
        let deposit = Deposit { amount, note: None };
        last = token(bank.send::<Account, Deposit>(id, &deposit, fresh("d")).await.unwrap());
    }
    last
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "needs the bank and its recorder under bank-infra dev, or deployed"]
async fn feed_holds_each_accounts_events_once_in_order_and_a_read_waits_for_them() {
    let bank = bank();
    let id = fresh("feed");
    let token = trade(&bank, &id, 5).await;
    // Opened, the welcome bonus and five deposits: seven events.
    until("the feed to catch up", async || {
        bank.handled::<Feed>(&token).await.unwrap().caught_up.then_some(())
    })
    .await;
    let seqs = held(&id);
    assert_eq!(seqs.len(), 7, "{seqs:?}");
    let mut sorted = seqs.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, (1..=7).collect::<Vec<_>>(), "each event once: {seqs:?}");
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "needs the bank and its recorder under bank-infra dev, or deployed"]
async fn feed_stops_at_a_refused_entry_until_it_is_replayed_and_skips_one() {
    let bank = bank();
    let stopped = |id: &str| StreamId::new("Account", id.to_string());

    // Replayed: the refused entry goes once the recorder takes it, and its dead letter with it.
    let id = fresh("stop");
    refuse(&id, 2, true);
    let token = trade(&bank, &id, 3).await;
    let stream = stopped(&id);
    until("the lane to stop at its second entry", async || {
        let status = bank.projection_status(Feed::NAME).await.unwrap();
        let lane = status.lanes.into_iter().find(|lane| lane.stream == stream)?;
        (lane.state == "stopped" && lane.seq == Some(2)).then_some(())
    })
    .await;
    assert_eq!(held(&id), [1], "nothing past the stop reaches the store");
    let waited = bank.handled::<Feed>(&token).await.unwrap();
    assert!(!waited.caught_up && waited.stopped == [stream.clone()], "{waited:?}");
    refuse(&id, 2, false);
    bank.replay(Feed::NAME, &stream).await.unwrap();
    until("the replayed lane to catch up", async || {
        bank.handled::<Feed>(&token).await.unwrap().caught_up.then_some(())
    })
    .await;
    assert_eq!(held(&id), (1..=5).collect::<Vec<_>>());

    // Skipped: the lane carries on without the entry.
    let id = fresh("skip");
    refuse(&id, 2, true);
    let token = trade(&bank, &id, 2).await;
    let stream = stopped(&id);
    until("the second lane to stop", async || {
        let status = bank.projection_status(Feed::NAME).await.unwrap();
        status
            .lanes
            .iter()
            .any(|lane| lane.stream == stream && lane.state == "stopped")
            .then_some(())
    })
    .await;
    bank.skip(Feed::NAME, &stream).await.unwrap();
    let caught = until("the skipped lane to catch up", async || {
        let answer = bank.handled::<Feed>(&token).await.unwrap();
        answer.caught_up.then_some(answer)
    })
    .await;
    assert_eq!(held(&id), [1, 3, 4]);
    assert_eq!(caught.skipped.iter().map(|skip| skip.seq).collect::<Vec<_>>(), [2]);
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "current_thread")]
#[ignore = "needs the bank's postgres build and a Postgres, under bank-infra dev or deployed"]
async fn postgres_holds_each_account_as_the_ledger_does() {
    let bank = bank();
    let id = fresh("pg");
    trade(&bank, &id, 3).await;
    let withdraw = Withdraw { amount: 4 };
    let token = token(bank.send::<Account, Withdraw>(&id, &withdraw, fresh("w")).await.unwrap());
    until("PgAccounts to catch up", async || {
        bank.caught_up::<PgAccounts>(&token).await.unwrap().caught_up.then_some(())
    })
    .await;
    let (status, rows) = call("GET", format!("{}/pg/accounts?id={id}", base()));
    assert_eq!(status, 200, "the Worker reads Postgres only in its postgres build: {rows}");
    let row = &rows[0];
    // Opened, the bonus, three deposits and the withdrawal.
    assert_eq!(row["balance"], WELCOME_BONUS + 1 + 2 + 3 - 4, "{row}");
    assert_eq!(row["transactions"], 5, "{row}");
    let (_, ledger) = call("GET", format!("{}/accounts?id={id}", base()));
    let ledger = &ledger[0];
    for column in ["owner", "balance", "transactions"] {
        assert_eq!(row[column], ledger[column], "{column}: Postgres {row}, D1 {ledger}");
    }
}
