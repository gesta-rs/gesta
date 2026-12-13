//! The bank Worker end to end, over HTTP. Ignored by default. Locally:
//!
//! ```text
//! cargo run -p bank-infra -- dev --port 8788      # renders the stack's wrangler config, runs wrangler dev
//! BANK_URL=http://127.0.0.1:8788 cargo test -p bank-e2e -- --ignored
//! ```
//!
//! Against a deployment (`bank-infra`), also set `BANK_ACCESS_KEY` to the key it was deployed with.
//!
//! Every test uses fresh account ids, so runs never collide, and waits for views to converge
//! rather than assuming delivery timing (it must also pass under injected faults).

use std::{
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bank_domain::{Summary, WELCOME_BONUS};
use serde_json::{Value, json};

struct Bank {
    base: String,
    agent: ureq::Agent,
    /// `Authorization` header value, for a deployed bank.
    authorization: Option<String>,
}

fn bank() -> Bank {
    let base = std::env::var("BANK_URL").unwrap_or_else(|_| "http://127.0.0.1:8788".into());
    let agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(30)))
        .build()
        .into();
    let authorization = std::env::var("BANK_ACCESS_KEY").ok().map(|key| format!("Bearer {key}"));
    Bank { base: base.trim_end_matches('/').to_string(), agent, authorization }
}

/// A unique id per call: run start (ms) plus a counter.
fn fresh(prefix: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let started = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
    format!("{prefix}-{started}-{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

fn patience() -> Duration {
    let secs = std::env::var("BANK_PATIENCE_SECS").ok().and_then(|s| s.parse().ok());
    Duration::from_secs(secs.unwrap_or(20))
}

fn read(response: ureq::http::Response<ureq::Body>) -> (u16, Value) {
    let status = response.status().as_u16();
    let text = response.into_body().read_to_string().unwrap();
    (status, serde_json::from_str(&text).unwrap_or(Value::String(text)))
}

impl Bank {
    fn post(&self, path: &str, key: Option<&str>, body: &str) -> (u16, Value) {
        let mut request = self.agent.post(format!("{}{path}", self.base));
        if let Some(authorization) = &self.authorization {
            request = request.header("authorization", authorization);
        }
        if let Some(key) = key {
            request = request.header("idempotency-key", key);
        }
        read(request.send(body.to_string()).unwrap())
    }

    fn command(&self, id: &str, command: &str, key: &str, body: Value) -> (u16, Value) {
        self.post(&format!("/cmd/Account/{id}/{command}"), Some(key), &body.to_string())
    }

    fn open(&self, id: &str, owner: &str) {
        let (status, body) = self.command(id, "Open", &fresh("open"), json!({ "owner": owner }));
        assert_eq!(status, 200, "open {id}: {body}");
    }

    fn get(&self, path: &str) -> (u16, Value) {
        let mut request = self.agent.get(format!("{}{path}", self.base));
        if let Some(authorization) = &self.authorization {
            request = request.header("authorization", authorization);
        }
        read(request.call().unwrap())
    }

    fn summary(&self, id: &str) -> Summary {
        let (status, body) = self.get(&format!("/view/AccountSummary/{id}"));
        assert_eq!(status, 200, "summary {id}: {body}");
        serde_json::from_value(body["state"].clone()).unwrap()
    }

    /// Event kinds in account `id`'s stream (admin route).
    fn kinds(&self, id: &str) -> Vec<String> {
        let (status, body) = self.get(&format!("/_crucible/events/Account/{id}"));
        assert_eq!(status, 200, "events {id}: {body}");
        body.as_array().unwrap().iter().map(|e| e["kind"].as_str().unwrap().to_string()).collect()
    }

    /// Wait (up to `BANK_PATIENCE_SECS`, default 20) until `path` lists a row satisfying `done`.
    fn row(&self, path: &str, done: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + patience();
        loop {
            let (status, body) = self.get(path);
            assert_eq!(status, 200, "{path}: {body}");
            if let Some(row) = body.as_array().unwrap().iter().find(|row| done(row)) {
                return row.clone();
            }
            assert!(Instant::now() < deadline, "{path}: no matching row in {body}");
            thread::sleep(Duration::from_millis(100));
        }
    }

    /// Wait (up to `BANK_PATIENCE_SECS`, default 20) until `id`'s summary satisfies `done`.
    fn converge(&self, id: &str, done: impl Fn(&Summary) -> bool) -> Summary {
        let deadline = Instant::now() + patience();
        loop {
            let summary = self.summary(id);
            if done(&summary) {
                return summary;
            }
            assert!(Instant::now() < deadline, "{id} did not converge: {summary:?}");
            thread::sleep(Duration::from_millis(100));
        }
    }
}

#[test]
#[ignore = "needs the bank Worker running"]
fn opening_an_account_pays_the_bonus_exactly_once() {
    let bank = bank();
    let ids: Vec<String> = (0..10).map(|_| fresh("bonus")).collect();
    for id in &ids {
        bank.open(id, "ann");
    }
    for id in &ids {
        let summary = bank.converge(id, |s| s.balance >= WELCOME_BONUS);
        assert_eq!(summary.owner.as_deref(), Some("ann"));
    }
    // Give any duplicate delivery time to show up, then check nothing was paid twice.
    thread::sleep(Duration::from_secs(1));
    for id in &ids {
        assert_eq!(bank.summary(id).balance, WELCOME_BONUS, "{id}");
        assert_eq!(bank.kinds(id), ["Opened", "Deposited"], "{id}");
    }
}

#[test]
#[ignore = "needs the bank Worker running"]
fn deposits_withdrawals_and_rejections() {
    let bank = bank();
    let id = fresh("acct");
    bank.open(&id, "bob");
    let (status, body) = bank.command(&id, "Deposit", &fresh("dep"), json!({ "amount": 100 }));
    assert_eq!((status, &body["outcome"]), (200, &json!("accepted")), "{body}");
    let (status, body) = bank.command(&id, "Withdraw", &fresh("wd"), json!({ "amount": 30 }));
    assert_eq!(status, 200, "{body}");

    let (status, body) = bank.command(&id, "Withdraw", &fresh("wd"), json!({ "amount": 1_000 }));
    assert_eq!(status, 422, "{body}");
    assert_eq!(body["rejection"]["type"], "InsufficientFunds", "{body}");

    let (status, body) =
        bank.command(&fresh("never"), "Deposit", &fresh("dep"), json!({ "amount": 5 }));
    assert_eq!((status, &body["rejection"]["type"]), (422, &json!("NotOpen")), "{body}");

    let summary = bank.converge(&id, |s| s.balance == WELCOME_BONUS + 70);
    assert_eq!(summary.transactions, 3, "bonus, deposit, withdrawal: {summary:?}");
}

#[test]
#[ignore = "needs the bank Worker running"]
fn resends_return_the_receipt_and_reused_ids_are_refused() {
    let bank = bank();
    let id = fresh("idem");
    bank.open(&id, "cy");
    let key = fresh("dep");
    let (status, first) = bank.command(&id, "Deposit", &key, json!({ "amount": 5 }));
    assert_eq!(status, 200, "{first}");
    assert_eq!(first["receipt"]["duplicate"], false);

    let (status, again) = bank.command(&id, "Deposit", &key, json!({ "amount": 5 }));
    assert_eq!(status, 200, "{again}");
    assert_eq!(again["receipt"]["duplicate"], true);
    assert_eq!(again["receipt"]["version"], first["receipt"]["version"]);

    let (status, reused) = bank.command(&id, "Deposit", &key, json!({ "amount": 6 }));
    assert_eq!((status, &reused["outcome"]), (409, &json!("command_id_reused")), "{reused}");

    bank.converge(&id, |s| s.balance == WELCOME_BONUS + 5);
}

#[test]
#[ignore = "needs the bank Worker running"]
fn bad_requests_are_refused_at_the_front() {
    let bank = bank();
    let id = fresh("bad");
    let deposit = r#"{"amount": 5}"#;
    let cases = [
        ("/cmd/Account/{id}/Deposit", None, deposit, 400, "no idempotency key"),
        ("/cmd/Account/{id}/Deposit", Some("~forged"), deposit, 400, "reserved id"),
        ("/cmd/Account/{id}/Deposit", Some("has space"), deposit, 400, "malformed id"),
        ("/cmd/Account/{id}/Deposit", Some("k-1"), "not json", 400, "bad body"),
        ("/cmd/Account/{id}/Deposit", Some("k-2"), r#"{"amount": "lots"}"#, 400, "bad payload"),
        ("/cmd/Account/{id}/Transfer", Some("k-3"), deposit, 400, "unknown command"),
        ("/cmd/Nope/{id}/Deposit", Some("k-4"), deposit, 404, "unknown aggregate"),
        ("/view/Nope/{id}", Some("k-5"), "", 404, "unknown route (POST to a view)"),
    ];
    for (path, key, body, expected, why) in cases {
        let (status, response) = bank.post(&path.replace("{id}", &id), key, body);
        assert_eq!(status, expected, "{why}: {response}");
    }
    let (status, response) = bank.get(&format!("/view/Nope/{id}"));
    assert_eq!(status, 404, "unknown view: {response}");
    assert!(bank.kinds(&id).is_empty(), "nothing was written");
}

#[test]
#[ignore = "needs the bank Worker running"]
fn the_ledger_lists_accounts_and_records_large_withdrawals_once() {
    let bank = bank();
    let id = fresh("ledger");
    bank.open(&id, "ann");
    let deposit = json!({ "amount": 5_000 });
    let (status, body) = bank.command(&id, "Deposit", &fresh("deposit"), deposit);
    assert_eq!(status, 200, "{body}");
    let (status, body) = bank.command(&id, "Withdraw", &fresh("small"), json!({ "amount": 10 }));
    assert_eq!(status, 200, "{body}");
    let (status, body) = bank.command(&id, "Withdraw", &fresh("large"), json!({ "amount": 2_000 }));
    assert_eq!(status, 200, "{body}");

    // The projection: opened, bonus, deposit and two withdrawals, each applied once.
    let path = format!("/accounts?id={id}");
    let row = bank.row(&path, |row| row["id"] == id.as_str() && row["transactions"] == 4);
    assert_eq!(row["owner"], "ann");
    assert_eq!(row["balance"], WELCOME_BONUS + 5_000 - 10 - 2_000);

    // The alert: enqueued by the policy, recorded once by the consumer.
    bank.row("/alerts", |row| row["account"] == id.as_str());
    thread::sleep(Duration::from_secs(1));
    let (_, alerts) = bank.get("/alerts");
    let mine: Vec<&Value> =
        alerts.as_array().unwrap().iter().filter(|row| row["account"] == id.as_str()).collect();
    assert_eq!(mine.len(), 1, "{alerts}");
    assert_eq!(mine[0]["amount"], 2_000);
}

#[test]
#[ignore = "needs the bank Worker running"]
fn a_read_after_the_receipts_token_sees_the_write() {
    let bank = bank();
    let id = fresh("token");
    bank.open(&id, "ann");
    let (status, receipt) = bank.command(&id, "Deposit", &fresh("deposit"), json!({ "amount": 7 }));
    assert_eq!(status, 200, "{receipt}");
    let token =
        receipt["receipt"]["token"].as_str().expect("a receipt carries a consistency token");
    // No polling: the read waits until the view has applied the deposit.
    let (status, body) = bank.get(&format!("/view/AccountSummary/{id}?after={token}"));
    assert_eq!(status, 200, "{body}");
    let summary: Summary = serde_json::from_value(body["state"].clone()).unwrap();
    assert!(summary.balance >= 7, "{summary:?}");
}

/// Deposits a long history makes (`BANK_HISTORY_DEPOSITS`, default 60).
fn history_deposits() -> u64 {
    std::env::var("BANK_HISTORY_DEPOSITS").ok().and_then(|n| n.parse().ok()).unwrap_or(60)
}

#[test]
#[ignore = "needs a running bank (BANK_URL)"]
fn a_long_history_reads_back_whole_and_in_order() {
    // With small archive knobs (`BANK_ARCHIVE_KEEP`, `BANK_SEGMENT_ROWS` at deploy), most of this
    // history is read back from the archive. `BANK_HISTORY_ACCOUNT` names an account to reuse:
    // run again after deploying with `BANK_FEATURES=rev2`, the same test checks the refold.
    let bank = bank();
    let deposits = history_deposits();
    let id = std::env::var("BANK_HISTORY_ACCOUNT").unwrap_or_else(|_| fresh("history"));
    let account = format!("/_crucible/read/agg/Account/{id}");
    if bank.get(&account).1["version"] == json!(0) {
        bank.open(&id, "historian");
        for n in 0..deposits {
            let key = format!("{id}-deposit-{n}");
            let (status, body) = bank.command(&id, "Deposit", &key, json!({ "amount": 1 }));
            assert_eq!(status, 200, "deposit {n}: {body}");
        }
    }
    // ANCHOR: refold-wait
    // A bumped revision answers 503 until its background refold is done.
    let deadline = Instant::now() + patience() * 6;
    let state = loop {
        let (status, body) = bank.get(&account);
        match status {
            200 => break body,
            503 => {
                assert!(Instant::now() < deadline, "{account}: {body}");
                thread::sleep(Duration::from_millis(500));
            }
            _ => panic!("{account}: {status} {body}"),
        }
    };
    // ANCHOR_END: refold-wait
    assert_eq!(state["state"]["balance"], json!(WELCOME_BONUS + deposits), "{state}");
    // ANCHOR: history-pages
    // Page through the history, archived segments first: every event, once, in order.
    let mut seqs = Vec::new();
    loop {
        let after = seqs.last().copied().unwrap_or(0);
        let (status, page) = bank.get(&format!("/_crucible/events/Account/{id}?after={after}"));
        assert_eq!(status, 200, "events after {after}: {page}");
        let page = page.as_array().unwrap().clone();
        if page.is_empty() {
            break;
        }
        seqs.extend(page.iter().map(|e| e["seq"].as_u64().unwrap()));
    }
    let expected: Vec<u64> = (1..=deposits + 2).collect();
    assert_eq!(seqs, expected, "account {id}");
    println!("account {id}: {} events read back", seqs.len());
    // ANCHOR_END: history-pages
}
