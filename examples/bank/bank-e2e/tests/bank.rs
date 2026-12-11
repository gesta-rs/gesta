//! The bank Worker end to end, over HTTP. Ignored by default; see `bank-worker/wrangler.toml`:
//!
//! ```text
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

    /// Wait (up to `BANK_PATIENCE_SECS`, default 20) until `id`'s summary satisfies `done`.
    fn converge(&self, id: &str, done: impl Fn(&Summary) -> bool) -> Summary {
        let patience: u64 =
            std::env::var("BANK_PATIENCE_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(20);
        let deadline = Instant::now() + Duration::from_secs(patience);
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
