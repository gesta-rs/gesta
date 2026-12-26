//! Backfill end to end: the late consumers ([`bank_domain::late_consumers`]) added to a bank whose
//! accounts already have history. Two phases over two builds of the Worker, ignored by default:
//!
//! ```text
//! BANK_ARCHIVE_KEEP=4 BANK_SEGMENT_ROWS=5 cargo run -p bank-infra -- dev --stage m8 --port 8798
//! BANK_RECORDER_URL=http://127.0.0.1:8789 \
//!   cargo run -p bank-infra -- dev --stage m8 --worker recorder --port 8789
//! BANK_URL=http://127.0.0.1:8798 BANK_BACKFILL_RUN=b1 \
//!   cargo test -p bank-e2e --test backfill -- --ignored write_history
//! # Restart the Worker with the late consumers, over the same local state:
//! BANK_FEATURES=late-consumers BANK_ARCHIVE_KEEP=4 BANK_SEGMENT_ROWS=5 \
//!   cargo run -p bank-infra -- dev --stage m8 --port 8798
//! BANK_URL=http://127.0.0.1:8798 BANK_BACKFILL_RUN=b1 \
//!   cargo test -p bank-e2e --test backfill -- --ignored late_consumers
//! ```
//!
//! `BANK_BACKFILL_OWNERS` (default 60) sets the size: owner `{run}o{i}` has 2–5 accounts, named
//! `{run}o{i}.{n}` (60 owners: 210 accounts; 570 owners: 1,993). `BANK_BACKFILL_ROUNDS` (default 3)
//! sets how many rounds of deposits, transfers and withdrawals each account makes, and
//! `BANK_BACKFILL_THREADS` (default 16) how many requests are in flight.
//! `BANK_BACKFILL_TRANSFERS=false` leaves transfers out, for a bank built before them. In phase two, traffic
//! starts the runs unless `BANK_BACKFILL_TRAFFIC=false`, when the admin route does;
//! `BANK_PATIENCE_SECS` (default 1,800) bounds the wait. The check compares every late
//! consumer's keys with a replay of the history the bank stored, read back through
//! `/_gesta/events`: the handler projection `Audit` too, whose entries the recorder
//! (`BANK_RECORDER_URL`, default `http://127.0.0.1:8789`, running through both phases) must hold
//! in each account's order. Add `-- --var GESTA_FAULT_DELIVER:0.3 --var GESTA_FAULT_ACK:0.3` to
//! the second `dev` for chaos.

use std::{
    collections::BTreeMap,
    thread,
    time::{Duration, Instant},
};

use bank_domain::{Account, AccountEvent, AccountTotals, Line, Totals, owner_of};
use gesta_core::{Envelope, StoredEvent, StreamId, ViewOf};
use serde_json::{Value, json};

const LATE: [&str; 4] =
    ["view/OwnerActivity", "view/AccountTotals", "projection/Movements", "projection/Audit"];

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
}

#[derive(Clone)]
struct Bank {
    base: String,
    agent: ureq::Agent,
    authorization: Option<String>,
}

fn bank() -> Bank {
    let base = std::env::var("BANK_URL").unwrap_or_else(|_| "http://127.0.0.1:8788".into());
    let agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(60)))
        .build()
        .into();
    let authorization = std::env::var("BANK_ACCESS_KEY").ok().map(|key| format!("Bearer {key}"));
    Bank { base: base.trim_end_matches('/').to_string(), agent, authorization }
}

impl Bank {
    fn call(
        &self,
        method: &str,
        path: &str,
        key: Option<&str>,
        body: Option<Value>,
    ) -> (u16, Value) {
        let url = format!("{}{path}", self.base);
        let response = match body {
            Some(body) => {
                let mut request = self.agent.post(&url).header("content-type", "application/json");
                if let Some(authorization) = &self.authorization {
                    request = request.header("authorization", authorization);
                }
                if let Some(key) = key {
                    request = request.header("idempotency-key", key);
                }
                request.send(body.to_string())
            }
            None => {
                let mut request = self.agent.get(&url);
                if let Some(authorization) = &self.authorization {
                    request = request.header("authorization", authorization);
                }
                request.call()
            }
        };
        let response = response.unwrap_or_else(|e| panic!("{method} {path}: {e}"));
        let status = response.status().as_u16();
        let text = response.into_body().read_to_string().unwrap();
        (status, serde_json::from_str(&text).unwrap_or(Value::String(text)))
    }

    fn command(&self, id: &str, command: &str, key: &str, body: Value) {
        let (status, answer) =
            self.call("POST", &format!("/cmd/Account/{id}/{command}"), Some(key), Some(body));
        assert_eq!(status, 200, "{command} {id}: {answer}");
    }

    fn get(&self, path: &str) -> Value {
        let (status, body) = self.call("GET", path, None, None);
        assert_eq!(status, 200, "GET {path}: {body}");
        body
    }

    /// What the recorder holds of account `id` from `Audit`: (seq, kind), in the order each
    /// first arrived.
    fn recorded(&self, id: &str) -> Vec<(u64, String)> {
        let recorder =
            std::env::var("BANK_RECORDER_URL").unwrap_or_else(|_| "http://127.0.0.1:8789".into());
        let url = format!(
            "{}/entries?stream=Account/{id}&projection=Audit",
            recorder.trim_end_matches('/')
        );
        let mut request = self.agent.get(&url);
        if let Some(authorization) = &self.authorization {
            request = request.header("authorization", authorization);
        }
        let response = request.call().unwrap_or_else(|e| panic!("the recorder's {id}: {e}"));
        let rows: Vec<Value> = response.into_body().read_json().unwrap();
        let kind = |row: &Value| row["kind"].as_str().unwrap_or_default().to_string();
        rows.iter().map(|row| (row["seq"].as_u64().unwrap_or(0), kind(row))).collect()
    }

    /// Every event of `id`, archived segments first, page by page.
    fn history(&self, id: &str) -> Vec<StoredEvent> {
        let mut events: Vec<StoredEvent> = Vec::new();
        loop {
            let after = events.last().map_or(0, |event| event.seq);
            let page = self.get(&format!("/_gesta/events/Account/{id}?after={after}"));
            let page: Vec<StoredEvent> = serde_json::from_value(page).unwrap();
            if page.is_empty() {
                return events;
            }
            events.extend(page);
        }
    }
}

/// Owners `{run}o{i}` with 2–5 accounts each, `{run}o{i}.{n}`.
fn accounts(run: &str) -> Vec<String> {
    let owners: usize = env("BANK_BACKFILL_OWNERS", 60);
    (0..owners).flat_map(|i| (0..2 + i % 4).map(move |n| format!("{run}o{i}.{n}"))).collect()
}

fn run_id() -> String {
    std::env::var("BANK_BACKFILL_RUN").expect("BANK_BACKFILL_RUN names the history to use")
}

/// Run `work` over `items` on `BANK_BACKFILL_THREADS` threads.
fn in_parallel<T: Sync>(items: &[T], work: impl Fn(usize, &T) + Sync) {
    let threads: usize = env("BANK_BACKFILL_THREADS", 16);
    let chunk = items.len().div_ceil(threads.max(1)).max(1);
    thread::scope(|scope| {
        for (c, part) in items.chunks(chunk).enumerate() {
            let work = &work;
            scope.spawn(move || {
                for (k, item) in part.iter().enumerate() {
                    work(c * chunk + k, item);
                }
            });
        }
    });
}

/// Phase one, on the base build: every account opens, then each round deposits, transfers (to the
/// next account, often the same owner's, or to one halfway round; unless
/// `BANK_BACKFILL_TRANSFERS=false`) and sometimes withdraws. Safe to repeat: every command has a
/// fixed idempotency key.
#[test]
#[ignore = "needs the bank Worker running (see the module docs)"]
fn write_history() {
    let (bank, run) = (bank(), run_id());
    let accounts = accounts(&run);
    let rounds: usize = env("BANK_BACKFILL_ROUNDS", 3);
    let transfers: bool = env("BANK_BACKFILL_TRANSFERS", true);
    let started = Instant::now();
    in_parallel(&accounts, |_, id| {
        bank.command(id, "Open", &format!("{id}-open"), json!({ "owner": owner_of(id) }));
    });
    for round in 0..rounds {
        in_parallel(&accounts, |k, id| {
            let key = |what: &str| format!("{id}-{what}{round}");
            bank.command(id, "Deposit", &key("d"), json!({ "amount": 10 + k % 7 }));
            let step = if round % 2 == 0 { 1 } else { 1 + accounts.len() / 2 };
            let to = &accounts[(k + step) % accounts.len()];
            if transfers {
                let transfer = json!({ "to": to, "amount": 1 + round % 3 });
                bank.command(id, "Transfer", &key("t"), transfer);
            }
            if k % 3 == round % 3 {
                bank.command(id, "Withdraw", &key("w"), json!({ "amount": 2 }));
            }
        });
    }
    // Finish the history before deploying the late consumers. A transfer still in flight
    // after the merge fence is live traffic, not part of the stamp-sorted replay.
    let patience = Duration::from_secs(env("BANK_PATIENCE_SECS", 1_800));
    in_parallel(&accounts, |k, id| {
        let withdrawals = (0..rounds).filter(|r| r % 3 == k % 3).count();
        let expected = 2 + withdrawals + rounds * if transfers { 3 } else { 1 };
        let deadline = Instant::now() + patience;
        loop {
            let count = bank.history(id).len();
            if count == expected {
                break;
            }
            assert!(count < expected && Instant::now() < deadline, "{id}: {count}/{expected}");
            thread::sleep(Duration::from_millis(200));
        }
    });
    println!("{} accounts, {rounds} rounds, written in {:?}", accounts.len(), started.elapsed());
}

/// The replay: each late consumer computed from the stored history alone.
struct Replay {
    totals: BTreeMap<String, Totals>,
    activity: BTreeMap<String, Vec<Line>>,
    movements: BTreeMap<String, Vec<Value>>,
    /// Each account's events as `Audit` must hold them: (seq, kind), in order.
    audit: BTreeMap<String, Vec<(u64, String)>>,
    events: usize,
}

fn replay(bank: &Bank, accounts: &[String]) -> Replay {
    let histories: Vec<(String, Vec<StoredEvent>)> = {
        let collected = std::sync::Mutex::new(Vec::new());
        in_parallel(accounts, |_, id| {
            let history = bank.history(id);
            collected.lock().unwrap().push((id.clone(), history));
        });
        collected.into_inner().unwrap()
    };
    let mut replay = Replay {
        totals: BTreeMap::new(),
        activity: BTreeMap::new(),
        movements: BTreeMap::new(),
        audit: BTreeMap::new(),
        events: 0,
    };
    for (id, history) in histories {
        let mut totals = Totals::default();
        let mut rows = Vec::new();
        let audit = history.iter().map(|stored| (stored.seq, stored.kind.clone())).collect();
        replay.audit.insert(id.clone(), audit);
        for stored in history {
            replay.events += 1;
            let event: AccountEvent = serde_json::from_value(stored.payload.clone()).unwrap();
            let envelope = Envelope {
                stream: StreamId::new("Account", &id),
                seq: stored.seq,
                at: stored.meta.at,
                hlc: stored.meta.stamp(),
                command_id: stored.meta.command_id.clone(),
                correlation_id: stored.meta.correlation_id.clone(),
                event: event.clone(),
            };
            <AccountTotals as ViewOf<Account>>::evolve(&mut totals, &envelope);
            let (amount, counterparty) = match &event {
                AccountEvent::Opened { .. }
                | AccountEvent::PaymentRequested { .. }
                | AccountEvent::Erased => (None, Value::Null),
                AccountEvent::Deposited { amount, .. }
                | AccountEvent::Withdrew { amount }
                | AccountEvent::Debited { amount, .. }
                | AccountEvent::Refunded { amount, .. }
                | AccountEvent::BroughtForward { balance: amount, .. } => {
                    (Some(*amount), Value::Null)
                }
                AccountEvent::TransferredOut { to: other, amount, .. }
                | AccountEvent::TransferredIn { from: other, amount }
                | AccountEvent::Credited { from: other, amount, .. } => {
                    (Some(*amount), json!(other))
                }
            };
            if let Some(amount) = amount {
                // A deposit's note, as the ledger keeps it: the text, in the builds this suite
                // runs (not `sealed-notes`), or null.
                let note = stored.payload.get("note").cloned().unwrap_or(Value::Null);
                rows.push(json!({
                    "account": id, "seq": stored.seq, "kind": stored.kind, "amount": amount,
                    "counterparty": counterparty, "note": note,
                }));
            }
            let line = Line { account: id.clone(), seq: stored.seq, stamp: envelope.hlc, event };
            replay.activity.entry(owner_of(&id).to_string()).or_default().push(line);
        }
        replay.totals.insert(id.clone(), totals);
        replay.movements.insert(id, rows);
    }
    // A merge view lists an owner's events by causal stamp, then source, then position.
    for lines in replay.activity.values_mut() {
        lines.sort_by(|a, b| (a.stamp, &a.account, a.seq).cmp(&(b.stamp, &b.account, b.seq)));
    }
    replay
}

/// Wait until `target`'s run is complete, and describe it: each pass's time and counts, and the
/// hot keys it found.
fn complete(bank: &Bank, target: &str, started: Instant, patience: Duration) -> String {
    let status = loop {
        let status = bank.get(&format!("/_gesta/backfill/{target}"));
        if status["state"] == "complete" {
            break status;
        }
        assert!(started.elapsed() < patience, "{target} not complete: {status}");
        thread::sleep(Duration::from_millis(250));
    };
    let passes: Vec<String> = status["passes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|pass| {
            let began = pass["began"].as_u64().unwrap();
            let took = pass["finished"].as_u64().unwrap_or(began).saturating_sub(began);
            let go = if pass["go"] == json!(true) { " go" } else { "" };
            format!("pass {}{go} {took} ms {}", pass["pass"], pass["counts"])
        })
        .collect();
    let hot = status.get("hot").cloned().unwrap_or(json!([]));
    format!("{target}: complete at {:?}; {}; hot keys {hot}", started.elapsed(), passes.join("; "))
}

/// Every key of every late consumer that differs from the replay (the first 10).
fn differences(bank: &Bank, replay: &Replay) -> Vec<String> {
    let found = std::sync::Mutex::new(Vec::new());
    let note = |difference: String| found.lock().unwrap().push(difference);
    let totals: Vec<_> = replay.totals.iter().collect();
    in_parallel(&totals, |_, (id, expected)| {
        let body = bank.get(&format!("/view/AccountTotals/{id}"));
        let totals: Totals = serde_json::from_value(body["state"].clone()).unwrap();
        if totals != **expected {
            note(format!("AccountTotals/{id}: {totals:?}, replay {expected:?}"));
        }
        let rows = bank.get(&format!("/movements?account={id}"));
        if rows.as_array().unwrap() != &replay.movements[*id] {
            note(format!(
                "movements of {id}: {} rows, replay {}",
                rows,
                replay.movements[*id].len()
            ));
        }
    });
    let audits: Vec<_> = replay.audit.iter().collect();
    in_parallel(&audits, |_, (id, expected)| {
        let held = bank.recorded(id);
        if held != **expected {
            let first = held.iter().zip(expected.iter()).position(|(a, b)| a != b);
            note(format!(
                "Audit of {id}: {} entries, replay {}; first difference at {first:?}",
                held.len(),
                expected.len()
            ));
        }
    });
    let owners: Vec<_> = replay.activity.iter().collect();
    in_parallel(&owners, |_, (owner, expected)| {
        let body = bank.get(&format!("/view/OwnerActivity/{owner}"));
        let lines: Vec<Line> = serde_json::from_value(body["state"].clone()).unwrap();
        if lines != **expected {
            let first = lines.iter().zip(expected.iter()).position(|(a, b)| a != b);
            note(format!(
                "OwnerActivity/{owner}: {} lines, replay {}; first difference at {first:?}",
                lines.len(),
                expected.len()
            ));
        }
    });
    let mut found = found.into_inner().unwrap();
    found.sort();
    found.truncate(10);
    found
}

/// Phase two, on the build with the late consumers. By default, traffic to a few accounts starts
/// every run (they all read accounts); with `BANK_BACKFILL_TRAFFIC=false`, the admin route
/// starts them, as it would for consumers whose sources are quiet. Once every run is complete,
/// each key equals the replay of the stored history.
#[test]
#[ignore = "needs the bank Worker running with late consumers (see the module docs)"]
fn late_consumers_equal_a_replay_of_the_history() {
    let (bank, run) = (bank(), run_id());
    let accounts = accounts(&run);
    let patience = Duration::from_secs(env("BANK_PATIENCE_SECS", 1_800));
    let started = Instant::now();
    if env("BANK_BACKFILL_TRAFFIC", true) {
        for id in accounts.iter().step_by(37) {
            bank.command(id, "Deposit", &format!("{id}-late"), json!({ "amount": 1 }));
        }
        for target in LATE {
            while bank.get(&format!("/_gesta/backfill/{target}"))["state"] == "idle" {
                assert!(started.elapsed() < patience, "traffic did not start {target}");
                thread::sleep(Duration::from_millis(100));
            }
        }
        println!("traffic started every run within {:?}", started.elapsed());
    } else {
        for target in LATE {
            let path = format!("/_gesta/backfill/{target}");
            let (status, body) = bank.call("POST", &path, None, Some(json!(null)));
            assert_eq!(status, 202, "start {target}: {body}");
        }
    }
    for target in LATE {
        println!("{}", complete(&bank, target, started, patience));
    }

    let replay = replay(&bank, &accounts);
    println!("replayed {} events of {} accounts", replay.events, accounts.len());
    let mut checks = 1;
    loop {
        let found = differences(&bank, &replay);
        if found.is_empty() {
            break;
        }
        assert!(checks < 10, "after {checks} checks:\n{}", found.join("\n"));
        println!("check {checks}: {}", found.join("; "));
        checks += 1;
        thread::sleep(Duration::from_secs(2));
    }
    println!(
        "{} accounts, {} owners: every late consumer equals the replay (check {checks}, {:?} in all)",
        accounts.len(),
        replay.activity.len(),
        started.elapsed()
    );
}
