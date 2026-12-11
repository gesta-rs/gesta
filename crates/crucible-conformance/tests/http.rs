//! The conformance suite over HTTP, against the conformance Worker (`worker/`) under
//! `wrangler dev` or deployed. Ignored by default; see `worker/wrangler.toml`:
//!
//! ```text
//! CRUCIBLE_URL=http://127.0.0.1:8787 cargo test -p crucible-conformance --test http -- --ignored
//! ```

use std::{
    cell::RefCell,
    collections::BTreeSet,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crucible_conformance::{Driver, fixture, run_all};
use crucible_core::Address;
use crucible_host::{CommandRequest, CommandResponse, DeadLetter, Snapshot};
use serde::de::DeserializeOwned;

struct Http {
    base: String,
    agent: ureq::Agent,
    run: String,
    /// Ledger ids this run sent commands to (their senders are checked for dead letters).
    touched: RefCell<BTreeSet<String>>,
}

/// Percent-encodes everything but unreserved characters (ids may contain `/`).
fn segment(text: &str) -> String {
    text.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn object_path(target: &Address) -> String {
    format!("{}/{}/{}", target.kind.tag(), segment(&target.name), segment(&target.key))
}

impl Http {
    fn from_env() -> Self {
        let base = std::env::var("CRUCIBLE_URL").unwrap_or_else(|_| "http://127.0.0.1:8787".into());
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(30)))
            .build()
            .into();
        let started = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
        Self {
            base: base.trim_end_matches('/').to_string(),
            agent,
            run: format!("h{started}"),
            touched: RefCell::default(),
        }
    }

    fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, String> {
        let url = format!("{}{path}", self.base);
        let mut response = self.agent.get(&url).call().map_err(|e| format!("GET {url}: {e}"))?;
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().map_err(|e| e.to_string())?;
        if status != 200 {
            return Err(format!("GET {url}: {status} {text}"));
        }
        serde_json::from_str(&text).map_err(|e| format!("GET {url}: {e}: {text}"))
    }
}

impl Driver for Http {
    async fn send(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, String> {
        self.touched.borrow_mut().insert(target.key.clone());
        let url = format!(
            "{}/cmd/{}/{}/{}",
            self.base,
            segment(&target.name),
            segment(&target.key),
            segment(&request.command)
        );
        let mut response = self
            .agent
            .post(&url)
            .header("content-type", "application/json")
            .header("idempotency-key", &request.meta.command_id)
            .header("x-correlation-id", &request.meta.correlation_id)
            .send(request.payload.to_string())
            .map_err(|e| format!("POST {url}: {e}"))?;
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().map_err(|e| e.to_string())?;
        match status {
            200 | 409 | 422 => serde_json::from_str(&text).map_err(|e| format!("{e}: {text}")),
            _ => Err(format!("POST {url}: {status} {text}")),
        }
    }

    async fn read(&self, target: &Address) -> Result<Snapshot, String> {
        self.get(&format!("/_crucible/read/{}", object_path(target)))
    }

    async fn settle(&self) -> Result<(), String> {
        std::thread::sleep(Duration::from_millis(100));
        Ok(())
    }

    async fn dead_letters(&self) -> Result<Vec<String>, String> {
        let mut found = Vec::new();
        for id in self.touched.borrow().iter() {
            for sender in fixture::senders(id) {
                let dead: Vec<DeadLetter> =
                    self.get(&format!("/_crucible/dead/{}", object_path(&sender)))?;
                found.extend(dead.into_iter().map(|d| {
                    format!(
                        "{} -> {} after {} attempts: {}",
                        sender.key, d.target, d.attempts, d.error
                    )
                }));
            }
        }
        Ok(found)
    }

    /// 100 rounds of 100 ms: eventual checks get ~10 s (more under chaos backoff).
    fn patience(&self) -> u32 {
        std::env::var("CRUCIBLE_PATIENCE").ok().and_then(|p| p.parse().ok()).unwrap_or(100)
    }

    fn run_id(&self) -> String {
        self.run.clone()
    }
}

#[test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
fn worker_conforms() {
    let driver = Http::from_env();
    let report = pollster::block_on(run_all(&driver));
    println!("run {}:\n{report}", driver.run);
    assert!(report.passed(), "conformance failures:\n{report}");

    // Every outbox this run touched drains. Eventually: under injected faults a lost
    // acknowledgement leaves already-applied rows waiting for a backed-off redelivery.
    for id in driver.touched.borrow().iter() {
        for sender in fixture::senders(id) {
            let path = format!("/_crucible/pending/{}", object_path(&sender));
            let mut rounds = 0;
            loop {
                let pending: serde_json::Value = driver.get(&path).unwrap();
                if pending["pending"] == 0 {
                    break;
                }
                rounds += 1;
                assert!(rounds < driver.patience(), "{sender:?} still has outbox rows: {pending}");
                pollster::block_on(driver.settle()).unwrap();
            }
        }
    }
}

/// The M2 acceptance check for panics: a panic in `decide` must cost one request, answered with
/// a 500 or 503 well within the call timeout (`CRUCIBLE_CALL_TIMEOUT_MS`, 5 s in `wrangler.toml`),
/// roll its transaction back, and leave the object working. Passes with the `--panic-unwind`
/// build in `wrangler.toml`; an abort build traps the instance and hangs the request.
#[test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
fn a_panicking_decide_costs_one_request_and_nothing_else() {
    let driver = Http::from_env();
    let id = format!("{}-panic", driver.run);
    let credit = |key: &str, amount: u64| {
        let response = driver
            .agent
            .post(format!("{}/cmd/Ledger/{id}/Credit", driver.base))
            .header("idempotency-key", key)
            .send(format!(r#"{{"amount": {amount}, "mirror": false}}"#))
            .unwrap();
        response.status().as_u16()
    };
    assert_eq!(credit("before", 5), 200);

    let started = std::time::Instant::now();
    let outcome = driver
        .agent
        .post(format!("{}/cmd/Ledger/{id}/Panic", driver.base))
        .header("idempotency-key", "boom")
        .send("null")
        .map(|mut r| (r.status().as_u16(), r.body_mut().read_to_string().unwrap_or_default()));
    let elapsed = started.elapsed();
    println!("panic request: {outcome:?} after {elapsed:?}");
    let (status, body) = outcome.expect("the front must answer, not hang");
    assert!(matches!(status, 500 | 503), "status {status}: {body}");
    assert!(elapsed < Duration::from_secs(8), "answered only after {elapsed:?}");

    // Rolled back (still version 1) and the object carries on.
    assert_eq!(credit("after", 2), 200);
    let ledger = Address::aggregate("Ledger", &id);
    let snapshot = pollster::block_on(driver.read(&ledger)).unwrap();
    assert_eq!((snapshot.version, snapshot.state["balance"].clone()), (2, serde_json::json!(7)));
}
