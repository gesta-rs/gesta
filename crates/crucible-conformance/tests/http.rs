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

use crucible_conformance::{Driver, Failure, fixture, run_all};
use crucible_core::Address;
use crucible_host::{
    CommandRequest, CommandResponse, DeadLetter, ReadAfter, RunStatus, Snapshot, Touched,
};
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

    fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, Failure> {
        let url = format!("{}{path}", self.base);
        let mut response = self.agent.get(&url).call().map_err(|e| no_answer("GET", &url, e))?;
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().map_err(|e| no_answer("GET", &url, e))?;
        if status != 200 {
            return Err(failed("GET", &url, status, &text));
        }
        serde_json::from_str(&text)
            .map_err(|e| failed("GET", &url, status, &format!("{e}: {text}")))
    }

    fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &serde_json::Value,
        expect: u16,
    ) -> Result<T, Failure> {
        let url = format!("{}{path}", self.base);
        let mut response = self
            .agent
            .post(&url)
            .header("content-type", "application/json")
            .send(body.to_string())
            .map_err(|e| no_answer("POST", &url, e))?;
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().map_err(|e| no_answer("POST", &url, e))?;
        if status != expect {
            return Err(failed("POST", &url, status, &text));
        }
        serde_json::from_str(&text)
            .map_err(|e| failed("POST", &url, status, &format!("{e}: {text}")))
    }
}

/// `view:Name` as the admin routes spell it: `view/Name`.
fn run_path(target: &str) -> String {
    let (kind, name) = target.split_once(':').unwrap_or(("", target));
    format!("/_crucible/backfill/{kind}/{}", segment(name))
}

/// The answer of the conformance Worker's `/id/…` route.
#[derive(serde::Deserialize)]
struct ObjectId {
    id: String,
}

/// A request that got no answer.
fn no_answer(method: &str, url: &str, error: impl std::fmt::Display) -> Failure {
    Failure { status: 0, error: format!("{method} {}: {error}", shorten(url)) }
}

/// `url`, cut to 120 characters: some ids are a kilobyte long.
fn shorten(url: &str) -> String {
    match url.char_indices().nth(120) {
        Some((at, _)) => format!("{}…", &url[..at]),
        None => url.to_string(),
    }
}

/// An error answer: its status, and the error from its body (the whole body if not JSON).
fn failed(method: &str, url: &str, status: u16, text: &str) -> Failure {
    let error = serde_json::from_str::<serde_json::Value>(text)
        .ok()
        .and_then(|body| body.get("error")?.as_str().map(str::to_string))
        .unwrap_or_else(|| text.to_string());
    Failure { status, error: format!("{method} {}: {error}", shorten(url)) }
}

impl Driver for Http {
    async fn send(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, Failure> {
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
            .map_err(|e| no_answer("POST", &url, e))?;
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().map_err(|e| no_answer("POST", &url, e))?;
        match status {
            200 | 409 | 422 => serde_json::from_str(&text)
                .map_err(|e| failed("POST", &url, status, &format!("{e}: {text}"))),
            _ => Err(failed("POST", &url, status, &text)),
        }
    }

    async fn read(&self, target: &Address) -> Result<Snapshot, Failure> {
        self.get(&format!("/_crucible/read/{}", object_path(target)))
    }

    async fn read_after(&self, target: &Address, token: &str) -> Result<ReadAfter, String> {
        let url = format!(
            "{}/view/{}/{}?after={}",
            self.base,
            segment(&target.name),
            segment(&target.key),
            segment(token)
        );
        let mut response = self.agent.get(&url).call().map_err(|e| format!("GET {url}: {e}"))?;
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().map_err(|e| e.to_string())?;
        let caught_up = match status {
            200 => true,
            202 => false,
            _ => return Err(format!("GET {url}: {status} {text}")),
        };
        let snapshot =
            serde_json::from_str(&text).map_err(|e| format!("GET {url}: {e}: {text}"))?;
        Ok(ReadAfter { snapshot, caught_up })
    }

    async fn settle(&self) -> Result<(), String> {
        std::thread::sleep(Duration::from_millis(100));
        Ok(())
    }

    async fn backfill(&self, target: &str) -> Result<RunStatus, Failure> {
        self.post(&run_path(target), &serde_json::Value::Null, 202)
    }

    async fn backfill_status(&self, target: &str) -> Result<RunStatus, Failure> {
        self.get(&run_path(target))
    }

    async fn touch(&self, targets: &[Address]) -> Result<Touched, Failure> {
        let mut ids = Vec::with_capacity(targets.len());
        for target in targets {
            let path = format!(
                "/id?kind={}&name={}&key={}",
                target.kind.tag(),
                segment(&target.name),
                segment(&target.key)
            );
            ids.push(self.get::<ObjectId>(&path)?.id);
        }
        self.post("/_crucible/touch", &serde_json::json!({ "ids": ids }), 200)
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

/// A read after a token waits inside the view's Durable Object while deliveries keep arriving
/// (requests interleave at non-storage awaits), and answers as soon as one catches it up.
#[test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
fn a_read_after_a_token_waits_for_the_delivery() {
    use crucible_core::StreamId;
    use crucible_host::{Mark, Token};
    use std::time::Instant;

    let driver = Http::from_env();
    let ledger = format!("{}-wait:l", driver.run);
    // The token the credit below will return: Totals/{ledger} must apply Ledger/{ledger} seq 1.
    let mut token = Token::new();
    token.add(Mark {
        view: "Totals".into(),
        key: ledger.clone(),
        source: StreamId::new("Ledger", &ledger),
        seq: 1,
    });
    let url = format!("{}/view/Totals/{}?after={}", driver.base, segment(&ledger), token.encode());
    let started = Instant::now();
    let read = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut response = driver.agent.get(&url).call().unwrap();
            let status = response.status().as_u16();
            (status, response.body_mut().read_to_string().unwrap(), started.elapsed())
        });
        std::thread::sleep(Duration::from_millis(400));
        let response = driver
            .agent
            .post(format!("{}/cmd/Ledger/{}/Credit", driver.base, segment(&ledger)))
            .header("content-type", "application/json")
            .header("idempotency-key", &format!("{ledger}:c1"))
            .send(r#"{"amount":3}"#)
            .unwrap();
        assert_eq!(response.status().as_u16(), 200);
        reader.join().unwrap()
    });
    let (status, body, elapsed) = read;
    println!("read after the token: {status} in {elapsed:?}: {body}");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains(r#""credits":1"#), "{body}");
    assert!(elapsed >= Duration::from_millis(400), "it answered before the credit: {elapsed:?}");
    assert!(elapsed < Duration::from_secs(4), "it waited out the clock: {elapsed:?}");

    // A token nobody will satisfy runs out the wait and answers 202 with the state so far.
    let mut never = Token::new();
    never.add(Mark { seq: 99, ..token.marks().next().unwrap() });
    let url = format!("{}/view/Totals/{}?after={}", driver.base, segment(&ledger), never.encode());
    let started = Instant::now();
    let mut response = driver.agent.get(&url).call().unwrap();
    let elapsed = started.elapsed();
    let body = response.body_mut().read_to_string().unwrap();
    println!("read after an unsatisfiable token: {} in {elapsed:?}", response.status());
    assert_eq!(response.status().as_u16(), 202, "{body}");
    assert!(body.contains(r#""credits":1"#), "{body}");
    assert!(elapsed >= Duration::from_secs(4), "{elapsed:?}");

    // A malformed token is refused.
    let url = format!("{}/view/Totals/{}?after=nonsense", driver.base, segment(&ledger));
    assert_eq!(driver.agent.get(&url).call().unwrap().status().as_u16(), 400);
}

/// A token too large to list its marks carries its stamp alone, flagged: a read after it answers
/// 202 at once instead of waiting out `CRUCIBLE_READ_WAIT_MS` (5 s), and `crucible-after` still
/// takes it.
#[test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
fn a_flagged_token_answers_reads_at_once_and_orders_commands() {
    use crucible_core::StreamId;
    use crucible_host::{MAX_MARKS, Mark, Receipt, Token};
    use std::time::Instant;

    let driver = Http::from_env();
    let ledger = format!("{}-flagged:l", driver.run);
    let credit = |key: &str, after: Option<&str>| -> Receipt {
        let mut request = driver
            .agent
            .post(format!("{}/cmd/Ledger/{}/Credit", driver.base, segment(&ledger)))
            .header("content-type", "application/json")
            .header("idempotency-key", key);
        if let Some(token) = after {
            request = request.header("crucible-after", token);
        }
        let mut response = request.send(r#"{"amount":3}"#).unwrap();
        let body = response.body_mut().read_to_string().unwrap();
        assert_eq!(response.status().as_u16(), 200, "{body}");
        match serde_json::from_str(&body).unwrap() {
            CommandResponse::Accepted { receipt } => receipt,
            other => panic!("{other:?}"),
        }
    };
    let first = credit("c1", None);
    // Merged past the mark cap: the stamp alone, flagged.
    let mut merged = Token::decode(&first.token).unwrap();
    for i in 0..MAX_MARKS {
        let key = format!("{}-flagged:other-{i}", driver.run);
        let source = StreamId::new("Ledger", &key);
        merged.add(Mark { view: "Totals".into(), key, source, seq: 1 });
    }
    let flagged = merged.encode();
    assert!(Token::decode(&flagged).unwrap().overflowed());

    let url = format!("{}/view/Totals/{}?after={flagged}", driver.base, segment(&ledger));
    let started = Instant::now();
    let mut response = driver.agent.get(&url).call().unwrap();
    let elapsed = started.elapsed();
    let body = response.body_mut().read_to_string().unwrap();
    println!("read after a flagged token: {} in {elapsed:?}", response.status());
    assert_eq!(response.status().as_u16(), 202, "{body}");
    assert!(elapsed < Duration::from_secs(2), "it waited: {elapsed:?}");

    let second = credit("c2", Some(&flagged));
    assert!(second.hlc > first.hlc, "{second:?}");
}
