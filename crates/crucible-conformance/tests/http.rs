//! The conformance suite over HTTP, against the conformance Worker (`worker/`) under
//! `wrangler dev` or deployed, through `crucible_client::Http`. Ignored by default; see
//! `worker/wrangler.toml`:
//!
//! ```text
//! CRUCIBLE_URL=http://127.0.0.1:8787 cargo test -p crucible-conformance --test http -- --ignored
//! ```

use std::{
    cell::RefCell,
    collections::BTreeSet,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crucible_client::{Domain, DomainError, DomainExt, Error, Http, Sent};
use crucible_conformance::{
    Failure, Harness, failure,
    fixture::{self, Credit, Ledger, Panic, Totals},
    run_all,
};
use crucible_core::{Address, Millis, StreamId};
use crucible_host::{
    CommandRequest, CommandResponse, DeadLetter, DecideRequest, MAX_MARKS, Mark, ReadAfter,
    Receipt, RunStatus, Snapshot, Token, Touched,
};

struct Worker {
    http: Http,
    run: String,
    /// Ledger ids this run sent commands to: they and their mirrors send, so their outboxes
    /// are checked for dead letters.
    ledgers: RefCell<BTreeSet<String>>,
    /// Sagas this run started (each `Transfer`'s key): they send too.
    sagas: RefCell<BTreeSet<String>>,
}

impl Worker {
    fn from_env() -> Self {
        let base = std::env::var("CRUCIBLE_URL").unwrap_or_else(|_| "http://127.0.0.1:8787".into());
        let started = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
        Self {
            http: Http::new(base).timeout(Duration::from_secs(30)),
            run: format!("h{started}"),
            ledgers: RefCell::default(),
            sagas: RefCell::default(),
        }
    }

    /// Every object this run sent commands through.
    fn senders(&self) -> Vec<Address> {
        let mut senders: Vec<Address> =
            self.ledgers.borrow().iter().flat_map(|id| fixture::senders(id)).collect();
        senders.extend(self.sagas.borrow().iter().map(|key| fixture::saga(key)));
        senders
    }

    async fn credit(&self, id: &str, command_id: &str, amount: u64) -> Result<Receipt, Error> {
        let credit = Credit { amount, mirror: false, of: None };
        match self.send::<Ledger, Credit>(id, &credit, command_id).await? {
            Sent::Accepted { receipt, .. } => Ok(receipt),
            other => panic!("expected acceptance, got {other:?}"),
        }
    }
}

/// Percent-encodes everything but unreserved characters (ids may contain `/`).
fn segment(text: &str) -> String {
    crucible_client::segment(text)
}

/// The answer of the conformance Worker's `/id/…` route.
#[derive(serde::Deserialize)]
struct ObjectId {
    id: String,
}

impl Domain for Worker {
    type Error = Error;

    async fn command(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, Error> {
        self.ledgers.borrow_mut().insert(target.key.clone());
        if request.command == "Transfer"
            && let Some(key) = request.payload.get("key").and_then(|key| key.as_str())
        {
            self.sagas.borrow_mut().insert(key.to_string());
        }
        self.http.command(target, request).await
    }

    async fn decision(&self, request: &DecideRequest) -> Result<CommandResponse, Error> {
        if let (Some(from), Some(to)) = (
            request.payload.get("from").and_then(|id| id.as_str()),
            request.payload.get("to").and_then(|id| id.as_str()),
        ) {
            self.ledgers.borrow_mut().extend([from.to_string(), to.to_string()]);
        }
        self.http.decision(request).await
    }

    async fn read(&self, target: &Address) -> Result<Snapshot, Error> {
        self.http.read(target).await
    }

    async fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, Error> {
        self.http.read_after(target, token).await
    }

    async fn reveal(
        &self,
        sealed: &[crucible_core::Json],
    ) -> Result<Vec<crucible_host::reveal::Answer>, Error> {
        self.http.reveal(sealed).await
    }

    async fn forget(&self, subject: &str) -> Result<(), Error> {
        self.http.forget(subject).await
    }
}

impl Harness for Worker {
    async fn read_revealed(&self, target: &Address) -> Result<Snapshot, Failure> {
        self.http.read_revealed(target).await.map_err(failure)
    }

    async fn settle(&self) -> Result<(), String> {
        tokio::time::sleep(Duration::from_millis(100)).await;
        Ok(())
    }

    async fn wait(&self, millis: Millis) -> Result<(), String> {
        tokio::time::sleep(Duration::from_millis(millis)).await;
        Ok(())
    }

    async fn dead_letters(&self) -> Result<Vec<String>, String> {
        let mut found = Vec::new();
        for sender in self.senders() {
            let dead = self.http.dead_letters(&sender).await.map_err(|e| e.to_string())?;
            found.extend(dead.into_iter().map(|d| {
                format!("{} -> {} after {} attempts: {}", sender.key, d.target, d.attempts, d.error)
            }));
        }
        Ok(found)
    }

    async fn dead_at(&self, target: &Address) -> Result<Vec<DeadLetter>, Failure> {
        self.http.dead_letters(target).await.map_err(failure)
    }

    async fn backfill(&self, target: &str) -> Result<RunStatus, Failure> {
        self.http.backfill(target).await.map_err(failure)
    }

    async fn backfill_status(&self, target: &str) -> Result<RunStatus, Failure> {
        self.http.backfill_status(target).await.map_err(failure)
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
            ids.push(self.http.get::<ObjectId>(&path).await.map_err(failure)?.id);
        }
        self.http.touch(&ids).await.map_err(failure)
    }

    /// 100 rounds of 100 ms: eventual checks get ~10 s (more under chaos backoff).
    fn patience(&self) -> u32 {
        std::env::var("CRUCIBLE_PATIENCE").ok().and_then(|p| p.parse().ok()).unwrap_or(100)
    }

    fn run_id(&self) -> String {
        self.run.clone()
    }
}

#[tokio::test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
async fn worker_conforms() {
    let worker = Worker::from_env();
    let report = run_all(&worker).await;
    println!("run {}:\n{report}", worker.run);
    assert!(report.passed(), "conformance failures:\n{report}");

    // Every outbox this run touched drains. Eventually: under injected faults a lost
    // acknowledgement leaves already-applied rows waiting for a backed-off redelivery.
    for sender in worker.senders() {
        let mut rounds = 0;
        loop {
            let pending = worker.http.pending(&sender).await.unwrap();
            if pending == 0 {
                break;
            }
            rounds += 1;
            assert!(rounds < worker.patience(), "{sender:?} still has {pending} outbox rows");
            worker.settle().await.unwrap();
        }
    }
}

/// The M2 acceptance check for panics: a panic in `decide` must cost one request, answered with
/// a 500 or 503 well within the call timeout (`CRUCIBLE_CALL_TIMEOUT_MS`, 5 s in `wrangler.toml`),
/// roll its transaction back, and leave the object working. Passes with the `--panic-unwind`
/// build in `wrangler.toml`; an abort build traps the instance and hangs the request.
#[tokio::test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
async fn a_panicking_decide_costs_one_request_and_nothing_else() {
    let worker = Worker::from_env();
    let id = format!("{}-panic", worker.run);
    worker.credit(&id, "before", 5).await.unwrap();

    let started = Instant::now();
    let outcome = worker.send::<Ledger, Panic>(&id, &Panic, "boom").await;
    let elapsed = started.elapsed();
    println!("panic request: {outcome:?} after {elapsed:?}");
    let error = outcome.expect_err("a panic must not be accepted");
    assert!(matches!(error.status(), 500 | 503), "{error}");
    assert!(elapsed < Duration::from_secs(8), "answered only after {elapsed:?}");

    // Rolled back (still version 1) and the object carries on.
    worker.credit(&id, "after", 2).await.unwrap();
    let state = worker.state::<Ledger>(&id).await.unwrap();
    assert_eq!((state.version, state.state.balance), (2, 7));
}

/// A read after a token waits inside the view's Durable Object while deliveries keep arriving
/// (requests interleave at non-storage awaits), and answers as soon as one catches it up.
#[tokio::test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
async fn a_read_after_a_token_waits_for_the_delivery() {
    let worker = Worker::from_env();
    let ledger = format!("{}-wait:l", worker.run);
    // The token the credit below will return: Totals/{ledger} must apply Ledger/{ledger} seq 1.
    let mut token = Token::new();
    token.add(Mark {
        view: "Totals".into(),
        key: ledger.clone(),
        source: StreamId::new("Ledger", &ledger),
        seq: 1,
    });
    let started = Instant::now();
    let reader = async {
        let read = worker.view_after::<Totals>(&ledger, &token).await.unwrap();
        (read, started.elapsed())
    };
    let writer = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        worker.credit(&ledger, &format!("{ledger}:c1"), 3).await.unwrap();
    };
    let ((read, elapsed), ()) = tokio::join!(reader, writer);
    println!("read after the token: {read:?} in {elapsed:?}");
    assert!(read.caught_up, "{read:?}");
    assert_eq!(read.state.credits, 1, "{read:?}");
    assert!(elapsed >= Duration::from_millis(400), "it answered before the credit: {elapsed:?}");
    assert!(elapsed < Duration::from_secs(4), "it waited out the clock: {elapsed:?}");

    // A token nobody will satisfy runs out the wait and answers 202 with the state so far.
    let mut never = Token::new();
    never.add(Mark { seq: 99, ..token.marks().next().unwrap() });
    let started = Instant::now();
    let read = worker.view_after::<Totals>(&ledger, &never).await.unwrap();
    let elapsed = started.elapsed();
    println!("read after an unsatisfiable token: {read:?} in {elapsed:?}");
    assert!(!read.caught_up && read.state.credits == 1, "{read:?}");
    assert!(elapsed >= Duration::from_secs(4), "{elapsed:?}");

    // A malformed token is refused.
    let path = format!("/view/Totals/{}?after=nonsense", segment(&ledger));
    let refused = worker.http.get::<serde_json::Value>(&path).await.unwrap_err();
    assert_eq!(refused.status(), 400, "{refused}");
}

/// A token too large to list its marks carries its stamp alone, flagged: a read after it answers
/// 202 at once instead of waiting out `CRUCIBLE_READ_WAIT_MS` (5 s), and a command sent after it
/// is still stamped after it.
#[tokio::test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
async fn a_flagged_token_answers_reads_at_once_and_orders_commands() {
    let worker = Worker::from_env();
    let ledger = format!("{}-flagged:l", worker.run);
    let first = worker.credit(&ledger, "c1", 3).await.unwrap();
    // Merged past the mark cap: the stamp alone, flagged.
    let mut merged = Token::decode(&first.token).unwrap();
    for i in 0..MAX_MARKS {
        let key = format!("{}-flagged:other-{i}", worker.run);
        let source = StreamId::new("Ledger", &key);
        merged.add(Mark { view: "Totals".into(), key, source, seq: 1 });
    }
    let flagged = Token::decode(&merged.encode()).unwrap();
    assert!(flagged.overflowed());

    let started = Instant::now();
    let read = worker.view_after::<Totals>(&ledger, &flagged).await.unwrap();
    let elapsed = started.elapsed();
    println!("read after a flagged token: {read:?} in {elapsed:?}");
    assert!(!read.caught_up, "{read:?}");
    assert!(elapsed < Duration::from_secs(2), "it waited: {elapsed:?}");

    let credit = Credit { amount: 3, mirror: false, of: None };
    let sent = worker.send::<Ledger, Credit>(&ledger, &credit, "c2").after(&flagged).await;
    let Ok(Sent::Accepted { receipt: second, .. }) = sent else { panic!("{sent:?}") };
    assert!(second.hlc > first.hlc, "{second:?}");
}
