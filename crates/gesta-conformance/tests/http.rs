//! The conformance suite over HTTP, against the conformance Worker (`worker/`) under
//! `wrangler dev` or deployed, through `gesta_client::Http`. Ignored by default; see
//! `worker/wrangler.toml`:
//!
//! ```text
//! GESTA_URL=http://127.0.0.1:8787 cargo test -p gesta-conformance --test http -- --ignored
//! ```
//!
//! [`one_phase_of_a_rollback`] needs three builds of the Worker over one state, one after the other:
//! `worker/wrangler.rolled-back.toml` gives the commands.

use std::{
    cell::RefCell,
    collections::BTreeSet,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use futures_util::{SinkExt, StreamExt};
use gesta_client::{
    Cursor, Domain, DomainError, DomainExt, Error, Frame, Http, HttpWatcher, Mode, Sent, Watch,
    Watcher,
};
use gesta_conformance::{
    Failure, Harness, Rollback, WatchReply, failure,
    fixture::{self, Credit, Ledger, Panic, Totals},
    run_all, run_rollback,
};
use gesta_core::{Address, Millis, StreamId};
use gesta_host::{
    CommandRequest, CommandResponse, DeadLetter, DecideRequest, ProjectionStatus, ReadAfter,
    Receipt, RunStatus, Snapshot, Token, Touched,
};

struct Worker {
    http: Http,
    run: String,
    /// Ledger ids this run sent commands to: they and their mirrors send, so their outboxes
    /// are checked for dead letters.
    ledgers: RefCell<BTreeSet<String>>,
    /// Tills this run sent commands to.
    tills: RefCell<BTreeSet<String>>,
    /// Sagas this run started (each `Transfer`'s key): they send too.
    sagas: RefCell<BTreeSet<String>>,
}

impl Worker {
    fn from_env() -> Self {
        let base = std::env::var("GESTA_URL").unwrap_or_else(|_| "http://127.0.0.1:8787".into());
        let started = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
        Self {
            http: Http::new(base).timeout(Duration::from_secs(30)),
            run: std::env::var("GESTA_RUN").unwrap_or_else(|_| format!("h{started}")),
            ledgers: RefCell::default(),
            tills: RefCell::default(),
            sagas: RefCell::default(),
        }
    }

    /// Every object this run sent commands through.
    fn senders(&self) -> Vec<Address> {
        let mut senders: Vec<Address> =
            self.ledgers.borrow().iter().flat_map(|id| fixture::senders(id)).collect();
        senders.extend(self.sagas.borrow().iter().map(|key| fixture::saga(key)));
        senders.extend(self.tills.borrow().iter().map(|id| Address::aggregate("Till", id)));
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
    gesta_client::segment(text)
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
        let response = self.http.command(target, request).await?;
        if target.name == <Ledger as gesta_core::Aggregate>::NAME {
            self.ledgers.borrow_mut().insert(target.key.clone());
        }
        if target.name == <fixture::till::Till as gesta_core::Aggregate>::NAME {
            self.tills.borrow_mut().insert(target.key.clone());
        }
        if request.command == "Transfer"
            && let Some(key) = request.payload.get("key").and_then(|key| key.as_str())
        {
            self.sagas.borrow_mut().insert(key.to_string());
        }
        Ok(response)
    }

    async fn decision(&self, request: &DecideRequest) -> Result<CommandResponse, Error> {
        let response = self.http.decision(request).await?;
        if let (Some(from), Some(to)) = (
            request.payload.get("from").and_then(|id| id.as_str()),
            request.payload.get("to").and_then(|id| id.as_str()),
        ) {
            self.ledgers.borrow_mut().extend([from.to_string(), to.to_string()]);
        }
        Ok(response)
    }

    async fn read(&self, target: &Address) -> Result<Snapshot, Error> {
        self.http.read(target).await
    }

    async fn merge_tokens(&self, left: &Token, right: &Token) -> Result<Token, Error> {
        self.http.merge_tokens(left, right).await
    }

    async fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, Error> {
        self.http.read_after(target, token).await
    }

    async fn projected(
        &self,
        projection: &str,
        token: &Token,
    ) -> Result<gesta_client::CaughtUp, Error> {
        self.http.projected(projection, token).await
    }

    async fn reveal(
        &self,
        sealed: &[gesta_core::Json],
    ) -> Result<Vec<gesta_host::reveal::Answer>, Error> {
        self.http.reveal(sealed).await
    }

    async fn forget(&self, subject: &str) -> Result<(), Error> {
        self.http.forget(subject).await
    }

    async fn compact_history(&self, target: &Address) -> Result<gesta_host::Compacted, Error> {
        self.http.compact_history(target).await
    }

    async fn rewrite_history(
        &self,
        target: &Address,
        request: &gesta_host::RewriteRequest,
    ) -> Result<gesta_host::RewriteResponse, Error> {
        self.http.rewrite_history(target, request).await
    }
}

/// How long a watch frame may take: a delivery under injected faults backs off for a while.
const FRAME_WITHIN: Duration = Duration::from_secs(30);

impl Watch for Worker {
    type Error = Error;
    type Watcher<'a> = Timed;

    async fn watch(
        &self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Timed, Error> {
        Ok(Timed(Watch::watch(&self.http, target, mode, cursor, after).await?))
    }
}

/// An [`HttpWatcher`] whose `next` gives up after [`FRAME_WITHIN`]: a real watch waits for as
/// long as its key stays quiet, and a scenario must not.
struct Timed(HttpWatcher);

impl Watcher for Timed {
    type Error = Error;

    async fn next(&mut self) -> Option<Result<Frame, Error>> {
        match tokio::time::timeout(FRAME_WITHIN, self.0.next()).await {
            Ok(next) => next,
            Err(_) => Some(Err(Error::Transport(format!(
                "no frame within {FRAME_WITHIN:?} ({:?})",
                self.0
            )))),
        }
    }

    fn cursor(&self) -> Option<Cursor> {
        self.0.cursor()
    }
}

impl Harness for Worker {
    async fn send_on_watch(&self, target: &Address, text: &str) -> Result<WatchReply, Failure> {
        let fail = |error: String| Failure { status: 0, error };
        let url = format!(
            "{}/watch/view/{}/{}?mode=state",
            self.http.url().replacen("http", "ws", 1),
            segment(&target.name),
            segment(&target.key)
        );
        let exchange = async {
            let (mut socket, _) = tokio_tungstenite::connect_async(url.as_str())
                .await
                .map_err(|e| fail(format!("upgrade: {e}")))?;
            // The first frame: the socket is open and served.
            socket
                .next()
                .await
                .ok_or_else(|| fail("no first frame".into()))?
                .map_err(|e| fail(e.to_string()))?;
            socket.send(text.into()).await.map_err(|e| fail(format!("send: {e}")))?;
            loop {
                match socket.next().await {
                    Some(Ok(tokio_tungstenite::tungstenite::Message::Text(reply))) => {
                        return Ok(WatchReply::Text(reply.to_string()));
                    }
                    Some(Ok(tokio_tungstenite::tungstenite::Message::Close(frame))) => {
                        let code = frame.map_or(1005, |frame| u16::from(frame.code));
                        return Ok(WatchReply::Closed(code));
                    }
                    Some(Ok(_)) => {}
                    Some(Err(error)) => return Err(fail(error.to_string())),
                    None => return Ok(WatchReply::Closed(1006)),
                }
            }
        };
        tokio::time::timeout(FRAME_WITHIN, exchange)
            .await
            .map_err(|_| fail(format!("no answer within {FRAME_WITHIN:?}")))?
    }

    async fn read_revealed(&self, target: &Address) -> Result<Snapshot, Failure> {
        self.http.read_revealed(target).await.map_err(failure)
    }

    async fn settle(&self) -> Result<(), String> {
        tokio::time::sleep(Duration::from_millis(100)).await;
        Ok(())
    }

    async fn recorded(&self, stream: &StreamId) -> Result<Vec<u64>, Failure> {
        let path = format!("/recorder/held?stream={}", segment(&stream.to_string()));
        self.http.get(&path).await.map_err(failure)
    }

    async fn refuse(&self, key: &str, refused: bool) -> Result<(), Failure> {
        let path = format!("/recorder/refuse?key={}&refused={refused}", segment(key));
        self.http
            .post::<serde_json::Value>(&path, &serde_json::json!({}), &[200])
            .await
            .map_err(failure)?;
        Ok(())
    }

    async fn recorder_down(&self, stream: &StreamId, down: bool) -> Result<(), Failure> {
        let path = format!("/recorder/down?stream={}&down={down}", segment(&stream.to_string()));
        self.http
            .post::<serde_json::Value>(&path, &serde_json::json!({}), &[200])
            .await
            .map_err(failure)?;
        Ok(())
    }

    async fn projection_status(&self, projection: &str) -> Result<ProjectionStatus, Failure> {
        self.http.projection_status(projection).await.map_err(failure)
    }

    async fn balances(&self, ledger: &str) -> Result<Option<serde_json::Value>, Failure> {
        let path = format!("/pg/balances?ledger={}", segment(ledger));
        self.http.get(&path).await.map_err(failure)
    }

    async fn resume(
        &self,
        projection: &str,
        stream: &StreamId,
        replay: bool,
    ) -> Result<(), Failure> {
        let resumed = if replay {
            self.http.replay(projection, stream).await
        } else {
            self.http.skip(projection, stream).await
        };
        resumed.map(|_| ()).map_err(failure)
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

    async fn drain(&self, target: &Address) -> Result<(), String> {
        for _ in 0..self.patience().max(1) {
            if self.http.pending(target).await.map_err(failure)? == 0 {
                let dead = self.dead_at(target).await?;
                if !dead.is_empty() {
                    return Err(format!("{target} dead-lettered {dead:?}"));
                }
                return Ok(());
            }
            self.settle().await?;
        }
        Err(format!("{target}'s outbox never drained"))
    }

    async fn rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
        input: &serde_json::Value,
    ) -> Result<RunStatus, Failure> {
        self.http.rewrite_run(rewrite, run, input).await.map_err(failure)
    }

    async fn rewrite_run_status(&self, rewrite: &str, run: &str) -> Result<RunStatus, Failure> {
        self.http.rewrite_run_status(rewrite, run).await.map_err(failure)
    }

    async fn close_rewrite_run(&self, rewrite: &str, run: &str) -> Result<RunStatus, Failure> {
        self.http.close_rewrite_run(rewrite, run).await.map_err(failure)
    }

    async fn backfill(&self, target: &str) -> Result<RunStatus, Failure> {
        self.http.backfill(target).await.map_err(failure)
    }

    async fn backfill_status(&self, target: &str) -> Result<RunStatus, Failure> {
        self.http.backfill_status(target).await.map_err(failure)
    }

    async fn compaction_status(
        &self,
        target: &Address,
    ) -> Result<gesta_host::CompactionStatus, Failure> {
        self.http.compaction_status(target).await.map_err(failure)
    }

    async fn hot_status(&self, target: &Address) -> Result<gesta_host::follow::HotStatus, Failure> {
        self.http.hot_status(target).await.map_err(failure)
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
        std::env::var("GESTA_PATIENCE").ok().and_then(|p| p.parse().ok()).unwrap_or(100)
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
/// a 500 or 503 well within the call timeout (`GESTA_CALL_TIMEOUT_MS`, 5 s in `wrangler.toml`),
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
    let receipt = worker.credit(&ledger, "c1", 3).await.unwrap();
    let token = Token::decode(&receipt.token).unwrap();
    let started = Instant::now();
    let read = worker.view_after::<Totals>(&ledger, &token).await.unwrap();
    assert!(read.caught_up, "{read:?}");
    assert_eq!(read.state.credits, 1, "{read:?}");
    assert!(started.elapsed() < Duration::from_secs(4), "it waited out the clock");

    // On a new Worker the key holds events back until the view's first backfill has passed, which
    // can outlast a read's wait. It applies them as they come once it has applied one.
    let prefix = fixture::prefix_of(&ledger);
    let first = Credit { amount: 1, mirror: true, of: None };
    let sent = worker.send::<Ledger, _>(&format!("{prefix}:first"), &first, "first").await.unwrap();
    let Sent::Accepted { receipt, .. } = sent else { panic!("expected a receipt") };
    let live = Token::decode(&receipt.token).unwrap();
    for wait in 1.. {
        if worker.view_after::<fixture::Causal>(prefix, &live).await.unwrap().caught_up {
            break;
        }
        assert!(wait < 12, "Causal never applied its first event");
    }

    // Causal cannot apply POISON. Its wait must still allow other deliveries to that key.
    let poison = Credit { amount: fixture::POISON, mirror: true, of: None };
    let sent = worker.send::<Ledger, _>(&ledger, &poison, "poison").await.unwrap();
    let Sent::Accepted { receipt, .. } = sent else { panic!("expected a receipt") };
    let never = Token::decode(&receipt.token).unwrap();
    let started = Instant::now();
    let reader = worker.view_after::<fixture::Causal>(prefix, &never);
    let writer = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        let other = format!("{prefix}:other");
        let credit = Credit { amount: 1, mirror: true, of: None };
        let sent = worker.send::<Ledger, _>(&other, &credit, "good").await.unwrap();
        assert!(matches!(sent, Sent::Accepted { .. }));
    };
    let (read, ()) = tokio::join!(reader, writer);
    let read = read.unwrap();
    let good = format!("{prefix}:other#1");
    assert!(!read.caught_up && read.state.applied.contains(&good), "{read:?}");
    assert!(started.elapsed() >= Duration::from_secs(4), "the wait ended early");

    // A malformed token is refused.
    let path = format!("/view/Totals/{}?after=nonsense", segment(&ledger));
    let refused = worker.http.get::<serde_json::Value>(&path).await.unwrap_err();
    assert_eq!(refused.status(), 400, "{refused}");
}

/// A token too large to list its marks carries its stamp alone, flagged: a read after it answers
/// 202 at once instead of waiting out `GESTA_READ_WAIT_MS` (5 s), and a command sent after it
/// is still stamped after it.
#[tokio::test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
async fn a_flagged_token_answers_reads_at_once_and_orders_commands() {
    let worker = Worker::from_env();
    let ledger = format!("{}-flagged:l", worker.run);
    let first = worker.credit(&ledger, "c1", 3).await.unwrap();
    let mut flagged = Token::decode(&first.token).unwrap();
    let pad = "x".repeat(900);
    for i in 0..4 {
        let key = format!("{}-flagged:{i}-{pad}", worker.run);
        let receipt = worker.credit(&key, "c1", 1).await.unwrap();
        flagged =
            worker.merge_tokens(&flagged, &Token::decode(&receipt.token).unwrap()).await.unwrap();
    }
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
    assert!(second.hlc > flagged.hlc(), "the command must follow the latest stamp");
}

/// What the Router serves of rewrites, behind its `rewrites` hook (the conformance Worker allows
/// every rewrite and delete of a ledger or a profile, but none of an id ending `:refused`): a
/// rewrite and a delete run to the end, the typed calls waiting; the hook's refusal is `403`, a
/// rewrite the aggregate does not have and a delete of one not deletable `404`, and a request
/// without its key or with a reserved one `400`. The admin routes take no hook.
#[tokio::test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
async fn the_router_serves_rewrites_its_hook_allows() {
    use gesta_conformance::fixture::{ClearMemos, Ledger, profile::Profile};
    use gesta_core::SendMeta;
    use gesta_host::RewriteResponse;

    let worker = Worker::from_env();
    let ledger = format!("{}-router-rewrite:l", worker.run);
    let bulk = CommandRequest {
        command: "Bulk".into(),
        payload: serde_json::json!({ "count": 3, "memo_bytes": 16 }),
        meta: SendMeta { command_id: "bulk-1".into(), ..SendMeta::default() },
    };
    worker.command(&Address::aggregate("Ledger", &ledger), &bulk).await.unwrap();
    let ended = worker.http.rewrite::<ClearMemos>(&ledger, &(), "clear-1").await.unwrap();
    assert!(matches!(ended, RewriteResponse::Done { ref receipt } if receipt.changed == 3));
    let again = worker.http.rewrite::<ClearMemos>(&ledger, &(), "clear-1").await.unwrap();
    assert_eq!(again, ended, "a resend answers the same receipt");

    let profile = format!("{}-router-rewrite:p", worker.run);
    let name = CommandRequest {
        command: "Name".into(),
        payload: serde_json::json!({ "name": { "$gesta:sealed": { "to": "own", "plain": "Ann" } } }),
        meta: SendMeta { command_id: "name-1".into(), ..SendMeta::default() },
    };
    worker.command(&Address::aggregate("Profile", &profile), &name).await.unwrap();
    let deleted = worker.http.delete::<Profile>(&profile, "delete-1").await.unwrap();
    assert!(matches!(deleted, RewriteResponse::Done { ref receipt } if receipt.changed == 1));

    let refused = format!("{}-router-rewrite:refused", worker.run);
    let refused = worker.http.rewrite::<ClearMemos>(&refused, &(), "clear-2").await.unwrap_err();
    assert_eq!(refused.status(), 403, "{refused}");
    let undeletable = worker.http.delete::<Ledger>(&ledger, "delete-2").await.unwrap_err();
    assert_eq!(undeletable.status(), 404, "{undeletable}");
    let path = format!("/rewrite/Ledger/{}/Nowhere", segment(&ledger));
    assert_eq!(post_raw(&path, &[("idempotency-key", "n-1")]).0, 404);
    assert_eq!(post_raw(&path.replace("Nowhere", "ClearMemos"), &[]).0, 400);
    let reserved = worker.http.rewrite::<ClearMemos>(&ledger, &(), "~mine").await.unwrap_err();
    assert_eq!(reserved.status(), 400, "{reserved}");

    // The admin routes take no hook. A ledger is not deletable: the model lacks its delete.
    let admin = format!("/_gesta/delete/Ledger/{}", segment(&ledger));
    assert_eq!(post_raw(&admin, &[("idempotency-key", "a-1")]).0, 404);
    let admin = format!("/_gesta/rewrite/Ledger/{}/ClearMemos", segment(&ledger));
    let (status, answer) = post_raw(&admin, &[("idempotency-key", "clear-1")]);
    assert_eq!((status, &answer["outcome"]), (200, &serde_json::json!("done")));
    let close = "/_gesta/rewrite/DropNotes/close";
    assert_eq!(post_raw(close, &[]).0, 400);
    assert_eq!(post_raw(&format!("{close}?run=bad.run"), &[]).0, 400);
}

/// The phase `GESTA_ROLLBACK` names (see the module docs); without it, none. A refusal also says when
/// to try again.
#[tokio::test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
async fn one_phase_of_a_rollback() {
    let phase = match std::env::var("GESTA_ROLLBACK").as_deref() {
        Ok("fed") => Rollback::Fed,
        Ok("refused") => Rollback::Refused,
        Ok("erased") => Rollback::Erased,
        Ok(other) => panic!("GESTA_ROLLBACK={other}: expected fed, refused or erased"),
        Err(_) => return println!("GESTA_ROLLBACK is not set: no phase to run"),
    };
    let worker = Worker::from_env();
    run_rollback(&worker, phase).await.unwrap_or_else(|error| panic!("{phase:?}: {error}"));
    if phase == Rollback::Refused {
        let path = format!("/delete/Till/{}", segment(&format!("{}-rollback:t", worker.run)));
        let mut response = post(&path, &[("idempotency-key", "raw-1")]);
        assert_eq!(response.status().as_u16(), 503);
        assert_eq!(response.headers()["retry-after"], "30");
        let body: serde_json::Value =
            serde_json::from_str(&response.body_mut().read_to_string().unwrap()).unwrap();
        assert_eq!((&body["retryable"], &body["defer"]), (&true.into(), &30_000.into()), "{body}");
        assert!(body["error"].as_str().unwrap().contains("view:Takings"), "{body}");
    }
}

/// `POST path` to the conformance Worker with `headers` and no body: the status and the body as
/// JSON. For what the typed client never sends.
fn post_raw(path: &str, headers: &[(&str, &str)]) -> (u16, serde_json::Value) {
    let mut response = post(path, headers);
    let status = response.status().as_u16();
    let text = response.body_mut().read_to_string().unwrap_or_default();
    (status, serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text)))
}

fn post(path: &str, headers: &[(&str, &str)]) -> ureq::http::Response<ureq::Body> {
    let base = std::env::var("GESTA_URL").unwrap_or_else(|_| "http://127.0.0.1:8787".into());
    let agent: ureq::Agent =
        ureq::Agent::config_builder().http_status_as_error(false).build().into();
    let mut request = agent.post(&format!("{}{path}", base.trim_end_matches('/')));
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request.send_empty().unwrap()
}

/// The Router reads a projection after a token only through its `projection_reads` hook, which
/// is given every stream the token names: the conformance Worker's refuses a ledger whose id
/// ends in `hidden` (`403`). A bad signature must be refused before the hook sees that stream.
#[tokio::test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
async fn the_router_asks_its_hook_before_a_projection_read() {
    let worker = Worker::from_env();
    let name = <fixture::Recorded as gesta_core::Handler>::NAME;
    let open = worker.credit(&format!("{}-hook:open", worker.run), "open", 1).await.unwrap();
    let token = Token::decode(&open.token).unwrap();
    let read = worker.http.projected(name, &token).await.unwrap();
    assert!(read.caught_up, "{read:?}");

    let hidden = worker.credit(&format!("{}-hook:hidden", worker.run), "hidden", 1).await.unwrap();
    let hidden = Token::decode(&hidden.token).unwrap();
    let both = worker.merge_tokens(&token, &hidden).await.unwrap();
    let refused = worker.http.projected(name, &both).await.unwrap_err();
    assert_eq!(refused.status(), 403, "{refused}");

    let text = both.encode();
    let (claims, _) = text.rsplit_once('.').unwrap();
    let (_, tag) = open.token.rsplit_once('.').unwrap();
    let forged = Token::decode(&format!("{claims}.{tag}")).unwrap();
    let refused = worker.http.projected(name, &forged).await.unwrap_err();
    assert_eq!(refused.status(), 400, "the hook saw unverified claims");
}

/// What the Router refuses before a watch reaches its object: no upgrade (`426`), an aggregate
/// its hook refuses (`403`), a bad query (`400`), and a view the model does not have (`404`).
/// A watch typed through `WatchExt` decodes its frames.
#[tokio::test]
#[ignore = "needs the conformance Worker running (see the module docs)"]
async fn the_router_refuses_watches_it_cannot_serve() {
    use gesta_client::{WatchExt, WatcherExt};
    use gesta_conformance::fixture::{
        TotalsState,
        profile::{Profile, Profiles},
    };

    let worker = Worker::from_env();
    let ledger = format!("{}-router-watch:l", worker.run);
    worker.credit(&ledger, "c1", 4).await.unwrap();

    let plain = format!("/watch/view/Totals/{}", segment(&ledger));
    let refused = worker.http.get::<serde_json::Value>(&plain).await.unwrap_err();
    assert_eq!(refused.status(), 426, "{refused}");

    let profile = Address::aggregate(<Profile as gesta_core::Aggregate>::NAME, "p-1");
    let refused = Watch::watch(&worker.http, &profile, Mode::State, None, None).await.unwrap_err();
    assert_eq!(refused.status(), 403, "{refused}");

    let target = Address::view("Totals", &ledger);
    let bad = Cursor::State { rev: 1, version: 1, rewrites: 0 };
    let refused = Watch::watch(&worker.http, &target, Mode::Events, Some(bad), None).await;
    assert_eq!(refused.unwrap_err().status(), 400);

    // A view key's inbox holds its sources' events, so an events watch of one needs the router's
    // `watch_view_events` hook, which refuses `Profiles`. Its state is what a read shows.
    let profiles = Address::view(<Profiles as gesta_core::View>::NAME, "p-1");
    let refused =
        Watch::watch(&worker.http, &profiles, Mode::Events, None, None).await.unwrap_err();
    assert_eq!(refused.status(), 403, "{refused}");
    let mut state = Watch::watch(&worker.http, &profiles, Mode::State, None, None).await.unwrap();
    let first = tokio::time::timeout(FRAME_WITHIN, state.next()).await.unwrap().unwrap().unwrap();
    assert!(matches!(first, Frame::State { version: 0, .. }), "{first:?}");

    let nowhere = Address::view("Nowhere", "k");
    let refused = Watch::watch(&worker.http, &nowhere, Mode::State, None, None).await.unwrap_err();
    assert_eq!(refused.status(), 404, "{refused}");

    // Typed: the key's state as `Totals` holds it, once the credit reaches it. Under injected
    // faults its delivery can still be on its way when the watch opens, so the first frame may
    // show version 0; the next shows the credit.
    let mut watcher = worker.http.watch_view::<Totals>(&ledger).await.unwrap();
    let credited = loop {
        let frame = tokio::time::timeout(FRAME_WITHIN, watcher.next_state::<TotalsState>())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if frame.version >= 1 {
            break frame;
        }
    };
    assert_eq!((credited.version, credited.state.balance, credited.caught_up), (1, 4, true));
}
