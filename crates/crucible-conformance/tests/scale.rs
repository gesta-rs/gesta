//! History at scale, over HTTP, against the conformance Worker (`worker/`): one ledger takes
//! about a million events (a gigabyte with the default memo), and so do two hot view keys (its
//! `Totals`, and the run's `Activity`), under a storage budget far smaller. Archiving to R2 keeps
//! every object under it; commands and deliveries that find an object full wait (507) instead of
//! failing. Ignored by default.
//!
//! ```text
//! cd crates/crucible-conformance/worker
//! worker-build --release --panic-unwind
//! npx wrangler@4 dev --port 8787 --persist-to $STATE --var CRUCIBLE_STORAGE_BUDGET:200000000
//! SCALE_RUN=s1 cargo test --release -p crucible-conformance --test scale fill -- --ignored --nocapture
//! # then rebuild with the bumped revisions over the same state, and:
//! worker-build --release --panic-unwind . --features rev2
//! npx wrangler@4 dev --port 8787 --persist-to $STATE --var CRUCIBLE_STORAGE_BUDGET:200000000
//! SCALE_RUN=s1 cargo test --release -p crucible-conformance --test scale refold -- --ignored --nocapture
//! ```
//!
//! `SCALE_EVENTS` (default 1,000,000), `SCALE_BATCH` (events a command, 1,000), `SCALE_MEMO`
//! (bytes of padding an event, 1,000), `SCALE_SENDERS` (commands in flight at once, 1) and
//! `SCALE_BUDGET` (the Worker's `CRUCIBLE_STORAGE_BUDGET`, 200,000,000) size the run.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use crucible_conformance::fixture::{Activity, Ledger, Totals};
use crucible_core::{Aggregate, Json, View};
use serde_json::json;

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

struct Run {
    base: String,
    agent: ureq::Agent,
    /// The ledger is `{run}:hot`; its `Activity` key is `{run}`.
    run: String,
    events: u64,
    batch: u64,
    memo: u64,
    budget: u64,
}

/// An answer: status, the `defer` a 503/507 carries (ms), and the body.
struct Answer {
    status: u16,
    defer: Option<u64>,
    body: Json,
}

impl Run {
    fn from_env() -> Self {
        let base = std::env::var("CRUCIBLE_URL").unwrap_or_else(|_| "http://127.0.0.1:8787".into());
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(120)))
            .build()
            .into();
        Self {
            base: base.trim_end_matches('/').to_string(),
            agent,
            run: std::env::var("SCALE_RUN").unwrap_or_else(|_| "scale".into()),
            events: env_u64("SCALE_EVENTS", 1_000_000),
            batch: env_u64("SCALE_BATCH", 1_000),
            memo: env_u64("SCALE_MEMO", 1_000),
            budget: env_u64("SCALE_BUDGET", 200_000_000),
        }
    }

    fn ledger(&self) -> String {
        format!("{}:hot", self.run)
    }

    fn answer(response: Result<ureq::http::Response<ureq::Body>, ureq::Error>) -> Answer {
        let mut response = match response {
            Ok(response) => response,
            // The Worker restarting, or a connection dropped: try again shortly.
            Err(_) => return Answer { status: 0, defer: Some(1_000), body: Json::Null },
        };
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().unwrap_or_default();
        let body: Json = serde_json::from_str(&text).unwrap_or(Json::String(text));
        let defer = body.get("defer").and_then(Json::as_u64);
        Answer { status, defer, body }
    }

    fn get(&self, path: &str) -> Answer {
        Self::answer(self.agent.get(&format!("{}{path}", self.base)).call())
    }

    /// `GET` until it answers 200, waiting as each "not yet" says. `on_wait` sees each wait.
    fn get_ok(&self, path: &str, mut on_wait: impl FnMut(&Answer)) -> Json {
        loop {
            let answer = self.get(path);
            match (answer.status, answer.defer) {
                (200, _) => return answer.body,
                (_, Some(ms)) => {
                    on_wait(&answer);
                    std::thread::sleep(Duration::from_millis(ms.min(2_000)));
                }
                (status, None) => panic!("GET {path}: {status} {}", answer.body),
            }
        }
    }

    /// Bytes of storage the object uses.
    fn storage(&self, path: &str) -> u64 {
        self.get_ok(&format!("/_crucible/storage/{path}"), |_| {})["bytes"].as_u64().unwrap_or(0)
    }

    fn ledger_path(&self) -> String {
        format!("agg/{}/{}", Ledger::NAME, self.ledger().replace(':', "%3A"))
    }

    fn totals_path(&self) -> String {
        format!("view/{}/{}", Totals::NAME, self.ledger().replace(':', "%3A"))
    }

    fn activity_path(&self) -> String {
        format!("view/{}/{}", Activity::NAME, self.run)
    }
}

/// The largest storage seen per object, and how it compares with the budget.
#[derive(Default)]
struct Peaks {
    ledger: u64,
    totals: u64,
    activity: u64,
}

impl Peaks {
    fn sample(&mut self, run: &Run) -> (u64, u64, u64) {
        let now = (
            run.storage(&run.ledger_path()),
            run.storage(&run.totals_path()),
            run.storage(&run.activity_path()),
        );
        self.ledger = self.ledger.max(now.0);
        self.totals = self.totals.max(now.1);
        self.activity = self.activity.max(now.2);
        now
    }
}

fn mb(bytes: u64) -> String {
    format!("{:.1} MB", bytes as f64 / 1e6)
}

#[test]
#[ignore = "needs the conformance Worker; fills objects with ~1M events"]
fn fill() {
    let run = Run::from_env();
    let commands = run.events / run.batch;
    let started = Instant::now();
    let mut peaks = Peaks::default();
    println!(
        "{} events into ledger {} ({} a command, {} B memos), budget {}",
        run.events,
        run.ledger(),
        run.batch,
        run.memo,
        mb(run.budget)
    );
    let (full, busy, done) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    let senders = env_u64("SCALE_SENDERS", 1).max(1);
    let send = |n: u64| {
        let url = format!("{}/cmd/{}/{}/Bulk", run.base, Ledger::NAME, run.ledger());
        let body = json!({ "count": run.batch, "memo_bytes": run.memo }).to_string();
        loop {
            let answer = Run::answer(
                run.agent
                    .post(&url)
                    .header("content-type", "application/json")
                    .header("idempotency-key", &format!("{}-bulk-{n}", run.run))
                    .send(&body),
            );
            match (answer.status, answer.defer) {
                (200, _) => break,
                (507, Some(ms)) => {
                    full.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(ms.min(5_000)));
                }
                (_, Some(ms)) => {
                    busy.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(ms.min(2_000)));
                }
                (status, None) => panic!("command {n}: {status} {}", answer.body),
            }
        }
        done.fetch_add(1, Ordering::Relaxed);
    };
    // `SCALE_SENDERS` threads send at once (their commands queue at the one ledger), while this
    // one samples storage twice a second.
    std::thread::scope(|scope| {
        for k in 0..senders {
            let send = &send;
            scope.spawn(move || (k..commands).step_by(senders as usize).for_each(send));
        }
        let mut printed = Instant::now();
        while done.load(Ordering::Relaxed) < commands {
            let (ledger, totals, activity) = peaks.sample(&run);
            if printed.elapsed() > Duration::from_secs(20) {
                printed = Instant::now();
                println!(
                    "{:>6.0}s {:>8} events sent; storage: ledger {}, totals {}, activity {}; waits: {} full, {} busy",
                    started.elapsed().as_secs_f64(),
                    done.load(Ordering::Relaxed) * run.batch,
                    mb(ledger),
                    mb(totals),
                    mb(activity),
                    full.load(Ordering::Relaxed),
                    busy.load(Ordering::Relaxed),
                );
            }
            std::thread::sleep(Duration::from_millis(500));
        }
    });
    let (full, busy) = (full.into_inner(), busy.into_inner());
    let sent = started.elapsed();

    // Wait for both views to apply everything, sampling storage as the drain goes on.
    loop {
        let activity = run.get_ok(&format!("/_crucible/read/{}", run.activity_path()), |_| {});
        let totals = run.get_ok(&format!("/_crucible/read/{}", run.totals_path()), |_| {});
        let applied = (
            activity["state"]["events"].as_u64().unwrap_or(0),
            totals["state"]["credits"].as_u64().unwrap_or(0),
        );
        let (ledger, totals_bytes, activity_bytes) = peaks.sample(&run);
        println!(
            "{:>6.0}s applied: activity {}, totals {}; storage: ledger {}, totals {}, activity {}",
            started.elapsed().as_secs_f64(),
            applied.0,
            applied.1,
            mb(ledger),
            mb(totals_bytes),
            mb(activity_bytes),
        );
        if applied == (run.events, run.events) {
            assert_eq!(totals["state"]["in_order"], json!(true));
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(4 * 3_600), "the views never caught up");
        std::thread::sleep(Duration::from_secs(5));
    }
    // Archiving catches up after the drain: give it a few alarms.
    std::thread::sleep(Duration::from_secs(20));
    let after = peaks.sample(&run);

    let ledger = run.get_ok(&format!("/_crucible/read/{}", run.ledger_path()), |_| {});
    assert_eq!(ledger["state"]["balance"], json!(run.events));
    // The oldest events read back from the archive, as stored.
    let first: Json = run.get_ok(
        &format!("/_crucible/events/{}/{}?after=0&limit=3", Ledger::NAME, run.ledger()),
        |_| {},
    );
    let seqs: Vec<u64> =
        first.as_array().unwrap().iter().filter_map(|e| e["seq"].as_u64()).collect();
    assert_eq!(seqs, [1, 2, 3]);
    let memo = first[0]["payload"]["memo"].as_str().unwrap_or_default().len() as u64;
    assert_eq!(memo, run.memo);
    let pending = run.get_ok(&format!("/_crucible/pending/{}", run.ledger_path()), |_| {});
    assert_eq!(pending["pending"], json!(0));

    println!(
        "sent {} events in {:.0}s, applied after {:.0}s; waits: {full} full, {busy} busy",
        run.events,
        sent.as_secs_f64(),
        started.elapsed().as_secs_f64()
    );
    println!(
        "peak storage: ledger {}, totals {}, activity {} (budget {}); after archiving: {}, {}, {}",
        mb(peaks.ledger),
        mb(peaks.totals),
        mb(peaks.activity),
        mb(run.budget),
        mb(after.0),
        mb(after.1),
        mb(after.2),
    );
    // A write is refused once the object is at its budget, so one commit may overshoot it (by at
    // most `CRUCIBLE_MAX_COMMIT_BYTES`). A Bulk commit measured ~5.6 KB a 1 KB event under
    // `wrangler dev`: the event, its delivery to each of the two views, the receipt, indexes.
    let slack = run.batch * (run.memo + 512) * 8;
    for peak in [peaks.ledger, peaks.totals, peaks.activity] {
        assert!(peak < run.budget + slack, "{} over a budget of {}", mb(peak), mb(run.budget));
    }
}

#[test]
#[ignore = "needs the conformance Worker rebuilt with `--features rev2` over a filled run"]
fn refold() {
    let run = Run::from_env();
    let started = Instant::now();
    let mut last = String::new();
    let mut waits = 0u64;
    let mut progress = |answer: &Answer| {
        waits += 1;
        let text = answer.body["error"].as_str().unwrap_or_default().to_string();
        if text != last {
            println!("{:>6.1}s {text}", started.elapsed().as_secs_f64());
            last = text;
        }
    };
    // Reading starts the refold; it runs in the background, a few pages an alarm.
    let ledger = run.get_ok(&format!("/_crucible/read/{}", run.ledger_path()), &mut progress);
    let ledger_done = started.elapsed();
    let activity = run.get_ok(&format!("/_crucible/read/{}", run.activity_path()), &mut progress);
    assert_eq!(ledger["state"]["balance"], json!(run.events));
    assert_eq!(activity["state"]["events"], json!(run.events));
    // Totals did not change revision: it never stopped answering.
    let totals = run.get_ok(&format!("/_crucible/read/{}", run.totals_path()), |_| {
        panic!("Totals did not change revision")
    });
    assert_eq!(totals["state"]["credits"], json!(run.events));
    println!(
        "refolded {} events: ledger in {:.0}s, activity by {:.0}s ({waits} waits)",
        run.events,
        ledger_done.as_secs_f64(),
        started.elapsed().as_secs_f64()
    );
}

#[test]
fn the_fixture_bumps_revisions_only_with_rev2() {
    let bumped = cfg!(feature = "rev2");
    assert_eq!(Ledger::STATE_REV, if bumped { 2 } else { 1 });
    assert_eq!(Activity::REV, if bumped { 2 } else { 1 });
    assert_eq!(Totals::REV, 1);
}
