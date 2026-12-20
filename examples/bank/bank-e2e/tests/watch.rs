//! Watches end to end, through `gesta_client::Http`. Ignored by default; run as `bank.rs` says.
//!
//! Knobs, set alike for `bank-infra dev` (or `deploy`) and for this suite:
//! - `BANK_WATCH_MAX_AGE_MS`: the deployment's maximum socket age. With it, a watch outlives
//!   several and resumes past each; without it (an hour) that test is skipped.
//! - `BANK_WATCH_MAX_SOCKETS`: the deployment's cap on sockets per object. At 200, the test of
//!   200 watchers also sees the cap refuse one more.
//! - `BANK_WATCH_DEPOSITS` (default 150): the deposits an account's replay reads back. With
//!   `BANK_ARCHIVE_KEEP` and `BANK_SEGMENT_ROWS` small at deploy, most come from the archive.
//! - `BANK_WATCH_REDEPLOY`: seconds to hold two watches while the stage is deployed again by
//!   hand. Without it, that test is skipped.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bank_domain::{
    Account, AccountEvent, AccountSummary, Deposit, Move, MoveMoney, Open, OwnerBalance,
    OwnerTotal, Summary, WELCOME_BONUS,
};
use futures_util::future::{join, join_all};
use gesta_client::{
    Cursor, DomainError, DomainExt, Frame, Http, HttpWatcher, Mode, Sent, Versioned, Watch,
    WatchExt, Watcher, WatcherExt,
};
use gesta_core::{Address, Aggregate, View};

fn bank() -> Http {
    let base = std::env::var("BANK_URL").unwrap_or_else(|_| "http://127.0.0.1:8788".into());
    let http = Http::new(base).timeout(Duration::from_secs(30));
    match std::env::var("BANK_ACCESS_KEY") {
        Ok(key) => http.bearer(key),
        Err(_) => http,
    }
}

/// A unique id per call: run start (ms) plus a counter.
fn fresh(prefix: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let started = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
    format!("{prefix}-{started}-{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

/// How long to wait for what follows a command (`BANK_PATIENCE_SECS`, default 20).
fn patience() -> Duration {
    let secs = std::env::var("BANK_PATIENCE_SECS").ok().and_then(|s| s.parse().ok());
    Duration::from_secs(secs.unwrap_or(20))
}

fn knob(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|value| value.parse().ok())
}

async fn open(bank: &Http, id: &str, owner: &str) {
    let open = Open { owner: owner.into(), holder: None };
    let sent = bank.send::<Account, Open>(id, &open, fresh("open")).await.unwrap();
    assert!(matches!(sent, Sent::Accepted { .. }), "open {id}: {sent:?}");
}

async fn deposit(bank: &Http, id: &str, amount: u64) {
    let sent =
        bank.send::<Account, Deposit>(id, &Deposit { amount, note: None }, fresh("dep")).await;
    assert!(matches!(sent, Ok(Sent::Accepted { .. })), "deposit {id}: {sent:?}");
}

/// Waits until account `id`'s summary shows `balance`.
async fn summary_reaches(bank: &Http, id: &str, balance: u64) {
    let deadline = Instant::now() + patience();
    while bank.view::<AccountSummary>(id).await.unwrap().state.balance != balance {
        assert!(Instant::now() < deadline, "{id}'s summary never reached {balance}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// An account opened, its welcome bonus applied to its summary.
async fn opened(bank: &Http, owner: &str) -> String {
    let id = fresh(owner);
    open(bank, &id, owner).await;
    summary_reaches(bank, &id, WELCOME_BONUS).await;
    id
}

/// The next frame, within [`patience`].
async fn next(watcher: &mut HttpWatcher) -> Frame {
    let next = tokio::time::timeout(patience(), watcher.next()).await;
    next.expect("a frame within patience").expect("the watch ended").expect("a frame")
}

/// The next state frame's state, within [`patience`].
async fn next_state<T: serde::de::DeserializeOwned>(watcher: &mut HttpWatcher) -> Versioned<T> {
    let next = tokio::time::timeout(patience(), watcher.next_state::<T>()).await;
    next.expect("a frame within patience").expect("the watch ended").expect("a state")
}

/// An account's events from a watch's frames, until `done` holds for the frames so far: each
/// with its position.
async fn events_until(
    watcher: &mut HttpWatcher,
    done: impl Fn(&[(u64, AccountEvent)], Option<u64>) -> bool,
) -> (Vec<(u64, AccountEvent)>, Option<u64>, usize) {
    let (mut events, mut live, mut frames) = (Vec::new(), None, 0);
    while !done(&events, live) {
        frames += 1;
        match next(watcher).await {
            Frame::Events { entries } => events.extend(entries.iter().map(|entry| {
                let event = &entry.event;
                let decoded =
                    gesta_core::decode_stored::<Account>(&event.kind, event.rev, &event.payload)
                        .unwrap();
                (entry.position, decoded)
            })),
            Frame::Live { position } => live = Some(position),
            state => panic!("an events watch sent {state:?}"),
        }
    }
    (events, live, frames)
}

/// The positions of `events`, which must run on from `after` without a gap or a repeat.
fn assert_contiguous(events: &[(u64, AccountEvent)], after: u64) {
    let positions: Vec<u64> = events.iter().map(|(position, _)| *position).collect();
    let expected: Vec<u64> = (after + 1..=after + events.len() as u64).collect();
    assert_eq!(positions, expected);
}

// ANCHOR: watch-summary
#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn an_account_summary_is_watched_while_deposits_flow() {
    let bank = bank();
    let id = fresh("watched");
    let mut watcher = bank.watch_view::<AccountSummary>(&id).await.unwrap();
    open(&bank, &id, "watcher").await;
    let deposits = 20;
    let sending = async {
        for _ in 0..deposits {
            deposit(&bank, &id, 1).await;
        }
    };
    let watching = async {
        let mut seen: Vec<(u64, u64)> = Vec::new();
        loop {
            let frame = next_state::<Summary>(&mut watcher).await;
            seen.push((frame.version, frame.state.balance));
            if frame.state.balance == WELCOME_BONUS + deposits {
                return seen;
            }
        }
    };
    let ((), seen) = join(sending, watching).await;
    // Each frame is a later version of the summary, and a balance of deposits only grows.
    assert!(seen.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 <= w[1].1), "{seen:?}");
    let read = bank.view::<AccountSummary>(&id).await.unwrap();
    assert_eq!(seen.last(), Some(&(read.version, read.state.balance)));
    println!("{} frames for {} versions", seen.len(), read.version);
}
// ANCHOR_END: watch-summary

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn an_accounts_events_replay_across_archived_segments_then_follow() {
    let bank = bank();
    let id = opened(&bank, "replay").await;
    let deposits = knob("BANK_WATCH_DEPOSITS").unwrap_or(150);
    for _ in 0..deposits {
        deposit(&bank, &id, 1).await;
    }
    // Opened, the bonus, the deposits.
    let last = deposits + 2;

    let started = Instant::now();
    let mut watcher = bank.watch_events::<Account>(&id).await.unwrap();
    let (events, live, frames) = events_until(&mut watcher, |_, live| live.is_some()).await;
    println!("{} events in {frames} frames in {:?}", events.len(), started.elapsed());
    assert_contiguous(&events, 0);
    assert_eq!((events.len() as u64, live), (last, Some(last)));
    assert!(matches!(events[0].1, AccountEvent::Opened { .. }), "{:?}", events[0]);
    let deposited = events.iter().filter(|(_, e)| matches!(e, AccountEvent::Deposited { .. }));
    assert_eq!(deposited.count() as u64, deposits + 1);

    deposit(&bank, &id, 7).await;
    let (followed, _, _) = events_until(&mut watcher, |events, _| !events.is_empty()).await;
    assert_eq!(followed.len(), 1, "{followed:?}");
    assert_eq!(followed[0].0, last + 1);
    assert!(matches!(followed[0].1, AccountEvent::Deposited { amount: 7, .. }), "{followed:?}");
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn a_dropped_watch_resumes_from_its_cursor_without_a_gap() {
    let bank = bank();
    let id = opened(&bank, "resume").await;
    let account = Address::aggregate(Account::NAME, &id);
    for _ in 0..5 {
        deposit(&bank, &id, 1).await;
    }

    // Events: dropped once it has the account's first four, resumed from its cursor.
    let mut first = bank.watch_events::<Account>(&id).await.unwrap();
    let (events, _, _) = events_until(&mut first, |events, _| events.len() >= 4).await;
    assert_contiguous(&events, 0);
    let cursor = first.cursor();
    let Some(Cursor::Events(had)) = cursor else { panic!("{cursor:?}") };
    drop(first);
    for _ in 0..5 {
        deposit(&bank, &id, 1).await;
    }
    let mut again = bank.watch(&account, Mode::Events, cursor, None).await.unwrap();
    let total = 2 + 10;
    let (rest, live, _) = events_until(&mut again, |_, live| live == Some(total)).await;
    assert_contiguous(&rest, had);
    assert_eq!(rest.last().map(|(position, _)| *position), live);

    // State: a resumed watch starts past its cursor. The summary first applies the deposits.
    summary_reaches(&bank, &id, WELCOME_BONUS + 10).await;
    // ANCHOR: watch-resume
    let mut first = bank.watch_view::<AccountSummary>(&id).await.unwrap();
    let before = next_state::<Summary>(&mut first).await;
    // Keep the cursor, say in local storage, and drop the watch.
    let cursor = first.cursor();
    drop(first);
    deposit(&bank, &id, 3).await;
    // Watch again from the cursor: the first frame is the deposit's.
    let summary = Address::view(AccountSummary::NAME, &id);
    let mut again = bank.watch(&summary, Mode::State, cursor, None).await.unwrap();
    let after = next_state::<Summary>(&mut again).await;
    // ANCHOR_END: watch-resume
    assert!(after.version > before.version, "{before:?} then {after:?}");
    assert_eq!(after.state.balance, before.state.balance + 3, "{before:?} then {after:?}");
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn a_watch_resumes_past_its_maximum_age_without_a_gap() {
    let Some(max_age) = knob("BANK_WATCH_MAX_AGE_MS") else {
        println!("skipped: BANK_WATCH_MAX_AGE_MS is not set");
        return;
    };
    let bank = bank();
    let id = opened(&bank, "aged").await;
    let mut watcher = bank.watch_view::<AccountSummary>(&id).await.unwrap();
    let first = next_state::<Summary>(&mut watcher).await;
    // A deposit every 300 ms for two and a half maximum ages.
    let deposits = max_age * 5 / 2 / 300;
    let sending = async {
        for _ in 0..deposits {
            deposit(&bank, &id, 1).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    };
    let watching = async {
        let mut seen = vec![first.version];
        loop {
            let frame = next_state::<Summary>(&mut watcher).await;
            seen.push(frame.version);
            if frame.state.balance == WELCOME_BONUS + deposits {
                return seen;
            }
        }
    };
    let ((), seen) = join(sending, watching).await;
    assert!(seen.windows(2).all(|w| w[0] < w[1]), "{seen:?}");
    let closed = watcher.closed().map(|(code, reason)| (code, reason.to_string()));
    assert_eq!(closed, Some((4001, "reauthorize".to_string())));
    println!("{} frames over {deposits} deposits, resumed past {max_age} ms", seen.len());
}

/// Opens `n` accounts of a fresh owner (`{owner}.1` …), deposits `deposit` into each, and waits
/// for their owner's balance to show it all.
async fn accounts(bank: &Http, n: usize, deposit_each: u64) -> (String, Vec<String>) {
    let owner = fresh("wmv");
    let ids: Vec<String> = (1..=n).map(|i| format!("{owner}.{i}")).collect();
    for id in &ids {
        open(bank, id, &owner).await;
        deposit(bank, id, deposit_each).await;
    }
    let total = n as u64 * (deposit_each + WELCOME_BONUS);
    let deadline = Instant::now() + patience();
    while bank.view::<OwnerBalance>(&owner).await.unwrap().state.balance != total {
        assert!(Instant::now() < deadline, "{owner} never held {total}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    (owner, ids)
}

/// Sends a move until it is answered (a held instance or contention answer a retryable 503).
async fn move_money(bank: &Http, from: &str, to: &str, amount: u64) -> Sent<MoveMoney> {
    let command = MoveMoney { from: from.into(), to: to.into(), amount };
    let command_id = fresh("move");
    let deadline = Instant::now() + patience();
    loop {
        match bank.decide::<Move>(&command, &command_id).await {
            Ok(sent) => return sent,
            Err(error) if error.retryable() && Instant::now() < deadline => {
                let wait = error.defer().unwrap_or(1_000).min(1_000);
                tokio::time::sleep(Duration::from_millis(wait)).await;
            }
            Err(error) => panic!("move {from} → {to}: {error}"),
        }
    }
}

/// 24 moves among one owner's four accounts while their balance is watched: every frame shows
/// the whole balance, and moves the key by both of a move's events at once.
#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn an_owners_balance_watched_during_moves_is_whole_in_every_frame() {
    let bank = bank();
    let (owner, ids) = accounts(&bank, 4, 100).await;
    let total = 4 * (100 + WELCOME_BONUS);
    let mut watcher = bank.watch_view::<OwnerBalance>(&owner).await.unwrap();
    let start = next_state::<OwnerTotal>(&mut watcher).await;
    assert_eq!(start.state.balance, total);

    let moving = join_all((0..24).map(|i| {
        let (from, to) = (i % 4, (i + 1 + (i / 4) % 3) % 4);
        let (bank, from, to) = (&bank, &ids[from], &ids[to]);
        async move {
            let sent = move_money(bank, from, to, 1 + i as u64 % 5).await;
            assert!(matches!(sent, Sent::Accepted { .. }), "move {i}: {sent:?}");
        }
    }));
    let watching = async {
        let mut frames = 0;
        // Each move applies its two events at the key in one transaction.
        let last = start.version + 2 * 24;
        loop {
            let frame = next_state::<OwnerTotal>(&mut watcher).await;
            frames += 1;
            assert_eq!(frame.state.balance, total, "frame {frames}: {frame:?}");
            assert_eq!((frame.version - start.version) % 2, 0, "part of a move: {frame:?}");
            if frame.version == last {
                return frames;
            }
        }
    };
    let (_, frames) = join(moving, watching).await;
    println!("{frames} frames, each whole, while 24 moves ran");
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn two_hundred_watchers_of_one_key_each_see_a_deposit() {
    let bank = bank();
    let id = opened(&bank, "crowd").await;
    let started = Instant::now();
    let opening = (0..200).map(|_| bank.watch_view::<AccountSummary>(&id));
    let mut watchers: Vec<HttpWatcher> =
        join_all(opening).await.into_iter().map(|watcher| watcher.unwrap()).collect();
    let opened_in = started.elapsed();
    let firsts = join_all(watchers.iter_mut().map(next_state::<Summary>)).await;
    assert!(firsts.iter().all(|first| first.state.balance == WELCOME_BONUS));

    let started = Instant::now();
    deposit(&bank, &id, 5).await;
    let seen = join_all(watchers.iter_mut().map(|watcher| async move {
        loop {
            let frame = next_state::<Summary>(watcher).await;
            if frame.state.balance == WELCOME_BONUS + 5 {
                return frame.version;
            }
        }
    }))
    .await;
    println!(
        "200 watchers opened in {opened_in:?}; the deposit reached all in {:?}",
        started.elapsed()
    );
    assert!(seen.windows(2).all(|w| w[0] == w[1]), "{seen:?}");

    // At the deployment's cap, one more is refused with a retryable 503.
    if knob("BANK_WATCH_MAX_SOCKETS") == Some(200) {
        let refused = bank.watch_view::<AccountSummary>(&id).await.unwrap_err();
        assert_eq!((refused.status(), refused.retryable()), (503, true), "{refused}");
        assert_eq!(refused.defer(), Some(1_000), "{refused}");
    }
}

/// A summary watch and an events watch held while the stage is deployed again
/// (`BANK_WATCH_REDEPLOY`: the seconds to wait for it). Prints each close the watchers saw, in
/// order (1001 going away, 1006 dropped, 4001 aged out), and checks every deposit made meanwhile
/// reached both, without a gap.
#[tokio::test]
#[ignore = "needs the bank Worker running, and a deploy while it runs"]
async fn watches_resume_across_a_redeploy() {
    let Some(wait) = knob("BANK_WATCH_REDEPLOY") else {
        println!("skipped: BANK_WATCH_REDEPLOY is not set");
        return;
    };
    let bank = bank();
    let id = opened(&bank, "redeploy").await;
    let mut state = bank.watch_view::<AccountSummary>(&id).await.unwrap();
    let mut events = bank.watch_events::<Account>(&id).await.unwrap();
    let mut versions = vec![next_state::<Summary>(&mut state).await.version];
    let (mut seen, _, _) = events_until(&mut events, |events, _| events.len() >= 2).await;
    println!("watching {id}: deploy the stage again now (waiting up to {wait} s)");
    let deadline = Instant::now() + Duration::from_secs(wait);
    let (mut closes, mut deposits) = (Vec::new(), 0u64);
    // Done once each watcher has seen a close that is not its maximum age's.
    let redeployed = |closes: &[(String, u16, String)]| {
        ["state", "events"]
            .iter()
            .all(|label| closes.iter().any(|(seen, code, _)| seen == label && *code != 4001))
    };
    while Instant::now() < deadline && !redeployed(&closes) {
        deposit(&bank, &id, 1).await;
        deposits += 1;
        versions.push(next_state::<Summary>(&mut state).await.version);
        let through = 2 + deposits;
        let (more, _, _) = events_until(&mut events, |events, _| {
            events.last().is_some_and(|(position, _)| *position >= through)
        })
        .await;
        seen.extend(more);
        note(&mut closes, "state", state.closed());
        note(&mut closes, "events", events.closed());
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    println!("closes seen, in order: {closes:?}");
    if !redeployed(&closes) {
        // On Cloudflare a deploy restarts the objects and keeps their hibernated sockets.
        println!(
            "no close but a maximum age's in {wait} s, over {deposits} deposits: the sockets \
             outlived the deploy, or none happened (the tail's fresh lines tell which)"
        );
    }
    assert!(versions.windows(2).all(|w| w[0] < w[1]), "{versions:?}");
    assert_contiguous(&seen, 0);
    assert_eq!(seen.last().map(|(position, _)| *position), Some(2 + deposits));
}

/// Note a watcher's latest close, unless it is the one already noted for that watcher.
fn note(closes: &mut Vec<(String, u16, String)>, label: &str, closed: Option<(u16, &str)>) {
    let Some((code, reason)) = closed else { return };
    let close = (label.to_owned(), code, reason.to_owned());
    if closes.iter().rev().find(|(seen, _, _)| seen == label) != Some(&close) {
        closes.push(close);
    }
}
