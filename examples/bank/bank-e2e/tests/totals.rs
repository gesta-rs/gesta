//! The whole bank's totals at one key, end to end: `bank_domain::BankTotals`, split into four
//! partitions and watched through two relays. Needs the bank's `totals` build, and nothing else
//! writing to the bank while it runs. Ignored by default:
//!
//! ```text
//! BANK_FEATURES=totals cargo run -p bank-infra -- dev --port 8788
//! BANK_URL=http://127.0.0.1:8788 \
//!   cargo test -p bank-e2e --features totals --test totals -- --ignored --nocapture
//! ```
//!
//! `BANK_TOTALS_ACCOUNTS` (default 40) accounts feed the key, and `BANK_TOTALS_WATCHERS` (default
//! 400) watch it. `BANK_PATIENCE_SECS` (default 60) bounds the waits.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bank_domain::{Account, BankTotal, BankTotals, Deposit, Open, WELCOME_BONUS};
use futures_util::{StreamExt, stream};
use gesta_client::{DomainExt, Frame, Http, HttpWatcher, Mode, Sent, Watch, Watcher};
use gesta_core::{Address, View};

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
}

fn bank() -> Http {
    let base: String = env("BANK_URL", "http://127.0.0.1:8788".to_string());
    let http = Http::new(base.trim_end_matches('/')).timeout(Duration::from_secs(60));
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

fn patience() -> Duration {
    Duration::from_secs(env("BANK_PATIENCE_SECS", 60))
}

async fn total(bank: &Http) -> BankTotal {
    bank.view::<BankTotals>("bank").await.unwrap().state
}

async fn deposit(bank: &Http, id: &str, amount: u64) {
    let deposit = Deposit { amount, note: None };
    let sent = bank.send::<Account, Deposit>(id, &deposit, fresh("dep")).await;
    assert!(matches!(sent, Ok(Sent::Accepted { .. })), "deposit to {id}: {sent:?}");
}

/// Reads frames until one shows `held`, and answers when it came.
async fn sees(watcher: &mut HttpWatcher, held: u64) -> Instant {
    let deadline = Instant::now() + patience();
    loop {
        let wait = deadline.saturating_duration_since(Instant::now());
        let frame = tokio::time::timeout(wait, watcher.next()).await;
        let frame = frame.unwrap_or_else(|_| panic!("a watcher was never shown {held}"));
        let Some(Ok(Frame::State { state, .. })) = &frame else { panic!("{frame:?}") };
        if state["held"] == held {
            return Instant::now();
        }
        assert!(state["held"].as_u64() < Some(held), "{state} is past {held}");
    }
}

// ANCHOR: totals-e2e
#[tokio::test(flavor = "current_thread")]
#[ignore = "needs the bank's totals build; see the module docs"]
async fn every_watcher_of_the_banks_total_is_shown_every_accounts_deposit() {
    let bank = bank();
    let (accounts, watchers): (u64, usize) =
        (env("BANK_TOTALS_ACCOUNTS", 40), env("BANK_TOTALS_WATCHERS", 400));
    let before = total(&bank).await;

    let ids: Vec<String> = (0..accounts).map(|i| format!("{}.{i}", fresh("tot"))).collect();
    let feed = async |id: &String| {
        let open = Open { owner: id.clone(), holder: None };
        let sent = bank.send::<Account, Open>(id, &open, fresh("open")).await;
        assert!(matches!(sent, Ok(Sent::Accepted { .. })), "open {id}: {sent:?}");
        deposit(&bank, id, 1).await;
    };
    stream::iter(&ids).for_each_concurrent(16, feed).await;
    let held = before.held + accounts * (WELCOME_BONUS + 1);
    let expected = BankTotal { accounts: before.accounts + accounts, held };
    let deadline = Instant::now() + patience();
    while total(&bank).await != expected {
        assert!(Instant::now() < deadline, "{:?}, not {expected:?}", total(&bank).await);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let address = Address::view(BankTotals::NAME, "bank");
    let started = Instant::now();
    let mut watching: Vec<HttpWatcher> = stream::iter(0..watchers)
        .map(|_| async { bank.watch(&address, Mode::State, None, None).await.unwrap() })
        .buffer_unordered(64)
        .collect()
        .await;
    println!("{watchers} watchers open after {:?}", started.elapsed());
    let status = bank.hot_status(&address).await.unwrap();
    println!("{status:?}");
    assert_eq!(status.relays.len(), 2, "{status:?}");

    // One deposit reaches them all, by way of a partition, the key and a relay.
    let sent = Instant::now();
    let (_, seen) = futures_util::future::join(
        deposit(&bank, &ids[0], 1_000),
        futures_util::future::join_all(watching.iter_mut().map(|w| sees(w, held + 1_000))),
    )
    .await;
    let mut waits: Vec<Duration> = seen.into_iter().map(|at| at - sent).collect();
    waits.sort_unstable();
    println!("a deposit reached {watchers} watchers: {:?} to {:?}", waits.first(), waits.last());
}
// ANCHOR_END: totals-e2e
