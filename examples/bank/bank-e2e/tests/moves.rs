//! Moves end to end, through `gesta_client::Http`. Ignored by default; run as `bank.rs` says.
//!
//! A move records on both accounts in one decision (`Move`), so an owner's balance
//! (`OwnerBalance`), read while moves among their accounts run, always equals what they hold. A
//! payment between the same accounts takes several commits, and a read between them shows the
//! money in flight.

use std::{
    cell::Cell,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bank_domain::{
    Account, Deposit, Move, MoveMoney, Moved, Open, OwnerBalance, OwnerTotal, Pay, Rejection,
    WELCOME_BONUS,
};
use futures_util::future::{join, join_all};
use gesta_client::{DomainError, DomainExt, Http, Sent, WatchExt, WatcherExt};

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

/// Opens `n` accounts of a fresh owner (`{owner}.1` …), deposits `deposit` into each, and waits
/// for every welcome bonus: the owner and their account ids.
async fn accounts(bank: &Http, n: usize, deposit: u64) -> (String, Vec<String>) {
    let owner = fresh("mv");
    let ids: Vec<String> = (1..=n).map(|i| format!("{owner}.{i}")).collect();
    for id in &ids {
        let open = Open { owner: owner.clone(), holder: None };
        let sent = bank.send::<Account, Open>(id, &open, fresh("open")).await.unwrap();
        assert!(matches!(sent, Sent::Accepted { .. }), "open {id}: {sent:?}");
        if deposit > 0 {
            let deposit = Deposit { amount: deposit, note: None };
            let sent = bank.send::<Account, Deposit>(id, &deposit, fresh("dep")).await;
            assert!(matches!(sent, Ok(Sent::Accepted { .. })), "deposit {id}: {sent:?}");
        }
    }
    for id in &ids {
        balance_becomes(bank, id, deposit + WELCOME_BONUS).await;
    }
    owner_balance_becomes(bank, &owner, n as u64 * (deposit + WELCOME_BONUS)).await;
    (owner, ids)
}

/// Account `id`'s balance, read again after a retryable error.
async fn balance(bank: &Http, id: &str) -> u64 {
    let deadline = Instant::now() + patience();
    loop {
        match bank.state::<Account>(id).await {
            Ok(account) => return account.state.balance,
            Err(error) if error.retryable() && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("read {id}: {error}"),
        }
    }
}

async fn balance_becomes(bank: &Http, id: &str, expected: u64) {
    let deadline = Instant::now() + patience();
    loop {
        let balance = balance(bank, id).await;
        if balance == expected {
            return;
        }
        assert!(Instant::now() < deadline, "{id} has {balance}, not {expected}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn owner_balance(bank: &Http, owner: &str) -> u64 {
    bank.view::<OwnerBalance>(owner).await.unwrap().state.balance
}

async fn owner_balance_becomes(bank: &Http, owner: &str, expected: u64) {
    let deadline = Instant::now() + patience();
    loop {
        let balance = owner_balance(bank, owner).await;
        if balance == expected {
            return;
        }
        assert!(Instant::now() < deadline, "{owner} holds {balance}, not {expected}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

// ANCHOR: http-move
/// Sends a move until it is answered. A held instance, an attempt still pending or contention
/// answer a retryable 503: the same command id is sent again after the answer's `Retry-After`.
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
// ANCHOR_END: http-move

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn a_move_records_on_both_accounts_at_once() {
    let bank = bank();
    let (_, ids) = accounts(&bank, 2, 100).await;
    let (from, to) = (&ids[0], &ids[1]);

    let sent = move_money(&bank, from, to, 30).await;
    let Sent::Accepted { reply, receipt } = sent else { panic!("move: {sent:?}") };
    assert_eq!(reply, Moved { from: 80, to: 140 });
    let parts: Vec<_> = receipt.parts.iter().map(|part| part.stream.id.as_str()).collect();
    assert_eq!(parts, [from.as_str(), to.as_str()]);

    // The primary recorded its part before answering. `to` records its own once the outcome
    // reaches it; until then a read answers its last commit.
    balance_becomes(&bank, from, 80).await;
    balance_becomes(&bank, to, 140).await;
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn a_move_is_refused_whole() {
    let bank = bank();
    let (_, ids) = accounts(&bank, 2, 0).await;
    let (from, to) = (&ids[0], &ids[1]);

    let sent = move_money(&bank, from, to, WELCOME_BONUS + 1).await;
    let requested = WELCOME_BONUS + 1;
    assert!(
        matches!(&sent, Sent::Rejected(Rejection::InsufficientFunds { balance, requested: r })
            if *balance == WELCOME_BONUS && *r == requested),
        "{sent:?}"
    );
    let sent = move_money(&bank, from, &fresh("nobody"), 1).await;
    assert!(matches!(sent, Sent::Rejected(Rejection::NotOpen)), "{sent:?}");

    for id in [from, to] {
        let account = bank.state::<Account>(id).await.unwrap();
        assert_eq!((account.version, account.state.balance), (2, WELCOME_BONUS), "{id}");
    }
}

// ANCHOR: e2e-owner-balance
/// Move `i` of [`an_owners_balance_reads_whole_while_moves_among_their_accounts_run`]: from
/// account, to account, amount.
fn nth_move(i: usize) -> (usize, usize, u64) {
    (i % 4, (i + 1 + (i / 4) % 3) % 4, 1 + i as u64 % 5)
}

/// Moves among one owner's four accounts, run concurrently, while the owner's balance is read
/// throughout: every read equals what the owner holds.
#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn an_owners_balance_reads_whole_while_moves_among_their_accounts_run() {
    let bank = bank();
    let (owner, ids) = accounts(&bank, 4, 100).await;
    let total = 4 * (100 + WELCOME_BONUS);

    let started = Instant::now();
    let done = Cell::new(false);
    let moves = (0..24).map(|i| {
        let (from, to, amount) = nth_move(i);
        let bank = &bank;
        let (from, to) = (&ids[from], &ids[to]);
        async move {
            let sent = move_money(bank, from, to, amount).await;
            assert!(matches!(sent, Sent::Accepted { .. }), "move {i}: {sent:?}");
        }
    });
    let reads = async {
        let mut reads = 0;
        while !done.get() {
            assert_eq!(owner_balance(&bank, &owner).await, total, "after {reads} reads");
            reads += 1;
        }
        reads
    };
    let ((), reads) = join(
        async {
            join_all(moves).await;
            done.set(true);
        },
        reads,
    )
    .await;

    assert!(reads > 1, "{reads} reads");
    println!("{reads} reads while 24 moves ran, in {:.1?}", started.elapsed());
    // Each account records its part once the outcome reaches it: wait for every last one.
    let mut expected = [100 + WELCOME_BONUS; 4];
    for (from, to, amount) in (0..24).map(nth_move) {
        expected[from] -= amount;
        expected[to] += amount;
    }
    for (id, expected) in ids.iter().zip(expected) {
        balance_becomes(&bank, id, expected).await;
    }
    assert_eq!(owner_balance(&bank, &owner).await, total);
}
// ANCHOR_END: e2e-owner-balance

/// Payments between one owner's two accounts, while the owner's balance is read throughout: a
/// payment debits, then credits. Watch the intermediate state even when both commits fit
/// between consecutive HTTP reads. No read or frame may show more than the
/// owner holds: the credit is applied after the debit that caused it.
#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn an_owners_balance_shows_a_payment_between_their_accounts_in_flight() {
    let bank = bank();
    let (owner, ids) = accounts(&bank, 2, 100).await;
    let total = 2 * (100 + WELCOME_BONUS);

    let mut watch = bank.watch_view::<OwnerBalance>(&owner).await.unwrap();
    let mut next = async || {
        tokio::time::timeout(patience(), watch.next_state::<OwnerTotal>())
            .await
            .expect("no owner balance update")
            .unwrap()
            .unwrap()
            .state
            .balance
    };
    assert_eq!(next().await, total);
    let done = Cell::new(false);
    let pay = async {
        let pay = Pay { to: ids[1].clone(), amount: 1, memo: None };
        let sent = bank.send::<Account, Pay>(&ids[0], &pay, fresh("pay")).await.unwrap();
        assert!(matches!(sent, Sent::Accepted { .. }), "{sent:?}");
        balance_becomes(&bank, &ids[1], 101 + WELCOME_BONUS).await;
        done.set(true);
    };
    let reads = async {
        while !done.get() {
            let balance = owner_balance(&bank, &owner).await;
            assert!(balance <= total, "{owner} holds {balance}, more than {total}");
        }
    };
    join(pay, reads).await;
    let first = next().await;
    // PaymentRequested advances the version without changing the balance.
    assert_eq!(if first == total { next().await } else { first }, total - 1);
    assert_eq!(next().await, total);
    owner_balance_becomes(&bank, &owner, total).await;
}
