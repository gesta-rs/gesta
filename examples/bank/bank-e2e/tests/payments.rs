//! Payments end to end, through `gesta_client::Http`. Ignored by default; run as `bank.rs`
//! says. The refund test waits out `PAYMENT_TIMEOUT` (20 s).
//!
//! Faults aimed at the payment timelines alone (`--var GESTA_FAULT_TARGETS:Bank.view:Payments/`
//! with `GESTA_FAULT_DELIVER` and `GESTA_FAULT_ACK`) are what
//! `many_payments_keep_every_timeline_in_causal_order` is for: the effects race their causes to
//! each timeline, and must still be listed after them.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bank_domain::{
    Account, Deposit, Open, PAYMENT_TIMEOUT, Pay, Payment, PaymentState, Payments, Phase,
    Rejection, WELCOME_BONUS,
};
use futures_util::future::join_all;
use gesta_client::{DomainExt, Http, Sent};
use gesta_core::Event;

// ANCHOR: http-client
fn bank() -> Http {
    let base = std::env::var("BANK_URL").unwrap_or_else(|_| "http://127.0.0.1:8788".into());
    let http = Http::new(base).timeout(Duration::from_secs(30));
    match std::env::var("BANK_ACCESS_KEY") {
        Ok(key) => http.bearer(key),
        Err(_) => http,
    }
}
// ANCHOR_END: http-client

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

async fn open(bank: &Http, id: &str) {
    let open = Open { owner: id.split('-').next().unwrap_or(id).into(), holder: None };
    let sent = bank.send::<Account, Open>(id, &open, fresh("open")).await.unwrap();
    assert!(matches!(sent, Sent::Accepted { .. }), "open {id}: {sent:?}");
}

async fn deposit(bank: &Http, id: &str, amount: u64) {
    let sent =
        bank.send::<Account, Deposit>(id, &Deposit { amount, note: None }, fresh("dep")).await;
    assert!(matches!(sent, Ok(Sent::Accepted { .. })), "deposit {id}: {sent:?}");
}

// ANCHOR: http-pay
/// Starts a payment; its id.
async fn pay(bank: &Http, from: &str, to: &str, amount: u64) -> String {
    let pay = Pay { to: to.into(), amount, memo: None };
    match bank.send::<Account, Pay>(from, &pay, fresh("pay")).await.unwrap() {
        Sent::Accepted { reply, .. } => reply.payment,
        other => panic!("pay from {from}: {other:?}"),
    }
}
// ANCHOR_END: http-pay

/// The payment's saga once `done` holds of it, waiting up to `patience`.
async fn saga_until(
    bank: &Http,
    payment: &str,
    patience: Duration,
    done: impl Fn(&PaymentState, bool) -> bool,
) -> PaymentState {
    let deadline = Instant::now() + patience;
    loop {
        let saga = bank.saga::<Payment>(payment).await.unwrap().state;
        if let Some(state) = &saga.state
            && done(state, saga.finished)
        {
            return state.clone();
        }
        assert!(Instant::now() < deadline, "payment {payment}: {saga:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn finished(bank: &Http, payment: &str, patience: Duration) -> PaymentState {
    saga_until(bank, payment, patience, |_, finished| finished).await
}

/// The payment's timeline (`kind@account`) once it lists `n` events.
async fn timeline(bank: &Http, payment: &str, n: usize) -> Vec<String> {
    let deadline = Instant::now() + patience();
    loop {
        let lines = bank.view::<Payments>(payment).await.unwrap().state;
        if lines.len() >= n {
            let mut stamps = lines.iter().map(|line| line.stamp);
            let first = stamps.next().unwrap_or(0);
            assert!(
                stamps.try_fold(first, |last, stamp| (stamp > last).then_some(stamp)).is_some(),
                "payment {payment}: stamps out of order in {lines:?}"
            );
            return lines
                .iter()
                .map(|line| format!("{}@{}", line.event.kind(), line.account))
                .collect();
        }
        assert!(Instant::now() < deadline, "payment {payment}: {lines:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Account `id`'s balance once it is `expected`.
async fn balance_becomes(bank: &Http, id: &str, expected: u64) {
    let deadline = Instant::now() + patience();
    loop {
        let balance = bank.state::<Account>(id).await.unwrap().state.balance;
        if balance == expected {
            return;
        }
        assert!(Instant::now() < deadline, "{id} has {balance}, not {expected}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn a_payment_moves_the_money_once() {
    let bank = bank();
    let (ann, bob) = (fresh("ann"), fresh("bob"));
    open(&bank, &ann).await;
    open(&bank, &bob).await;
    deposit(&bank, &ann, 100).await;
    let payment = pay(&bank, &ann, &bob, 30).await;

    let state = finished(&bank, &payment, patience()).await;
    assert_eq!((state.phase, state.credits), (Phase::Paid, 1), "{state:?}");
    let expected =
        [format!("PaymentRequested@{ann}"), format!("Debited@{ann}"), format!("Credited@{bob}")];
    assert_eq!(timeline(&bank, &payment, 3).await, expected);
    balance_becomes(&bank, &ann, WELCOME_BONUS + 70).await;
    balance_becomes(&bank, &bob, WELCOME_BONUS + 30).await;
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn a_payment_the_payer_cannot_afford_fails() {
    let bank = bank();
    let (ann, bob) = (fresh("ann"), fresh("bob"));
    open(&bank, &ann).await;
    open(&bank, &bob).await;
    let payment = pay(&bank, &ann, &bob, 1_000).await;

    let state = finished(&bank, &payment, patience()).await;
    assert_eq!(state.phase, Phase::Failed, "{state:?}");
    assert_eq!(timeline(&bank, &payment, 1).await, [format!("PaymentRequested@{ann}")]);
    // Refused at the front: nothing to pay.
    let sent = bank
        .send::<Account, Pay>(&ann, &Pay { to: bob, amount: 0, memo: None }, fresh("pay"))
        .await;
    assert!(matches!(sent, Ok(Sent::Rejected(Rejection::InvalidAmount))), "{sent:?}");
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn a_payee_opened_late_is_paid() {
    let bank = bank();
    let (ann, cy) = (fresh("ann"), fresh("cy"));
    open(&bank, &ann).await;
    deposit(&bank, &ann, 100).await;
    let payment = pay(&bank, &ann, &cy, 30).await;
    // The payee refuses (not open), and the payment waits to retry.
    saga_until(&bank, &payment, patience(), |state, _| state.phase == Phase::Waiting).await;
    open(&bank, &cy).await;

    let state = finished(&bank, &payment, patience()).await;
    assert_eq!(state.phase, Phase::Paid, "{state:?}");
    assert!(state.credits >= 2, "{state:?}");
    balance_becomes(&bank, &cy, WELCOME_BONUS + 30).await;
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn a_payee_never_opened_is_refunded_at_the_deadline() {
    let bank = bank();
    let (ann, zed) = (fresh("ann"), fresh("zed"));
    open(&bank, &ann).await;
    deposit(&bank, &ann, 100).await;
    let started = Instant::now();
    let payment = pay(&bank, &ann, &zed, 30).await;

    let wait = Duration::from_millis(PAYMENT_TIMEOUT) + patience();
    let state = finished(&bank, &payment, wait).await;
    let elapsed = started.elapsed();
    assert_eq!(state.phase, Phase::Refunded, "{state:?}");
    assert!(elapsed >= Duration::from_millis(PAYMENT_TIMEOUT), "refunded after {elapsed:?}");
    let expected =
        [format!("PaymentRequested@{ann}"), format!("Debited@{ann}"), format!("Refunded@{ann}")];
    assert_eq!(timeline(&bank, &payment, 3).await, expected);
    balance_becomes(&bank, &ann, WELCOME_BONUS + 100).await;
    println!("refunded after {elapsed:?}, {} credits", state.credits);
}

/// Payments in flight at once (`BANK_PAYMENTS`, default 12).
fn payments() -> usize {
    std::env::var("BANK_PAYMENTS").ok().and_then(|n| n.parse().ok()).unwrap_or(12)
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn many_payments_keep_every_timeline_in_causal_order() {
    let bank = bank();
    let n = payments();
    // A ring of accounts, each paying the next.
    let accounts: Vec<String> = (0..n).map(|_| fresh("ring")).collect();
    join_all(accounts.iter().map(|id| open(&bank, id))).await;
    join_all(accounts.iter().map(|id| deposit(&bank, id, 100))).await;
    let started = Instant::now();
    let pays = accounts.iter().enumerate().map(|(i, from)| {
        let to = &accounts[(i + 1) % n];
        pay(&bank, from, to, 1 + i as u64)
    });
    let ids = join_all(pays).await;

    for (i, payment) in ids.iter().enumerate() {
        let state = finished(&bank, payment, patience()).await;
        assert_eq!(state.phase, Phase::Paid, "{state:?}");
        let (from, to) = (&accounts[i], &accounts[(i + 1) % n]);
        let expected = [
            format!("PaymentRequested@{from}"),
            format!("Debited@{from}"),
            format!("Credited@{to}"),
        ];
        assert_eq!(timeline(&bank, payment, 3).await, expected, "payment {i}");
    }
    println!("{n} payments paid and listed in order in {:?}", started.elapsed());
}

/// Payments at once to payees that never open (`BANK_STRANDED`, default 40).
fn stranded() -> usize {
    std::env::var("BANK_STRANDED").ok().and_then(|n| n.parse().ok()).unwrap_or(40)
}

/// Every payment to a payee that never opens is refunded. Each saga's timers fire four times
/// (three retries, then the deadline), and each firing stages a command due at once. workerd
/// dropped about one such alarm in four until the host armed them 1 ms ahead.
#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn many_payments_to_payees_never_opened_are_all_refunded() {
    let bank = bank();
    let n = stranded();
    let payers: Vec<String> = (0..n).map(|_| fresh("ann")).collect();
    join_all(payers.iter().map(|id| open(&bank, id))).await;
    join_all(payers.iter().map(|id| deposit(&bank, id, 100))).await;
    let started = Instant::now();
    let bank = &bank;
    let pays = payers.iter().map(|from| {
        let to = fresh("zed");
        async move { pay(bank, from, &to, 30).await }
    });
    let ids = join_all(pays).await;

    let wait = Duration::from_millis(PAYMENT_TIMEOUT) + patience();
    let states = join_all(ids.iter().map(|payment| finished(bank, payment, wait))).await;
    for state in &states {
        assert_eq!(state.phase, Phase::Refunded, "{state:?}");
    }
    join_all(payers.iter().map(|id| balance_becomes(bank, id, WELCOME_BONUS + 100))).await;
    println!("{n} payments refunded in {:?}", started.elapsed());
}
