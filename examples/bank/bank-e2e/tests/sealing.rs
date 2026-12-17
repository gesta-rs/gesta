//! Personal data end to end: holders sealed under their owner, memos under the payer, forgetting
//! and erasing. Ignored by default; run as `bank.rs` says.
//!
//! Every name and memo starts with [`MARKER`], so a scan of the Worker's local state after a run
//! (`grep -r plaintext-marker .gesta/dev/`) finds none of them stored in the clear.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bank_domain::{
    Account, AccountSummary, Deposit, Erase, Open, Pay, Payments, Rejection, WELCOME_BONUS,
};
use gesta_client::{Domain, DomainError, DomainExt, Http, Sent};
use gesta_core::{Address, Sealed};
use serde_json::Value;

/// What every sealed value in this suite starts with.
const MARKER: &str = "plaintext-marker";

fn base() -> String {
    let base = std::env::var("BANK_URL").unwrap_or_else(|_| "http://127.0.0.1:8788".into());
    base.trim_end_matches('/').to_string()
}

fn bank() -> Http {
    let http = Http::new(base()).timeout(Duration::from_secs(30));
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
    let secs = std::env::var("BANK_PATIENCE_SECS").ok().and_then(|s| s.parse().ok());
    Duration::from_secs(secs.unwrap_or(20))
}

/// `GET path` on the bank's own routes, with the access key when one is set.
fn get(path: &str) -> (u16, Value) {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(30)))
        .build()
        .into();
    let mut request = agent.get(format!("{}{path}", base()));
    if let Ok(key) = std::env::var("BANK_ACCESS_KEY") {
        request = request.header("authorization", format!("Bearer {key}"));
    }
    let response = request.call().unwrap();
    let status = response.status().as_u16();
    let text = response.into_body().read_to_string().unwrap();
    (status, serde_json::from_str(&text).unwrap_or(Value::String(text)))
}

/// `GET path` until `done` holds of its answer, waiting up to `patience`.
fn get_until(path: &str, done: impl Fn(u16, &Value) -> bool) -> Value {
    let deadline = Instant::now() + patience();
    loop {
        let (status, body) = get(path);
        if done(status, &body) {
            return body;
        }
        assert!(Instant::now() < deadline, "{path}: {status} {body}");
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn holder(owner: &str, name: &str) -> Option<Sealed<String>> {
    Some(Sealed::to(format!("owner:{owner}"), name.to_string()))
}

async fn open(bank: &Http, id: &str, owner: &str, name: &str) {
    let open = Open { owner: owner.into(), holder: holder(owner, name) };
    let sent = bank.send::<Account, Open>(id, &open, fresh("open")).await.unwrap();
    assert!(matches!(sent, Sent::Accepted { .. }), "open {id}: {sent:?}");
}

/// Pays 3 from `from`, once its welcome bonus has arrived. The bonus is its only money, and a
/// policy deposits it after `Open`: paid sooner, the saga's debit can reach the payer first and
/// be refused, and the payment fails.
async fn pay(bank: &Http, from: &str, to: &str, memo: &str) -> String {
    let deadline = Instant::now() + patience();
    while bank.view::<AccountSummary>(from).await.unwrap().state.balance < WELCOME_BONUS {
        assert!(Instant::now() < deadline, "{from}'s welcome bonus never arrived");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let pay = Pay { to: to.into(), amount: 3, memo: Some(Sealed::own(memo.to_string())) };
    match bank.send::<Account, Pay>(from, &pay, fresh("pay")).await.unwrap() {
        Sent::Accepted { reply, .. } => reply.payment,
        other => panic!("pay from {from}: {other:?}"),
    }
}

/// The payment's timeline, revealed, once it lists `lines` events.
async fn revealed_timeline(bank: &Http, payment: &str, lines: usize) -> Value {
    let address = Address::view(<Payments as gesta_core::View>::NAME, payment);
    let deadline = Instant::now() + patience();
    loop {
        let snapshot = bank.read_revealed(&address).await.unwrap();
        if snapshot.state.as_array().is_some_and(|a| a.len() >= lines) {
            return snapshot.state;
        }
        assert!(Instant::now() < deadline, "timeline {payment}: {}", snapshot.state);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn memos(timeline: &Value) -> Vec<Value> {
    let lines = timeline.as_array().cloned().unwrap_or_default();
    lines.iter().filter_map(|line| line["event"].get("memo").cloned()).collect()
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn a_holder_is_sealed_in_the_ledger_and_revealed_on_request() {
    let bank = bank();
    let (owner, id) = (fresh("o"), fresh("acct"));
    let name = format!("{MARKER} holder {id}");
    open(&bank, &id, &owner, &name).await;

    // The ledger's copy is the box, under the owner's subject.
    let rows = get_until(&format!("/accounts?id={id}"), |status, body| {
        status == 200 && body[0]["holder"].is_string()
    });
    let stored = rows[0]["holder"].as_str().unwrap();
    assert!(stored.contains(&format!(r#""to":"s:owner:{owner}""#)), "{stored}");
    assert!(stored.contains(r#""box":"v1."#) && !stored.contains(MARKER), "{stored}");

    let (status, body) = get(&format!("/accounts/{id}/holder"));
    assert_eq!((status, body), (200, serde_json::json!({ "holder": name })));
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn forgetting_an_owner_shreds_every_holder_they_own_and_refuses_new_ones() {
    let bank = bank();
    let owner = fresh("o");
    let (first, second) = (fresh("acct"), fresh("acct"));
    open(&bank, &first, &owner, &format!("{MARKER} first")).await;
    open(&bank, &second, &owner, &format!("{MARKER} second")).await;
    for id in [&first, &second] {
        get_until(&format!("/accounts/{id}/holder"), |status, _| status == 200);
    }

    // ANCHOR: http-forget
    bank.forget(&format!("owner:{owner}")).await.unwrap();
    // ANCHOR_END: http-forget
    for id in [&first, &second] {
        let (status, body) = get(&format!("/accounts/{id}/holder"));
        assert_eq!((status, body), (200, serde_json::json!({ "forgotten": true })));
    }
    // Sealing under a forgotten subject is refused: nothing new can be written under it.
    let open = Open { owner: owner.clone(), holder: holder(&owner, &format!("{MARKER} third")) };
    let error = bank.send::<Account, Open>(&fresh("acct"), &open, fresh("open")).await.unwrap_err();
    assert_eq!(error.status(), 410, "{error}");
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn a_memo_reaches_the_payee_sealed_and_reads_revealed_in_the_timeline() {
    let bank = bank();
    let (payer, payee) = (fresh("acct"), fresh("acct"));
    open(&bank, &payer, &fresh("o"), &format!("{MARKER} payer")).await;
    open(&bank, &payee, &fresh("o"), &format!("{MARKER} payee")).await;
    let memo = format!("{MARKER} memo {payer}");
    let payment = pay(&bank, &payer, &payee, &memo).await;

    // Requested, debited, credited: the payer's request and the payee's credit carry the memo.
    let timeline = revealed_timeline(&bank, &payment, 3).await;
    assert_eq!(memos(&timeline), [Value::from(memo.as_str()), Value::from(memo.as_str())]);
    // Without `reveal`, the view holds boxes.
    let address = Address::view(<Payments as gesta_core::View>::NAME, &payment);
    let stored = bank.read(&address).await.unwrap().state.to_string();
    assert!(stored.contains(r#""box":"v1."#) && !stored.contains(MARKER), "{stored}");
}

#[tokio::test]
#[ignore = "needs the bank Worker running"]
async fn erasing_an_account_forgets_its_memos_and_closes_it() {
    let bank = bank();
    let (payer, payee) = (fresh("acct"), fresh("acct"));
    open(&bank, &payer, &fresh("o"), &format!("{MARKER} payer")).await;
    open(&bank, &payee, &fresh("o"), &format!("{MARKER} payee")).await;
    let payment = pay(&bank, &payer, &payee, &format!("{MARKER} memo {payer}")).await;
    revealed_timeline(&bank, &payment, 3).await;

    let sent = bank.send::<Account, Erase>(&payer, &Erase {}, fresh("erase")).await.unwrap();
    assert!(matches!(sent, Sent::Accepted { .. }), "erase {payer}: {sent:?}");
    // Both copies, the payer's and the one the payee holds, are gone.
    let timeline = revealed_timeline(&bank, &payment, 3).await;
    let forgotten = memos(&timeline);
    assert_eq!(forgotten.len(), 2, "{timeline}");
    assert!(forgotten.iter().all(|m| m["$gesta:sealed"]["forgotten"] == true), "{timeline}");
    let refused = bank
        .send::<Account, Deposit>(&payer, &Deposit { amount: 1, note: None }, fresh("dep"))
        .await;
    assert!(
        matches!(refused, Ok(Sent::Rejected(ref rejection)) if *rejection == Rejection::Erased),
        "{refused:?}"
    );
}
