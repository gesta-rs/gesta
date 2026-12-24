//! Payments: the `Payment` saga's stories, with time travel for its retries and deadline.

use bank_domain::{
    Account, AccountEvent::*, Credit, Debit, LEDGER, MIGRATIONS, Open, PAYMENT_RETRY,
    PAYMENT_TIMEOUT, Pay, Paying, PaymentState, Payments, Phase, Rejection, WELCOME_BONUS, model,
};
use gesta_core::{Address, ObjectKind, SendMeta, derive_id};
use gesta_host::{CommandRequest, CommandResponse};
use gesta_memory::{Faults, Limits, Memory, Story};

fn bank() -> Story {
    Story::new(model()).with_database(LEDGER, MIGRATIONS)
}

/// The id of the payment that `Pay` sent with `command_id` starts.
fn payment_of(command_id: &str) -> String {
    derive_id(&[command_id, "payment"])
}

/// The payment's saga, and whether it finished.
fn saga(memory: &Memory, payment: &str) -> (PaymentState, bool) {
    let address = Address::new(ObjectKind::Saga, "Payment", payment);
    let snapshot = memory.read(&address).unwrap();
    (serde_json::from_value(snapshot.state).unwrap(), snapshot.finished)
}

/// The kinds of the events on the payment's timeline, in order.
fn timeline(memory: &Memory, payment: &str) -> Vec<String> {
    let snapshot = memory.read(&Address::view("Payments", payment)).unwrap();
    let lines: <Payments as gesta_core::View>::State =
        serde_json::from_value(snapshot.state).unwrap();
    lines.iter().map(|line| format!("{}@{}", kind(&line.event), line.account)).collect()
}

fn kind(event: &bank_domain::AccountEvent) -> &'static str {
    use gesta_core::Event;
    event.kind()
}

// ANCHOR: payment-story
#[test]
fn a_payment_debits_the_payer_and_credits_the_payee() {
    let payment = payment_of("pay-1");
    let then = bank()
        .given::<Account>(
            "ann.1",
            [Opened { owner: "ann".into(), holder: None }, Deposited { amount: 100, note: None }],
        )
        .given::<Account>("bob.1", [Opened { owner: "bob".into(), holder: None }])
        .when_as::<Account, Pay>(
            "pay-1",
            "ann.1",
            Pay { to: "bob.1".into(), amount: 30, memo: None },
        )
        .then_reply(Paying { payment: payment.clone() })
        .then_events::<Account>(
            "ann.1",
            [
                PaymentRequested {
                    payment: payment.clone(),
                    to: "bob.1".into(),
                    amount: 30,
                    memo: None,
                },
                Debited { payment: payment.clone(), amount: 30 },
            ],
        )
        .then_events::<Account>(
            "bob.1",
            [Credited { payment: payment.clone(), from: "ann.1".into(), amount: 30, memo: None }],
        );
    let (state, finished) = saga(then.memory(), &payment);
    assert_eq!((state.phase, state.credits, finished), (Phase::Paid, 1, true));
    assert_eq!(
        timeline(then.memory(), &payment),
        ["PaymentRequested@ann.1", "Debited@ann.1", "Credited@bob.1"]
    );
}
// ANCHOR_END: payment-story

#[test]
fn a_payment_the_payer_cannot_afford_fails() {
    let payment = payment_of("pay-1");
    let then = bank()
        .given::<Account>(
            "ann.1",
            [Opened { owner: "ann".into(), holder: None }, Deposited { amount: 100, note: None }],
        )
        .given::<Account>("bob.1", [Opened { owner: "bob".into(), holder: None }])
        .when_as::<Account, Pay>(
            "pay-1",
            "ann.1",
            Pay { to: "bob.1".into(), amount: 500, memo: None },
        )
        .then_reply(Paying { payment: payment.clone() })
        .then_events::<Account>(
            "ann.1",
            [PaymentRequested {
                payment: payment.clone(),
                to: "bob.1".into(),
                amount: 500,
                memo: None,
            }],
        )
        .then_rejected_by::<Account, Debit>(
            "ann.1",
            Rejection::InsufficientFunds { balance: 100, requested: 500 },
        );
    let (state, finished) = saga(then.memory(), &payment);
    assert_eq!((state.phase, finished), (Phase::Failed, true));
    // The deadline was cancelled: nothing happens when its time comes.
    then.wait(PAYMENT_TIMEOUT);
}

#[test]
fn a_payment_to_nowhere_is_refused_before_it_starts() {
    bank()
        .given::<Account>("ann.1", [Opened { owner: "ann".into(), holder: None }])
        .when::<Account, Pay>("ann.1", Pay { to: "bob.1".into(), amount: 0, memo: None })
        .then_rejected(Rejection::InvalidAmount)
        .when::<Account, Pay>("cy.1", Pay { to: "bob.1".into(), amount: 5, memo: None })
        .then_rejected(Rejection::NotOpen);
}

// ANCHOR: payee-opened-late
#[test]
fn a_payee_opened_late_is_paid_on_a_retry() {
    let payment = payment_of("pay-1");
    let credited =
        Credited { payment: payment.clone(), from: "ann.1".into(), amount: 30, memo: None };
    let then = bank()
        .given::<Account>(
            "ann.1",
            [Opened { owner: "ann".into(), holder: None }, Deposited { amount: 100, note: None }],
        )
        .when_as::<Account, Pay>(
            "pay-1",
            "ann.1",
            Pay { to: "cy.1".into(), amount: 30, memo: None },
        )
        .then_reply(Paying { payment: payment.clone() })
        .then_events::<Account>(
            "ann.1",
            [
                PaymentRequested {
                    payment: payment.clone(),
                    to: "cy.1".into(),
                    amount: 30,
                    memo: None,
                },
                Debited { payment: payment.clone(), amount: 30 },
            ],
        )
        .then_rejected_by::<Account, Credit>("cy.1", Rejection::NotOpen)
        .when::<Account, Open>("cy.1", Open { owner: "cy".into(), holder: None })
        .then_reply(())
        .then_events::<Account>(
            "cy.1",
            [
                Opened { owner: "cy".into(), holder: None },
                Deposited { amount: WELCOME_BONUS, note: None },
            ],
        )
        // The retry is due: the credit goes through.
        .wait(PAYMENT_RETRY)
        .then_events::<Account>("cy.1", [credited]);
    let (state, finished) = saga(then.memory(), &payment);
    assert_eq!((state.phase, state.credits, finished), (Phase::Paid, 2, true));
}
// ANCHOR_END: payee-opened-late

// ANCHOR: payee-never-opened
#[test]
fn a_payee_never_opened_is_refunded_at_the_deadline() {
    let payment = payment_of("pay-1");
    let mut then = bank()
        .given::<Account>(
            "ann.1",
            [Opened { owner: "ann".into(), holder: None }, Deposited { amount: 100, note: None }],
        )
        .when_as::<Account, Pay>(
            "pay-1",
            "ann.1",
            Pay { to: "zed.1".into(), amount: 30, memo: None },
        )
        .then_reply(Paying { payment: payment.clone() })
        .then_events::<Account>(
            "ann.1",
            [
                PaymentRequested {
                    payment: payment.clone(),
                    to: "zed.1".into(),
                    amount: 30,
                    memo: None,
                },
                Debited { payment: payment.clone(), amount: 30 },
            ],
        )
        .then_rejected_by::<Account, Credit>("zed.1", Rejection::NotOpen);
    // A retry every PAYMENT_RETRY, each refused, until the deadline.
    let mut waited = 0;
    while waited + PAYMENT_RETRY < PAYMENT_TIMEOUT {
        then = then
            .wait(PAYMENT_RETRY)
            .then_rejected_by::<Account, Credit>("zed.1", Rejection::NotOpen);
        waited += PAYMENT_RETRY;
    }
    let then = then
        .wait(PAYMENT_TIMEOUT - waited)
        .then_events::<Account>("ann.1", [Refunded { payment: payment.clone(), amount: 30 }]);
    let (state, finished) = saga(then.memory(), &payment);
    assert_eq!((state.phase, state.credits, finished), (Phase::Refunded, 4, true));
    assert_eq!(
        timeline(then.memory(), &payment),
        ["PaymentRequested@ann.1", "Debited@ann.1", "Refunded@ann.1"]
    );
    // The cancelled retry never fires.
    then.wait(PAYMENT_RETRY);
}
// ANCHOR_END: payee-never-opened

#[test]
fn a_credit_in_flight_at_the_deadline_is_refunded_when_it_is_refused() {
    // The deadline passes while a credit is on its way: it only marks the payment expired, and
    // the credit's refusal, when it comes, refunds.
    let memory = Memory::new(model());
    memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
    memory.set_limits(Limits { max_attempts: 1_000, ..Limits::default() }).unwrap();
    let ann = Address::aggregate("Account", "ann.1");
    send(&memory, &ann, "open", &Open { owner: "ann".into(), holder: None });
    memory.settle().unwrap();
    // Every delivery to zed.1 fails until the deadline has passed.
    memory.set_fault_targets(["Bank.agg:Account/zed.1"]);
    memory.set_faults(Faults { fail_delivery: 1.0, lose_ack: 0.0, seed: 1, ..Faults::default() });
    send(&memory, &ann, "pay-1", &Pay { to: "zed.1".into(), amount: 5, memo: None });
    memory.settle_for(1_000).unwrap();
    // Settling never jumps to a timer: time travel does.
    memory.advance(PAYMENT_TIMEOUT);
    memory.settle_for(1_000).unwrap();
    let payment = payment_of("pay-1");
    let (state, finished) = saga(&memory, &payment);
    assert_eq!((state.phase, state.expired, finished), (Phase::Crediting, true, false));

    memory.set_faults(Faults::default());
    memory.settle().unwrap();
    let (state, finished) = saga(&memory, &payment);
    assert_eq!((state.phase, state.credits, finished), (Phase::Refunded, 1, true));
    let balance = memory.read(&ann).unwrap().state["balance"].as_u64();
    assert_eq!(balance, Some(WELCOME_BONUS), "the money came back");
}

fn send<C: gesta_core::Command>(memory: &Memory, target: &Address, id: &str, command: &C) {
    let meta = SendMeta { command_id: id.into(), ..SendMeta::default() };
    let payload = serde_json::to_value(command).unwrap();
    let request = CommandRequest { command: C::NAME.into(), payload, meta };
    let response = memory.send(target, &request).unwrap();
    assert!(matches!(response, CommandResponse::Accepted { .. }), "{response:?}");
}

/// The marks a message carries, wherever they sit in it.
fn marks(message: &serde_json::Value) -> usize {
    match message {
        serde_json::Value::Object(fields) => fields
            .iter()
            .map(|(key, value)| match (key.as_str(), value) {
                ("marks", serde_json::Value::Array(marks)) => marks.len(),
                _ => marks(value),
            })
            .sum(),
        serde_json::Value::Array(items) => items.iter().map(marks).sum(),
        _ => 0,
    }
}

/// Runs a payment with every delivery to `held` dead-lettered at once; the messages that were
/// held at `sender`, as (target, marks, bytes). Not the `skipped` notices that follow them.
fn held(held: &str, sender: &Address) -> Vec<(String, usize, usize)> {
    let memory = Memory::new(model());
    memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
    let (ann, bob) =
        (Address::aggregate("Account", "ann.1"), Address::aggregate("Account", "bob.1"));
    send(&memory, &ann, "open-ann", &Open { owner: "ann".into(), holder: None });
    send(&memory, &bob, "open-bob", &Open { owner: "bob".into(), holder: None });
    memory.settle().unwrap();
    memory.set_limits(Limits { max_attempts: 1, ..Limits::default() }).unwrap();
    memory.set_fault_targets([held]);
    memory.set_faults(Faults { fail_delivery: 1.0, lose_ack: 0.0, seed: 1, ..Faults::default() });
    send(&memory, &ann, "pay-1", &Pay { to: "bob.1".into(), amount: 5, memo: None });
    memory.settle().unwrap();
    let letters = memory.dead_letters(sender).unwrap();
    letters
        .iter()
        .filter(|letter| letter.target.starts_with(held) && letter.message["type"] != "skipped")
        .map(|letter| {
            (letter.target.clone(), marks(&letter.message), letter.message.to_string().len())
        })
        .collect()
}

#[test]
fn a_payments_messages_carry_a_few_marks() {
    // The saga's credit to the payee: what the debit's commit reached, inherited.
    let saga = Address::new(ObjectKind::Saga, "Payment", payment_of("pay-1"));
    let credit = held("Bank.agg:Account/bob.1", &saga);
    // The payee's `Credited`, on its way to the payment's timeline.
    let bob = Address::aggregate("Account", "bob.1");
    let credited = held("Bank.view:Payments/", &bob);
    println!("credit: {credit:?}\ncredited: {credited:?}");
    let [(_, credit_marks, credit_bytes)] = credit[..] else { panic!("{credit:?}") };
    let [(_, credited_marks, credited_bytes)] = credited[..] else { panic!("{credited:?}") };
    assert!((1..=8).contains(&credit_marks) && credit_bytes < 2_048, "{credit:?}");
    assert!((1..=8).contains(&credited_marks) && credited_bytes < 2_048, "{credited:?}");
}
