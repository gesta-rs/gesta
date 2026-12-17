//! Moves: money moved between two accounts by one decision ([`Move`]), recorded on both or on
//! neither. An owner's balance ([`OwnerBalance`]) never shows a move half done, though it shows
//! a transfer or a payment in flight.

use bank_domain::{
    Account, AccountEvent::*, Balance, Deposit, LEDGER, MIGRATIONS, Move, MoveMoney, Moved, Open,
    OwnerBalance, OwnerTotal, Pay, Paying, Rejection, Transfer, WELCOME_BONUS,
    definition_with_late_consumers, model,
};
use gesta_core::{Address, Command, Decision, SendMeta, View, derive_id};
use gesta_host::{CommandRequest, CommandResponse, DecideRequest};
use gesta_memory::{Memory, Story};
use serde_json::{Value, json};

fn bank() -> Story {
    Story::new(model()).with_database(LEDGER, MIGRATIONS)
}

fn opened(owner: &str) -> bank_domain::AccountEvent {
    Opened { owner: owner.into(), holder: None }
}

fn move_money(from: &str, to: &str, amount: u64) -> MoveMoney {
    MoveMoney { from: from.into(), to: to.into(), amount }
}

// ANCHOR: move-story
#[test]
fn a_move_records_on_both_accounts_at_once() {
    bank()
        .given::<Account>("ann.1", [opened("ann"), Deposited { amount: 100, note: None }])
        .given::<Account>("bob.1", [opened("bob")])
        .decide::<Move>(move_money("ann.1", "bob.1", 30))
        .then_reply(Moved { from: 70, to: 30 })
        .then_events::<Account>(
            "ann.1",
            [TransferredOut { to: "bob.1".into(), amount: 30, moved: true }],
        )
        .then_events::<Account>("bob.1", [TransferredIn { from: "ann.1".into(), amount: 30 }]);
}
// ANCHOR_END: move-story

#[test]
fn a_move_is_refused_whole_for_each_reason() {
    bank()
        .given::<Account>("ann.1", [opened("ann"), Deposited { amount: 100, note: None }])
        .given::<Account>("bob.1", [opened("bob")])
        .given::<Account>("gone.1", [opened("gone"), Deposited { amount: 5, note: None }, Erased])
        .decide::<Move>(move_money("ann.1", "bob.1", 0))
        .then_rejected(Rejection::InvalidAmount)
        .decide::<Move>(move_money("ann.1", "ann.1", 5))
        .then_rejected(Rejection::SameAccount)
        .decide::<Move>(move_money("ann.1", "bob.1", 101))
        .then_rejected(Rejection::InsufficientFunds { balance: 100, requested: 101 })
        .decide::<Move>(move_money("nobody.1", "bob.1", 5))
        .then_rejected(Rejection::NotOpen)
        .decide::<Move>(move_money("gone.1", "bob.1", 5))
        .then_rejected(Rejection::Erased)
        .decide::<Move>(move_money("ann.1", "gone.1", 5))
        .then_rejected(Rejection::Erased);
}

#[test]
fn a_move_to_an_account_never_opened_is_refused() {
    bank()
        .given::<Account>("ann.1", [opened("ann"), Deposited { amount: 100, note: None }])
        .decide::<Move>(move_money("ann.1", "nobody.1", 5))
        .then_rejected(Rejection::NotOpen)
        .then_events::<Account>("ann.1", [])
        .then_events::<Account>("nobody.1", []);
}

#[test]
fn a_resent_move_answers_its_receipt() {
    bank()
        .given::<Account>("ann.1", [opened("ann"), Deposited { amount: 100, note: None }])
        .given::<Account>("bob.1", [opened("bob")])
        .decide_as::<Move>("move-1", move_money("ann.1", "bob.1", 30))
        .then_reply(Moved { from: 70, to: 30 })
        .then_events::<Account>(
            "ann.1",
            [TransferredOut { to: "bob.1".into(), amount: 30, moved: true }],
        )
        .then_events::<Account>("bob.1", [TransferredIn { from: "ann.1".into(), amount: 30 }])
        .decide_as::<Move>("move-1", move_money("ann.1", "bob.1", 30))
        .then_duplicate()
        .then_reply(Moved { from: 70, to: 30 })
        .decide_as::<Move>("move-1", move_money("ann.1", "bob.1", 31))
        .then_command_id_reused();
}

// ANCHOR: owner-balance-story
#[test]
fn an_owners_balance_is_the_same_after_a_move_a_transfer_and_a_payment_between_their_accounts() {
    let payment = derive_id(&["pay-1", "payment"]);
    bank()
        .given::<Account>("ann.1", [opened("ann"), Deposited { amount: 100, note: None }])
        .given::<Account>("ann.2", [opened("ann")])
        .decide::<Move>(move_money("ann.1", "ann.2", 10))
        .then_reply(Moved { from: 90, to: 10 })
        .then_events::<Account>(
            "ann.1",
            [TransferredOut { to: "ann.2".into(), amount: 10, moved: true }],
        )
        .then_events::<Account>("ann.2", [TransferredIn { from: "ann.1".into(), amount: 10 }])
        .then_view::<OwnerBalance>("ann", OwnerTotal { balance: 100 })
        .when::<Account, Transfer>("ann.1", Transfer { to: "ann.2".into(), amount: 20 })
        .then_reply(Balance { balance: 70 })
        .then_events::<Account>(
            "ann.1",
            [TransferredOut { to: "ann.2".into(), amount: 20, moved: false }],
        )
        .then_events::<Account>("ann.2", [TransferredIn { from: "ann.1".into(), amount: 20 }])
        .then_view::<OwnerBalance>("ann", OwnerTotal { balance: 100 })
        .when_as::<Account, Pay>(
            "pay-1",
            "ann.1",
            Pay { to: "ann.2".into(), amount: 30, memo: None },
        )
        .then_reply(Paying { payment: payment.clone() })
        .then_events::<Account>(
            "ann.1",
            [
                PaymentRequested {
                    payment: payment.clone(),
                    to: "ann.2".into(),
                    amount: 30,
                    memo: None,
                },
                Debited { payment: payment.clone(), amount: 30 },
            ],
        )
        .then_events::<Account>(
            "ann.2",
            [Credited { payment, from: "ann.1".into(), amount: 30, memo: None }],
        )
        .then_view::<OwnerBalance>("ann", OwnerTotal { balance: 100 });
}
// ANCHOR_END: owner-balance-story

// ---------------------------------------------------------------------------------------------
// Between the parts: one alarm at a time.
// ---------------------------------------------------------------------------------------------

fn account(id: &str) -> Address {
    Address::aggregate("Account", id)
}

fn send(memory: &Memory, id: &str, command: &str, payload: Value) {
    let meta = SendMeta { command_id: format!("{command}-{id}"), ..SendMeta::default() };
    let request = CommandRequest { command: command.into(), payload, meta };
    let response = memory.send(&account(id), &request).unwrap();
    assert!(matches!(response, CommandResponse::Accepted { .. }), "{response:?}");
}

fn owner_balance(memory: &Memory, owner: &str) -> u64 {
    let snapshot = memory.read(&Address::view(OwnerBalance::NAME, owner)).unwrap();
    serde_json::from_value::<OwnerTotal>(snapshot.state).unwrap().balance
}

/// Ann's two accounts, opened and settled: 100 deposited and a welcome bonus for each.
fn anns_accounts() -> (Memory, u64) {
    let memory = Memory::new(model());
    memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
    for id in ["ann.1", "ann.2"] {
        send(&memory, id, Open::NAME, json!({ "owner": "ann" }));
    }
    send(&memory, "ann.1", Deposit::NAME, json!({ "amount": 100 }));
    memory.settle().unwrap();
    let total = 100 + 2 * WELCOME_BONUS;
    assert_eq!(owner_balance(&memory, "ann"), total);
    (memory, total)
}

// ANCHOR: transfer-in-flight
#[test]
fn an_owners_balance_shows_a_transfer_in_flight() {
    let (memory, total) = anns_accounts();
    send(&memory, "ann.1", Transfer::NAME, json!({ "to": "ann.2", "amount": 20 }));

    // The money has left ann.1, and the policy has not yet credited ann.2.
    memory.alarm(&account("ann.1")).unwrap();
    assert_eq!(owner_balance(&memory, "ann"), total - 20);

    memory.settle().unwrap();
    assert_eq!(owner_balance(&memory, "ann"), total);
}
// ANCHOR_END: transfer-in-flight

// ANCHOR: never-half-a-move
#[test]
fn an_owners_balance_never_shows_part_of_a_move() {
    let (memory, total) = anns_accounts();
    let request = DecideRequest {
        decision: Move::NAME.into(),
        payload: json!({ "from": "ann.1", "to": "ann.2", "amount": 20 }),
        meta: SendMeta { command_id: "move-1".into(), ..SendMeta::default() },
    };
    let response = memory.decide(&request).unwrap();
    assert!(matches!(response, CommandResponse::Accepted { .. }), "{response:?}");

    // ann.1 is the primary: its alarm delivers its part to Ann's key, and the outcome to ann.2.
    // The key keeps the part until ann.2's arrives.
    memory.alarm(&account("ann.1")).unwrap();
    assert_eq!(owner_balance(&memory, "ann"), total);
    memory.alarm(&account("ann.2")).unwrap();
    assert_eq!(owner_balance(&memory, "ann"), total);

    memory.settle().unwrap();
    assert_eq!(owner_balance(&memory, "ann"), total);
    let snapshot = memory.read(&account("ann.2")).unwrap();
    assert_eq!(snapshot.state["balance"], json!(WELCOME_BONUS + 20));
}
// ANCHOR_END: never-half-a-move

#[test]
fn a_move_reaches_the_late_consumers_as_a_transfer_does() {
    let then = Story::new(definition_with_late_consumers().unwrap())
        .with_database(LEDGER, MIGRATIONS)
        .given::<Account>("ann.1", [opened("ann"), Deposited { amount: 100, note: None }])
        .given::<Account>("bob.1", [opened("bob")])
        .decide::<Move>(move_money("ann.1", "bob.1", 30))
        .then_reply(Moved { from: 70, to: 30 })
        .then_events::<Account>(
            "ann.1",
            [TransferredOut { to: "bob.1".into(), amount: 30, moved: true }],
        )
        .then_events::<Account>("bob.1", [TransferredIn { from: "ann.1".into(), amount: 30 }]);
    let moved = then
        .memory()
        .query(
            LEDGER.name(),
            "SELECT account, kind, amount, counterparty FROM movements
             WHERE kind LIKE 'Transferred%' ORDER BY account",
            [],
        )
        .unwrap();
    assert_eq!(
        moved,
        [
            json!({ "account": "ann.1", "kind": "TransferredOut", "amount": 30, "counterparty": "bob.1" }),
            json!({ "account": "bob.1", "kind": "TransferredIn", "amount": 30, "counterparty": "ann.1" }),
        ]
    );
}
