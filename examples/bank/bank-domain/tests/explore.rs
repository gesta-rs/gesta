//! The bank under every schedule: the explorer runs a scenario under each order of its deliveries
//! and background steps within bounds, with delivery faults and crashes, and checks each outcome.

use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use bank_domain::{
    AccountEvent, LEDGER, Line, MIGRATIONS, PAYMENT_RETRY, PaymentState, Phase, WELCOME_BONUS,
    model,
};
use gesta_core::{
    Address, Event, Handler, ObjectKind, SendMeta, StreamId, derive_id, directory::Shape,
};
use gesta_host::{CommandRequest, CommandResponse, DecideRequest, Limits};
use gesta_memory::{Bounds, Explorer, Memory, World};
use serde_json::{Value, json};

// ANCHOR: one-directory-node
/// `Payments` is keyed across accounts, so its first backfill run walks the `Account`
/// directory: 17 nodes, created afresh in every schedule. These searches are not about the walk,
/// so the directory is its root alone.
fn one_directory_node() -> Limits {
    Limits { directory: Shape { depth: 0, leaf: 256 }, ..Limits::default() }
}
// ANCHOR_END: one-directory-node

fn account(id: &str) -> Address {
    Address::aggregate("Account", id)
}

fn request(command: &str, id: &str, payload: Value) -> CommandRequest {
    let meta = SendMeta { command_id: format!("{command}-{id}"), ..SendMeta::default() };
    CommandRequest { command: command.into(), payload, meta }
}

fn accepted(response: CommandResponse) {
    assert!(matches!(response, CommandResponse::Accepted { .. }), "{response:?}");
}

fn balance(memory: &Memory, id: &str) -> Result<u64, String> {
    let snapshot = memory.read(&account(id)).map_err(|e| e.to_string())?;
    snapshot.state["balance"].as_u64().ok_or_else(|| format!("{id}: {snapshot:?}"))
}

// ANCHOR: explore-transfer
#[test]
fn a_transfer_moves_money_once_under_every_schedule() {
    let explored = Explorer::new(model())
        .limits(one_directory_node())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 200 })
        .check(|memory| {
            let (ann, bob) = (balance(memory, "ann.1")?, balance(memory, "bob.1")?);
            if (ann, bob) != (WELCOME_BONUS + 70, WELCOME_BONUS + 30) {
                return Err(format!("ann has {ann}, bob has {bob}"));
            }
            Ok(())
        })
        .explore(|world| {
            // Setup, settled before the schedule starts.
            let memory = world.memory();
            memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
            for (id, owner) in [("ann.1", "ann"), ("bob.1", "bob")] {
                accepted(
                    memory
                        .send(&account(id), &request("Open", id, json!({ "owner": owner })))
                        .unwrap(),
                );
            }
            accepted(
                memory
                    .send(&account("ann.1"), &request("Deposit", "ann.1", json!({ "amount": 100 })))
                    .unwrap(),
            );
            memory.settle().unwrap();
            // The schedule: the transfer and everything it causes, in every order.
            let transfer = request("Transfer", "ann.1", json!({ "to": "bob.1", "amount": 30 }));
            accepted(world.send(&account("ann.1"), &transfer).unwrap());
        })
        .unwrap();
    println!("{explored}");
    assert!(explored.schedules > 10, "{explored}");
}
// ANCHOR_END: explore-transfer

/// The seqs memory's feed keeps of account `id`, in the order they first arrived.
fn fed(memory: &Memory, id: &str) -> Vec<u64> {
    let entries = memory.sink(bank_domain::Feed::NAME).into_iter();
    entries.filter(|entry| entry.stream.id == id).map(|entry| entry.seq).collect()
}

// ANCHOR: explore-feed
#[test]
fn the_feed_holds_each_accounts_events_in_order_under_every_schedule() {
    let accounts = ["ann.1", "bob.1"];
    let explored = Explorer::new(model())
        .limits(one_directory_node())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 200 })
        // After every step: what the feed holds of an account is a prefix of its history.
        .invariant(move |memory| {
            for id in accounts {
                let fed = fed(memory, id);
                if fed.iter().zip(1..).any(|(seq, expected)| *seq != expected) {
                    return Err(format!("the feed holds {fed:?} of {id}"));
                }
            }
            Ok(())
        })
        // At the end: all of it.
        .check(move |memory| {
            for id in accounts {
                let version = memory.read(&account(id)).map_err(|e| e.to_string())?.version;
                if fed(memory, id) != (1..=version).collect::<Vec<_>>() {
                    return Err(format!("the feed holds {:?} of {id}", fed(memory, id)));
                }
            }
            Ok(())
        })
        .explore(|world| {
            open(world, &accounts, 100);
            let deposit = request("Deposit", "bob.1", json!({ "amount": 5 }));
            accepted(world.send(&account("bob.1"), &deposit).unwrap());
            let transfer = request("Transfer", "ann.1", json!({ "to": "bob.1", "amount": 30 }));
            accepted(world.send(&account("ann.1"), &transfer).unwrap());
        })
        .unwrap();
    println!("{explored}");
    assert!(explored.schedules > 10, "{explored}");
}
// ANCHOR_END: explore-feed

// ---------------------------------------------------------------------------------------------
// Payments
// ---------------------------------------------------------------------------------------------

/// Opens each account (its welcome bonus paid) and deposits into the first, then settles: the
/// setup every payment search starts from.
fn open(world: &World<'_>, accounts: &[&str], deposit: u64) {
    let memory = world.memory();
    memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
    for id in accounts {
        let owner = id.split('.').next().unwrap_or(id);
        let open = request("Open", id, json!({ "owner": owner }));
        accepted(memory.send(&account(id), &open).unwrap());
    }
    let deposit = request("Deposit", accounts[0], json!({ "amount": deposit }));
    accepted(memory.send(&account(accounts[0]), &deposit).unwrap());
    memory.settle().unwrap();
}

/// The payment `ann.1` starts by sending `Pay`, with [`request`]'s command id.
fn payment() -> String {
    derive_id(&["Pay-ann.1", "payment"])
}

fn pay(world: &World<'_>, to: &str, amount: u64) {
    let pay = request("Pay", "ann.1", json!({ "to": to, "amount": amount }));
    accepted(world.send(&account("ann.1"), &pay).unwrap());
}

/// How a payment ended, after checking that it ended once: money is conserved across
/// `accounts`, the saga finished, each account moved the money at most once and as the outcome
/// says, and the payment's timeline lists its events in causal order.
fn ended(memory: &Memory, accounts: &[&str], total: u64) -> Result<Phase, String> {
    let mut sum = 0;
    for id in accounts {
        sum += balance(memory, id)?;
    }
    if sum != total {
        return Err(format!("{sum} in the accounts, {total} put in"));
    }
    let payment = payment();
    let saga = memory
        .read(&Address::new(ObjectKind::Saga, "Payment", &payment))
        .map_err(|e| e.to_string())?;
    let state: PaymentState =
        serde_json::from_value(saga.state.clone()).map_err(|e| format!("{e}: {saga:?}"))?;
    if !saga.finished {
        return Err(format!("not finished: {state:?}"));
    }
    // The payment's money events, across every account.
    let mut moved = Vec::new();
    for id in accounts {
        for stored in memory.events(&StreamId::new("Account", *id)).map_err(|e| e.to_string())? {
            let event: AccountEvent =
                serde_json::from_value(stored.payload).map_err(|e| e.to_string())?;
            match &event {
                AccountEvent::Debited { payment: p, .. }
                | AccountEvent::Credited { payment: p, .. }
                | AccountEvent::Refunded { payment: p, .. }
                    if *p == payment =>
                {
                    moved.push(format!("{}@{id}", event.kind()));
                }
                _ => {}
            }
        }
    }
    moved.sort();
    let expected: &[&str] = match state.phase {
        Phase::Paid => &["Credited@bob.1", "Debited@ann.1"],
        Phase::Refunded => &["Debited@ann.1", "Refunded@ann.1"],
        Phase::Failed => &[],
        other => return Err(format!("finished {other:?}: {state:?}")),
    };
    let expected: Vec<String> = expected
        .iter()
        .map(|line| line.replace("bob.1", &state.to))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if moved != expected {
        return Err(format!("{:?} moved {moved:?}", state.phase));
    }
    // The timeline: the request, then the debit, then where the money went.
    let view = memory.read(&Address::view("Payments", &payment)).map_err(|e| e.to_string())?;
    let lines: Vec<Line> = serde_json::from_value(view.state).map_err(|e| e.to_string())?;
    let kinds: Vec<&str> = lines.iter().map(|line| line.event.kind()).collect();
    let timeline: &[&str] = match state.phase {
        Phase::Paid => &["PaymentRequested", "Debited", "Credited"],
        Phase::Refunded => &["PaymentRequested", "Debited", "Refunded"],
        _ => &["PaymentRequested"],
    };
    if kinds != timeline {
        return Err(format!("the timeline is {kinds:?}"));
    }
    let violations = memory.inbox_violations().map_err(|e| e.to_string())?;
    if !violations.is_empty() {
        return Err(format!("out of causal order: {violations:?}"));
    }
    Ok(state.phase)
}

/// Every phase the schedules of a search ended in.
type Phases = Rc<RefCell<BTreeSet<String>>>;

// ANCHOR: payment-fingerprint
/// What must converge whatever the schedule: everything but a payment saga's bookkeeping
/// (whether the deadline came first, how many credits it sent, so how many steps it took), the
/// command ids derived from that count, and the stamps on a payment's timeline, which follow the
/// clock that firing a timer early moves.
fn converged(memory: &Memory) -> Result<Value, String> {
    let mut fingerprint = memory.fingerprint().map_err(|e| e.to_string())?;
    let objects = fingerprint.get_mut("objects").and_then(Value::as_object_mut);
    for (name, entry) in objects.into_iter().flatten() {
        if name.starts_with("Bank.saga:Payment/") {
            *entry = json!({ "phase": entry["state"]["phase"] });
        } else if name.starts_with("Bank.view:Payments/") {
            for line in entry["state"].as_array_mut().into_iter().flatten() {
                line.as_object_mut().map(|line| line.remove("stamp"));
            }
        } else if name.starts_with("Bank.agg:") {
            // A saga's command id counts the commands it sent before: a retry fired early sends
            // one more credit, and the refund after it gets another id.
            for event in entry["events"].as_array_mut().into_iter().flatten() {
                if event[4].as_str().is_some_and(|id| id.starts_with('~')) {
                    event[4] = json!("~");
                }
            }
        }
    }
    Ok(fingerprint)
}
// ANCHOR_END: payment-fingerprint

/// A search whose every schedule must end with `total` in `accounts`. No crashes by default:
/// `EXPLORE_CRASHES=1` adds them, a run of minutes in release rather than seconds.
fn search(accounts: &'static [&'static str], total: u64, phases: &Phases) -> Explorer {
    let seen = phases.clone();
    Explorer::new(model())
        .limits(one_directory_node())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 400 }.with_env())
        .fingerprint(converged)
        .check(move |memory| {
            let phase = ended(memory, accounts, total)?;
            seen.borrow_mut().insert(format!("{phase:?}"));
            Ok(())
        })
}

// ANCHOR: explore-payment
#[test]
fn a_payment_pays_once_under_every_schedule() {
    let phases = Phases::default();
    let explored = search(&["ann.1", "bob.1"], 100 + 2 * WELCOME_BONUS, &phases)
        .explore(|world| {
            open(world, &["ann.1", "bob.1"], 100);
            pay(world, "bob.1", 30);
        })
        .unwrap();
    println!("{explored}");
    assert_eq!(*phases.borrow(), BTreeSet::from(["Paid".to_string()]), "{explored}");
}
// ANCHOR_END: explore-payment

#[test]
fn a_payment_the_payer_cannot_afford_fails_once_under_every_schedule() {
    let phases = Phases::default();
    let explored = search(&["ann.1", "bob.1"], 100 + 2 * WELCOME_BONUS, &phases)
        .explore(|world| {
            open(world, &["ann.1", "bob.1"], 100);
            pay(world, "bob.1", 500);
        })
        .unwrap();
    println!("{explored}");
    assert_eq!(*phases.borrow(), BTreeSet::from(["Failed".to_string()]), "{explored}");
}

#[test]
fn a_payee_opened_late_is_paid_or_refunded_once_under_every_schedule() {
    // The payee opens while the payment waits to retry: paid if it opens before the deadline,
    // refunded if the explorer fires the deadline first. Never both, never twice.
    let phases = Phases::default();
    let explored = search(&["ann.1", "cy.1"], 100 + 2 * WELCOME_BONUS, &phases)
        // Both outcomes are right, so the schedules need not converge: `ended` checks each.
        .fingerprint(|_| Ok(Value::Null))
        .explore(|world| {
            open(world, &["ann.1"], 100);
            // Setup: the payment's first credit is refused, and it waits to retry. The client
            // goes first in the default order, so an `Open` sent with the `Pay` would reach
            // `cy.1` before the credit in every schedule within one deviation.
            let memory = world.memory();
            let pay = request("Pay", "ann.1", json!({ "to": "cy.1", "amount": 30 }));
            accepted(memory.send(&account("ann.1"), &pay).unwrap());
            memory.settle_for(PAYMENT_RETRY / 2).unwrap();
            let saga = memory.read(&Address::new(ObjectKind::Saga, "Payment", payment())).unwrap();
            assert_eq!(saga.state["phase"], json!("Waiting"), "{saga:?}");
            // The schedule: the payee opens, racing the retry and the deadline.
            let open = request("Open", "cy.1", json!({ "owner": "cy" }));
            accepted(world.send(&account("cy.1"), &open).unwrap());
        })
        .unwrap();
    println!("{explored}");
    let both = BTreeSet::from(["Paid".to_string(), "Refunded".to_string()]);
    assert_eq!(*phases.borrow(), both, "{explored}");
}

#[test]
fn a_payee_never_opened_is_refunded_once_under_every_schedule() {
    let phases = Phases::default();
    let explored = search(&["ann.1", "zed.1"], 100 + WELCOME_BONUS, &phases)
        .explore(|world| {
            open(world, &["ann.1"], 100);
            pay(world, "zed.1", 30);
        })
        .unwrap();
    println!("{explored}");
    assert_eq!(*phases.borrow(), BTreeSet::from(["Refunded".to_string()]), "{explored}");
}

// ---------------------------------------------------------------------------------------------
// Moves
// ---------------------------------------------------------------------------------------------

/// A [`bank_domain::Move`] as a client sends it.
fn move_money(command_id: &str, from: &str, to: &str, amount: u64) -> DecideRequest {
    DecideRequest {
        decision: "Move".into(),
        payload: json!({ "from": from, "to": to, "amount": amount }),
        meta: SendMeta { command_id: command_id.into(), ..SendMeta::default() },
    }
}

fn owner_balance(memory: &Memory, owner: &str) -> Result<u64, String> {
    let snapshot = memory.read(&Address::view("OwnerBalance", owner)).map_err(|e| e.to_string())?;
    snapshot.state["balance"].as_u64().ok_or_else(|| format!("{owner}: {snapshot:?}"))
}

const ANN: [&str; 3] = ["ann.1", "ann.2", "ann.3"];

/// Ann's accounts and her balance. The moves can reach `ann.2` in either order, so its history
/// differs between schedules; what it holds does not.
fn anns_balances(memory: &Memory) -> Result<Value, String> {
    let accounts = ANN.map(|id| balance(memory, id));
    let accounts: Result<Vec<u64>, String> = accounts.into_iter().collect();
    Ok(json!([accounts?, owner_balance(memory, "ann")?]))
}

// ANCHOR: explore-moves
/// Two moves among Ann's accounts, the second racing the first's prepare and outcome. At every
/// step, Ann's balance reads what she holds: no read shows a move half done.
///
/// No delivery faults by default: the decisions and groups searches in `gesta-memory` fault
/// the same steps. `EXPLORE_FAULTS=1` adds them, about six minutes in a debug build.
#[test]
fn moves_among_an_owners_accounts_never_show_in_their_balance_under_every_schedule() {
    let total = 100 + 3 * WELCOME_BONUS;
    let explored = Explorer::new(model())
        .limits(one_directory_node())
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 400 }.with_env())
        .invariant(move |memory| match owner_balance(memory, "ann")? {
            balance if balance == total => Ok(()),
            balance => Err(format!("Ann's balance reads {balance}, not {total}")),
        })
        .fingerprint(anns_balances)
        .check(|memory| match anns_balances(memory)? {
            balances if balances == json!([[80, 35, 15], 130]) => Ok(()),
            balances => Err(format!("{balances}")),
        })
        .explore(|world| {
            open(world, &ANN, 100);
            // The first request ends once it holds, so the second races what follows.
            let first = world.decide_once(&move_money("move-1", "ann.1", "ann.2", 30));
            assert!(first.is_err(), "{first:?}");
            accepted(world.decide(&move_money("move-2", "ann.2", "ann.3", 5)).unwrap());
            accepted(world.decide(&move_money("move-1", "ann.1", "ann.2", 30)).unwrap());
        })
        .unwrap();
    println!("moves: {explored}");
    assert!(explored.schedules > 50, "{explored}");
}
// ANCHOR_END: explore-moves
