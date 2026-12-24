//! [`bank_domain::BankTotals`]: one key that every account's events reach, split into four
//! partitions and watched through two relays. Needs `--features totals`.

use bank_domain::{
    Account, AccountEvent, AccountEvent::*, BankTotal, BankTotals, BringForward, Deposit, Erase,
    LEDGER, MIGRATIONS, Move, MoveMoney, WELCOME_BONUS, definition,
};
use gesta_core::{Address, Model, SendMeta, View, directory::Shape};
use gesta_host::{
    CommandRequest, CommandResponse, Limits,
    watch::{Frame, Mode},
};
use gesta_memory::{Bounds, Explorer, Memory, Story};
use serde_json::{Value, json};

fn opened(owner: &str) -> AccountEvent {
    Opened { owner: owner.into(), holder: None }
}

fn deposited(amount: u64) -> AccountEvent {
    Deposited { amount, note: None }
}

fn model() -> Model {
    definition().unwrap_or_else(|errors| panic!("{errors:?}"))
}

fn bank() -> Story {
    Story::new(model()).with_database(LEDGER, MIGRATIONS)
}

// ANCHOR: totals-story
#[test]
fn the_banks_totals_are_one_key_however_many_objects_keep_them() {
    let mut story = bank();
    for i in 1..=12 {
        story = story.given::<Account>(&format!("o{i}.1"), [opened("o"), deposited(i)]);
    }
    let then = story
        .watch_view::<BankTotals>("bank")
        .when::<Account, Deposit>("o1.1", Deposit { amount: 100, note: None })
        .then_events::<Account>("o1.1", [deposited(100)])
        .then_view::<BankTotals>("bank", BankTotal { accounts: 12, held: 178 })
        .then_watched::<BankTotals>(
            "bank",
            [BankTotal { accounts: 12, held: 78 }, BankTotal { accounts: 12, held: 178 }],
        );
    let status = then.memory().hot_status(&Address::view(BankTotals::NAME, "bank")).unwrap();
    assert_eq!(status.parts.iter().map(|part| part.version).sum::<u64>(), 25, "{status:?}");
    assert!(status.parts.len() > 1, "the accounts spread over partitions: {status:?}");
}
// ANCHOR_END: totals-story

#[test]
fn a_move_leaves_the_banks_total_and_a_compaction_a_delete_and_an_erasure_change_it_as_they_should()
{
    bank()
        .given::<Account>("ann.1", [opened("ann"), deposited(50)])
        .given::<Account>("bob.1", [opened("bob"), deposited(20)])
        .given::<Account>("cat.1", [opened("cat"), deposited(3)])
        .compact::<BringForward>("ann.1")
        .delete::<Account>("bob.1")
        .given_command::<Account, Erase>("cat.1", Erase {})
        .given::<Account>("dan.1", [opened("dan"), deposited(1)])
        .decide::<Move>(MoveMoney { from: "ann.1".into(), to: "dan.1".into(), amount: 7 })
        .then_events::<Account>(
            "ann.1",
            [TransferredOut { to: "dan.1".into(), amount: 7, moved: true }],
        )
        .then_events::<Account>("dan.1", [TransferredIn { from: "ann.1".into(), amount: 7 }])
        .then_view::<BankTotals>("bank", BankTotal { accounts: 2, held: 54 });
}

// ---------------------------------------------------------------------------------------------
// Every schedule.
// ---------------------------------------------------------------------------------------------

fn bank_key() -> Address {
    Address::view(BankTotals::NAME, "bank")
}

fn request(command: &str, id: &str, payload: Value) -> CommandRequest {
    let meta = SendMeta { command_id: format!("{command}-{id}"), ..SendMeta::default() };
    CommandRequest { command: command.into(), payload, meta }
}

fn send(sent: Result<CommandResponse, impl std::fmt::Debug>) {
    let sent = sent.unwrap_or_else(|e| panic!("{e:?}"));
    assert!(matches!(sent, CommandResponse::Accepted { .. }), "{sent:?}");
}

/// What was put in: the welcome bonuses, a deposit before the schedule, and two within it.
const HELD: u64 = 2 * WELCOME_BONUS + 100 + 20 + 3;

fn held(state: &Value) -> u64 {
    state["held"].as_u64().unwrap_or(0)
}

// ANCHOR: totals-search
/// Deposits to two accounts race their partitions' reports and a watcher. The total a watcher is
/// shown never shrinks and never exceeds what was put in, and it ends at all of it.
/// `gesta-memory`'s searches fault and crash the same steps; `EXPLORE_FAULTS=1` or
/// `EXPLORE_CRASHES=1` adds either here, and takes minutes.
#[test]
fn a_watcher_of_the_banks_total_ends_at_all_of_it_under_every_schedule() {
    let shown = |memory: &Memory| -> Vec<u64> {
        let frames = memory.watched(&bank_key());
        let states = frames.iter().filter_map(|frame| match frame {
            Frame::State { state, .. } => Some(held(state)),
            _ => None,
        });
        states.collect()
    };
    let explored = Explorer::new(model())
        .limits(Limits { directory: Shape { depth: 0, leaf: 256 }, ..Limits::default() })
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 500 }.with_env())
        .fingerprint(|memory| Ok(memory.read(&bank_key()).unwrap().state))
        .invariant(move |memory| {
            let shown = shown(memory);
            match shown.is_sorted() && shown.last().is_none_or(|last| *last <= HELD) {
                true => Ok(()),
                false => Err(format!("a watcher was shown {shown:?}")),
            }
        })
        .check(move |memory| match (shown(memory).last(), memory.read(&bank_key())) {
            (Some(&HELD), Ok(read)) if held(&read.state) == HELD => Ok(()),
            (shown, read) => Err(format!("shown {shown:?}, reads {read:?}")),
        })
        .explore(|world| {
            let memory = world.memory();
            memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
            for id in ["ann.1", "bob.1"] {
                let open = request("Open", id, json!({ "owner": id }));
                send(memory.send(&Address::aggregate("Account", id), &open));
            }
            let first = CommandRequest {
                meta: SendMeta { command_id: "first".into(), ..SendMeta::default() },
                ..request("Deposit", "ann.1", json!({ "amount": 100 }))
            };
            send(memory.send(&Address::aggregate("Account", "ann.1"), &first));
            memory.settle().unwrap();
            world.watch(&bank_key(), Mode::State).unwrap();
            for (id, amount) in [("ann.1", 20), ("bob.1", 3)] {
                let deposit = request("Deposit", id, json!({ "amount": amount }));
                send(world.send(&Address::aggregate("Account", id), &deposit));
            }
        })
        .unwrap();
    println!("the bank's total: {explored}");
    assert!(explored.schedules > 20, "{explored}");
}
// ANCHOR_END: totals-search
