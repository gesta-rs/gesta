//! Decisions sent by policies and sagas: delivered to their primary as `Message::Decide`, decided
//! there, and answered once.

mod coins;

use coins::*;
use crucible_core::{RESERVED_ID_PREFIX, StreamId, directory::Shape};
use crucible_host::Limits;
use crucible_memory::{Bounds, Explorer, Faults, Memory};
use serde_json::json;

fn reacting() -> Memory {
    Memory::new(reactive())
}

fn faulty() -> Memory {
    let memory = reacting();
    memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, ..Faults::default() });
    memory
}

/// Every object that sends here: the pots (outcomes, deliveries), the policy and the sagas (their
/// decisions). A dead letter is kept by its sender.
fn senders() -> Vec<crucible_core::Address> {
    let pots = ["cup", "jug", "box", "tray-1", "tray-2"].map(pot);
    let reactors = [spill("cup"), sweeper("tray-1"), sweeper("tray-2")];
    pots.into_iter().chain(reactors).collect()
}

fn no_dead_letters(memory: &Memory) {
    for sender in senders() {
        assert_eq!(memory.dead_letters(&sender).expect("dead letters"), [], "at {sender}");
    }
}

#[test]
fn a_policys_decision_commits_whole_at_its_primary_under_a_reserved_id() {
    let memory = reacting();
    fill(&memory, "cup", 5);
    memory.settle().expect("settle");
    assert_eq!(balance(&memory, "cup"), (json!(0), 2));
    assert_eq!(balance(&memory, "jug"), (json!(5), 1));
    assert_eq!(held(&memory), (0, 0));
    assert_eq!(state(&memory, &total()), json!(5));
    let moved = memory.events(&StreamId::new("Pot", "jug")).expect("events");
    let id = &moved[0].meta.command_id;
    assert!(id.starts_with(RESERVED_ID_PREFIX), "{id}");
    assert_eq!(
        memory.events(&StreamId::new("Pot", "cup")).expect("events")[1].meta.command_id,
        *id
    );
}

#[test]
fn a_policys_decisions_commit_once_each_under_failed_deliveries_and_lost_acks() {
    let memory = faulty();
    fill(&memory, "cup", 5);
    fill(&memory, "cup", 3);
    memory.settle().expect("settle");
    assert_eq!(balance(&memory, "cup"), (json!(0), 4));
    assert_eq!(balance(&memory, "jug"), (json!(8), 2));
    assert_eq!(held(&memory), (0, 0));
    no_dead_letters(&memory);
}

#[test]
fn a_saga_hears_its_decisions_reply_once() {
    let memory = faulty();
    fill(&memory, "tray-1", 12);
    memory.settle().expect("settle");
    assert_eq!(state(&memory, &sweeper("tray-1")), json!(["moved: [2, 10]"]));
    assert_eq!(balance(&memory, "box"), (json!(10), 1));
    no_dead_letters(&memory);
}

#[test]
fn a_saga_hears_its_decisions_rejection_once() {
    let memory = faulty();
    fill(&memory, "tray-2", 3);
    memory.settle().expect("settle");
    assert_eq!(state(&memory, &sweeper("tray-2")), json!(["refused: short by 7"]));
    assert_eq!(balance(&memory, "tray-2"), (json!(3), 1));
    assert_eq!(balance(&memory, "box"), (json!(0), 0));
    no_dead_letters(&memory);
}

/// A decision's delivery waits while its primary is held, without counting an attempt: with one
/// attempt allowed, nothing is ever dead-lettered.
#[test]
fn a_policys_decision_racing_a_clients_commits_each_once_under_every_schedule() {
    // No crash by default: `EXPLORE_CRASHES=1` adds one to every schedule.
    let explored = Explorer::new(reactive())
        .limits(Limits {
            max_attempts: 1,
            directory: Shape { depth: 0, leaf: 256 },
            ..Limits::default()
        })
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 400 }.with_env())
        .invariant(|memory| {
            let dead = senders().into_iter().map(|at| memory.dead_letters(&at).map(|d| d.len()));
            match dead.sum::<Result<usize, _>>() {
                Ok(0) => Ok(()),
                Ok(n) => Err(format!("{n} dead letters")),
                Err(error) => Err(error.to_string()),
            }
        })
        .check(|memory| {
            // `Spill` reacts to the client's part at `cup` too, so it spills 5, then 1.
            let balances = (balance(memory, "cup").0, balance(memory, "jug").0);
            if balances == (json!(0), json!(7)) && held(memory) == (0, 0) {
                Ok(())
            } else {
                Err(format!("balances {balances:?}, held {:?}", held(memory)))
            }
        })
        .explore(|world| {
            fill(world.memory(), "jug", 2);
            world.memory().settle().expect("settle");
            fill(world.memory(), "cup", 5);
            accepted(world.decide(&shift("m-1", "jug", &["cup"], 1)));
        })
        .unwrap();
    println!("a policy's decision racing a client's: {explored}");
    assert!(explored.schedules > 20, "{explored}");
}
