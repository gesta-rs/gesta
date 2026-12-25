//! Atomic visibility: a decision's events at one ordered view key are a group, which the key
//! parks until every member has arrived and then applies in one transaction. No read of the key
//! shows part of a decision.

mod coins;

use coins::*;
use gesta_core::{Json, directory::Shape};
use gesta_host::{Limits, RunState};
use gesta_memory::{Bounds, Explorer, Faults, Memory, Story};
use serde_json::json;

fn viewed_memory() -> Memory {
    Memory::new(viewed())
}

/// Pots `a` and `b`, filled with 10 and 5, every view caught up.
fn filled() -> Memory {
    let memory = viewed_memory();
    fill(&memory, "a", 10);
    fill(&memory, "b", 5);
    memory.settle().expect("settle");
    memory
}

/// Fail every delivery to `prefix` until [`heal`].
fn block(memory: &Memory, prefix: &str) {
    memory.set_fault_targets([prefix]);
    memory.set_faults(Faults { fail_delivery: 1.0, ..Faults::default() });
}

fn heal(memory: &Memory) {
    memory.set_faults(Faults::default());
}

#[test]
fn a_decisions_events_at_one_key_are_applied_together_and_never_one_without_the_other() {
    let memory = filled();
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));

    // The primary's part reaches the total; the participant's part waits for its outcome.
    memory.alarm(&pot("a")).expect("a's alarm");
    assert_eq!(state(&memory, &total()), json!(15), "the key parks a's member");
    assert_eq!(state(&memory, &seen()), json!(11), "an unordered view shows part of it");

    memory.settle().expect("settle");
    assert_eq!(state(&memory, &total()), json!(15));
    assert_eq!(state(&memory, &seen()), json!(15));
    assert_eq!(balance(&memory, "a").0, json!(6));
    assert_eq!(balance(&memory, "b").0, json!(9));
}

#[test]
fn a_key_a_decision_reaches_once_applies_it_at_once() {
    let memory = filled();
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));

    memory.alarm(&pot("a")).expect("a's alarm");

    assert_eq!(state(&memory, &purse("a")), json!(6), "no group: one event of the decision");
    memory.settle().expect("settle");
    assert_eq!(state(&memory, &purse("b")), json!(9));
}

#[test]
fn a_member_that_waits_on_its_lane_keeps_the_rest_parked_until_it_arrives() {
    let memory = filled();
    block(&memory, "Coins.view:Total/");
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    memory.settle_for(1_000).expect("deliver what can be");
    assert_eq!(state(&memory, &total()), json!(15));
    assert_eq!(balance(&memory, "b").0, json!(9), "both parts are committed");

    heal(&memory);
    memory.settle().expect("settle");

    assert_eq!(state(&memory, &total()), json!(15));
    let applied = memory.history(&total()).expect("history");
    assert_eq!(applied.len(), 4, "two fills, then the decision's two events: {applied:?}");
}

#[test]
fn a_read_after_a_decisions_token_waits_for_the_whole_group() {
    let memory = filled();
    let receipt = accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    let token = gesta_host::Token::decode(&receipt.token).expect("token");

    let read = memory.read_after(&total(), &token).expect("read after");

    assert!(read.caught_up);
    assert_eq!(read.snapshot.state, json!(15));
    let applied = memory.history(&total()).expect("history");
    assert_eq!(applied.len(), 4, "both members applied before the read answered");
    // Only b's part reaches b's purse, and the token marks it too.
    let read = memory.read_after(&purse("b"), &token).expect("read after");
    assert!(read.caught_up);
    assert_eq!(read.snapshot.state, json!(9));
}

#[test]
fn a_read_after_a_decisions_token_waits_at_a_key_only_a_participants_part_reaches() {
    let memory = filled();
    let receipt = accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    let token = gesta_host::Token::decode(&receipt.token).expect("token");

    // b records its part once the outcome reaches it, after the request answered. The token must
    // mark b's purse too, or this read answers before b's part is there.
    let read = memory.read_after(&purse("b"), &token).expect("read after");

    assert!(read.caught_up);
    assert_eq!(read.snapshot.state, json!(9));
}

#[test]
fn a_decision_the_view_cannot_apply_is_given_up_whole_at_the_key() {
    let memory = filled();
    memory.set_limits(Limits { max_attempts: 2, ..Limits::default() }).expect("limits");

    // The total cannot apply `poison`'s event: once the key has the whole decision, it gives all
    // of it up, whichever member came last.
    accepted(memory.decide(&shift("m-1", "a", &["poison"], 4)));
    memory.settle_for(60_000).expect("settle");

    assert_eq!(state(&memory, &total()), json!(15), "none of the decision, never part of it");
    assert_eq!(state(&memory, &seen()), json!(15), "the unordered view shows all of it");
    let at_sources = memory.dead_letters(&pot("a")).expect("a's").len()
        + memory.dead_letters(&pot("poison")).expect("poison's").len();
    assert_eq!(at_sources, 0, "the key took both members");
    let at_key = memory.dead_letters(&total()).expect("the key's dead letters");
    assert_eq!(at_key.len(), 2, "both members, given up together: {at_key:?}");
    let held = "SELECT (SELECT COUNT(*) FROM gesta_parked) + (SELECT COUNT(*) FROM gesta_grouped)";
    let held = memory.object_query(&total(), held).expect("held");
    assert_eq!(held.first().and_then(|row| row.first()), Some(&0i64.into()), "nothing held");
}

#[test]
fn a_group_completed_out_of_order_behind_another_is_applied_once() {
    let memory = filled();
    fill(&memory, "c", 1);
    memory.settle().expect("settle");
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    accepted(memory.decide(&shift("m-2", "a", &["c"], 1)));

    // a's two members park, in order; the participants record their parts.
    memory.alarm(&pot("a")).expect("a's alarm");
    // c's member completes the second group first: it waits behind the first.
    memory.alarm(&pot("c")).expect("c's alarm");
    assert_eq!(state(&memory, &total()), json!(16));
    // b's member releases the first group, and with it the second.
    memory.alarm(&pot("b")).expect("b's alarm");
    memory.settle().expect("settle");

    assert_eq!(state(&memory, &total()), json!(16));
    let applied = memory.history(&total()).expect("history");
    assert_eq!(applied.len(), 7, "three fills, then both decisions' events once: {applied:?}");
    for pot_id in ["a", "b", "c"] {
        let dead = memory.dead_letters(&pot(pot_id)).expect("dead letters");
        assert!(dead.is_empty(), "{pot_id} dead-lettered {dead:?}");
    }
}

#[test]
fn an_event_parked_behind_a_waiting_group_waits_with_it_past_the_park_timeout() {
    let memory = filled();
    memory.set_limits(Limits { max_attempts: 1_000, ..Limits::default() }).expect("limits");
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    memory.alarm(&pot("a")).expect("a's member parks; b records its part");
    fill(&memory, "a", 3);
    memory.alarm(&pot("a")).expect("a's fill parks behind its member");

    // b's member cannot reach the key for longer than the park timeout.
    block(&memory, "Coins.view:Total/");
    let park_timeout = Limits::default().park_timeout;
    memory.settle_for(park_timeout + 60_000).expect("the key waits without spinning");
    assert_eq!(state(&memory, &total()), json!(15), "no part of the decision, nor what follows");

    heal(&memory);
    memory.settle().expect("settle");
    assert_eq!(state(&memory, &total()), json!(18));
    let applied = memory.history(&total()).expect("history");
    let last = applied.last().map(|entry| (entry.source.id.as_str(), entry.event.seq));
    assert_eq!(last, Some(("a", 3)), "a's fill applies after the group: {applied:?}");
}

/// The key gives the move up without a word to the sources, so the story hears it from the key.
#[test]
#[should_panic(expected = "Coins.view:Total/all refused Pot/poison:1: panicked:")]
fn a_story_fails_on_an_event_a_key_gave_up() {
    let request = Shift { from: "a".into(), to: vec!["poison".into()], n: 4 };
    drop(Story::on(filled()).decide::<Move>(request));
}

/// A merge takes a decision's events together, and gives them up together: the total never shows
/// a's half of a move whose other half it cannot apply.
#[test]
fn a_merge_gives_up_a_decision_the_view_cannot_apply_whole() {
    let memory = memory();
    fill(&memory, "a", 10);
    memory.advance(1);
    accepted(memory.decide(&shift("m-1", "a", &["poison"], 4)));
    memory.settle().expect("settle");
    memory.advance(1);
    fill(&memory, "b", 5);
    memory.settle().expect("settle");

    memory.upgrade(viewed());
    memory.backfill("view:Total").expect("backfill");
    memory.settle().expect("settle");

    let status = memory.backfill_status("view:Total").expect("status");
    assert_eq!(status.state, RunState::Complete);
    assert_eq!(state(&memory, &total()), json!(15), "both fills, and none of the move");
    let at_key = memory.dead_letters(&total()).expect("the key's dead letters");
    assert_eq!(at_key.len(), 2, "both halves: {at_key:?}");
}

// ---------------------------------------------------------------------------------------------
// Under every schedule.
// ---------------------------------------------------------------------------------------------

/// One row per merge step, one event per feed page, one directory node: pulls happen, and a
/// decision's entry can be reached before the rest of its parts are buffered.
fn small() -> Limits {
    Limits {
        discover_rows: 2,
        feed_page: 1,
        merge_rows: 1,
        directory: Shape { depth: 0, leaf: 256 },
        ..Limits::default()
    }
}

/// History of fills and moves, one of them over three pots. Then the total is deployed (a merge
/// view) and backfilled. In stamp order the history sums to 10, 15, 15, 17, 17: at every step the
/// total reads one of those (or nothing yet), never part of a move, and once its run is
/// complete, all of it.
#[test]
fn a_view_backfilled_over_decisions_applies_each_as_one_entry_under_every_schedule() {
    let explored = Explorer::new(model())
        .limits(small())
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 800 }.with_env())
        .walks(30, Bounds { deviations: 2, faults: 1, crashes: 1, depth: 800 })
        .seed(13)
        .invariant(|memory| {
            let Ok(read) = memory.read(&total()) else { return Ok(()) };
            match read.state.as_i64() {
                Some(0 | 10 | 15 | 17) => Ok(()),
                _ => Err(format!("the total reads {}, part of a move", read.state)),
            }
        })
        .check(|memory| {
            let status = memory.backfill_status("view:Total").map_err(|e| e.to_string())?;
            let read = memory.read(&total()).map_err(|e| e.to_string())?;
            if status.state != RunState::Complete || read.state != json!(17) {
                return Err(format!("run {:?}, total {}", status.state, read.state));
            }
            Ok(())
        })
        .explore(|world| {
            let memory = world.memory();
            for (id, n) in [("a", 10), ("b", 5)] {
                fill(memory, id, n);
                memory.advance(1);
            }
            accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
            memory.settle().expect("settle");
            memory.advance(1);
            fill(memory, "c", 2);
            memory.advance(1);
            accepted(memory.decide(&shift("m-2", "b", &["a", "c"], 1)));
            memory.settle().expect("settle");
            world.rollout(viewed());
            world.rolled_out();
            world.backfill("view:Total").expect("backfill");
        })
        .unwrap();
    println!("a backfill over decisions: {explored}");
    assert!(explored.schedules > 30, "{explored}");
}

/// Pots first filled while the total is backfilled, so that every event of theirs reaches it live,
/// and a move sent after another fill's token: its events wait at the key for that fill, which can
/// come last. The total never reads part of the move.
#[test]
fn a_decision_racing_a_backfill_waits_whole_for_its_cause_under_every_schedule() {
    let explored = Explorer::new(model())
        .limits(small())
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 800 }.with_env())
        .walks(150, Bounds { deviations: 8, faults: 3, crashes: 1, depth: 1200 })
        .seed(7)
        .invariant(|memory| {
            let Ok(read) = memory.read(&total()) else { return Ok(()) };
            match read.state.as_i64() {
                Some(0 | 10 | 15 | 17 | 22 | 24) => Ok(()),
                _ => Err(format!("the total reads {}, part of the move", read.state)),
            }
        })
        .check(|memory| match state(memory, &total()) {
            total if total == json!(24) => Ok(()),
            total => Err(format!("the total is {total}")),
        })
        .explore(|world| {
            let memory = world.memory();
            for n in [10, 5] {
                fill(memory, "h", n);
                memory.advance(1);
            }
            memory.settle().expect("settle");
            world.rollout(viewed());
            world.rolled_out();
            world.backfill("view:Total").expect("backfill");
            accepted(world.send(&pot("a"), &filling("a", 7)));
            let mut request = shift("m-1", "a", &["b"], 4);
            request.meta.after = accepted(world.send(&pot("c"), &filling("c", 2))).token;
            accepted(world.decide(&request));
        })
        .unwrap();
    println!("a decision racing a backfill: {explored}");
    assert!(explored.schedules > 100, "{explored}");
}

/// After every step: the total is what the fills put in, whatever moves have done.
fn total_is(expected: i64) -> impl Fn(&Memory) -> Result<(), String> {
    move |memory| match memory.read(&total()) {
        Ok(snapshot) if snapshot.state == json!(expected) => Ok(()),
        Ok(snapshot) => Err(format!("the total reads {}", snapshot.state)),
        Err(error) => Err(error.to_string()),
    }
}

fn balances(memory: &Memory) -> Result<Json, String> {
    let pots = ["a", "b", "c"].map(|id| balance(memory, id).0);
    Ok(json!([pots, state(memory, &total())]))
}

#[test]
fn no_read_of_a_key_shows_part_of_a_decision_under_every_schedule() {
    // No crash by default: `EXPLORE_CRASHES=1` adds one to every schedule.
    let explored = Explorer::new(viewed())
        .limits(Limits { directory: Shape { depth: 0, leaf: 256 }, ..Limits::default() })
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 400 }.with_env())
        .invariant(total_is(15))
        .fingerprint(balances)
        .explore(|world| {
            fill(world.memory(), "a", 10);
            fill(world.memory(), "b", 5);
            world.memory().settle().expect("settle");
            let first = world.decide_once(&shift("m-1", "a", &["b"], 4));
            assert!(first.is_err(), "{first:?}");
            accepted(world.decide(&shift("m-2", "b", &["a", "c"], 1)));
            accepted(world.decide(&shift("m-1", "a", &["b"], 4)));
        })
        .unwrap();
    println!("groups: {explored}");
    assert!(explored.schedules > 50, "{explored}");
}
