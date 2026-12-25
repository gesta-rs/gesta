//! A command id applies once, though the instance is deleted between two sends of it: a client's
//! command, a policy's timer, and a client's, a policy's and a saga's decision, each committed
//! with its answer lost, and sent again to an instance that was deleted and used again.

mod coins;

use coins::*;
use gesta_core::{Address, DELETE_REWRITE, Effects, Envelope, Json, Model, Policy, PolicyOf, When};
use gesta_host::{CommandResponse, HostError, Limits, RewriteRequest, RewriteResponse, SqlValue};
use gesta_memory::{Bounds, Crash, Explorer, Faults, Memory};
use serde_json::json;

/// Fills pot `mug` with one coin a second after pot `kettle` is filled.
struct Drip;

impl Policy for Drip {
    const NAME: &'static str = "Drip";
}

impl PolicyOf<Pot> for Drip {
    fn react(e: &Envelope<Coins>, effects: &mut Effects) {
        if e.stream.id == "kettle" {
            effects.schedule::<Pot, Fill>("drip", When::After(1_000), "mug", one());
        }
    }
}

fn one() -> Fill {
    serde_json::from_value(json!({ "n": 1 })).unwrap()
}

/// The pots, deletable, with a policy and a saga that decide and a policy that sets a timer.
fn model() -> Model {
    Model::builder("Coins")
        .aggregate::<Pot>(|a| a.handles::<Fill>().deletable())
        .decision::<Move>(|d| d.reads::<Pot>())
        .policy::<Spill>(|p| p.of::<Pot>().decides::<Move>())
        .policy::<Drip>(|p| p.of::<Pot>().sends::<Pot, Fill>())
        .saga::<Sweeper>(|s| s.of::<Pot>().decides::<Move>())
        .build()
        .expect("valid model")
}

fn deletable() -> Memory {
    Memory::new(model())
}

fn deleting(id: &str) -> RewriteRequest {
    RewriteRequest { rewrite: DELETE_REWRITE.into(), input: Json::Null, id: id.into() }
}

fn delete(memory: &Memory, id: &str) {
    let answer = memory.rewrite(&pot(id), &deleting("d1")).expect("delete");
    assert!(matches!(answer, RewriteResponse::Done { .. }), "{answer:?}");
}

/// Lose the answer of every delivery, or of none.
fn lose_answers(memory: &Memory, lose: bool) {
    let lose_ack = if lose { 1.0 } else { 0.0 };
    memory.set_faults(Faults { lose_ack, ..Faults::default() });
}

/// Fill `from`, and stop once what that sets off reached `to`, its answer lost.
fn answer_lost(from: &str, to: &str) -> Memory {
    let memory = deletable();
    lose_answer(&memory, from, to);
    memory
}

fn lose_answer(memory: &Memory, from: &str, to: &str) {
    lose_answers(memory, true);
    fill(memory, from, 10);
    for _ in 0..3_000 {
        memory.settle_for(1).unwrap();
        memory.advance(1);
        if balance(memory, to).1 > 0 {
            return;
        }
    }
    panic!("nothing reached {to}");
}

/// Delete pot `id`, fill it with 50 again, and let every lost answer be asked for again.
fn delete_and_use_again(memory: &Memory, id: &str) {
    delete(memory, id);
    fill(memory, id, 50);
    lose_answers(memory, false);
    memory.settle().unwrap();
}

fn receipts(memory: &Memory, at: &Address) -> Json {
    let columns = "json_array(command_id, fingerprint, version, events, reply, token, parts)";
    let sql = format!("SELECT {columns} FROM gesta_receipts ORDER BY version");
    let rows = memory.object_query(at, &sql).unwrap();
    rows.iter()
        .map(|row| match &row[0] {
            SqlValue::Text(text) => serde_json::from_str::<Json>(text).unwrap(),
            other => panic!("{other:?}"),
        })
        .collect()
}

fn gone(command_id: &str) -> HostError {
    HostError::ReceiptDeleted { command_id: command_id.into() }
}

#[test]
fn a_command_resent_after_a_delete_is_refused_with_410_and_records_nothing() {
    let memory = deletable();
    fill(&memory, "a", 10);
    delete(&memory, "a");

    let refused = memory.send(&pot("a"), &filling("a", 10)).unwrap_err();
    assert_eq!(refused, gone("fill-a-10"));
    assert_eq!((refused.status(), refused.retryable()), (410, false));
    // The fingerprint is gone too: another command under the id is answered the same.
    let mut other = filling("a", 11);
    other.meta.command_id = "fill-a-10".into();
    assert_eq!(memory.send(&pot("a"), &other).unwrap_err(), gone("fill-a-10"));
    assert_eq!(balance(&memory, "a"), (json!(0), 1));

    // A new id is taken, and has a receipt as any command's.
    fill(&memory, "a", 20);
    fill(&memory, "a", 20);
    assert_eq!(balance(&memory, "a"), (json!(20), 2));
}

#[test]
fn a_delete_keeps_of_a_receipt_its_id_version_and_event_count_only() {
    let memory = deletable();
    fill(&memory, "a", 10);
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    memory.settle().unwrap();
    delete(&memory, "a");
    let blanked =
        json!([["fill-a-10", "", 1, 1, "null", "", ""], ["m-1", "", 2, 1, "null", "", ""]]);
    assert_eq!(receipts(&memory, &pot("a")), blanked);

    // The next delete blanks what came since, and leaves these as they are.
    fill(&memory, "a", 20);
    let again = memory.rewrite(&pot("a"), &deleting("d2")).unwrap();
    assert!(matches!(again, RewriteResponse::Done { .. }), "{again:?}");
    let blanked = json!([
        ["fill-a-10", "", 1, 1, "null", "", ""],
        ["m-1", "", 2, 1, "null", "", ""],
        ["fill-a-20", "", 3, 1, "null", "", ""],
    ]);
    assert_eq!(receipts(&memory, &pot("a")), blanked);
}

/// A delete does not lengthen the window: the id goes when its receipt would have gone.
#[test]
fn a_blanked_receipt_is_pruned_when_the_receipt_would_have_been() {
    let memory = deletable();
    let window = Limits::default().retention();
    fill(&memory, "a", 10);
    memory.advance(window / 2);
    delete(&memory, "a");
    memory.advance(window / 2 - 1);
    memory.settle_for(0).unwrap();
    assert_eq!(memory.send(&pot("a"), &filling("a", 10)).unwrap_err(), gone("fill-a-10"));

    memory.advance(1);
    memory.settle_for(0).unwrap();
    assert_eq!(receipts(&memory, &pot("a")), json!([]));
    fill(&memory, "a", 10);
    assert_eq!(balance(&memory, "a"), (json!(10), 2), "past the window, the id is new");
}

#[test]
fn a_clients_decision_resent_after_its_primary_was_deleted_moves_nothing_again() {
    let memory = deletable();
    fill(&memory, "a", 10);
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    memory.settle().unwrap();
    delete(&memory, "a");
    fill(&memory, "a", 20);

    let refused = memory.decide(&shift("m-1", "a", &["b"], 4)).unwrap_err();
    assert_eq!(refused, gone("m-1"));
    memory.settle().unwrap();
    assert_eq!(balance(&memory, "a"), (json!(20), 3));
    assert_eq!(balance(&memory, "b"), (json!(4), 1), "never deleted, and paid once");
}

/// A participant that was deleted took its part all the same: the primary holds the receipt.
#[test]
fn a_decision_resent_after_a_participant_was_deleted_answers_its_receipt() {
    let memory = deletable();
    fill(&memory, "a", 10);
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    memory.settle().unwrap();
    delete(&memory, "b");
    let again = accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    assert!(again.duplicate);
    memory.settle().unwrap();
    assert_eq!(balance(&memory, "b"), (json!(0), 1));
}

/// The policy hears no reply, so its decision is delivered: no dead letter.
#[test]
fn a_policys_decision_resent_after_a_delete_is_delivered_and_moves_nothing_again() {
    let memory = answer_lost("cup", "jug");
    delete_and_use_again(&memory, "cup");
    // The first ten, then the fifty that filled the cup again.
    assert_eq!(balance(&memory, "jug"), (json!(60), 2));
    assert_eq!(memory.dead_letters(&spill("cup")).unwrap(), []);
}

#[test]
fn a_policys_timer_resent_after_a_delete_does_not_fire_twice() {
    let memory = answer_lost("kettle", "mug");
    delete_and_use_again(&memory, "mug");
    assert_eq!(balance(&memory, "mug"), (json!(50), 2));
    let drip = Address::new(gesta_core::ObjectKind::Policy, "Drip", "kettle");
    assert_eq!(memory.dead_letters(&drip).unwrap(), []);
}

/// The move was made, and its reply is gone: the saga hears neither a reply nor a rejection, and
/// a dead letter says why, without the command.
#[test]
fn a_sagas_decision_whose_reply_was_deleted_is_dead_lettered_and_not_heard() {
    let memory = answer_lost("tray", "box");
    delete_and_use_again(&memory, "box");
    assert_eq!(balance(&memory, "tray"), (json!(0), 2));
    assert_eq!(balance(&memory, "box"), (json!(50), 2));
    assert_eq!(state(&memory, &sweeper("tray")), json!([]));
    let dead = memory.dead_letters(&sweeper("tray")).unwrap();
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert_eq!(dead[0].error, "Move was applied, and a delete then removed its reply");
    assert_eq!(dead[0].message["payload"], Json::Null);
    assert_eq!(dead[0].target, "Coins.agg:Pot/box");
}

/// A delete long enough to run in the background, crashed before and after each of its steps:
/// whichever way it went, a resend of any command before it applies nothing.
#[test]
fn a_crash_at_any_step_of_a_delete_leaves_no_command_to_apply_twice() {
    let scenario = || {
        let memory = deletable();
        let limits = Limits { segment_rows: 4, refold_pages: 1, ..Limits::default() };
        memory.set_limits(limits).unwrap();
        for n in 1..=10 {
            fill(&memory, "a", n);
        }
        memory.settle().unwrap();
        let answer = memory.rewrite(&pot("a"), &deleting("d1")).unwrap();
        assert!(matches!(answer, RewriteResponse::Accepted { .. }), "{answer:?}");
        memory
    };
    let check = |memory: &Memory, what: &str| {
        for n in 1..=10 {
            // Still there before the last step, blanked after it: never decided again.
            match memory.send(&pot("a"), &filling("a", n)) {
                Ok(CommandResponse::Accepted { receipt }) => assert!(receipt.duplicate, "{what}"),
                Err(error) => assert_eq!(error, gone(&format!("fill-a-{n}")), "{what}"),
                other => panic!("{what}: {other:?}"),
            }
        }
    };
    let calm = scenario();
    let start = calm.steps();
    calm.settle().unwrap();
    let steps = calm.steps() - start;
    assert!(steps > 2, "{steps} steps");
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let memory = scenario();
            memory.crash_at(memory.steps() + step, crash);
            // Between any two steps too, not only at the end.
            while memory.steps() < start + steps {
                let before = memory.steps();
                memory.settle_for(0).unwrap();
                check(&memory, &format!("{crash:?} step {step}"));
                if memory.steps() == before {
                    memory.advance(1_000);
                    if memory.settle().unwrap().alarms == 0 {
                        break;
                    }
                }
            }
            memory.settle().unwrap();
            check(&memory, &format!("{crash:?} step {step}, settled"));
            assert_eq!(balance(&memory, "a"), (json!(0), 10));
            assert_eq!(receipts(&memory, &pot("a")), receipts(&calm, &pot("a")));
        }
    }
}

/// A policy's decision was committed and its answer lost. Its second send races its primary's
/// delete and the next fill: under every schedule, each fill is spilled into the jug once.
#[test]
fn a_resend_racing_a_delete_never_applies_a_decision_twice_under_every_schedule() {
    let explored = Explorer::new(model())
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 400 })
        // Schedules end differently: a delete that comes late takes the second fill too.
        .fingerprint(|_| Ok(Json::Null))
        .check(|memory| {
            let jug = memory.read(&pot("jug")).map_err(|e| e.to_string())?.state;
            match jug == json!(30) {
                true => Ok(()),
                false => Err(format!("fills of 10 and 20 put {jug} in the jug")),
            }
        })
        .explore(|world| {
            lose_answer(world.memory(), "cup", "jug");
            lose_answers(world.memory(), false);
            // The second send is due.
            world.advance(1_000);
            world.delete(&pot("cup"), "d1").unwrap();
            world.send(&pot("cup"), &filling("cup", 20)).unwrap();
        })
        .unwrap();
    println!("a resend racing a delete: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}
