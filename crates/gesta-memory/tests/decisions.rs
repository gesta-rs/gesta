//! Decisions: one command decided against several aggregate instances, committed at all of them
//! or at none ([`gesta_core::Decision`]). The primary reads, decides and holds; each
//! participant prepares; the primary commits; outcomes travel in lanes of their own.

mod coins;

use coins::*;
use gesta_core::{
    Binding, Compaction, Envelope, Json, Model, Projection, ProjectionOf, RollUp, SendMeta, Sql,
    bindings::Sqlite,
};
use gesta_host::{
    CommandRequest, CommandResponse, DecisionPlan, Finished, Hold, HostError, InstanceRead, Limits,
    Object, PrepareAnswer, ReadAnswer, Receipt, SealKeys, Sender, Token, TokenKeys, Verdict,
    observe::{Fact, Operation, Outcome, Warning},
};
use gesta_memory::{Bounds, Crash, Explorer, JournalEntry, Memory, SqliteConn, Story, World};
use serde_json::json;

// ---------------------------------------------------------------------------------------------
// Inline: a story's decision runs every step at once.
// ---------------------------------------------------------------------------------------------

#[test]
fn a_decision_records_on_every_instance_it_involves_and_answers_one_receipt() {
    let memory = memory();
    fill(&memory, "a", 10);
    fill(&memory, "b", 1);

    let receipt = accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));

    assert_eq!(receipt.reply, json!([6, 5]));
    assert_eq!(receipt.command_id, "m-1");
    let parts: Vec<_> = receipt.parts.iter().map(|p| (p.stream.to_string(), p.version)).collect();
    assert_eq!(parts, vec![("Pot/a".to_string(), 2), ("Pot/b".to_string(), 2)]);
    assert_eq!(balance(&memory, "a"), (json!(6), 2), "the primary's part, at the commit point");
    assert_eq!(held(&memory), (1, 1), "b holds its intent until its outcome arrives");
    memory.settle().expect("settle");
    assert_eq!(balance(&memory, "b"), (json!(5), 2));
    assert_eq!(held(&memory), (0, 0), "nothing is held once every outcome is delivered");
}

#[test]
fn the_primary_is_the_instance_whose_name_sorts_first_whatever_the_order_named() {
    let memory = memory();
    fill(&memory, "z", 10);

    let receipt = accepted(memory.decide(&shift("m-1", "z", &["c", "m"], 2)));

    assert_eq!(receipt.stream.to_string(), "Pot/c", "the receipt's own part is the primary's");
    let streams: Vec<_> = receipt.parts.iter().map(|p| p.stream.to_string()).collect();
    assert_eq!(streams, ["Pot/c", "Pot/m", "Pot/z"]);
    assert_eq!(receipt.reply, json!([6, 2, 2]));
}

#[test]
fn a_rejection_writes_nothing_at_any_instance() {
    let memory = memory();
    fill(&memory, "a", 3);
    fill(&memory, "b", 1);

    let response = memory.decide(&shift("m-1", "a", &["b"], 5)).expect("answered");

    assert_eq!(response, CommandResponse::Rejected { rejection: json!("short by 2") });
    assert_eq!(balance(&memory, "a"), (json!(3), 1));
    assert_eq!(balance(&memory, "b"), (json!(1), 1));
    memory.settle().expect("settle");
    assert_eq!(held(&memory), (0, 0));
}

#[test]
fn a_resend_answers_the_stored_receipt_and_records_nothing_again() {
    let memory = memory();
    fill(&memory, "a", 10);
    let first = accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    memory.settle().expect("settle");

    let again = accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));

    assert!(again.duplicate);
    assert_eq!(Receipt { duplicate: false, ..again }, first);
    assert_eq!(balance(&memory, "a"), (json!(6), 2));
    assert_eq!(balance(&memory, "b"), (json!(4), 1));
}

#[test]
fn a_command_id_reused_for_another_decision_is_refused() {
    let memory = memory();
    fill(&memory, "a", 10);
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));

    let response = memory.decide(&shift("m-1", "a", &["b"], 5)).expect("answered");

    assert_eq!(response, CommandResponse::CommandIdReused { command_id: "m-1".into() });
}

#[test]
fn an_instance_never_written_reads_as_initial_and_is_created_by_its_part() {
    let memory = memory();
    fill(&memory, "a", 10);

    accepted(memory.decide(&shift("m-1", "a", &["new"], 4)));
    memory.settle().expect("settle");

    assert_eq!(balance(&memory, "new"), (json!(4), 1));
}

#[test]
fn a_decision_over_three_instances_commits_at_all_three() {
    let memory = memory();
    fill(&memory, "a", 10);

    let receipt = accepted(memory.decide(&shift("m-1", "a", &["b", "c"], 3)));

    assert_eq!(receipt.reply, json!([4, 3, 3]));
    memory.settle().expect("settle");
    assert_eq!(balance(&memory, "a"), (json!(4), 3), "a fill and an `Out` to each");
    assert_eq!(balance(&memory, "b"), (json!(3), 1));
    assert_eq!(balance(&memory, "c"), (json!(3), 1));
    assert_eq!(held(&memory), (0, 0));
}

#[test]
fn involving_more_instances_than_the_limit_is_refused_with_400() {
    let memory = memory();
    let to: Vec<String> = (0..16).map(|n| format!("t{n}")).collect();
    let to: Vec<&str> = to.iter().map(String::as_str).collect();

    let error = memory.decide(&shift("m-1", "a", &to, 0)).expect_err("refused");

    assert_eq!(error, HostError::TooManyParticipants { participants: 17, limit: 16 });
    assert_eq!(error.status(), 400);
}

fn shift_of(from: &str, to: &str, n: i64) -> Shift {
    Shift { from: from.into(), to: vec![to.into()], n }
}

#[test]
fn a_storys_decision_asserts_its_reply_and_the_events_of_every_part() {
    Story::new(model())
        .given::<Pot>("a", [Coins::In { n: 10 }])
        .decide::<Move>(shift_of("a", "b", 4))
        .then_reply(vec![6, 4])
        .then_events::<Pot>("a", [Coins::Out { n: 4 }])
        .then_events::<Pot>("b", [Coins::In { n: 4 }]);
}

#[test]
#[should_panic(
    expected = "Pot/b committed [{\"n\":4,\"type\":\"In\"}] (assert them with then_events)"
)]
fn a_storys_decision_fails_with_a_part_left_unasserted() {
    Story::new(model())
        .given::<Pot>("a", [Coins::In { n: 10 }])
        .decide::<Move>(shift_of("a", "b", 4))
        .then_reply(vec![6, 4])
        .then_events::<Pot>("a", [Coins::Out { n: 4 }]);
}

#[test]
fn a_storys_decision_is_rejected_whole_and_a_resend_answers_its_receipt() {
    Story::new(model())
        .given::<Pot>("a", [Coins::In { n: 1 }])
        .decide::<Move>(shift_of("a", "b", 4))
        .then_rejected("short by 3".to_string())
        .then_events::<Pot>("a", [])
        .then_events::<Pot>("b", [])
        .decide_as::<Move>("m-1", shift_of("a", "b", 1))
        .then_reply(vec![0, 1])
        .then_events::<Pot>("a", [Coins::Out { n: 1 }])
        .then_events::<Pot>("b", [Coins::In { n: 1 }])
        .decide_as::<Move>("m-1", shift_of("a", "b", 1))
        .then_duplicate()
        .then_reply(vec![0, 1]);
}

// ---------------------------------------------------------------------------------------------
// Holds: an attempt whose request ended before its outcome.
// ---------------------------------------------------------------------------------------------

/// The steps of an inline decision over `a` and `b`, in order: read `b`, hold at `a`, prepare
/// `b`, commit at `a`.
const HOLD: usize = 1;
const COMMIT: usize = 3;

/// A memory whose next decision's request dies `crash` step `step` of the protocol, counted
/// from now.
fn crashing(memory: &Memory, step: usize, crash: Crash) {
    memory.crash_at(memory.steps() + step, crash);
}

#[test]
fn a_held_instance_refuses_commands_reads_and_prepares_with_a_retryable_503() {
    let memory = memory();
    fill(&memory, "a", 10);
    crashing(&memory, HOLD, Crash::After);

    let error = memory.decide(&shift("m-1", "a", &["b"], 4)).expect_err("the request died");
    assert_eq!(error, HostError::Pending { command_id: "m-1".into() });
    assert_eq!(held(&memory), (1, 0), "the primary holds the attempt");

    let refused = memory.send(
        &pot("a"),
        &CommandRequest {
            command: "Fill".into(),
            payload: json!({ "n": 1 }),
            meta: SendMeta { command_id: "fill-again".into(), ..SendMeta::default() },
        },
    );
    let error = refused.expect_err("held");
    assert_eq!(error, HostError::Held { object: "Coins.agg:Pot/a".into() });
    assert_eq!(error.status(), 503);
    assert!(error.retryable());

    let resent = memory.decide(&shift("m-1", "a", &["b"], 4)).expect_err("still held");
    assert_eq!(resent, HostError::Pending { command_id: "m-1".into() });

    let other = memory.decide(&shift("m-2", "a", &["c"], 1)).expect_err("contended");
    assert!(matches!(other, HostError::Contended { attempts: 8, .. }), "{other:?}");
}

/// One event that carries a pot's balance.
struct Lump;

impl Compaction for Lump {
    const NAME: &'static str = "Lump";
    type Of = Pot;

    fn roll_up(balance: &i64, _: &RollUp<'_>) -> Vec<Coins> {
        vec![Coins::In { n: *balance }]
    }
}

/// A decision holds an instance at a version. A roll-up would move it: it is refused at the
/// primary and at a participant alike, and a compaction by count waits for the outcome.
#[test]
fn a_held_instance_is_not_rolled_up() {
    for after in [None, Some(2)] {
        let model = Model::builder("Coins")
            .aggregate::<Pot>(|a| a.handles::<Fill>())
            .decision::<Move>(|d| d.reads::<Pot>())
            .compaction::<Lump>(|c| match after {
                Some(events) => c.after_events(events),
                None => c,
            });
        let memory = Memory::new(model.build().expect("valid model"));
        for id in ["a", "b"] {
            fill(&memory, id, 12);
            fill(&memory, id, 8);
        }
        // `b` has prepared, and `a` has yet to commit.
        crashing(&memory, COMMIT, Crash::Before);
        memory.decide(&shift("m-1", "a", &["b"], 4)).expect_err("the request died");
        assert_eq!(held(&memory), (1, 1));
        for id in ["a", "b"] {
            let error = memory.compact(&pot(id)).expect_err("held");
            assert!(matches!(error, HostError::Held { .. }), "{error}");
            assert_eq!(balance(&memory, id), (json!(20), 2));
        }
        memory.settle().expect("settle");
        for (id, left) in [("a", 16), ("b", 24)] {
            memory.compact(&pot(id)).expect("free again");
            memory.settle().expect("settle");
            assert_eq!(balance(&memory, id).0, json!(left));
            let status = memory.compaction_status(&pot(id)).expect("status");
            assert_eq!((status.floor, status.error), (status.base, None), "{id}, by {after:?}");
        }
    }
}

#[test]
fn the_primarys_decide_job_finishes_an_attempt_its_request_left() {
    let memory = memory();
    fill(&memory, "a", 10);
    let memory = memory.with_observations();
    crashing(&memory, HOLD, Crash::After);
    memory.decide(&shift("m-1", "a", &["b"], 4)).expect_err("the request died");

    memory.settle().expect("settle");

    assert_eq!(held(&memory), (0, 0));
    assert_eq!(balance(&memory, "a"), (json!(6), 2));
    assert_eq!(balance(&memory, "b"), (json!(4), 1));
    let receipt = accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    assert!(receipt.duplicate);
    assert_eq!(receipt.reply, json!([6, 4]));
    let facts = memory.take_observations();
    let attempts: Vec<_> = facts
        .iter()
        .filter_map(|r| match r.fact {
            Fact::Attempts { recovery, count } => Some((recovery, count)),
            _ => None,
        })
        .collect();
    assert_eq!(attempts, [(false, 1), (true, 1), (false, 1)]);
    let recovered = facts.iter().filter_map(|r| match r.fact {
        Fact::Progress { job: gesta_host::driver::Job::Decisions, outcome, .. } => Some(outcome),
        _ => None,
    });
    assert!(recovered.eq([Outcome::Succeeded]));
    let requests: Vec<_> = facts
        .iter()
        .filter_map(|r| match r.fact {
            Fact::Operation { operation: Operation::Decision, outcome, .. } => Some(outcome),
            _ => None,
        })
        .collect();
    assert_eq!(requests, [Outcome::Pending, Outcome::Duplicate]);
    let appends: Vec<_> = facts
        .iter()
        .filter_map(|r| match r.fact {
            Fact::Commit { events, .. } if events > 0 => Some(events),
            _ => None,
        })
        .collect();
    assert_eq!(appends, [1, 1]);
}

#[test]
fn a_request_that_dies_after_the_commit_point_finds_its_receipt_on_resend() {
    let memory = memory();
    fill(&memory, "a", 10);
    crashing(&memory, COMMIT, Crash::After);
    memory.decide(&shift("m-1", "a", &["b"], 4)).expect_err("the request died");

    assert_eq!(balance(&memory, "a"), (json!(6), 2), "the commit point passed");
    let receipt = accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    assert_eq!(receipt.reply, json!([6, 4]));
    memory.settle().expect("settle");
    assert_eq!(balance(&memory, "b"), (json!(4), 1));
    assert_eq!(held(&memory), (0, 0));
}

struct Ledger;

impl Projection for Ledger {
    const NAME: &'static str = "Ledger";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = Binding::new("DB");
    const SETUP: &'static [&'static str] =
        &["CREATE TABLE IF NOT EXISTS entries (pot TEXT NOT NULL)"];
}

impl ProjectionOf<Pot> for Ledger {
    fn project(event: &Envelope<Coins>, sql: &mut Sql) {
        sql.exec("INSERT INTO entries (pot) VALUES (?1)", [event.stream.id.as_str().into()]);
    }
}

fn projected() -> Model {
    Model::builder("Coins")
        .aggregate::<Pot>(|a| a.handles::<Fill>())
        .decision::<Move>(|d| d.reads::<Pot>())
        .projection::<Ledger>(|p| p.of::<Pot>())
        .view::<Total>(|v| v.of::<Pot>())
        .build()
        .unwrap()
}

fn ledger(memory: &Memory) -> Vec<Json> {
    memory.query("DB", "SELECT pot FROM entries ORDER BY rowid", []).unwrap()
}

#[test]
fn projected_waits_for_the_participant_to_install_its_part_even_with_an_empty_outbox() {
    for existing in [false, true] {
        let memory = Memory::new(projected());
        fill(&memory, "a", 10);
        if existing {
            fill(&memory, "b", 1);
        }
        memory.settle().unwrap();
        memory.set_fault_targets(["Coins.agg:Pot/b"]);
        memory.set_faults(gesta_memory::Faults { fail_delivery: 1.0, ..Default::default() });
        let receipt = accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
        let token = Token::decode(&receipt.token).unwrap();
        memory.alarm(&pot("a")).unwrap();
        assert!(!memory.projected("Ledger", &token).unwrap().caught_up);
        assert_eq!(held(&memory), (1, 1));
        assert_eq!(ledger(&memory).last(), Some(&json!({ "pot": "a" })));

        memory.set_faults(gesta_memory::Faults::default());
        memory.settle().unwrap();
        assert!(memory.projected("Ledger", &token).unwrap().caught_up);
        assert_eq!(ledger(&memory).last(), Some(&json!({ "pot": "b" })));
    }
}

#[test]
fn both_parts_of_a_decision_wait_for_the_clients_projection_dependency() {
    let memory = Memory::new(projected());
    fill(&memory, "a", 10);
    memory.settle().unwrap();
    let first = accepted(memory.send(&pot("z"), &fill_request(7)));
    let mut request = shift("m-1", "a", &["b"], 4);
    request.meta.after = first.token;
    let receipt = accepted(memory.decide(&request));
    memory.alarm(&pot("a")).unwrap();
    memory.alarm(&pot("b")).unwrap();
    assert_eq!(ledger(&memory), [json!({ "pot": "a" })]);
    let token = Token::decode(&receipt.token).unwrap();
    assert!(memory.projected("Ledger", &token).unwrap().caught_up);
    let rows = ledger(&memory);
    assert_eq!(rows[1], json!({ "pot": "z" }));
    assert_eq!(rows.len(), 4);
}

#[test]
fn a_retired_token_cannot_start_a_decision_or_run_a_readers_alarms() {
    Explorer::new(projected())
        .limits(Limits {
            directory: gesta_core::directory::Shape { depth: 0, leaf: 256 },
            ..Limits::default()
        })
        .bounds(Bounds { deviations: 0, faults: 0, crashes: 0, depth: 100 })
        .explore(|world| {
            let memory = world.memory();
            let first = accepted(memory.send(&pot("a"), &fill_request(10)));
            let old = Token::decode(&first.token).unwrap();
            memory.set_token_keys(TokenKeys::new(&"Q".repeat(43), &[]).unwrap());
            let before = (memory.steps(), memory.pending().unwrap(), memory.now());
            let mut request = shift("m-1", "a", &["b"], 4);
            request.meta.after = first.token;
            assert_eq!(memory.decide(&request), Err(HostError::InvalidToken));
            assert_eq!(world.decide_once(&request), Err(HostError::InvalidToken));
            assert_eq!(world.decide(&request), Err(HostError::InvalidToken));
            assert!(matches!(world.read_after(&total(), &old), Err(HostError::InvalidToken)));
            assert!(matches!(
                memory.projected("Ledger", &old),
                Err(gesta_memory::MemoryError::Host(HostError::InvalidToken))
            ));
            assert_eq!((memory.steps(), memory.pending().unwrap(), memory.now()), before);
            assert_eq!(held(memory), (0, 0));
        })
        .unwrap();
}

#[test]
fn a_participant_whose_outcome_is_late_asks_the_primary_and_applies_the_answer() {
    let memory = memory();
    fill(&memory, "a", 10);
    // Every delivery to b fails, its outcome included, until b asks.
    memory.set_fault_targets(["Coins.agg:Pot/b"]);
    memory.set_faults(gesta_memory::Faults { fail_delivery: 1.0, ..Default::default() });
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    assert_eq!(held(&memory), (1, 1));

    memory.advance(Limits::default().hold_timeout);
    memory.alarm(&pot("b")).expect("b's ask");

    assert_eq!(balance(&memory, "b"), (json!(4), 1));
    assert_eq!(held(&memory), (1, 0), "b applied the answer; a still owes it the outcome");
    memory.set_faults(gesta_memory::Faults::default());
    memory.settle().expect("settle");
    assert_eq!(held(&memory), (0, 0));
    assert_eq!(balance(&memory, "b"), (json!(4), 1), "the late outcome changes nothing");
}

#[test]
fn crashes_before_and_after_every_step_converge_to_the_uncrashed_result() {
    for to in [&["b"][..], &["b", "c"][..]] {
        let reference = memory();
        fill(&reference, "a", 10);
        accepted(reference.decide(&shift("m-1", "a", to, 3)));
        reference.settle().expect("settle");
        let expected = reference.fingerprint().expect("fingerprint");

        let probe = memory();
        fill(&probe, "a", 10);
        let start = probe.steps();
        let _ = probe.decide(&shift("m-1", "a", to, 3));
        probe.settle().expect("settle");
        let steps = probe.steps() - start;

        for step in 0..steps {
            for crash in [Crash::Before, Crash::After] {
                let memory = memory();
                fill(&memory, "a", 10);
                crashing(&memory, step, crash);
                let _ = memory.decide(&shift("m-1", "a", to, 3));
                memory.settle().expect("settle");
                // The client sends again until it has its receipt.
                let receipt = accepted(memory.decide(&shift("m-1", "a", to, 3)));
                assert_eq!(receipt.reply, json!([10 - 3 * to.len() as i64, 3, 3][..=to.len()]));
                memory.settle().expect("settle");
                assert_eq!(held(&memory), (0, 0), "{to:?}, step {step} {crash:?}");
                assert_eq!(
                    memory.fingerprint().expect("fingerprint"),
                    expected,
                    "{to:?}, step {step} of {steps} {crash:?}"
                );
            }
        }
    }
}

#[test]
fn a_participant_whose_version_moved_since_the_read_aborts_the_attempt_and_a_resend_retries() {
    let memory = memory().with_observations();
    fill(&memory, "a", 10);
    crashing(&memory, HOLD, Crash::After);
    memory.decide(&shift("m-1", "a", &["b"], 4)).expect_err("the request died");
    // b is not held yet: only its prepare holds it.
    fill(&memory, "b", 7);

    memory.settle().expect("settle");

    assert_eq!(held(&memory), (0, 0), "b's prepare conflicted and the job aborted");
    assert_eq!(
        memory.take_observations().iter().filter(|r| r.fact == Fact::PrepareConflict).count(),
        1
    );
    assert_eq!(balance(&memory, "a"), (json!(10), 1));
    assert_eq!(balance(&memory, "b"), (json!(7), 1));
    let receipt = accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    assert!(!receipt.duplicate, "a new attempt");
    assert_eq!(receipt.reply, json!([6, 11]));
}

/// A participant records its part once the primary committed, even past `max_commit_bytes`: it
/// must not refuse what was decided. The journal says so.
#[test]
fn a_participants_part_is_recorded_past_the_commit_cap_with_a_warning() {
    let memory = memory().with_observations();
    fill(&memory, "a", 200);
    accepted(memory.decide(&scatter("m-1", "a", "b", 200)));
    // The primary has committed; `b` has its intent. Now nothing may grow an object.
    memory.set_limits(Limits { max_commit_bytes: 0, ..Limits::default() }).unwrap();
    memory.settle().unwrap();

    assert_eq!(balance(&memory, "b"), (json!(200), 200));
    let warned: Vec<_> = memory
        .journal()
        .into_iter()
        .filter_map(|entry| match entry {
            JournalEntry::OversizedParts { object, count } => Some((object, count)),
            _ => None,
        })
        .collect();
    assert_eq!(warned, [("Coins.agg:Pot/b".to_string(), 1)]);
    let warnings: Vec<_> = memory
        .take_observations()
        .iter()
        .filter_map(|r| match r.fact {
            Fact::Warning { kind, count } => Some((kind, count)),
            _ => None,
        })
        .collect();
    assert_eq!(warnings, [(Warning::OversizedParts, 1)]);
    assert_eq!(held(&memory), (0, 0));
}

#[test]
fn an_outcome_lane_is_retried_for_as_long_as_it_takes_and_never_dead_lettered() {
    let memory = memory();
    let a_year = 365 * 24 * 60 * 60 * 1_000;
    memory
        .set_limits(Limits { max_attempts: 3, hold_timeout: a_year, ..Limits::default() })
        .expect("limits");
    fill(&memory, "a", 10);
    memory.set_fault_targets(["Coins.agg:Pot/b"]);
    memory.set_faults(gesta_memory::Faults { fail_delivery: 1.0, ..Default::default() });
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));

    memory.settle_for(60 * 60 * 1_000).expect("an hour of failed deliveries");

    assert!(memory.dead_letters(&pot("a")).expect("dead letters").is_empty());
    assert_eq!(held(&memory), (1, 1), "b is still held, its outcome still on its way");
    memory.set_faults(gesta_memory::Faults::default());
    memory.settle().expect("settle");
    assert_eq!(balance(&memory, "b"), (json!(4), 1));
    assert_eq!(held(&memory), (0, 0));
}

// ---------------------------------------------------------------------------------------------
// Under every schedule: the explorer runs each call of an attempt as a step of its own, with
// faults and crashes, and checks after every step and at the end.
// ---------------------------------------------------------------------------------------------

/// After every step: an intent names an attempt its primary still keeps (held, or with outcomes
/// on their way), and no instance takes part in two undecided attempts.
fn intents_name_attempts(memory: &Memory) -> Result<(), String> {
    let decisions = memory.decisions().map_err(|error| error.to_string())?;
    let intents = memory.intents().map_err(|error| error.to_string())?;
    for (object, tx) in &intents {
        if !decisions.iter().any(|(_, kept, _)| kept == tx) {
            return Err(format!("{object} holds an intent for {tx}, which no primary keeps"));
        }
    }
    for (object, _) in &intents {
        let held =
            decisions.iter().filter(|(primary, _, state)| primary == object && state == "held");
        if held.count() > 0 {
            return Err(format!("{object} holds an intent and an attempt of its own"));
        }
    }
    Ok(())
}

/// At the end: nothing held, and every pot as given.
fn settled_at(expected: &'static [(&'static str, i64)]) -> impl Fn(&Memory) -> Result<(), String> {
    move |memory| {
        let (decisions, intents) = held(memory);
        if (decisions, intents) != (0, 0) {
            return Err(format!("{decisions} attempts and {intents} intents left"));
        }
        for (id, want) in expected {
            let (state, _) = balance(memory, id);
            if state != json!(want) {
                return Err(format!("pot {id} holds {state}, not {want}"));
            }
        }
        Ok(())
    }
}

/// What converges: each pot's balance and version. The order of two decisions' events at a pot
/// they share depends on the schedule.
fn balances(ids: &'static [&'static str]) -> impl Fn(&Memory) -> Result<Json, String> {
    move |memory| {
        let pots = ids.iter().map(|id| {
            let (state, version) = balance(memory, id);
            json!([id, state, version])
        });
        Ok(Json::Array(pots.collect()))
    }
}

fn filled(world: &World<'_>, pots: &[(&str, i64)]) {
    for (id, n) in pots {
        fill(world.memory(), id, *n);
    }
    world.memory().settle().expect("settle");
}

#[test]
fn two_decisions_that_share_an_instance_each_commit_whole_under_every_schedule() {
    let explored = Explorer::new(model())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 1, depth: 400 }.with_env())
        .invariant(intents_name_attempts)
        .check(settled_at(&[("a", 6), ("b", 11), ("c", 13)]))
        .fingerprint(balances(&["a", "b", "c"]))
        .explore(|world| {
            filled(world, &[("a", 10), ("b", 10), ("c", 10)]);
            // The first request ends once it holds, so the second races its prepare and outcome.
            let first = world.decide_once(&shift("m-1", "a", &["b"], 4));
            assert!(matches!(first, Err(HostError::Pending { .. })), "{first:?}");
            let second = accepted(world.decide(&shift("m-2", "b", &["c"], 3)));
            assert_eq!(second.parts.len(), 2);
            let first = accepted(world.decide(&shift("m-1", "a", &["b"], 4)));
            assert_eq!(first.parts.len(), 2);
        })
        .unwrap();
    println!("two decisions: {explored}");
    assert!(explored.schedules > 50, "{explored}");
}

#[test]
fn a_decision_over_three_instances_racing_a_command_commits_whole_under_every_schedule() {
    let explored = Explorer::new(model())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 1, depth: 400 }.with_env())
        .invariant(intents_name_attempts)
        .check(settled_at(&[("a", 4), ("b", 3), ("c", 8)]))
        .fingerprint(balances(&["a", "b", "c"]))
        .explore(|world| {
            filled(world, &[("a", 10)]);
            let moved = world.decide_once(&shift("m-1", "a", &["b", "c"], 3));
            assert!(matches!(moved, Err(HostError::Pending { .. })), "{moved:?}");
            // Refused while c is held, then sent again: before or after the decision's part.
            let request = CommandRequest {
                command: "Fill".into(),
                payload: json!({ "n": 5 }),
                meta: SendMeta { command_id: "fill-c".into(), ..SendMeta::default() },
            };
            let filled = world.send(&pot("c"), &request);
            assert!(matches!(filled, Ok(CommandResponse::Accepted { .. })), "{filled:?}");
            let moved = accepted(world.decide(&shift("m-1", "a", &["b", "c"], 3)));
            assert_eq!(moved.parts.len(), 3);
        })
        .unwrap();
    println!("three instances: {explored}");
    assert!(explored.schedules > 50, "{explored}");
}

// ---------------------------------------------------------------------------------------------
// At the objects themselves, each with storage of its own: what a primary answers about
// attempts it settled, or never kept.
// ---------------------------------------------------------------------------------------------

const NOW: gesta_core::Millis = 1_767_225_600_000;

fn fill_request(n: i64) -> CommandRequest {
    CommandRequest {
        command: "Fill".into(),
        payload: json!({ "n": n }),
        meta: SendMeta { command_id: format!("fill-{n}"), ..SendMeta::default() },
    }
}

/// Pots `a` (filled with 10) and `b`, and the attempt that moves 4 from a to b, held at a and
/// prepared at b.
struct Held {
    a: Object,
    at_a: SqliteConn,
    b: Object,
    at_b: SqliteConn,
    plan: DecisionPlan,
}

fn held_attempt() -> Held {
    let model = std::sync::Arc::new(model());
    let a = Object::from_name(model.clone(), "Coins.agg:Pot/a").expect("a");
    let b = Object::from_name(model, "Coins.agg:Pot/b").expect("b");
    let at_a = SqliteConn::open_in_memory().expect("a's storage");
    let at_b = SqliteConn::open_in_memory().expect("b's storage");
    a.handle(&at_a, &fill_request(10), NOW).expect("fill");
    let ReadAnswer::Read { state, version, hlc } = b.decision_read(&at_b, NOW).expect("read").value
    else {
        panic!("b is held");
    };
    let reads = [InstanceRead { object: "Coins.agg:Pot/b".into(), state, version, hlc }];
    let request = shift("m-1", "a", &["b"], 4);
    let held =
        a.hold_decision(&at_a, &request, Some(&reads), Sender::Client(&SealKeys::default()), NOW);
    let Hold::Planned(plan) = held.expect("hold").value else { panic!("not planned") };
    for prepare in plan.prepares() {
        let prepared = b.prepare_decision(&at_b, &prepare, NOW).expect("prepare").value;
        assert_eq!(prepared, PrepareAnswer::Prepared);
    }
    Held { a, at_a, b, at_b, plan }
}

#[test]
fn an_abort_after_the_commit_point_changes_nothing() {
    let Held { a, at_a, plan, .. } = held_attempt();
    let committed = a.commit_decision(&at_a, &plan.tx, NOW).expect("commit").value;
    assert!(matches!(committed, Finished::Committed(_)), "{committed:?}");

    // A request that lost the commit's answer, or the decide job, aborts the attempt.
    a.abort_decision(&at_a, &plan.tx, NOW).expect("abort");

    assert_eq!(a.decision_outcome(&at_a, &plan.tx).expect("outcome"), Verdict::Committed);
    let again = a.commit_decision(&at_a, &plan.tx, NOW).expect("commit again").value;
    assert!(matches!(again, Finished::Committed(_)), "the receipt, again: {again:?}");
}

#[test]
fn an_intent_whose_primary_does_not_keep_its_attempt_is_let_go_when_it_asks() {
    let Held { b, at_b, plan, .. } = held_attempt();
    // The primary as it is once it has forgotten the attempt: storage with no row for it, in
    // an isolate of its own.
    let a = Object::from_name(std::sync::Arc::new(model()), "Coins.agg:Pot/a").expect("a");
    let forgotten = SqliteConn::open_in_memory().expect("storage");
    a.handle(&forgotten, &fill_request(10), NOW).expect("fill");

    let verdict = a.decision_outcome(&forgotten, &plan.tx).expect("outcome");
    assert_eq!(verdict, Verdict::Aborted);
    b.answer_ask(&at_b, &plan.tx, verdict, NOW).expect("answer");

    assert!(b.intents(&at_b).expect("intents").is_empty());
    let read = b.decision_read(&at_b, NOW).expect("read").value;
    assert!(matches!(read, ReadAnswer::Read { version: 0, .. }), "nothing applied: {read:?}");
}

#[test]
fn a_typed_decision_answers_its_reply_its_rejection_and_on_a_resend_its_receipt() {
    use gesta_host::{Domain, DomainExt, Sent};
    let memory = Memory::new(model());
    fill(&memory, "a", 5);
    let command = Shift { from: "a".into(), to: vec!["b".into()], n: 2 };

    let sent = pollster::block_on(DomainExt::decide::<Move>(&memory, &command, "m-1"));
    let Ok(Sent::Accepted { reply, receipt }) = sent else { panic!("{sent:?}") };
    assert_eq!(reply, vec![3, 2]);
    assert_eq!(receipt.parts.len(), 2, "{receipt:?}");

    let again = pollster::block_on(DomainExt::decide::<Move>(&memory, &command, "m-1"));
    let Ok(Sent::Accepted { receipt: resent, .. }) = again else { panic!("{again:?}") };
    assert!(resent.duplicate, "{resent:?}");
    assert_eq!(gesta_host::Receipt { duplicate: false, ..resent }, receipt);

    // `b` holds its intent until its outcome is delivered.
    memory.settle().expect("settle");
    let short = Shift { n: 9, ..command };
    let refused = pollster::block_on(DomainExt::decide::<Move>(&memory, &short, "m-2"));
    let Ok(Sent::Rejected(why)) = refused else { panic!("{refused:?}") };
    assert_eq!(why, "short by 6");

    // The untyped call answers what the typed one decoded.
    let untyped = pollster::block_on(Domain::decision(&memory, &shift("m-1", "a", &["b"], 2)));
    let Ok(CommandResponse::Accepted { receipt: answered }) = untyped else {
        panic!("{untyped:?}")
    };
    assert_eq!(gesta_host::Receipt { duplicate: false, ..answered }, receipt);
}
