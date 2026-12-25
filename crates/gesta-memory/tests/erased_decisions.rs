//! What an instance keeps of a decision, once a rewrite or a delete has erased its events.

mod notes;

use gesta_core::Address;
use gesta_host::{RewriteRequest, RewriteResponse};
use gesta_memory::{Crash, Faults, Limits, Memory};
use notes::{delete, done, ledger, model_deletable, note, pair, redact, rows, texts};

/// The step of a decision's request that holds the plan, after the one read of its participant.
const HOLD: usize = 1;

/// Every attempt `at` keeps, as stored: `(state, plan)`.
fn attempts(memory: &Memory, at: &Address) -> Vec<(String, String)> {
    let stored = memory.object_query(at, "SELECT state, plan FROM gesta_decisions").unwrap();
    rows(stored)
        .into_iter()
        .map(|row| (row[0].as_str().unwrap().into(), row[1].as_str().unwrap().into()))
        .collect()
}

/// Two ledgers and a decision that noted `secret` at both: `a` its primary, and `b`, which no
/// delivery reaches, so `a` owes it the outcome.
fn owed() -> Memory {
    let memory = Memory::new(model_deletable());
    memory.send(&ledger("a"), &note("1", "plain")).unwrap();
    memory.settle().unwrap();
    memory.set_fault_targets(["Test.agg:Ledger/b"]);
    memory.set_faults(Faults { fail_delivery: 1.0, ..Faults::default() });
    memory.decide(&pair("p-1", "a", "b", "secret")).unwrap();
    memory
}

/// Erase at `id` by `request`, then check that `a` still owes `b` its outcome, and that what it
/// keeps of the attempt holds none of the note.
fn erased(memory: &Memory, id: &str, request: &RewriteRequest) {
    done(memory.rewrite(&ledger(id), request).unwrap());
    let kept = attempts(memory, &ledger("a"));
    let [(state, plan)] = kept.as_slice() else { panic!("one attempt: {kept:?}") };
    assert_eq!(state, "committed");
    assert!(!plan.contains("secret"), "a keeps what {id} erased: {plan}");
}

#[test]
fn a_deleted_primary_keeps_nothing_of_a_decision_whose_outcome_it_still_owes() {
    erased(&owed(), "a", &delete("d-1"));
}

#[test]
fn a_rewritten_primary_keeps_nothing_it_erased_of_a_decision_whose_outcome_it_still_owes() {
    erased(&owed(), "a", &redact("secret", "r-1"));
}

/// The plan holds every part. `b` learns the outcome by asking, so `a` still owes it a delivery
/// when `b` erases its part.
#[test]
fn a_primary_keeps_nothing_a_participant_erased() {
    for request in [delete("d-1"), redact("secret", "r-1")] {
        let memory = owed();
        memory.advance(Limits::default().hold_timeout);
        memory.alarm(&ledger("b")).unwrap();
        assert!(memory.intents().unwrap().is_empty(), "b asked and applied its part");
        erased(&memory, "b", &request);
    }
}

/// An attempt aborted since its participant moved: its events were never recorded, so no rewrite
/// would find them.
#[test]
fn a_primary_keeps_nothing_of_an_aborted_attempt() {
    let memory = Memory::new(model_deletable());
    memory.send(&ledger("a"), &note("1", "plain")).unwrap();
    memory.crash_at(memory.steps() + HOLD, Crash::After);
    memory.decide(&pair("p-1", "a", "b", "secret")).unwrap_err();
    memory.send(&ledger("b"), &note("2", "plain")).unwrap();
    memory.set_fault_targets(["Test.agg:Ledger/b"]);
    memory.set_faults(Faults { fail_delivery: 1.0, ..Faults::default() });
    memory.advance(Limits::default().finish_after);
    memory.alarm(&ledger("a")).unwrap();

    let kept = attempts(&memory, &ledger("a"));
    let [(state, plan)] = kept.as_slice() else { panic!("one attempt: {kept:?}") };
    assert_eq!(state, "aborted");
    assert!(!plan.contains("secret"), "a keeps an aborted attempt's events: {plan}");
}

/// A build from before plans were blanked at the outcome left them in place. The next rewrite or
/// delete of the primary blanks them, one that changes nothing included.
#[test]
fn a_plan_an_older_build_kept_is_blanked_by_the_next_erasure() {
    for request in [delete("d-1"), redact("secret", "r-1"), redact("absent", "r-2")] {
        let memory = owed();
        let older = r#"UPDATE gesta_decisions SET plan = '{"parts":["secret"]}'"#;
        memory.object_query(&ledger("a"), older).unwrap();
        erased(&memory, "a", &request);
    }
}

/// The outcome still reaches a participant once the primary is erased, and the row goes with it.
/// Crashes before and after every step converge.
#[test]
fn an_erased_primary_still_settles_its_decision_through_a_crash_at_any_step() {
    let run = |crash: Option<(usize, Crash)>, request: &RewriteRequest| {
        let memory = owed();
        memory.set_faults(Faults::default());
        // A page of one row: the rewrite runs in steps of its own.
        memory.set_limits(Limits { segment_rows: 1, ..Limits::default() }).unwrap();
        let start = memory.steps();
        if let Some((step, crash)) = crash {
            memory.crash_at(start + step, crash);
        }
        let sent = memory.rewrite(&ledger("a"), request).unwrap();
        assert!(matches!(sent, RewriteResponse::Accepted { .. }), "{sent:?}");
        memory.settle().unwrap();
        done(memory.rewrite(&ledger("a"), request).unwrap());
        assert_eq!(attempts(&memory, &ledger("a")), []);
        assert!(memory.intents().unwrap().is_empty());
        assert_eq!(texts(&memory, "b"), ["secret"], "b keeps its own part");
        (memory.steps() - start, memory.read(&ledger("a")).unwrap().version, texts(&memory, "a"))
    };
    for request in [delete("d-1"), redact("secret", "r-1")] {
        let (steps, version, left) = run(None, &request);
        assert!(!left.contains(&"secret".into()), "{left:?}");
        for step in 0..steps {
            for crash in [Crash::Before, Crash::After] {
                let crashed = run(Some((step, crash)), &request);
                assert_eq!((crashed.1, &crashed.2), (version, &left), "{crash:?} step {step}");
            }
        }
    }
}
