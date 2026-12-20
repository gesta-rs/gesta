//! Closing a rewrite run fences late listings at each leaf, not at the run object.

use std::{cell::Cell, rc::Rc};

use gesta_core::{
    Address, Control, Json, Message, Model, Rewrite, Rewritten, Stored, directory::Shape,
};
use gesta_host::{HostError, RunState, RunStatus};
use gesta_memory::{Bounds, Crash, Explorer, Faults, Limits, Memory};
use serde_json::json;

use super::notes::{Ledger, Note, Noted, Redact, ledger, note, take_notes, texts};
use super::{ROOT_ONLY, model, model_with_digest, secret, value_at};

/// JSON null is a real input. Accidentally poking a ledger without an input drops its history.
struct DropNotes;

impl Rewrite for DropNotes {
    const NAME: &'static str = "DropNotes";
    type Of = Ledger;
    type Input = ();

    fn rewrite(_: &Stored<'_, Ledger>, _: &()) -> Rewritten<Noted> {
        Rewritten::Drop
    }
}

fn ledgers() -> Model {
    Model::builder("Test")
        .aggregate::<Ledger>(|a| a.handles::<Note>())
        .rewrite::<Redact>()
        .rewrite::<DropNotes>()
        .build()
        .unwrap()
}

fn directory(shape: Shape) -> Memory {
    let memory = Memory::new(ledgers());
    memory.set_limits(Limits { directory: shape, ..Limits::default() }).unwrap();
    memory
}

fn node(path: &str) -> Address {
    Address::directory("Ledger", path)
}

fn status(memory: &Memory) -> RunStatus {
    memory.rewrite_run_status("Redact", "r1").unwrap()
}

fn close(memory: &Memory) -> RunStatus {
    memory.close_rewrite_run("Redact", "r1").unwrap()
}

#[test]
fn close_requires_a_known_rewrite_and_a_complete_run() {
    let memory = directory(ROOT_ONLY);
    for (rewrite, run, code) in [
        ("Missing", "r1", 404),
        ("Bad.Name", "r1", 400),
        (gesta_core::DELETE_REWRITE, "r1", 400),
        ("Redact", "", 400),
        ("Redact", "R1", 400),
    ] {
        let error = memory.close_rewrite_run(rewrite, run).unwrap_err();
        assert_eq!(error.status(), code, "{rewrite}.{run}: {error}");
    }
    let refused = || {
        let error = memory.close_rewrite_run("Redact", "r1").unwrap_err();
        assert_eq!(error, HostError::RunNotComplete);
        assert_eq!(error.status(), 409);
    };
    refused();
    assert_eq!(status(&memory).state, RunState::Idle);
    let started = memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    refused();
    assert_eq!(status(&memory), started);
    memory.settle().unwrap();
    assert_eq!(status(&memory).state, RunState::Complete);
}

/// The pass left no row at this empty leaf. Even after the first listing creates storage, a
/// late copy of that pass must not install the input or wake any instance.
#[test]
fn a_delayed_pass_cannot_reopen_a_closed_empty_leaf() {
    let memory = directory(ROOT_ONLY);
    let input = json!({ "word": "whisper" });
    memory.rewrite_run("Redact", "r1", &input).unwrap();
    memory.settle().unwrap();
    let complete = status(&memory);
    assert_eq!(complete.passes[0].counts.sources, 0);
    let closing = close(&memory);
    assert_eq!(closing, RunStatus { state: RunState::Closing, ..complete.clone() });
    let pending = memory.pending().unwrap();
    assert_eq!(close(&memory), closing);
    assert_eq!(memory.rewrite_run("Redact", "r1", &input).unwrap(), closing);
    assert_eq!(memory.rewrite_run("Redact", "r1", &secret()).unwrap_err().status(), 409);
    assert_eq!(memory.pending().unwrap(), pending);
    memory.settle().unwrap();
    let closed = status(&memory);
    assert_eq!(closed.state, RunState::Closed);
    assert_eq!(closed.passes, complete.passes);
    assert_eq!(memory.rewrite_run("Redact", "r1", &secret()).unwrap_err().status(), 409);

    take_notes(&memory, &["a"], 1);
    let stale = Message::Control {
        control: Control::Pass {
            target: closed.target.clone(),
            pass: 1,
            from: "Test.run:rewrite/Redact.r1".into(),
            go: false,
            input,
            served: 0,
        },
    };
    memory.deliver(&node(""), &stale).unwrap();
    memory.settle().unwrap();
    assert!(memory.find("whisper").unwrap().is_empty());
    assert_eq!(value_at(&memory, "a", "SELECT COUNT(*) FROM gesta_rewrites"), json!(0));
    memory.send(&ledger("b"), &note("b0", "whisper")).unwrap();
    memory.settle().unwrap();
    assert_eq!(texts(&memory, "b"), [json!("whisper")]);
    assert_eq!(status(&memory), closed);
    memory.rewrite_run("Redact", "r2", &json!({ "word": "whisper" })).unwrap();
    memory.settle().unwrap();
    assert_eq!(texts(&memory, "b"), [json!("***")]);
}

/// `a` and `j` split leaf 1 before the pass. `b` and `e` split 7 after it. `c` and `w` split 8
/// after close. While 1d is unreachable even a repeated acknowledgement from 13 cannot close 1.
#[test]
fn close_waits_for_the_last_split_descendant_and_purges_every_input() {
    let memory = directory(Shape { depth: 1, leaf: 1 });
    take_notes(&memory, &["a", "j", "b", "c"], 1);
    let input = json!({ "word": "whisper" });
    memory.rewrite_run("Redact", "r1", &input).unwrap();
    memory.settle().unwrap();
    let complete = status(&memory);
    assert_eq!(complete.passes[0].counts.sources, 4);
    take_notes(&memory, &["e"], 1);
    assert_eq!(memory.read(&node("7")).unwrap().state["split"], true);
    for path in ["", "1", "13", "1d", "7", "8"] {
        let inputs = memory.object_query(&node(path), "SELECT input FROM gesta_run_input").unwrap();
        assert_eq!(inputs.len(), 1, "node {path}");
    }

    memory.set_fault_targets(["Test.dir:Ledger/1d"]);
    memory.set_faults(Faults { fail_delivery: 1.0, ..Faults::default() });
    let closing = close(&memory);
    memory.settle_for(0).unwrap();
    assert_eq!(memory.find("whisper").unwrap(), ["Test.dir:Ledger/1d gesta_run_input"]);
    let duplicate = Message::Control {
        control: Control::Closed {
            target: complete.target.clone(),
            from: "Test.dir:Ledger/13".into(),
        },
    };
    memory.deliver(&node("1"), &duplicate).unwrap();
    memory.settle_for(0).unwrap();
    assert_eq!(status(&memory), closing);
    assert_eq!(close(&memory), closing);
    memory.set_faults(Faults::default());
    memory.settle().unwrap();
    let closed = status(&memory);
    assert_eq!(closed.state, RunState::Closed);
    assert_eq!(closed.passes, complete.passes);
    assert!(memory.find("whisper").unwrap().is_empty());

    // Leaf 7d came into existence after the pass. A close that only walked the old tree
    // would leave it able to accept that pass.
    let stale = Message::Control {
        control: Control::Pass {
            target: closed.target.clone(),
            pass: 1,
            from: "Test.dir:Ledger/7".into(),
            go: false,
            input,
            served: 0,
        },
    };
    memory.deliver(&node("7d"), &stale).unwrap();
    take_notes(&memory, &["w"], 1);
    assert_eq!(memory.read(&node("8")).unwrap().state["split"], true);
    assert_eq!(value_at(&memory, "w", "SELECT COUNT(*) FROM gesta_rewrites"), json!(0));
    assert!(memory.find("whisper").unwrap().is_empty());
}

/// Closing one run while a merge walks the same directory leaves the other run open to late
/// listings. Only its input reaches the new ledger, and the merge key sees the result.
#[test]
fn closing_one_run_leaves_another_run_and_a_backfill_live() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { directory: ROOT_ONLY, ..Limits::default() }).unwrap();
    take_notes(&memory, &["a"], 1);
    memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    memory.rewrite_run("Redact", "r2", &json!({ "word": "other" })).unwrap();
    memory.settle().unwrap();
    let other = memory.rewrite_run_status("Redact", "r2").unwrap();
    assert_eq!(other.state, RunState::Complete);
    memory.upgrade(model_with_digest());
    memory.backfill("view:Digest").unwrap();
    close(&memory);
    memory.settle().unwrap();
    assert_eq!(status(&memory).state, RunState::Closed);
    assert_eq!(memory.backfill_status("view:Digest").unwrap().state, RunState::Complete);
    memory.send(&ledger("b"), &note("b0", "secret other")).unwrap();
    memory.settle().unwrap();
    assert_eq!(texts(&memory, "b"), [json!("secret ***")]);
    let digest = memory.read(&Address::view("Digest", "all")).unwrap();
    assert_eq!(digest.state, json!(["a 1", "secret ***"]));
    assert_eq!(memory.rewrite_run_status("Redact", "r2").unwrap(), other);
}

/// Observe the first transaction that lists `late`. A poke already queued when the fence lands
/// must still run. With the reverse order, even a null-input rewrite must never reach it.
#[test]
fn a_listing_racing_close_is_rewritten_exactly_if_it_won_at_the_leaf() {
    let listed_first = Rc::new(Cell::new(false));
    let observed = listed_first.clone();
    let expected = listed_first.clone();
    let orders = Rc::new(Cell::new([false; 2]));
    let seen = orders.clone();
    let explored = Explorer::new(ledgers())
        .limits(Limits { directory: ROOT_ONLY, ..Limits::default() })
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 60 })
        .invariant(move |memory| {
            if observed.get() {
                return Ok(());
            }
            let sql = "SELECT 1 FROM gesta_dir WHERE id = 'late'
                       AND EXISTS (SELECT 1 FROM gesta_run_input)";
            if !memory.object_query(&node(""), sql).map_err(|e| e.to_string())?.is_empty() {
                observed.set(true);
            }
            Ok(())
        })
        .fingerprint(move |memory| {
            let status = memory.rewrite_run_status("DropNotes", "r1").map_err(|e| e.to_string())?;
            if status.state != RunState::Closed || status.closed_at.is_none() {
                return Err(format!("run {status:?}"));
            }
            let remaining = memory.object_query(&node(""), "SELECT 1 FROM gesta_run_input");
            if !remaining.map_err(|e| e.to_string())?.is_empty() {
                return Err("the closed leaf kept its input".into());
            }
            let wanted = if expected.get() { Json::Null } else { json!("late") };
            let stored = texts(memory, "late");
            if stored != [wanted] {
                return Err(format!("listed first: {}, late ledger: {stored:?}", expected.get()));
            }
            let mut checked = seen.get();
            checked[usize::from(expected.get())] = true;
            seen.set(checked);
            Ok(json!([status.passes, texts(memory, "a")]))
        })
        .explore(|world| {
            listed_first.set(false);
            let memory = world.memory();
            take_notes(memory, &["a"], 1);
            memory.rewrite_run("DropNotes", "r1", &Json::Null).unwrap();
            memory.settle().unwrap();
            assert_eq!(texts(memory, "a"), [Json::Null]);
            world.send(&ledger("late"), &note("l0", "late")).unwrap();
            world.close_rewrite_run("DropNotes", "r1").unwrap();
        })
        .unwrap();
    assert_eq!(orders.get(), [true, true], "{explored}");
}

/// One inner node exercises both a leaf's inline answer and the parent's durable report.
fn ready() -> Memory {
    let memory = directory(Shape { depth: 1, leaf: 256 });
    memory.send(&ledger("a"), &note("a0", "secret")).unwrap();
    memory.settle().unwrap();
    memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    memory.settle().unwrap();
    memory.advance(1);
    memory
}

fn outcome(memory: &Memory) -> RunStatus {
    let mut result = status(memory);
    assert_eq!(result.state, RunState::Closed);
    // Retries may advance the clock. Everything else must match the uninterrupted run.
    assert!(result.closed_at.take().unwrap() > result.finished.unwrap());
    assert_eq!(result.passes[0].counts.events, 1);
    assert_eq!(texts(memory, "a"), [json!("***")]);
    assert!(memory.find("secret").unwrap().is_empty());
    assert_eq!(memory.pending().unwrap(), 0);
    result
}

#[test]
fn a_crash_before_or_after_each_close_step_converges() {
    let calm = ready();
    let start = calm.steps();
    close(&calm);
    calm.settle().unwrap();
    let steps = calm.steps() - start;
    let expected = outcome(&calm);
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let memory = ready();
            memory.crash_at(memory.steps() + step, crash);
            if step == 0 {
                let interrupted = memory.close_rewrite_run("Redact", "r1").unwrap_err();
                assert_eq!(interrupted.status(), 503);
            }
            close(&memory);
            memory.settle().unwrap();
            assert_eq!(outcome(&memory), expected, "{crash:?} step {step}");
        }
    }
    let lost = ready();
    lost.set_faults(Faults { lose_ack: 1.0, ..Faults::default() });
    close(&lost);
    lost.settle_for(0).unwrap();
    assert!(lost.pending().unwrap() > 0);
    lost.set_faults(Faults::default());
    lost.settle().unwrap();
    assert_eq!(outcome(&lost), expected);
}
