//! Closing a rewrite run fences late listings at each leaf, not at the run object.

use std::{cell::Cell, rc::Rc};

use gesta_core::{
    Address, Control, Counts, Json, Message, Model, Report, Rewrite, Rewritten, Stored,
    directory::{self, Shape},
};
use gesta_host::{HostError, Object, RunState, RunStatus, SqlConn, SqlValue};
use gesta_memory::{Bounds, Crash, Explorer, Faults, Limits, Memory, SqliteConn};
use serde_json::json;

use super::notes::{Ledger, Note, Noted, Redact, ledger, note, take_notes, texts};
use super::{ROOT_ONLY, model, model_with_digest, secret};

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

/// A ledger creates its rewrites tables with its first rewrite.
fn never_rewritten(memory: &Memory, id: &str) -> bool {
    let tables = "SELECT 1 FROM sqlite_master WHERE name = 'gesta_rewrites'";
    memory.object_query(&ledger(id), tables).unwrap().is_empty()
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
    assert!(never_rewritten(&memory, "a"));
    memory.send(&ledger("b"), &note("b0", "whisper")).unwrap();
    memory.settle().unwrap();
    assert_eq!(texts(&memory, "b"), [json!("whisper")]);
    assert_eq!(status(&memory), closed);
    memory.rewrite_run("Redact", "r2", &json!({ "word": "whisper" })).unwrap();
    memory.settle().unwrap();
    assert_eq!(texts(&memory, "b"), [json!("***")]);
}

/// A child that answered a pass `empty` is sent it again once it lists something. A closed run's
/// input is gone by then, and a pass without it reads as null, which `DropNotes` takes: the node
/// must send nothing.
#[test]
fn a_node_does_not_replay_a_closed_runs_pass_to_a_child_that_was_empty() {
    let control = |control| Message::Control { control };
    let pass = |run: &str| {
        control(Control::Pass {
            target: format!("rewrite:DropNotes.{run}"),
            pass: 1,
            from: "Test.dir:Ledger/".into(),
            go: false,
            input: Json::Null,
            served: 0,
        })
    };
    let passes = |db: &SqliteConn| {
        let sql = "SELECT COUNT(*) FROM gesta_outbox WHERE body LIKE '%\"pass\":%'
                   AND body LIKE '%DropNotes.r2%' AND target = 'Test.dir:Ledger/35'";
        db.query(sql, &[]).unwrap()[0][0].clone()
    };
    for closed in [false, true] {
        let db = SqliteConn::open_in_memory().unwrap();
        let inner = Object::new(std::sync::Arc::new(ledgers()), node("3")).unwrap();
        for run in ["r1", "r2"] {
            inner.receive(&db, &pass(run), 1_000).unwrap();
            for child in directory::children("3") {
                let report = empty_report(run, &child);
                inner.receive(&db, &control(Control::Report { report }), 1_000).unwrap();
            }
        }
        if closed {
            let close = Control::Close {
                target: "rewrite:DropNotes.r2".into(),
                from: "Test.dir:Ledger/".into(),
            };
            inner.receive(&db, &control(close), 1_000).unwrap();
        }
        db.exec("DELETE FROM gesta_outbox", &[]).unwrap();
        let occupied = Control::Occupied { path: "35".into(), since: 2_000 };
        inner.receive(&db, &control(occupied), 2_000).unwrap();
        assert_eq!(passes(&db), SqlValue::int(u64::from(!closed)), "closed: {closed}");
    }
}

/// The same, end to end: two runs find every leaf empty and are closed, and only then does an
/// instance list itself at one of them.
#[test]
fn an_instance_listed_at_an_empty_leaf_after_close_keeps_its_history() {
    let memory = directory(Shape { depth: 1, leaf: 256 });
    for run in ["r1", "r2"] {
        memory.rewrite_run("DropNotes", run, &Json::Null).unwrap();
        memory.settle().unwrap();
        memory.close_rewrite_run("DropNotes", run).unwrap();
        memory.settle().unwrap();
        let status = memory.rewrite_run_status("DropNotes", run).unwrap();
        assert_eq!(status.state, RunState::Closed, "{run}");
    }
    take_notes(&memory, &["a"], 1);
    assert_eq!(texts(&memory, "a"), [json!("a 1")]);
    assert!(never_rewritten(&memory, "a"));
}

/// `35` answers a pass `empty`, lists its first instance and announces itself, and the
/// announcement overtakes the answer. The node still waits for `35`, so it sends the pass again.
#[test]
fn an_announcement_that_overtakes_an_empty_answer_gets_the_pass_again() {
    let control = |control| Message::Control { control };
    let db = SqliteConn::open_in_memory().unwrap();
    let inner = Object::new(std::sync::Arc::new(ledgers()), node("3")).unwrap();
    let pass = Control::Pass {
        target: "rewrite:DropNotes.r1".into(),
        pass: 1,
        from: "Test.dir:Ledger/".into(),
        go: false,
        input: Json::Null,
        served: 0,
    };
    inner.receive(&db, &control(pass), 1_000).unwrap();
    db.exec("DELETE FROM gesta_outbox", &[]).unwrap();
    let occupied = Control::Occupied { path: "35".into(), since: 500 };
    inner.receive(&db, &control(occupied), 2_000).unwrap();
    let sent = "SELECT body FROM gesta_outbox WHERE target = 'Test.dir:Ledger/35'";
    let rows = db.query(sent, &[]).unwrap();
    let [row] = rows.as_slice() else { panic!("{rows:?}") };
    let [SqlValue::Text(body)] = row.as_slice() else { panic!("{row:?}") };
    let Message::Control { control: Control::Pass { target, served, .. } } =
        serde_json::from_str(body).unwrap()
    else {
        panic!("{body}")
    };
    assert_eq!((target.as_str(), served), ("rewrite:DropNotes.r1", 1_000));
    // The late answer ends the wait. The second one, to the copy, is one nobody waits for.
    let report = empty_report("r1", "35");
    inner.receive(&db, &control(Control::Report { report }), 3_000).unwrap();
    let waiting = db.query("SELECT waiting FROM gesta_pass", &[]).unwrap();
    assert_eq!(waiting, vec![vec![SqlValue::Integer(0xffff & !(1 << 5))]]);
}

fn empty_report(run: &str, child: &str) -> Report {
    Report {
        target: format!("rewrite:DropNotes.{run}"),
        pass: 1,
        from: format!("Test.dir:Ledger/{child}"),
        counts: Counts::default(),
        failures: Vec::new(),
        empty: true,
    }
}

/// Run `r1` of `Redact` until only `a`'s side has work left: `settle` would deliver that too.
fn walk(memory: &Memory) {
    memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    let runner = Address::run("rewrite:Redact.r1").unwrap();
    for _ in 0..4 {
        memory.alarm(&runner).unwrap();
        memory.alarm(&node("")).unwrap();
    }
}

/// The root has learned that every leaf is empty. `a` lists itself at one, and the leaf's
/// announcement is still in its outbox when the run walks. The run must not read complete, nor
/// be closed, before it has rewritten `a`.
#[test]
fn a_run_waits_for_an_instance_whose_leaf_has_not_announced_it_yet() {
    let shape = Shape { depth: 1, leaf: 256 };
    let memory = directory(shape);
    memory.rewrite_run("Redact", "r0", &secret()).unwrap();
    memory.settle().unwrap();
    memory.send(&ledger("a"), &note("a0", "secret")).unwrap();
    memory.alarm(&ledger("a")).unwrap();
    let leaf = node(&shape.leaf_path(&directory::hash_of("Ledger", "a")));
    assert_eq!(memory.object_query(&leaf, "SELECT id FROM gesta_dir").unwrap().len(), 1);
    walk(&memory);
    assert_ne!(status(&memory).state, RunState::Complete);
    let refused = memory.close_rewrite_run("Redact", "r1").unwrap_err();
    assert_eq!(refused, HostError::RunNotComplete);

    memory.settle().unwrap();
    let complete = status(&memory);
    assert_eq!((complete.state, complete.passes[0].counts.sources), (RunState::Complete, 1));
    close(&memory);
    memory.settle().unwrap();
    assert_eq!(status(&memory).state, RunState::Closed);
    assert_eq!(texts(&memory, "a"), [json!("***")]);
}

/// `a` is written before the run, and lists itself only after its leaf answered the pass
/// `empty`. That answer left no row at the leaf, so it is the parent that must send the pass.
#[test]
fn an_instance_listed_late_at_a_leaf_that_answered_empty_is_rewritten() {
    let memory = directory(Shape { depth: 1, leaf: 256 });
    memory.send(&ledger("a"), &note("a0", "secret")).unwrap();
    walk(&memory);
    assert_eq!(status(&memory).state, RunState::Complete);
    memory.settle().unwrap();
    assert_eq!(texts(&memory, "a"), [json!("***")]);
    assert!(memory.find("secret").unwrap().iter().all(|copy| copy.contains("gesta_run_input")));
}

/// The root knows every leaf as empty. `early` is listed at its leaf when the run starts, and
/// `late` is only written. Any delivery may fail and be retried after the walk, `early`'s
/// announcement and `late`'s listing among them. The run must never read complete before it has
/// rewritten `early`, and in the end it must have rewritten both.
#[test]
fn no_schedule_of_a_run_misses_an_instance_written_before_it() {
    let rewritten = |memory: &Memory, id: &str| match texts(memory, id).as_slice() {
        [Json::Null] => Ok(()),
        kept => Err(format!("the run reads complete, and `{id}` kept {kept:?}")),
    };
    let complete = |memory: &Memory| {
        let status = memory.rewrite_run_status("DropNotes", "r1").map_err(|e| e.to_string())?;
        Ok::<_, String>(status.state == RunState::Complete)
    };
    let explored = Explorer::new(ledgers())
        .limits(Limits { directory: Shape { depth: 1, leaf: 256 }, ..Limits::default() })
        .bounds(Bounds { deviations: 0, faults: 1, crashes: 0, depth: 400 })
        .walks(40, Bounds { deviations: 2, faults: 2, crashes: 1, depth: 400 })
        .seed(16)
        .invariant(
            move |memory| {
                if complete(memory)? { rewritten(memory, "early") } else { Ok(()) }
            },
        )
        .check(move |memory| {
            if !complete(memory)? {
                return Err("the run did not complete".into());
            }
            rewritten(memory, "early")?;
            rewritten(memory, "late")
        })
        .explore(|world| {
            let memory = world.memory();
            memory.rewrite_run("DropNotes", "r0", &Json::Null).unwrap();
            memory.settle().unwrap();
            memory.send(&ledger("early"), &note("e0", "early")).unwrap();
            memory.alarm(&ledger("early")).unwrap();
            memory.send(&ledger("late"), &note("l0", "late")).unwrap();
            world.run_rewrite("DropNotes", "r1", &Json::Null).unwrap();
        })
        .unwrap();
    println!("a run racing first listings: {explored}");
    assert!(explored.schedules > 40, "{explored}");
}

/// The root is a leaf when it serves the pass, with only `a` listed. The rest were written before
/// the run and list late: `b` splits the root, and `c`, `d` and `e` are handed down to children
/// that never saw the pass.
#[test]
fn an_instance_listed_late_below_a_node_that_split_since_the_pass_is_rewritten() {
    let memory = directory(Shape { depth: 0, leaf: 1 });
    take_notes(&memory, &["a"], 1);
    for id in ["b", "c", "d", "e"] {
        memory.send(&ledger(id), &note("n0", "secret")).unwrap();
    }
    memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    let runner = Address::run("rewrite:Redact.r1").unwrap();
    for _ in 0..4 {
        memory.alarm(&runner).unwrap();
        memory.alarm(&node("")).unwrap();
        memory.alarm(&ledger("a")).unwrap();
    }
    let complete = status(&memory);
    assert_eq!((complete.state, complete.passes[0].counts.sources), (RunState::Complete, 1));
    assert_ne!(memory.read(&node("")).unwrap().state["split"], true);

    memory.settle().unwrap();
    assert_eq!(memory.read(&node("")).unwrap().state["split"], true);
    for id in ["b", "c", "d", "e"] {
        assert_eq!(texts(&memory, id), [json!("***")], "{id}");
    }
    assert_eq!(status(&memory), complete, "nobody waits for a late instance's answer");

    // Closed, the run reaches no one: `f` lists below the same split.
    close(&memory);
    memory.settle().unwrap();
    assert_eq!(status(&memory).state, RunState::Closed);
    memory.send(&ledger("f"), &note("n0", "secret")).unwrap();
    memory.settle().unwrap();
    assert_eq!(texts(&memory, "f"), [json!("secret")]);
}

/// Four ledgers of one leaf, and leaves of one. The leaf serves run `r1` with the first listed;
/// the others, written before it, list later and split the leaf, and its children, while `r2`
/// walks. Whatever fails or crashes, every ledger gets both runs: each redacts a word of its own,
/// so neither hides what the other missed. The leaf is below the root, as every leaf is in
/// production: a root that answers `empty` has no parent to send the pass again.
#[test]
fn no_schedule_of_a_run_racing_a_split_misses_an_instance() {
    let shape = Shape { depth: 1, leaf: 1 };
    let leaf = |id: &String| shape.leaf_path(&directory::hash_of("Ledger", id));
    let ids: Vec<String> =
        (0..).map(|n| format!("x{n}")).filter(|id| leaf(id) == "1").take(4).collect();
    let written = ids.clone();
    let explored = Explorer::new(ledgers())
        .limits(Limits { directory: shape, ..Limits::default() })
        .bounds(Bounds { deviations: 0, faults: 1, crashes: 0, depth: 400 })
        .walks(30, Bounds { deviations: 3, faults: 2, crashes: 1, depth: 400 })
        .seed(17)
        .check(move |memory| {
            for run in ["r1", "r2"] {
                let status = memory.rewrite_run_status("Redact", run).map_err(|e| e.to_string())?;
                if status.state != RunState::Complete {
                    return Err(format!("{run}: {status:?}"));
                }
            }
            for id in &ids {
                let kept = texts(memory, id);
                if kept != [json!("*** ***")] {
                    return Err(format!("the runs read complete, and `{id}` kept {kept:?}"));
                }
            }
            Ok(())
        })
        .explore(|world| {
            let memory = world.memory();
            for (n, id) in written.iter().enumerate() {
                memory.send(&ledger(id), &note("n0", "one two")).unwrap();
                if n == 0 {
                    memory.settle().unwrap();
                }
            }
            memory.rewrite_run("Redact", "r1", &json!({ "word": "one" })).unwrap();
            memory.alarm(&Address::run("rewrite:Redact.r1").unwrap()).unwrap();
            memory.alarm(&node("")).unwrap();
            let served = memory.object_query(&node("1"), "SELECT 1 FROM gesta_pass").unwrap();
            assert_eq!(served.len(), 1);
            assert_ne!(memory.read(&node("1")).unwrap().state["split"], true);
            world.run_rewrite("Redact", "r2", &json!({ "word": "two" })).unwrap();
        })
        .unwrap();
    println!("a run racing a split: {explored}");
    assert!(explored.schedules > 30, "{explored}");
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
    assert!(never_rewritten(&memory, "w"));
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
