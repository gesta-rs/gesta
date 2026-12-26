//! Rewriting and deleting an instance from a build that does not declare a consumer it has fed: a
//! rollback past a view or projection. The consumer's copies are out of that build's reach, so a
//! rewrite is refused, or stops, and one sent once the consumer is back leaves no copy anywhere.
//! `docs/superpowers/specs/2026-12-24-undeclared-consumers-design.md` has the design.

mod jars;

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use gesta_core::{
    Address, Aggregate, Binding, Cx, Effects, Envelope, Handler, Handles, Json, Keys, Model,
    ModelBuilder, ObjectKind, Policy, PolicyOf, Projection, ProjectionOf, RecallOf, Recalled,
    Rewrite, RewriteDone, RewriteFailure, RewriteOf, Rewritten, Sql, Steps, Stored, StreamId, View,
    ViewOf, When, bindings::Sqlite,
};
use gesta_host::{
    BUILD_RETRY, Cursor, HostError, RewriteRequest, RewriteResponse, RunState, SqlValue,
};
use gesta_memory::{Bounds, Crash, Explorer, Faults, Limits, Memory};
use jars::{
    Build, Jar, Jarred, LateShelf, Put, Rows, Sum, builder, delete, jar, put, relabel, seal, small,
    stream, sum, table,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

/// [`jars::Copies`], added late.
struct LateCopies;

impl Handler for LateCopies {
    const NAME: &'static str = "LateCopies";
}

/// A database only the late build binds: the older one cannot name the lane to it.
const APART: Binding<Sqlite> = Binding::new("APART");

/// [`jars::Rows`], added late, in a database of its own.
struct LateApart;

impl Projection for LateApart {
    const NAME: &'static str = "LateApart";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = APART;
}

impl ProjectionOf<Jar> for LateApart {
    fn project(e: &Envelope<Jarred>, sql: &mut Sql) {
        <Rows as ProjectionOf<Jar>>::project(e, sql);
    }
}

impl RewriteOf<Jar> for LateApart {
    fn rewrite(old: &Envelope<Jarred>, new: Option<&Envelope<Jarred>>, sql: &mut Sql) {
        <Rows as RewriteOf<Jar>>::rewrite(old, new, sql);
    }
}

impl RecallOf<Jar> for LateApart {
    fn recall(stream: &StreamId, through: u64, what: &Recalled<'_>, sql: &mut Sql) {
        <Rows as RecallOf<Jar>>::recall(stream, through, what, sql);
    }
}

/// The late consumers, one of every kind.
const LATE: [&str; 5] = [
    "view:LateShelf",
    "view:LateEach",
    "projection:LateRows",
    "projection:LateApart",
    "projection:LateCopies",
];

/// The one a refusal names: the first by name.
const FIRST: &str = "projection:LateApart";

/// The build with the late consumers, or the one before it.
fn build(late: bool) -> ModelBuilder {
    let builder = builder::<1>(Build { late, ..Build::default() });
    match late {
        true => builder
            .handler::<LateCopies>(|h| h.of::<Jar>().rewrites::<Jar>())
            .projection::<LateApart>(|p| p.of::<Jar>().rewrites::<Jar>().recalls::<Jar>()),
        false => builder,
    }
}

fn late() -> Model {
    build(true).build().unwrap()
}

/// The build a rollback runs again.
fn early() -> Model {
    build(false).build().unwrap()
}

/// The build that removed the late consumers for good.
fn retired() -> Model {
    LATE.iter().fold(build(false), |builder, target| builder.retire(*target)).build().unwrap()
}

/// Put each of `labels` in jar `id`, one coin a put.
/// A memory of `model`, its databases migrated.
fn memory(model: Model) -> Memory {
    let memory = jars::memory(model);
    memory.migrate("APART", jars::MIGRATIONS).unwrap();
    memory
}

fn label(memory: &Memory, id: &str, labels: &[&str]) {
    let from = memory.read(&jar(id)).unwrap().version;
    for (n, label) in labels.iter().enumerate() {
        memory.send(&jar(id), &put(&format!("{id}-l{from}-{n}"), 1, label)).unwrap();
    }
}

/// Everywhere `needle` is stored: in memory's objects, archive and database, in the handler
/// projections' stores and with the keeper.
fn found(memory: &Memory, needle: &str) -> Vec<String> {
    let mut found = memory.find(needle).unwrap();
    for projection in ["Copies", "LateCopies"] {
        let entries = memory.sink(projection);
        let holding = entries.iter().filter(|entry| entry.event.to_string().contains(needle));
        found.extend(holding.map(|entry| format!("sink {projection} {}", entry.key)));
    }
    let kept = memory.kept(&stream("a"));
    let holding = kept.iter().filter(|event| event.payload.to_string().contains(needle));
    found.extend(holding.map(|event| format!("kept a/{}", event.seq)));
    found
}

/// Whether `request`, sent to jar `a` and run to its end, says that it is done.
fn says_done(memory: &Memory, request: &RewriteRequest) -> bool {
    let answer = memory.rewrite_waiting(&jar("a"), request);
    memory.settle().unwrap();
    matches!(answer, Ok(RewriteResponse::Done { .. }))
}

/// The rows of `sql` in `target`'s storage.
fn rows(memory: &Memory, target: &Address, sql: &str) -> Vec<Vec<SqlValue>> {
    memory.object_query(target, sql).unwrap()
}

/// What jar `a` keeps through a rewrite that is refused, or a delete that stops: its events, its
/// state, its receipts and its keys.
fn kept(memory: &Memory) -> Vec<Vec<Vec<SqlValue>>> {
    [
        "SELECT seq, kind, payload FROM gesta_events ORDER BY seq",
        "SELECT version, floor, state FROM gesta_meta",
        "SELECT * FROM gesta_receipts ORDER BY 1",
        "SELECT * FROM gesta_keys ORDER BY 1",
    ]
    // A jar that has sealed nothing has no table of keys.
    .map(|sql| memory.object_query(&jar("a"), sql).unwrap_or_default())
    .into()
}

/// The consumer that `request`, sent to jar `a`, is refused for.
#[track_caller]
fn refused_for(memory: &Memory, request: &RewriteRequest) -> String {
    match memory.rewrite(&jar("a"), request) {
        Err(HostError::Undeclared { object, consumer }) if object == "Test.agg:Jar/a" => consumer,
        other => panic!("{} answered {other:?}", request.rewrite),
    }
}

/// The rewrite and the delete, each as sent by the rolled-back build and again after it.
fn requests() -> [[RewriteRequest; 2]; 2] {
    [[relabel("secret-a", "x1"), relabel("secret-a", "x2")], [delete("d1"), delete("d2")]]
}

/// The consumer is back: `request`, sent again, is done, and leaves no copy anywhere.
#[track_caller]
fn assert_reaches_every_copy(memory: &Memory, request: &RewriteRequest, case: &str) {
    memory.upgrade(late());
    memory.settle().unwrap();
    assert!(says_done(memory, request), "{case}: {} not done", request.rewrite);
    let left = found(memory, "secret-a");
    assert_eq!(left, [""; 0], "{case}: {} says it is done, and left these", request.rewrite);
}

// ---------------------------------------------------------------------------------------------
// Sent while the consumer is not declared.
// ---------------------------------------------------------------------------------------------

/// Everything the late consumers were sent, a rollback past them, and what each build does then.
/// `archived`: the jar and the shelves have sealed segments.
fn rolled_back(archived: bool) -> Memory {
    let memory = memory(late());
    if archived {
        memory.set_limits(small()).unwrap();
    }
    label(&memory, "a", &["secret-a", "plain"].repeat(if archived { 15 } else { 1 }));
    memory.settle().unwrap();
    let segments = memory.segments(&Address::view("LateShelf", "all")).unwrap().len();
    assert_eq!(segments > 0, archived, "{segments} segments");
    memory.upgrade(early());
    memory
}

/// A rewrite or delete is not done while a consumer the build does not declare holds copies.
#[test]
fn a_rewrite_is_not_done_while_a_consumer_is_not_declared() {
    for archived in [false, true] {
        for [first, _] in requests() {
            let memory = rolled_back(archived);
            let done = says_done(&memory, &first);
            let left = found(&memory, "secret-a");
            assert!(!left.is_empty(), "the rolled-back build reached the late consumers");
            assert!(!done, "{} says it is done, and left {left:?}", first.rewrite);
        }
    }
}

/// The refusal says which consumer, and to try again: nothing is recorded or changed, commands go on,
/// and the same id is taken once the consumer is back.
#[test]
fn a_refused_rewrite_leaves_no_trace_and_its_id_is_free() {
    for request in [relabel("secret-a", "x1"), delete("d1"), seal("secret-a", Some("bob"), "s1")] {
        let memory = rolled_back(false);
        let (before, found_before) = (kept(&memory), found(&memory, "secret-a"));
        let refused = memory.rewrite(&jar("a"), &request).unwrap_err();
        assert_eq!((refused.status(), refused.retryable()), (503, true), "{refused}");
        assert_eq!(refused.defer(), Some(BUILD_RETRY));
        assert!(refused.to_string().contains(FIRST), "{refused}");
        assert_eq!(refused_for(&memory, &request), FIRST);
        memory.settle().unwrap();
        assert_eq!(kept(&memory), before, "{}", request.rewrite);
        assert_eq!(found(&memory, "secret-a"), found_before, "{}", request.rewrite);
        assert!(memory.find("s:bob").unwrap().is_empty(), "a key made for a refused rewrite");

        label(&memory, "a", &["plain"]);
        assert_reaches_every_copy(&memory, &request, "the same id");
    }
}

/// Sent again once the consumer is back, it reaches every copy: at a merged view key, a streamed
/// one, in D1 and in a handler's store, archived or not.
#[test]
fn a_rewrite_sent_again_reaches_a_consumer_that_is_back() {
    for archived in [false, true] {
        for [first, second] in requests() {
            let memory = rolled_back(archived);
            says_done(&memory, &first);
            assert_reaches_every_copy(&memory, &second, &format!("archived {archived}"));
        }
    }
}

/// The same with events stored by the rolled-back build, which the consumer is sent only after it
/// is back: whichever build ran the rewrite, it holds none of what was erased.
#[test]
fn events_stored_during_the_rollback_are_rewritten_too() {
    for [first, second] in requests() {
        let memory = rolled_back(false);
        label(&memory, "a", &["secret-a", "plain"]);
        memory.settle().unwrap();
        says_done(&memory, &first);
        label(&memory, "a", &["plain"]);
        assert_reaches_every_copy(&memory, &second, "events since");
        // What the consumers hold is what the jar's own history says.
        let rows = table(&memory, "rows", "a");
        assert_eq!(table(&memory, "late_rows", "a"), rows, "{}", first.rewrite);
        let apart = memory.query("APART", "SELECT 1 FROM rows WHERE jar = 'a'", []).unwrap();
        assert_eq!(apart.len(), rows.len(), "{}", first.rewrite);
        let total: i64 = rows.iter().map(|(_, n, _)| n).sum();
        assert_eq!(sum(&memory, "LateEach", "a").total, total, "{}", first.rewrite);
        assert_eq!(sum(&memory, "LateShelf", "all").total, total, "{}", first.rewrite);
    }
}

/// A compacted jar's rewrite fails for the events it removed, and names the consumer. It also
/// rewrites the events the jar still holds: the consumer has to hear of those too.
#[test]
fn a_compacted_instance_does_not_lose_the_copies_of_events_it_still_holds() {
    for [first, second] in requests() {
        let memory = memory(late());
        label(&memory, "a", &["secret-a", "plain"]);
        memory.settle().unwrap();
        memory.compact(&jar("a")).unwrap();
        memory.settle().unwrap();
        assert_eq!(memory.compaction_status(&jar("a")).unwrap().floor, 2);
        label(&memory, "a", &["secret-a"]);
        memory.settle().unwrap();
        memory.upgrade(early());
        assert!(!says_done(&memory, &first));
        assert_reaches_every_copy(&memory, &second, "compacted");
    }
}

/// A rollback in the middle of the consumer's backfill: a merge key has some of the history, the
/// jar holds its later events back from it, and the run has yet to release them.
#[test]
fn a_rollback_during_a_backfill_leaves_no_copy() {
    for [first, second] in requests() {
        let memory = memory(early());
        memory.set_limits(Limits { discover_rows: 2, feed_page: 2, ..small() }).unwrap();
        label(&memory, "a", &["secret-a"; 9]);
        memory.settle().unwrap();
        memory.upgrade(late());
        // The jar finds the view by itself, and only it and its key take steps.
        assert!(memory.touch(&jar("a")).unwrap());
        let fed = || {
            let holds = |at: &String| at.starts_with("Test.view:LateShelf");
            let cursor = memory.cursors(&jar("a")).unwrap().get("view:LateShelf").copied();
            matches!(cursor, Some(Cursor::Holding { .. }))
                && memory.find("secret-a").unwrap().iter().any(holds)
        };
        let mut alarms = 0;
        while !fed() {
            alarms += 1;
            assert!(alarms < 200, "the key was never fed");
            memory.alarm(&jar("a")).unwrap();
            memory.alarm(&Address::view("LateShelf", "all")).unwrap();
        }
        memory.upgrade(early());
        // The jar owes the view's run a report meanwhile, which waits for a build that knows it.
        let _ = memory.rewrite(&jar("a"), &first);
        for _ in 0..50 {
            let _ = memory.alarm(&jar("a"));
        }
        assert_reaches_every_copy(&memory, &second, "backfilling");
    }
}

/// A rewrite run sent by the rolled-back build does not count the jar as rewritten.
#[test]
fn a_run_does_not_count_an_instance_it_could_not_rewrite() {
    let memory = rolled_back(false);
    let input = json!({ "word": "secret-a" });
    memory.rewrite_run("Relabel", "r1", &input).unwrap();
    memory.settle_for(600_000).unwrap();
    let status = memory.rewrite_run_status("Relabel", "r1").unwrap();
    let failed: u64 = status.passes.iter().map(|pass| pass.counts.failed).sum();
    assert!(
        status.state != RunState::Complete || failed == 1,
        "complete, with {failed} failed, and left {:?}",
        found(&memory, "secret-a"),
    );
    let [failure] = status.failures.as_slice() else { panic!("{:?}", status.failures) };
    assert_eq!(failure.id, "a");
    assert!(failure.error.contains(FIRST), "{}", failure.error);

    // Another run, once the consumers are back, reaches them.
    memory.upgrade(late());
    memory.rewrite_run("Relabel", "r2", &input).unwrap();
    memory.settle().unwrap();
    let status = memory.rewrite_run_status("Relabel", "r2").unwrap();
    assert_eq!((status.state, status.failures), (RunState::Complete, Vec::new()));
    let left = found(&memory, "secret-a");
    assert!(left.iter().all(|at| at.ends_with("gesta_run_input")), "{left:?}");
}

/// Erases jars: a label `delete {id}` in jar `ops` deletes jar `id`.
struct Cleaner;

impl Policy for Cleaner {
    const NAME: &'static str = "Cleaner";
}

impl PolicyOf<Jar> for Cleaner {
    fn keys(e: &Envelope<Jarred>) -> Keys {
        if e.stream.id.as_str() == "ops" { Keys::one("ops") } else { Keys::none() }
    }

    fn react(e: &Envelope<Jarred>, effects: &mut Effects) {
        if let Some(id) = doomed(&e.event) {
            effects.delete::<Jar>(id);
        }
    }
}

/// [`Cleaner`] as a saga, of jar `sweep`: it keeps what it hears, and a minute after a delete that
/// failed it sends another.
struct Sweeper;

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
struct Heard(Vec<String>);

#[gesta_core::saga(state = Heard)]
impl Sweeper {
    #[keys(Jar)]
    fn keys(e: &Envelope<Jarred>) -> Keys {
        if e.stream.id.as_str() == "sweep" { Keys::one("sweep") } else { Keys::none() }
    }

    #[start(Jar)]
    fn start(e: &Envelope<Jarred>, steps: &mut Steps) -> Option<Heard> {
        steps.delete::<Jar>(doomed(&e.event)?);
        Some(Heard::default())
    }

    #[reply(delete = Jar)]
    fn deleted(heard: &mut Heard, id: &str, done: &RewriteDone, _: &mut Steps) {
        heard.0.push(format!("deleted {id}: {} changed", done.changed));
    }

    #[rejected(delete = Jar)]
    fn not_deleted(heard: &mut Heard, id: &str, failed: &RewriteFailure, steps: &mut Steps) {
        heard.0.push(format!("not deleted {id} after {}: {}", failed.changed, failed.error));
        steps.schedule(id, When::After(60_000));
    }

    #[timeout]
    fn again(_: &mut Heard, id: &str, steps: &mut Steps) {
        steps.delete::<Jar>(id);
    }
}

fn doomed(event: &Jarred) -> Option<&str> {
    let Jarred::Put { label, .. } = event else { return None };
    label.strip_prefix("delete ")
}

fn with_erasers(late: bool) -> Model {
    build(late)
        .policy::<Cleaner>(|p| p.of::<Jar>().deletes::<Jar>())
        .saga::<Sweeper>(Sweeper::wire)
        .build()
        .unwrap()
}

/// A policy's or a saga's delete waits for the consumer: no attempt is counted, however long the
/// rollback lasts, and the saga hears of it once, when it is done.
#[test]
fn a_policys_and_a_sagas_delete_wait_for_the_consumer() {
    let saga = Address::new(ObjectKind::Saga, "Sweeper", "sweep");
    for (from, sender) in [("ops", Address::policy("Cleaner", "ops")), ("sweep", saga.clone())] {
        let memory = memory(with_erasers(true));
        memory.set_limits(Limits { max_attempts: 2, ..Limits::default() }).unwrap();
        label(&memory, "a", &["secret-a", "plain"]);
        memory.settle().unwrap();
        memory.upgrade(with_erasers(false));
        label(&memory, from, &["delete a"]);
        let before = found(&memory, "secret-a");
        memory.settle_for(3_600_000).unwrap();

        assert_eq!(found(&memory, "secret-a"), before, "{from}");
        assert_eq!(memory.dead_letters(&sender).unwrap(), [], "{from}");
        let waiting = rows(&memory, &sender, "SELECT attempts, last_error FROM gesta_outbox");
        let [row] = waiting.as_slice() else { panic!("{from}: {waiting:?}") };
        assert_eq!(row[0].as_u64(), Some(0), "{from}: {row:?}");
        assert!(format!("{:?}", row[1]).contains(FIRST), "{from}: {row:?}");

        memory.upgrade(with_erasers(true));
        memory.settle().unwrap();
        assert_eq!(found(&memory, "secret-a"), [""; 0], "{from}");
        if from == "sweep" {
            let heard = memory.read(&saga).unwrap().state;
            assert_eq!(heard, json!(["deleted a: 2 changed"]));
        }
    }
}

/// A delete that `sender` sends jar `a` once `from` says so, stopped by a rollback at its next page.
/// `faults` start with it: its answer is what they can lose.
fn sent_and_stopped(from: &str, sender: &Address, faults: Faults) -> Memory {
    let memory = memory(with_erasers(true));
    let limits = Limits { segment_rows: 2, archive_keep: 1_000, refold_pages: 1, ..small() };
    memory.set_limits(limits).unwrap();
    label(&memory, "a", &["secret-a"; 6]);
    memory.settle().unwrap();
    label(&memory, from, &["delete a"]);
    let asked = "SELECT 1 FROM gesta_rewrites";
    while memory.object_query(&jar("a"), asked).unwrap_or_default().is_empty() {
        memory.alarm(&jar(from)).unwrap();
        memory.alarm(sender).unwrap();
    }
    memory.set_faults(faults);
    memory.upgrade(with_erasers(false));
    memory
}

/// No faults, then failed deliveries and lost acknowledgements.
fn faults() -> impl Iterator<Item = Faults> {
    (0..5).map(|seed| match seed {
        0 => Faults::default(),
        _ => Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() },
    })
}

/// A rollback stops a saga's delete once it runs. The saga hears that it failed, once, and why. The
/// one it sends next is a delete of its own: it waits for the consumer, and leaves no copy.
#[test]
fn a_saga_hears_that_a_rollback_stopped_its_delete_and_deletes_again() {
    let saga = Address::new(ObjectKind::Saga, "Sweeper", "sweep");
    for faults in faults() {
        let memory = sent_and_stopped("sweep", &saga, faults);
        memory.settle_for(3_600_000).unwrap();
        let heard = |memory: &Memory| {
            serde_json::from_value::<Heard>(memory.read(&saga).unwrap().state).unwrap().0
        };
        let [stopped] = heard(&memory).try_into().unwrap();
        assert!(stopped.starts_with("not deleted a after "), "{stopped}");
        assert!(stopped.contains(FIRST), "{stopped}");

        // The timer's delete, sent in the same rollback, is refused and waits.
        memory.settle_for(3_600_000).unwrap();
        assert_eq!(heard(&memory).len(), 1);
        let waiting = rows(&memory, &saga, "SELECT last_error FROM gesta_outbox");
        let [row] = waiting.as_slice() else { panic!("{waiting:?}") };
        let error = format!("{row:?}");
        assert!(error.contains(FIRST) || error.contains("injected fault"), "{error}");
        assert_eq!(memory.dead_letters(&saga).unwrap(), []);

        memory.upgrade(with_erasers(true));
        memory.settle().unwrap();
        assert_eq!(heard(&memory), [stopped, "deleted a: 6 changed".into()]);
        assert_eq!(found(&memory, "secret-a"), [""; 0]);
        assert_eq!(memory.dead_letters(&saga).unwrap(), []);
    }
}

/// The jar crashes before or after every background step of a delete that a rollback stopped: the
/// saga hears one failure, and the policy has one dead letter.
#[test]
fn a_stopped_deletes_failure_is_told_once_around_every_crash() {
    let saga = Address::new(ObjectKind::Saga, "Sweeper", "sweep");
    for (from, sender) in [("sweep", saga), ("ops", Address::policy("Cleaner", "ops"))] {
        let told = |memory: &Memory| match from {
            "sweep" => memory.read(&sender).unwrap().state.as_array().map_or(0, Vec::len),
            _ => memory.dead_letters(&sender).unwrap().len(),
        };
        let calm = sent_and_stopped(from, &sender, Faults::default());
        let start = calm.steps();
        calm.settle_for(600_000).unwrap();
        let steps = calm.steps() - start;
        assert!(steps > 2 && told(&calm) == 1, "{from}: {steps} steps, told {}", told(&calm));
        for step in 0..steps {
            for crash in [Crash::Before, Crash::After] {
                let memory = sent_and_stopped(from, &sender, Faults::default());
                memory.crash_at(memory.steps() + step, crash);
                memory.settle_for(600_000).unwrap();
                assert_eq!(told(&memory), 1, "{from} {crash:?} step {step}");
            }
        }
    }
}

/// A policy's delete that a rollback stops is dead-lettered at the policy, once, saying why: nothing
/// else would show that the jar is still there.
#[test]
fn a_policys_delete_that_a_rollback_stops_is_dead_lettered_at_the_policy() {
    let policy = Address::policy("Cleaner", "ops");
    for faults in faults() {
        let memory = sent_and_stopped("ops", &policy, faults);
        memory.settle_for(3_600_000).unwrap();
        let dead = memory.dead_letters(&policy).unwrap();
        let [letter] = dead.as_slice() else { panic!("{dead:?}") };
        assert_eq!(
            (letter.target.as_str(), &letter.message["rewrite"]),
            ("Test.agg:Jar/a", &"$delete".into())
        );
        assert!(letter.error.ends_with(": a consumer that may hold copies is not declared"));
        assert_eq!(rows(&memory, &policy, "SELECT 1 FROM gesta_outbox"), [[]; 0]);
    }
}

// ---------------------------------------------------------------------------------------------
// Which consumers may hold copies.
// ---------------------------------------------------------------------------------------------

/// Retiring the consumer says that its copies are not to be told: the rewrite passes over them.
#[test]
fn a_retired_consumer_is_passed_over() {
    for [first, _] in requests() {
        let memory = rolled_back(false);
        refused_for(&memory, &first);
        memory.upgrade(retired());
        assert!(says_done(&memory, &first), "{}", first.rewrite);
        let left = found(&memory, "secret-a");
        assert!(!left.is_empty(), "the late consumers' own copies stay");
        let theirs = |at: &String| at.contains("Late") || at.starts_with("d1 ");
        assert!(left.iter().all(theirs), "{left:?}");
    }
}

/// A consumer told of a delete holds nothing from before it, so it stands in the way of no later
/// one, compacted or not.
#[test]
fn a_consumer_told_of_a_delete_does_not_block_the_next() {
    for compacted in [false, true] {
        let memory = memory(late());
        label(&memory, "a", &["secret-a", "plain"]);
        memory.settle().unwrap();
        if compacted {
            memory.compact(&jar("a")).unwrap();
            memory.settle().unwrap();
        }
        assert!(says_done(&memory, &delete("d1")));
        memory.upgrade(early());
        label(&memory, "a", &["secret-a"]);
        memory.settle().unwrap();
        assert!(says_done(&memory, &delete("d2")), "compacted {compacted}");
        memory.upgrade(late());
        memory.settle().unwrap();
        assert_eq!(found(&memory, "secret-a"), [""; 0], "compacted {compacted}");
    }
}

/// A consumer added after a compaction starts at its base. Until it has been sent something past
/// that, a rollback leaves it nothing to be told.
#[test]
fn a_consumer_sent_nothing_yet_does_not_block() {
    for [first, _] in requests() {
        let memory = memory(early());
        label(&memory, "a", &["secret-a", "plain"]);
        memory.settle().unwrap();
        // Rolled up, and the events before the base still there.
        memory.compact(&jar("a")).unwrap();
        memory.upgrade(late());
        assert!(memory.touch(&jar("a")).unwrap());
        let cursors = memory.cursors(&jar("a")).unwrap();
        assert_eq!(cursors.get("view:LateEach"), Some(&Cursor::Lagging { through: 2 }));
        assert_eq!(memory.compaction_status(&jar("a")).unwrap().floor, 0);
        memory.upgrade(early());
        let answer = memory.rewrite_waiting(&jar("a"), &first).unwrap();
        assert!(matches!(answer, RewriteResponse::Done { .. }), "{answer:?}");
    }
}

/// A jar compacted to nothing, whose late consumers were sent only events it has since removed:
/// what it remembers of them is that they are holders.
#[test]
fn a_holder_of_events_removed_blocks_though_nothing_is_left_of_them() {
    for [first, _] in requests() {
        let memory = memory(late());
        label(&memory, "a", &["secret-a"]);
        memory.send(&jar("a"), &put("a-empty", -1, "")).unwrap();
        memory.settle().unwrap();
        memory.compact(&jar("a")).unwrap();
        memory.settle().unwrap();
        assert_eq!(rows(&memory, &jar("a"), "SELECT 1 FROM gesta_events"), [[]; 0]);
        let floor = memory.compaction_status(&jar("a")).unwrap().floor;
        let cursor = memory.cursors(&jar("a")).unwrap()["view:LateShelf"];
        assert_eq!((floor, cursor), (2, Cursor::Live { seq: 2 }));
        memory.upgrade(early());
        refused_for(&memory, &first);
        assert_reaches_every_copy(&memory, &first, "only holders");
    }
}

/// Something else for [`LateShelf`] to read. With a bug: it cannot fold the label `fragile`.
struct Crate;

impl Aggregate for Crate {
    const NAME: &'static str = "Crate";
    type State = ();
    type Event = Jarred;

    fn initial() {}

    fn evolve(_: &mut (), event: &Jarred) {
        let fragile = matches!(event, Jarred::Put { label, .. } if label == "fragile");
        assert!(!fragile, "a fragile crate");
    }
}

/// Labels every item of a crate `fragile`.
struct Stamp;

impl Rewrite for Stamp {
    const NAME: &'static str = "Stamp";
    type Of = Crate;
    type Input = ();

    fn rewrite(_: &Stored<'_, Crate>, (): &()) -> Rewritten<Jarred> {
        Rewritten::Replace(Jarred::Put { n: 1, label: "fragile".into() })
    }
}

impl Handles<Put> for Crate {
    fn decide(_: &(), put: &Put, _: &Cx<'_>) -> Result<Vec<Jarred>, String> {
        Ok(vec![Jarred::Put { n: put.n, label: put.label.clone() }])
    }

    fn reply((): &(), _: &[Jarred]) -> i64 {
        0
    }
}

impl ViewOf<Crate> for LateShelf {
    fn keys(_: &Envelope<Jarred>) -> Keys {
        Keys::one("all")
    }

    fn evolve(_: &mut Sum, _: &Envelope<Jarred>) {}
}

/// A view that is declared but no longer reads jars was sent their events all the same, and this
/// build cannot say which of its keys hold them.
#[test]
fn a_view_that_stopped_reading_the_aggregate_blocks_too() {
    assert_eq!(<LateShelf as View>::NAME, "LateShelf");
    let model = |reads_jars: bool| {
        builder::<1>(Build::default())
            .aggregate::<Crate>(|a| a.handles::<Put>())
            .view::<LateShelf>(|v| match reads_jars {
                true => v.of::<Jar>().of::<Crate>(),
                false => v.of::<Crate>(),
            })
            .build()
            .unwrap()
    };
    let memory = memory(model(true));
    label(&memory, "a", &["secret-a"]);
    memory.settle().unwrap();
    memory.upgrade(model(false));
    for [first, _] in requests() {
        assert_eq!(refused_for(&memory, &first), "view:LateShelf");
    }
    memory.upgrade(model(true));
    assert!(says_done(&memory, &relabel("secret-a", "x1")));
    assert_eq!(found(&memory, "secret-a"), [""; 0]);
}

// ---------------------------------------------------------------------------------------------
// Rolled back while it runs, or before its notices are delivered.
// ---------------------------------------------------------------------------------------------

/// A rewrite accepted by the build that declares the consumer, rolled back after each number of
/// the jar's alarms: at any point of its pages, its copies and its end, with its notices sent,
/// waiting or not made yet.
#[test]
fn a_rollback_at_any_point_of_a_rewrite_leaves_no_copy() {
    for [first, second] in requests() {
        let mut points = 0;
        for alarms in 0..200 {
            let memory = memory(late());
            // Pages of two rows: every step is an alarm's own.
            memory.set_limits(Limits { segment_rows: 2, archive_keep: 1_000, ..small() }).unwrap();
            label(&memory, "a", &["secret-a"; 6]);
            memory.settle().unwrap();
            let accepted = memory.rewrite(&jar("a"), &first).unwrap();
            assert!(matches!(accepted, RewriteResponse::Accepted { .. }), "{accepted:?}");
            for _ in 0..alarms {
                memory.alarm(&jar("a")).unwrap();
            }
            let quiet = memory.lanes(&jar("a")).unwrap().is_empty()
                && matches!(memory.rewrite(&jar("a"), &first), Ok(RewriteResponse::Done { .. }));
            memory.upgrade(early());
            memory.settle_for(600_000).unwrap();
            assert_reaches_every_copy(&memory, &second, &format!("rolled back after {alarms}"));
            points += 1;
            if quiet {
                break;
            }
        }
        assert!(points > 3, "only {points} points: the rewrite ran in one alarm");
    }
}

/// Six labels, two to a page, and `request` accepted and one page in, when a rollback comes.
fn stopped_by_a_rollback(request: &RewriteRequest) -> Memory {
    let memory = memory(late());
    // A page an alarm.
    let limits = Limits { segment_rows: 2, archive_keep: 1_000, refold_pages: 1, ..small() };
    memory.set_limits(limits).unwrap();
    label(&memory, "a", &["secret-a"; 6]);
    memory.settle().unwrap();
    memory.rewrite(&jar("a"), request).unwrap();
    let at = |memory: &Memory| match memory.rewrite(&jar("a"), request).unwrap() {
        RewriteResponse::Accepted { progress } => (progress.state, progress.cursor),
        other => panic!("{other:?}"),
    };
    while at(&memory).1 == 0 {
        memory.alarm(&jar("a")).unwrap();
    }
    assert_eq!(at(&memory), ("running".into(), 2), "{}", request.rewrite);
    memory.upgrade(early());
    memory
}

/// What a rewrite a rollback stopped leaves: how it ended, the jar, what waits for the late
/// consumers, and every copy left.
fn stopped(memory: &Memory, request: &RewriteRequest) -> Json {
    let answer = memory.rewrite(&jar("a"), request).unwrap();
    let RewriteResponse::Failed { error, changed } = &answer else { panic!("{answer:?}") };
    assert!(error.contains(FIRST), "{error}");
    let waiting = "SELECT target, body, attempts FROM gesta_outbox ORDER BY target, id";
    json!({
        "error": error,
        "changed": changed,
        "jar": format!("{:?}", kept(memory)),
        "rewrites": format!("{:?}", rows(memory, &jar("a"), "SELECT rewrites FROM gesta_meta")),
        "waiting": format!("{:?}", rows(memory, &jar("a"), waiting)),
        "found": found(memory, "secret-a"),
        "each": memory.read(&Address::view("Each", "a")).unwrap().state,
        "dead": format!("{:?}", memory.dead_letters(&jar("a")).unwrap()),
    })
}

/// A rollback stops a rewrite at its next page. It ends failed, naming the consumer. A rewrite's
/// first page stays rewritten; a delete's events all stay, with the jar's state, for the next
/// delete to tell everyone of.
#[test]
fn a_rollback_stops_a_running_rewrite_at_its_next_page() {
    for [first, second] in requests() {
        let memory = stopped_by_a_rollback(&first);
        memory.settle_for(600_000).unwrap();
        let left = stopped(&memory, &first);
        assert_eq!((&left["changed"], &left["dead"]), (&json!(2), &json!("[]")));
        let events = rows(&memory, &jar("a"), "SELECT payload FROM gesta_events ORDER BY seq");
        let secret = events.iter().map(|row| format!("{row:?}").contains("secret-a"));
        let pages = if first.rewrite == "Relabel" { [false, true, true] } else { [true; 3] };
        assert_eq!(secret.collect::<Vec<_>>(), pages.map(|page| [page; 2]).concat());
        assert_eq!(memory.read(&jar("a")).unwrap().state["total"], json!(6));
        assert_reaches_every_copy(&memory, &second, "stopped at a page");
    }
}

/// The jar crashes before or after every background step of a rewrite or delete that a rollback
/// stopped: it ends as the uncrashed one does, and the next one reaches every copy.
#[test]
fn crashes_around_every_step_of_a_stopped_rewrite_converge() {
    for [first, second] in requests() {
        let calm = stopped_by_a_rollback(&first);
        let start = calm.steps();
        calm.settle_for(600_000).unwrap();
        let steps = calm.steps() - start;
        let expected = stopped(&calm, &first);
        assert!(steps > 4, "{steps} steps");
        for step in 0..steps {
            for crash in [Crash::Before, Crash::After] {
                let case = format!("{} {crash:?} step {step}", first.rewrite);
                let memory = stopped_by_a_rollback(&first);
                memory.crash_at(memory.steps() + step, crash);
                memory.settle_for(600_000).unwrap();
                assert_eq!(stopped(&memory, &first), expected, "{case}");
                assert_reaches_every_copy(&memory, &second, &case);
            }
        }
    }
}

/// A rewrite whose pages race the jar's own upgrade to the rolled-back build, in random orders, with
/// a crash and a failed delivery or a lost acknowledgement: stopped or done, it says that it is done
/// only if no copy is left once the consumers are back.
#[test]
fn a_rewrite_racing_a_rollback_is_done_only_if_no_copy_is_left() {
    for [request, _] in requests() {
        let ends = Rc::new(RefCell::new(BTreeMap::<bool, usize>::new()));
        let tally = Rc::clone(&ends);
        let explored = Explorer::new(late())
            .limits(Limits { segment_rows: 2, archive_keep: 1_000, refold_pages: 1, ..small() })
            .bounds(Bounds { deviations: 0, faults: 0, crashes: 0, depth: 2_000 })
            .walks(30, Bounds { deviations: 8, faults: 1, crashes: 1, depth: 2_000 })
            .seed(7)
            // How far it is when the jar's build changes decides how the rewrite ends.
            .fingerprint(|_| Ok(Json::Null))
            .check(move |memory| {
                let done = "SELECT 1 FROM gesta_rewrites WHERE state = 'done'";
                let done = !memory.object_query(&jar("a"), done).unwrap().is_empty();
                *tally.borrow_mut().entry(done).or_default() += 1;
                match found(memory, "secret-a") {
                    left if done && !left.is_empty() => Err(format!("done, and left {left:?}")),
                    _ => Ok(()),
                }
            })
            .explore(|world| {
                let memory = world.memory();
                memory.migrate("DB", jars::MIGRATIONS).unwrap();
                memory.migrate("APART", jars::MIGRATIONS).unwrap();
                label(memory, "a", &["secret-a"; 5]);
                memory.settle().unwrap();
                world.rollout(early());
                let _ = world.rewrite(&jar("a"), &request);
                world.rolled_out();
                world.rollout(late());
                world.rolled_out();
            })
            .unwrap_or_else(|failure| panic!("{failure}"));
        println!("{} racing a rollback: {explored}, done {:?}", request.rewrite, ends.borrow());
        assert_eq!(ends.borrow().len(), 2, "some done and some not: {:?}", ends.borrow());
    }
}

/// A rewrite that ended before the rollback has said that it is done. Its notices, and the recalls
/// of a compacted jar, were still on their way: they wait for the consumer, and reach it without the
/// rewrite being sent again.
#[test]
fn notices_on_their_way_at_a_rollback_wait_for_the_consumer() {
    for compacted in [false, true] {
        for [first, _] in requests() {
            let case = format!("{}, compacted {compacted}", first.rewrite);
            let memory = memory(late());
            label(&memory, "a", &["secret-a", "plain"]);
            memory.settle().unwrap();
            if compacted {
                memory.compact(&jar("a")).unwrap();
                memory.settle().unwrap();
            }
            let ended = "SELECT 1 FROM gesta_rewrites WHERE state = 'done'";
            memory.rewrite(&jar("a"), &first).unwrap();
            while rows(&memory, &jar("a"), ended).is_empty() {
                memory.alarm(&jar("a")).unwrap();
            }
            memory.upgrade(early());
            memory.settle_for(3_600_000).unwrap();
            let attempts = "SELECT DISTINCT attempts FROM gesta_outbox WHERE target != 'd1:DB'";
            let attempts = rows(&memory, &jar("a"), attempts);
            assert_eq!(attempts, [[SqlValue::int(0)]], "{case}: an attempt was counted");
            let left = found(&memory, "secret-a");
            assert!(
                ["LateShelf", "LateEach", "LateCopies", "d1 APART"]
                    .iter()
                    .all(|late| { left.iter().any(|at| at.contains(late)) }),
                "{case}: told before the rollback: {left:?}"
            );
            memory.upgrade(late());
            memory.settle().unwrap();
            assert_eq!(found(&memory, "secret-a"), [""; 0], "{case}");
            assert_eq!(memory.dead_letters(&jar("a")).unwrap(), [], "{case}");
        }
    }
}

/// Retiring the consumer drops the notices that wait for it, and its lanes with them.
#[test]
fn retiring_the_consumer_drops_the_notices_that_wait_for_it() {
    for [first, _] in requests() {
        let memory = memory(late());
        label(&memory, "a", &["secret-a", "plain"]);
        memory.settle().unwrap();
        memory.rewrite(&jar("a"), &first).unwrap();
        memory.upgrade(early());
        memory.settle_for(600_000).unwrap();
        // All but `LateRows`', whose database this build has.
        assert_eq!(memory.lanes(&jar("a")).unwrap().len(), 4, "{}", first.rewrite);
        memory.upgrade(retired());
        memory.settle().unwrap();
        assert_eq!(memory.lanes(&jar("a")).unwrap(), [], "{}", first.rewrite);
        assert_eq!(memory.dead_letters(&jar("a")).unwrap(), [], "{}", first.rewrite);
    }
}

/// A key that cannot be reached is sent the notice for as long as it takes, whatever
/// `max_attempts` says: a dead letter would leave it the copies.
#[test]
fn a_notice_to_a_key_out_of_reach_is_never_given_up_on() {
    for [first, _] in requests() {
        let memory = memory(early());
        memory.set_limits(Limits { max_attempts: 1, ..Limits::default() }).unwrap();
        label(&memory, "a", &["secret-a"; 3]);
        memory.settle().unwrap();
        memory.set_fault_targets(["Test.view:Shelf"]);
        memory.set_faults(Faults { fail_delivery: 1.0, seed: 1, ..Faults::default() });
        memory.rewrite(&jar("a"), &first).unwrap();
        memory.settle_for(3_600_000).unwrap();
        assert_eq!(memory.dead_letters(&jar("a")).unwrap(), [], "{}", first.rewrite);
        assert!(!found(&memory, "secret-a").is_empty());
        memory.set_faults(Faults::default());
        memory.settle().unwrap();
        assert_eq!(found(&memory, "secret-a"), [""; 0], "{}", first.rewrite);
    }
}

// ---------------------------------------------------------------------------------------------
// A delete that stops.
// ---------------------------------------------------------------------------------------------

/// How many of a jar's labels are secret, in one row of D1 a jar: one counted or taken out twice
/// shows. With `BUG`, it cannot take out a jar's fourth event.
struct Secrets<const BUG: bool>;

impl<const BUG: bool> Projection for Secrets<BUG> {
    const NAME: &'static str = "Secrets";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = jars::DB;
}

fn secret(event: Option<&Envelope<Jarred>>) -> i64 {
    let label = event.and_then(|e| match &e.event {
        Jarred::Put { label, .. } => Some(label),
        _ => None,
    });
    i64::from(label.is_some_and(|label| label.contains("secret")))
}

impl<const BUG: bool> ProjectionOf<Jar> for Secrets<BUG> {
    fn project(e: &Envelope<Jarred>, sql: &mut Sql) {
        sql.exec(
            "INSERT INTO late_rows (jar, seq, n, label) VALUES (?1, 0, ?2, '')
             ON CONFLICT (jar, seq) DO UPDATE SET n = n + excluded.n",
            [e.stream.id.as_str().into(), secret(Some(e)).into()],
        );
    }
}

impl<const BUG: bool> RewriteOf<Jar> for Secrets<BUG> {
    fn rewrite(old: &Envelope<Jarred>, new: Option<&Envelope<Jarred>>, sql: &mut Sql) {
        assert!(!BUG || new.is_some() || old.seq != 4, "a bug at 4");
        sql.exec(
            "UPDATE late_rows SET n = n + ?2 WHERE jar = ?1 AND seq = 0",
            [old.stream.id.as_str().into(), (secret(new) - secret(Some(old))).into()],
        );
    }
}

impl<const BUG: bool> RecallOf<Jar> for Secrets<BUG> {
    fn recall(_: &StreamId, _: u64, _: &Recalled<'_>, _: &mut Sql) {}
}

fn builder_with_secrets<const BUG: bool>(late: bool) -> ModelBuilder {
    build(late).projection::<Secrets<BUG>>(|p| p.of::<Jar>().rewrites::<Jar>().recalls::<Jar>())
}

fn with_secrets<const BUG: bool>(late: bool) -> Model {
    builder_with_secrets::<BUG>(late).build().unwrap()
}

/// [`Secrets`]' count for jar `a`.
fn secrets(memory: &Memory) -> i64 {
    let sql = "SELECT n FROM late_rows WHERE jar = 'a' AND seq = 0";
    memory.query("DB", sql, []).unwrap()[0]["n"].as_i64().unwrap()
}

/// A jar of six secret labels, two to a page: a delete stops at its second page.
fn half_deletable() -> Memory {
    let memory = memory(with_secrets::<true>(false));
    memory.set_limits(Limits { segment_rows: 2, archive_keep: 1_000, ..small() }).unwrap();
    label(&memory, "a", &["secret-a"; 6]);
    memory
}

/// Delete `d1`, which [`Secrets`] stops.
#[track_caller]
fn stop_a_delete(memory: &Memory) {
    let answer = memory.rewrite_waiting(&jar("a"), &delete("d1")).unwrap();
    let RewriteResponse::Failed { error, changed: 2 } = &answer else { panic!("{answer:?}") };
    assert!(error.contains("a bug at 4"), "{error}");
}

/// A delete that fails at an event has not told the consumers of the events after it. The jar
/// keeps its events, the one way to those copies, and its state, receipts and key with them: the
/// next delete reaches them all.
#[test]
fn a_delete_that_stops_can_be_sent_again() {
    let memory = half_deletable();
    memory.settle().unwrap();
    let sealed = memory.rewrite_waiting(&jar("a"), &seal("nothing", None, "s1")).unwrap();
    assert!(matches!(sealed, RewriteResponse::Done { .. }), "{sealed:?}");
    let before = kept(&memory);
    stop_a_delete(&memory);
    memory.settle().unwrap();
    assert_eq!(kept(&memory), before);
    label(&memory, "a", &["plain"]);
    memory.upgrade(with_secrets::<false>(false));
    assert!(says_done(&memory, &delete("d2")));
    assert_eq!(found(&memory, "secret-a"), [""; 0]);
}

/// A saga hears each delete that a handler's bug stops, and the one that ends once it is fixed.
#[test]
fn a_saga_hears_each_of_its_deletes_that_a_bug_stops() {
    let build = |late| builder_with_secrets::<true>(late).saga::<Sweeper>(Sweeper::wire);
    let memory = memory(build(false).build().unwrap());
    memory.set_limits(Limits { segment_rows: 2, archive_keep: 1_000, ..small() }).unwrap();
    label(&memory, "a", &["secret-a"; 6]);
    label(&memory, "sweep", &["delete a"]);
    // A timer fires in the settle after its time has come.
    for _ in 0..3 {
        memory.settle_for(70_000).unwrap();
    }
    let saga = Address::new(ObjectKind::Saga, "Sweeper", "sweep");
    let heard: Heard = serde_json::from_value(memory.read(&saga).unwrap().state).unwrap();
    assert_eq!(heard.0.len(), 3, "one, and one more each minute: {heard:?}");
    let stopped =
        |heard: &String| heard.starts_with("not deleted a after 2") && heard.contains("a bug at 4");
    assert!(heard.0.iter().all(stopped), "{heard:?}");

    let fixed = builder_with_secrets::<false>(false).saga::<Sweeper>(Sweeper::wire);
    memory.upgrade(fixed.build().unwrap());
    memory.settle().unwrap();
    let after: Heard = serde_json::from_value(memory.read(&saga).unwrap().state).unwrap();
    assert_eq!(after.0, [heard.0, vec!["deleted a: 6 changed".into()]].concat());
    assert_eq!(memory.dead_letters(&saga).unwrap(), []);
}

/// A delete that stops drops the copies of the events it told of, and no others: an event the jar
/// keeps and has yet to deliver is delivered.
#[test]
fn a_delete_that_stops_drops_only_what_it_told_of() {
    let memory = half_deletable();
    stop_a_delete(&memory);
    memory.settle().unwrap();
    let four = ["a: 1 secret-a"; 4];
    assert_eq!(sum(&memory, "Shelf", "all").heard, four);
    assert_eq!(sum(&memory, "Each", "a").heard, four);
    assert_eq!(secrets(&memory), 4);
    assert_eq!(memory.dead_letters(&jar("a")).unwrap(), []);
}

/// A projection may apply a difference, so it is told once that an event dropped, whatever comes
/// after: the next delete, or a rewrite in between. Also when its batches waited for the database
/// through all of it.
#[test]
fn a_delete_sent_again_takes_nothing_out_of_a_projection_twice() {
    for down in [false, true] {
        for relabelled in [false, true] {
            let case = format!("down {down}, relabelled {relabelled}");
            let memory = half_deletable();
            if down {
                memory.take_down("DB");
            } else {
                memory.settle().unwrap();
            }
            stop_a_delete(&memory);
            memory.upgrade(with_secrets::<false>(false));
            if relabelled {
                let answer = memory.rewrite_waiting(&jar("a"), &relabel("secret-a", "r1"));
                assert!(matches!(answer, Ok(RewriteResponse::Done { .. })), "{case}: {answer:?}");
            }
            memory.bring_up("DB");
            memory.settle().unwrap();
            assert_eq!(secrets(&memory), if relabelled { 0 } else { 4 }, "{case}");
            assert!(says_done(&memory, &delete("d2")), "{case}");
            assert_eq!(secrets(&memory), 0, "{case}");
            assert_eq!(memory.dead_letters(&jar("a")).unwrap(), [], "{case}");
        }
    }
}

/// A key that is merging the jar's history hears of a delete that then stops, at any point of the
/// merge. The jar keeps the events, and the key's pulls go on: the merge ends.
#[test]
fn a_merge_goes_on_past_a_delete_that_stops() {
    let mut heard_mid_merge = 0;
    for alarms in 0..12 {
        let memory = memory(with_secrets::<true>(false));
        let limits = Limits { discover_rows: 2, feed_page: 1, segment_rows: 2, ..small() };
        memory.set_limits(Limits { archive_keep: 1_000, ..limits }).unwrap();
        label(&memory, "a", &["secret-a"; 6]);
        memory.settle().unwrap();
        memory.upgrade(with_secrets::<true>(true));
        assert!(memory.touch(&jar("a")).unwrap());
        for _ in 0..alarms {
            memory.alarm(&jar("a")).unwrap();
        }
        stop_a_delete(&memory);
        let shelf = Address::view("LateShelf", "all");
        let ordinals = "SELECT 1 FROM gesta_feed_rewrites";
        heard_mid_merge +=
            memory.object_query(&shelf, ordinals).map_or(0, |rows| usize::from(!rows.is_empty()));
        memory.settle().unwrap_or_else(|error| panic!("after {alarms} alarms: {error}"));
        let heard = sum(&memory, "LateShelf", "all").heard.len();
        assert!((4..=6).contains(&heard), "after {alarms} alarms: heard {heard}");
        memory.upgrade(with_secrets::<false>(true));
        assert!(says_done(&memory, &delete("d2")));
        assert_eq!(found(&memory, "secret-a"), [""; 0], "after {alarms} alarms");
    }
    assert!(heard_mid_merge > 0, "no key heard of the delete while it merged");
}

/// So does the merge of a key that heard of a rewrite whose refold then panics.
#[test]
fn a_merge_goes_on_past_a_rewrite_whose_refold_panics() {
    let model = |late: bool| {
        let builder =
            Model::builder("Test").aggregate::<Crate>(|a| a.handles::<Put>()).rewrite::<Stamp>();
        match late {
            true => builder.view::<LateShelf>(|v| v.of::<Crate>()),
            false => builder,
        }
        .build()
        .unwrap()
    };
    let (krate, shelf) = (Address::aggregate("Crate", "a"), Address::view("LateShelf", "all"));
    let mut heard_mid_merge = 0;
    for alarms in 0..12 {
        let memory = Memory::new(model(false));
        let limits = Limits { discover_rows: 2, feed_page: 1, segment_rows: 2, ..small() };
        memory.set_limits(Limits { archive_keep: 1_000, ..limits }).unwrap();
        for n in 0..6 {
            memory.send(&krate, &put(&format!("a-{n}"), 1, "plain")).unwrap();
        }
        memory.settle().unwrap();
        memory.upgrade(model(true));
        assert!(memory.touch(&krate).unwrap());
        for _ in 0..alarms {
            memory.alarm(&krate).unwrap();
        }
        let stamp = RewriteRequest { rewrite: "Stamp".into(), input: Json::Null, id: "s1".into() };
        let answer = memory.rewrite_waiting(&krate, &stamp).unwrap();
        let RewriteResponse::Failed { error, changed: 6 } = &answer else { panic!("{answer:?}") };
        assert!(error.contains("a fragile crate"), "{error}");
        // Its notices go out one alarm at a time from here.
        let ordinals = "SELECT 1 FROM gesta_feed_rewrites";
        let heard = |memory: &Memory| {
            memory.object_query(&shelf, ordinals).is_ok_and(|rows| !rows.is_empty())
        };
        heard_mid_merge += usize::from((0..12).any(|_| {
            memory.alarm(&krate).unwrap();
            heard(&memory)
        }));
        memory.settle().unwrap_or_else(|error| panic!("after {alarms} alarms: {error}"));
        let merged = memory.read(&shelf).unwrap();
        assert_eq!((merged.version, merged.merging), (6, false), "after {alarms} alarms");
    }
    assert!(heard_mid_merge > 0, "no key heard of the rewrite while it merged");
}

/// Every kind of late consumer holds a copy, and the jar a cursor for each.
#[test]
fn the_fixture_feeds_every_kind_of_late_consumer() {
    let memory = rolled_back(false);
    let left = found(&memory, "secret-a");
    for place in ["LateShelf", "LateEach", "sink LateCopies", "d1 DB", "d1 APART"] {
        assert!(left.iter().any(|at| at.contains(place)), "{place}: {left:?}");
    }
    let cursors = memory.cursors(&jar("a")).unwrap();
    assert!(LATE.iter().all(|target| cursors.contains_key(*target)), "{cursors:?}");
}
