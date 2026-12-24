//! Rewriting and deleting an instance from a build that does not declare a consumer it has fed: a
//! rollback past a view or projection. The consumer's copies are out of that build's reach, so a
//! rewrite may not say it is done, and one sent once the consumer is back leaves no copy anywhere.
//!
//! The ignored tests fail today. They specify a design that is not built:
//! `docs/superpowers/specs/2026-12-24-undeclared-consumers-design.md`. Run them with `--ignored`.

mod jars;

use gesta_core::{
    Address, Binding, Envelope, Handler, Model, Projection, ProjectionOf, RecallOf, Recalled,
    RewriteOf, Sql, StreamId, bindings::D1,
};
use gesta_host::{Cursor, RewriteRequest, RewriteResponse, RunState};
use gesta_memory::{Limits, Memory};
use jars::{
    Build, Jar, Jarred, builder, delete, jar, memory, put, relabel, small, stream, sum, table,
};
use serde_json::json;

/// [`jars::Copies`], added late.
struct LateCopies;

impl Handler for LateCopies {
    const NAME: &'static str = "LateCopies";
}

/// The build with the late consumers: one of every kind.
fn late() -> Model {
    builder::<1>(Build { late: true, ..Build::default() })
        .handler::<LateCopies>(|h| h.of::<Jar>().rewrites::<Jar>())
        .build()
        .unwrap()
}

/// The build before them, which a rollback runs again.
fn early() -> Model {
    jars::model(Build::default())
}

/// Put each of `labels` in jar `id`, one coin a put.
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
#[ignore = "fails until rewrites are refused past an undeclared consumer"]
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

/// Sent again once the consumer is back, it reaches every copy: at a merged view key, a streamed
/// one, in D1 and in a handler's store, archived or not.
#[test]
#[ignore = "fails until rewrites are refused past an undeclared consumer"]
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
#[ignore = "fails until rewrites are refused past an undeclared consumer"]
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
        let total: i64 = rows.iter().map(|(_, n, _)| n).sum();
        assert_eq!(sum(&memory, "LateEach", "a").total, total, "{}", first.rewrite);
        assert_eq!(sum(&memory, "LateShelf", "all").total, total, "{}", first.rewrite);
    }
}

/// A compacted jar's rewrite fails for the events it removed, and names the consumer. It also
/// rewrites the events the jar still holds: the consumer has to hear of those too.
#[test]
#[ignore = "fails until rewrites are refused past an undeclared consumer"]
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
#[ignore = "fails until rewrites are refused past an undeclared consumer"]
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
#[ignore = "fails until rewrites are refused past an undeclared consumer"]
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
}

// ---------------------------------------------------------------------------------------------
// Rolled back while it runs, or before its notices are delivered.
// ---------------------------------------------------------------------------------------------

/// A rewrite accepted by the build that declares the consumer, rolled back after each number of
/// the jar's alarms: at any point of its pages, its copies and its end, with its notices sent,
/// waiting or not made yet.
#[test]
#[ignore = "fails until rewrites are refused past an undeclared consumer"]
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

/// A rewrite that ended before the rollback has said that it is done. Its notices were still on
/// their way: they wait for the consumer, and reach it without the rewrite being sent again.
#[test]
#[ignore = "fails until rewrites are refused past an undeclared consumer"]
fn notices_on_their_way_at_a_rollback_wait_for_the_consumer() {
    for [first, _] in requests() {
        let memory = memory(late());
        label(&memory, "a", &["secret-a", "plain"]);
        memory.settle().unwrap();
        let answer = memory.rewrite(&jar("a"), &first).unwrap();
        assert!(matches!(answer, RewriteResponse::Done { .. }), "{answer:?}");
        memory.upgrade(early());
        memory.settle_for(3_600_000).unwrap();
        memory.upgrade(late());
        memory.settle().unwrap();
        assert_eq!(found(&memory, "secret-a"), [""; 0], "{}", first.rewrite);
        assert_eq!(memory.dead_letters(&jar("a")).unwrap(), [], "{}", first.rewrite);
    }
}

// ---------------------------------------------------------------------------------------------
// A delete that stops.
// ---------------------------------------------------------------------------------------------

/// A projection with a bug: it cannot delete the row of a jar's fourth event.
struct Buggy<const BUG: bool>;

impl<const BUG: bool> Projection for Buggy<BUG> {
    const NAME: &'static str = "Buggy";
    type Database = D1;
    const DATABASE: Binding<D1> = jars::DB;
}

impl<const BUG: bool> ProjectionOf<Jar> for Buggy<BUG> {
    fn project(_: &Envelope<Jarred>, _: &mut Sql) {}
}

impl<const BUG: bool> RewriteOf<Jar> for Buggy<BUG> {
    fn rewrite(old: &Envelope<Jarred>, _: Option<&Envelope<Jarred>>, _: &mut Sql) {
        assert!(!BUG || old.seq != 4, "a bug at 4");
    }
}

impl<const BUG: bool> RecallOf<Jar> for Buggy<BUG> {
    fn recall(_: &StreamId, _: u64, _: &Recalled<'_>, _: &mut Sql) {}
}

fn with_buggy<const BUG: bool>() -> Model {
    builder::<1>(Build::default())
        .projection::<Buggy<BUG>>(|p| p.of::<Jar>().rewrites::<Jar>().recalls::<Jar>())
        .build()
        .unwrap()
}

/// A delete that fails at an event has not told the consumers of the events after it. The jar
/// keeps its events, the one way to those copies: the next delete reaches them all.
#[test]
#[ignore = "fails until rewrites are refused past an undeclared consumer"]
fn a_delete_that_stops_can_be_sent_again() {
    let memory = memory(with_buggy::<true>());
    memory.set_limits(Limits { segment_rows: 2, archive_keep: 1_000, ..small() }).unwrap();
    label(&memory, "a", &["secret-a"; 6]);
    memory.settle().unwrap();
    let answer = memory.rewrite_waiting(&jar("a"), &delete("d1")).unwrap();
    assert!(matches!(answer, RewriteResponse::Failed { .. }), "{answer:?}");
    memory.settle().unwrap();
    memory.upgrade(with_buggy::<false>());
    assert!(says_done(&memory, &delete("d2")));
    assert_eq!(found(&memory, "secret-a"), [""; 0]);
}

/// Every kind of late consumer holds a copy, and the jar a cursor for each.
#[test]
fn the_fixture_feeds_every_kind_of_late_consumer() {
    let memory = rolled_back(false);
    let left = found(&memory, "secret-a");
    for place in ["LateShelf", "LateEach", "sink LateCopies", "d1 DB"] {
        assert!(left.iter().any(|at| at.contains(place)), "{place}: {left:?}");
    }
    let cursors = memory.cursors(&jar("a")).unwrap();
    let theirs = cursors.keys().filter(|target| target.contains("Late")).count();
    assert_eq!(theirs, 4, "{cursors:?}");
}
