//! A deployment rolled back while a consumer it added is still being filled. The older build does
//! not declare the consumer, so it can reach neither the consumer nor its run. What an instance
//! owes them waits; everything else goes on; and once the consumer is back, its backfill finishes
//! by itself, with every event and the right counts.

mod jars;

use std::sync::Arc;

use gesta_core::{
    Address, Aggregate, Binding, Counts, Envelope, Handler, Model, ModelBuilder, Projection,
    ProjectionOf, RecallOf, Recalled, Rewrite, RewriteOf, Rewritten, Sql, Stored, StreamId,
    bindings::Sqlite, directory::Shape,
};
use gesta_host::{BUILD_RETRY, HostError, Object, PullRequest, PullStep, RunState, RunStatus};
use gesta_memory::{Bounds, Explorer, JournalEntry, Limits, Memory, SqliteConn};
use jars::{
    Build, Held, Jar, Jarred, LateEach, LateRows, LateShelf, Word, builder, counted, fill, jar,
    memory, put, sum, table,
};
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
        let Jarred::Put { n, label } = &e.event else { return };
        sql.exec(
            "INSERT INTO rows (jar, seq, n, label) VALUES (?1, ?2, ?3, ?4)",
            [e.stream.id.as_str().into(), e.seq.into(), (*n).into(), label.as_str().into()],
        );
    }
}

impl RewriteOf<Jar> for LateApart {
    fn rewrite(_: &Envelope<Jarred>, _: Option<&Envelope<Jarred>>, _: &mut Sql) {}
}

impl RecallOf<Jar> for LateApart {
    fn recall(_: &StreamId, _: u64, _: &Recalled<'_>, _: &mut Sql) {}
}

/// The targets only the late build declares.
const LATE: [&str; 5] = [
    "view:LateShelf",
    "view:LateEach",
    "projection:LateRows",
    "projection:LateApart",
    "projection:LateCopies",
];

fn with_late() -> ModelBuilder {
    builder::<1>(Build { late: true, ..Build::default() })
        .handler::<LateCopies>(|h| h.of::<Jar>().rewrites::<Jar>())
        .projection::<LateApart>(|p| p.of::<Jar>().rewrites::<Jar>().recalls::<Jar>())
}

/// The build that adds one consumer of every kind.
fn late() -> Model {
    with_late().build().unwrap()
}

/// The build before it, which a rollback runs again.
fn early() -> Model {
    jars::model(Build::default())
}

/// [`early`], with only [`LateEach`] added.
fn with_each() -> ModelBuilder {
    builder::<1>(Build::default()).view::<LateEach>(|v| v.of::<Jar>().keyed_by_source())
}

/// `builder`'s model, with [`LateRows`] added.
fn add_rows(builder: ModelBuilder) -> Model {
    let rows = builder.projection::<LateRows>(|p| p.of::<Jar>().rewrites::<Jar>().recalls::<Jar>());
    rows.build().unwrap()
}

/// The build that removed the late consumers for good.
fn retired() -> Model {
    LATE.iter().fold(builder::<1>(Build::default()), |b, target| b.retire(*target)).build().unwrap()
}

const IDS: [&str; 2] = ["a", "b"];
/// Events in each jar before the late build.
const HISTORY: i64 = 4;

fn small() -> Limits {
    // Pages of two events, and one directory node: a backfill takes a few alarms of each object.
    Limits {
        directory: Shape { depth: 0, leaf: 256 },
        discover_rows: 2,
        feed_page: 2,
        merge_rows: 2,
        ..Limits::default()
    }
}

/// Two jars with history, written by the early build and settled.
fn history() -> Memory {
    let memory = memory(early());
    memory.migrate("APART", jars::MIGRATIONS).unwrap();
    memory.set_limits(small()).unwrap();
    for id in IDS {
        fill(&memory, id, HISTORY);
    }
    memory.settle().unwrap();
    memory
}

/// What each late consumer counts of jar `id`. The merged view counts every jar's.
fn late_counts(memory: &Memory, id: &str) -> Vec<(&'static str, i64)> {
    let coins =
        |rows: Vec<gesta_core::Json>| rows.iter().map(|row| row["n"].as_i64().unwrap()).sum();
    let apart = "SELECT n FROM rows WHERE jar = ?1";
    let copies = memory.sink("LateCopies").into_iter().filter(|entry| entry.stream.id == id);
    vec![
        ("LateEach", sum(memory, "LateEach", id).total),
        ("LateRows", table(memory, "late_rows", id).iter().map(|(_, n, _)| n).sum()),
        ("LateApart", coins(memory.query("APART", apart, [id.into()]).unwrap())),
        ("LateCopies", coins(copies.map(|entry| entry.event).collect())),
    ]
}

fn dead(memory: &Memory) -> Vec<String> {
    let dead = memory.journal().into_iter().filter_map(|entry| match entry {
        JournalEntry::DeadLettered { from, dead } => {
            Some(format!("{from} -> {}: {}", dead.target, dead.error))
        }
        _ => None,
    });
    dead.collect()
}

/// `1 + 2 + … + n`: what `n` puts of [`fill`] add up to.
fn coins(n: i64) -> i64 {
    n * (n + 1) / 2
}

/// Every consumer both builds declare heard all `n` events of each jar.
#[track_caller]
fn assert_others_heard(memory: &Memory, n: i64, case: &str) {
    for id in IDS {
        for (consumer, counts) in counted(memory, id, false) {
            assert_eq!(counts, coins(n), "{case}: {consumer} of {id}");
        }
    }
    let shelf = sum(memory, "Shelf", "all");
    assert_eq!(shelf.total, 2 * coins(n), "{case}: Shelf");
}

fn run(memory: &Memory, target: &str) -> RunStatus {
    memory.backfill_status(target).unwrap()
}

/// Whether every late consumer's run is complete.
fn complete(memory: &Memory) -> Result<(), String> {
    for target in LATE {
        let status = run(memory, target);
        if status.state != RunState::Complete || status.late != 0 {
            return Err(format!("run {status:?}"));
        }
    }
    Ok(())
}

/// Whether every late consumer heard the jars' first events, those stored before the late build.
fn heard_history(memory: &Memory) -> Result<(), String> {
    let shelf = sum(memory, "LateShelf", "all");
    for id in IDS {
        for (consumer, counts) in late_counts(memory, id) {
            if counts < coins(HISTORY) {
                return Err(format!("{consumer} of {id} counts {counts}"));
            }
        }
        for n in 1..=HISTORY {
            let line = format!("{id}: {n} {id}{n}");
            if shelf.heard.iter().filter(|heard| **heard == line).count() != 1 {
                return Err(format!("LateShelf holds {shelf:?}"));
            }
        }
    }
    Ok(())
}

/// What the late consumers lack once each jar holds `n` events: empty when their backfills are
/// complete, count what they should, and left nothing behind.
fn unfinished(memory: &Memory, n: i64) -> Result<(), String> {
    complete(memory)?;
    for id in IDS {
        for (consumer, counts) in late_counts(memory, id) {
            if counts != coins(n) {
                return Err(format!("{consumer} of {id} counts {counts} of {}", coins(n)));
            }
        }
    }
    let shelf = sum(memory, "LateShelf", "all");
    if shelf.total != 2 * coins(n) || shelf.heard.len() != 2 * n as usize {
        return Err(format!("LateShelf holds {shelf:?}"));
    }
    match (memory.pending().unwrap(), dead(memory)) {
        (0, dead) if dead.is_empty() => Ok(()),
        (pending, dead) => Err(format!("{pending} messages pending, dead letters {dead:?}")),
    }
}

/// Every object a backfill involves, in an order that takes it forward.
fn objects() -> Vec<Address> {
    let runs = LATE.iter().map(|target| Address::run(target).unwrap());
    let jars = IDS.iter().map(|id| jar(id));
    let keys = IDS.iter().map(|id| Address::view("LateEach", *id));
    runs.chain([Address::directory("Jar", "")])
        .chain(jars)
        .chain(keys)
        .chain([Address::view("LateShelf", "all")])
        .collect()
}

/// How a backfill starts.
#[derive(Debug, Clone, Copy)]
enum Start {
    /// The admin route starts each run, which walks the directory.
    Walk,
    /// Each instance is woken, finds the consumers lagging, and joins their runs.
    Join,
}

/// The late build over `memory`'s history, `alarms` alarms into its backfills. False when they
/// ended before that.
fn part_way(memory: &Memory, start: Start, alarms: usize) -> bool {
    memory.upgrade(late());
    match start {
        Start::Walk => LATE.iter().for_each(|target| drop(memory.backfill(target).unwrap())),
        Start::Join => IDS.iter().for_each(|id| assert!(memory.touch(&jar(id)).unwrap())),
    }
    let mut ran = 0;
    while unfinished(memory, HISTORY).is_err() {
        for object in objects() {
            if ran == alarms {
                return true;
            }
            memory.alarm(&object).unwrap();
            ran += 1;
        }
    }
    false
}

/// Roll back after every alarm of a backfill, commit, and roll forward. While the consumers are
/// away nothing else waits and nothing is given up on; once they are back, nobody touches an
/// instance, and the backfills finish. An instance whose part was over finds the event it stored
/// meanwhile when it is next touched, as after any rollback.
#[test]
fn a_backfill_rolled_back_at_any_point_finishes_after_a_roll_forward() {
    for start in [Start::Walk, Start::Join] {
        let mut points = 0;
        for alarms in 0.. {
            let memory = history();
            if !part_way(&memory, start, alarms) {
                break;
            }
            points += 1;
            let case = format!("{start:?}, rolled back after {alarms} alarms");
            memory.upgrade(early());
            for id in IDS {
                fill(&memory, id, 1);
            }
            memory.settle_for(3_600_000).unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_others_heard(&memory, HISTORY + 1, &case);
            assert_eq!(dead(&memory), [""; 0], "{case}");

            memory.upgrade(late());
            memory.settle().unwrap_or_else(|error| panic!("{case}: {error}"));
            complete(&memory)
                .and_then(|()| heard_history(&memory))
                .unwrap_or_else(|error| panic!("{case}: {error}"));
            IDS.iter().for_each(|id| assert!(memory.touch(&jar(id)).unwrap()));
            memory.settle().unwrap_or_else(|error| panic!("{case}: {error}"));
            unfinished(&memory, HISTORY + 1).unwrap_or_else(|error| panic!("{case}: {error}"));
        }
        println!("{start:?}: {points} points");
        assert!(points > 10, "{start:?}: {points} points");
    }
}

/// The reported bug: an instance that joined a run it can no longer report to. Its alarms run,
/// and what they delivered is acknowledged.
#[test]
fn an_instance_that_joined_a_run_still_drains_after_a_rollback() {
    let memory = history();
    assert!(part_way(&memory, Start::Join, 0));
    memory.upgrade(early());
    fill(&memory, "a", 1);
    // An alarm delivers six lanes, and what waits goes first once.
    for _ in 0..2 {
        memory.alarm(&jar("a")).unwrap();
    }
    let late: Vec<_> = LATE.iter().map(|t| Address::run(t).unwrap().object_name("Test")).collect();
    let lanes = memory.lanes(&jar("a")).unwrap();
    let others: Vec<_> = lanes.iter().filter(|(lane, _)| !late.contains(lane)).collect();
    assert!(others.is_empty(), "still queued: {others:?}");
}

/// More history for a merged key than one feed page, once the key has finished merging: what a
/// source stored during a rollback, and the whole history of one first seen after the run. The
/// key pulls what it was not pushed.
#[test]
fn a_merged_key_hears_a_feed_longer_than_a_page_after_its_merge() {
    let memory = memory(late());
    memory.migrate("APART", jars::MIGRATIONS).unwrap();
    memory.set_limits(small()).unwrap();
    fill(&memory, "a", 1);
    memory.settle().unwrap();
    assert_eq!(run(&memory, "view:LateShelf").state, RunState::Complete);

    memory.upgrade(early());
    fill(&memory, "a", 9);
    fill(&memory, "b", 10);
    // The directory keeps the finished runs' passes for `b`, which refuses them meanwhile.
    memory.settle_for(3_600_000).unwrap();
    memory.upgrade(late());
    IDS.iter().for_each(|id| assert!(memory.touch(&jar(id)).unwrap()));
    memory.settle().unwrap();
    unfinished(&memory, 10).unwrap();
    // Within a jar, in order.
    let shelf = sum(&memory, "LateShelf", "all");
    for id in IDS {
        let of = |heard: &&String| heard.starts_with(&format!("{id}: "));
        let heard: Vec<&String> = shelf.heard.iter().filter(of).collect();
        let expected: Vec<String> = (1..=10).map(|n| format!("{id}: {n} {id}{n}")).collect();
        assert_eq!(heard, expected.iter().collect::<Vec<_>>());
    }
    // Merged again, it takes live events at once.
    fill(&memory, "a", 1);
    memory.settle().unwrap();
    assert_eq!(sum(&memory, "LateShelf", "all").heard.len(), 21);
}

/// A merging key asks a source for the history it was not pushed. A source still on a build
/// without the view cannot tell which events are the key's: it refuses, and is asked again.
#[test]
fn a_source_on_the_older_build_refuses_a_pull() {
    let db = SqliteConn::open_in_memory().unwrap();
    let source = |model: Model| Object::new(Arc::new(model), jar("a")).unwrap();
    for n in 1..=3 {
        source(early()).handle(&db, &put(&format!("a-{n}"), n, "x"), 1_000).unwrap();
    }
    let request = PullRequest {
        target: "view:LateShelf".into(),
        key: "Test.view:LateShelf/all".into(),
        source: jars::stream("a"),
        after: 0,
        until: 3,
        limit: 10,
    };
    let refused = source(early()).pull(&db, &request, None).unwrap_err();
    assert!(matches!(refused, HostError::UnknownTarget { .. }), "{refused:?}");
    assert_eq!(refused.defer(), Some(BUILD_RETRY));
    let answered = source(late()).pull(&db, &request, None).unwrap();
    assert!(matches!(&answered, PullStep::Answer(answer) if answer.events.len() == 3));
}

/// A run counts each instance once, and every event it discovered, whether or not a rollback
/// came between.
#[test]
fn the_counts_of_a_run_are_those_of_one_never_rolled_back() {
    let counts = |alarms: Option<usize>, start| {
        let memory = history();
        if let Some(alarms) = alarms {
            assert!(part_way(&memory, start, alarms));
            memory.upgrade(early());
            memory.settle_for(3_600_000).unwrap();
            memory.upgrade(late());
        } else {
            part_way(&memory, start, 0);
        }
        memory.settle().unwrap();
        LATE.map(|target| {
            let status = run(&memory, target);
            let passes: Vec<Counts> = status.passes.iter().map(|pass| pass.counts).collect();
            (status.state, passes, status.joined)
        })
    };
    for start in [Start::Walk, Start::Join] {
        let expected = counts(None, start);
        assert!(expected.iter().all(|(state, ..)| *state == RunState::Complete), "{expected:?}");
        for alarms in 0..12 {
            assert_eq!(counts(Some(alarms), start), expected, "{start:?} after {alarms} alarms");
        }
    }
}

/// A consumer removed for good is owed nothing: what waited for it goes, and the instances come
/// to rest.
#[test]
fn retiring_a_consumer_ends_the_wait_for_it() {
    for start in [Start::Walk, Start::Join] {
        for alarms in 0..12 {
            let memory = history();
            assert!(part_way(&memory, start, alarms));
            memory.upgrade(early());
            for id in IDS {
                fill(&memory, id, 1);
            }
            memory.settle_for(60_000).unwrap();
            memory.upgrade(retired());
            // A new jar's leaf has recorded the runs' passes: it sends it none of them.
            fill(&memory, "c", 1);
            memory.settle().unwrap_or_else(|error| panic!("{start:?} {alarms}: {error}"));
            for id in IDS {
                jars::assert_counted(&memory, id, false, coins(HISTORY + 1));
            }
            assert_eq!(memory.pending().unwrap(), 0, "{start:?} {alarms}");
            assert_eq!(dead(&memory), [""; 0], "{start:?} {alarms}");
            for id in IDS {
                let owed = "SELECT name FROM sqlite_master WHERE name = 'gesta_pokes'";
                if memory.object_query(&jar(id), owed).unwrap().is_empty() {
                    continue;
                }
                let owed = memory.object_query(&jar(id), "SELECT target FROM gesta_pokes").unwrap();
                assert!(owed.is_empty(), "{start:?} {alarms}: {id} still owes {owed:?}");
            }
        }
    }
}

/// A jar whose leaf has nothing recorded of a retired consumer's run hears nothing about it, and
/// so does one whose leaf has.
#[test]
fn a_retired_consumers_runs_cost_a_new_instance_nothing() {
    let delivered = |ran: bool| {
        let memory = history();
        if ran {
            assert!(!part_way(&memory, Start::Walk, usize::MAX));
        }
        memory.upgrade(retired());
        memory.settle().unwrap();
        fill(&memory, "c", 1);
        memory.settle().unwrap().delivered
    };
    assert_eq!(delivered(true), delivered(false));
}

/// The last a jar owes a run may be the report alone. Its run begins while the database is away, and
/// the older build, which writes to the same database, delivers the history once it is back. With
/// nothing left to send, the jar looks for the consumer by itself, however long that takes, and
/// also if the build it was rolled back to finishes another backfill meanwhile.
#[test]
fn an_instance_that_owes_only_a_report_finds_the_consumer_again() {
    type Of = fn() -> Model;
    let neither: (Of, Of) = (|| add_rows(builder::<1>(Build::default())), early);
    let each: (Of, Of) = (|| add_rows(with_each()), || with_each().build().unwrap());
    for (case, (late, back)) in [("to neither", neither), ("to LateEach", each)] {
        for alarms in 0..12 {
            for away in [1_000, 3_600_000] {
                let case = format!("{case}, after {alarms} alarms, for {away} ms");
                let memory = history();
                memory.take_down("DB");
                memory.upgrade(late());
                memory.touch(&jar("a")).unwrap();
                let run_of_rows = Address::run("projection:LateRows").unwrap();
                for object in [jar("a"), run_of_rows].iter().cycle().take(alarms) {
                    memory.alarm(object).unwrap();
                }
                memory.upgrade(back());
                memory.bring_up("DB");
                memory.settle_for(away).unwrap();
                memory.upgrade(late());
                memory.settle().unwrap_or_else(|error| panic!("{case}: {error}"));
                let status = run(&memory, "projection:LateRows");
                assert_eq!((status.state, status.late), (RunState::Complete, 0), "{case}");
                assert_eq!(table(&memory, "late_rows", "a").len(), HISTORY as usize, "{case}");
                assert_eq!(dead(&memory), [""; 0], "{case}");
            }
        }
    }
}

/// A leaf sends an instance listed late every pass it has recorded. One for a consumer removed
/// since, and never retired, does not hold up the passes of the runs after it. If the consumer
/// comes back, the instance delivers its history without being touched.
#[test]
fn a_removed_consumer_does_not_hold_up_a_later_run() {
    let shelf = |b: ModelBuilder| b.view::<LateShelf>(|v| v.of::<Jar>());
    let memory = memory(early());
    memory.set_limits(small()).unwrap();
    fill(&memory, "a", HISTORY);
    memory.settle().unwrap();
    memory.upgrade(with_each().build().unwrap());
    memory.backfill("view:LateEach").unwrap();
    memory.settle().unwrap();
    assert_eq!(run(&memory, "view:LateEach").state, RunState::Complete);

    memory.upgrade(early());
    fill(&memory, "b", HISTORY);
    memory.settle_for(3_600_000).unwrap();
    memory.upgrade(shelf(builder::<1>(Build::default())).build().unwrap());
    memory.backfill("view:LateShelf").unwrap();
    memory.settle_for(3_600_000).unwrap();
    assert_eq!(run(&memory, "view:LateShelf").state, RunState::Complete);
    assert_eq!(sum(&memory, "LateShelf", "all").total, 2 * coins(HISTORY));

    memory.upgrade(shelf(with_each()).build().unwrap());
    memory.settle().unwrap();
    assert_eq!(sum(&memory, "LateEach", "b").total, coins(HISTORY));
    assert_eq!(dead(&memory), [""; 0]);
}

/// A rewrite only the late build declares.
struct LateRelabel;

impl Rewrite for LateRelabel {
    const NAME: &'static str = "LateRelabel";
    type Of = Jar;
    type Input = Word;

    fn rewrite(_: &Stored<'_, Jar>, _: &Word) -> Rewritten<Jarred> {
        Rewritten::Keep
    }
}

/// A rewrite run walks the same directory and reports the same way: rolled back past its rewrite,
/// the directory goes on serving, and the run ends once the rewrite is back.
#[test]
fn a_rewrite_run_rolled_back_at_any_point_ends_after_a_roll_forward() {
    let late = || builder::<1>(Build::default()).rewrite::<LateRelabel>().build().unwrap();
    let target = "rewrite:LateRelabel.one";
    for alarms in 0..8 {
        let memory = history();
        memory.upgrade(late());
        memory.rewrite_run("LateRelabel", "one", &json!({ "word": "x" })).unwrap();
        let run = Address::run(target).unwrap();
        let objects = [run, Address::directory("Jar", ""), jar("a"), jar("b")];
        for object in objects.iter().cycle().take(alarms) {
            memory.alarm(object).unwrap();
        }
        memory.upgrade(early());
        // A jar the pass reached refuses commands until its rewrite has ended. A new one lists
        // itself at the node that reports to the run.
        memory.settle_for(60_000).unwrap_or_else(|error| panic!("{alarms}: {error}"));
        for id in ["a", "b", "c"] {
            fill(&memory, id, 1);
        }
        memory.settle_for(3_600_000).unwrap_or_else(|error| panic!("{alarms}: {error}"));
        assert_eq!(dead(&memory), [""; 0], "after {alarms} alarms");
        memory.upgrade(late());
        memory.settle().unwrap();
        let status = memory.backfill_status(target).unwrap();
        assert_eq!(status.state, RunState::Complete, "after {alarms} alarms: {status:?}");
        assert_eq!(memory.pending().unwrap(), 0, "after {alarms} alarms");
        let held: Held = jars::held(&memory, "a");
        assert_eq!(held.total, coins(HISTORY + 1));
    }
}

/// The late build rolled out, back and out again while its backfills run: objects move one at a
/// time, so old and new builds talk to each other throughout, with a failed delivery, a lost
/// acknowledgement or a crash anywhere. A run never reads complete before its history is applied.
#[test]
fn rollouts_racing_a_rollback_lose_no_history() {
    let applied = |memory: &Memory| {
        for target in ["view:LateEach", "projection:LateRows"] {
            let Ok(status) = memory.backfill_status(target) else { continue };
            if status.state != RunState::Complete || status.late > 0 {
                continue;
            }
            for (consumer, counts) in late_counts(memory, "a") {
                if target.ends_with(consumer) && counts < coins(HISTORY) {
                    return Err(format!("{target} reads complete, and counts {counts}"));
                }
            }
        }
        Ok(())
    };
    let explored = Explorer::new(early())
        .limits(small())
        .bounds(Bounds { deviations: 0, faults: 0, crashes: 1, depth: 2_000 })
        .walks(60, Bounds { deviations: 6, faults: 1, crashes: 1, depth: 2_000 })
        .seed(11)
        .invariant(applied)
        // The merged views hear two jars' new events in either order.
        .fingerprint(|memory| {
            Ok(json!(IDS.map(|id| [counted(memory, id, true), late_counts(memory, id)])))
        })
        .check(|memory| unfinished(memory, HISTORY + 1))
        .explore(|world| {
            let memory = world.memory();
            memory.migrate("DB", jars::MIGRATIONS).unwrap();
            memory.migrate("APART", jars::MIGRATIONS).unwrap();
            for id in IDS {
                fill(memory, id, HISTORY);
            }
            memory.settle().unwrap();
            world.rollout(late());
            for target in LATE {
                let _ = world.backfill(target);
            }
            world.rollout(early());
            let n = HISTORY + 1;
            for id in IDS {
                let label = format!("{id}{n}");
                world.send(&jar(id), &put(&format!("{id}-{n}"), n, &label)).unwrap();
            }
            world.rollout(late());
            world.rolled_out();
        })
        .unwrap_or_else(|failure| panic!("{failure}"));
    println!("rollouts racing a rollback: {explored}");
    assert!(explored.schedules > 50, "{explored}");
}

/// One jar and one late view, rolled out, back and out again, searched in every order within
/// bounds: a jar on the late build sends history to a key that a rollback has already reached. It
/// waits for one of the two to move, and is not given up on.
#[test]
fn a_delivery_between_two_builds_is_not_given_up_on() {
    let explored = Explorer::new(early())
        .limits(small())
        .bounds(Bounds { deviations: 2, faults: 0, crashes: 0, depth: 2_000 })
        .walks(40, Bounds { deviations: 8, faults: 0, crashes: 0, depth: 2_000 })
        .seed(5)
        .check(|memory| match dead(memory).as_slice() {
            [] => Ok(()),
            dead => Err(format!("given up on {dead:?}")),
        })
        .explore(|world| {
            let memory = world.memory();
            memory.migrate("DB", jars::MIGRATIONS).unwrap();
            fill(memory, "a", HISTORY);
            memory.settle().unwrap();
            world.rollout(with_each().build().unwrap());
            world.rolled_out();
            // The jar finds the view lagging, and starts to fill it.
            let n = HISTORY + 1;
            world.send(&jar("a"), &put(&format!("a-{n}"), n, "a5")).unwrap();
            world.rollout(early());
            world.rollout(with_each().build().unwrap());
            world.rolled_out();
        })
        .unwrap_or_else(|failure| panic!("{failure}"));
    println!("between two builds: {explored}");
    assert!(explored.schedules > 100, "{explored}");
}

/// The fixture's jars are the ones the suites compact and rewrite.
#[test]
fn the_fixture_adds_a_consumer_of_every_kind() {
    assert_eq!(<Jar as Aggregate>::NAME, "Jar");
    let memory = history();
    memory.upgrade(late());
    LATE.iter().for_each(|target| drop(memory.backfill(target).unwrap()));
    memory.settle().unwrap();
    unfinished(&memory, HISTORY).unwrap();
}
