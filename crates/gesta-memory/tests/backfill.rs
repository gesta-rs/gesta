//! Backfill on the stream path: a view keyed by source, or a projection, added over existing
//! history receives that history, then live events, in `seq` order, exactly once. Deterministic
//! runs first; then the explorer, which races commands against the switch to live and crashes
//! the source around every discovery step.

use gesta_core::{
    Address, Aggregate, Binding, Command, Control, Counts, Cx, Envelope, Event, Handles, Json,
    Message, Model, Projection, ProjectionOf, Report, SendMeta, Sql, View, ViewOf,
    bindings::{BlobStore, Sqlite},
    directory::{self, Shape},
};
use gesta_host::{
    CommandRequest, CommandResponse, Cursor, HostError, Note, Object, RunState, SCHEMA_VERSION,
    SqlConn, SqlValue, Token,
};
use gesta_memory::{ArchiveFaults, Bounds, Crash, Explorer, Limits, Memory, SqliteConn, World};
use gesta_sqlite_migrations::Migration;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum Counted {
    Added { n: u64 },
}

impl Event for Counted {
    fn kind(&self) -> &'static str {
        "Added"
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Add {
    n: u64,
}

impl Command for Add {
    const NAME: &'static str = "Add";
    type Reply = u64;
    type Rejection = String;
}

struct Counter;

impl Aggregate for Counter {
    const NAME: &'static str = "Counter";
    type State = u64;
    type Event = Counted;

    fn initial() -> u64 {
        0
    }

    fn evolve(total: &mut u64, Counted::Added { n }: &Counted) {
        *total += n;
    }
}

impl Handles<Add> for Counter {
    fn decide(_: &u64, add: &Add, _: &Cx<'_>) -> Result<Vec<Counted>, String> {
        Ok(vec![Counted::Added { n: add.n }])
    }

    fn reply(total: &u64, _: &[Counted]) -> u64 {
        *total
    }
}

/// Every add of one counter, in the order applied: a gap, an overlap or a reordering shows.
struct Trail;

impl View for Trail {
    const NAME: &'static str = "Trail";
    type State = Vec<u64>;

    fn initial(_: &str) -> Vec<u64> {
        Vec::new()
    }
}

impl ViewOf<Counter> for Trail {
    fn evolve(trail: &mut Vec<u64>, e: &Envelope<Counted>) {
        let Counted::Added { n } = e.event;
        trail.push(n);
    }
}

const DB: Binding<Sqlite> = Binding::new("DB");
const ARCHIVE: Binding<BlobStore> = Binding::new("ARCHIVE");

/// One row per event: the primary key refuses a second application.
const MIGRATIONS: &[Migration] = &[Migration {
    name: "0001_adds.sql",
    sql: "CREATE TABLE adds (counter TEXT NOT NULL, seq INTEGER NOT NULL, n INTEGER NOT NULL,
          PRIMARY KEY (counter, seq));",
}];

struct Adds;

impl Projection for Adds {
    const NAME: &'static str = "Adds";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = DB;
}

impl ProjectionOf<Counter> for Adds {
    fn project(e: &Envelope<Counted>, sql: &mut Sql) {
        let Counted::Added { n } = e.event;
        sql.exec(
            "INSERT INTO adds (counter, seq, n) VALUES (?1, ?2, ?3)",
            [e.stream.id.as_str().into(), e.seq.into(), n.into()],
        );
    }
}

/// The counter alone: the build that wrote the history.
fn bare(archive: bool) -> Model {
    let builder = Model::builder("Test");
    let builder = if archive { builder.archive(ARCHIVE) } else { builder };
    builder.aggregate::<Counter>(|a| a.handles::<Add>()).build().unwrap()
}

/// A build with the view but not the projection.
fn without_projection() -> Model {
    Model::builder("Test")
        .aggregate::<Counter>(|a| a.handles::<Add>())
        .view::<Trail>(|v| v.of::<Counter>().keyed_by_source())
        .build()
        .unwrap()
}

/// The build that adds a view keyed by source and a projection.
fn consumers(archive: bool) -> Model {
    let builder = Model::builder("Test");
    let builder = if archive { builder.archive(ARCHIVE) } else { builder };
    builder
        .aggregate::<Counter>(|a| a.handles::<Add>())
        .view::<Trail>(|v| v.of::<Counter>().keyed_by_source())
        .projection::<Adds>(|p| p.of::<Counter>())
        .build()
        .unwrap()
}

fn add(command_id: &str, n: u64) -> CommandRequest {
    CommandRequest {
        command: "Add".into(),
        payload: json!({ "n": n }),
        meta: SendMeta {
            command_id: command_id.into(),
            correlation_id: command_id.into(),
            ..SendMeta::default()
        },
    }
}

fn counter(id: &str) -> Address {
    Address::aggregate("Counter", id)
}

fn trail(id: &str) -> Address {
    Address::view("Trail", id)
}

fn token(response: &CommandResponse) -> Token {
    match response {
        CommandResponse::Accepted { receipt } => Token::decode(&receipt.token).unwrap(),
        other => panic!("not accepted: {other:?}"),
    }
}

/// Add `ns` to counter `id`, command ids `{id}-{n}`.
fn adds(memory: &Memory, id: &str, ns: impl IntoIterator<Item = u64>) -> Option<Token> {
    let mut last = None;
    for n in ns {
        last = Some(token(&memory.send(&counter(id), &add(&format!("{id}-{n}"), n)).unwrap()));
    }
    last
}

/// The projected adds of counter `id`, by `seq`.
fn projected(memory: &Memory, id: &str) -> Vec<u64> {
    memory
        .query("DB", "SELECT n FROM adds WHERE counter = ?1 ORDER BY seq", [id.into()])
        .unwrap()
        .iter()
        .map(|row| row["n"].as_u64().unwrap())
        .collect()
}

fn live(seq: u64) -> Vec<(String, Cursor)> {
    vec![
        ("projection:Adds".into(), Cursor::Live { seq }),
        ("view:Trail".into(), Cursor::Live { seq }),
    ]
}

fn cursors(memory: &Memory, id: &str) -> Vec<(String, Cursor)> {
    memory.cursors(&counter(id)).unwrap().into_iter().collect()
}

/// One directory node: runs walk it in a few steps. The directory's own tests use more.
const ROOT_ONLY: Shape = Shape { depth: 0, leaf: 256 };

/// History written by a build without the consumers, and settled.
fn history(archive: bool, limits: Limits, counters: &[(&str, u64)]) -> Memory {
    let memory = Memory::new(bare(archive));
    memory.set_limits(Limits { directory: ROOT_ONLY, ..limits }).unwrap();
    memory.migrate("DB", MIGRATIONS).unwrap();
    for (id, count) in counters {
        adds(&memory, id, 1..=*count);
    }
    memory.settle().unwrap();
    memory
}

#[test]
fn pending_d1_lane_applies_its_stored_statement_after_upgrade() {
    let memory = Memory::new(consumers(false));
    memory.migrate("DB", MIGRATIONS).unwrap();
    adds(&memory, "a", [1]);
    // The old projection wrote 17, not what projecting the event again would produce.
    let pending = r#"UPDATE gesta_outbox SET body = '{
        "type":"project","projection":"Adds","source":{"aggregate":"Counter","id":"a"},
        "seq":1,"statements":[{
            "sql":"INSERT INTO adds (counter, seq, n) VALUES (?1, ?2, ?3)","params":["a",1,17]
        }]}' WHERE lane = 'd1:DB' AND target = 'd1:DB'"#;
    memory.object_query(&counter("a"), pending).unwrap();
    memory.upgrade(consumers(false));
    memory.settle().unwrap();
    assert_eq!(projected(&memory, "a"), [17]);
    assert!(memory.dead_letters(&counter("a")).unwrap().is_empty());
}

#[test]
fn consumers_added_later_receive_the_history_then_live_events() {
    let memory = history(false, Limits::default(), &[("a", 5), ("b", 3)]);
    memory.upgrade(consumers(false));

    // A command after the rollout: its own delivery waits behind the history, and its token
    // waits for both.
    let token = adds(&memory, "a", [6]).unwrap();
    assert_eq!(
        cursors(&memory, "a"),
        vec![
            ("projection:Adds".into(), Cursor::Lagging { through: 0 }),
            ("view:Trail".into(), Cursor::Lagging { through: 0 }),
        ]
    );
    let read = memory.read_after(&trail("a"), &token).unwrap();
    assert!(read.caught_up);
    assert_eq!(read.snapshot.state, json!([1, 2, 3, 4, 5, 6]));
    assert_eq!(projected(&memory, "a"), vec![1, 2, 3, 4, 5, 6]);
    assert_eq!(cursors(&memory, "a"), live(6));

    // Live from here: the next add follows at once.
    adds(&memory, "a", [7]);
    memory.settle().unwrap();
    assert_eq!(memory.read(&trail("a")).unwrap().state, json!([1, 2, 3, 4, 5, 6, 7]));

    // An instance with no command since the rollout: `a` began both targets' runs, whose walks
    // woke it.
    assert_eq!(memory.read(&trail("b")).unwrap().state, json!([1, 2, 3]));
    assert_eq!(projected(&memory, "b"), vec![1, 2, 3]);
    assert_eq!(cursors(&memory, "b"), live(3));

    // A new instance is live from its first commit, and never discovers.
    adds(&memory, "c", [1]);
    assert_eq!(cursors(&memory, "c"), live(1));
    memory.settle().unwrap();
    assert_eq!(projected(&memory, "c"), vec![1]);
    assert_eq!(memory.pending().unwrap(), 0);
}

#[test]
fn discovery_routes_a_page_at_a_time_and_waits_for_room_in_the_lane() {
    let limits = Limits { discover_rows: 2, ..Limits::default() };
    let memory = history(false, limits, &[("a", 9)]);
    memory.upgrade(consumers(false));
    adds(&memory, "a", [10]);

    // Each alarm drains what the last staged, then stages at most two rows per lane.
    let mut alarms = 0;
    while cursors(&memory, "a") != live(10) {
        memory.alarm(&counter("a")).unwrap();
        alarms += 1;
        for (lane, pending) in memory.lanes(&counter("a")).unwrap() {
            let routed = lane == "d1:DB" || lane == "Test.view:Trail/a";
            assert!(!routed || pending <= 2, "after alarm {alarms}: {lane} {pending}");
        }
        assert!(alarms < 20, "{:?}", cursors(&memory, "a"));
    }
    assert!(alarms >= 5, "ten events, two per lane per alarm: {alarms}");
    memory.settle().unwrap();
    assert_eq!(memory.read(&trail("a")).unwrap().state, json!([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]));
    assert_eq!(projected(&memory, "a"), (1..=10).collect::<Vec<_>>());
}

/// Segments of five rows and two rows kept: twelve adds seal two segments.
fn small_segments() -> Limits {
    Limits { archive_keep: 2, segment_rows: 5, discover_rows: 2, ..Limits::default() }
}

#[test]
fn archived_history_is_read_back_and_an_unreadable_segment_is_waited_out() {
    let memory = history(true, small_segments(), &[("a", 12)]);
    assert_eq!(memory.segments(&counter("a")).unwrap().len(), 2);
    memory.upgrade(consumers(true));

    // Every archive read fails: discovery waits, and skips nothing.
    memory.set_archive_faults(ArchiveFaults { fail_get: 1.0, ..ArchiveFaults::default() });
    let token = adds(&memory, "a", [13]).unwrap();
    memory.settle_for(60_000).unwrap();
    assert_eq!(memory.read(&trail("a")).unwrap().version, 0);
    assert_eq!(cursors(&memory, "a").first().unwrap().1, Cursor::Lagging { through: 0 });
    assert!(projected(&memory, "a").is_empty());

    memory.set_archive_faults(ArchiveFaults::default());
    let read = memory.read_after(&trail("a"), &token).unwrap();
    assert!(read.caught_up);
    assert_eq!(read.snapshot.state, json!((1..=13).collect::<Vec<u64>>()));
    assert_eq!(projected(&memory, "a"), (1..=13).collect::<Vec<_>>());
    assert_eq!(cursors(&memory, "a"), live(13));
}

#[test]
fn a_rollback_gap_is_refilled_from_where_the_cursor_stopped() {
    let memory = Memory::new(consumers(false));
    memory.set_limits(Limits { directory: ROOT_ONLY, ..Limits::default() }).unwrap();
    memory.migrate("DB", MIGRATIONS).unwrap();
    adds(&memory, "a", 1..=3);
    memory.settle().unwrap();
    assert_eq!(cursors(&memory, "a"), live(3));

    // A build without the projection commits two events it never sees; the view's cursor moves
    // on, the projection's stays.
    memory.upgrade(without_projection());
    adds(&memory, "a", 4..=5);
    memory.settle().unwrap();
    assert_eq!(
        cursors(&memory, "a"),
        vec![
            ("projection:Adds".into(), Cursor::Live { seq: 3 }),
            ("view:Trail".into(), Cursor::Live { seq: 5 }),
        ]
    );

    // Back again: the projection's cursor stopped at 3, so discovery starts after it, while
    // the view stays live.
    memory.upgrade(consumers(false));
    adds(&memory, "a", [6]);
    assert_eq!(
        cursors(&memory, "a"),
        vec![
            ("projection:Adds".into(), Cursor::Lagging { through: 3 }),
            ("view:Trail".into(), Cursor::Live { seq: 6 }),
        ]
    );
    memory.settle().unwrap();
    assert_eq!(memory.read(&trail("a")).unwrap().state, json!([1, 2, 3, 4, 5, 6]));
    assert_eq!(projected(&memory, "a"), vec![1, 2, 3, 4, 5, 6]);
    assert_eq!(cursors(&memory, "a"), live(6));
}

#[test]
fn the_schema_4_upgrade_marks_the_running_builds_routes_live() {
    let model = std::sync::Arc::new(consumers(false));
    let db = SqliteConn::open_in_memory().unwrap();
    let name = model.object_name(&counter("a"));
    let object = Object::from_name(model.clone(), &name).unwrap();
    for n in 1..=2 {
        object.handle(&db, &add(&n.to_string(), n), 1_000).unwrap();
    }
    // What schema 3 wrote: no cursors, no lanes (schema 5), no decisions (schema 7) and no
    // rewrites (schema 8).
    for statement in [
        "ALTER TABLE gesta_meta DROP COLUMN floor",
        "ALTER TABLE gesta_meta DROP COLUMN rewrites",
        "ALTER TABLE gesta_meta DROP COLUMN attempts",
        "ALTER TABLE gesta_events DROP COLUMN decision",
        "ALTER TABLE gesta_receipts DROP COLUMN parts",
        "DROP TABLE gesta_routed",
        "DROP INDEX gesta_outbox_lane",
        "ALTER TABLE gesta_outbox DROP COLUMN lane",
        "UPDATE gesta_meta SET schema = 3",
    ] {
        db.exec(statement, &[]).unwrap();
    }

    // The history reached the consumers of the build that wrote it: nothing to discover.
    let object = Object::from_name(model, &name).unwrap();
    let cursors: Vec<(String, Cursor)> = object.cursors(&db).unwrap().into_iter().collect();
    assert_eq!(cursors, live(2));
    object.handle(&db, &add("3", 3), 2_000).unwrap();
    let cursors: Vec<(String, Cursor)> = object.cursors(&db).unwrap().into_iter().collect();
    assert_eq!(cursors, live(3));
    let jobs = db.query("SELECT name FROM gesta_jobs WHERE name = 'discover'", &[]).unwrap();
    assert!(jobs.is_empty());
}

/// A platform that reaches an object by id, not by name (`touch` on Cloudflare), learns which
/// object it is from the database's identity row. A database with no object stays empty.
#[test]
fn an_object_reached_by_id_reads_its_identity_from_its_database() {
    let model = std::sync::Arc::new(consumers(false));
    let db = SqliteConn::open_in_memory().unwrap();
    assert!(Object::stored(model.clone(), &db).unwrap().is_none());
    let tables = db.query("SELECT name FROM sqlite_master", &[]).unwrap();
    assert!(tables.is_empty(), "looking wrote {tables:?}");

    let name = model.object_name(&counter("a/b:c"));
    let object = Object::from_name(model.clone(), &name).unwrap();
    object.handle(&db, &add("1", 1), 1_000).unwrap();
    let stored = Object::stored(model.clone(), &db).unwrap().unwrap();
    assert_eq!((stored.name(), stored.address()), (name.as_str(), &counter("a/b:c")));
    assert!(stored.touch(&db, 2_000).unwrap().value);

    // A directory node, written by the pass it forwards.
    let node = Object::new(model.clone(), Address::directory("Counter", "3")).unwrap();
    let db = SqliteConn::open_in_memory().unwrap();
    let pass = Control::Pass {
        target: "view:Trail".into(),
        pass: 1,
        from: String::new(),
        go: false,
        input: Json::Null,
        served: 0,
    };
    node.receive(&db, &Message::Control { control: pass }, 1_000).unwrap();
    let stored = Object::stored(model, &db).unwrap().map(|object| object.name().to_string());
    assert_eq!(stored.as_deref(), Some(node.name()));
}

/// What a crash script ends with: the view's state, the projected adds, the cursors and the
/// archive's keys.
type Outcome = (Json, Vec<u64>, Vec<(String, Cursor)>, Vec<String>);

/// Twelve adds, two segments sealed, then the consumers rolled out and one more add.
fn crash_script(memory: &Memory) -> Outcome {
    memory.set_limits(Limits { directory: ROOT_ONLY, ..small_segments() }).unwrap();
    memory.migrate("DB", MIGRATIONS).unwrap();
    adds(memory, "a", 1..=12);
    memory.settle().unwrap();
    memory.upgrade(consumers(true));
    adds(memory, "a", [13]);
    memory.settle().unwrap();
    (
        memory.read(&trail("a")).unwrap().state,
        projected(memory, "a"),
        cursors(memory, "a"),
        memory.archive_keys(),
    )
}

#[test]
fn a_crash_at_any_step_of_discovery_converges() {
    let reference = Memory::new(bare(true));
    let expected = crash_script(&reference);
    assert_eq!(expected.0, json!((1..=13).collect::<Vec<u64>>()));
    assert_eq!(expected.2, live(13));
    let steps = reference.steps();
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let memory = Memory::new(bare(true));
            memory.crash_at(step, crash);
            let outcome = crash_script(&memory);
            assert!(memory.steps() > step, "step {step} never ran");
            assert_eq!(outcome, expected, "a crash {crash:?} step {step}");
        }
    }
    assert!(steps > 20, "{steps} steps");
}

// ---------------------------------------------------------------------------------------------
// The explorer: commands race discovery and the switch to live; the source crashes around every
// discovery step (each transaction, each archive read).
// ---------------------------------------------------------------------------------------------

/// Settled history on the old build; then a rollout that adds the consumers, a command that
/// races it (handled by either build), a second once it has finished, which races discovery
/// and the switch to live, and a read after the second's token.
fn rollout_scenario(archive: bool, history: u64) -> impl Fn(&World<'_>) {
    move |world| {
        let memory = world.memory();
        memory.migrate("DB", MIGRATIONS).unwrap();
        for n in 1..=history {
            memory.send(&counter("a"), &add(&n.to_string(), n)).unwrap();
        }
        memory.settle().unwrap();
        if archive {
            assert_eq!(memory.segments(&counter("a")).unwrap().len(), 1, "one segment sealed");
        }
        world.rollout(consumers(archive));
        world.send(&counter("a"), &add("x", history + 1)).unwrap();
        world.rolled_out();
        let second = world.send(&counter("a"), &add("y", history + 2)).unwrap();
        let read = world.read_after(&trail("a"), &token(&second)).unwrap();
        assert!(read.caught_up);
        // A read after the token sees the write, and everything before it.
        let expected: Vec<u64> = (1..=history + 2).collect();
        assert_eq!(read.snapshot.state, json!(expected), "read after the token");
    }
}

/// Everything, once and in order, and both routes live.
fn caught_up(history: u64) -> impl Fn(&Memory) -> Result<(), String> {
    move |memory| {
        let expected: Vec<u64> = (1..=history + 2).collect();
        let trail = memory.read(&trail("a")).map_err(|e| e.to_string())?;
        if trail.state != json!(expected) {
            return Err(format!("trail {:?}", trail.state));
        }
        let rows = memory
            .query("DB", "SELECT n FROM adds WHERE counter = 'a' ORDER BY seq", [])
            .map_err(|e| e.to_string())?;
        let projected: Vec<Json> = rows.iter().map(|row| row["n"].clone()).collect();
        if json!(projected) != json!(expected) {
            return Err(format!("projected {projected:?}"));
        }
        let cursors: Vec<(String, Cursor)> =
            memory.cursors(&counter("a")).map_err(|e| e.to_string())?.into_iter().collect();
        if cursors != live(history + 2) {
            return Err(format!("cursors {cursors:?}"));
        }
        Ok(())
    }
}

/// Every position of the second command among discovery's steps (one deviation), then a crash
/// around every step, then walks that combine both with lost acknowledgements. Wider (release):
/// `EXPLORE_DEVIATIONS=1 EXPLORE_FAULTS=1 EXPLORE_CRASHES=1` searches the combinations.
#[test]
fn commands_racing_the_switch_to_live_never_reorder_or_lose_an_event() {
    let limits = Limits { discover_rows: 2, directory: ROOT_ONLY, ..Limits::default() };
    let mut schedules = 0;
    for (bounds, walks) in [
        (Bounds { deviations: 1, faults: 0, crashes: 0, depth: 400 }, 0),
        (Bounds { deviations: 0, faults: 0, crashes: 1, depth: 400 }, 30),
    ] {
        let explored = Explorer::new(bare(false))
            .limits(limits)
            .bounds(bounds)
            .walks(walks, Bounds { deviations: 2, faults: 1, crashes: 1, depth: 400 })
            .seed(5)
            .check(caught_up(4))
            .explore(rollout_scenario(false, 4))
            .unwrap();
        println!("switch to live: {explored}");
        schedules += explored.schedules;
    }
    assert!(schedules > 50, "{schedules} schedules");
}

/// Seven events, five of them archived: discovery reads the segment once, routes it in pages
/// of two, then the local rows. A crash before and after every step, then walks.
#[test]
fn discovery_of_archived_history_converges_through_a_crash_at_any_step() {
    let explored = Explorer::new(bare(true))
        .limits(Limits { max_attempts: 1_000, directory: ROOT_ONLY, ..small_segments() })
        .bounds(Bounds { deviations: 0, faults: 0, crashes: 1, depth: 600 })
        .walks(30, Bounds { deviations: 2, faults: 1, crashes: 1, depth: 600 })
        .seed(9)
        .check(caught_up(7))
        .explore(rollout_scenario(true, 7))
        .unwrap();
    println!("archived discovery: {explored}");
    assert!(explored.schedules > 50, "{explored}");
}

// ---------------------------------------------------------------------------------------------
// The directory and runs: a run walks the directory and wakes every instance, including those
// nothing else would.
// ---------------------------------------------------------------------------------------------

/// Leaves of four under one level of inner nodes: forty instances split most of them.
fn small_directory() -> Limits {
    Limits { directory: Shape { depth: 1, leaf: 4 }, ..Limits::default() }
}

/// Instances listed at and below the node at `path`.
fn listed(memory: &Memory, path: &str) -> u64 {
    let node = memory.read(&Address::directory("Counter", path)).unwrap().state;
    let below: u64 = if node["split"] == json!(true) || path.is_empty() {
        directory::children(path).map(|child| listed(memory, &child)).sum()
    } else {
        0
    };
    node["listed"].as_u64().unwrap() + below
}

/// Counter `c{n}` has `n % 3 + 1` adds.
fn histories(count: u64) -> (Memory, u64) {
    let memory = Memory::new(bare(false));
    memory.set_limits(small_directory()).unwrap();
    memory.migrate("DB", MIGRATIONS).unwrap();
    for n in 0..count {
        adds(&memory, &format!("c{n}"), 1..=n % 3 + 1);
    }
    memory.settle().unwrap();
    (memory, (0..count).map(|n| n % 3 + 1).sum())
}

#[test]
fn a_run_walks_the_directory_and_backfills_instances_nothing_woke() {
    let (memory, events) = histories(40);
    // Each instance listed itself at its first commit, once; full leaves split, handing every
    // row down.
    assert_eq!(listed(&memory, ""), 40);
    let split: Vec<Json> = (0..16)
        .map(|digit| {
            memory.read(&Address::directory("Counter", format!("{digit:x}"))).unwrap().state
        })
        .filter(|node| node["split"] == json!(true))
        .collect();
    assert!(!split.is_empty());
    assert!(split.iter().all(|node| node["listed"] == json!(0)), "{split:?}");

    memory.upgrade(consumers(false));
    assert_eq!(memory.backfill_status("view:Trail").unwrap().state, RunState::Idle);
    assert_eq!(memory.backfill("view:Trail").unwrap().state, RunState::Discovering);
    memory.settle().unwrap();

    // The walk woke every instance: each discovered its history for both targets, and joined
    // both runs.
    for target in ["view:Trail", "projection:Adds"] {
        let status = memory.backfill_status(target).unwrap();
        assert_eq!(status.state, RunState::Complete, "{target}: {status:?}");
        assert_eq!(status.late, 0);
        assert_eq!(status.joined, Counts { sources: 40, events, ..Counts::default() }, "{target}");
    }
    let status = memory.backfill_status("view:Trail").unwrap();
    assert_eq!(status.passes.len(), 1);
    assert_eq!(status.passes[0].counts, Counts { sources: 40, events, ..Counts::default() });
    for n in 0..40 {
        let expected: Vec<u64> = (1..=n % 3 + 1).collect();
        assert_eq!(memory.read(&trail(&format!("c{n}"))).unwrap().state, json!(expected));
        assert_eq!(projected(&memory, &format!("c{n}")), expected);
    }

    // Again, over a complete run: another pass, with nothing left to discover.
    memory.backfill("view:Trail").unwrap();
    memory.settle().unwrap();
    let status = memory.backfill_status("view:Trail").unwrap();
    assert_eq!(status.state, RunState::Complete);
    assert_eq!(status.passes[1].counts, Counts { sources: 40, events, ..Counts::default() });
    assert_eq!(memory.pending().unwrap(), 0);
}

#[test]
fn a_source_that_finds_a_target_lagging_starts_its_run() {
    let (memory, events) = histories(10);
    memory.upgrade(consumers(false));
    // One command: its instance finds both targets lagging and begins both runs, whose walks
    // wake the other nine.
    adds(&memory, "c0", [7]);
    memory.settle().unwrap();
    for target in ["view:Trail", "projection:Adds"] {
        let status = memory.backfill_status(target).unwrap();
        assert_eq!(status.state, RunState::Complete, "{target}: {status:?}");
        assert_eq!(
            status.joined,
            Counts { sources: 10, events: events + 1, ..Counts::default() },
            "{target}"
        );
    }
    assert_eq!(memory.read(&trail("c0")).unwrap().state, json!([1, 7]));
    assert_eq!(memory.read(&trail("c5")).unwrap().state, json!([1, 2, 3]));
}

#[test]
fn a_source_lagging_after_its_run_completed_reopens_it() {
    let (memory, events) = histories(3);
    memory.upgrade(consumers(false));
    memory.backfill("projection:Adds").unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.backfill_status("projection:Adds").unwrap().state, RunState::Complete);

    // A rollback leaves a gap in `c0`'s projection; back on the new build, `c0` finds it
    // lagging and joins the complete run, which reopens until `c0` has caught up.
    memory.upgrade(without_projection());
    adds(&memory, "c0", [5]);
    memory.upgrade(consumers(false));
    adds(&memory, "c0", [6]);
    memory.alarm(&counter("c0")).unwrap();
    let status = memory.backfill_status("projection:Adds").unwrap();
    assert_eq!((status.state, status.late), (RunState::Discovering, 1), "{status:?}");
    memory.settle().unwrap();
    let status = memory.backfill_status("projection:Adds").unwrap();
    assert_eq!((status.state, status.late), (RunState::Complete, 0), "{status:?}");
    assert_eq!(status.joined.sources, 4, "three when it began, and c0 again");
    assert_eq!(projected(&memory, "c0"), vec![1, 5, 6]);
    assert_eq!(events, 6);
}

/// The view, no longer keyed by source: its plan is not the run's.
fn merged_trail() -> Model {
    Model::builder("Test")
        .aggregate::<Counter>(|a| a.handles::<Add>())
        .view::<Trail>(|v| v.of::<Counter>())
        .build()
        .unwrap()
}

#[test]
fn a_run_refuses_a_begin_with_another_plan() {
    let (memory, _) = histories(3);
    memory.upgrade(consumers(false));
    memory.backfill("view:Trail").unwrap();
    memory.settle().unwrap();
    memory.upgrade(merged_trail());
    let refused = memory.backfill("view:Trail").unwrap_err();
    assert_eq!(refused, HostError::PlanChanged { target: "view:Trail".into() });
    assert_eq!(refused.status(), 409);
}

#[test]
fn an_empty_leaf_answers_a_pass_and_writes_nothing() {
    let model = std::sync::Arc::new(consumers(false));
    let db = SqliteConn::open_in_memory().unwrap();
    let leaf = Object::new(model.clone(), Address::directory("Counter", "3f")).unwrap();
    let pass = Message::Control {
        control: Control::Pass {
            target: "view:Trail".into(),
            pass: 1,
            from: "Test.dir:Counter/3".into(),
            go: false,
            input: Json::Null,
            served: 0,
        },
    };
    let answered = leaf.receive(&db, &pass, 1_000).unwrap();
    let Note::Answered { answers } = answered.value else { panic!("{answered:?}") };
    let [Control::Report { report }] = answers.as_slice() else { panic!("{answers:?}") };
    assert_eq!((report.from.as_str(), report.counts), ("Test.dir:Counter/3f", Counts::default()));
    assert!(report.empty, "nothing below took part: its parent skips it from now on");
    assert!(db.query("SELECT name FROM sqlite_master", &[]).unwrap().is_empty());
    // An inner node always has children: it records the pass and forwards it.
    let inner = Object::new(model, Address::directory("Counter", "3")).unwrap();
    assert_eq!(inner.receive(&db, &pass, 1_000).unwrap().value, Note::Applied);
}

const ROOT: &str = "Test.dir:Counter/";

/// Inner node `3`'s child, by its last digit.
fn child(digit: u32) -> String {
    format!("Test.dir:Counter/3{digit:x}")
}

fn pass_message(pass: u64) -> Message {
    Message::Control {
        control: Control::Pass {
            target: "view:Trail".into(),
            pass,
            from: ROOT.into(),
            go: false,
            input: Json::Null,
            served: 0,
        },
    }
}

fn report_message(pass: u64, from: &str, sources: u64, empty: bool) -> Message {
    let report = Report {
        target: "view:Trail".into(),
        pass,
        from: from.into(),
        counts: Counts { sources, ..Counts::default() },
        failures: Vec::new(),
        empty,
    };
    Message::Control { control: Control::Report { report } }
}

fn occupied_message(path: &str, since: u64) -> Message {
    Message::Control { control: Control::Occupied { path: path.into(), since } }
}

/// What a node has queued, in order, by target; then the queue is emptied, as if delivered.
fn delivered(db: &SqliteConn) -> Vec<(String, Control)> {
    let rows = db.query("SELECT target, body FROM gesta_outbox ORDER BY id", &[]).unwrap();
    db.exec("DELETE FROM gesta_outbox", &[]).unwrap();
    rows.into_iter()
        .map(|row| {
            let [SqlValue::Text(target), SqlValue::Text(body)] = row.as_slice() else {
                panic!("{row:?}")
            };
            let Message::Control { control } = serde_json::from_str(body).unwrap() else {
                panic!("{body}")
            };
            (target.clone(), control)
        })
        .collect()
}

/// Pass `pass` at a node: `waiting`, `skipped`, `sources`, and whether it finished.
fn pass_row(db: &SqliteConn, pass: u64) -> (u64, u64, u64, bool) {
    let rows = db
        .query(
            "SELECT waiting, skipped, sources, finished IS NOT NULL FROM gesta_pass
             WHERE target = 'view:Trail' AND pass = ?1",
            &[SqlValue::int(pass)],
        )
        .unwrap();
    let [row] = rows.as_slice() else { panic!("{rows:?}") };
    let int = |at: usize| match row[at] {
        SqlValue::Integer(n) => u64::try_from(n).unwrap(),
        ref other => panic!("{other:?}"),
    };
    (int(0), int(1), int(2), int(3) == 1)
}

fn sent_pass(pass: u64, served: u64) -> Control {
    Control::Pass {
        target: "view:Trail".into(),
        pass,
        from: "Test.dir:Counter/3".into(),
        go: false,
        input: Json::Null,
        served,
    }
}

/// Inner node `3` after its first pass, at 1,000: every child but `3f` answered empty.
fn learned_node() -> (Object, SqliteConn) {
    let node =
        Object::new(std::sync::Arc::new(consumers(false)), Address::directory("Counter", "3"))
            .unwrap();
    let db = SqliteConn::open_in_memory().unwrap();
    node.receive(&db, &pass_message(1), 1_000).unwrap();
    let sent = delivered(&db);
    assert_eq!(sent.len(), 16, "the first pass goes to every child: {sent:?}");
    for digit in 0..15 {
        node.receive(&db, &report_message(1, &child(digit), 0, true), 2_000).unwrap();
    }
    node.receive(&db, &report_message(1, &child(15), 1, false), 2_000).unwrap();
    assert_eq!(pass_row(&db, 1), (0, 0, 1, true));
    let sent = delivered(&db);
    let [(to, Control::Report { report })] = sent.as_slice() else { panic!("{sent:?}") };
    assert_eq!((to.as_str(), report.counts.sources, report.empty), (ROOT, 1, false));
    (node, db)
}

#[test]
fn an_inner_node_skips_the_children_that_answered_empty() {
    let (node, db) = learned_node();
    node.receive(&db, &pass_message(2), 100_000).unwrap();
    assert_eq!(delivered(&db), vec![(child(15), sent_pass(2, 0))]);
    // Waited for by its bit; the other fifteen recorded as skipped, and no wait row at all.
    assert_eq!(pass_row(&db, 2), (1 << 15, 0x7fff, 0, false));
    let waits = db.query("SELECT COUNT(*) FROM gesta_waits", &[]).unwrap();
    assert_eq!(waits, vec![vec![SqlValue::Integer(0)]]);
    node.receive(&db, &report_message(2, &child(15), 1, false), 101_000).unwrap();
    assert_eq!(pass_row(&db, 2), (0, 0x7fff, 1, true));
}

/// Every child answered empty: the next pass goes to no one, and the node reports `empty`
/// through its outbox. A redelivered pass is a duplicate, so a report in the reply would be lost
/// with the acknowledgement.
#[test]
fn a_node_whose_children_are_all_skipped_reports_through_its_outbox() {
    let node =
        Object::new(std::sync::Arc::new(consumers(false)), Address::directory("Counter", "3"))
            .unwrap();
    let db = SqliteConn::open_in_memory().unwrap();
    node.receive(&db, &pass_message(1), 1_000).unwrap();
    delivered(&db);
    for digit in 0..16 {
        node.receive(&db, &report_message(1, &child(digit), 0, true), 2_000).unwrap();
    }
    delivered(&db);
    assert_eq!(node.receive(&db, &pass_message(2), 100_000).unwrap().value, Note::Applied);
    assert_eq!(pass_row(&db, 2), (0, 0xffff, 0, true));
    let sent = delivered(&db);
    let [(to, Control::Report { report })] = sent.as_slice() else { panic!("{sent:?}") };
    assert_eq!((to.as_str(), report.pass, report.empty), (ROOT, 2, true));
    assert_eq!(node.receive(&db, &pass_message(2), 100_500).unwrap().value, Note::Duplicate);
    assert!(delivered(&db).is_empty());
}

#[test]
fn a_skipped_leaf_that_announces_old_history_gets_the_passes_it_missed() {
    let (node, db) = learned_node();
    node.receive(&db, &pass_message(2), 100_000).unwrap();
    delivered(&db);
    // `35` lists an instance first written long ago: it is sent pass 2, which it missed, with
    // when the pass was served; pass 1 reached it (it answered empty) and is not sent again. This
    // node announces itself up in turn.
    node.receive(&db, &occupied_message("35", 0), 200_000).unwrap();
    let up = Control::Occupied { path: "3".into(), since: 0 };
    assert_eq!(delivered(&db), vec![(child(5), sent_pass(2, 100_000)), (ROOT.into(), up)]);
    assert_eq!(pass_row(&db, 2).1, 0x7fff & !(1 << 5));
    // Its answer to the replay counts nothing: nobody waits for it.
    node.receive(&db, &report_message(2, &child(5), 1, false), 201_000).unwrap();
    assert_eq!(pass_row(&db, 2), (1 << 15, 0x7fff & !(1 << 5), 0, false));
    assert!(delivered(&db).is_empty());
    // From now on, every pass goes to it.
    node.receive(&db, &pass_message(3), 300_000).unwrap();
    let to: Vec<String> = delivered(&db).into_iter().map(|(to, _)| to).collect();
    assert_eq!(to, [child(5), child(15)]);
}

#[test]
fn a_leaf_first_written_after_a_pass_replays_nothing() {
    let (node, db) = learned_node();
    node.receive(&db, &pass_message(2), 100_000).unwrap();
    delivered(&db);
    // More than `max_drift` (60 s) after pass 2 began here: written by code that knew its target.
    node.receive(&db, &occupied_message("36", 160_001), 200_000).unwrap();
    let up = Control::Occupied { path: "3".into(), since: 160_001 };
    assert_eq!(delivered(&db), vec![(ROOT.into(), up)]);
    assert_ne!(pass_row(&db, 2).1 & 1 << 6, 0, "still recorded as skipped");
    // At `max_drift` exactly, it could need the pass; and it is older than what this node
    // announced, so the node announces again.
    node.receive(&db, &occupied_message("37", 160_000), 200_000).unwrap();
    let up = Control::Occupied { path: "3".into(), since: 160_000 };
    assert_eq!(delivered(&db), vec![(child(7), sent_pass(2, 100_000)), (ROOT.into(), up)]);
}

#[test]
fn a_duplicate_report_changes_neither_the_mask_nor_the_counts() {
    let (node, db) = learned_node();
    node.receive(&db, &pass_message(2), 100_000).unwrap();
    delivered(&db);
    for _ in 0..2 {
        node.receive(&db, &report_message(2, &child(15), 2, false), 101_000).unwrap();
    }
    assert_eq!(pass_row(&db, 2), (0, 0x7fff, 2, true));
    let reports = delivered(&db);
    assert_eq!(reports.len(), 1, "{reports:?}");
}

#[test]
fn a_duplicate_announcement_replays_nothing() {
    let (node, db) = learned_node();
    node.receive(&db, &pass_message(2), 100_000).unwrap();
    delivered(&db);
    node.receive(&db, &occupied_message("35", 0), 200_000).unwrap();
    assert_eq!(delivered(&db).len(), 2);
    node.receive(&db, &occupied_message("35", 0), 200_000).unwrap();
    assert!(delivered(&db).is_empty());
}

#[test]
fn an_empty_answer_after_the_announcement_leaves_the_child_occupied() {
    let node =
        Object::new(std::sync::Arc::new(consumers(false)), Address::directory("Counter", "3"))
            .unwrap();
    let db = SqliteConn::open_in_memory().unwrap();
    node.receive(&db, &pass_message(1), 1_000).unwrap();
    delivered(&db);
    // `30` answered empty, then listed its first instance; its announcement arrives first.
    node.receive(&db, &occupied_message("30", 1_500), 2_000).unwrap();
    for digit in 0..15 {
        node.receive(&db, &report_message(1, &child(digit), 0, true), 3_000).unwrap();
    }
    node.receive(&db, &report_message(1, &child(15), 1, false), 3_000).unwrap();
    delivered(&db);
    node.receive(&db, &pass_message(2), 100_000).unwrap();
    let to: Vec<String> = delivered(&db).into_iter().map(|(to, _)| to).collect();
    assert_eq!(to, [child(0), child(15)]);
}

#[test]
fn a_node_that_does_not_exist_ignores_an_announcement() {
    let node =
        Object::new(std::sync::Arc::new(consumers(false)), Address::directory("Counter", "3"))
            .unwrap();
    let db = SqliteConn::open_in_memory().unwrap();
    assert_eq!(node.receive(&db, &occupied_message("35", 0), 1_000).unwrap().value, Note::Applied);
    assert!(db.query("SELECT name FROM sqlite_master", &[]).unwrap().is_empty());
}

#[test]
fn a_pass_begun_before_schema_12_finishes_after_the_upgrade() {
    // Schema 11 is what 0.1 shipped; 9, what came before its lane columns.
    for schema in [9, 11] {
        a_pass_begun_at(schema);
    }
}

fn a_pass_begun_at(schema: i64) {
    let model = std::sync::Arc::new(consumers(false));
    let db = SqliteConn::open_in_memory().unwrap();
    let node = Object::new(model.clone(), Address::directory("Counter", "3")).unwrap();
    node.receive(&db, &pass_message(1), 1_000).unwrap();
    delivered(&db);
    // As those schemas left it: no bits, a wait row per child.
    if schema < 11 {
        for column in ["unavailable_since", "outage_reported"] {
            db.exec(&format!("ALTER TABLE gesta_lanes DROP COLUMN {column}"), &[]).unwrap();
        }
    }
    db.exec("UPDATE gesta_meta SET schema = ?1", &[SqlValue::Integer(schema)]).unwrap();
    for statement in [
        "DELETE FROM gesta_pass",
        "ALTER TABLE gesta_pass DROP COLUMN waiting",
        "ALTER TABLE gesta_pass DROP COLUMN skipped",
        "INSERT INTO gesta_pass (target, pass, parent, began)
         VALUES ('view:Trail', 1, 'Test.dir:Counter/', 1000)",
    ] {
        db.exec(statement, &[]).unwrap();
    }
    for digit in 0..16 {
        db.exec(
            "INSERT INTO gesta_waits (target, pass, child) VALUES ('view:Trail', 1, ?1)",
            &[child(digit).into()],
        )
        .unwrap();
    }
    let node = Object::new(model, Address::directory("Counter", "3")).unwrap();
    for digit in 0..16 {
        node.receive(&db, &report_message(1, &child(digit), 1, false), 2_000).unwrap();
    }
    assert_eq!(pass_row(&db, 1), (0, 0, 16, true));
    let sent = delivered(&db);
    let [(_, Control::Report { report })] = sent.as_slice() else { panic!("{sent:?}") };
    assert_eq!(report.counts.sources, 16);
    let schema = db.query("SELECT schema FROM gesta_meta", &[]).unwrap();
    assert_eq!(schema, vec![vec![SqlValue::int(u64::from(SCHEMA_VERSION))]]);
}

/// The leaves under the root (depth 1) that list nothing of `ids`, as a mask.
fn empty_leaves(ids: &[String]) -> u64 {
    let shape = small_directory().directory;
    let occupied: u64 = ids
        .iter()
        .map(|id| shape.leaf_path(&directory::hash_of("Counter", id)))
        .map(|leaf| 1 << u64::from_str_radix(&leaf, 16).unwrap())
        .fold(0, |mask, bit| mask | bit);
    0xffff & !occupied
}

#[test]
fn a_second_run_skips_empty_leaves_and_backfills_every_instance() {
    let (memory, events) = histories(4);
    memory.upgrade(without_projection());
    memory.backfill("view:Trail").unwrap();
    memory.settle().unwrap();
    memory.upgrade(consumers(false));
    memory.backfill("projection:Adds").unwrap();
    memory.settle().unwrap();
    let status = memory.backfill_status("projection:Adds").unwrap();
    assert_eq!(status.state, RunState::Complete);
    assert_eq!(status.joined, Counts { sources: 4, events, ..Counts::default() });
    for n in 0..4 {
        let expected: Vec<u64> = (1..=n % 3 + 1).collect();
        assert_eq!(projected(&memory, &format!("c{n}")), expected);
    }
    // The second walk went only to the leaves that list something.
    let ids: Vec<String> = (0..4).map(|n| format!("c{n}")).collect();
    let root = memory
        .object_query(
            &Address::directory("Counter", ""),
            "SELECT target, waiting, skipped FROM gesta_pass ORDER BY began",
        )
        .unwrap();
    let skipped: Vec<(String, i64)> = root
        .into_iter()
        .map(|row| match row.as_slice() {
            [SqlValue::Text(target), SqlValue::Integer(0), SqlValue::Integer(skipped)] => {
                (target.clone(), *skipped)
            }
            other => panic!("{other:?}"),
        })
        .collect();
    let empty = i64::try_from(empty_leaves(&ids)).unwrap();
    assert_eq!(skipped, [("view:Trail".into(), 0), ("projection:Adds".into(), empty)]);
    assert_eq!(memory.pending().unwrap(), 0);
}

/// An instance at a leaf the root learned empty, listed before a walk whose pass the root sends
/// before the leaf's announcement arrives: the root skips the leaf, then replays the pass to it.
/// Nothing else would wake the instance: settling runs alarms only.
#[test]
fn a_leaf_announced_after_a_walk_skipped_it_gets_the_pass() {
    let memory = Memory::new(bare(false));
    memory.set_limits(small_directory()).unwrap();
    memory.migrate("DB", MIGRATIONS).unwrap();
    adds(&memory, "a", [1]);
    memory.settle().unwrap();
    memory.upgrade(without_projection());
    memory.backfill("view:Trail").unwrap();
    memory.settle().unwrap();

    // `x`, at another leaf, lists itself; its leaf's announcement waits in the leaf's outbox.
    let leaf = |id: &str| small_directory().directory.leaf_path(&directory::hash_of("Counter", id));
    let x = (0..).map(|n| format!("x{n}")).find(|id| leaf(id) != leaf("a")).unwrap();
    adds(&memory, &x, [2]);
    memory.alarm(&counter(&x)).unwrap();
    assert_eq!(listed(&memory, &leaf(&x)), 1);

    // The projection's walk reaches the root first, which skips `x`'s leaf.
    memory.upgrade(consumers(false));
    memory.backfill("projection:Adds").unwrap();
    memory.alarm(&Address::run("projection:Adds").unwrap()).unwrap();
    memory.settle().unwrap();

    assert_eq!(projected(&memory, "a"), vec![1]);
    assert_eq!(projected(&memory, &x), vec![2], "the replayed pass woke {x}");
    let status = memory.backfill_status("projection:Adds").unwrap();
    assert_eq!((status.state, status.late), (RunState::Complete, 0), "{status:?}");
    assert_eq!(memory.pending().unwrap(), 0);
}

/// History on `a`, the view rolled out and its run settled, so the root learned its empty
/// leaves. Then `x`, at another leaf, is written by that build, and its listing and its leaf's
/// announcement race the projection's rollout and walk. Every schedule one deviation from the
/// default, then walks with a fault and a crash. Whenever the run reads complete, `a`'s history
/// is applied and no source it knows of is outstanding; in the end, `x`'s is applied too. The
/// explorer ends by reading every object, which would wake `x` without the replay:
/// `a_leaf_announced_after_a_walk_skipped_it_gets_the_pass` proves the replay itself.
#[test]
fn an_announcement_racing_a_walk_misses_no_history() {
    let leaf = |id: &str| small_directory().directory.leaf_path(&directory::hash_of("Counter", id));
    let x = (0..).map(|n| format!("x{n}")).find(|id| leaf(id) != leaf("a")).unwrap();
    let in_check = x.clone();
    let explored = Explorer::new(bare(false))
        .limits(small_directory())
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 600 })
        .walks(30, Bounds { deviations: 2, faults: 1, crashes: 1, depth: 600 })
        .seed(5)
        .invariant(|memory| {
            let Ok(status) = memory.backfill_status("projection:Adds") else { return Ok(()) };
            if status.state != RunState::Complete {
                return Ok(());
            }
            if status.late > 0 {
                return Err(format!("complete with {} sources outstanding", status.late));
            }
            let rows = projected(memory, "a");
            if rows != [1] {
                return Err(format!("the run reads complete, and a projected {rows:?}"));
            }
            Ok(())
        })
        .check(move |memory| {
            for (id, expected) in [("a", vec![1]), (in_check.as_str(), vec![2])] {
                let rows = projected(memory, id);
                if rows != expected {
                    return Err(format!("{id} projected {rows:?}"));
                }
            }
            let status = memory.backfill_status("projection:Adds").map_err(|e| e.to_string())?;
            if status.state != RunState::Complete || status.late != 0 {
                return Err(format!("run {status:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            let memory = world.memory();
            memory.migrate("DB", MIGRATIONS).unwrap();
            memory.send(&counter("a"), &add("a1", 1)).unwrap();
            memory.settle().unwrap();
            memory.upgrade(without_projection());
            memory.backfill("view:Trail").unwrap();
            memory.settle().unwrap();
            world.send(&counter(&x), &add("x2", 2)).unwrap();
            world.rollout(consumers(false));
            world.backfill("projection:Adds").unwrap();
        })
        .unwrap();
    println!("announcement racing a walk: {explored}");
    assert!(explored.schedules > 20, "{explored}");
}

/// History on two counters, the consumers rolled out, a backfill started, and two new counters
/// racing its walk: the third listing splits the root (leaves of two), and either may be
/// listed after the walk passed. Every schedule with a crash around any step, then walks; wider
/// (release): `EXPLORE_DEVIATIONS=1` searches 296 schedules. Whenever the run reads complete,
/// every history written before the rollout has been applied.
#[test]
fn a_walk_racing_new_instances_and_a_split_misses_none() {
    let explored = Explorer::new(bare(false))
        .limits(Limits { directory: Shape { depth: 0, leaf: 2 }, ..Limits::default() })
        .bounds(Bounds { deviations: 0, faults: 0, crashes: 1, depth: 600 })
        .walks(40, Bounds { deviations: 2, faults: 1, crashes: 1, depth: 600 })
        .seed(3)
        .invariant(|memory| {
            let status = memory.backfill_status("view:Trail").map_err(|e| e.to_string())?;
            if status.state != RunState::Complete {
                return Ok(());
            }
            for (id, history) in [("a", json!([1, 2])), ("b", json!([1]))] {
                let state = memory.read(&trail(id)).map_err(|e| e.to_string())?.state;
                if state != history {
                    return Err(format!("the run reads complete, and trail {id} is {state}"));
                }
            }
            Ok(())
        })
        .check(|memory| {
            for (id, expected) in
                [("a", json!([1, 2])), ("b", json!([1])), ("c", json!([3])), ("d", json!([4]))]
            {
                let state = memory.read(&trail(id)).map_err(|e| e.to_string())?.state;
                if state != expected {
                    return Err(format!("trail {id}: {state}"));
                }
            }
            let status = memory.backfill_status("view:Trail").map_err(|e| e.to_string())?;
            if status.state != RunState::Complete || status.late != 0 {
                return Err(format!("run {status:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            let memory = world.memory();
            memory.migrate("DB", MIGRATIONS).unwrap();
            memory.send(&counter("a"), &add("a1", 1)).unwrap();
            memory.send(&counter("a"), &add("a2", 2)).unwrap();
            memory.send(&counter("b"), &add("b1", 1)).unwrap();
            memory.settle().unwrap();
            world.rollout(consumers(false));
            world.rolled_out();
            world.backfill("view:Trail").unwrap();
            world.send(&counter("c"), &add("c3", 3)).unwrap();
            world.send(&counter("d"), &add("d4", 4)).unwrap();
        })
        .unwrap();
    println!("walk racing listings: {explored}");
    assert!(explored.schedules > 50, "{explored}");
}

/// A source's first commit races the rollout and the walk: its `List` may reach the root after
/// the walk passed it, so the pass completes without it, and the run must wait for the report
/// the source owes it since it joined. Whenever the run reads complete, no source it knows of is
/// outstanding.
#[test]
fn a_listing_delayed_past_the_walk_keeps_the_run_open_until_its_source_reports() {
    let explored = Explorer::new(bare(false))
        .limits(Limits { directory: ROOT_ONLY, ..Limits::default() })
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 400 })
        .walks(30, Bounds { deviations: 2, faults: 1, crashes: 1, depth: 400 })
        .seed(11)
        .invariant(|memory| {
            // Before the rollout, the running build has no such run.
            let Ok(status) = memory.backfill_status("view:Trail") else { return Ok(()) };
            if status.state == RunState::Complete && status.late > 0 {
                return Err(format!("complete with {} sources outstanding", status.late));
            }
            Ok(())
        })
        .check(|memory| {
            for (id, expected) in [("a", json!([1])), ("x", json!([5]))] {
                let state = memory.read(&trail(id)).map_err(|e| e.to_string())?.state;
                if state != expected {
                    return Err(format!("trail {id}: {state}"));
                }
            }
            let status = memory.backfill_status("view:Trail").map_err(|e| e.to_string())?;
            if status.state != RunState::Complete || status.late != 0 {
                return Err(format!("run {status:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            let memory = world.memory();
            memory.migrate("DB", MIGRATIONS).unwrap();
            memory.send(&counter("a"), &add("a1", 1)).unwrap();
            memory.settle().unwrap();
            world.send(&counter("x"), &add("x5", 5)).unwrap();
            world.rollout(consumers(false));
            world.backfill("view:Trail").unwrap();
        })
        .unwrap();
    println!("delayed listing: {explored}");
    assert!(explored.schedules > 20, "{explored}");
}
