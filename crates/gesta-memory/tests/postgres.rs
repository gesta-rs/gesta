//! SQL projections on Postgres (`pg:` lanes), run against a real server: one Postgres 17
//! container per test process (testcontainers), or the server `GESTA_TEST_POSTGRES` names. Each
//! event applies once, under failed deliveries and lost acknowledgements, through the same fence
//! as D1; gesta's tables and a projection's `SETUP` are made when a batch finds one missing, by
//! one of two racing deliveries at a time; an outage counts no attempt.
//!
//! Needs `--features postgres`, and Docker or `GESTA_TEST_POSTGRES`.
#![cfg(feature = "postgres")]

use std::{sync::Barrier, thread};

use gesta_core::{
    Address, Aggregate, Binding, Command, Cx, DELETE_REWRITE, Effects, Envelope, Event, Handles,
    Model, Policy, PolicyOf, Projection, ProjectionOf, RewriteOf, SendMeta, Sql, SqlArg, StreamId,
    View, ViewOf, bindings::Postgres,
};
use gesta_host::{
    CommandRequest, CommandResponse, DomainExt, Limits, RewriteRequest, RewriteResponse, Token,
    projections::{self, Database, Schema},
};
use gesta_memory::{
    Bounds, Explorer, Faults, Memory,
    postgres::{self, Held, TestDatabase},
};
use serde::{Deserialize, Serialize};
use serde_json::json;

const PG: Binding<Postgres> = Binding::new("PG");

const MINUTE: u64 = 60_000;
const HOUR: u64 = 60 * MINUTE;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Added {
    n: i64,
}

impl Event for Added {
    fn kind(&self) -> &'static str {
        "Added"
    }
}

struct Tally;

impl Aggregate for Tally {
    const NAME: &'static str = "Tally";
    type State = i64;
    type Event = Added;

    fn initial() -> i64 {
        0
    }

    fn evolve(state: &mut i64, event: &Added) {
        *state += event.n;
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Add {
    n: i64,
}

impl Command for Add {
    const NAME: &'static str = "Add";
    type Reply = ();
    type Rejection = ();
}

impl Handles<Add> for Tally {
    fn decide(_: &i64, command: &Add, _: &Cx<'_>) -> Result<Vec<Added>, ()> {
        Ok(vec![Added { n: command.n }])
    }

    fn reply(_: &i64, _: &[Added]) {}
}

/// A row per addition and a running total per stream: neither is idempotent, so an event applied
/// twice shows. The database refuses a negative addition.
struct Ledger;

impl Projection for Ledger {
    const NAME: &'static str = "Ledger";
    type Database = Postgres;
    const DATABASE: Binding<Postgres> = PG;
    const SETUP: &'static [&'static str] = &[
        "CREATE TABLE IF NOT EXISTS ledger (stream TEXT NOT NULL, seq BIGINT NOT NULL,
           n BIGINT NOT NULL CHECK (n >= 0), at TIMESTAMPTZ NOT NULL, meta JSONB NOT NULL)",
        "CREATE TABLE IF NOT EXISTS totals (stream TEXT PRIMARY KEY, total BIGINT NOT NULL)",
    ];
}

impl ProjectionOf<Tally> for Ledger {
    fn project(e: &Envelope<Added>, sql: &mut Sql) {
        let meta = json!({ "command": e.command_id }).to_string();
        sql.exec(
            "INSERT INTO ledger (stream, seq, n, at, meta)
             VALUES ($1, $2, $3, to_timestamp($4 / 1000.0), $5)",
            [e.stream.id.as_str().into(), e.seq.into(), e.event.n.into(), e.at.into(), meta.into()],
        );
        sql.exec(
            "INSERT INTO totals (stream, total) VALUES ($1, $2)
             ON CONFLICT (stream) DO UPDATE SET total = totals.total + excluded.total",
            [e.stream.id.as_str().into(), e.event.n.into()],
        );
    }
}

/// A deleted tally's rows go, and its total with them.
impl RewriteOf<Tally> for Ledger {
    fn rewrite(old: &Envelope<Added>, new: Option<&Envelope<Added>>, sql: &mut Sql) {
        let stream = old.stream.id.as_str();
        let n = new.map_or(0, |new| new.event.n);
        sql.exec(
            "UPDATE ledger SET n = $3 WHERE stream = $1 AND seq = $2",
            [stream.into(), old.seq.into(), n.into()],
        );
        sql.exec(
            "DELETE FROM ledger WHERE stream = $1 AND seq = $2 AND $3 = 0",
            [stream.into(), old.seq.into(), i64::from(new.is_some()).into()],
        );
        sql.exec(
            "UPDATE totals SET total = total + $2 WHERE stream = $1",
            [stream.into(), (n - old.event.n).into()],
        );
    }
}

fn model() -> Model {
    Model::builder("Test")
        .aggregate::<Tally>(|a| a.handles::<Add>())
        .projection::<Ledger>(|p| p.of::<Tally>())
        .build()
        .unwrap()
}

/// Tallies that can be deleted, and the ledger hears of it.
fn deletable() -> Model {
    Model::builder("Test")
        .aggregate::<Tally>(|a| a.handles::<Add>().deletable())
        .projection::<Ledger>(|p| p.of::<Tally>().rewrites::<Tally>())
        .build()
        .unwrap()
}

/// Tallies, before the ledger was added.
fn without_ledger() -> Model {
    Model::builder("Test").aggregate::<Tally>(|a| a.handles::<Add>()).build().unwrap()
}

/// The test server, held for the whole test so it is not stopped between its memories.
fn server() -> Held {
    postgres::hold().unwrap()
}

fn add(memory: &Memory, id: &str, n: i64) -> Token {
    let command_id = format!("add-{id}-{n}-{}", memory.now());
    let request = CommandRequest {
        command: Add::NAME.into(),
        payload: json!({ "n": n }),
        meta: SendMeta {
            command_id: command_id.clone(),
            correlation_id: command_id,
            ..SendMeta::default()
        },
    };
    match memory.send(&Address::aggregate("Tally", id), &request).unwrap() {
        CommandResponse::Accepted { receipt } => Token::decode(&receipt.token).unwrap(),
        other => panic!("{other:?}"),
    }
}

fn rows(memory: &Memory, sql: &str) -> Vec<serde_json::Value> {
    memory.query("PG", sql, []).unwrap()
}

fn dead(memory: &Memory, id: &str) -> usize {
    memory.dead_letters(&Address::aggregate("Tally", id)).unwrap().len()
}

#[test]
fn pending_pg_lane_applies_its_stored_statement_after_upgrade() {
    let _server = server();
    let memory = Memory::new(model());
    add(&memory, "a", 1);
    // The old projection wrote 17, not what projecting the event again would produce.
    let pending = r#"UPDATE gesta_outbox SET body = '{
        "type":"project","projection":"Ledger","source":{"aggregate":"Tally","id":"a"},
        "seq":1,"statements":[{
            "sql":"INSERT INTO totals (stream, total) VALUES ($1, $2)","params":["a",17]
        }]}' WHERE lane = 'pg:PG' AND target = 'pg:PG'"#;
    memory.object_query(&Address::aggregate("Tally", "a"), pending).unwrap();
    memory.upgrade(model());
    memory.settle().unwrap();
    assert_eq!(rows(&memory, "SELECT total FROM totals"), [json!({"total": 17})]);
    assert_eq!(dead(&memory, "a"), 0);
}

#[test]
fn each_event_applies_once_under_failed_deliveries_and_lost_acknowledgements() {
    let _server = server();
    for seed in 0..4 {
        let memory = Memory::new(model());
        memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() });
        for n in 1..=6 {
            for id in ["a", "b"] {
                add(&memory, id, n);
            }
        }
        memory.settle().unwrap();
        let totals = rows(&memory, "SELECT stream, total FROM totals ORDER BY stream");
        assert_eq!(
            totals,
            [json!({"stream": "a", "total": 21}), json!({"stream": "b", "total": 21})],
            "seed {seed}"
        );
        let ledger = rows(&memory, "SELECT COUNT(*) AS rows FROM ledger");
        assert_eq!(ledger, [json!({"rows": 12})], "seed {seed}");
        let fence = rows(&memory, "SELECT stream, seq FROM gesta_projections ORDER BY stream");
        assert_eq!(
            fence,
            [json!({"stream": "Tally/a", "seq": 6}), json!({"stream": "Tally/b", "seq": 6})]
        );
    }
}

#[test]
fn untyped_text_parameters_reach_integer_timestamp_and_jsonb_columns() {
    let _server = server();
    let memory = Memory::new(model());
    add(&memory, "a", 4);
    memory.settle().unwrap();
    let row = rows(
        &memory,
        "SELECT n, (EXTRACT(EPOCH FROM at) * 1000)::BIGINT AS at, meta->>'command' AS command
         FROM ledger",
    );
    let stored = memory.events(&StreamId::new("Tally", "a")).unwrap();
    let meta = &stored[0].meta;
    assert_eq!(row, [json!({"n": 4, "at": meta.at, "command": meta.command_id})]);
}

#[test]
fn a_refused_event_is_dead_lettered_and_skipped_and_the_lane_carries_on() {
    let _server = server();
    let memory = Memory::new(model());
    add(&memory, "a", 1);
    add(&memory, "a", -2);
    add(&memory, "a", 3);
    memory.settle_for(HOUR).unwrap();
    assert_eq!(rows(&memory, "SELECT total FROM totals"), [json!({"total": 4})]);
    assert_eq!(dead(&memory, "a"), 1);
    let skipped = rows(&memory, "SELECT stream, seq FROM gesta_skipped");
    assert_eq!(skipped, [json!({"stream": "Tally/a", "seq": 2})]);
}

#[test]
fn an_outage_counts_no_attempt_and_the_lane_catches_up() {
    let _server = server();
    let memory = Memory::new(model());
    memory.take_down("PG");
    let since = memory.now();
    add(&memory, "a", 1);
    add(&memory, "a", 2);
    memory.settle_for(4 * HOUR).unwrap();
    assert_eq!(dead(&memory, "a"), 0);
    let status = memory.projection_status("Ledger").unwrap();
    assert_eq!((status.open, status.unavailable), (0, 1));
    assert_eq!(status.outages[0].stream, StreamId::new("Tally", "a"));
    assert_eq!(status.outages[0].lane, "pg:PG");
    assert_eq!(status.outages[0].since, since);
    memory.bring_up("PG");
    memory.settle_for(10 * MINUTE).unwrap();
    assert_eq!(rows(&memory, "SELECT total FROM totals"), [json!({"total": 3})]);
    assert_eq!(
        rows(&memory, "SELECT seq, n FROM ledger ORDER BY seq"),
        [json!({"seq": 1, "n": 1}), json!({"seq": 2, "n": 2})]
    );
    let status = memory.projection_status("Ledger").unwrap();
    assert_eq!(status.unavailable, 0);
    assert!(status.outages.is_empty());
}

#[test]
fn caught_up_waits_for_postgres() {
    let _server = server();
    let memory = Memory::new(model());
    let token = add(&memory, "a", 5);
    let caught_up = pollster::block_on(memory.caught_up::<Ledger>(&token)).unwrap();
    assert!(caught_up.caught_up, "{caught_up:?}");
    assert_eq!(rows(&memory, "SELECT total FROM totals"), [json!({"total": 5})]);
}

/// Two sources' first batches meet a fresh database at once: both find their tables missing and
/// run the setup, which takes an advisory lock, so neither fails on the other's half-made table.
#[test]
fn two_first_deliveries_racing_both_apply() {
    let _server = server();
    for round in 0..10 {
        let database = TestDatabase::new().unwrap();
        let barrier = Barrier::new(2);
        let setup = ["CREATE TABLE IF NOT EXISTS racing (stream TEXT NOT NULL, n BIGINT NOT NULL)"];
        thread::scope(|scope| {
            let runs: Vec<_> = ["a", "b"]
                .into_iter()
                .map(|id| {
                    let (database, barrier) = (&database, &barrier);
                    scope.spawn(move || {
                        let db = database.connect().unwrap();
                        let schema =
                            Schema { dialect: gesta_core::Dialect::Postgres, setup: &setup };
                        let mut sql = Sql::new(gesta_core::Dialect::Postgres);
                        sql.exec(
                            "INSERT INTO racing (stream, n) VALUES ($1, 1)",
                            [SqlArg::from(id)],
                        );
                        barrier.wait();
                        let statements = sql.statements().to_vec();
                        projections::ready(projections::run(&db, &schema, statements)).unwrap()
                    })
                })
                .collect();
            for run in runs {
                run.join().unwrap().unwrap_or_else(|e| panic!("round {round}: {e:?}"));
            }
        });
        let db = database.connect().unwrap();
        let count = projections::ready(
            db.batch(vec![gesta_core::Statement::new("SELECT COUNT(*) AS n FROM racing", [])]),
        )
        .unwrap()
        .unwrap();
        assert_eq!(count, [[json!({"n": 2})]], "round {round}");
    }
}

/// Each deleted event's handler batch applies once, however often its acknowledgement is lost:
/// a second arrival meets `gesta_rewritten`'s primary key (23505 on Postgres).
#[test]
fn a_delete_takes_its_rows_out_of_postgres_once_under_lost_acknowledgements() {
    let _server = server();
    for seed in 0..4 {
        let memory = Memory::new(deletable());
        for n in 1..=3 {
            add(&memory, "a", n);
        }
        add(&memory, "b", 5);
        memory.settle().unwrap();
        memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() });
        let delete = RewriteRequest {
            id: "d1".into(),
            rewrite: DELETE_REWRITE.into(),
            input: serde_json::Value::Null,
        };
        let answer = memory.rewrite(&Address::aggregate("Tally", "a"), &delete).unwrap();
        assert!(matches!(answer, RewriteResponse::Done { .. }), "{answer:?}");
        memory.settle().unwrap();
        let totals = rows(&memory, "SELECT stream, total FROM totals ORDER BY stream");
        assert_eq!(
            totals,
            [json!({"stream": "a", "total": 0}), json!({"stream": "b", "total": 5})],
            "seed {seed}"
        );
        let left = rows(&memory, "SELECT COUNT(*) AS rows FROM ledger WHERE stream = 'a'");
        assert_eq!(left, [json!({"rows": 0})], "seed {seed}");
        let fence = rows(&memory, "SELECT COUNT(*) AS rows FROM gesta_rewritten");
        assert_eq!(fence, [json!({"rows": 3})], "seed {seed}");
        // A rewrite applied already, sent again after a lost acknowledgement, is a duplicate:
        // never refused into a dead letter.
        assert_eq!((dead(&memory, "a"), dead(&memory, "b")), (0, 0), "seed {seed}");
    }
}

#[test]
fn a_rewrite_postgres_applied_already_and_sent_again_is_a_duplicate_not_a_refusal() {
    let _server = server();
    let memory = Memory::new(deletable());
    for n in 1..=3 {
        add(&memory, "a", n);
    }
    memory.settle().unwrap();
    // Postgres applies the delete's batch, and its acknowledgement is lost.
    memory.set_fault_targets(["pg:"]);
    memory.set_faults(Faults { fail_delivery: 0.0, lose_ack: 1.0, seed: 0, ..Faults::default() });
    let delete =
        RewriteRequest { id: "d1".into(), rewrite: DELETE_REWRITE.into(), input: json!(null) };
    memory.rewrite(&Address::aggregate("Tally", "a"), &delete).unwrap();
    memory.alarm(&Address::aggregate("Tally", "a")).unwrap();
    let fence = rows(&memory, "SELECT COUNT(*) AS rows FROM gesta_rewritten");
    assert_eq!(fence, [json!({"rows": 3})], "the batch applied before its answer was lost");
    // Sent again, the batch meets its own fence rows: a duplicate, delivered.
    memory.set_faults(Faults { fail_delivery: 0.0, lose_ack: 0.0, seed: 0, ..Faults::default() });
    memory.settle().unwrap();
    assert_eq!(dead(&memory, "a"), 0);
    let totals = rows(&memory, "SELECT stream, total FROM totals ORDER BY stream");
    assert_eq!(totals, [json!({"stream": "a", "total": 0})]);
}

/// A tally's total alone. With `TYPO`, Postgres refuses what a delete makes it run.
struct Sums<const TYPO: bool>;

impl<const TYPO: bool> Projection for Sums<TYPO> {
    const NAME: &'static str = "Sums";
    type Database = Postgres;
    const DATABASE: Binding<Postgres> = PG;
    const SETUP: &'static [&'static str] =
        &["CREATE TABLE IF NOT EXISTS sums (stream TEXT PRIMARY KEY, total BIGINT NOT NULL)"];
}

impl<const TYPO: bool> ProjectionOf<Tally> for Sums<TYPO> {
    fn project(e: &Envelope<Added>, sql: &mut Sql) {
        sql.exec(
            "INSERT INTO sums (stream, total) VALUES ($1, $2)
             ON CONFLICT (stream) DO UPDATE SET total = sums.total + excluded.total",
            [e.stream.id.as_str().into(), e.event.n.into()],
        );
    }
}

impl<const TYPO: bool> RewriteOf<Tally> for Sums<TYPO> {
    fn rewrite(old: &Envelope<Added>, _: Option<&Envelope<Added>>, sql: &mut Sql) {
        let taken_out = match TYPO {
            true => "UPDATE sums SET totl = totl - $2 WHERE stream = $1",
            false => "UPDATE sums SET total = total - $2 WHERE stream = $1",
        };
        sql.exec(taken_out, [old.stream.id.as_str().into(), old.event.n.into()]);
    }
}

fn summed<const TYPO: bool>() -> Model {
    Model::builder("Test")
        .aggregate::<Tally>(|a| a.handles::<Add>().deletable())
        .projection::<Sums<TYPO>>(|p| p.of::<Tally>().rewrites::<Tally>())
        .build()
        .unwrap()
}

/// Postgres refuses a delete's batches: none is dead-lettered, and the breaker says that what they
/// take out is still there. Once a build has the handler right, each applies, once.
#[test]
fn a_delete_postgres_refuses_waits_for_a_handler_it_takes() {
    let _server = server();
    let memory = Memory::new(summed::<true>());
    for n in 1..=5 {
        add(&memory, "a", n);
    }
    memory.settle().unwrap();
    let delete =
        RewriteRequest { id: "d1".into(), rewrite: DELETE_REWRITE.into(), input: json!(null) };
    memory.rewrite(&Address::aggregate("Tally", "a"), &delete).unwrap();
    memory.settle_for(60 * 60 * 1_000).unwrap();
    let total = || rows(&memory, "SELECT total FROM sums WHERE stream = 'a'");
    let open = || memory.projection_status("Sums").unwrap().open;
    assert_eq!((dead(&memory, "a"), open(), total()), (0, 1, vec![json!({"total": 15})]));

    memory.upgrade(summed::<false>());
    memory.settle_for(6 * 60 * 1_000).unwrap();
    assert_eq!((dead(&memory, "a"), open(), total()), (0, 0, vec![json!({"total": 0})]));
}

/// A view a rollback removes while a delete runs.
struct Late;

impl View for Late {
    const NAME: &'static str = "Late";
    type State = i64;

    fn initial(_: &str) -> i64 {
        0
    }
}

impl ViewOf<Tally> for Late {
    fn evolve(total: &mut i64, e: &Envelope<Added>) {
        *total += e.event.n;
    }
}

/// [`deletable`], with [`Late`] or before it.
fn deletable_and(late: bool) -> Model {
    let builder = Model::builder("Test")
        .aggregate::<Tally>(|a| a.handles::<Add>().deletable())
        .projection::<Ledger>(|p| p.of::<Tally>().rewrites::<Tally>());
    let builder = match late {
        true => builder.view::<Late>(|v| v.of::<Tally>().keyed_by_source()),
        false => builder,
    };
    builder.build().unwrap()
}

/// A rollback stops a delete after its first page, and the tally keeps its events. The next delete
/// sends them all again; the ledger, which applies differences, takes each out once.
#[test]
fn a_delete_sent_again_after_one_that_stopped_takes_nothing_out_twice() {
    let _server = server();
    for lost in [0.0, 0.5] {
        let memory = Memory::new(deletable_and(true));
        let limits = Limits { segment_rows: 2, archive_keep: 1_000, ..Limits::default() };
        memory.set_limits(Limits { refold_pages: 1, ..limits }).unwrap();
        for n in 1..=6 {
            add(&memory, "a", n);
        }
        memory.settle().unwrap();
        memory.set_fault_targets(["pg:"]);
        memory.set_faults(Faults { lose_ack: lost, seed: 3, ..Faults::default() });
        let tally = Address::aggregate("Tally", "a");
        let delete = |id: &str| {
            let (id, rewrite) = (id.into(), DELETE_REWRITE.into());
            RewriteRequest { id, rewrite, input: json!(null) }
        };
        memory.rewrite(&tally, &delete("d1")).unwrap();
        memory.alarm(&tally).unwrap();
        memory.upgrade(deletable_and(false));
        memory.settle_for(600_000).unwrap();
        let answer = memory.rewrite(&tally, &delete("d1")).unwrap();
        assert!(matches!(answer, RewriteResponse::Failed { changed: 2, .. }), "{answer:?}");
        let total = || rows(&memory, "SELECT total FROM totals WHERE stream = 'a'");
        assert_eq!(total(), [json!({ "total": 18 })], "the first page's events are out");

        memory.upgrade(deletable_and(true));
        memory.settle().unwrap();
        let answer = memory.rewrite_waiting(&tally, &delete("d2")).unwrap();
        assert!(matches!(answer, RewriteResponse::Done { .. }), "{answer:?}");
        memory.settle().unwrap();
        assert_eq!(total(), [json!({ "total": 0 })], "each event taken out once");
        let left = rows(&memory, "SELECT COUNT(*) AS rows FROM ledger WHERE stream = 'a'");
        assert_eq!(left, [json!({ "rows": 0 })]);
        assert_eq!(dead(&memory, "a"), 0);
    }
}

#[test]
fn a_projection_added_after_history_exists_fills_postgres_from_it() {
    let _server = server();
    let memory = Memory::new(without_ledger());
    for n in 1..=5 {
        add(&memory, "a", n);
    }
    memory.settle().unwrap();
    memory.upgrade(model());
    memory.backfill("projection:Ledger").unwrap();
    memory.settle().unwrap();
    assert_eq!(rows(&memory, "SELECT total FROM totals"), [json!({"total": 15})]);
    assert_eq!(rows(&memory, "SELECT COUNT(*) AS rows FROM ledger"), [json!({"rows": 5})]);
}

// ---------------------------------------------------------------------------------------------
// Causes on Postgres: a tag passed along a path of cells by a policy. Each cell's write reaches
// the database after the write that caused it, whatever order the `pg:` lanes deliver in, and a
// cause dead-lettered on its way dead-letters what waits on it.
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Wrote {
    tag: String,
    path: Vec<String>,
}

impl Event for Wrote {
    fn kind(&self) -> &'static str {
        "Wrote"
    }
}

/// Write `tag` here; `path` is where it goes next.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Put {
    tag: String,
    path: Vec<String>,
}

impl Command for Put {
    const NAME: &'static str = "Put";
    type Reply = ();
    type Rejection = ();
}

struct Cell;

impl Aggregate for Cell {
    const NAME: &'static str = "Cell";
    type State = ();
    type Event = Wrote;

    fn initial() {}

    fn evolve(_: &mut (), _: &Wrote) {}
}

impl Handles<Put> for Cell {
    fn decide(_: &(), put: &Put, _: &Cx<'_>) -> Result<Vec<Wrote>, ()> {
        Ok(vec![Wrote { tag: put.tag.clone(), path: put.path.clone() }])
    }

    fn reply(_: &(), _: &[Wrote]) {}
}

/// Puts the tag at the path's first cell.
struct Relay;

impl Policy for Relay {
    const NAME: &'static str = "Relay";
}

impl PolicyOf<Cell> for Relay {
    fn react(e: &Envelope<Wrote>, effects: &mut Effects) {
        if let Some((next, rest)) = e.event.path.split_first() {
            effects.send::<Cell, Put>(next, Put { tag: e.event.tag.clone(), path: rest.to_vec() });
        }
    }
}

/// Each tag's writes, numbered in the order the database applied them. The database refuses the
/// cell `poison`.
struct Tagged;

impl Projection for Tagged {
    const NAME: &'static str = "Tagged";
    type Database = Postgres;
    const DATABASE: Binding<Postgres> = PG;
    const SETUP: &'static [&'static str] =
        &["CREATE TABLE IF NOT EXISTS tagged (tag TEXT NOT NULL,
           cell TEXT NOT NULL CHECK (cell <> 'poison'), pos BIGINT NOT NULL,
           PRIMARY KEY (tag, cell))"];
}

impl ProjectionOf<Cell> for Tagged {
    fn project(e: &Envelope<Wrote>, sql: &mut Sql) {
        sql.exec(
            "INSERT INTO tagged (tag, cell, pos) SELECT $1, $2, COUNT(*) FROM tagged WHERE tag = $1",
            [e.event.tag.as_str().into(), e.stream.id.as_str().into()],
        );
    }
}

fn chain() -> Model {
    Model::builder("Test")
        .aggregate::<Cell>(|a| a.handles::<Put>())
        .policy::<Relay>(|p| p.of::<Cell>().sends::<Cell, Put>())
        .projection::<Tagged>(|p| p.of::<Cell>())
        .build()
        .unwrap()
}

fn cell(id: &str) -> Address {
    Address::aggregate("Cell", id)
}

fn put(tag: &str, path: &[&str]) -> CommandRequest {
    let command_id = format!("put-{tag}");
    CommandRequest {
        command: Put::NAME.into(),
        payload: json!({ "tag": tag, "path": path }),
        meta: SendMeta {
            command_id: command_id.clone(),
            correlation_id: command_id,
            ..SendMeta::default()
        },
    }
}

/// The cells tag `tag` was written at, in the order the database applied them.
fn tagged_in(memory: &Memory, tag: &str) -> Result<Vec<String>, String> {
    let rows = memory
        .query("PG", "SELECT cell FROM tagged WHERE tag = $1 ORDER BY pos", [tag.into()])
        .map_err(|e| e.to_string())?;
    Ok(rows.iter().filter_map(|row| row["cell"].as_str().map(str::to_string)).collect())
}

#[test]
fn postgres_waits_for_a_cause_carried_only_by_the_clients_receipt() {
    let _server = server();
    let memory = Memory::new(chain());
    memory.set_limits(Limits { projection_outage: 0, ..Limits::default() }).unwrap();
    let CommandResponse::Accepted { receipt } = memory.send(&cell("a"), &put("t", &[])).unwrap()
    else {
        panic!("a was not accepted");
    };
    let mut next = put("t", &[]);
    next.meta.after = receipt.token;
    memory.send(&cell("b"), &next).unwrap();
    memory.alarm(&cell("b")).unwrap();
    // Drain any status reports before a's batch can arrive. Waiting is not an outage.
    memory.alarm(&cell("b")).unwrap();
    assert_eq!(memory.projection_status("Tagged").unwrap().unavailable, 0);
    memory.settle().unwrap();
    assert_eq!(tagged_in(&memory, "t").unwrap(), ["a", "b"]);
}

#[test]
fn a_chain_reaches_postgres_in_causal_order_under_faults_aimed_at_its_lanes() {
    let _server = server();
    for seed in 0..6 {
        let memory = Memory::new(chain());
        memory.set_fault_targets(["pg:"]);
        memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() });
        memory.send(&cell("a"), &put("t", &["b", "c", "d"])).unwrap();
        memory.settle().unwrap();
        assert_eq!(tagged_in(&memory, "t").unwrap(), ["a", "b", "c", "d"], "seed {seed}");
        for id in ["a", "b", "c", "d"] {
            let dead = memory.dead_letters(&cell(id)).unwrap();
            assert!(dead.is_empty(), "seed {seed}, {id}: {dead:?}");
        }
    }
}

#[test]
fn a_chain_reaches_postgres_in_causal_order_under_every_schedule() {
    let _server = server();
    let explored = Explorer::new(chain())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 300 })
        .check(|memory| match tagged_in(memory, "t")? {
            cells if cells == ["a", "b", "c"] => Ok(()),
            cells => Err(format!("the database applied {cells:?}")),
        })
        .explore(|world| {
            world.send(&cell("a"), &put("t", &["b", "c"])).unwrap();
        })
        .unwrap();
    println!("chain to Postgres: {explored}");
    assert!(explored.schedules > 50, "{explored}");
}

#[test]
fn a_cause_dead_lettered_on_its_way_to_postgres_dead_letters_what_waits_on_it() {
    let _server = server();
    let memory = Memory::new(chain());
    memory.send(&cell("poison"), &put("t", &["b"])).unwrap();
    memory.settle_for(HOUR).unwrap();
    let at = |id: &str| memory.dead_letters(&cell(id)).unwrap();
    assert_eq!(at("poison").len(), 1, "{:?}", at("poison"));
    let waiting = at("b");
    assert_eq!(waiting.len(), 1, "{waiting:?}");
    assert!(waiting[0].error.ends_with("a cause was dead-lettered"), "{waiting:?}");
    assert_eq!(tagged_in(&memory, "t").unwrap(), Vec::<String>::new());
    let skipped = rows(&memory, "SELECT stream, seq FROM gesta_skipped ORDER BY stream");
    assert_eq!(
        skipped,
        [json!({"stream": "Cell/b", "seq": 1}), json!({"stream": "Cell/poison", "seq": 1})]
    );
}
