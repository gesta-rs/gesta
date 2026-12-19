//! SQL projection lanes when the database is away or refuses: an outage counts no attempt and
//! dead-letters nothing; three dead letters in a row open the lane's breaker, and the first batch
//! that applies closes it. Gesta's tables and a projection's `SETUP` are created when a batch
//! finds one missing.

use gesta_core::{
    Address, Aggregate, Binding, Command, Cx, Envelope, Event, Handles, Model, Projection,
    ProjectionOf, SendMeta, Sql, bindings::D1,
};
use gesta_host::{CommandRequest, CommandResponse, DomainExt, Limits, Token};
use gesta_memory::Memory;
use serde::{Deserialize, Serialize};
use serde_json::json;

const DB: Binding<D1> = Binding::new("DB");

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

/// Each addition, a row; the database refuses a negative one.
struct Ledger;

impl Projection for Ledger {
    const NAME: &'static str = "Ledger";
    type Database = D1;
    const DATABASE: Binding<D1> = DB;
    const SETUP: &'static [&'static str] = &["CREATE TABLE IF NOT EXISTS ledger (
        stream TEXT NOT NULL,
        seq INTEGER NOT NULL,
        n INTEGER NOT NULL CHECK (n >= 0)
    )"];
}

impl ProjectionOf<Tally> for Ledger {
    fn project(e: &Envelope<Added>, sql: &mut Sql) {
        sql.exec(
            "INSERT INTO ledger (stream, seq, n) VALUES (?1, ?2, ?3)",
            [e.stream.id.as_str().into(), e.seq.into(), e.event.n.into()],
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

fn ledger(memory: &Memory) -> Vec<i64> {
    memory
        .query("DB", "SELECT n FROM ledger ORDER BY stream, seq", [])
        .unwrap()
        .iter()
        .map(|row| row["n"].as_i64().unwrap())
        .collect()
}

fn dead(memory: &Memory, id: &str) -> usize {
    memory.dead_letters(&Address::aggregate("Tally", id)).unwrap().len()
}

#[test]
fn a_projections_setup_creates_its_table_when_the_first_batch_finds_it_missing() {
    let memory = Memory::new(model());
    add(&memory, "a", 1);
    add(&memory, "a", 2);
    memory.settle().unwrap();
    assert_eq!(ledger(&memory), [1, 2]);
    let fence = memory.query("DB", "SELECT seq FROM gesta_projections", []).unwrap();
    assert_eq!(fence, [json!({ "seq": 2 })]);
}

#[test]
fn an_outage_counts_no_attempt_dead_letters_nothing_and_backs_off_to_the_maximum() {
    let memory = Memory::new(model());
    memory.take_down("DB");
    for n in 1..=3 {
        add(&memory, "a", n);
    }
    // Ten attempts would take under nine minutes; the outage lasts an hour.
    memory.settle_for(HOUR).unwrap();
    assert_eq!(dead(&memory, "a"), 0);
    // 1 s doubling to 5 min: about 20 calls in the hour, not thousands.
    let calls = memory.database_calls("DB");
    assert!((10..=30).contains(&calls), "{calls} calls");

    memory.bring_up("DB");
    memory.settle_for(10 * MINUTE).unwrap();
    assert_eq!(ledger(&memory), [1, 2, 3]);
    assert_eq!(dead(&memory, "a"), 0);
}

#[test]
fn three_dead_letters_in_a_row_open_the_breaker_and_nothing_more_is_dead_lettered() {
    let memory = Memory::new(model());
    for n in [-1, -2, -3, -4, -5] {
        add(&memory, "a", n);
    }
    memory.settle_for(4 * HOUR).unwrap();
    assert_eq!(dead(&memory, "a"), Limits::default().breaker_dead as usize);
    assert!(ledger(&memory).is_empty());
}

#[test]
fn the_first_batch_that_applies_closes_the_breaker() {
    let memory = Memory::new(model());
    for n in [-1, -2, -3, -4] {
        add(&memory, "a", n);
    }
    memory.settle_for(4 * HOUR).unwrap();
    assert_eq!(dead(&memory, "a"), 3);

    // The app fixes its schema: the head applies at its next try, at most `max_backoff` later.
    memory.query("DB", "DROP TABLE ledger", []).unwrap();
    memory
        .query(
            "DB",
            "CREATE TABLE ledger (stream TEXT NOT NULL, seq INTEGER NOT NULL, n INTEGER NOT NULL)",
            [],
        )
        .unwrap();
    let status = memory.projection_status("Ledger").unwrap();
    assert_eq!((status.open, status.lanes[0].lane.as_str()), (1, "d1:DB"));
    assert!(status.lanes[0].error.contains("CHECK"), "{}", status.lanes[0].error);
    memory.settle_for(10 * MINUTE).unwrap();
    assert_eq!(ledger(&memory), [-4]);
    assert_eq!(memory.projection_status("Ledger").unwrap().open, 0);

    // Closed: a refused event is dead-lettered again once it runs out of attempts.
    memory.query("DB", "DROP TABLE ledger", []).unwrap();
    add(&memory, "a", -6);
    memory.settle_for(HOUR).unwrap();
    assert_eq!(dead(&memory, "a"), 4);
}

#[test]
fn a_dead_letter_between_applied_events_never_opens_the_breaker() {
    let memory = Memory::new(model());
    for n in [-1, 1, -2, 2, -3, 3, -4, 4] {
        add(&memory, "a", n);
    }
    memory.settle_for(8 * HOUR).unwrap();
    assert_eq!(dead(&memory, "a"), 4);
    assert_eq!(ledger(&memory), [1, 2, 3, 4]);
}

#[test]
fn caught_up_waits_for_the_database_and_names_what_was_skipped() {
    let memory = Memory::new(model());
    add(&memory, "a", 1);
    let token = add(&memory, "a", -2);
    let caught_up = pollster::block_on(memory.caught_up::<Ledger>(&token)).unwrap();
    // Within the read wait, the refused event is still being retried.
    assert!(!caught_up.caught_up, "{caught_up:?}");
    memory.settle_for(HOUR).unwrap();
    let caught_up = pollster::block_on(memory.caught_up::<Ledger>(&token)).unwrap();
    assert!(caught_up.caught_up, "{caught_up:?}");
    let skipped: Vec<_> = caught_up.skipped.iter().map(|s| (s.stream.to_string(), s.seq)).collect();
    assert_eq!(skipped, [("Tally/a".to_string(), 2)]);
    assert_eq!(ledger(&memory), [1]);
}
