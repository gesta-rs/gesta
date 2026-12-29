//! SQL projection lanes when the database is away or refuses: an outage counts no attempt and
//! dead-letters nothing; three dead letters in a row open the lane's breaker, and the first batch
//! that applies closes it. Gesta's tables and a projection's `SETUP` are created when a batch
//! finds one missing.

use gesta_core::{
    Address, Aggregate, Binding, Command, Cx, Envelope, Event, Handles, Model, Projection,
    ProjectionOf, SendMeta, Sql, StreamId, bindings::Sqlite,
};
use gesta_host::{CommandRequest, CommandResponse, DomainExt, Limits, Outage, Token};
use gesta_memory::{Crash, Faults, Memory};
use serde::{Deserialize, Serialize};
use serde_json::json;

const DB: Binding<Sqlite> = Binding::new("DB");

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
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = DB;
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

/// A second projection on DB and a copy of the ledger on a different database.
struct Deltas;
struct Replica;

impl Projection for Deltas {
    const NAME: &'static str = "Deltas";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = DB;
    const SETUP: &'static [&'static str] = &["CREATE TABLE IF NOT EXISTS deltas (n INTEGER)"];
}

impl ProjectionOf<Tally> for Deltas {
    fn project(e: &Envelope<Added>, sql: &mut Sql) {
        sql.exec("INSERT INTO deltas VALUES (?1)", [e.event.n.into()]);
    }
}

impl Projection for Replica {
    const NAME: &'static str = "Replica";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = Binding::new("OTHER");
    const SETUP: &'static [&'static str] = Ledger::SETUP;
}

impl ProjectionOf<Tally> for Replica {
    fn project(e: &Envelope<Added>, sql: &mut Sql) {
        Ledger::project(e, sql);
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

fn assert_outage(memory: &Memory, since: u64) {
    let status = memory.projection_status("Ledger").unwrap();
    assert_eq!(status.unavailable, 1);
    assert_eq!(
        status.outages,
        [Outage { stream: StreamId::new("Tally", "a"), lane: "d1:DB".into(), since }]
    );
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
fn crossing_the_default_outage_threshold_needs_an_unavailable_answer() {
    use gesta_host::{Change, observe::Fact};

    for recover_early in [true, false] {
        let memory = Memory::new(model()).with_observations();
        let start = memory.now();
        memory.take_down("DB");
        add(&memory, "a", 1);
        memory.settle_for(MINUTE - 1).unwrap();
        let calls = memory.database_calls("DB");
        memory.advance(1);
        assert_eq!(memory.database_calls("DB"), calls);
        assert_eq!(memory.projection_status("Ledger").unwrap().unavailable, 0);
        if !recover_early {
            memory.settle_for(MINUTE).unwrap();
            assert_outage(&memory, start);
        }
        memory.bring_up("DB");
        memory.settle_for(5 * MINUTE).unwrap();
        assert_eq!(ledger(&memory), [1]);
        let changes: Vec<_> = memory
            .take_observations()
            .into_iter()
            .filter_map(|obs| match obs.fact {
                Fact::Transition { change, .. } => Some(change),
                _ => None,
            })
            .collect();
        if recover_early {
            assert!(changes.is_empty());
        } else {
            assert!(
                matches!(changes.as_slice(), [Change::Outage { elapsed }, Change::Recovered { elapsed: end }] if *elapsed >= MINUTE && end > elapsed)
            );
        }
    }
}

#[test]
fn the_failed_retry_at_the_threshold_reports_the_first_failure_even_after_a_restart() {
    let memory = Memory::new(model());
    memory
        .set_limits(Limits { base_backoff: 100, projection_outage: 300, ..Limits::default() })
        .unwrap();
    memory.take_down("DB");
    let since = memory.now();
    add(&memory, "a", 1);
    // Fail at 0 and 100 ms, then restart just before the next retry.
    memory.settle_for(299).unwrap();
    assert_eq!(memory.database_calls("DB"), 2);
    assert_eq!(memory.projection_status("Ledger").unwrap().unavailable, 0);
    memory.upgrade(model());
    memory.settle_for(1).unwrap();
    assert_eq!(memory.database_calls("DB"), 3);
    assert_outage(&memory, since);
    // The next failure doubles the delay again but sends no second report.
    let retry = memory.settle_for(400).unwrap();
    assert_eq!(memory.database_calls("DB"), 4);
    assert_eq!(retry.delivered, 0);
    assert_outage(&memory, since);
}

#[test]
fn only_the_projections_sharing_the_database_hear_of_its_outage_and_recovery() {
    let model = Model::builder("Test")
        .aggregate::<Tally>(|a| a.handles::<Add>())
        .projection::<Ledger>(|p| p.of::<Tally>())
        .projection::<Deltas>(|p| p.of::<Tally>())
        .projection::<Replica>(|p| p.of::<Tally>())
        .build()
        .unwrap();
    let memory = Memory::new(model);
    memory.take_down("DB");
    let since = memory.now();
    add(&memory, "a", 7);
    memory.settle_for(2 * MINUTE).unwrap();
    assert_outage(&memory, since);
    let deltas = memory.projection_status("Deltas").unwrap();
    assert_eq!(deltas.unavailable, 1);
    assert_eq!(deltas.outages, memory.projection_status("Ledger").unwrap().outages);
    assert_eq!(memory.projection_status("Replica").unwrap().unavailable, 0);
    assert_eq!(memory.query("OTHER", "SELECT n FROM ledger", []).unwrap(), [json!({"n": 7})]);

    memory.bring_up("DB");
    memory.settle().unwrap();
    for projection in ["Ledger", "Deltas"] {
        let status = memory.projection_status(projection).unwrap();
        assert_eq!(status.unavailable, 0);
        assert!(status.outages.is_empty());
    }
    assert_eq!(ledger(&memory), [7]);
    assert_eq!(memory.query("DB", "SELECT n FROM deltas", []).unwrap(), [json!({"n": 7})]);
}

#[test]
fn a_duplicate_confirms_recovery_and_lost_status_acks_cannot_hide_the_next_outage() {
    let memory = Memory::new(model());
    memory
        .set_limits(Limits {
            base_backoff: 100,
            max_backoff: 100,
            projection_outage: 0,
            ..Limits::default()
        })
        .unwrap();
    memory.take_down("DB");
    let first = memory.now();
    add(&memory, "a", 1);
    memory.set_fault_targets(["Test.proj:Ledger/"]);
    memory.set_faults(Faults { lose_ack: 1.0, ..Faults::default() });
    memory.settle_for(0).unwrap();
    assert_outage(&memory, first);
    assert_eq!(memory.pending().unwrap(), 2); // The event and the unacknowledged report.
    memory.set_faults(Faults::default());
    memory.settle_for(100).unwrap();
    assert_eq!(memory.pending().unwrap(), 1);
    assert_outage(&memory, first);

    memory.bring_up("DB");
    memory.set_fault_targets(["d1:DB"]);
    memory.set_faults(Faults { lose_ack: 1.0, ..Faults::default() });
    memory.settle_for(100).unwrap();
    assert_eq!(ledger(&memory), [1]);
    assert_outage(&memory, first);

    // D1 confirms the duplicate. Lose the acknowledgement of the recovery report.
    memory.set_fault_targets(["Test.proj:Ledger/"]);
    memory.settle_for(100).unwrap();
    assert_eq!(memory.projection_status("Ledger").unwrap().unavailable, 0);
    assert_eq!(memory.pending().unwrap(), 1);

    memory.set_faults(Faults::default());
    memory.take_down("DB");
    let second = memory.now();
    add(&memory, "a", 2);
    memory.settle_for(100).unwrap();
    assert_outage(&memory, second);
    memory.bring_up("DB");
    memory.settle().unwrap();
    assert_eq!(ledger(&memory), [1, 2]);
    assert_eq!(dead(&memory, "a"), 0);
    assert_eq!(memory.projection_status("Ledger").unwrap().unavailable, 0);
}

#[test]
fn outage_and_recovery_survive_a_crash_at_each_step() {
    let run = |fault: Option<(usize, Crash)>| {
        let memory = Memory::new(model());
        memory.set_limits(Limits { projection_outage: 1_000, ..Limits::default() }).unwrap();
        if let Some((step, crash)) = fault {
            memory.crash_at(step, crash);
        }
        memory.take_down("DB");
        let since = memory.now();
        add(&memory, "a", 1);
        add(&memory, "a", 2);
        memory.settle_for(2_000).unwrap();
        assert_outage(&memory, since);
        memory.bring_up("DB");
        memory.settle().unwrap();
        let status = memory.projection_status("Ledger").unwrap();
        assert_eq!(status.unavailable, 0, "{fault:?}");
        assert!(status.outages.is_empty(), "{fault:?}");
        assert_eq!(ledger(&memory), [1, 2], "{fault:?}");
        assert_eq!(dead(&memory, "a"), 0, "{fault:?}");
        assert_eq!(memory.pending().unwrap(), 0, "{fault:?}");
        memory.steps()
    };
    let steps = run(None);
    assert!(steps >= 4, "both transitions at the source and at the status object");
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            run(Some((step, crash)));
        }
    }
}

#[test]
fn a_database_that_only_records_a_skip_has_not_recovered() {
    let memory = Memory::new(model());
    memory.take_down("DB");
    let since = memory.now();
    let token = add(&memory, "a", -1);
    memory.settle_for(2 * MINUTE).unwrap();
    assert_outage(&memory, since);
    memory.bring_up("DB");
    memory.settle().unwrap();
    let caught = pollster::block_on(memory.caught_up::<Ledger>(&token)).unwrap();
    assert!(caught.caught_up);
    assert_eq!(caught.skipped[0].seq, 1);
    assert_eq!(dead(&memory, "a"), 1);
    assert_outage(&memory, since);

    add(&memory, "a", 2);
    memory.settle().unwrap();
    assert_eq!(ledger(&memory), [2]);
    assert_eq!(memory.projection_status("Ledger").unwrap().unavailable, 0);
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

    let open = memory.projection_status("Ledger").unwrap();
    assert_eq!((open.open, open.unavailable), (1, 0));
    memory.take_down("DB");
    memory.settle_for(10 * MINUTE).unwrap();
    let down = memory.projection_status("Ledger").unwrap();
    assert_eq!((down.open, down.unavailable), (1, 1));
    assert_eq!(down.lanes, open.lanes);
    memory.bring_up("DB");
    // The database answers but still refuses the head. Neither condition clears.
    memory.settle_for(10 * MINUTE).unwrap();
    assert_eq!(memory.projection_status("Ledger").unwrap(), down);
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
    let status = memory.projection_status("Ledger").unwrap();
    assert_eq!((status.open, status.unavailable), (0, 0));
    assert!(status.lanes.is_empty() && status.outages.is_empty());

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
    use gesta_host::observe::{Fact, LaneFamily, Operation, Outcome};

    let memory = Memory::new(model()).with_observations();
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
    let mut batches = Vec::new();
    let mut waits = Vec::new();
    for obs in memory.take_observations() {
        match obs.fact {
            Fact::Send { lane, entries, outcome, .. } if lane.family == LaneFamily::Sqlite => {
                batches.push((entries, outcome))
            }
            Fact::Operation { operation: Operation::Projected, outcome, .. } => waits.push(outcome),
            _ => {}
        }
    }
    assert!(batches.starts_with(&[
        (2, Outcome::Failed),
        (2, Outcome::Rejected),
        (1, Outcome::Succeeded),
        (1, Outcome::Rejected)
    ]));
    assert_eq!(waits, [Outcome::NotCaughtUp, Outcome::CaughtUp]);
}
