//! The in-memory runtime: refolds after upgrades, panics, dead letters, ordering under faults.

use gesta_core::{
    Address, Aggregate, Command, Cx, Effects, Envelope, Event, Handles, Json, Keys, Model, Policy,
    PolicyOf, SendMeta, StreamId, View, ViewOf,
};
use gesta_host::{
    CommandRequest, CommandResponse, HostError,
    observe::{Fact, Operation},
};
use gesta_memory::{ArchiveFaults, Crash, Faults, JournalEntry, Limits, Memory, Story};
use serde::{Deserialize, Serialize};
use serde_json::json;

// ---------------------------------------------------------------------------------------------
// A counter, in two versions with different state shapes.
// ---------------------------------------------------------------------------------------------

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
    type Reply = Json;
    type Rejection = String;
}

/// Panics in `decide`: a bug, which must roll back and never poison the object.
#[derive(Debug, Serialize, Deserialize)]
struct Explode;

impl Command for Explode {
    const NAME: &'static str = "Explode";
    type Reply = ();
    type Rejection = String;
}

struct CounterV1;

impl Aggregate for CounterV1 {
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

impl Handles<Add> for CounterV1 {
    fn decide(_: &u64, add: &Add, _: &Cx<'_>) -> Result<Vec<Counted>, String> {
        Ok(vec![Counted::Added { n: add.n }])
    }

    fn reply(total: &u64, _: &[Counted]) -> Json {
        json!(total)
    }
}

impl Handles<Explode> for CounterV1 {
    fn decide(_: &u64, _: &Explode, _: &Cx<'_>) -> Result<Vec<Counted>, String> {
        panic!("boom")
    }

    fn reply(_: &u64, _: &[Counted]) {}
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Tally {
    total: u64,
    adds: u32,
}

/// Same name, new state shape: `STATE_REV` bumped so stored snapshots are refolded.
struct CounterV2;

impl Aggregate for CounterV2 {
    const NAME: &'static str = "Counter";
    const STATE_REV: u32 = 2;
    type State = Tally;
    type Event = Counted;

    fn initial() -> Tally {
        Tally::default()
    }

    fn evolve(tally: &mut Tally, Counted::Added { n }: &Counted) {
        tally.total += n;
        tally.adds += 1;
    }
}

impl Handles<Add> for CounterV2 {
    fn decide(_: &Tally, add: &Add, _: &Cx<'_>) -> Result<Vec<Counted>, String> {
        Ok(vec![Counted::Added { n: add.n }])
    }

    fn reply(tally: &Tally, _: &[Counted]) -> Json {
        json!(tally)
    }
}

/// CounterV2's shape *without* the `STATE_REV` bump: the old snapshot no longer decodes.
struct CounterV2Unbumped;

impl Aggregate for CounterV2Unbumped {
    const NAME: &'static str = "Counter";
    type State = Tally;
    type Event = Counted;

    fn initial() -> Tally {
        Tally::default()
    }

    fn evolve(tally: &mut Tally, event: &Counted) {
        CounterV2::evolve(tally, event);
    }
}

impl Handles<Add> for CounterV2Unbumped {
    fn decide(_: &Tally, add: &Add, _: &Cx<'_>) -> Result<Vec<Counted>, String> {
        Ok(vec![Counted::Added { n: add.n }])
    }

    fn reply(tally: &Tally, _: &[Counted]) -> Json {
        json!(tally)
    }
}

// ---------------------------------------------------------------------------------------------
// Consumers: a fan-in view in two versions, an ordering trail, and a policy that triggers a bug.
// ---------------------------------------------------------------------------------------------

struct SumV1;

impl View for SumV1 {
    const NAME: &'static str = "Sum";
    type State = u64;

    fn initial(_: &str) -> u64 {
        0
    }
}

impl ViewOf<CounterV1> for SumV1 {
    fn keys(_: &Envelope<Counted>) -> Keys {
        Keys::one("all")
    }

    fn evolve(sum: &mut u64, e: &Envelope<Counted>) {
        let Counted::Added { n } = e.event;
        *sum += n;
    }
}

struct SumV2;

impl View for SumV2 {
    const NAME: &'static str = "Sum";
    const REV: u32 = 2;
    type State = Tally;

    fn initial(_: &str) -> Tally {
        Tally::default()
    }
}

impl ViewOf<CounterV2> for SumV2 {
    fn keys(_: &Envelope<Counted>) -> Keys {
        Keys::one("all")
    }

    fn evolve(tally: &mut Tally, e: &Envelope<Counted>) {
        CounterV2::evolve(tally, &e.event);
    }
}

/// Records the order events arrive in, per source.
struct Trail;

impl View for Trail {
    const NAME: &'static str = "Trail";
    type State = Vec<(String, u64)>;

    fn initial(_: &str) -> Vec<(String, u64)> {
        Vec::new()
    }
}

impl ViewOf<CounterV1> for Trail {
    fn keys(_: &Envelope<Counted>) -> Keys {
        Keys::one("all")
    }

    fn evolve(trail: &mut Vec<(String, u64)>, e: &Envelope<Counted>) {
        trail.push((e.stream.id.clone(), e.seq));
    }
}

/// On `Added { n: 13 }`, sends `Explode` (whose decide panics) to the same counter.
struct Detonator;

impl Policy for Detonator {
    const NAME: &'static str = "Detonator";
}

impl PolicyOf<CounterV1> for Detonator {
    fn react(e: &Envelope<Counted>, effects: &mut Effects) {
        if e.event == (Counted::Added { n: 13 }) {
            effects.send::<CounterV1, Explode>(&e.stream.id, Explode);
        }
    }
}

fn v1() -> Model {
    Model::builder("Test")
        .aggregate::<CounterV1>(|a| a.handles::<Add>().handles::<Explode>())
        .view::<SumV1>(|v| v.of::<CounterV1>())
        .view::<Trail>(|v| v.of::<CounterV1>())
        .policy::<Detonator>(|p| p.of::<CounterV1>().sends::<CounterV1, Explode>())
        .build()
        .unwrap()
}

fn v2() -> Model {
    Model::builder("Test")
        .aggregate::<CounterV2>(|a| a.handles::<Add>())
        .view::<SumV2>(|v| v.of::<CounterV2>())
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

fn as_actor(mut request: CommandRequest, actor: &str) -> CommandRequest {
    request.meta.context.insert("actor".into(), json!(actor));
    request
}

// ---------------------------------------------------------------------------------------------
// Idempotency keys belong to whoever sent them.
// ---------------------------------------------------------------------------------------------

#[test]
fn callers_cannot_use_reserved_or_malformed_command_ids() {
    let memory = Memory::new(v1());
    for id in ["~forged", "", "has space"] {
        let error = memory.send(&counter("c"), &add(id, 1)).unwrap_err();
        assert!(matches!(error, HostError::InvalidCommandId(_)), "{id:?}: {error:?}");
        let error = memory
            .record(
                &StreamId::new("Counter", "c"),
                &[json!({"type": "Added", "n": 1})],
                &add(id, 1).meta,
            )
            .unwrap_err();
        assert!(matches!(error, HostError::InvalidCommandId(_)), "{id:?}: {error:?}");
    }
    assert!(memory.events(&StreamId::new("Counter", "c")).unwrap().is_empty());
}

#[test]
fn a_command_id_reused_by_another_actor_is_refused() {
    let memory = Memory::new(v1());
    let ann = as_actor(add("k-1", 1), "ann");
    let CommandResponse::Accepted { receipt } = memory.send(&counter("c"), &ann).unwrap() else {
        panic!("ann's command should be accepted");
    };
    assert!(!receipt.duplicate);

    // Same id, same payload, different actor: not a resend, and must not reveal ann's receipt.
    let bob = as_actor(add("k-1", 1), "bob");
    assert_eq!(
        memory.send(&counter("c"), &bob).unwrap(),
        CommandResponse::CommandIdReused { command_id: "k-1".into() }
    );

    // Ann's own resend still gets her receipt.
    let CommandResponse::Accepted { receipt } = memory.send(&counter("c"), &ann).unwrap() else {
        panic!("ann's resend should be accepted");
    };
    assert!(receipt.duplicate);
    assert_eq!(memory.events(&StreamId::new("Counter", "c")).unwrap().len(), 1);
}

// ---------------------------------------------------------------------------------------------

#[test]
fn a_state_rev_bump_refolds_the_snapshot_from_the_log() {
    Story::new(v1())
        .given_command::<CounterV1, Add>("c", Add { n: 2 })
        .given_command::<CounterV1, Add>("c", Add { n: 3 })
        .upgrade(v2())
        .when::<CounterV2, Add>("c", Add { n: 1 })
        .then_reply(json!({ "total": 6, "adds": 3 }))
        .then_events::<CounterV2>("c", [Counted::Added { n: 1 }]);
}

#[test]
fn changing_state_without_a_state_rev_bump_fails_loudly() {
    let memory = Memory::new(v1());
    memory.send(&counter("c"), &add("one", 2)).unwrap();
    memory.upgrade(
        Model::builder("Test")
            .aggregate::<CounterV2Unbumped>(|a| a.handles::<Add>())
            .build()
            .unwrap(),
    );
    let error = memory.send(&counter("c"), &add("two", 1)).unwrap_err();
    assert!(matches!(error, HostError::Kit(_)), "{error}");
    // Nothing was written: the stream still has one event.
    assert_eq!(memory.events(&StreamId::new("Counter", "c")).unwrap().len(), 1);
}

#[test]
fn a_view_rev_bump_refolds_each_key_from_its_inbox() {
    let memory = Memory::new(v1());
    memory.send(&counter("a"), &add("1", 2)).unwrap();
    memory.send(&counter("b"), &add("2", 5)).unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.read(&Address::view("Sum", "all")).unwrap().state, json!(7));

    memory.upgrade(v2());
    let snapshot = memory.read(&Address::view("Sum", "all")).unwrap();
    assert_eq!(snapshot.state, json!({ "total": 7, "adds": 2 }));
    assert_eq!(snapshot.version, 2);
}

#[test]
fn a_panic_in_decide_rolls_back_and_the_object_recovers() {
    let memory = Memory::new(v1());
    memory.send(&counter("c"), &add("1", 2)).unwrap();
    let explode = CommandRequest { command: "Explode".into(), payload: json!(null), ..add("2", 0) };
    let error = memory.send(&counter("c"), &explode).unwrap_err();
    assert_eq!(error, HostError::Panicked("boom".into()));

    let CommandResponse::Accepted { receipt } = memory.send(&counter("c"), &add("3", 4)).unwrap()
    else {
        panic!("expected the next command to be accepted");
    };
    assert_eq!((receipt.version, receipt.reply), (2, json!(6)));
}

#[test]
fn a_poison_delivery_is_dead_lettered_without_blocking_others() {
    let memory = Memory::new(v1());
    memory.send(&counter("c"), &add("1", 13)).unwrap();
    memory.send(&counter("c"), &add("2", 1)).unwrap();
    memory.settle().unwrap();

    let dead: Vec<_> = memory
        .journal()
        .into_iter()
        .filter_map(|entry| match entry {
            JournalEntry::DeadLettered { from, dead } => Some((from, dead)),
            _ => None,
        })
        .collect();
    assert_eq!(dead.len(), 1, "{dead:#?}");
    assert_eq!(dead[0].0, "Test.policy:Detonator/c");
    assert!(dead[0].1.error.contains("boom"), "{:?}", dead[0].1);
    assert_eq!(memory.pending().unwrap(), 0);
    assert_eq!(memory.read(&counter("c")).unwrap().state, json!(14));
}

#[test]
#[should_panic(expected = "dead-lettered")]
fn stories_fail_on_dead_letters() {
    Story::new(v1())
        .when::<CounterV1, Add>("c", Add { n: 13 })
        .then_events::<CounterV1>("c", [Counted::Added { n: 13 }]);
}

#[test]
fn faults_cause_retries_but_never_reorder_or_duplicate() {
    let run = |faults: Faults| {
        let memory = Memory::new(v1());
        memory.set_faults(faults);
        memory.set_limits(Limits { max_attempts: 1_000, ..Limits::default() }).unwrap();
        for round in 0..5 {
            for id in ["a", "b", "c"] {
                memory.send(&counter(id), &add(&format!("{id}-{round}"), 1)).unwrap();
            }
        }
        let settled = memory.settle().unwrap();
        (memory.read(&Address::view("Trail", "all")).unwrap().state, settled.alarms)
    };

    let (calm, calm_alarms) = run(Faults::default());
    let (stormy, stormy_alarms) =
        run(Faults { fail_delivery: 0.4, lose_ack: 0.4, seed: 7, ..Faults::default() });
    assert!(
        stormy_alarms > calm_alarms * 3,
        "faults should force retries: {calm_alarms} vs {stormy_alarms}"
    );

    let trail: Vec<(String, u64)> = serde_json::from_value(stormy.clone()).unwrap();
    assert_eq!(trail.len(), 15, "every event exactly once: {trail:?}");
    for id in ["a", "b", "c"] {
        let seqs: Vec<u64> = trail.iter().filter(|(s, _)| s == id).map(|(_, seq)| *seq).collect();
        assert_eq!(seqs, vec![1, 2, 3, 4, 5], "per-source order for {id}");
    }
    let calm: Vec<(String, u64)> = serde_json::from_value(calm).unwrap();
    assert_eq!(calm.len(), 15);
}

#[test]
fn the_same_seed_produces_the_same_journal() {
    let run = || {
        let memory = Memory::new(v1());
        memory.set_faults(Faults {
            fail_delivery: 0.3,
            lose_ack: 0.3,
            seed: 42,
            ..Faults::default()
        });
        memory.set_limits(Limits { max_attempts: 1_000, ..Limits::default() }).unwrap();
        for n in 0..4 {
            memory.send(&counter(&format!("c{n}")), &add(&n.to_string(), n)).unwrap();
        }
        let settled = memory.settle().unwrap();
        (memory.journal(), settled, memory.now())
    };
    assert_eq!(run(), run());
}

#[test]
fn reading_an_untouched_object_returns_its_initial_state() {
    let memory = Memory::new(v1());
    let snapshot = memory.read(&Address::view("Trail", "nobody")).unwrap();
    assert_eq!((snapshot.version, snapshot.state), (0, json!([])));
    assert_eq!(memory.read(&counter("nobody")).unwrap().state, json!(0));
    assert_eq!(memory.pending().unwrap(), 0);
}

#[test]
fn objects_outside_the_model_are_refused() {
    let memory = Memory::new(v1());
    let error = memory.send(&Address::aggregate("Nope", "x"), &add("1", 1)).unwrap_err();
    assert_eq!(error, HostError::UnknownObject("Test.agg:Nope/x".into()));
}

// ---------------------------------------------------------------------------------------------
// Objects written by an older gesta keep working.
// ---------------------------------------------------------------------------------------------

#[test]
fn schema_10_keeps_lane_backoff_and_stops_without_inventing_an_outage() {
    use gesta_host::{Object, SqlConn, SqlValue};
    use gesta_memory::SqliteConn;

    let db = SqliteConn::open_in_memory().unwrap();
    let model = std::sync::Arc::new(v1());
    let make = || Object::new(model.clone(), counter("c")).unwrap();
    make().handle(&db, &add("first", 1), 1_000).unwrap();
    for statement in [
        "ALTER TABLE gesta_lanes DROP COLUMN unavailable_since",
        "ALTER TABLE gesta_lanes DROP COLUMN outage_reported",
        "INSERT INTO gesta_lanes (lane, unavailable, stopped_id) VALUES ('sink:Feed', 4, 17)",
        "UPDATE gesta_meta SET schema = 10",
    ] {
        db.exec(statement, &[]).unwrap();
    }
    make().handle(&db, &add("second", 2), 2_000).unwrap();
    assert_eq!(
        db.query(
            "SELECT unavailable, stopped_id, unavailable_since, outage_reported FROM gesta_lanes",
            &[],
        )
        .unwrap(),
        [[SqlValue::int(4), SqlValue::int(17), SqlValue::Null, SqlValue::int(0)]]
    );
}

#[test]
fn an_object_at_schema_1_is_upgraded_in_place() {
    use gesta_host::{Object, SCHEMA_VERSION, SqlConn, SqlValue};
    use gesta_memory::SqliteConn;

    let model = std::sync::Arc::new(v1());
    let db = SqliteConn::open_in_memory().unwrap();
    let accepted = |response: CommandResponse| match response {
        CommandResponse::Accepted { receipt } => receipt,
        other => panic!("{other:?}"),
    };
    let object = Object::new(model.clone(), counter("c")).unwrap();
    let first = accepted(object.handle(&db, &add("one", 1), 1_000).unwrap().value);
    assert!(!first.token.is_empty(), "two views follow the counter");

    // Turn it into what schema 1 wrote: receipts had no token column, nothing had a causal
    // stamp (schema 3), the outbox had no lanes (schema 5), and there were no decisions (7) or
    // rewrites (8).
    for statement in [
        "ALTER TABLE gesta_meta DROP COLUMN floor",
        "ALTER TABLE gesta_meta DROP COLUMN rewrites",
        "ALTER TABLE gesta_meta DROP COLUMN attempts",
        "ALTER TABLE gesta_events DROP COLUMN decision",
        "DROP INDEX gesta_outbox_lane",
        "ALTER TABLE gesta_outbox DROP COLUMN lane",
        "CREATE INDEX gesta_outbox_target ON gesta_outbox (target, id)",
        "CREATE TABLE old_receipts AS SELECT command_id, fingerprint, version, events, reply, at FROM gesta_receipts",
        "DROP TABLE gesta_receipts",
        "ALTER TABLE old_receipts RENAME TO gesta_receipts",
        "ALTER TABLE gesta_meta DROP COLUMN hlc",
        "ALTER TABLE gesta_events DROP COLUMN hlc",
        "DROP TABLE IF EXISTS gesta_segments",
        "DROP TABLE IF EXISTS gesta_refold",
        "DROP TABLE gesta_routed",
        "UPDATE gesta_meta SET schema = 1",
    ] {
        db.exec(statement, &[]).unwrap();
    }

    // A fresh process: the object upgrades its tables before using them.
    let object = Object::new(model, counter("c")).unwrap();
    let again = accepted(object.handle(&db, &add("one", 1), 2_000).unwrap().value);
    assert!(again.duplicate && again.version == 1);
    assert_eq!(again.token, "", "receipts from before tokens have none");
    let second = accepted(object.handle(&db, &add("two", 2), 3_000).unwrap().value);
    assert_eq!(second.version, 2);
    assert!(!second.token.is_empty());
    let schema = db.query("SELECT schema FROM gesta_meta", &[]).unwrap();
    assert_eq!(schema[0][0], SqlValue::int(u64::from(SCHEMA_VERSION)));
    // v7: a counter of attempts, and the parts of a decision's receipt.
    let attempts = db.query("SELECT attempts FROM gesta_meta", &[]).unwrap();
    assert_eq!(attempts[0][0], SqlValue::int(0));
    let parts = db.query("SELECT parts FROM gesta_receipts WHERE command_id = 'two'", &[]);
    assert_eq!(parts.unwrap()[0][0], SqlValue::Text(String::new()));
    // v8: a floor and a count of rewrites, both 0.
    let meta = db.query("SELECT floor, rewrites FROM gesta_meta", &[]).unwrap();
    assert_eq!(meta[0], [SqlValue::int(0), SqlValue::int(0)]);
    // The tables of keys (v6), decisions (v7), rewrites (v8) and a rotation's fence (v10) wait
    // for their first write.
    let lazy = db
        .query(
            "SELECT name FROM sqlite_master WHERE name IN ('gesta_keys', 'gesta_decisions',
             'gesta_intents', 'gesta_rewrites', 'gesta_garbage', 'gesta_segments',
             'gesta_key_floor')",
            &[],
        )
        .unwrap();
    assert_eq!(lazy, Vec::<Vec<SqlValue>>::new());
    // Each staged row is in the lane to its target, none of them local.
    let lanes = object.lanes(&db).unwrap();
    assert!(lanes.iter().any(|(lane, _)| lane == "Test.view:Sum/all"), "{lanes:?}");
    assert!(lanes.iter().all(|(lane, _)| !lane.starts_with('~')), "{lanes:?}");

    // The event from before stamps reads as stamped at its wall-clock time; the new one follows.
    let events = object.events(&db, 0, 10).unwrap();
    assert_eq!(events[0].meta.hlc, 0);
    assert_eq!(events[0].meta.stamp(), gesta_core::hlc::from_millis(1_000));
    assert_eq!(events[1].meta.stamp(), gesta_core::hlc::from_millis(3_000));
    assert_eq!(second.hlc, events[1].meta.stamp());
}

// ---------------------------------------------------------------------------------------------
// Receipts are kept for the retention window, then pruned.
// ---------------------------------------------------------------------------------------------

#[test]
fn receipts_are_pruned_after_the_retention_window() {
    const DAY: u64 = 24 * 60 * 60 * 1_000;
    let memory = Memory::new(v1());
    let accepted = |response: CommandResponse| match response {
        CommandResponse::Accepted { receipt } => receipt,
        other => panic!("{other:?}"),
    };
    let first = accepted(memory.send(&counter("c"), &add("one", 1)).unwrap());
    memory.settle().unwrap();
    let start = memory.now();
    assert!(accepted(memory.send(&counter("c"), &add("one", 1)).unwrap()).duplicate);

    // Settling never jumps the clock to housekeeping: the receipt is still there tomorrow...
    memory.advance(DAY);
    memory.settle().unwrap();
    assert_eq!(memory.now(), start + DAY);
    assert!(accepted(memory.send(&counter("c"), &add("one", 1)).unwrap()).duplicate);

    // ...and gone after the (default, 30-day) retention: the command is decided again.
    memory.advance(30 * DAY);
    memory.settle().unwrap();
    let again = accepted(memory.send(&counter("c"), &add("one", 1)).unwrap());
    assert!(!again.duplicate);
    assert_eq!((first.version, again.version), (1, 2));
}

#[test]
fn receipts_outlive_every_redelivery() {
    let limits = Limits {
        receipt_retention: 1,
        max_attempts: 4,
        base_backoff: 1_000,
        max_backoff: 3_000,
        ..Limits::default()
    };
    // Retries after 1 s, 2 s and 3 s: a redelivery can come 6 s after the first attempt.
    assert_eq!(limits.retry_window(), 6_000);
    assert_eq!(limits.retention(), 6_000 + 60 * 60 * 1_000);
    let long = Limits { receipt_retention: 7 * 24 * 60 * 60 * 1_000, ..limits };
    assert_eq!(long.retention(), long.receipt_retention);
}

// ---------------------------------------------------------------------------------------------
// Causal stamps: an effect is stamped after its cause, however the objects' clocks disagree.
// ---------------------------------------------------------------------------------------------

/// On `Added { n }` at counter `c{i}` with `n > 0`, adds `n - 1` to counter `c{i+1}`.
struct Relay;

impl Policy for Relay {
    const NAME: &'static str = "Relay";
}

impl PolicyOf<CounterV1> for Relay {
    fn react(e: &Envelope<Counted>, effects: &mut Effects) {
        let Counted::Added { n } = e.event;
        let next = e.stream.id.strip_prefix('c').and_then(|i| i.parse::<u32>().ok());
        if let (true, Some(i)) = (n > 0, next) {
            effects.send::<CounterV1, Add>(&format!("c{}", i + 1), Add { n: n - 1 });
        }
    }
}

fn relay() -> Model {
    Model::builder("Test")
        .aggregate::<CounterV1>(|a| a.handles::<Add>())
        .policy::<Relay>(|p| p.of::<CounterV1>().sends::<CounterV1, Add>())
        .build()
        .unwrap()
}

#[test]
fn effects_are_stamped_after_their_causes_across_skewed_clocks() {
    use gesta_core::hlc;
    const MINUTE: i64 = 60_000;
    let memory = Memory::new(relay());
    // Each counter's clock is off by minutes, in both directions; so are the policy's.
    let skews = [10 * MINUTE, -10 * MINUTE, 2 * MINUTE, -15 * MINUTE, 0];
    for (i, skew) in skews.iter().enumerate() {
        memory.set_skew(&counter(&format!("c{i}")), *skew);
        memory.set_skew(&Address::policy("Relay", format!("c{i}")), -skew);
    }
    memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed: 7, ..Faults::default() });
    memory.set_limits(Limits { max_attempts: 1_000, ..Limits::default() }).unwrap();
    memory.send(&counter("c0"), &add("start", 4)).unwrap();
    memory.settle().unwrap();

    let stamps: Vec<u64> = (0..5)
        .map(|i| {
            let events = memory.events(&StreamId::new("Counter", format!("c{i}"))).unwrap();
            assert_eq!(events.len(), 1, "c{i}");
            events[0].meta.hlc
        })
        .collect();
    for (i, pair) in stamps.windows(2).enumerate() {
        assert!(
            pair[0] < pair[1],
            "c{} {} is not after its cause c{i} {}",
            i + 1,
            pair[1],
            pair[0]
        );
    }
    // Stamps stay near wall-clock time: no further ahead than the fastest clock in the chain.
    let fastest = memory.now() + 10 * MINUTE as u64;
    assert!(stamps.iter().all(|stamp| hlc::millis(*stamp) <= fastest), "{stamps:?}");
}

#[test]
fn a_client_passing_its_receipt_orders_its_next_command_after_it() {
    use gesta_core::hlc;
    let memory = Memory::new(v1());
    memory.set_skew(&counter("ahead"), 30_000);
    memory.set_skew(&counter("behind"), -20_000);
    let accepted = |response: CommandResponse| match response {
        CommandResponse::Accepted { receipt } => receipt,
        other => panic!("{other:?}"),
    };
    let first = accepted(memory.send(&counter("ahead"), &add("first", 1)).unwrap());
    assert_eq!(hlc::millis(first.hlc), memory.now() + 30_000);

    // 50 s ahead of the second counter's clock, which is within the drift allowed.
    let mut next = add("second", 1);
    next.meta.after = first.token;
    let second = accepted(memory.send(&counter("behind"), &next).unwrap());
    assert!(second.hlc > first.hlc);
    // Even a real stamp cannot be supplied outside its envelope.
    next.meta.hlc = first.hlc;
    assert_eq!(memory.send(&counter("behind"), &next), Err(HostError::InvalidToken));
    next.meta.after.clear();
    assert_eq!(memory.send(&counter("behind"), &next), Err(HostError::InvalidToken));

    // A genuine token from too far ahead cannot drag the clock forward either.
    memory.set_skew(&counter("fast"), 120_000);
    let fast = accepted(memory.send(&counter("fast"), &add("fast", 1)).unwrap());
    let mut late = add("late", 1);
    late.meta.after = fast.token;
    let error = memory.send(&counter("behind"), &late).unwrap_err();
    assert!(matches!(error, HostError::ClockDrift { .. }), "{error:?}");
    assert_eq!(memory.read(&counter("behind")).unwrap().version, 1, "nothing written");
}

#[test]
fn rotating_the_signer_reissues_old_receipts_without_trusting_the_resends_token() {
    use gesta_host::{Domain, Token, TokenKeys};
    use gesta_memory::MemoryError;

    let a = "A".repeat(43);
    let b = "B".repeat(42) + "A";
    let memory = Memory::new(v1()).with_token_keys(TokenKeys::new(&a, &[&b]).unwrap());
    let sum = Address::view("Sum", "all");
    let accepted = |response: CommandResponse| match response {
        CommandResponse::Accepted { receipt } => receipt,
        other => panic!("{other:?}"),
    };
    let first = accepted(memory.send(&counter("a"), &add("one", 1)).unwrap());
    let old = Token::decode(&first.token).unwrap();
    memory.set_token_keys(TokenKeys::new(&b, &[&a]).unwrap());
    let second = accepted(memory.send(&counter("b"), &add("two", 2)).unwrap());
    let current = Token::decode(&second.token).unwrap();
    let merged = pollster::block_on(memory.merge_tokens(&old, &current)).unwrap();

    memory.set_token_keys(TokenKeys::new(&b, &[]).unwrap());
    let pending = memory.pending().unwrap();
    assert!(matches!(
        memory.read_after(&sum, &old),
        Err(MemoryError::Host(HostError::InvalidToken))
    ));
    assert_eq!(memory.pending().unwrap(), pending);
    let mut resend = add("one", 1);
    resend.meta.after = second.token;
    let again = accepted(memory.send(&counter("a"), &resend).unwrap());
    assert!(again.duplicate);
    assert_ne!(again.token, first.token);
    let fresh = Token::decode(&again.token).unwrap();
    assert_eq!(fresh.marks_for(&sum), old.marks_for(&sum));
    assert_eq!(fresh.hlc(), first.hlc);
    assert!(memory.read_after(&sum, &fresh).unwrap().caught_up);
    let read = memory.read_after(&sum, &merged).unwrap();
    assert!(read.caught_up);
    assert_eq!(read.snapshot.state, json!(3));
    assert_eq!(memory.read(&counter("a")).unwrap().version, 1);
}

/// One key per event: a commit of many events reaches as many view keys.
struct PerSeq;

impl View for PerSeq {
    const NAME: &'static str = "PerSeq";
    type State = u64;

    fn initial(_: &str) -> u64 {
        0
    }
}

impl ViewOf<CounterV1> for PerSeq {
    fn keys(e: &Envelope<Counted>) -> Keys {
        Keys::one(e.seq.to_string())
    }

    fn evolve(applied: &mut u64, _: &Envelope<Counted>) {
        *applied += 1;
    }
}

#[test]
fn a_commit_reaching_more_view_keys_than_a_token_lists_gets_a_flagged_token() {
    use gesta_host::observe::Outcome;
    use gesta_host::{MAX_MARKS, Token};
    let model = Model::builder("Test")
        .aggregate::<CounterV1>(|a| a.handles::<Add>())
        .view::<PerSeq>(|v| v.of::<CounterV1>())
        .build()
        .unwrap();
    let memory = Memory::new(model).with_observations();
    memory.set_skew(&counter("behind"), -20_000);
    let stream = StreamId::new("Counter", "c");
    let meta = |id: &str| SendMeta { command_id: id.into(), ..SendMeta::default() };
    let events = |n: usize| vec![json!({ "type": "Added", "n": 1 }); n];
    let accepted = |response: CommandResponse| match response {
        CommandResponse::Accepted { receipt } => receipt,
        other => panic!("{other:?}"),
    };

    // A commit whose marks fit lists them.
    let fits = accepted(memory.record(&stream, &events(3), &meta("fits")).unwrap());
    assert!(!fits.token_overflowed);
    assert_eq!(Token::decode(&fits.token).unwrap().marks().count(), 3);

    // One reaching more keys than fit gets a token that still decodes: the stamp alone, flagged.
    let over = accepted(memory.record(&stream, &events(MAX_MARKS + 1), &meta("over")).unwrap());
    let token = Token::decode(&over.token).unwrap();
    assert!(over.token_overflowed && token.overflowed(), "{over:?}");
    assert_eq!((token.marks().count(), token.hlc()), (0, over.hlc));

    // A read after it answers at once, not caught up: it runs no delivery first.
    let pending = memory.pending().unwrap();
    let read = memory.read_after(&Address::view("PerSeq", "4"), &token).unwrap();
    assert!(!read.caught_up);
    assert_eq!(read.snapshot.version, 0);
    assert_eq!(memory.pending().unwrap(), pending, "nothing delivered");
    let observations = memory.take_observations();
    let operations: Vec<_> = observations
        .iter()
        .filter_map(|r| match r.fact {
            Fact::Operation { operation, outcome, .. } => Some((operation, outcome)),
            _ => None,
        })
        .collect();
    assert_eq!(
        operations,
        [
            (Operation::Record, Outcome::Accepted),
            (Operation::Record, Outcome::Accepted),
            (Operation::ReadAfter, Outcome::Overflow),
        ]
    );
    assert_eq!(
        observations
            .iter()
            .filter_map(|r| match r.fact {
                Fact::Commit { events, .. } => Some(events),
                _ => None,
            })
            .sum::<u64>(),
        MAX_MARKS as u64 + 4
    );
    // Nor once everything is delivered: it cannot confirm anything.
    memory.settle().unwrap();
    let read = memory.read_after(&Address::view("PerSeq", "4"), &token).unwrap();
    assert_eq!((read.caught_up, read.snapshot.version), (false, 1));

    // A resend returns the same token, flagged.
    let again = accepted(memory.record(&stream, &events(MAX_MARKS + 1), &meta("over")).unwrap());
    assert!(again.duplicate && again.token_overflowed);
    assert_eq!(again.token, over.token);

    // Its stamp still orders the next command after it, on a clock 20 s behind.
    let mut next = add("next", 1);
    next.meta.after = over.token;
    let next = accepted(memory.send(&counter("behind"), &next).unwrap());
    assert!(next.hlc > over.hlc);
}

// ---------------------------------------------------------------------------------------------
// Upcasters: history written by older code is read in the current shape, everywhere.
// ---------------------------------------------------------------------------------------------

mod wallet {
    use super::*;

    /// Revision 1 was `{amount}` in whole units, revision 2 `{cents}`, revision 3 added a memo.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, gesta_core::Event)]
    #[serde(tag = "type")]
    pub enum Moved {
        #[event(rev = 3, upcast = [moved_v1, moved_v2])]
        Moved { cents: u64, memo: String },
    }

    fn moved_v1(payload: Json) -> Result<Json, String> {
        let amount = payload["amount"].as_u64().ok_or("no amount")?;
        Ok(json!({ "type": "Moved", "cents": amount * 100 }))
    }

    fn moved_v2(mut payload: Json) -> Result<Json, String> {
        payload["memo"] = "(before memos)".into();
        Ok(payload)
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub struct Move {
        pub cents: u64,
        pub memo: String,
    }

    impl Command for Move {
        const NAME: &'static str = "Move";
        type Reply = ();
        type Rejection = ();
    }

    pub struct Wallet;

    impl Aggregate for Wallet {
        const NAME: &'static str = "Wallet";
        type State = u64;
        type Event = Moved;

        fn initial() -> u64 {
            0
        }

        fn evolve(cents: &mut u64, Moved::Moved { cents: moved, .. }: &Moved) {
            *cents += moved;
        }
    }

    impl Handles<Move> for Wallet {
        fn decide(_: &u64, m: &Move, _: &Cx<'_>) -> Result<Vec<Moved>, ()> {
            Ok(vec![Moved::Moved { cents: m.cents, memo: m.memo.clone() }])
        }

        fn reply(_: &u64, _: &[Moved]) {}
    }

    pub struct Memos;

    impl View for Memos {
        const NAME: &'static str = "Memos";
        type State = Vec<String>;

        fn initial(_: &str) -> Vec<String> {
            Vec::new()
        }
    }

    impl ViewOf<Wallet> for Memos {
        fn keys(_: &Envelope<Moved>) -> Keys {
            Keys::one("all")
        }

        fn evolve(memos: &mut Vec<String>, e: &Envelope<Moved>) {
            let Moved::Moved { memo, .. } = &e.event;
            memos.push(memo.clone());
        }
    }

    pub fn model() -> Model {
        Model::builder("Test")
            .aggregate::<Wallet>(|a| a.handles::<Move>())
            .view::<Memos>(|v| v.of::<Wallet>())
            .build()
            .unwrap()
    }

    /// [`model`], archiving its history.
    pub fn archived() -> Model {
        Model::builder("Test")
            .archive(ARCHIVE)
            .aggregate::<Wallet>(|a| a.handles::<Move>())
            .view::<Memos>(|v| v.of::<Wallet>())
            .build()
            .unwrap()
    }

    /// The wallet, now also counting its moves: a `STATE_REV` bump, refolded from history.
    pub struct WalletV2;

    impl Aggregate for WalletV2 {
        const NAME: &'static str = "Wallet";
        const STATE_REV: u32 = 2;
        type State = (u64, u64);
        type Event = Moved;

        fn initial() -> (u64, u64) {
            (0, 0)
        }

        fn evolve((cents, moves): &mut (u64, u64), Moved::Moved { cents: moved, .. }: &Moved) {
            *cents += moved;
            *moves += 1;
        }
    }

    impl Handles<Move> for WalletV2 {
        fn decide(_: &(u64, u64), m: &Move, _: &Cx<'_>) -> Result<Vec<Moved>, ()> {
            Ok(vec![Moved::Moved { cents: m.cents, memo: m.memo.clone() }])
        }

        fn reply(_: &(u64, u64), _: &[Moved]) {}
    }

    impl ViewOf<WalletV2> for Memos {
        fn keys(_: &Envelope<Moved>) -> Keys {
            Keys::one("all")
        }

        fn evolve(memos: &mut Vec<String>, e: &Envelope<Moved>) {
            <Memos as ViewOf<Wallet>>::evolve(memos, e);
        }
    }

    pub fn archived_v2() -> Model {
        Model::builder("Test")
            .archive(ARCHIVE)
            .aggregate::<WalletV2>(|a| a.handles::<Move>())
            .view::<Memos>(|v| v.of::<WalletV2>())
            .build()
            .unwrap()
    }
}

#[test]
fn history_stored_at_older_revisions_is_read_in_the_current_shape() {
    use wallet::{Memos, Move, Wallet};
    let memory = Memory::new(wallet::model());
    let stream = StreamId::new("Wallet", "w");
    let old = [
        ("Moved".to_string(), 1, json!({ "type": "Moved", "amount": 2 })),
        ("Moved".to_string(), 2, json!({ "type": "Moved", "cents": 50 })),
    ];
    let seed = SendMeta { command_id: "seed".into(), ..SendMeta::default() };
    memory.record_stored(&stream, &old, &seed).unwrap();
    let request = CommandRequest {
        command: "Move".into(),
        payload: json!(Move { cents: 7, memo: "now".into() }),
        meta: SendMeta { command_id: "now".into(), ..SendMeta::default() },
    };
    memory.send(&Address::aggregate(Wallet::NAME, "w"), &request).unwrap();
    memory.settle().unwrap();

    assert_eq!(memory.read(&Address::aggregate(Wallet::NAME, "w")).unwrap().state, json!(257));
    let memos = memory.read(&Address::view(Memos::NAME, "all")).unwrap().state;
    assert_eq!(memos, json!(["(before memos)", "(before memos)", "now"]));
    // Storage is never rewritten.
    let stored: Vec<(u32, Json)> =
        memory.events(&stream).unwrap().into_iter().map(|e| (e.rev, e.payload)).collect();
    assert_eq!(stored[0], (1, old[0].2.clone()));
    assert_eq!(stored[1], (2, old[1].2.clone()));
    assert_eq!(stored[2].0, 3);
    // Readers outside the kits upcast through the model.
    let kit = memory.model();
    let kit = kit.aggregate(Wallet::NAME).unwrap();
    let first = kit.upcast(memory.events(&stream).unwrap().remove(0)).unwrap();
    assert_eq!((first.rev, &first.payload["cents"]), (3, &json!(200)));
}

#[test]
fn events_with_no_path_to_the_current_revision_are_refused() {
    use wallet::Wallet;
    let memory = Memory::new(wallet::model());
    let stream = StreamId::new("Wallet", "w");
    let seed = |id: &str| SendMeta { command_id: id.into(), ..SendMeta::default() };
    // Stored by newer code than is running: refused, not misread.
    let newer = [("Moved".to_string(), 4, json!({ "type": "Moved", "cents": 1, "memo": "" }))];
    let error = memory.record_stored(&stream, &newer, &seed("newer")).unwrap_err();
    assert!(error.to_string().contains("stored by newer code"), "{error}");
    // An upcaster that fails says which step.
    let broken = [("Moved".to_string(), 1, json!({ "type": "Moved" }))];
    let error = memory.record_stored(&stream, &broken, &seed("broken")).unwrap_err();
    assert!(error.to_string().contains("cannot upcast Wallet event Moved from rev 1: no amount"));
    assert_eq!(memory.read(&Address::aggregate(Wallet::NAME, "w")).unwrap().version, 0);

    // A type whose kind is at rev 2 with no upcaster from rev 1 does not build into a model.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct Renamed;
    impl Event for Renamed {
        fn kind(&self) -> &'static str {
            "Renamed"
        }
        fn rev(&self) -> u32 {
            2
        }
        fn revisions() -> &'static [(&'static str, u32)] {
            &[("Renamed", 2)]
        }
    }
    struct Named;
    impl Aggregate for Named {
        const NAME: &'static str = "Named";
        type State = ();
        type Event = Renamed;
        fn initial() {}
        fn evolve((): &mut (), _: &Renamed) {}
    }
    impl Handles<Add> for Named {
        fn decide((): &(), _: &Add, _: &Cx<'_>) -> Result<Vec<Renamed>, String> {
            Ok(Vec::new())
        }
        fn reply((): &(), _: &[Renamed]) -> Json {
            Json::Null
        }
    }
    let errors = Model::builder("Test").aggregate::<Named>(|a| a.handles::<Add>()).build().err();
    assert_eq!(
        errors.unwrap()[0].to_string(),
        "aggregate Named's events: Renamed has no upcaster from rev 1, so events stored at rev 1 cannot be read"
    );
}

// ---------------------------------------------------------------------------------------------
// Storage watermarks: a full object refuses writes ("not yet"), and nothing dead-letters.
// ---------------------------------------------------------------------------------------------

#[test]
fn a_full_object_refuses_writes_until_it_has_room_and_nothing_dead_letters() {
    const PAGE: u64 = 4_096;
    let memory = Memory::new(v1());
    memory.send(&counter("c0"), &add("c0", 1)).unwrap();
    memory.settle().unwrap();
    let hot = Address::view("Trail", "all");
    let (empty_counter, empty_view) =
        (memory.storage(&counter("c0")).unwrap(), memory.storage(&hot).unwrap());
    // A budget the hot view key reaches long before any one counter does.
    let budget = empty_view + 4 * PAGE;
    let limits = Limits { storage_budget: budget, max_attempts: 3, ..Limits::default() };
    memory.set_limits(limits).unwrap();
    assert!(empty_counter + 2 * PAGE < budget, "{empty_counter} vs {budget}");

    for n in 1..=150u64 {
        memory.send(&counter(&format!("c{n}")), &add(&format!("c{n}"), 1)).unwrap();
    }
    // Ten minutes of retries every 30 s: far more than `max_attempts`, but deferrals are not
    // attempts.
    memory.settle_for(10 * 60 * 1_000).unwrap();
    let view = memory.storage(&hot).unwrap();
    assert!(view <= budget + PAGE, "a commit overshoots by one write at most: {view} vs {budget}");
    let applied = memory.read(&hot).unwrap().version;
    assert!(applied < 151, "the view filled up: {applied}");
    assert!(memory.pending().unwrap() > 0);
    let dead =
        memory.journal().iter().filter(|e| matches!(e, JournalEntry::DeadLettered { .. })).count();
    assert_eq!(dead, 0);

    // A full aggregate refuses commands with "not yet", answers resends, and still reads.
    let one = |id: &str| add(id, 1);
    let mut sent = 0;
    let refused = loop {
        sent += 1;
        match memory.send(&counter("c0"), &one(&format!("more-{sent}"))) {
            Ok(_) => assert!(sent < 1_000, "never filled"),
            Err(error) => break error,
        }
    };
    assert!(matches!(refused, HostError::StorageFull { .. }), "{refused:?}");
    assert_eq!((refused.retryable(), refused.defer()), (true, Some(30_000)));
    let resent = memory.send(&counter("c0"), &one("more-1")).unwrap();
    assert!(matches!(resent, CommandResponse::Accepted { receipt } if receipt.duplicate));
    assert_eq!(memory.read(&counter("c0")).unwrap().version, sent);

    // With room again (archiving would make it), everything is delivered, in order, once.
    memory.set_limits(Limits { storage_budget: u64::MAX, ..limits }).unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.pending().unwrap(), 0);
    let trail = memory.read(&hot).unwrap();
    assert_eq!(trail.version, 151 + sent - 1);
    let dead =
        memory.journal().iter().filter(|e| matches!(e, JournalEntry::DeadLettered { .. })).count();
    assert_eq!(dead, 0);
}

#[test]
fn oversized_messages_fail_their_commit_and_lanes_are_cut_by_bytes() {
    let memory = Memory::new(v1());
    // The instance's first commit lists it in the directory (a message that carries the merge
    // views it holds for); once that is delivered, a commit sends only the view's message.
    memory.send(&counter("c"), &add("first", 1)).unwrap();
    memory.settle().unwrap();
    // An event fits a row, but the message carrying it to a view does not: nothing is written.
    let tight = Limits { max_message_bytes: 200, ..Limits::default() };
    memory.set_limits(tight).unwrap();
    let error = memory.send(&counter("c"), &add("big", 1)).unwrap_err();
    assert!(
        matches!(&error, HostError::TooLarge { what, .. } if what.starts_with("a message to view:")),
        "{error:?}"
    );
    assert_eq!(memory.read(&counter("c")).unwrap().version, 1);

    // Lanes stop at `lane_bytes` (but always carry one message): one alarm per message here.
    memory.set_limits(Limits { lane_bytes: 1, ..Limits::default() }).unwrap();
    for n in 0..5 {
        memory.send(&counter("c"), &add(&format!("small-{n}"), 1)).unwrap();
    }
    let settled = memory.settle().unwrap();
    assert_eq!(memory.read(&Address::view("Trail", "all")).unwrap().version, 6);
    assert!(settled.alarms >= 5, "{settled:?}");
    memory.set_limits(Limits::default()).unwrap();
    for n in 5..10 {
        memory.send(&counter("c"), &add(&format!("small-{n}"), 1)).unwrap();
    }
    assert_eq!(memory.settle().unwrap().alarms, 1, "one alarm drains every lane");
}

const ALERTS: gesta_core::Binding<gesta_core::bindings::Queue<String>> =
    gesta_core::Binding::new("ALERTS");

/// On `Added { n }`, enqueues a message whose body is `n` bytes.
struct Alarm;

impl Policy for Alarm {
    const NAME: &'static str = "Alarm";
}

impl PolicyOf<CounterV1> for Alarm {
    fn react(e: &Envelope<Counted>, effects: &mut Effects) {
        let Counted::Added { n } = e.event;
        effects.enqueue(ALERTS, &"x".repeat(n as usize));
    }
}

#[test]
fn a_queue_message_over_the_queue_limit_fails_its_commit() {
    use gesta_host::MAX_QUEUE_MESSAGE_BYTES;
    let model = Model::builder("Test")
        .aggregate::<CounterV1>(|a| a.handles::<Add>())
        .policy::<Alarm>(|p| p.of::<CounterV1>().enqueues(ALERTS))
        .build()
        .unwrap();
    let memory = Memory::new(model);
    // The envelope around a body: ids of the same length each time (seq 1–3, "m1"–"m3").
    memory.send(&counter("c"), &add("m1", 1)).unwrap();
    memory.settle().unwrap();
    let queued = memory.queue("ALERTS");
    let envelope = serde_json::to_string(&queued[0]).unwrap().len() - 1;

    // Exactly at the limit is sent; a byte more is refused by the policy's commit, which the
    // aggregate dead-letters (not retryable): nothing reaches the queue, nothing is written.
    let most = (MAX_QUEUE_MESSAGE_BYTES - envelope) as u64;
    memory.send(&counter("c"), &add("m2", most)).unwrap();
    memory.send(&counter("c"), &add("m3", most + 1)).unwrap();
    memory.settle().unwrap();
    let bodies: Vec<usize> = memory
        .queue("ALERTS")
        .iter()
        .map(|message| message.body.as_str().map_or(0, str::len))
        .collect();
    assert_eq!(bodies, [1, most as usize]);
    let dead: Vec<_> = memory
        .journal()
        .into_iter()
        .filter_map(|entry| match entry {
            JournalEntry::DeadLettered { from, dead } => Some((from, dead.error)),
            _ => None,
        })
        .collect();
    assert_eq!(dead.len(), 1, "{dead:#?}");
    assert_eq!(dead[0].0, "Test.agg:Counter/c");
    assert!(dead[0].1.contains("a message to queue:ALERTS"), "{}", dead[0].1);
    assert!(dead[0].1.contains(&format!("{MAX_QUEUE_MESSAGE_BYTES}-byte limit")), "{}", dead[0].1);
    assert_eq!(memory.read(&Address::policy("Alarm", "c")).unwrap().version, 2, "m3 not applied");
    assert_eq!(memory.pending().unwrap(), 0);
}

// ---------------------------------------------------------------------------------------------
// The archive: old history leaves the object and is read back exactly.
// ---------------------------------------------------------------------------------------------

const ARCHIVE: gesta_core::Binding<gesta_core::bindings::BlobStore> =
    gesta_core::Binding::new("ARCHIVE");

fn archived() -> Model {
    Model::builder("Test")
        .archive(ARCHIVE)
        .aggregate::<CounterV1>(|a| a.handles::<Add>().handles::<Explode>())
        .view::<SumV1>(|v| v.of::<CounterV1>())
        .view::<Trail>(|v| v.of::<CounterV1>())
        .build()
        .unwrap()
}

/// The archive keys of every segment `memory`'s counter `c` and its two views have sealed.
fn sealed_keys(memory: &Memory) -> Vec<String> {
    let mut keys: Vec<String> =
        [counter("c"), Address::view("Trail", "all"), Address::view("Sum", "all")]
            .iter()
            .flat_map(|target| memory.segments(target).unwrap())
            .map(|segment| segment.key)
            .collect();
    keys.sort();
    keys
}

/// Small segments, five rows kept locally.
fn small_segments() -> Limits {
    Limits { archive_keep: 5, segment_rows: 10, max_attempts: 1_000, ..Limits::default() }
}

/// Every event committed to `stream`, from the journal.
fn committed(memory: &Memory, stream: &StreamId) -> Vec<gesta_core::StoredEvent> {
    memory
        .journal()
        .into_iter()
        .filter_map(|entry| match entry {
            JournalEntry::Committed { stream: s, events, .. } if s == *stream => Some(events),
            _ => None,
        })
        .flatten()
        .collect()
}

#[test]
fn old_history_is_archived_and_read_back_exactly() {
    let memory = Memory::new(archived());
    memory.set_limits(small_segments()).unwrap();
    for n in 1..=57 {
        memory.send(&counter("c"), &add(&n.to_string(), n)).unwrap();
    }
    memory.settle().unwrap();

    let stream = StreamId::new("Counter", "c");
    let segments = memory.segments(&counter("c")).unwrap();
    let ranges: Vec<(u64, u64)> = segments.iter().map(|s| (s.first, s.last)).collect();
    assert_eq!(ranges, [(1, 10), (11, 20), (21, 30), (31, 40), (41, 50)]);
    assert_eq!(memory.events(&stream).unwrap(), committed(&memory, &stream));
    // The view's inbox is archived the same way, and reads back as what it applied.
    let trail = Address::view("Trail", "all");
    assert_eq!(memory.segments(&trail).unwrap().len(), 5);
    let inbox: Vec<_> = memory.history(&trail).unwrap().into_iter().map(|e| e.event).collect();
    assert_eq!(inbox, committed(&memory, &stream));
    assert_eq!(memory.archive_keys(), sealed_keys(&memory));
    assert_eq!(memory.archive_keys().len(), 15, "the counter and both views");
    // Reads keep working, and state is untouched.
    assert_eq!(memory.read(&counter("c")).unwrap().state, json!(57 * 58 / 2));
}

#[test]
fn archiving_converges_through_lost_and_failed_writes() {
    let memory = Memory::new(archived());
    memory.set_limits(small_segments()).unwrap();
    let faults =
        ArchiveFaults { fail_put: 0.3, lose_put: 0.3, seed: 11, ..ArchiveFaults::default() };
    memory.set_archive_faults(faults);
    for n in 1..=57 {
        memory.send(&counter("c"), &add(&n.to_string(), n)).unwrap();
    }
    memory.settle().unwrap();
    let stream = StreamId::new("Counter", "c");
    assert_eq!(memory.segments(&counter("c")).unwrap().len(), 5);
    // A lost answer means the same segment is written again: same key, same bytes, no strays.
    assert!(memory.archive_writes() > 15, "{} writes", memory.archive_writes());
    assert_eq!(memory.archive_keys(), sealed_keys(&memory));
    memory.set_archive_faults(ArchiveFaults::default());
    assert_eq!(memory.events(&stream).unwrap(), committed(&memory, &stream));
}

#[test]
fn a_bad_read_of_the_archive_is_an_error_never_wrong_history() {
    let memory = Memory::new(archived());
    memory.set_limits(small_segments()).unwrap();
    for n in 1..=57 {
        memory.send(&counter("c"), &add(&n.to_string(), n)).unwrap();
    }
    memory.settle().unwrap();
    let stream = StreamId::new("Counter", "c");
    let expected = committed(&memory, &stream);
    memory.set_archive_faults(ArchiveFaults {
        fail_get: 0.2,
        corrupt_get: 0.2,
        seed: 3,
        ..ArchiveFaults::default()
    });
    let (mut good, mut refused) = (0, 0);
    for _ in 0..50 {
        match memory.events(&stream) {
            Ok(events) => {
                assert_eq!(events, expected);
                good += 1;
            }
            Err(HostError::Archive(_)) => refused += 1,
            Err(other) => panic!("{other:?}"),
        }
    }
    assert!(good > 0 && refused > 0, "{good} good, {refused} refused");
    // A segment lost from the archive is an error, not a gap.
    memory.set_archive_faults(ArchiveFaults::default());
    let lost = memory.segments(&counter("c")).unwrap()[2].key.clone();
    assert!(memory.archive_remove(&lost));
    let error = memory.events(&stream).unwrap_err();
    assert!(error.to_string().contains("missing from the archive"), "{error}");
}

// ---------------------------------------------------------------------------------------------
// Bounded refold: a `STATE_REV` (view `REV`) bump over a long or archived history.
// ---------------------------------------------------------------------------------------------

fn archived_v2() -> Model {
    Model::builder("Test")
        .archive(ARCHIVE)
        .aggregate::<CounterV2>(|a| a.handles::<Add>())
        .view::<SumV2>(|v| v.of::<CounterV2>())
        .build()
        .unwrap()
}

/// 57 adds (a total of 1,653) under [`small_segments`]: events and the views' inboxes 1–50
/// archived in five segments, 51–57 local.
fn archived_counter(limits: Limits) -> Memory {
    let memory = Memory::new(archived());
    memory.set_limits(limits).unwrap();
    for n in 1..=57 {
        memory.send(&counter("c"), &add(&n.to_string(), n)).unwrap();
    }
    memory.settle().unwrap();
    assert_eq!(memory.segments(&counter("c")).unwrap().len(), 5);
    assert_eq!(memory.segments(&Address::view("Sum", "all")).unwrap().len(), 5);
    memory
}

fn dead_letters(memory: &Memory) -> usize {
    memory.journal().iter().filter(|e| matches!(e, JournalEntry::DeadLettered { .. })).count()
}

#[test]
fn a_state_rev_bump_refolds_an_archived_history_in_bounded_steps() {
    use gesta_host::observe::Outcome;
    let memory =
        archived_counter(Limits { refold_pages: 2, ..small_segments() }).with_observations();
    memory.upgrade(archived_v2());

    // Too long a history to refold within a request: "not yet" until the background refold is
    // done, for commands and reads alike.
    let refused = memory.send(&counter("c"), &add("58", 58)).unwrap_err();
    assert!(matches!(refused, HostError::Refolding { through: 0, of: 57 }), "{refused:?}");
    assert_eq!(refused.defer(), Some(gesta_host::REFOLDING_RETRY));
    let first = memory.take_observations();
    assert!(first.iter().any(|r| r.fact == Fact::RefoldSchedule { outcome: Outcome::Succeeded }));
    assert!(first.iter().any(|r| matches!(
        r.fact,
        Fact::Operation { operation: Operation::Command, outcome: Outcome::Unavailable, .. }
    )));
    assert!(!first.iter().any(|r| matches!(r.fact, Fact::Commit { .. })));
    assert!(matches!(memory.read(&counter("c")), Err(HostError::Refolding { .. })));

    let settled = memory.settle().unwrap();
    // Five archived pages and the local tail, two pages an alarm, then the swap: four alarms.
    assert_eq!(settled.alarms, 4, "{settled:?}");
    let tally = json!({ "total": 1653, "adds": 57 });
    assert_eq!(memory.read(&counter("c")).unwrap().state, tally);

    memory.send(&counter("c"), &add("58", 58)).unwrap();
    memory.settle().unwrap();
    let tally = json!({ "total": 1711, "adds": 58 });
    assert_eq!(memory.read(&counter("c")).unwrap().state, tally);
    // The view refolded its archived inbox the same way (its delivery waited, without counting
    // attempts), then applied the new event. Its version is still one per event applied.
    let sum = memory.read(&Address::view("Sum", "all")).unwrap();
    assert_eq!((sum.state, sum.version), (tally, 58));
    assert_eq!(dead_letters(&memory), 0);
    let appended: Vec<_> = memory
        .take_observations()
        .iter()
        .filter_map(|r| match r.fact {
            Fact::Commit { events, .. } => Some(events),
            _ => None,
        })
        .collect();
    assert_eq!(appended, [1], "the refolds did not append events");
}

#[test]
fn a_refold_converges_through_archive_faults_and_restarts() {
    let memory = archived_counter(Limits { refold_pages: 1, ..small_segments() });
    memory.upgrade(archived_v2());
    memory.set_archive_faults(ArchiveFaults {
        fail_get: 0.3,
        corrupt_get: 0.3,
        seed: 5,
        ..ArchiveFaults::default()
    });
    let (mut alarms, mut backoffs) = (0, 0);
    while let Err(HostError::Refolding { through, .. }) = memory.read(&counter("c")) {
        memory.alarm(&counter("c")).unwrap();
        // A restart (a new isolate) between every step: progress lives in storage only.
        memory.upgrade(archived_v2());
        if matches!(memory.read(&counter("c")), Err(HostError::Refolding { through: now, .. }) if now == through)
        {
            // No progress: the step fetched a page, or backed off after a bad read.
            memory.advance(30_000);
            backoffs += 1;
        }
        alarms += 1;
        assert!(alarms < 500, "not converging");
    }
    assert!(backoffs > 0, "the faults never bit");
    assert_eq!(memory.read(&counter("c")).unwrap().state, json!({ "total": 1653, "adds": 57 }));
}

#[test]
fn a_refold_that_cannot_read_its_archive_waits_instead_of_skipping() {
    let memory = archived_counter(Limits { refold_pages: 64, ..small_segments() });
    memory.upgrade(archived_v2());
    let lost = memory.segments(&counter("c")).unwrap()[1].key.clone();
    assert!(memory.archive_remove(&lost));
    assert!(memory.read(&counter("c")).is_err());
    // The refold stops at the lost segment and keeps retrying, every 30 s, and never serves
    // a state that skipped it.
    for _ in 0..5 {
        memory.settle_for(30_000).unwrap();
        let error = memory.read(&counter("c")).unwrap_err();
        assert!(matches!(error, HostError::Refolding { through: 10, of: 57 }), "{error:?}");
    }
}

#[test]
fn upcasters_apply_to_archived_history_when_it_is_refolded() {
    use wallet::Move;
    let memory = Memory::new(wallet::archived());
    memory.set_limits(small_segments()).unwrap();
    let stream = StreamId::new("Wallet", "w");
    let wallet = Address::aggregate("Wallet", "w");
    // History written by two older versions of the code: 15 events at each revision.
    let old: Vec<(String, u32, Json)> = (0..30)
        .map(|i| match i % 2 {
            0 => ("Moved".to_string(), 1, json!({ "type": "Moved", "amount": 1 })),
            _ => ("Moved".to_string(), 2, json!({ "type": "Moved", "cents": 10 })),
        })
        .collect();
    let seed = SendMeta { command_id: "seed".into(), ..SendMeta::default() };
    memory.record_stored(&stream, &old, &seed).unwrap();
    for n in 0..5 {
        let request = CommandRequest {
            command: "Move".into(),
            payload: json!(Move { cents: 7, memo: "now".into() }),
            meta: SendMeta { command_id: format!("now-{n}"), ..SendMeta::default() },
        };
        memory.send(&wallet, &request).unwrap();
    }
    memory.settle().unwrap();
    assert_eq!(memory.segments(&wallet).unwrap().len(), 3);

    // The archive holds the rows as stored, older revisions included.
    let stored: Vec<(u32, Json)> =
        memory.events(&stream).unwrap().into_iter().map(|e| (e.rev, e.payload)).collect();
    assert_eq!(stored[..2], [(1, old[0].2.clone()), (2, old[1].2.clone())]);

    // A new state revision refolds the archived history: each old event upcast on the way.
    memory.upgrade(wallet::archived_v2());
    assert!(matches!(memory.read(&wallet), Err(HostError::Refolding { .. })));
    memory.settle().unwrap();
    let cents = 15 * 100 + 15 * 10 + 5 * 7;
    assert_eq!(memory.read(&wallet).unwrap().state, json!([cents, 35]));
    assert_eq!(dead_letters(&memory), 0);
}

/// The counter and its total, archiving, without [`Trail`] (whose state keeps every event).
fn counted() -> Model {
    Model::builder("Test")
        .archive(ARCHIVE)
        .aggregate::<CounterV1>(|a| a.handles::<Add>())
        .view::<SumV1>(|v| v.of::<CounterV1>())
        .build()
        .unwrap()
}

/// What a run of [`crash_script`] leaves: the counter's state and history, the total's state,
/// version and inbox, and every key in the archive.
type Outcome = (Json, Vec<StoredEvent>, (Json, u64), Vec<(u64, StoredEvent)>, Vec<String>);

use gesta_core::StoredEvent;

/// 27 adds archived (two segments each for the counter and its total, seven rows local), a
/// `STATE_REV` and view `REV` bump refolded through them, then one more add.
fn crash_script(memory: &Memory) -> Outcome {
    memory.set_limits(Limits { refold_pages: 2, ..small_segments() }).unwrap();
    for n in 1..=27 {
        memory.send(&counter("c"), &add(&n.to_string(), n)).unwrap();
    }
    memory.settle().unwrap();
    memory.upgrade(archived_v2());
    let sum = Address::view("Sum", "all");
    assert!(matches!(memory.read(&counter("c")), Err(HostError::Refolding { .. })));
    assert!(matches!(memory.read(&sum), Err(HostError::Refolding { .. })));
    memory.settle().unwrap();
    memory.send(&counter("c"), &add("28", 28)).unwrap();
    memory.settle().unwrap();
    let total = memory.read(&sum).unwrap();
    let inbox = memory.history(&sum).unwrap().into_iter().map(|e| (e.position, e.event)).collect();
    (
        memory.read(&counter("c")).unwrap().state,
        memory.events(&StreamId::new("Counter", "c")).unwrap(),
        (total.state, total.version),
        inbox,
        memory.archive_keys(),
    )
}

#[test]
fn a_crash_at_any_step_of_archiving_or_refolding_converges() {
    let reference = Memory::new(counted());
    let expected = crash_script(&reference);
    let tally = json!({ "total": 406, "adds": 28 });
    assert_eq!(expected.0, tally);
    assert_eq!(expected.2, (tally, 28));
    assert_eq!(expected.4.len(), 4, "{:?}", expected.4);
    let steps = reference.steps();
    let mut runs = 0;
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let memory = Memory::new(counted());
            memory.crash_at(step, crash);
            let outcome = crash_script(&memory);
            assert!(memory.steps() > step, "step {step} never ran");
            // Nothing lost, nothing written twice, no stray segment in the archive.
            assert_eq!(outcome, expected, "a crash {crash:?} step {step}");
            assert_eq!(dead_letters(&memory), 0, "a crash {crash:?} step {step}");
            runs += 1;
        }
    }
    assert!(steps > 40, "{steps} steps");
    println!("{runs} crashed runs over {steps} steps");
}

/// `events` appended to one counter, `batch` at a time, under a storage `budget` far below the
/// history's size: archiving keeps both the counter and its total (a hot view key) under it.
/// Then a `STATE_REV` and `REV` bump refolds both through the archive, in 40 pages each, four
/// pages an alarm.
fn long_stream(events: u64, batch: u64, budget: u64) {
    let memory = Memory::new(counted());
    let segment_rows = events / 40;
    let limits = Limits {
        storage_budget: budget,
        archive_keep: segment_rows / 5,
        segment_rows,
        refold_pages: 4,
        max_attempts: 1_000,
        ..Limits::default()
    };
    memory.set_limits(limits).unwrap();
    let stream = StreamId::new("Counter", "c");
    let sum = Address::view("Sum", "all");
    let mut largest = 0;
    for n in 0..events / batch {
        let appended: Vec<Json> = (0..batch).map(|_| json!({ "type": "Added", "n": 1 })).collect();
        let meta = SendMeta { command_id: format!("batch-{n}"), ..SendMeta::default() };
        memory.record(&stream, &appended, &meta).unwrap();
        memory.settle().unwrap();
        for target in [counter("c"), sum.clone()] {
            largest = largest.max(memory.storage(&target).unwrap());
        }
    }
    assert!(largest < budget, "{largest} bytes stored at most, of {budget}");
    assert_eq!(memory.read(&counter("c")).unwrap().state, json!(events));
    assert!(memory.segments(&counter("c")).unwrap().len() >= 39);
    assert!(memory.segments(&sum).unwrap().len() >= 39);
    let history = memory.events(&stream).unwrap();
    assert_eq!(history.len() as u64, events);
    assert_eq!(history, committed(&memory, &stream));

    memory.upgrade(archived_v2());
    assert!(matches!(memory.read(&counter("c")), Err(HostError::Refolding { .. })));
    assert!(matches!(memory.read(&sum), Err(HostError::Refolding { .. })));
    let settled = memory.settle().unwrap();
    assert!(settled.alarms >= 20, "{settled:?}");
    let tally = json!({ "total": events, "adds": events });
    assert_eq!(memory.read(&counter("c")).unwrap().state, tally);
    let total = memory.read(&sum).unwrap();
    assert_eq!((total.state, total.version), (tally, events));
    assert_eq!(dead_letters(&memory), 0);
}

#[test]
fn a_long_stream_stays_within_a_tiny_budget_and_refolds_in_bounded_steps() {
    long_stream(10_000, 500, 1_000_000);
}

/// About 25 MB of events, and as much again in the total's inbox, through objects allowed 3 MB.
/// Slow in a debug build: `cargo test --release -p gesta-memory -- --ignored`.
#[test]
#[ignore = "200k events: run with --release"]
fn a_200k_event_stream_stays_within_a_tiny_budget_and_refolds_in_bounded_steps() {
    long_stream(200_000, 1_000, 3_000_000);
}

#[test]
fn above_the_soft_mark_the_kept_tail_is_archived_too() {
    // A local tail far larger than the budget allows: pressure must archive into it, or the
    // object fills up and refuses every write for good.
    let memory = Memory::new(counted());
    let budget = 600_000;
    let limits = Limits {
        storage_budget: budget,
        archive_keep: 1_000_000,
        segment_rows: 2_000,
        max_attempts: 1_000,
        ..Limits::default()
    };
    memory.set_limits(limits).unwrap();
    let stream = StreamId::new("Counter", "c");
    let mut largest = 0;
    for n in 0..30 {
        let events: Vec<Json> = (0..1_000).map(|_| json!({ "type": "Added", "n": 1 })).collect();
        let meta = SendMeta { command_id: format!("batch-{n}"), ..SendMeta::default() };
        memory.record(&stream, &events, &meta).unwrap();
        memory.settle().unwrap();
        largest = largest.max(memory.storage(&counter("c")).unwrap());
    }
    assert!(largest < budget, "{largest} bytes stored at most, of {budget}");
    assert!(!memory.segments(&counter("c")).unwrap().is_empty());
    assert_eq!(memory.events(&stream).unwrap(), committed(&memory, &stream));
}

#[test]
fn a_commit_that_would_add_too_much_storage_is_refused_whole() {
    // Each event is small, but a commit of many of them (fanned out to both views) is not: the
    // budget's margin must cover the largest commit, so that is capped too.
    let memory = Memory::new(counted());
    memory.set_limits(Limits { max_commit_bytes: 200_000, ..Limits::default() }).unwrap();
    let stream = StreamId::new("Counter", "c");
    let seed = |id: &str| SendMeta { command_id: id.into(), ..SendMeta::default() };
    let events = |n: usize| -> Vec<Json> { vec![json!({ "type": "Added", "n": 1 }); n] };
    memory.record(&stream, &events(100), &seed("small")).unwrap();
    let error = memory.record(&stream, &events(5_000), &seed("large")).unwrap_err();
    assert!(
        matches!(&error, HostError::TooLarge { what, .. } if what.ends_with("commit")),
        "{error:?}"
    );
    assert_eq!(memory.read(&counter("c")).unwrap().version, 100, "nothing written");
}

// ---------------------------------------------------------------------------------------------
// Object names: at most 1,024 bytes, refused before anything is written, on every platform.
// ---------------------------------------------------------------------------------------------

mod names {
    use super::*;
    pub use gesta_core::{MAX_OBJECT_NAME_LEN as MAX, ObjectKind};

    /// Names a view key, a policy key and a hub to forward to, so a test picks which is long.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, gesta_core::Event)]
    #[serde(tag = "type")]
    pub enum Routed {
        Routed { view: String, policy: String, to: Option<String> },
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub struct Route {
        pub view: String,
        pub policy: String,
        pub to: Option<String>,
    }

    impl Command for Route {
        const NAME: &'static str = "Route";
        type Reply = ();
        type Rejection = ();
    }

    pub struct Hub;

    impl Aggregate for Hub {
        const NAME: &'static str = "Hub";
        type State = u64;
        type Event = Routed;

        fn initial() -> u64 {
            0
        }

        fn evolve(routed: &mut u64, _: &Routed) {
            *routed += 1;
        }
    }

    impl Handles<Route> for Hub {
        fn decide(_: &u64, r: &Route, _: &Cx<'_>) -> Result<Vec<Routed>, ()> {
            let Route { view, policy, to } = r;
            Ok(vec![Routed::Routed { view: view.clone(), policy: policy.clone(), to: to.clone() }])
        }

        fn reply(_: &u64, _: &[Routed]) {}
    }

    pub struct Seen;

    impl View for Seen {
        const NAME: &'static str = "Seen";
        type State = u64;

        fn initial(_: &str) -> u64 {
            0
        }
    }

    impl ViewOf<Hub> for Seen {
        fn keys(e: &Envelope<Routed>) -> Keys {
            let Routed::Routed { view, .. } = &e.event;
            Keys::one(view)
        }

        fn evolve(seen: &mut u64, _: &Envelope<Routed>) {
            *seen += 1;
        }
    }

    /// Routes to the hub the event names, once (the forwarded route names none).
    pub struct Forward;

    impl Policy for Forward {
        const NAME: &'static str = "Forward";
    }

    impl PolicyOf<Hub> for Forward {
        fn keys(e: &Envelope<Routed>) -> Keys {
            let Routed::Routed { policy, .. } = &e.event;
            Keys::one(policy)
        }

        fn react(e: &Envelope<Routed>, effects: &mut Effects) {
            if let Routed::Routed { to: Some(to), .. } = &e.event {
                let route = Route { view: "v".into(), policy: "p".into(), to: None };
                effects.send::<Hub, Route>(to, route);
            }
        }
    }

    pub fn model() -> Model {
        Model::builder("Test")
            .aggregate::<Hub>(|a| a.handles::<Route>())
            .view::<Seen>(|v| v.of::<Hub>())
            .policy::<Forward>(|p| p.of::<Hub>().sends::<Hub, Route>())
            .build()
            .unwrap()
    }

    /// A key that makes the object name of `{kind}:{name}/{key}` in [`model`] `bytes` long.
    pub fn key(kind: ObjectKind, name: &str, bytes: usize) -> String {
        "k".repeat(bytes - Address::new(kind, name, "").object_name_len("Test"))
    }

    pub fn route(command_id: &str, view: &str, policy: &str, to: Option<String>) -> CommandRequest {
        let route = Route { view: view.into(), policy: policy.into(), to };
        CommandRequest {
            command: "Route".into(),
            payload: serde_json::to_value(route).unwrap(),
            meta: SendMeta { command_id: command_id.into(), ..SendMeta::default() },
        }
    }

    /// A view key and a policy key: `long` for `kind`, short for the other.
    pub fn keys(kind: ObjectKind, long: &str) -> (&str, &str) {
        if kind == ObjectKind::View { (long, "p") } else { ("v", long) }
    }

    pub fn routed(view: &str, policy: &str) -> Json {
        json!({ "type": "Routed", "view": view, "policy": policy, "to": null })
    }

    pub fn dead_letters(memory: &Memory) -> Vec<gesta_host::DeadLetter> {
        memory
            .journal()
            .into_iter()
            .filter_map(|entry| match entry {
                JournalEntry::DeadLettered { dead, .. } => Some(dead),
                _ => None,
            })
            .collect()
    }
}

#[test]
fn an_object_whose_name_is_over_1024_bytes_is_refused_on_every_call() {
    use names::{MAX, ObjectKind};
    let memory = Memory::new(names::model());
    let hub = |bytes| Address::aggregate("Hub", names::key(ObjectKind::Aggregate, "Hub", bytes));
    let seed = SendMeta { command_id: "seed".into(), ..SendMeta::default() };

    // At the limit: commands, records and reads work.
    let fits = hub(MAX);
    assert_eq!(fits.object_name_len("Test"), MAX);
    let accepted = memory.send(&fits, &names::route("r", "v", "p", None)).unwrap();
    assert!(matches!(accepted, CommandResponse::Accepted { .. }), "{accepted:?}");
    memory.record(&fits.stream().unwrap(), &[names::routed("v", "p")], &seed).unwrap();
    assert_eq!(memory.read(&fits).unwrap().version, 2);

    // One byte over: refused with 400 before the object is touched, however it is reached.
    let over = hub(MAX + 1);
    let refused = |error: HostError| {
        assert!(
            matches!(&error, HostError::ObjectNameTooLong(e) if e.bytes == MAX + 1),
            "{error:?}"
        );
        assert_eq!(error.status(), 400);
        assert!(error.to_string().ends_with("is 1025 bytes, over the 1024-byte limit"), "{error}");
    };
    refused(memory.send(&over, &names::route("r", "v", "p", None)).unwrap_err());
    refused(memory.record(&over.stream().unwrap(), &[names::routed("v", "p")], &seed).unwrap_err());
    refused(memory.read(&over).unwrap_err());
    for (kind, name) in [(ObjectKind::View, "Seen"), (ObjectKind::Policy, "Forward")] {
        let key = names::key(kind, name, MAX + 1);
        refused(memory.read(&Address::new(kind, name, key)).unwrap_err());
    }
    memory.settle().unwrap();
    assert!(names::dead_letters(&memory).is_empty());
}

#[test]
fn a_commit_routing_to_a_key_whose_name_is_too_long_writes_nothing() {
    use names::{MAX, ObjectKind};
    for (kind, name) in [(ObjectKind::View, "Seen"), (ObjectKind::Policy, "Forward")] {
        let memory = Memory::new(names::model());
        let hub = Address::aggregate("Hub", "h");
        let key = |bytes| names::key(kind, name, bytes);
        let route = |id: &str, long: &str| {
            let (view, policy) = names::keys(kind, long);
            names::route(id, view, policy, None)
        };

        // At the limit: committed and delivered.
        let fits = key(MAX);
        memory.send(&hub, &route("fits", &fits)).unwrap();
        memory.settle().unwrap();
        assert_eq!(memory.read(&Address::new(kind, name, fits)).unwrap().version, 1);

        // One byte over: the commit is refused with 413, and nothing is written.
        let over = key(MAX + 1);
        let error = memory.send(&hub, &route("over", &over)).unwrap_err();
        let shown = format!("the object name of {kind}:{name}/{}…", "k".repeat(40));
        assert!(
            matches!(&error, HostError::TooLarge { what, bytes, limit }
                if *what == shown && *bytes == MAX + 1 && *limit == MAX),
            "{error:?}"
        );
        assert_eq!(error.status(), 413);
        assert_eq!(memory.read(&hub).unwrap().version, 1, "nothing written");
        assert_eq!(memory.pending().unwrap(), 0, "no outbox row");
        // No receipt was kept: the same command is decided again, and refused again.
        let again = memory.send(&hub, &route("over", &over)).unwrap_err();
        assert_eq!(again, error);
        // Recorded events route to views the same way (records never reach policies).
        if kind == ObjectKind::View {
            let seed = SendMeta { command_id: "seed".into(), ..SendMeta::default() };
            let recorded =
                memory.record(&hub.stream().unwrap(), &[names::routed(&over, "p")], &seed);
            assert_eq!(recorded.unwrap_err(), error);
            assert_eq!(memory.read(&hub).unwrap().version, 1, "nothing written");
        }
        memory.settle().unwrap();
        assert!(names::dead_letters(&memory).is_empty());
    }
}

#[test]
fn a_policy_command_to_an_id_whose_name_is_too_long_fails_its_commit() {
    use names::{MAX, ObjectKind};
    let memory = Memory::new(names::model());
    let hub = Address::aggregate("Hub", "h");
    let forward = Address::policy("Forward", "p");
    let id = |bytes| names::key(ObjectKind::Aggregate, "Hub", bytes);

    // At the limit: the policy's command is delivered.
    memory.send(&hub, &names::route("fits", "v", "p", Some(id(MAX)))).unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.read(&Address::aggregate("Hub", id(MAX))).unwrap().version, 1);
    let applied = memory.read(&forward).unwrap().version;

    // One byte over: the hub commits (its own keys are short), but the policy's commit that
    // would send the command fails whole. It is not retryable, so the hub dead-letters the event
    // at once, and the policy carries on with later events.
    memory.send(&hub, &names::route("over", "v", "p", Some(id(MAX + 1)))).unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.read(&forward).unwrap().version, applied, "nothing written");
    let dead = names::dead_letters(&memory);
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert_eq!(dead[0].target, "Test.policy:Forward/p");
    assert_eq!(dead[0].attempts, 1);
    let expected = format!(
        "the object name of agg:Hub/{}… is 1025 bytes, over the 1024-byte limit",
        "k".repeat(40)
    );
    assert_eq!(dead[0].error, expected);
    assert_eq!(memory.pending().unwrap(), 0);

    memory.send(&hub, &names::route("after", "v", "p", None)).unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.read(&forward).unwrap().version, applied + 1);
}
