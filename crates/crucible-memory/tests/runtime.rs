//! The in-memory runtime: refolds after upgrades, panics, dead letters, ordering under faults.

use crucible_core::{
    Address, Aggregate, Command, Context, Cx, Effects, Envelope, Event, Handles, Json, Keys, Model,
    Policy, PolicyOf, SendMeta, StreamId, View, ViewOf,
};
use crucible_host::{CommandRequest, CommandResponse, HostError};
use crucible_memory::{Faults, JournalEntry, Limits, Memory, Story};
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
            context: Context::new(),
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
    let (stormy, stormy_alarms) = run(Faults { fail_delivery: 0.4, lose_ack: 0.4, seed: 7 });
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
        memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed: 42 });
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
// Objects written by an older crucible keep working.
// ---------------------------------------------------------------------------------------------

#[test]
fn an_object_at_schema_1_is_upgraded_in_place() {
    use crucible_host::{Object, SCHEMA_VERSION, SqlConn, SqlValue};
    use crucible_memory::SqliteConn;

    let model = std::sync::Arc::new(v1());
    let db = SqliteConn::open_in_memory().unwrap();
    let accepted = |response: CommandResponse| match response {
        CommandResponse::Accepted { receipt } => receipt,
        other => panic!("{other:?}"),
    };
    let object = Object::new(model.clone(), counter("c")).unwrap();
    let first = accepted(object.handle(&db, &add("one", 1), 1_000).unwrap().value);
    assert!(!first.token.is_empty(), "two views follow the counter");

    // Turn it into what schema 1 wrote: receipts had no token column.
    for statement in [
        "CREATE TABLE old_receipts AS SELECT command_id, fingerprint, version, events, reply, at FROM crucible_receipts",
        "DROP TABLE crucible_receipts",
        "ALTER TABLE old_receipts RENAME TO crucible_receipts",
        "UPDATE crucible_meta SET schema = 1",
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
    let schema = db.query("SELECT schema FROM crucible_meta", &[]).unwrap();
    assert_eq!(schema[0][0], SqlValue::int(u64::from(SCHEMA_VERSION)));
    assert_eq!(SCHEMA_VERSION, 2);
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
