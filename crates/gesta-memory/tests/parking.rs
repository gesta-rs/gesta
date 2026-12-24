//! Causal parking: a view key applies an effect after its causes in other streams, whatever
//! order their deliveries arrive in. A cause dead-lettered on its way dead-letters what waits on
//! it. The happens-before oracle, recorded from the transactions themselves, checks every
//! schedule the explorer runs.

use gesta_core::{
    Address, Aggregate, Binding, Command, Control, Cx, Effects, Envelope, Event, Handles, Keys,
    MAX_MARKS, Mark, Message, Migration, Model, Policy, PolicyOf, Projection, ProjectionOf,
    SendMeta, Sql, Steps, StoredEvent, StreamId, View, ViewOf, bindings::D1, directory::Shape,
    saga,
};
use gesta_host::{CommandRequest, CommandResponse, HostError, Limits, Note, Token};
use gesta_memory::{Bounds, Explorer, JournalEntry, Memory};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------------------------
// Cells, a tag passed along a path of them, and the tag's log.
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum CellEvent {
    Wrote { tag: String, path: Vec<String> },
}

impl Event for CellEvent {
    fn kind(&self) -> &'static str {
        "Wrote"
    }
}

/// Write `tag` here; `path` is where it goes next.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Put {
    tag: String,
    path: Vec<String>,
}

impl Command for Put {
    const NAME: &'static str = "Put";
    type Reply = u64;
    type Rejection = String;
}

struct Cell;

impl Aggregate for Cell {
    const NAME: &'static str = "Cell";
    type State = u64;
    type Event = CellEvent;

    fn initial() -> u64 {
        0
    }

    fn evolve(writes: &mut u64, _: &CellEvent) {
        *writes += 1;
    }
}

impl Handles<Put> for Cell {
    fn decide(_: &u64, put: &Put, _: &Cx<'_>) -> Result<Vec<CellEvent>, String> {
        Ok(vec![CellEvent::Wrote { tag: put.tag.clone(), path: put.path.clone() }])
    }

    fn reply(writes: &u64, _: &[CellEvent]) -> u64 {
        *writes
    }
}

/// The cells a tag was written at, in the order the key applied them. The cell `poison` cannot
/// be applied: its delivery fails until it is dead-lettered.
struct Log;

impl View for Log {
    const NAME: &'static str = "Log";
    type State = Vec<String>;

    fn initial(_: &str) -> Vec<String> {
        Vec::new()
    }
}

impl ViewOf<Cell> for Log {
    fn keys(e: &Envelope<CellEvent>) -> Keys {
        let CellEvent::Wrote { tag, .. } = &e.event;
        Keys::one(tag)
    }

    fn evolve(log: &mut Vec<String>, e: &Envelope<CellEvent>) {
        assert!(e.stream.id != "poison", "poisoned");
        log.push(e.stream.id.clone());
    }
}

/// Passes a tag on: a write with a path puts the tag at the path's first cell.
struct Relay;

impl Policy for Relay {
    const NAME: &'static str = "Relay";
}

impl PolicyOf<Cell> for Relay {
    fn react(e: &Envelope<CellEvent>, effects: &mut Effects) {
        let CellEvent::Wrote { tag, path } = &e.event;
        if let Some((next, rest)) = path.split_first() {
            effects.send::<Cell, Put>(next, Put { tag: tag.clone(), path: rest.to_vec() });
        }
    }
}

/// Carries a tag along its path itself: each cell's reply sends the next put.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Route {
    tag: String,
    rest: Vec<String>,
}

impl Route {
    fn next(&mut self, steps: &mut Steps) {
        if self.rest.is_empty() {
            steps.finish();
            return;
        }
        let next = self.rest.remove(0);
        steps.send::<Cell, Put>(&next, Put { tag: self.tag.clone(), path: Vec::new() });
    }
}

struct Courier;

#[saga(state = Route)]
impl Courier {
    #[keys(Cell)]
    fn key(e: &Envelope<CellEvent>) -> Keys {
        let CellEvent::Wrote { tag, .. } = &e.event;
        Keys::one(tag)
    }

    #[start(Cell)]
    fn start(e: &Envelope<CellEvent>, steps: &mut Steps) -> Option<Route> {
        let CellEvent::Wrote { tag, path } = &e.event;
        if path.is_empty() {
            return None;
        }
        let mut route = Route { tag: tag.clone(), rest: path.clone() };
        route.next(steps);
        Some(route)
    }

    #[reply(Cell)]
    fn put(route: &mut Route, _: &Put, _: &u64, steps: &mut Steps) {
        route.next(steps);
    }

    #[rejected(Cell)]
    fn refused(_: &mut Route, _: &Put, _: &String, steps: &mut Steps) {
        steps.finish();
    }
}

const DB: Binding<D1> = Binding::new("DB");

const MIGRATIONS: &[Migration] = &[Migration {
    name: "0001_tagged.sql",
    sql: "CREATE TABLE tagged (tag TEXT NOT NULL, cell TEXT NOT NULL, pos INTEGER NOT NULL,
          PRIMARY KEY (tag, cell));",
}];

/// The log in D1: each write's position, in the order the database applied them.
struct Tagged;

impl Projection for Tagged {
    const NAME: &'static str = "Tagged";
    type Database = D1;
    const DATABASE: Binding<D1> = DB;
}

impl ProjectionOf<Cell> for Tagged {
    fn project(e: &Envelope<CellEvent>, sql: &mut Sql) {
        let CellEvent::Wrote { tag, .. } = &e.event;
        sql.exec(
            "INSERT INTO tagged (tag, cell, pos) SELECT ?1, ?2, COUNT(*) FROM tagged WHERE tag = ?1",
            [tag.as_str().into(), e.stream.id.as_str().into()],
        );
    }
}

/// The cells (no log): the build before the log was added.
fn bare() -> Model {
    Model::builder("Test")
        .aggregate::<Cell>(|a| a.handles::<Put>())
        .policy::<Relay>(|p| p.of::<Cell>().sends::<Cell, Put>())
        .build()
        .unwrap()
}

fn projected() -> Model {
    Model::builder("Test")
        .aggregate::<Cell>(|a| a.handles::<Put>())
        .policy::<Relay>(|p| p.of::<Cell>().sends::<Cell, Put>())
        .projection::<Tagged>(|p| p.of::<Cell>())
        .build()
        .unwrap()
}

fn logged() -> Model {
    Model::builder("Test")
        .aggregate::<Cell>(|a| a.handles::<Put>())
        .view::<Log>(|v| v.of::<Cell>())
        .build()
        .unwrap()
}

fn relayed() -> Model {
    Model::builder("Test")
        .aggregate::<Cell>(|a| a.handles::<Put>())
        .view::<Log>(|v| v.of::<Cell>())
        .policy::<Relay>(|p| p.of::<Cell>().sends::<Cell, Put>())
        .build()
        .unwrap()
}

fn couriered() -> Model {
    Model::builder("Test")
        .aggregate::<Cell>(|a| a.handles::<Put>())
        .view::<Log>(|v| v.of::<Cell>())
        .saga::<Courier>(Courier::wire)
        .build()
        .unwrap()
}

fn couriered_unordered() -> Model {
    Model::builder("Test")
        .aggregate::<Cell>(|a| a.handles::<Put>())
        .saga::<Courier>(Courier::wire)
        .view::<Log>(|v| v.of::<Cell>().unordered())
        .projection::<Tagged>(|p| p.of::<Cell>().unordered())
        .build()
        .unwrap()
}

fn couriered_to_the_database() -> Model {
    Model::builder("Test")
        .aggregate::<Cell>(|a| a.handles::<Put>())
        .saga::<Courier>(Courier::wire)
        .projection::<Tagged>(|p| p.of::<Cell>())
        .build()
        .unwrap()
}

/// One directory node: a merge view's first run walks it, and these tests are not about it.
fn root_only() -> Limits {
    Limits { directory: Shape { depth: 0, leaf: 256 }, ..Limits::default() }
}

fn cell(id: &str) -> Address {
    Address::aggregate("Cell", id)
}

fn stream(id: &str) -> StreamId {
    StreamId::new("Cell", id)
}

fn log(tag: &str) -> Address {
    Address::view("Log", tag)
}

fn put(command_id: &str, tag: &str, path: &[&str]) -> CommandRequest {
    let put = Put { tag: tag.into(), path: path.iter().map(|cell| cell.to_string()).collect() };
    CommandRequest {
        command: Put::NAME.into(),
        payload: serde_json::to_value(put).unwrap(),
        meta: SendMeta {
            command_id: command_id.into(),
            correlation_id: command_id.into(),
            ..SendMeta::default()
        },
    }
}

fn log_of(memory: &Memory, tag: &str) -> Vec<String> {
    serde_json::from_value(memory.read(&log(tag)).unwrap().state).unwrap()
}

fn event(memory: &Memory, id: &str, seq: u64) -> StoredEvent {
    memory.events(&stream(id)).unwrap().into_iter().find(|e| e.seq == seq).unwrap()
}

/// `event` of cell `id`, with `marks`.
fn delivery(memory: &Memory, id: &str, seq: u64, marks: Vec<Mark>) -> Message {
    Message::Event { source: stream(id), event: event(memory, id, seq), marks, group: None }
}

/// Log `tag` must have applied event `seq` of cell `id`.
fn after(memory: &Memory, tag: &str, id: &str, seq: u64) -> Mark {
    Mark {
        target: Mark::view_target("Log", tag),
        source: stream(id),
        seq,
        hlc: event(memory, id, seq).meta.stamp(),
    }
}

// ---------------------------------------------------------------------------------------------
// One view key, handed deliveries in an order no schedule chose.
// ---------------------------------------------------------------------------------------------

#[test]
fn a_view_key_parks_an_effect_until_its_cause_is_applied() {
    let memory = Memory::new(logged());
    memory.send(&cell("a"), &put("p1", "t", &[])).unwrap();
    memory.send(&cell("b"), &put("p2", "t", &[])).unwrap();

    let effect = delivery(&memory, "b", 1, vec![after(&memory, "t", "a", 1)]);
    assert_eq!(memory.deliver(&log("t"), &effect).unwrap(), Note::Parked);
    assert_eq!(memory.read(&log("t")).unwrap().version, 0, "a parked event is not applied");
    assert_eq!(memory.deliver(&log("t"), &effect).unwrap(), Note::Duplicate, "parked once");

    let cause = delivery(&memory, "a", 1, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &cause).unwrap(), Note::Applied);
    assert_eq!(log_of(&memory, "t"), ["a", "b"], "the cause, then what it released");

    // The lanes deliver both again: duplicates.
    memory.settle().unwrap();
    assert_eq!(log_of(&memory, "t"), ["a", "b"]);
    assert_eq!(memory.inbox_violations().unwrap(), Vec::<String>::new());
}

#[test]
fn a_parked_event_holds_back_the_later_events_of_its_source() {
    let memory = Memory::new(logged());
    memory.send(&cell("a"), &put("p1", "t", &[])).unwrap();
    memory.send(&cell("b"), &put("p2", "t", &[])).unwrap();
    memory.send(&cell("b"), &put("p3", "t", &[])).unwrap();

    let first = delivery(&memory, "b", 1, vec![after(&memory, "t", "a", 1)]);
    assert_eq!(memory.deliver(&log("t"), &first).unwrap(), Note::Parked);
    // No cause of its own, but behind b's first.
    let second = delivery(&memory, "b", 2, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &second).unwrap(), Note::Parked);

    let cause = delivery(&memory, "a", 1, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &cause).unwrap(), Note::Applied);
    let applied: Vec<(String, u64)> = memory
        .history(&log("t"))
        .unwrap()
        .into_iter()
        .map(|entry| (entry.source.id, entry.event.seq))
        .collect();
    assert_eq!(applied, [("a".into(), 1), ("b".into(), 1), ("b".into(), 2)]);
    assert_eq!(memory.deliver(&log("t"), &second).unwrap(), Note::Duplicate);
}

#[test]
fn a_cause_skipped_on_its_way_dead_letters_what_waits_on_it() {
    let memory = Memory::new(logged());
    memory.send(&cell("a"), &put("p1", "t", &[])).unwrap();
    for n in 2..=4 {
        memory.send(&cell("b"), &put(&format!("p{n}"), "t", &[])).unwrap();
    }
    let waiter = delivery(&memory, "b", 1, vec![after(&memory, "t", "a", 1)]);
    assert_eq!(memory.deliver(&log("t"), &waiter).unwrap(), Note::Parked);

    let skipped =
        Message::Skipped { source: stream("a"), seq: 1, error: "refused".into(), projection: None };
    assert_eq!(memory.deliver(&log("t"), &skipped).unwrap(), Note::Applied);
    let dead = memory.dead_letters(&log("t")).unwrap();
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert_eq!(dead[0].error, "its cause Cell/a:1 was dead-lettered: refused");
    assert_eq!(memory.read(&log("t")).unwrap().version, 0, "never applied out of order");

    // b's next event has no cause of its own: it applies.
    let next = delivery(&memory, "b", 2, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &next).unwrap(), Note::Applied);
    assert_eq!(log_of(&memory, "t"), ["b"]);
    // One that arrives later waiting on the skipped cause is dead-lettered at once.
    let late = delivery(&memory, "b", 3, vec![after(&memory, "t", "a", 1)]);
    assert_eq!(memory.deliver(&log("t"), &late).unwrap(), Note::Applied);
    assert_eq!(memory.dead_letters(&log("t")).unwrap().len(), 2);
    assert_eq!(log_of(&memory, "t"), ["b"]);
}

#[test]
fn a_waiter_dead_lettered_at_the_key_is_dead_lettered_once_however_often_it_comes() {
    let memory = Memory::new(logged());
    memory.send(&cell("a"), &put("p1", "t", &[])).unwrap();
    memory.send(&cell("b"), &put("p2", "t", &[])).unwrap();
    let skipped =
        Message::Skipped { source: stream("a"), seq: 1, error: "refused".into(), projection: None };
    memory.deliver(&log("t"), &skipped).unwrap();
    // A lost acknowledgement brings the waiter back, again and again.
    let waiter = delivery(&memory, "b", 1, vec![after(&memory, "t", "a", 1)]);
    for _ in 0..3 {
        memory.deliver(&log("t"), &waiter).unwrap();
    }
    assert_eq!(memory.dead_letters(&log("t")).unwrap().len(), 1);
    assert_eq!(log_of(&memory, "t"), Vec::<String>::new());
}

#[test]
fn a_skipped_cause_stays_dead_after_a_later_event_of_its_source_applies() {
    let memory = Memory::new(logged());
    memory.send(&cell("a"), &put("p1", "t", &[])).unwrap();
    memory.send(&cell("a"), &put("p2", "t", &[])).unwrap();
    memory.send(&cell("b"), &put("p3", "t", &[])).unwrap();
    let skipped =
        Message::Skipped { source: stream("a"), seq: 1, error: "refused".into(), projection: None };
    memory.deliver(&log("t"), &skipped).unwrap();
    // a carries on past the hole: its checkpoint passes 1, but event 1 was never applied.
    memory.deliver(&log("t"), &delivery(&memory, "a", 2, Vec::new())).unwrap();
    let waiter = delivery(&memory, "b", 1, vec![after(&memory, "t", "a", 1)]);
    memory.deliver(&log("t"), &waiter).unwrap();
    let dead = memory.dead_letters(&log("t")).unwrap();
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert_eq!(log_of(&memory, "t"), ["a"], "only a's second write");
}

#[test]
fn what_waits_on_a_dead_lettered_waiter_is_dead_lettered_too() {
    let memory = Memory::new(logged());
    for (n, id) in ["a", "b", "c"].into_iter().enumerate() {
        memory.send(&cell(id), &put(&format!("p{n}"), "t", &[])).unwrap();
    }
    // c waits on b, which waits on a; a is dead-lettered on its way.
    let b = delivery(&memory, "b", 1, vec![after(&memory, "t", "a", 1)]);
    let c = delivery(&memory, "c", 1, vec![after(&memory, "t", "b", 1)]);
    assert_eq!(memory.deliver(&log("t"), &b).unwrap(), Note::Parked);
    assert_eq!(memory.deliver(&log("t"), &c).unwrap(), Note::Parked);
    let skipped =
        Message::Skipped { source: stream("a"), seq: 1, error: "refused".into(), projection: None };
    memory.deliver(&log("t"), &skipped).unwrap();
    let dead = memory.dead_letters(&log("t")).unwrap();
    let errors: Vec<&str> = dead.iter().map(|letter| letter.error.as_str()).collect();
    assert_eq!(
        errors,
        [
            "its cause Cell/a:1 was dead-lettered: refused",
            "its cause Cell/b:1 was dead-lettered: its cause Cell/a:1 was dead-lettered: refused",
        ]
    );
    assert_eq!(memory.inbox_violations().unwrap(), Vec::<String>::new(), "nothing left parked");
}

#[test]
fn a_merging_key_keeps_the_marks_of_what_it_buffers() {
    let memory = Memory::new(logged());
    memory.set_limits(root_only()).unwrap();
    memory.send(&cell("h"), &put("p1", "t", &[])).unwrap();
    memory.send(&cell("a"), &put("p2", "t", &[])).unwrap();
    memory.send(&cell("b"), &put("p3", "t", &[])).unwrap();
    let control = |control: Control| Message::Control { control };

    // h's history starts the key's merge; b's live write, which followed a's, is buffered.
    let feed = Control::Feed { source: stream("h"), event: event(&memory, "h", 1) };
    memory.deliver(&log("t"), &control(feed)).unwrap();
    let effect = delivery(&memory, "b", 1, vec![after(&memory, "t", "a", 1)]);
    assert_eq!(memory.deliver(&log("t"), &effect).unwrap(), Note::Applied, "buffered");
    let end = Control::FeedEnd { source: stream("h"), until: 1, more_after: None };
    memory.deliver(&log("t"), &control(end)).unwrap();
    memory.deliver(&log("t"), &control(Control::Go { source: stream("h") })).unwrap();
    memory.alarm(&log("t")).unwrap();
    assert_eq!(log_of(&memory, "t"), ["h"], "merged, and b's write parked: a's is not applied");

    let cause = delivery(&memory, "a", 1, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &cause).unwrap(), Note::Applied);
    assert_eq!(log_of(&memory, "t"), ["h", "a", "b"]);
}

#[test]
fn a_cause_that_never_comes_is_given_up_after_the_park_timeout() {
    let memory = Memory::new(logged());
    memory.send(&cell("b"), &put("p1", "t", &[])).unwrap();
    // An internal delivery with a missing cause: a has no event 9.
    let forged = Mark {
        target: Mark::view_target("Log", "t"),
        source: stream("a"),
        seq: 9,
        hlc: event(&memory, "b", 1).meta.stamp(),
    };
    let effect = delivery(&memory, "b", 1, vec![forged]);
    assert_eq!(memory.deliver(&log("t"), &effect).unwrap(), Note::Parked);
    let start = memory.now();
    memory.settle().unwrap();
    assert_eq!(log_of(&memory, "t"), ["b"], "applied out of order, at last");
    // At its deadline: not before, and not long after.
    let waited = memory.now() - start;
    let timeout = Limits::default().park_timeout;
    assert!((timeout..timeout + 60_000).contains(&waited), "released after {waited} ms");
    let warned = memory.journal().into_iter().any(|entry| {
        matches!(entry, JournalEntry::ParkedTooLong { ref object, count: 1 }
            if object == "Test.view:Log/t")
    });
    assert!(warned, "{:?}", memory.journal());
    assert_eq!(memory.inbox_violations().unwrap(), Vec::<String>::new());
}

#[test]
fn a_commit_inheriting_a_full_token_drops_the_oldest_marks_beyond_the_cap() {
    // Short names keep all 512 marks within the byte limit. These keys are not on the
    // relay's route, so its commands carry the marks but never wait for them.
    struct Fanout;
    impl View for Fanout {
        const NAME: &'static str = "V";
        type State = u64;

        fn initial(_: &str) -> u64 {
            0
        }
    }
    impl ViewOf<Cell> for Fanout {
        fn keys(_: &Envelope<CellEvent>) -> Keys {
            Keys::many((0..MAX_MARKS).map(|n| n.to_string()))
        }

        fn evolve(count: &mut u64, _: &Envelope<CellEvent>) {
            *count += 1;
        }
    }
    let earlier = Model::builder("Test")
        .aggregate::<Cell>(|a| a.handles::<Put>())
        .view::<Fanout>(|v| v.of::<Cell>())
        .build()
        .unwrap();
    let CommandResponse::Accepted { receipt } =
        Memory::new(earlier).send(&cell("x"), &put("p1", "other", &[])).unwrap()
    else {
        panic!("p1 was not accepted");
    };
    assert_eq!(Token::decode(&receipt.token).unwrap().marks().count(), MAX_MARKS);
    let memory = Memory::new(relayed());
    memory.set_limits(root_only()).unwrap();
    let mut request = put("p2", "t", &["b"]);
    request.meta.after = receipt.token;
    memory.send(&cell("a"), &request).unwrap();
    memory.settle().unwrap();
    // Each write's delivery to the relay carries them and the write's own route to the log: one
    // too many, at a and again at b, which inherited them.
    let dropped: Vec<JournalEntry> = memory
        .journal()
        .into_iter()
        .filter(|entry| matches!(entry, JournalEntry::MarksDropped { .. }))
        .collect();
    let at = |object: &str| JournalEntry::MarksDropped { object: object.into(), count: 1 };
    assert_eq!(dropped, [at("Test.agg:Cell/a"), at("Test.agg:Cell/b")]);
    assert_eq!(log_of(&memory, "t"), ["a", "b"], "the route kept, the oldest mark dropped");
}

// ---------------------------------------------------------------------------------------------
// Chains, end to end.
// ---------------------------------------------------------------------------------------------

#[test]
fn a_dead_lettered_cause_is_skipped_in_its_lane_and_its_effect_dead_lettered() {
    let memory = Memory::new(relayed());
    memory.set_limits(Limits { max_attempts: 3, ..root_only() }).unwrap();
    // `poison`'s write cannot be applied to the log; the relay puts the tag at `b` after it.
    memory.send(&cell("poison"), &put("p1", "t", &["b"])).unwrap();
    memory.settle().unwrap();

    let at_source = memory.dead_letters(&cell("poison")).unwrap();
    assert_eq!(at_source.len(), 1, "{at_source:?}");
    assert_eq!(at_source[0].error, "refused: see the Worker's log");
    let refused = memory.journal().into_iter().find_map(|entry| match entry {
        JournalEntry::Refused { object, reason } => Some((object, reason)),
        _ => None,
    });
    let why = "Cell/poison:1: panicked: poisoned";
    assert_eq!(refused, Some(("Test.view:Log/t".into(), why.into())));
    let at_key = memory.dead_letters(&log("t")).unwrap();
    assert_eq!(at_key.len(), 1, "{at_key:?}");
    assert!(at_key[0].error.starts_with("its cause Cell/poison:1 was dead-lettered"), "{at_key:?}");
    assert_eq!(memory.read(&log("t")).unwrap().version, 0, "b's write never jumped its cause");
    assert_eq!(memory.inbox_violations().unwrap(), Vec::<String>::new(), "nothing left parked");
}

#[test]
fn the_oracle_records_causes_along_the_chain_and_never_from_marks() {
    let memory = Memory::new(relayed());
    memory.set_limits(root_only()).unwrap();
    memory.send(&cell("a"), &put("p1", "t", &["b", "c"])).unwrap();
    memory.send(&cell("a"), &put("p2", "u", &[])).unwrap();
    memory.settle().unwrap();

    let causes = |id: &str, seq: u64| -> Vec<(String, u64)> {
        memory.causes(&stream(id), seq).into_iter().map(|(s, seq)| (s.id, seq)).collect()
    };
    assert_eq!(causes("a", 1), [], "a client's command follows nothing");
    assert_eq!(causes("b", 1), [("a".into(), 1)]);
    assert_eq!(causes("c", 1), [("a".into(), 1), ("b".into(), 1)]);
    // A's later write is a separate commit: the chain is not its cause.
    assert_eq!(causes("a", 2), []);
    assert_eq!(log_of(&memory, "t"), ["a", "b", "c"]);
}

#[test]
fn a_chain_through_a_policy_reaches_the_view_in_causal_order_under_every_schedule() {
    let explored = Explorer::new(relayed())
        .limits(root_only())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 300 })
        .check(|memory| match log_of(memory, "t") {
            log if log == ["a", "b", "c"] => Ok(()),
            log => Err(format!("the log is {log:?}")),
        })
        .explore(|world| {
            world.send(&cell("a"), &put("p1", "t", &["b", "c"])).unwrap();
        })
        .unwrap();
    println!("policy chain: {explored}");
    assert!(explored.schedules > 100, "{explored}");
}

#[test]
fn a_chain_through_a_saga_reaches_the_view_in_causal_order_under_every_schedule() {
    let explored = Explorer::new(couriered())
        .limits(root_only())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 400 })
        .check(|memory| match log_of(memory, "t") {
            log if log == ["a", "b", "c"] => Ok(()),
            log => Err(format!("the log is {log:?}")),
        })
        .explore(|world| {
            world.send(&cell("a"), &put("p1", "t", &["b", "c"])).unwrap();
        })
        .unwrap();
    println!("saga chain: {explored}");
    assert!(explored.schedules > 100, "{explored}");
}

/// The order the database applied tag `tag`'s writes in, by cell.
fn tagged_in(memory: &Memory, tag: &str) -> Result<Vec<String>, String> {
    let rows = memory
        .query("DB", "SELECT cell FROM tagged WHERE tag = ?1 ORDER BY pos", [tag.into()])
        .map_err(|e| e.to_string())?;
    Ok(rows.iter().filter_map(|row| row["cell"].as_str().map(str::to_string)).collect())
}

/// A saga hears each put's outcome and sends the next: the outcome's marks must reach the
/// database too, not only view keys.
#[test]
fn a_chain_through_a_saga_reaches_a_projection_in_causal_order_under_every_schedule() {
    let explored = Explorer::new(couriered_to_the_database())
        .limits(root_only())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 400 })
        .check(|memory| match tagged_in(memory, "t")? {
            cells if cells == ["a", "b", "c"] => Ok(()),
            cells => Err(format!("the database applied {cells:?}")),
        })
        .explore(|world| {
            world.memory().migrate("DB", MIGRATIONS).unwrap();
            world.send(&cell("a"), &put("p1", "t", &["b", "c"])).unwrap();
        })
        .unwrap();
    println!("saga chain to a projection: {explored}");
    assert!(explored.schedules > 100, "{explored}");
}

#[test]
fn a_chain_reaches_a_projection_in_causal_order_under_every_schedule() {
    let explored = Explorer::new(projected())
        .limits(root_only())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 300 })
        .check(|memory| {
            let rows = memory
                .query("DB", "SELECT cell FROM tagged WHERE tag = 't' ORDER BY pos", [])
                .map_err(|e| e.to_string())?;
            let cells: Vec<&str> = rows.iter().filter_map(|row| row["cell"].as_str()).collect();
            if cells != ["a", "b", "c"] {
                return Err(format!("the database applied {cells:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            world.memory().migrate("DB", MIGRATIONS).unwrap();
            world.send(&cell("a"), &put("p1", "t", &["b", "c"])).unwrap();
        })
        .unwrap();
    println!("projection chain: {explored}");
    assert!(explored.schedules > 100, "{explored}");
}

/// The saga sends c's put when it hears b's was accepted: b's token, which it carries on, names
/// every view key and projection b's write reached, unordered ones included. Deliveries to
/// unordered targets carry no marks, so c's write can land before b's.
#[test]
fn unordered_targets_apply_as_deliveries_arrive_even_along_a_chain() {
    let orders = std::rc::Rc::new(std::cell::RefCell::new(std::collections::BTreeSet::new()));
    let seen = orders.clone();
    Explorer::new(couriered_unordered())
        .limits(root_only())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 400 })
        .fingerprint(|_| Ok(serde_json::Value::Null))
        .check(move |memory| {
            let log = log_of(memory, "t");
            seen.borrow_mut().insert((log, tagged_in(memory, "t")?));
            Ok(())
        })
        .explore(|world| {
            world.memory().migrate("DB", MIGRATIONS).unwrap();
            world.send(&cell("a"), &put("p1", "t", &["b", "c"])).unwrap();
        })
        .unwrap();
    let orders = orders.borrow();
    let c_first = |cells: &Vec<String>| {
        let at = |cell: &str| cells.iter().position(|c| c == cell);
        at("c") < at("b")
    };
    assert!(orders.iter().any(|(log, _)| c_first(log)), "the log: {orders:?}");
    assert!(orders.iter().any(|(_, database)| c_first(database)), "the database: {orders:?}");
}

#[test]
fn a_projection_waits_for_a_signed_dependency_but_rejects_raw_marks() {
    let memory = Memory::new(projected());
    memory.migrate("DB", MIGRATIONS).unwrap();
    let CommandResponse::Accepted { receipt, .. } =
        memory.send(&cell("a"), &put("p1", "t", &[])).unwrap()
    else {
        panic!("p1 was not accepted");
    };
    let causes = Token::decode(&receipt.token).unwrap().causes();
    assert!(causes.iter().any(|cause| cause.target == "projection:Tagged"), "{causes:?}");

    let mut forged = put("p2", "t", &[]);
    forged.meta.marks = vec![Mark {
        target: Mark::projection_target("Tagged"),
        source: stream("nowhere"),
        seq: 99,
        hlc: 0,
    }];
    assert_eq!(memory.send(&cell("b"), &forged), Err(HostError::InvalidToken));
    forged.meta.after = receipt.token;
    assert_eq!(memory.send(&cell("b"), &forged), Err(HostError::InvalidToken));
    forged.meta.marks.clear();
    memory.send(&cell("b"), &forged).unwrap();
    memory.alarm(&cell("b")).unwrap();
    assert!(tagged_in(&memory, "t").unwrap().is_empty(), "b arrived first but must wait");
    memory.settle_for(10_000).unwrap();
    assert_eq!(tagged_in(&memory, "t").unwrap(), ["a", "b"]);
    assert!(memory.dead_letters(&cell("b")).unwrap().is_empty());
}

/// The log added to a build with history at its key, and backfilled while a chain runs: the
/// key merges, and what it buffers live keeps its marks.
#[test]
fn a_chain_racing_a_merge_reaches_the_view_in_causal_order() {
    let explored = Explorer::new(bare())
        .limits(root_only())
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 600 })
        .walks(40, Bounds { deviations: 3, faults: 1, crashes: 0, depth: 600 })
        .seed(5)
        .check(|memory| {
            let log = log_of(memory, "t");
            let at = |cell: &str| log.iter().position(|c| c == cell);
            match (at("h"), at("a"), at("b")) {
                (Some(_), Some(a), Some(b)) if a < b && log.len() == 3 => Ok(()),
                _ => Err(format!("the log is {log:?}")),
            }
        })
        .explore(|world| {
            let memory = world.memory();
            memory.send(&cell("h"), &put("h1", "t", &[])).unwrap();
            memory.settle().unwrap();
            world.rollout(relayed());
            world.rolled_out();
            world.backfill("view:Log").unwrap();
            world.send(&cell("a"), &put("p1", "t", &["b"])).unwrap();
        })
        .unwrap();
    println!("merge chain: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}
