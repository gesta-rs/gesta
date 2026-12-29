//! Causal parking: a view key applies an effect after its causes in other streams, whatever
//! order their deliveries arrive in. A cause dead-lettered on its way dead-letters what waits on
//! it. The happens-before oracle, recorded from the transactions themselves, checks every
//! schedule the explorer runs.

use gesta_core::{
    Address, Aggregate, Binding, Command, Control, Cx, DecisionTag, Effects, Envelope, Event,
    Group, Handles, Keys, MAX_MARKS, Mark, Member, Message, Model, Policy, PolicyOf, Projection,
    ProjectionOf, SendMeta, Span, Sql, Steps, StoredEvent, StreamId, View, ViewOf,
    bindings::Sqlite, directory::Shape, saga,
};
use gesta_host::{
    CommandRequest, CommandResponse, DomainExt, HostError, Limits, Note, RunState, Token,
    observe::{Fact, Warning},
};
use gesta_memory::{Bounds, Crash, Explorer, Faults, JournalEntry, Memory};
use gesta_sqlite_migrations::Migration;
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
/// be applied: its delivery fails until it is dead-lettered. The cell `long` is logged as
/// [`LONG`] bytes, and `told` as its write's path.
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
        let CellEvent::Wrote { path, .. } = &e.event;
        assert!(e.stream.id != "poison", "poisoned after {log:?}");
        match e.stream.id.as_str() {
            "long" => log.push("x".repeat(LONG)),
            "told" => log.push(path.join(" ")),
            id => log.push(id.to_string()),
        }
    }
}

const LONG: usize = 100_000;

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

const DB: Binding<Sqlite> = Binding::new("DB");

const MIGRATIONS: &[Migration] = &[Migration {
    name: "0001_tagged.sql",
    sql: "CREATE TABLE tagged (tag TEXT NOT NULL, cell TEXT NOT NULL, pos INTEGER NOT NULL,
          PRIMARY KEY (tag, cell));",
}];

/// The log in D1: each write's position, in the order the database applied them.
struct Tagged;

impl Projection for Tagged {
    const NAME: &'static str = "Tagged";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = DB;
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
    let memory = Memory::new(logged()).with_observations();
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
    assert_eq!(warnings(&memory), [(Warning::ParkExpired, 1)]);
    assert_eq!(memory.inbox_violations().unwrap(), Vec::<String>::new());
}

fn warnings(memory: &Memory) -> Vec<(Warning, usize)> {
    let observations = memory.take_observations();
    assert!(!format!("{observations:?}").contains("s3cret"));
    observations
        .into_iter()
        .filter_map(|obs| match obs.fact {
            Fact::Warning { kind, count } => Some((kind, count)),
            _ => None,
        })
        .collect()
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
    let memory = Memory::new(relayed()).with_observations();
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
    assert_eq!(warnings(&memory), [(Warning::DroppedMarks, 1); 2]);
    assert_eq!(log_of(&memory, "t"), ["a", "b"], "the route kept, the oldest mark dropped");
}

// ---------------------------------------------------------------------------------------------
// An event the key holds and the view cannot apply. Its source's lane moved on when the key took
// it, so the key gives it up itself, and nothing else is refused for it.
// ---------------------------------------------------------------------------------------------

/// What the key's dead letter says of an event it gave up: not why, which can quote other
/// instances' events.
const REFUSED: &str = "refused: see the Worker's log";

/// The key's dead letters: each event's cell, `seq` and error.
fn given_up(memory: &Memory, tag: &str) -> Vec<(String, u64, String)> {
    let dead = memory.dead_letters(&log(tag)).unwrap();
    dead.into_iter()
        .map(|letter| match serde_json::from_value(letter.message).unwrap() {
            Message::Event { source, event, .. } => (source.id, event.seq, letter.error),
            other => panic!("a dead letter of {other:?}"),
        })
        .collect()
}

fn letter(id: &str, seq: u64, error: &str) -> (String, u64, String) {
    (id.into(), seq, error.into())
}

/// What the log view's keys reported to their platform, in order.
fn refused(memory: &Memory) -> Vec<String> {
    let reason = |entry| match entry {
        JournalEntry::Refused { object, reason } => {
            assert!(object.starts_with("Test.view:Log/"), "{object}");
            Some(reason)
        }
        _ => None,
    };
    memory.journal().into_iter().filter_map(reason).collect()
}

/// No source holds a dead letter, no key holds an event, and every inbox is in order.
fn assert_nothing_else_lost(memory: &Memory, cells: &[&str]) {
    for id in cells {
        let dead = memory.dead_letters(&cell(id)).unwrap();
        assert!(dead.is_empty(), "{id} dead-lettered {dead:?}");
    }
    assert_eq!(memory.inbox_violations().unwrap(), Vec::<String>::new());
}

/// A cause of event 1 of cell `id` at log `tag` that never comes.
fn never(memory: &Memory, tag: &str, id: &str) -> Mark {
    Mark {
        target: Mark::view_target("Log", tag),
        source: stream("nowhere"),
        seq: 9,
        hlc: event(memory, id, 1).meta.stamp(),
    }
}

/// A log `t` that parked `poison`'s event, which waits for a cause that never comes and is past
/// the park timeout. No alarm has run since.
fn overdue() -> Memory {
    let memory = Memory::new(logged());
    memory.send(&cell("poison"), &put("p1", "t", &[])).unwrap();
    let effect = delivery(&memory, "poison", 1, vec![never(&memory, "t", "poison")]);
    assert_eq!(memory.deliver(&log("t"), &effect).unwrap(), Note::Parked);
    memory.advance(Limits::default().park_timeout + 1);
    memory
}

#[test]
fn an_overdue_event_the_view_cannot_apply_costs_only_itself() {
    let memory = overdue();
    memory.send(&cell("b"), &put("p2", "t", &[])).unwrap();
    let next = delivery(&memory, "b", 1, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &next).unwrap(), Note::Applied);
    assert_eq!(log_of(&memory, "t"), ["b"]);
    assert_eq!(given_up(&memory, "t"), [letter("poison", 1, REFUSED)]);
    assert_eq!(refused(&memory), [r#"Cell/poison:1: panicked: poisoned after ["b"]"#]);

    // The lanes deliver both again: nothing changes.
    memory.settle().unwrap();
    assert_eq!(log_of(&memory, "t"), ["b"]);
    assert_eq!(given_up(&memory, "t"), [letter("poison", 1, REFUSED)]);
    assert_nothing_else_lost(&memory, &["poison", "b"]);
}

#[test]
fn a_batch_reaches_a_key_that_holds_an_event_it_cannot_apply() {
    let memory = overdue();
    for n in 0..3 {
        memory.send(&cell("c"), &put(&format!("c{n}"), "t", &[])).unwrap();
    }
    let batch: Vec<Message> = (1..=3).map(|seq| delivery(&memory, "c", seq, Vec::new())).collect();
    assert_eq!(memory.deliver_all(&log("t"), &batch).unwrap(), vec![Note::Applied; 3]);
    assert_eq!(log_of(&memory, "t"), ["c", "c", "c"]);
    memory.settle().unwrap();
    assert_eq!(given_up(&memory, "t"), [letter("poison", 1, REFUSED)]);
    assert_nothing_else_lost(&memory, &["poison", "c"]);
}

#[test]
fn the_release_job_gives_up_an_event_the_view_cannot_apply() {
    let memory = overdue();
    memory.alarm(&log("t")).unwrap();
    assert_eq!(given_up(&memory, "t"), [letter("poison", 1, REFUSED)]);
    let jobs = memory.object_query(&log("t"), "SELECT name FROM gesta_jobs").unwrap();
    assert_eq!(jobs, Vec::<gesta_host::Row>::new(), "nothing left to wake for");
    let warned = |entry: &JournalEntry| matches!(entry, JournalEntry::ParkedTooLong { .. });
    assert!(!memory.journal().iter().any(warned), "it was not applied out of order");
    memory.settle().unwrap();
    assert_nothing_else_lost(&memory, &["poison"]);
}

#[test]
fn word_of_a_dead_cause_reaches_a_key_that_holds_an_event_it_cannot_apply() {
    let memory = overdue();
    memory.send(&cell("a"), &put("p2", "t", &[])).unwrap();
    let skipped =
        Message::Skipped { source: stream("a"), seq: 1, error: "refused".into(), projection: None };
    assert_eq!(memory.deliver(&log("t"), &skipped).unwrap(), Note::Applied);
    memory.send(&cell("b"), &put("p3", "t", &[])).unwrap();
    let waiter = delivery(&memory, "b", 1, vec![after(&memory, "t", "a", 1)]);
    assert_eq!(memory.deliver(&log("t"), &waiter).unwrap(), Note::Applied);
    let waited = "its cause Cell/a:1 was dead-lettered: refused";
    assert_eq!(given_up(&memory, "t"), [letter("poison", 1, REFUSED), letter("b", 1, waited)]);
}

#[test]
fn a_cause_is_applied_though_the_view_cannot_apply_what_it_releases() {
    let memory = Memory::new(logged());
    for (n, id) in ["a", "poison", "c", "d"].into_iter().enumerate() {
        memory.send(&cell(id), &put(&format!("p{n}"), "t", &[])).unwrap();
    }
    // `poison` waits on a, c on `poison`, and d on a.
    let poison = delivery(&memory, "poison", 1, vec![after(&memory, "t", "a", 1)]);
    let c = delivery(&memory, "c", 1, vec![after(&memory, "t", "poison", 1)]);
    let d = delivery(&memory, "d", 1, vec![after(&memory, "t", "a", 1)]);
    for waiter in [&poison, &c, &d] {
        assert_eq!(memory.deliver(&log("t"), waiter).unwrap(), Note::Parked);
    }
    let cause = delivery(&memory, "a", 1, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &cause).unwrap(), Note::Applied);

    assert_eq!(log_of(&memory, "t"), ["a", "d"]);
    let waited = format!("its cause Cell/poison:1 was dead-lettered: {REFUSED}");
    let dead = [letter("poison", 1, REFUSED), letter("c", 1, &waited)];
    assert_eq!(given_up(&memory, "t"), dead);
    // The lanes deliver all four again, c without its cause: nothing changes.
    memory.settle().unwrap();
    assert_eq!(log_of(&memory, "t"), ["a", "d"]);
    assert_eq!(given_up(&memory, "t"), dead);
    assert_nothing_else_lost(&memory, &["a", "poison", "c", "d"]);
}

#[test]
fn an_event_that_does_not_decode_does_not_hold_back_the_later_events_of_its_source() {
    let memory = Memory::new(logged());
    memory.send(&cell("a"), &put("p1", "t", &[])).unwrap();
    memory.send(&cell("b"), &put("p2", "t", &[])).unwrap();
    memory.send(&cell("b"), &put("p3", "t", &[])).unwrap();
    let mut garbled = delivery(&memory, "b", 1, vec![after(&memory, "t", "a", 1)]);
    if let Message::Event { event, .. } = &mut garbled {
        event.payload = serde_json::json!({ "type": "Unheard of" });
    }
    assert_eq!(memory.deliver(&log("t"), &garbled).unwrap(), Note::Parked);
    let second = delivery(&memory, "b", 2, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &second).unwrap(), Note::Parked);

    let cause = delivery(&memory, "a", 1, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &cause).unwrap(), Note::Applied);
    assert_eq!(log_of(&memory, "t"), ["a", "b"], "a's, then b's second");
    assert_eq!(given_up(&memory, "t"), [letter("b", 1, REFUSED)]);
    assert_nothing_else_lost(&memory, &["a", "b"]);
}

#[test]
fn a_cause_is_applied_though_what_it_releases_makes_a_state_too_large_to_store() {
    let memory = Memory::new(logged());
    memory.set_limits(Limits { max_value_bytes: LONG, ..Limits::default() }).unwrap();
    memory.send(&cell("a"), &put("p1", "t", &[])).unwrap();
    memory.send(&cell("long"), &put("p2", "t", &[])).unwrap();
    let long = delivery(&memory, "long", 1, vec![after(&memory, "t", "a", 1)]);
    assert_eq!(memory.deliver(&log("t"), &long).unwrap(), Note::Parked);
    let cause = delivery(&memory, "a", 1, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &cause).unwrap(), Note::Applied);
    assert_eq!(log_of(&memory, "t"), ["a"]);
    assert_eq!(given_up(&memory, "t"), [letter("long", 1, REFUSED)]);
}

/// `message`, as a member of the group of `members`.
fn grouped(mut message: Message, members: &[(&str, u64)]) -> Message {
    if let Message::Event { group, .. } = &mut message {
        let members = members.iter().map(|(id, seq)| Member { source: stream(id), seq: *seq });
        *group = Some(Group { tx: "tx".into(), members: members.collect() });
    }
    message
}

#[test]
fn a_group_with_a_member_the_view_cannot_apply_is_given_up_whole() {
    let other = |id: &str| format!("Cell/{id}:1 of its decision tx was dead-lettered: {REFUSED}");
    // Whichever member completes the group.
    for last in ["a", "poison"] {
        let first = if last == "a" { "poison" } else { "a" };
        let memory = Memory::new(logged());
        for (n, id) in ["a", "poison", "a", "b"].into_iter().enumerate() {
            memory.send(&cell(id), &put(&format!("p{n}"), "t", &[])).unwrap();
        }
        let members = [("a", 1), ("poison", 1)];
        let member = |id: &str| grouped(delivery(&memory, id, 1, Vec::new()), &members);
        assert_eq!(memory.deliver(&log("t"), &member(first)).unwrap(), Note::Parked);
        if first == "a" {
            let behind = delivery(&memory, "a", 2, Vec::new());
            assert_eq!(memory.deliver(&log("t"), &behind).unwrap(), Note::Parked);
        }
        assert_eq!(memory.deliver(&log("t"), &member(last)).unwrap(), Note::Applied);

        let mut dead = given_up(&memory, "t");
        dead.sort();
        assert_eq!(dead, [letter("a", 1, &other("poison")), letter("poison", 1, REFUSED)]);
        let released: &[&str] = if first == "a" { &["a"] } else { &[] };
        assert_eq!(log_of(&memory, "t"), released, "a's second write waited behind its first");
        memory.settle().unwrap();
        let mut applied = log_of(&memory, "t");
        applied.sort();
        assert_eq!(applied, ["a", "b"], "a's second write, and b's");
        assert_eq!(given_up(&memory, "t").len(), 2, "completed by {last}");
        assert_nothing_else_lost(&memory, &["a", "poison", "b"]);
    }
}

#[test]
fn a_cause_is_applied_though_the_view_cannot_apply_the_group_it_releases() {
    let memory = Memory::new(logged());
    for (n, id) in ["c", "a", "poison"].into_iter().enumerate() {
        memory.send(&cell(id), &put(&format!("p{n}"), "t", &[])).unwrap();
    }
    let members = [("a", 1), ("poison", 1)];
    let a = delivery(&memory, "a", 1, vec![after(&memory, "t", "c", 1)]);
    let poison = delivery(&memory, "poison", 1, Vec::new());
    for member in [a, poison] {
        let member = grouped(member, &members);
        assert_eq!(memory.deliver(&log("t"), &member).unwrap(), Note::Parked);
    }
    let cause = delivery(&memory, "c", 1, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &cause).unwrap(), Note::Applied);
    assert_eq!(log_of(&memory, "t"), ["c"], "none of the group, though a's folds");
    assert_eq!(given_up(&memory, "t").len(), 2);
    memory.settle().unwrap();
    assert_eq!(log_of(&memory, "t"), ["c"]);
    assert_nothing_else_lost(&memory, &["c", "a", "poison"]);
}

/// A merging key holds what it buffers too: a delivery it answered, or history a feed pushed.
#[test]
fn a_merge_passes_an_event_the_view_cannot_apply() {
    let control = |control: Control| Message::Control { control };
    for live in [true, false] {
        let memory = Memory::new(logged());
        memory.set_limits(root_only()).unwrap();
        for (n, id) in ["h", "poison", "b"].into_iter().enumerate() {
            memory.send(&cell(id), &put(&format!("p{n}"), "t", &[])).unwrap();
            memory.advance(1);
        }
        let mut fed = vec!["h", "b"];
        if live {
            let feed = Control::Feed { source: stream("h"), event: event(&memory, "h", 1) };
            memory.deliver(&log("t"), &control(feed)).unwrap();
            let buffered = delivery(&memory, "poison", 1, Vec::new());
            assert_eq!(memory.deliver(&log("t"), &buffered).unwrap(), Note::Applied);
        } else {
            fed.push("poison");
        }
        for id in fed {
            let feed = Control::Feed { source: stream(id), event: event(&memory, id, 1) };
            memory.deliver(&log("t"), &control(feed)).unwrap();
            let end = Control::FeedEnd { source: stream(id), until: 1, more_after: None };
            memory.deliver(&log("t"), &control(end)).unwrap();
        }
        memory.deliver(&log("t"), &control(Control::Go { source: stream("h") })).unwrap();
        memory.alarm(&log("t")).unwrap();
        let read = memory.read(&log("t")).unwrap();
        assert!(!read.merging, "live: {live}");
        assert_eq!(log_of(&memory, "t"), ["h", "b"], "live: {live}");
        assert_eq!(given_up(&memory, "t"), [letter("poison", 1, REFUSED)], "live: {live}");
    }
}

/// The delivery that would release it fails for a reason of its own: nothing is given up, and
/// nothing reported.
#[test]
fn a_delivery_that_rolls_back_gives_nothing_up() {
    let memory = overdue().with_observations();
    memory.set_limits(Limits { max_value_bytes: LONG, ..Limits::default() }).unwrap();
    memory.send(&cell("long"), &put("p2", "t", &[])).unwrap();
    let long = delivery(&memory, "long", 1, Vec::new());
    let answer = memory.deliver(&log("t"), &long);
    assert!(matches!(answer, Err(HostError::TooLarge { .. })), "{answer:?}");
    assert_eq!(given_up(&memory, "t"), []);
    assert_eq!(refused(&memory), Vec::<String>::new());
    let parked = memory.object_query(&log("t"), "SELECT 1 FROM gesta_parked").unwrap();
    assert_eq!(parked.len(), 1);
    assert!(warnings(&memory).is_empty());
}

/// A member dead-lettered on its way dead-letters the rest, whether they are parked already or
/// come later.
#[test]
fn a_member_skipped_on_its_way_takes_its_group_with_it() {
    for parked in [false, true] {
        let memory = Memory::new(logged());
        memory.send(&cell("a"), &put("p1", "t", &[])).unwrap();
        let member = grouped(delivery(&memory, "a", 1, Vec::new()), &[("a", 1), ("b", 1)]);
        let error = "refused".to_string();
        let skipped = Message::Skipped { source: stream("b"), seq: 1, error, projection: None };
        let order = if parked { [&member, &skipped] } else { [&skipped, &member] };
        for message in order {
            memory.deliver(&log("t"), message).unwrap();
        }
        let error = "Cell/b:1 of its decision tx was dead-lettered: refused";
        assert_eq!(given_up(&memory, "t"), [letter("a", 1, error)], "parked: {parked}");
        assert_eq!(refused(&memory), Vec::<String>::new(), "the view refused nothing");
    }
}

/// A panic can print what other instances wrote. Deleting one leaves its text nowhere.
#[test]
fn what_a_refusal_quotes_is_stored_nowhere() {
    let erasable = Model::builder("Test")
        .aggregate::<Cell>(|a| a.handles::<Put>().deletable())
        .view::<Log>(|v| v.of::<Cell>())
        .build()
        .unwrap();
    let memory = Memory::new(erasable).with_observations();
    for (n, (id, path)) in
        [("told", &["s3cret"][..]), ("poison", &[]), ("b", &[])].into_iter().enumerate()
    {
        memory.send(&cell(id), &put(&format!("p{n}"), "t", path)).unwrap();
    }
    let effect = delivery(&memory, "poison", 1, vec![after(&memory, "t", "told", 1)]);
    memory.deliver(&log("t"), &effect).unwrap();
    let waiter = delivery(&memory, "b", 1, vec![after(&memory, "t", "poison", 1)]);
    memory.deliver(&log("t"), &waiter).unwrap();
    memory.settle().unwrap();
    assert_eq!(given_up(&memory, "t").len(), 2);
    assert!(refused(&memory)[0].contains("s3cret"), "the reason quotes it: {:?}", refused(&memory));
    let reasons = refused(&memory);
    assert_eq!(warnings(&memory), [(Warning::RefusedView, reasons.len())]);

    pollster::block_on(memory.delete::<Cell>("told", "gone")).unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.find("s3cret").unwrap(), Vec::<String>::new());
}

/// An event only skipped on its way was not given up here: sent after all, it is applied.
#[test]
fn an_event_skipped_on_its_way_and_sent_after_all_is_applied() {
    let memory = Memory::new(logged());
    memory.send(&cell("a"), &put("p1", "t", &[])).unwrap();
    let error = "refused".to_string();
    let skipped = Message::Skipped { source: stream("a"), seq: 1, error, projection: None };
    memory.deliver(&log("t"), &skipped).unwrap();
    let late = delivery(&memory, "a", 1, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &late).unwrap(), Note::Applied);
    assert_eq!(log_of(&memory, "t"), ["a"]);
}

/// History can bring an event the key gave up, without the marks it came with. It is tried, and
/// its dead letter stays one.
#[test]
fn an_event_given_up_and_brought_again_by_history_has_one_dead_letter() {
    let memory = merging(&["c", "poison", "x", "y"]);
    let marks = vec![after(&memory, "t", "c", 1)];
    memory.deliver(&log("t"), &delivery(&memory, "c", 1, Vec::new())).unwrap();
    memory.deliver(&log("t"), &delivery(&memory, "poison", 1, marks)).unwrap();
    // A decision, one member of it still on its way, keeps the key merging.
    let members = [("x", 1), ("y", 1)];
    let pair = decided(&memory, &members);
    live(&memory, "x", &pair[0], Vec::new(), &members);
    control(&memory, Control::Go { source: stream("h") });
    memory.alarm(&log("t")).unwrap();
    assert_eq!(given_up(&memory, "t").len(), 1);

    feed(&memory, "poison", event(&memory, "poison", 1));
    live(&memory, "y", &pair[1], Vec::new(), &members);
    memory.alarm(&log("t")).unwrap();
    assert!(!memory.read(&log("t")).unwrap().merging);
    assert_eq!(log_of(&memory, "t"), ["h", "c", "x", "y"]);
    assert_eq!(refused(&memory).len(), 2, "it was tried again");
    assert_eq!(given_up(&memory, "t"), [letter("poison", 1, REFUSED)]);
}

/// Every dead letter of an event, at its source or at the key: `(cell, seq)`.
fn letters(memory: &Memory, cells: &[&str]) -> Vec<(String, u64)> {
    let holders = cells.iter().map(|id| cell(id)).chain([log("t")]);
    let mut found = Vec::new();
    for letter in holders.flat_map(|at| memory.dead_letters(&at).unwrap()) {
        if letter.target.contains(".view:Log/")
            && let Message::Event { source, event, .. } =
                serde_json::from_value(letter.message).unwrap()
        {
            found.push((source.id, event.seq));
        }
    }
    found.sort();
    found
}

/// The rest applied, `dead` dead-lettered once each, and nothing left parked.
fn costs_only(memory: &Memory, applied: &[&str], dead: &[&str]) -> Result<(), String> {
    let mut log = log_of(memory, "t");
    log.sort();
    let expected: Vec<(String, u64)> = dead.iter().map(|id| (id.to_string(), 1)).collect();
    let letters = letters(memory, &["a", "b", "c", "d", "h", "poison"]);
    let left = memory.inbox_violations().unwrap();
    match log == applied && letters == expected && left.is_empty() {
        true => Ok(()),
        false => Err(format!("applied {log:?}, dead-lettered {letters:?}, left {left:?}")),
    }
}

#[test]
fn a_chain_over_an_event_the_view_cannot_apply_loses_only_what_follows_it() {
    let explored = Explorer::new(relayed())
        .limits(Limits { max_attempts: 3, ..root_only() })
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 400 })
        .walks(60, Bounds { deviations: 4, faults: 1, crashes: 1, depth: 400 })
        .seed(3)
        // Which dead letters hold it, its source's or the key's, depends on the schedule.
        .fingerprint(|_| Ok(serde_json::Value::Null))
        .check(|memory| costs_only(memory, &["a", "d"], &["c", "poison"]))
        .explore(|world| {
            world.send(&cell("a"), &put("p1", "t", &["poison", "c"])).unwrap();
            world.send(&cell("d"), &put("p2", "t", &[])).unwrap();
        })
        .unwrap();
    println!("chain over a poison event: {explored}");
    assert!(explored.schedules > 100, "{explored}");
}

/// History with an event the log cannot apply, and a chain while it is merged.
fn backfill_over_poison(memory: &Memory) {
    for (n, id) in ["h", "poison", "d"].into_iter().enumerate() {
        memory.send(&cell(id), &put(&format!("h{n}"), "t", &[])).unwrap();
        memory.advance(1);
    }
    memory.settle().unwrap();
}

#[test]
fn a_backfill_over_an_event_the_view_cannot_apply_loses_only_it() {
    let explored = Explorer::new(bare())
        .limits(Limits { max_attempts: 3, merge_rows: 1, feed_page: 1, ..root_only() })
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 800 })
        .walks(60, Bounds { deviations: 3, faults: 1, crashes: 1, depth: 800 })
        .seed(5)
        .check(|memory| costs_only(memory, &["a", "b", "d", "h"], &["poison"]))
        .explore(|world| {
            backfill_over_poison(world.memory());
            world.rollout(relayed());
            world.rolled_out();
            world.backfill("view:Log").unwrap();
            world.send(&cell("a"), &put("p1", "t", &["b"])).unwrap();
        })
        .unwrap();
    println!("backfill over a poison event: {explored}");
    assert!(explored.schedules > 60, "{explored}");
}

#[test]
fn a_crash_at_any_step_of_a_merge_over_an_event_it_gives_up_converges() {
    let script = |crash: Option<(usize, Crash)>| {
        let memory = Memory::new(bare());
        memory.set_limits(Limits { merge_rows: 1, feed_page: 1, ..root_only() }).unwrap();
        backfill_over_poison(&memory);
        let start = memory.steps();
        if let Some((step, crash)) = crash {
            memory.crash_at(start + step, crash);
        }
        memory.upgrade(relayed());
        memory.backfill("view:Log").unwrap();
        memory.settle().unwrap();
        let state = memory.backfill_status("view:Log").unwrap().state;
        assert_eq!(state, RunState::Complete, "{crash:?}");
        (log_of(&memory, "t"), given_up(&memory, "t"), memory.steps() - start)
    };
    let (applied, dead, steps) = script(None);
    assert_eq!(
        (applied.as_slice(), dead.as_slice()),
        (&["h".to_string(), "d".into()][..], &[letter("poison", 1, REFUSED)][..])
    );
    assert!(steps >= 4, "a step for each event at least: {steps}");
    for step in 0..=steps {
        for crash in [Crash::Before, Crash::After] {
            let (log, letters, _) = script(Some((step, crash)));
            assert_eq!((&log, &letters), (&applied, &dead), "a crash {crash:?} step {step}");
        }
    }
}

#[test]
fn failed_deliveries_and_lost_acknowledgements_lose_only_what_follows_it() {
    for seed in 0..40 {
        let memory = Memory::new(relayed());
        memory.set_limits(Limits { max_attempts: 12, ..root_only() }).unwrap();
        // Not the directory's lanes: a pass dead-lettered there delivers nothing at all.
        memory.set_fault_targets(["Test.view:", "Test.policy:"]);
        memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() });
        memory.send(&cell("a"), &put("p1", "t", &["poison", "c"])).unwrap();
        memory.send(&cell("d"), &put("p2", "t", &[])).unwrap();
        memory.settle_for(24 * 60 * 60 * 1_000).unwrap();
        costs_only(&memory, &["a", "d"], &["c", "poison"])
            .unwrap_or_else(|e| panic!("{seed}: {e}"));
    }
}

// ---------------------------------------------------------------------------------------------
// A merge and a decision one of whose members waits for a cause.
// ---------------------------------------------------------------------------------------------

/// Events `(cell, seq)` as decision `tx` recorded them: all at its last stamp, each naming every
/// part.
fn decided(memory: &Memory, members: &[(&str, u64)]) -> Vec<StoredEvent> {
    let found: Vec<StoredEvent> = members.iter().map(|(id, seq)| event(memory, id, *seq)).collect();
    let hlc = found.iter().map(|event| event.meta.stamp()).max().unwrap();
    let parts =
        members.iter().map(|(id, seq)| Span { stream: stream(id), first: *seq, last: *seq });
    let tag = DecisionTag { tx: "tx".into(), hlc, parts: parts.collect() };
    found
        .into_iter()
        .map(|mut event| {
            event.meta.hlc = hlc;
            event.meta.decision = Some(tag.clone());
            event
        })
        .collect()
}

fn control(memory: &Memory, control: Control) {
    memory.deliver(&log("t"), &Message::Control { control }).unwrap();
}

/// Feed log `t` `event`, all the history cell `id` has.
fn feed(memory: &Memory, id: &str, event: StoredEvent) {
    let until = event.seq;
    control(memory, Control::Feed { source: stream(id), event });
    control(memory, Control::FeedEnd { source: stream(id), until, more_after: None });
}

/// Log `t` waiting for `h`'s merge, and a write at each of `cells`, in order.
fn merging(cells: &[&str]) -> Memory {
    let memory = Memory::new(logged());
    memory.set_limits(root_only()).unwrap();
    for (n, id) in ["h"].iter().chain(cells).enumerate() {
        memory.send(&cell(id), &put(&format!("p{n}"), "t", &[])).unwrap();
        memory.advance(1);
    }
    let first = event(&memory, "h", 1);
    feed(&memory, "h", first);
    memory
}

/// Start the merge and run it to its end.
fn merge(memory: &Memory) {
    control(memory, Control::Go { source: stream("h") });
    memory.alarm(&log("t")).unwrap();
    assert!(!memory.read(&log("t")).unwrap().merging);
}

/// Deliver `event` of cell `id` live, as a member of the group of `members`.
fn live(memory: &Memory, id: &str, event: &StoredEvent, marks: Vec<Mark>, members: &[(&str, u64)]) {
    let message = Message::Event { source: stream(id), event: event.clone(), marks, group: None };
    memory.deliver(&log("t"), &grouped(message, members)).unwrap();
}

#[test]
fn a_merged_decision_waits_whole_for_a_members_cause() {
    // b's member comes live, with the group, or from history, without one.
    for from_history in [false, true] {
        let memory = merging(&["c", "a", "b"]);
        let members = [("a", 1), ("b", 1)];
        let events = decided(&memory, &members);
        live(&memory, "a", &events[0], vec![after(&memory, "t", "c", 1)], &members);
        match from_history {
            true => feed(&memory, "b", events[1].clone()),
            false => live(&memory, "b", &events[1], Vec::new(), &members),
        }
        merge(&memory);
        assert_eq!(log_of(&memory, "t"), ["h"], "from history: {from_history}");

        let cause = delivery(&memory, "c", 1, Vec::new());
        assert_eq!(memory.deliver(&log("t"), &cause).unwrap(), Note::Applied);
        assert_eq!(log_of(&memory, "t"), ["h", "c", "a", "b"], "from history: {from_history}");
        memory.settle().unwrap();
        assert_nothing_else_lost(&memory, &["h", "a", "b", "c"]);
    }
}

#[test]
fn a_merged_decision_waits_whole_behind_a_parked_event_of_a_members_source() {
    let memory = merging(&["c", "a", "a", "b"]);
    let members = [("a", 2), ("b", 1)];
    let events = decided(&memory, &members);
    let first = delivery(&memory, "a", 1, vec![after(&memory, "t", "c", 1)]);
    memory.deliver(&log("t"), &first).unwrap();
    live(&memory, "a", &events[0], Vec::new(), &members);
    live(&memory, "b", &events[1], Vec::new(), &members);
    merge(&memory);
    assert_eq!(log_of(&memory, "t"), ["h"]);

    let cause = delivery(&memory, "c", 1, Vec::new());
    assert_eq!(memory.deliver(&log("t"), &cause).unwrap(), Note::Applied);
    assert_eq!(log_of(&memory, "t"), ["h", "c", "a", "a", "b"]);
}

/// A redelivery (its ack was lost) of members the merge parked is not buffered again: taken from
/// the buffer in the batch of their cause, they would lose their group, and a full release could
/// apply one without the other.
#[test]
fn members_a_merge_parked_and_delivered_again_stay_together() {
    let memory = merging(&["c", "w", "a", "b", "x", "y"]);
    memory.set_limits(Limits { merge_rows: 2, ..root_only() }).unwrap();
    let members = [("a", 1), ("b", 1)];
    let events = decided(&memory, &members);
    let marks = vec![after(&memory, "t", "c", 1)];
    memory.deliver(&log("t"), &delivery(&memory, "w", 1, marks.clone())).unwrap();
    live(&memory, "a", &events[0], marks.clone(), &members);
    live(&memory, "b", &events[1], marks.clone(), &members);
    // A later decision, one member of it still on its way, keeps the key merging.
    let later = [("x", 1), ("y", 1)];
    let pair = decided(&memory, &later);
    live(&memory, "x", &pair[0], Vec::new(), &later);
    control(&memory, Control::Go { source: stream("h") });
    memory.alarm(&log("t")).unwrap();
    assert_eq!(log_of(&memory, "t"), ["h"]);
    assert!(memory.read(&log("t")).unwrap().merging);

    live(&memory, "a", &events[0], marks.clone(), &members);
    live(&memory, "b", &events[1], marks, &members);
    live(&memory, "y", &pair[1], Vec::new(), &later);
    memory.deliver(&log("t"), &delivery(&memory, "c", 1, Vec::new())).unwrap();
    memory.settle().unwrap();
    assert!(!memory.read(&log("t")).unwrap().merging);
    assert_eq!(log_of(&memory, "t"), ["h", "c", "x", "y", "w", "a", "b"]);
}

/// History brings a member without its group. If it parked before the live one came, the live one
/// joins it, whether or not it has a cause of its own to wait for.
#[test]
fn a_live_member_joins_one_the_merge_parked_from_history() {
    for waits in [false, true] {
        // b:1 and x:1 are one decision, which waits for c. b:2 waits behind it, and a:1 is the
        // rest of b:2's decision.
        let memory = merging(&["c", "x", "b", "b", "a", "d", "y", "z"]);
        let first = decided(&memory, &[("b", 1), ("x", 1)]);
        let second = decided(&memory, &[("b", 2), ("a", 1)]);
        control(&memory, Control::Feed { source: stream("b"), event: first[0].clone() });
        feed(&memory, "b", second[0].clone());
        let marks = vec![after(&memory, "t", "c", 1)];
        live(&memory, "x", &first[1], marks, &[("b", 1), ("x", 1)]);
        // A later decision, one member of it still on its way, keeps the key merging.
        let later = [("y", 1), ("z", 1)];
        let pair = decided(&memory, &later);
        live(&memory, "y", &pair[0], Vec::new(), &later);
        control(&memory, Control::Go { source: stream("h") });
        memory.alarm(&log("t")).unwrap();
        let parked = memory.object_query(&log("t"), "SELECT 1 FROM gesta_parked").unwrap();
        assert_eq!(parked.len(), 3, "b:1 and x:1, and b:2 behind them");

        let marks = if waits { vec![after(&memory, "t", "d", 1)] } else { Vec::new() };
        live(&memory, "a", &second[1], marks, &[("b", 2), ("a", 1)]);
        live(&memory, "z", &pair[1], Vec::new(), &later);
        memory.alarm(&log("t")).unwrap();
        assert!(!memory.read(&log("t")).unwrap().merging, "the merge does not wait for b:2");
        assert_eq!(log_of(&memory, "t"), ["h", "y", "z"], "waits: {waits}");

        memory.deliver(&log("t"), &delivery(&memory, "c", 1, Vec::new())).unwrap();
        let mut expected = vec!["h", "y", "z", "c", "b", "x"];
        if waits {
            assert_eq!(log_of(&memory, "t"), expected, "b:2 waits for a's cause");
            memory.deliver(&log("t"), &delivery(&memory, "d", 1, Vec::new())).unwrap();
            expected.push("d");
        }
        expected.extend(["a", "b"]);
        assert_eq!(log_of(&memory, "t"), expected, "waits: {waits}");
    }
}

/// A member dead-lettered on its way takes the rest with it, though the rest waits for nothing.
#[test]
fn a_merged_decision_is_given_up_whole_when_a_member_is_dead() {
    let memory = merging(&["a", "b"]);
    let members = [("a", 1), ("b", 1)];
    let events = decided(&memory, &members);
    let error = "refused".to_string();
    let skipped = Message::Skipped { source: stream("a"), seq: 1, error, projection: None };
    memory.deliver(&log("t"), &skipped).unwrap();
    live(&memory, "b", &events[1], Vec::new(), &members);
    merge(&memory);
    assert_eq!(log_of(&memory, "t"), ["h"]);
    assert_eq!(memory.dead_letters(&log("t")).unwrap().len(), 1);
}

/// A member whose cause is dead takes the rest of its decision with it, also once a later event
/// of the cause's source has been applied.
#[test]
fn a_merged_decision_is_given_up_whole_when_a_members_cause_is_dead() {
    for passed in [false, true] {
        let memory = merging(&["c", "c", "a", "b"]);
        // One entry per transaction: the decision's applies nothing else.
        memory.set_limits(Limits { merge_rows: 1, ..root_only() }).unwrap();
        let members = [("a", 1), ("b", 1)];
        let events = decided(&memory, &members);
        let error = "refused".to_string();
        let skipped = Message::Skipped { source: stream("c"), seq: 1, error, projection: None };
        memory.deliver(&log("t"), &skipped).unwrap();
        if passed {
            memory.deliver(&log("t"), &delivery(&memory, "c", 2, Vec::new())).unwrap();
        }
        live(&memory, "a", &events[0], Vec::new(), &members);
        live(&memory, "b", &events[1], vec![after(&memory, "t", "c", 1)], &members);
        merge(&memory);
        let applied = if passed { vec!["h", "c"] } else { vec!["h"] };
        assert_eq!(log_of(&memory, "t"), applied);
        assert_eq!(memory.dead_letters(&log("t")).unwrap().len(), 2, "passed: {passed}");
        let parked = memory.object_query(&log("t"), "SELECT 1 FROM gesta_parked").unwrap();
        assert!(parked.is_empty());
    }
}

/// Most decisions wait for nothing: the merge applies them without parking a row.
#[test]
fn a_merged_decision_that_waits_for_nothing_is_never_parked() {
    let memory = merging(&["a", "b"]);
    let events = decided(&memory, &[("a", 1), ("b", 1)]);
    for (id, event) in ["a", "b"].into_iter().zip(events) {
        feed(&memory, id, event);
    }
    merge(&memory);
    assert_eq!(log_of(&memory, "t"), ["h", "a", "b"]);
    let tables = "SELECT name FROM sqlite_master WHERE name = 'gesta_parked'";
    assert!(memory.object_query(&log("t"), tables).unwrap().is_empty(), "no parking tables");
}

/// A member dead-lettered on its way, then fed from history after all, is not a dead member.
#[test]
fn a_merged_decision_is_applied_though_a_member_was_skipped_before_history_brought_it() {
    for waits in [false, true] {
        let memory = merging(&["c", "a", "b"]);
        let events = decided(&memory, &[("a", 1), ("b", 1)]);
        let error = "refused".to_string();
        let skipped = Message::Skipped { source: stream("a"), seq: 1, error, projection: None };
        memory.deliver(&log("t"), &skipped).unwrap();
        feed(&memory, "a", events[0].clone());
        let marks = if waits { vec![after(&memory, "t", "c", 1)] } else { Vec::new() };
        live(&memory, "b", &events[1], marks, &[("a", 1), ("b", 1)]);
        merge(&memory);
        let cause = delivery(&memory, "c", 1, Vec::new());
        memory.deliver(&log("t"), &cause).unwrap();
        let mut applied = log_of(&memory, "t");
        applied.sort();
        assert_eq!(applied, ["a", "b", "c", "h"], "waits: {waits}");
        assert!(memory.dead_letters(&log("t")).unwrap().is_empty(), "waits: {waits}");
    }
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
    let why = "Cell/poison:1: panicked: poisoned after []";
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
