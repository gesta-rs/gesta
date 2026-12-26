//! A consumer that refuses an event can quote it in its error. Once a rewrite or a delete has
//! ended and what it sent has arrived, no error anywhere quotes what it erased.

use gesta_core::{
    Address, Aggregate, Binding, Combine, Command, Compaction, Control, Cx, Effects, Envelope,
    Event, Handler, Handles, Keys, LaneEvent, Mark, Message, Model, ObjectKind, Policy, PolicyOf,
    Projection, ProjectionOf, RecallOf, Recalled, Rewrite, RewriteOf, Rewritten, RollUp, SendMeta,
    Sql, Steps, Stored, StreamId, View, ViewOf, When, bindings::Sqlite, directory::partition_of,
    saga,
};
use gesta_host::{
    CommandRequest, DeadLetter, HostError, ItemOutcome, Lane, LaneReport, Limits, Note, Object,
    RewriteRequest, RewriteResponse, SealKeys, SqlConn, SqlValue,
    compaction::{Discard, Recall},
    handlers::{Entry, HandlerOf, Handlers, RecallHandlerOf, RewriteEntry, SinkError},
};
use gesta_memory::{Bounds, Crash, Explorer, Faults, JournalEntry, Memory, SqliteConn, Story};
use serde::{Deserialize, Serialize};
use serde_json::json;

const DB: Binding<Sqlite> = Binding::new("DB");
const MINUTE: u64 = 60_000;

/// What every consumer here refuses, quoting the entry.
const SECRET: &str = "secret";

struct Diary;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Written {
    text: String,
}

impl Event for Written {
    fn kind(&self) -> &'static str {
        "Written"
    }
}

impl Aggregate for Diary {
    const NAME: &'static str = "Diary";
    type State = Vec<String>;
    type Event = Written;

    fn initial() -> Vec<String> {
        Vec::new()
    }

    fn evolve(state: &mut Vec<String>, event: &Written) {
        state.push(event.text.clone());
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Write {
    text: String,
}

impl Command for Write {
    const NAME: &'static str = "Write";
    type Reply = ();
    type Rejection = ();
}

impl Handles<Write> for Diary {
    fn decide(_: &Vec<String>, command: &Write, _: &Cx<'_>) -> Result<Vec<Written>, ()> {
        Ok(vec![Written { text: command.text.clone() }])
    }

    fn reply(_: &Vec<String>, _: &[Written]) {}
}

/// Sets a timer that recites the diary.
#[derive(Debug, Serialize, Deserialize)]
struct Remind {}

impl Command for Remind {
    const NAME: &'static str = "Remind";
    type Reply = ();
    type Rejection = ();
}

impl Handles<Remind> for Diary {
    fn decide(_: &Vec<String>, _: &Remind, cx: &Cx<'_>) -> Result<Vec<Written>, ()> {
        cx.schedule_self(When::After(1_000), Recite {});
        Ok(Vec::new())
    }

    fn reply(_: &Vec<String>, _: &[Written]) {}
}

/// Panics at a diary with a secret entry.
#[derive(Debug, Serialize, Deserialize)]
struct Recite {}

impl Command for Recite {
    const NAME: &'static str = "Recite";
    type Reply = ();
    type Rejection = ();
}

impl Handles<Recite> for Diary {
    fn decide(state: &Vec<String>, _: &Recite, _: &Cx<'_>) -> Result<Vec<Written>, ()> {
        assert!(!state.iter().any(|text| text.contains(SECRET)), "cannot recite {state:?}");
        Ok(Vec::new())
    }

    fn reply(_: &Vec<String>, _: &[Written]) {}
}

/// Blanks the secret out of each entry.
struct Blank;

impl Rewrite for Blank {
    const NAME: &'static str = "Blank";
    type Of = Diary;
    type Input = ();

    fn rewrite(event: &Stored<'_, Diary>, (): &()) -> Rewritten<Written> {
        match event.event() {
            Ok(Written { text }) if text.contains(SECRET) => {
                Rewritten::Replace(Written { text: text.replace(SECRET, "***") })
            }
            _ => Rewritten::Keep,
        }
    }
}

/// Panics at a secret entry, so it always fails.
struct Tear;

impl Rewrite for Tear {
    const NAME: &'static str = "Tear";
    type Of = Diary;
    type Input = ();

    fn rewrite(event: &Stored<'_, Diary>, (): &()) -> Rewritten<Written> {
        if let Ok(Written { text }) = event.event() {
            assert!(!text.contains(SECRET), "cannot tear {text}");
        }
        Rewritten::Keep
    }
}

/// Every entry at one key, which panics at a secret one.
struct Shelf;

impl View for Shelf {
    const NAME: &'static str = "Shelf";
    type State = u64;

    fn initial(_: &str) -> u64 {
        0
    }
}

impl ViewOf<Diary> for Shelf {
    fn keys(_: &Envelope<Written>) -> Keys {
        Keys::one("all")
    }

    fn evolve(count: &mut u64, e: &Envelope<Written>) {
        assert!(!e.event.text.contains(SECRET), "cannot shelve {}", e.event.text);
        *count += 1;
    }
}

/// Every entry at one key, which panics at a torn one, quoting those before it.
struct Album;

impl View for Album {
    const NAME: &'static str = "Album";
    type State = Vec<String>;

    fn initial(_: &str) -> Vec<String> {
        Vec::new()
    }
}

impl ViewOf<Diary> for Album {
    fn keys(_: &Envelope<Written>) -> Keys {
        Keys::one("all")
    }

    fn evolve(entries: &mut Vec<String>, e: &Envelope<Written>) {
        assert!(!e.event.text.contains("torn"), "cannot paste after {entries:?}");
        entries.push(e.event.text.clone());
    }
}

impl Combine for Album {
    fn combine(_: &str, parts: &[Vec<String>]) -> Vec<String> {
        parts.concat()
    }
}

/// Hears every entry, whoever wrote it, and panics at a torn one, quoting those before it.
struct Digest;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Heard {
    entries: Vec<String>,
}

#[saga(state = Heard)]
impl Digest {
    #[keys(Diary)]
    fn key(_: &Envelope<Written>) -> Keys {
        Keys::one("all")
    }

    #[start(Diary)]
    fn first(e: &Envelope<Written>, _: &mut Steps) -> Option<Heard> {
        Some(Heard { entries: vec![e.event.text.clone()] })
    }

    #[on(Diary)]
    fn next(heard: &mut Heard, e: &Envelope<Written>, _: &mut Steps) {
        assert!(!e.event.text.contains("torn"), "cannot digest after {:?}", heard.entries);
        heard.entries.push(e.event.text.clone());
    }
}

/// Follows each entry of diary `a` with one of diary `b` that quotes nothing: at the [`Shelf`], it
/// waits for the entry it follows.
struct Follower;

impl Policy for Follower {
    const NAME: &'static str = "Follower";
}

impl PolicyOf<Diary> for Follower {
    fn keys(e: &Envelope<Written>) -> Keys {
        match e.stream.id.as_str() {
            "a" => Keys::one("f"),
            _ => Keys::none(),
        }
    }

    fn react(_: &Envelope<Written>, effects: &mut Effects) {
        effects.send::<Diary, Write>("b", Write { text: "a follow-up".into() });
    }
}

/// Refuses every entry of diary `a` in its own words: a policy that panics.
struct Critic;

impl Policy for Critic {
    const NAME: &'static str = "Critic";
}

impl PolicyOf<Diary> for Critic {
    fn keys(_: &Envelope<Written>) -> Keys {
        Keys::one("c")
    }

    fn react(e: &Envelope<Written>, _: &mut Effects) {
        assert!(!e.event.text.contains(SECRET), "cannot review {}", e.event.text);
    }
}

/// A table SQLite refuses a secret entry of with `bad JSON path: '...'`, which quotes it.
struct Index;

impl Projection for Index {
    const NAME: &'static str = "Index";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = DB;
    const SETUP: &'static [&'static str] = &[
        "CREATE TABLE IF NOT EXISTS entries (diary TEXT NOT NULL, seq INTEGER NOT NULL, at TEXT)",
    ];
}

impl ProjectionOf<Diary> for Index {
    fn project(e: &Envelope<Written>, sql: &mut Sql) {
        sql.exec(
            "INSERT INTO entries (diary, seq, at) VALUES (?1, ?2,
                 CASE WHEN ?3 LIKE '%sec' || 'ret%' THEN json_extract('{}', ?3) END)",
            [e.stream.id.as_str().into(), e.seq.into(), e.event.text.as_str().into()],
        );
    }
}

impl RewriteOf<Diary> for Index {
    fn rewrite(_: &Envelope<Written>, _: Option<&Envelope<Written>>, _: &mut Sql) {}
}

impl RecallOf<Diary> for Index {
    fn recall(_: &StreamId, _: u64, _: &Recalled<'_>, _: &mut Sql) {}
}

/// A store whose handler refuses a secret entry, quoting it.
struct Press;

impl Handler for Press {
    const NAME: &'static str = "Press";
}

struct Printer;

impl HandlerOf<Diary> for Printer {
    type For = Press;

    async fn write(&self, batch: &[Entry<Written>]) -> Result<(), SinkError> {
        match batch.iter().find(|entry| entry.envelope.event.text.contains(SECRET)) {
            Some(entry) => {
                Err(SinkError::Refused(format!("cannot print {}", entry.envelope.event.text)))
            }
            None => Ok(()),
        }
    }

    async fn rewrite(&self, _: &[RewriteEntry<Written>]) -> Result<(), SinkError> {
        Ok(())
    }
}

impl RecallHandlerOf<Diary> for Printer {
    async fn recall(&self, _: &Recall<'_>) -> Result<(), SinkError> {
        Ok(())
    }
}

/// Panics at a diary with a secret entry.
struct Abridge;

impl Compaction for Abridge {
    const NAME: &'static str = "Abridge";
    type Of = Diary;

    fn roll_up(state: &Vec<String>, _: &RollUp<'_>) -> Vec<Written> {
        assert!(!state.iter().any(|text| text.contains(SECRET)), "cannot abridge {state:?}");
        state.iter().map(|text| Written { text: text.clone() }).collect()
    }
}

/// Rolls a diary up into the entries it has, whatever they say.
struct Condense;

impl Compaction for Condense {
    const NAME: &'static str = "Condense";
    type Of = Diary;

    fn roll_up(state: &Vec<String>, _: &RollUp<'_>) -> Vec<Written> {
        state.iter().map(|text| Written { text: text.clone() }).collect()
    }
}

/// How a test erases the secret entries of diary `a`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Erase {
    Rewrite,
    Delete,
}

const BOTH: [Erase; 2] = [Erase::Rewrite, Erase::Delete];

fn diaries() -> gesta_core::ModelBuilder {
    Model::builder("Test")
        .aggregate::<Diary>(|a| {
            a.handles::<Write>().handles::<Remind>().handles::<Recite>().deletable()
        })
        .rewrite::<Blank>()
        .rewrite::<Tear>()
}

/// Every message gets one attempt.
fn memory(model: Model) -> Memory {
    let memory = Memory::new(model);
    memory.set_limits(Limits { max_attempts: 1, ..Limits::default() }).unwrap();
    memory
}

fn diary(id: &str) -> Address {
    Address::aggregate("Diary", id)
}

fn command(name: &str, id: &str, payload: serde_json::Value) -> CommandRequest {
    let meta = SendMeta { command_id: id.into(), ..SendMeta::default() };
    CommandRequest { command: name.into(), payload, meta }
}

fn write(memory: &Memory, id: &str, command_id: &str, text: &str) {
    let request = command("Write", command_id, json!({ "text": text }));
    memory.send(&diary(id), &request).unwrap();
}

fn request(how: Erase) -> RewriteRequest {
    let rewrite = match how {
        Erase::Rewrite => "Blank",
        Erase::Delete => gesta_core::DELETE_REWRITE,
    };
    RewriteRequest { rewrite: rewrite.into(), input: json!(null), id: "e1".into() }
}

/// Erase diary `a`'s secret, and let everything that sends arrive. It takes background steps if
/// the diary has removed events.
fn erase(memory: &Memory, how: Erase) {
    memory.rewrite(&diary("a"), &request(how)).unwrap();
    memory.settle_for(10 * MINUTE).unwrap();
    let answer = memory.rewrite(&diary("a"), &request(how)).unwrap();
    assert!(matches!(answer, RewriteResponse::Done { .. }), "{how:?}: {answer:?}");
}

/// The errors of the dead letters `at` holds.
fn errors(memory: &Memory, at: &Address) -> Vec<String> {
    let dead: Vec<DeadLetter> = memory.dead_letters(at).unwrap();
    dead.into_iter().map(|letter| letter.error).collect()
}

fn nowhere(memory: &Memory, how: Erase) {
    assert_eq!(memory.find(SECRET).unwrap(), Vec::<String>::new(), "{how:?}");
}

/// What a view key or a saga keeps to itself leaves this at the source.
const IN_LOG: &str = "refused: see the Worker's log";

/// Why view keys and sagas refused events, as the Worker would log it.
fn logged(memory: &Memory) -> Vec<String> {
    let refused = |entry| match entry {
        JournalEntry::Refused { object, reason } => Some(format!("{object} refused {reason}")),
        _ => None,
    };
    memory.journal().into_iter().filter_map(refused).collect()
}

/// The log has the error; the key is told that it will never apply the event; and what waits on
/// the event dies at the key.
#[test]
fn a_view_key_that_refused_an_event_quotes_nothing_once_it_is_erased() {
    for how in BOTH {
        let model = diaries()
            .view::<Shelf>(|v| v.of::<Diary>())
            .policy::<Follower>(|p| p.of::<Diary>().sends::<Diary, Write>())
            .build()
            .unwrap();
        let memory = memory(model);
        write(&memory, "a", "1", "a secret entry");
        memory.settle_for(10 * MINUTE).unwrap();
        assert_eq!(errors(&memory, &diary("a")), [IN_LOG]);
        let why = "Test.view:Shelf/all refused Diary/a:1: panicked: cannot shelve a secret entry";
        assert_eq!(logged(&memory), [why]);
        let shelf = Address::new(ObjectKind::View, "Shelf", "all");
        assert_eq!(errors(&memory, &shelf).len(), 1, "the follow-up waited on it");
        erase(&memory, how);
        nowhere(&memory, how);
    }
}

#[test]
fn a_policy_that_refused_an_event_quotes_nothing_once_it_is_erased() {
    for how in BOTH {
        let memory = memory(diaries().policy::<Critic>(|p| p.of::<Diary>()).build().unwrap());
        write(&memory, "a", "1", "a secret entry");
        memory.settle_for(10 * MINUTE).unwrap();
        assert_eq!(errors(&memory, &diary("a")), ["panicked: cannot review a secret entry"]);
        erase(&memory, how);
        nowhere(&memory, how);
    }
}

/// The third refusal in a row opens the lane's breaker, which the projection's status object shows
/// with its error. The database keeps why each event is missing.
#[test]
fn a_database_that_refused_events_quotes_nothing_once_they_are_erased() {
    for how in BOTH {
        let model =
            diaries().projection::<Index>(|p| p.of::<Diary>().rewrites::<Diary>()).build().unwrap();
        let memory = memory(model);
        for n in 1..=3 {
            write(&memory, "a", &n.to_string(), &format!("secret entry {n}"));
        }
        memory.settle_for(10 * MINUTE).unwrap();
        let dead = errors(&memory, &diary("a"));
        assert!(dead.len() == 3 && dead.iter().all(|error| error.contains(SECRET)), "{dead:?}");
        let status = memory.projection_status("Index").unwrap();
        assert_eq!(status.open, 1, "{status:?}");
        erase(&memory, how);
        nowhere(&memory, how);
    }
}

/// A handler's refusal stops the lane: its error is kept on the entry, on the lane, in the dead
/// letter and at the status object.
#[test]
fn a_store_that_refused_an_event_quotes_nothing_once_it_is_erased() {
    for how in BOTH {
        let model =
            diaries().handler::<Press>(|h| h.of::<Diary>().rewrites::<Diary>()).build().unwrap();
        let handlers = Handlers::new().with::<Diary, _>(Printer);
        let memory = memory(model).with_handlers(handlers).unwrap();
        write(&memory, "a", "1", "a secret entry");
        memory.settle_for(10 * MINUTE).unwrap();
        let status = memory.projection_status("Press").unwrap();
        assert!(status.stopped == 1 && status.lanes[0].error.contains(SECRET), "{status:?}");
        erase(&memory, how);
        nowhere(&memory, how);
        // It is stopped still, and a replay hands the store the entry as it now is.
        let status = memory.projection_status("Press").unwrap();
        assert_eq!((status.stopped, status.lanes[0].seq), (1, Some(1)), "{status:?}");
        memory.replay("Press", &StreamId::new("Diary", "a")).unwrap();
        memory.settle_for(10 * MINUTE).unwrap();
        assert_eq!(memory.projection_status("Press").unwrap().stopped, 0);
    }
}

/// A roll-up that fails is not tried again until as many events have followed, and the instance
/// keeps why.
#[test]
fn a_compaction_that_failed_quotes_nothing_once_the_events_are_erased() {
    for how in BOTH {
        let model = diaries().compaction::<Abridge>(|c| c.after_events(2)).build().unwrap();
        let memory = memory(model);
        write(&memory, "a", "1", "a secret entry");
        write(&memory, "a", "2", "another entry");
        memory.settle_for(10 * MINUTE).unwrap();
        let status = memory.compaction_status(&diary("a")).unwrap();
        assert!(status.error.as_ref().is_some_and(|error| error.contains(SECRET)), "{status:?}");
        erase(&memory, how);
        nowhere(&memory, how);
    }
}

/// A timer is decided against the state, which its panic can quote.
#[test]
fn a_timer_that_failed_quotes_nothing_once_the_events_are_erased() {
    for how in BOTH {
        let memory = memory(diaries().build().unwrap());
        write(&memory, "a", "1", "a secret entry");
        memory.send(&diary("a"), &command("Remind", "2", json!({}))).unwrap();
        memory.advance(2_000);
        memory.settle_for(10 * MINUTE).unwrap();
        let dead = errors(&memory, &diary("a"));
        assert!(dead.len() == 1 && dead[0].contains(SECRET), "{dead:?}");
        erase(&memory, how);
        nowhere(&memory, how);
    }
}

/// The entry a key refused is not the one that is erased, and its dead letter keeps it.
#[test]
fn an_error_about_an_event_that_stays_quotes_nothing_of_one_erased() {
    let memory = memory(diaries().view::<Album>(|v| v.of::<Diary>()).build().unwrap());
    write(&memory, "a", "1", "a secret entry");
    write(&memory, "a", "2", "a torn entry");
    memory.settle_for(10 * MINUTE).unwrap();
    assert_eq!(errors(&memory, &diary("a")), [IN_LOG]);
    erase(&memory, Erase::Rewrite);
    nowhere(&memory, Erase::Rewrite);
    let dead = memory.dead_letters(&diary("a")).unwrap();
    let event = &dead[0].message["event"];
    assert_eq!((&event["seq"], &event["payload"]["text"]), (&json!(2), &json!("a torn entry")));
    assert_eq!(dead[0].error, "left out: the history was rewritten since");
}

// ---------------------------------------------------------------------------------------------
// What refuses diary `b`'s event quotes diary `a`'s: a key or a saga that hears both.
// ---------------------------------------------------------------------------------------------

/// A diary whose events reach the same one of two partitions as diary `a`'s.
fn beside_a() -> String {
    let of = |id: &str| partition_of(&StreamId::new("Diary", id), 2);
    ('b'..='z').map(String::from).find(|id| of(id) == of("a")).unwrap()
}

/// Write a secret entry in diary `a`, then a torn one in diary `other`, which is refused.
fn tear(memory: &Memory, other: &str) {
    write(memory, "a", "1", "a secret entry");
    memory.settle_for(MINUTE).unwrap();
    write(memory, other, "1", "a torn entry");
    memory.settle_for(MINUTE).unwrap();
    assert_eq!(errors(memory, &diary(other)), [IN_LOG]);
    let logged = logged(memory);
    assert!(logged.len() == 1 && logged[0].contains(r#"after ["a secret entry"]"#), "{logged:?}");
}

#[test]
fn a_view_key_that_refused_one_diary_quotes_nothing_erased_from_another() {
    for how in BOTH {
        let memory = memory(diaries().view::<Album>(|v| v.of::<Diary>()).build().unwrap());
        tear(&memory, "b");
        erase(&memory, how);
        nowhere(&memory, how);
    }
}

#[test]
fn a_partition_that_refused_one_diary_quotes_nothing_erased_from_another() {
    for how in BOTH {
        let model = diaries().view::<Album>(|v| v.of::<Diary>().unordered().split(2));
        let memory = memory(model.build().unwrap());
        tear(&memory, &beside_a());
        erase(&memory, how);
        nowhere(&memory, how);
    }
}

/// Diary `b`'s entry is a harmless one. Applying it releases diary `a`'s, which waited for it, and
/// that is the one the key refuses.
#[test]
fn a_key_that_refused_what_an_event_released_quotes_nothing_once_that_is_erased() {
    for how in BOTH {
        let memory = memory(diaries().view::<Shelf>(|v| v.of::<Diary>()).build().unwrap());
        write(&memory, "a", "1", "a secret entry");
        write(&memory, "b", "1", "an entry");
        let first = |id| memory.events(&StreamId::new("Diary", id)).unwrap().remove(0);
        let cause = Mark {
            target: Mark::view_target("Shelf", "all"),
            source: StreamId::new("Diary", "b"),
            seq: 1,
            hlc: first("b").meta.stamp(),
        };
        let waiting = Message::Event {
            source: StreamId::new("Diary", "a"),
            event: first("a"),
            marks: vec![cause],
            group: None,
        };
        let shelf = Address::view("Shelf", "all");
        assert_eq!(memory.deliver(&shelf, &waiting).unwrap(), Note::Parked);
        memory.settle_for(MINUTE).unwrap();
        // The key held `a`'s, so it gives that one up itself. `b`'s is applied.
        assert_eq!(errors(&memory, &shelf), [IN_LOG]);
        assert!(errors(&memory, &diary("b")).is_empty(), "b's entry was not refused");
        erase(&memory, how);
        nowhere(&memory, how);
    }
}

/// The key heard events that diary `a` has since removed: it is told of the rewrite by a recall.
#[test]
fn a_key_that_is_recalled_quotes_nothing_erased_from_another_diary() {
    for how in BOTH {
        let model = diaries()
            .view::<Album>(|v| v.of::<Diary>())
            .compaction::<Condense>(|c| c.after_events(2))
            .build()
            .unwrap();
        let handlers = Handlers::new().keeper::<Condense, _>(Discard);
        let memory = memory(model).with_handlers(handlers).unwrap();
        write(&memory, "a", "1", "a secret entry");
        write(&memory, "a", "2", "another entry");
        memory.settle_for(10 * MINUTE).unwrap();
        let removed = memory.compaction_status(&diary("a")).unwrap();
        assert!(removed.floor > 0 && removed.holders > 0, "{removed:?}");
        write(&memory, "b", "1", "a torn entry");
        memory.settle_for(MINUTE).unwrap();
        assert_eq!(errors(&memory, &diary("b")), [IN_LOG]);
        erase(&memory, how);
        nowhere(&memory, how);
    }
}

/// A saga is not told of rewrites, and its state keeps what it heard. No diary does.
#[test]
fn a_saga_that_refused_one_diary_leaves_nothing_of_another_at_it() {
    for how in BOTH {
        let memory = memory(diaries().saga::<Digest>(Digest::wire).build().unwrap());
        tear(&memory, "b");
        erase(&memory, how);
        let mut found = memory.find(SECRET).unwrap();
        found.retain(|place| place.starts_with("Test.agg:"));
        assert_eq!(found, Vec::<String>::new(), "{how:?}");
    }
}

/// A dead letter fails a story, which prints what the Worker would log.
#[test]
#[should_panic(expected = "Test.view:Shelf/all refused Diary/a:1: panicked: cannot shelve")]
fn a_story_says_why_a_view_refused_an_event() {
    let text = || "a secret entry".to_string();
    Story::new(diaries().view::<Shelf>(|v| v.of::<Diary>()).build().unwrap())
        .when::<Diary, Write>("a", Write { text: text() })
        .then_reply(())
        .then_events::<Diary>("a", [Written { text: text() }]);
}

/// Who withholds a reason, and what stays as it is: an error the sender retries, one that names
/// only the model, and what a policy or an aggregate says.
#[test]
fn only_an_object_that_folds_several_instances_withholds_its_reason() {
    let model = diaries()
        .view::<Album>(|v| v.of::<Diary>().unordered().split(2))
        .view::<Shelf>(|v| v.of::<Diary>())
        .policy::<Critic>(|p| p.of::<Diary>())
        .saga::<Digest>(Digest::wire)
        .build()
        .unwrap();
    let model = std::sync::Arc::new(model);
    let memory = Memory::new(diaries().build().unwrap());
    write(&memory, "b", "1", "a torn entry");
    let source = StreamId::new("Diary", "b");
    let event = memory.events(&source).unwrap().remove(0);
    let live = Message::Event {
        source: source.clone(),
        event: event.clone(),
        marks: Vec::new(),
        group: None,
    };
    // A backfill's, to a key that has merged already.
    let late = Message::Control { control: Control::Feed { source: source.clone(), event } };
    let skipped = Message::Skipped { source, seq: 1, error: String::new(), projection: None };
    let panicked = HostError::Panicked("at a secret entry".into());
    let answer = |at: &Address, message: &Message, error: &HostError| {
        let refusal = Object::new(model.clone(), at.clone()).unwrap().refusal(message, error);
        let ItemOutcome::Failed { error, retryable, .. } = refusal.outcome else { panic!() };
        (error, retryable, refusal.withheld)
    };

    let part = Address::part("Album", 0, "all");
    let shelf = Address::view("Shelf", "all");
    let saga = Address::new(ObjectKind::Saga, "Digest", "all");
    for at in [&part, &shelf, &saga] {
        for (message, what) in [
            (&live, "Diary/b:1"),
            (&late, "Diary/b:1"),
            (&skipped, "word that Diary/b:1 was dead-lettered"),
        ] {
            let withheld = Some(format!("{what}: panicked: at a secret entry"));
            assert_eq!(answer(at, message, &panicked), (IN_LOG.into(), false, withheld), "{at}");
        }
        let full = HostError::StorageFull { size: 2, budget: 1 };
        assert_eq!(answer(at, &live, &full), (full.to_string(), true, None), "{at}");
        let object = at.object_name("Test");
        let wrong = HostError::WrongMessage { object, message: "a command" };
        assert_eq!(answer(at, &live, &wrong), (wrong.to_string(), false, None), "{at}");
    }
    for at in [Address::new(ObjectKind::Policy, "Critic", "c"), diary("a")] {
        assert_eq!(answer(&at, &live, &panicked), (panicked.to_string(), false, None), "{at}");
    }
}

/// Diary `b`'s refusal and diary `a`'s erasure in other orders, with a fault or a crash.
#[test]
fn whenever_a_key_refuses_an_event_it_quotes_nothing_erased_from_another() {
    for how in BOTH {
        let explored = Explorer::new(diaries().view::<Album>(|v| v.of::<Diary>()).build().unwrap())
            .limits(Limits { segment_rows: 1, refold_pages: 1, ..Limits::default() })
            .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 400 })
            .walks(100, Bounds { deviations: 6, faults: 1, crashes: 1, depth: 400 })
            .fingerprint(|_| Ok(serde_json::Value::Null))
            .check(|memory| match memory.find(SECRET).unwrap() {
                left if left.is_empty() => Ok(()),
                left => Err(format!("left {left:?}")),
            })
            .explore(|world| {
                let memory = world.memory();
                write(memory, "a", "1", "a secret entry");
                memory.settle().unwrap();
                world
                    .send(&diary("b"), &command("Write", "1", json!({ "text": "a torn entry" })))
                    .unwrap();
                world.rewrite(&diary("a"), &request(how)).unwrap();
            })
            .unwrap_or_else(|failure| panic!("{how:?}: {failure}"));
        println!("{how:?}: {explored}");
    }
}

/// A rewrite that failed keeps its error for a sender that asks again, until one succeeds.
#[test]
fn the_error_of_a_rewrite_that_failed_goes_with_what_it_quotes() {
    for how in BOTH {
        // It panics past the page the request itself rewrites, which would only answer 500.
        let memory = Memory::new(diaries().build().unwrap());
        memory.set_limits(Limits { segment_rows: 1, ..Limits::default() }).unwrap();
        for (n, text) in ["an entry", "another entry", "a secret entry"].iter().enumerate() {
            write(&memory, "a", &n.to_string(), text);
        }
        let tear = RewriteRequest { rewrite: "Tear".into(), input: json!(null), id: "t1".into() };
        let failed = |expected: &str| {
            let answer = memory.rewrite(&diary("a"), &tear).unwrap();
            let RewriteResponse::Failed { error, .. } = answer else { panic!("{answer:?}") };
            assert!(error.contains(expected), "{error}");
        };
        let answer = memory.rewrite(&diary("a"), &tear).unwrap();
        assert!(matches!(answer, RewriteResponse::Accepted { .. }), "{answer:?}");
        memory.settle_for(10 * MINUTE).unwrap();
        failed("cannot tear a secret entry");
        memory.set_limits(Limits::default()).unwrap();
        erase(&memory, how);
        nowhere(&memory, how);
        failed("a handler panicked");
    }
}

/// The status object may hear the report a rewrite replaced after the one that replaced it: the
/// source gave up on the first call, which arrives in the end.
#[test]
fn a_report_that_arrives_after_the_one_that_replaced_it_changes_nothing() {
    let model = diaries().handler::<Press>(|h| h.of::<Diary>().rewrites::<Diary>());
    let handlers = Handlers::new().with::<Diary, _>(Printer);
    let memory = memory(model.build().unwrap()).with_handlers(handlers).unwrap();
    write(&memory, "a", "1", "a secret entry");
    memory.settle_for(10 * MINUTE).unwrap();
    let lane = memory.projection_status("Press").unwrap().lanes.remove(0);
    erase(&memory, Erase::Rewrite);
    let report = |error: &str, at| Message::Lane {
        projection: "Press".into(),
        source: lane.stream.clone(),
        lane: lane.lane.clone(),
        event: LaneEvent::Stopped { seq: 1, error: error.into() },
        at,
    };
    let status = Address::projection("Press");
    memory.deliver(&status, &report(&lane.error, lane.since)).unwrap();
    nowhere(&memory, Erase::Rewrite);
    memory.deliver(&status, &report("the store is full", lane.since + 1)).unwrap();
    assert_eq!(memory.projection_status("Press").unwrap().lanes[0].error, "the store is full");
}

// ---------------------------------------------------------------------------------------------
// A failure that comes late: what was sent before the rewrite fails during it, or after.
// ---------------------------------------------------------------------------------------------

/// Diary `a`, driven a transaction at a time. A rewrite takes a step for each row.
struct Driven {
    db: SqliteConn,
    diary: Object,
}

impl Driven {
    fn new(model: Model) -> Self {
        let model = std::sync::Arc::new(model);
        let limits = Limits { segment_rows: 1, ..Limits::default() };
        let driven = Self {
            db: SqliteConn::open_in_memory().unwrap(),
            diary: Object::new(model, diary("a")).unwrap().with_limits(limits),
        };
        for (id, text) in [("1", "a secret entry"), ("2", "another entry")] {
            let sent = command("Write", id, json!({ "text": text }));
            driven.diary.handle(&driven.db, &sent, 1).unwrap();
        }
        driven
    }

    /// The lane to `target`, as the next drain would send it.
    fn lane(&self, target: &str) -> Lane {
        let lanes = self.diary.plan_drain(&self.db, 1).unwrap().value.lanes;
        lanes.into_iter().find(|lane| lane.target == target).unwrap()
    }

    /// The first message of `lane` fails.
    fn fail(&self, lane: &Lane, error: &str, retryable: bool) {
        let failed = ItemOutcome::Failed { error: error.into(), retryable, defer: None };
        let report = LaneReport::from_outcomes(lane, &[failed]);
        self.diary.complete_drain(&self.db, &[report], 1).unwrap();
    }

    fn erase(&self, how: Erase) {
        self.diary.rewrite(&self.db, &request(how), &SealKeys::default(), 1).unwrap();
    }

    /// Take the next step of the rewrite. Whether there was one.
    fn step(&self) -> bool {
        let active = "SELECT 1 FROM gesta_jobs WHERE name = 'rewrite'";
        let running = !self.db.query(active, &[]).unwrap().is_empty();
        if running {
            self.diary.rewrite_step(&self.db, None, &SealKeys::default(), 1).unwrap();
        }
        running
    }

    /// The tables that hold the secret, but for what tells a handler to erase it: that carries the
    /// old event, and goes once the handler has taken it.
    fn quoting(&self) -> Vec<String> {
        let tables = "SELECT name FROM sqlite_master WHERE type = 'table'";
        let mut found = Vec::new();
        for table in self.db.query(tables, &[]).unwrap() {
            let name = table[0].as_str().unwrap();
            let rows = self.db.query(&format!("SELECT * FROM {name}"), &[]).unwrap();
            let quotes =
                |value: &SqlValue| value.as_str().is_some_and(|text| text.contains(SECRET));
            let other = |row: &&Vec<SqlValue>| {
                let telling = |text: &str| text.starts_with(r#"{"type":"rewrite_sink""#);
                !row.iter().any(|value| value.as_str().is_some_and(telling))
            };
            if rows.iter().filter(other).flatten().any(quotes) {
                found.push(name.to_string());
            }
        }
        found
    }
}

#[test]
fn a_failure_that_comes_at_any_point_of_a_rewrite_quotes_nothing_after_it() {
    let model = || {
        diaries()
            .projection::<Index>(|p| p.of::<Diary>().rewrites::<Diary>())
            .handler::<Press>(|h| h.of::<Diary>().rewrites::<Diary>())
            .build()
            .unwrap()
    };
    for how in BOTH {
        for (target, retryable) in
            [("d1:DB", true), ("d1:DB", false), ("sink:Press", true), ("sink:Press", false)]
        {
            let mut points = 0;
            for before in 0.. {
                let driven = Driven::new(model());
                let sent = driven.lane(target);
                driven.erase(how);
                let taken = (0..before).take_while(|_| driven.step()).count();
                driven.fail(&sent, "cannot store a secret entry", retryable);
                while driven.step() {}
                let at = format!("{how:?}, {target}, retryable: {retryable}, after {taken} steps");
                assert_eq!(driven.quoting(), Vec::<String>::new(), "{at}");
                points += 1;
                if taken < before {
                    break;
                }
            }

            assert!(points > 5, "{how:?}, {target}: {points}");
        }
    }
}

/// What the instance sends once the rewrite has ended fails with its own error.
#[test]
fn a_failure_of_what_was_sent_after_the_rewrite_says_why() {
    let model = diaries().projection::<Index>(|p| p.of::<Diary>().rewrites::<Diary>());
    let driven = Driven::new(model.build().unwrap());
    driven.erase(Erase::Rewrite);
    while driven.step() {}
    driven.fail(&driven.lane("d1:DB"), "the database is full", false);
    assert_eq!(driven.diary.dead_letters(&driven.db).unwrap()[0].error, "the database is full");
}

/// The report of a stopped lane carries its error. One that the status object never took is a
/// dead letter itself, and one that waits is sent as the rewrite left it.
#[test]
fn a_report_that_is_still_at_the_source_quotes_nothing_once_the_event_is_erased() {
    for how in BOTH {
        for taken in [false, true] {
            let model = diaries().handler::<Press>(|h| h.of::<Diary>().rewrites::<Diary>());
            let driven = Driven::new(model.build().unwrap());
            driven.fail(&driven.lane("sink:Press"), "cannot print a secret entry", false);
            let report = driven.lane("Test.proj:Press/status");
            if taken {
                driven.fail(&report, "the status object is away", false);
                assert_eq!(driven.diary.dead_letters(&driven.db).unwrap().len(), 2);
            }
            driven.erase(how);
            while driven.step() {}
            assert_eq!(driven.quoting(), Vec::<String>::new(), "{how:?}, dead: {taken}");
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Every consumer at once, under faults and crashes.
// ---------------------------------------------------------------------------------------------

fn everything() -> Memory {
    let model = diaries()
        .view::<Shelf>(|v| v.of::<Diary>())
        .view::<Album>(|v| v.of::<Diary>())
        .policy::<Follower>(|p| p.of::<Diary>().sends::<Diary, Write>())
        .policy::<Critic>(|p| p.of::<Diary>())
        .projection::<Index>(|p| p.of::<Diary>().rewrites::<Diary>().recalls::<Diary>())
        .handler::<Press>(|h| h.of::<Diary>().rewrites::<Diary>())
        .compaction::<Abridge>(|c| c.after_events(2));
    let handlers = Handlers::new().with_recall::<Diary, _>(Printer).keeper::<Abridge, _>(Discard);
    memory(model.build().unwrap()).with_handlers(handlers).unwrap()
}

/// What tells the store of the rewrite waits behind the entry that stopped its lane, if one did.
/// Faults can stop diary `b`'s as well.
fn replay_press(memory: &Memory) {
    for lane in memory.projection_status("Press").unwrap().lanes {
        memory.replay("Press", &lane.stream).unwrap();
        memory.settle_for(60 * MINUTE).unwrap();
    }
}

fn fill(memory: &Memory) {
    for n in 1..=3 {
        write(memory, "a", &n.to_string(), &format!("secret entry {n}"));
    }
    memory.send(&diary("a"), &command("Remind", "r", json!({}))).unwrap();
    write(memory, "a", "4", "a torn entry");
    write(memory, "b", "1", "a torn entry of its own");
    memory.advance(2_000);
}

/// Deliveries fail and answers are lost before the rewrite, during it and after.
#[test]
fn under_faults_no_error_quotes_what_was_erased() {
    for how in BOTH {
        for seed in 1..=12 {
            let memory = everything();
            memory.set_limits(Limits { max_attempts: 6, ..Limits::default() }).unwrap();
            memory.set_faults(Faults {
                fail_delivery: 0.3,
                lose_ack: 0.3,
                seed,
                ..Faults::default()
            });
            fill(&memory);
            // Some of it is delivered and some is not.
            memory.settle_for(seed * 500).unwrap();
            memory.rewrite(&diary("a"), &request(how)).unwrap();
            memory.settle_for(60 * MINUTE).unwrap();
            memory.set_faults(Faults::default());
            memory.settle_for(60 * MINUTE).unwrap();
            replay_press(&memory);
            assert_eq!(memory.find(SECRET).unwrap(), Vec::<String>::new(), "{how:?}, seed {seed}");
        }
    }
}

/// Crash before and after every background step of an erasure that takes several: each run ends
/// with the errors the uncrashed one left.
fn crash_every_step(how: Erase) {
    let scenario = || {
        let memory = everything();
        let limits = Limits { max_attempts: 1, segment_rows: 2, ..Limits::default() };
        memory.set_limits(limits).unwrap();
        fill(&memory);
        memory.settle_for(10 * MINUTE).unwrap();
        assert!(memory.find(SECRET).unwrap().len() > 8, "every consumer refused it");
        let answer = memory.rewrite(&diary("a"), &request(how)).unwrap();
        assert!(matches!(answer, RewriteResponse::Accepted { .. }), "{answer:?}");
        memory
    };
    let outcome = |memory: &Memory| {
        memory.settle_for(10 * MINUTE).unwrap();
        let status = |name| memory.projection_status(name).unwrap().lanes;
        let dead = |id| errors(memory, &diary(id));
        let found = (dead("a"), dead("b"), status("Index"), status("Press"));
        replay_press(memory);
        nowhere(memory, how);
        found
    };
    let calm = scenario();
    let start = calm.steps();
    let expected = outcome(&calm);
    let steps = calm.steps() - start;
    assert!(steps > 5, "{steps}");
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let memory = scenario();
            memory.crash_at(memory.steps() + step, crash);
            assert_eq!(outcome(&memory), expected, "{how:?}: {crash:?} step {step}");
        }
    }
}

#[test]
fn a_crash_at_any_step_of_a_rewrite_leaves_no_error_that_quotes_what_was_erased() {
    crash_every_step(Erase::Rewrite);
}

#[test]
fn a_crash_at_any_step_of_a_delete_leaves_no_error_that_quotes_what_was_erased() {
    crash_every_step(Erase::Delete);
}
