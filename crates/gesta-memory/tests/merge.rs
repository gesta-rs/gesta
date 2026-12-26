//! The merge path: a view keyed by something other than its source, added after history
//! exists, merges every source's history at each key in stamp order; new instances hold their
//! events until the barrier has passed.

use std::sync::Arc;

use gesta_core::{
    Address, Aggregate, Binding, Command, Control, Cx, Envelope, Event, EventMeta, Handles, Json,
    Keys, Message, Model, SendMeta, StoredEvent, StreamId, View, ViewOf, bindings::BlobStore,
    directory::Shape,
};
use gesta_host::{
    CommandRequest, CommandResponse, Cursor, MergeStep, Object, PullAnswer, RunState,
};
use gesta_memory::{Bounds, Crash, Explorer, Limits, Memory, SqliteConn, World};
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

/// Every event, keyed by the parity of `n`: many counters feed each key. Its state lists
/// `[counter, seq]` in the order applied.
struct Pool;

impl View for Pool {
    const NAME: &'static str = "Pool";
    type State = Vec<(String, u64)>;

    fn initial(_: &str) -> Self::State {
        Vec::new()
    }
}

impl ViewOf<Counter> for Pool {
    fn keys(e: &Envelope<Counted>) -> Keys {
        let Counted::Added { n } = e.event;
        Keys::one(if n % 2 == 0 { "even" } else { "odd" })
    }

    fn evolve(pool: &mut Self::State, e: &Envelope<Counted>) {
        pool.push((e.stream.id.clone(), e.seq));
    }
}

const ARCHIVE: Binding<BlobStore> = Binding::new("ARCHIVE");

/// The counter alone: the build that wrote the history.
fn bare(archive: bool) -> Model {
    let builder = Model::builder("Test");
    let builder = if archive { builder.archive(ARCHIVE) } else { builder };
    builder.aggregate::<Counter>(|a| a.handles::<Add>()).build().unwrap()
}

/// The build that adds the merge view.
fn pooled(archive: bool) -> Model {
    let builder = Model::builder("Test");
    let builder = if archive { builder.archive(ARCHIVE) } else { builder };
    builder
        .aggregate::<Counter>(|a| a.handles::<Add>())
        .view::<Pool>(|v| v.of::<Counter>())
        .build()
        .unwrap()
}

fn counter(id: &str) -> Address {
    Address::aggregate("Counter", id)
}

fn pool(key: &str) -> Address {
    Address::view("Pool", key)
}

/// `Add { n }` with command id `{id}-{n}`.
fn request(id: &str, n: u64) -> CommandRequest {
    let command_id = format!("{id}-{n}");
    CommandRequest {
        command: "Add".into(),
        payload: json!({ "n": n }),
        meta: SendMeta {
            command_id: command_id.clone(),
            correlation_id: command_id,
            ..SendMeta::default()
        },
    }
}

fn add(memory: &Memory, id: &str, n: u64) -> CommandResponse {
    memory.send(&counter(id), &request(id, n)).unwrap()
}

fn world_add(world: &World<'_>, id: &str, n: u64) {
    world.send(&counter(id), &request(id, n)).unwrap();
}

/// Few rows per step and page, and one directory node: pulls happen, walks are short.
fn small() -> Limits {
    Limits {
        discover_rows: 3,
        feed_page: 2,
        merge_rows: 3,
        directory: Shape { depth: 0, leaf: 256 },
        ..Limits::default()
    }
}

/// `counters` counters, each with `each` events, their commits interleaved a millisecond apart:
/// counter `c{i}`'s `j`th event has `n = 10 * j + i`.
fn interleaved(memory: &Memory, counters: u64, each: u64) {
    for j in 1..=each {
        for i in 0..counters {
            add(memory, &format!("c{i}"), 10 * j + i);
            memory.advance(1);
        }
    }
}

/// What each key must hold: the events routed to it, in `(stamp, stream, seq)` order.
fn expected(memory: &Memory, counters: u64) -> (Json, Json) {
    let mut events: Vec<(u64, String, u64, u64)> = Vec::new();
    for i in 0..counters {
        let id = format!("c{i}");
        for event in memory.events(&StreamId::new("Counter", id.as_str())).unwrap() {
            let n = event.payload["n"].as_u64().unwrap();
            events.push((event.meta.stamp(), id.clone(), event.seq, n));
        }
    }
    events.sort();
    let key = |parity: u64| -> Json {
        json!(
            events
                .iter()
                .filter(|(_, _, _, n)| n % 2 == parity)
                .map(|(_, id, seq, _)| (id.clone(), *seq))
                .collect::<Vec<_>>()
        )
    };
    (key(0), key(1))
}

fn state(memory: &Memory, key: &str) -> Json {
    memory.read(&pool(key)).unwrap().state
}

#[test]
fn history_from_many_sources_merges_at_each_key_in_stamp_order() {
    let memory = Memory::new(bare(false));
    memory.set_limits(small()).unwrap();
    interleaved(&memory, 5, 7);
    memory.settle().unwrap();
    let (even, odd) = expected(&memory, 5);

    memory.upgrade(pooled(false));
    assert_eq!(memory.backfill("view:Pool").unwrap().state, RunState::Discovering);
    memory.settle().unwrap();
    assert_eq!(state(&memory, "even"), even);
    assert_eq!(state(&memory, "odd"), odd);
    assert!(!memory.read(&pool("even")).unwrap().merging);

    let status = memory.backfill_status("view:Pool").unwrap();
    assert_eq!(status.state, RunState::Complete, "{status:?}");
    let passes: Vec<(u64, bool)> = status.passes.iter().map(|p| (p.pass, p.go)).collect();
    assert_eq!(passes, vec![(1, false), (2, true)]);
    assert_eq!(status.passes[0].counts.sources, 5);
    assert_eq!(status.passes[0].counts.events, 35);
    // `n = 10j + i`: counter `c{i}` feeds one key, by `i`'s parity. Even merges three
    // counters, odd two.
    assert_eq!(status.passes[0].counts.keys, 5);
    assert_eq!(memory.pending().unwrap(), 0);

    // Live events from here apply at once.
    add(&memory, "c0", 1001);
    memory.settle().unwrap();
    assert_eq!(state(&memory, "odd").as_array().unwrap().last(), Some(&json!(["c0", 8])));
}

#[test]
fn a_key_pulls_archived_history_from_its_sources() {
    let memory = Memory::new(bare(true));
    memory.set_limits(Limits { archive_keep: 2, segment_rows: 3, ..small() }).unwrap();
    interleaved(&memory, 3, 8);
    memory.settle().unwrap();
    assert!(!memory.archive_keys().is_empty());
    let (even, odd) = expected(&memory, 3);

    memory.upgrade(pooled(true));
    memory.backfill("view:Pool").unwrap();
    memory.settle().unwrap();
    assert_eq!(state(&memory, "even"), even);
    assert_eq!(state(&memory, "odd"), odd);
    assert_eq!(memory.backfill_status("view:Pool").unwrap().state, RunState::Complete);
}

#[test]
fn a_fresh_merge_view_runs_once_then_new_instances_wait_one_round_trip() {
    let memory = Memory::new(pooled(false));
    memory.set_limits(small()).unwrap();
    // The first instance holds its delivery: its leaf has seen no pass of the view's run, and
    // starts it.
    add(&memory, "a", 1);
    memory.alarm(&counter("a")).unwrap();
    let cursors: Vec<_> = memory.cursors(&counter("a")).unwrap().into_iter().collect();
    assert_eq!(cursors, vec![("view:Pool".to_string(), Cursor::Holding { seq: 1 })]);
    assert_eq!(state(&memory, "odd"), json!([]));
    assert_eq!(memory.backfill_status("view:Pool").unwrap().state, RunState::Idle);
    memory.settle().unwrap();
    assert_eq!(state(&memory, "odd"), json!([["a", 1]]));
    let status = memory.backfill_status("view:Pool").unwrap();
    assert_eq!(status.state, RunState::Complete);
    assert_eq!(status.passes.len(), 2);

    // Later instances: their leaf has seen the barrier pass, and answers their listing
    // `Settled`; no run starts again.
    add(&memory, "b", 3);
    add(&memory, "b", 5);
    memory.settle().unwrap();
    let cursors: Vec<_> = memory.cursors(&counter("b")).unwrap().into_iter().collect();
    assert_eq!(cursors, vec![("view:Pool".to_string(), Cursor::Live { seq: 2 })]);
    assert_eq!(state(&memory, "odd"), json!([["a", 1], ["b", 1], ["b", 2]]));
    assert_eq!(memory.backfill_status("view:Pool").unwrap().passes.len(), 2);
    assert!(!memory.read(&pool("odd")).unwrap().merging);
}

#[test]
fn a_key_with_many_feeds_is_reported_hot_once() {
    let memory = Memory::new(bare(false));
    memory.set_limits(Limits { hot_feeds: 2, ..small() }).unwrap();
    interleaved(&memory, 4, 1);
    memory.settle().unwrap();
    memory.upgrade(pooled(false));
    memory.backfill("view:Pool").unwrap();
    memory.settle().unwrap();
    let status = memory.backfill_status("view:Pool").unwrap();
    assert_eq!(status.state, RunState::Complete);
    // `n` = 10..=13: even keys from c0 and c2, odd from c1 and c3. Neither passes 2 feeds.
    assert!(status.hot.is_empty(), "{:?}", status.hot);

    let memory = Memory::new(bare(false));
    memory.set_limits(Limits { hot_feeds: 2, ..small() }).unwrap();
    for i in 0..4 {
        add(&memory, &format!("h{i}"), 2 * i);
    }
    memory.settle().unwrap();
    memory.upgrade(pooled(false));
    memory.backfill("view:Pool").unwrap();
    memory.settle().unwrap();
    let status = memory.backfill_status("view:Pool").unwrap();
    let hot: Vec<(String, u64)> = status.hot.iter().map(|h| (h.key.clone(), h.feeds)).collect();
    assert_eq!(hot, vec![("Test.view:Pool/even".to_string(), 3)]);
    assert_eq!(state(&memory, "even").as_array().unwrap().len(), 4);
}

/// Event `seq` of a counter, adding `n`, with stamp `hlc`.
fn stored(seq: u64, hlc: u64, n: u64) -> StoredEvent {
    StoredEvent {
        seq,
        kind: "Added".into(),
        rev: 1,
        payload: json!({ "type": "Added", "n": n }),
        meta: EventMeta {
            command_id: format!("c{seq}"),
            correlation_id: format!("c{seq}"),
            at: 1,
            hlc,
            decision: None,
        },
    }
}

/// One key, driven by hand: `a` pushed its seq 1 and has more through 5; `b` pushed its seq 1,
/// all it has. A pull answer is kept only if it starts where the key asked from: one from a
/// later position would skip the events between.
#[test]
fn a_merge_pulls_what_was_not_pushed_and_keeps_an_answer_only_from_where_it_asked() {
    let db = SqliteConn::open_in_memory().unwrap();
    let key = Object::new(Arc::new(pooled(false)), pool("odd")).unwrap().with_limits(small());
    let (a, b) = (StreamId::new("Counter", "a"), StreamId::new("Counter", "b"));
    for control in [
        Control::Feed { source: a.clone(), event: stored(1, 10, 1) },
        Control::FeedEnd { source: a.clone(), until: 5, more_after: Some(1) },
        Control::Feed { source: b.clone(), event: stored(1, 25, 3) },
        Control::FeedEnd { source: b.clone(), until: 1, more_after: None },
    ] {
        key.receive(&db, &Message::Control { control }, 100).unwrap();
    }
    assert!(key.read(&db).unwrap().merging, "waiting for the barrier");
    assert_eq!(key.merge(&db, None, 100).unwrap().value, MergeStep::Idle, "no Go yet");

    let go = Message::Control { control: Control::Go { source: a.clone() } };
    key.receive(&db, &go, 100).unwrap();
    // `a` 1 (stamp 10) applies; then `a` has history left and none of it buffered.
    let MergeStep::Pull(request) = key.merge(&db, None, 100).unwrap().value else { panic!() };
    assert_eq!((request.after, request.until, request.limit), (1, 5, 2));
    let answer = |after: u64, events: Vec<StoredEvent>, reached: u64| PullAnswer {
        source: a.clone(),
        after,
        events,
        reached,
        done: reached >= 5,
        rewrites: 0,
    };
    // An answer from a later position: dropped, and the key asks again.
    let late = answer(3, vec![stored(5, 30, 7)], 5);
    assert_eq!(key.merge(&db, Some(&late), 100).unwrap().value, MergeStep::Pull(request.clone()));
    // From where it asked: `a` 3 (stamp 20) orders before `b` 1 (stamp 25).
    let MergeStep::Pull(next) =
        key.merge(&db, Some(&answer(1, vec![stored(3, 20, 5)], 4)), 100).unwrap().value
    else {
        panic!()
    };
    assert_eq!(next.after, 4);
    let last = answer(4, vec![stored(5, 30, 7)], 5);
    assert_eq!(key.merge(&db, Some(&last), 100).unwrap().value, MergeStep::Done);
    let read = key.read(&db).unwrap();
    assert_eq!(read.state, json!([["a", 1], ["a", 3], ["b", 1], ["a", 5]]));
    assert!(!read.merging);
}

fn crash_script(memory: &Memory) -> (Json, Json, RunState) {
    memory.set_limits(Limits { archive_keep: 2, segment_rows: 3, ..small() }).unwrap();
    interleaved(memory, 3, 3);
    memory.settle().unwrap();
    memory.upgrade(pooled(true));
    memory.backfill("view:Pool").unwrap();
    memory.settle().unwrap();
    add(memory, "c9", 9);
    memory.settle().unwrap();
    (
        state(memory, "even"),
        state(memory, "odd"),
        memory.backfill_status("view:Pool").unwrap().state,
    )
}

#[test]
fn a_crash_at_any_step_of_the_merge_converges() {
    let reference = Memory::new(bare(true));
    let expected = crash_script(&reference);
    assert_eq!(expected.2, RunState::Complete);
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

/// What a key holds, as `[counter, seq]` pairs.
fn applied(memory: &Memory, key: &str) -> Result<Vec<(String, u64)>, String> {
    let read = memory.read(&pool(key)).map_err(|e| e.to_string())?;
    serde_json::from_value(read.state).map_err(|e| e.to_string())
}

/// History on two counters, committed `a` 1, `b` 3, `a` 2, `b` 4 (stamps in that order), so
/// each key interleaves both: odd is `a`/1 then `b`/1, even `a`/2 then `b`/2. Then the view, a
/// backfill, and two commands racing it: one from `a` (lagging), one from a new counter
/// (holding). At every step, each key's history is applied in stamp order and before any event
/// of the new counter, and a run that reads complete has merged all of it.
#[test]
fn commands_racing_the_merge_keep_history_first_and_in_order() {
    let history = |key: &str| -> Vec<(String, u64)> {
        let seq = if key == "odd" { 1 } else { 2 };
        vec![("a".into(), seq), ("b".into(), seq)]
    };
    let explored = Explorer::new(bare(false))
        .limits(small())
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 800 })
        .walks(30, Bounds { deviations: 2, faults: 1, crashes: 1, depth: 800 })
        .seed(21)
        .invariant(move |memory| {
            // Before the rollout, the running build has no such view.
            let Ok(status) = memory.backfill_status("view:Pool") else { return Ok(()) };
            for key in ["odd", "even"] {
                let applied = applied(memory, key)?;
                let old: Vec<(String, u64)> =
                    applied.iter().filter(|(id, seq)| id != "new" && *seq <= 2).cloned().collect();
                if !history(key).starts_with(&old) {
                    return Err(format!("{key}: history out of order: {applied:?}"));
                }
                let first_new = applied.iter().position(|(id, _)| id == "new");
                if let Some(first_new) = first_new
                    && old.len() < history(key).len()
                {
                    return Err(format!(
                        "{key}: the new counter at {first_new} before history: {applied:?}"
                    ));
                }
                if status.state == RunState::Complete && old != history(key) {
                    return Err(format!("the run reads complete, and {key} is {applied:?}"));
                }
            }
            Ok(())
        })
        .check(|memory| {
            let count = applied(memory, "odd")?.len() + applied(memory, "even")?.len();
            if count != 6 {
                return Err(format!("{count} events applied"));
            }
            let status = memory.backfill_status("view:Pool").map_err(|e| e.to_string())?;
            if status.state != RunState::Complete || status.late != 0 {
                return Err(format!("run {status:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            let memory = world.memory();
            for (id, n) in [("a", 1), ("b", 3), ("a", 2), ("b", 4)] {
                add(memory, id, n);
                memory.advance(1);
            }
            memory.settle().unwrap();
            world.rollout(pooled(false));
            world.rolled_out();
            world.backfill("view:Pool").unwrap();
            world_add(world, "a", 5);
            world_add(world, "new", 6);
        })
        .unwrap();
    println!("racing the merge: {explored}");
    assert!(explored.schedules > 30, "{explored}");
}

/// Once the barrier has passed, a new instance's listing is answered `Settled` in the delivery's
/// reply. Every delivery fails or loses its acknowledgement once, in turn, and the object
/// crashes around every step: a redelivered listing is answered again, so the instance never
/// holds for good.
///
/// Two leaves: one that saw the go pass (it also replays that pass to the new instance), and one
/// that was empty while the run passed and learned of the barrier only from the run's `Settled`.
/// There the answer is the only way the instance learns it.
#[test]
fn a_new_instance_is_settled_even_when_its_listing_is_redelivered() {
    for run_first in [false, true] {
        let explored = Explorer::new(pooled(false))
            .limits(small())
            .bounds(Bounds { deviations: 0, faults: 1, crashes: 1, depth: 300 })
            .check(|memory| {
                let odd = applied(memory, "odd")?;
                if odd != vec![("a".to_string(), 1), ("z".to_string(), 1)] {
                    return Err(format!("odd: {odd:?}"));
                }
                let cursors: Vec<(String, Cursor)> =
                    memory.cursors(&counter("z")).map_err(|e| e.to_string())?.into_iter().collect();
                if cursors != vec![("view:Pool".to_string(), Cursor::Live { seq: 1 })] {
                    return Err(format!("z's cursors: {cursors:?}"));
                }
                Ok(())
            })
            .explore(|world| {
                let memory = world.memory();
                if run_first {
                    memory.backfill("view:Pool").unwrap();
                    memory.settle().unwrap();
                }
                add(memory, "a", 1);
                memory.settle().unwrap();
                world_add(world, "z", 3);
            })
            .unwrap();
        println!("settled after the barrier (run first: {run_first}): {explored}");
        assert!(explored.schedules > 10, "{explored}");
    }
}
