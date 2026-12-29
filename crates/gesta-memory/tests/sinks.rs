//! Handler projections (`sink:` lanes): each stream reaches its handler in order, in batches, at
//! least once. A refused call narrows the next delivery to one entry at a time; an entry refused
//! `max_attempts` times is dead-lettered and its lane stops until it is replayed or skipped. An
//! unavailable store counts no attempt.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use gesta_core::{
    Address, Aggregate, Command, Cx, Event, Handler, Handles, LaneEvent, Message, Model, SendMeta,
    StreamId,
};
use gesta_host::fetch::HttpHandler;
use gesta_host::{
    CommandRequest, CommandResponse, DomainExt, HostError, Limits, STATUS_ROWS, Token,
    handlers::{Entry, HandlerOf, Handlers, RewriteEntry, SinkError},
    observe::{EntryClass, Fact, LaneFamily, Level, Metric, Operation, Outcome, Value},
};
use gesta_memory::{EndpointFaults, FakeEndpoint, Faults, Memory};
use serde::{Deserialize, Serialize};
use serde_json::json;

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

struct Feed;

impl Handler for Feed {
    const NAME: &'static str = "Feed";
}

/// What a call does with the entries it is given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    Unavailable,
    Refuse,
    Panic,
}

/// The store: every call it got (the seqs per stream, in order), what it holds, and how it
/// answers next.
#[derive(Default)]
struct Store {
    calls: Vec<(String, Vec<u64>)>,
    held: BTreeMap<String, Vec<u64>>,
    /// Answers for the next calls, in order; then `Ok`.
    script: Vec<Answer>,
    /// Calls holding any of these seqs are refused, every time.
    refuse: BTreeSet<u64>,
    /// Until then (memory's clock), every call is unavailable.
    down: bool,
}

#[derive(Clone, Default)]
struct Recorder(Rc<RefCell<Store>>);

impl HandlerOf<Tally> for Recorder {
    type For = Feed;

    async fn write(&self, batch: &[Entry<Added>]) -> Result<(), SinkError> {
        let mut store = self.0.borrow_mut();
        let stream = batch[0].envelope.stream.to_string();
        for entry in batch {
            assert_eq!(entry.key, format!("Feed/{stream}/{}", entry.envelope.seq));
        }
        let seqs: Vec<u64> = batch.iter().map(|entry| entry.envelope.seq).collect();
        store.calls.push((stream.clone(), seqs.clone()));
        if store.down {
            return Err(SinkError::Unavailable("the store is down".into()));
        }
        let answer = if store.script.is_empty() { None } else { Some(store.script.remove(0)) };
        match answer {
            Some(Answer::Unavailable) => return Err(SinkError::Unavailable("busy".into())),
            Some(Answer::Refuse) => return Err(SinkError::Refused("no".into())),
            Some(Answer::Panic) => panic!("the handler broke"),
            None => {}
        }
        if seqs.iter().any(|seq| store.refuse.contains(seq)) {
            return Err(SinkError::Refused("that event is refused".into()));
        }
        let held = store.held.entry(stream).or_default();
        for seq in seqs {
            if !held.contains(&seq) {
                held.push(seq);
            }
        }
        Ok(())
    }

    async fn rewrite(&self, _: &[RewriteEntry<Added>]) -> Result<(), SinkError> {
        Ok(())
    }
}

fn model(batch: usize) -> Model {
    Model::builder("Test")
        .aggregate::<Tally>(|a| a.handles::<Add>())
        .handler::<Feed>(|h| h.of::<Tally>().batch(batch))
        .build()
        .unwrap()
}

fn memory(batch: usize) -> (Memory, Recorder) {
    let recorder = Recorder::default();
    let handlers = Handlers::new().with::<Tally, _>(recorder.clone());
    (Memory::new(model(batch)).with_handlers(handlers).unwrap(), recorder)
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

fn calls(recorder: &Recorder) -> Vec<Vec<u64>> {
    recorder.0.borrow().calls.iter().map(|(_, seqs)| seqs.clone()).collect()
}

fn held(recorder: &Recorder, id: &str) -> Vec<u64> {
    recorder.0.borrow().held.get(&format!("Tally/{id}")).cloned().unwrap_or_default()
}

fn dead(memory: &Memory, id: &str) -> usize {
    memory.dead_letters(&Address::aggregate("Tally", id)).unwrap().len()
}

fn stream(id: &str) -> StreamId {
    StreamId::new("Tally", id)
}

#[test]
fn observations_preserve_the_schedule_and_separate_wait_from_delivery() {
    fn run(record: bool) -> (Memory, Vec<gesta_memory::Observation>) {
        let (memory, recorder) = memory(2);
        let memory = if record { memory.with_observations() } else { memory };
        memory
            .set_limits(Limits {
                base_backoff: 100,
                max_backoff: 100,
                projection_outage: 0,
                ..Limits::default()
            })
            .unwrap();
        recorder.0.borrow_mut().script = vec![Answer::Unavailable];
        let token = add(&memory, "private-canary", 1);
        assert!(memory.projected("Feed", &token).unwrap().caught_up);
        memory.settle().unwrap();
        let observations = memory.take_observations();
        assert!(memory.take_observations().is_empty());
        (memory, observations)
    }

    let (control, off) = run(false);
    assert!(off.is_empty());
    let (recorded, facts) = run(true);
    assert_eq!(recorded.fingerprint().unwrap(), control.fingerprint().unwrap());
    assert_eq!(recorded.journal(), control.journal());
    assert_eq!(recorded.now(), control.now());
    assert_eq!(facts, run(true).1);
    assert!(!format!("{facts:?}").contains("private-canary"));

    let mut waits = Vec::new();
    let mut recoveries = Vec::new();
    let mut unavailable = 0;
    for observation in facts {
        match observation.fact {
            Fact::Operation { operation: Operation::Projected, outcome, elapsed, .. } => {
                waits.push((outcome, elapsed.as_millis()));
            }
            Fact::Entries { class: EntryClass::Unavailable, count } => unavailable += count,
            Fact::Entries { class: EntryClass::Retrying | EntryClass::Dead, .. } => {
                panic!("an outage spent an attempt")
            }
            _ => {}
        }
        observation.fact.measurements(|metric, value| {
            if metric == Metric::OutageDuration {
                recoveries.push(value);
            }
        });
    }
    assert_eq!(waits, [(Outcome::CaughtUp, 100)]);
    assert_eq!(unavailable, 1);
    assert_eq!(recoveries, [Value::Seconds(0.1)]);
}

#[test]
fn a_lost_batch_answer_repeats_the_send_not_the_append() {
    let (memory, recorder) = memory(2);
    // Finish directory registration before counting this lane's outstanding entries.
    add(&memory, "a", 0);
    memory.settle().unwrap();
    recorder.0.borrow_mut().calls.clear();
    let memory = memory.with_observations();
    let target = Address::aggregate("Tally", "a");
    for n in 1..=3 {
        add(&memory, "a", n);
    }
    memory.set_faults(Faults { lose_ack: 1.0, ..Faults::default() });
    memory.alarm(&target).unwrap();
    assert_eq!(calls(&recorder), [vec![2, 3], vec![4]]);
    assert_eq!(held(&recorder, "a"), [1, 2, 3, 4]);
    assert_eq!(memory.pending().unwrap(), 3);
    let before = memory.take_observations();
    let batches: Vec<_> = before
        .iter()
        .filter_map(|r| match r.fact {
            Fact::Send { lane, entries, outcome, .. } => {
                assert_eq!(lane.family, LaneFamily::Sink);
                assert_eq!(lane.projection.unwrap().name(), "Feed");
                Some((entries, outcome))
            }
            _ => None,
        })
        .collect();
    assert_eq!(batches, [(2, Outcome::Succeeded), (1, Outcome::Failed)]);
    assert!(
        !before
            .iter()
            .any(|r| matches!(r.fact, Fact::Entries { class: EntryClass::Delivered, .. }))
    );

    memory.set_faults(Faults::default());
    memory.settle().unwrap();
    assert_eq!(held(&recorder, "a"), [1, 2, 3, 4]);
    assert_eq!(memory.read(&target).unwrap().version, 4);
    let after = memory.take_observations();
    let sends: Vec<_> = before
        .iter()
        .chain(&after)
        .filter_map(|r| match r.fact {
            Fact::Send { lane, entries, .. } if lane.family == LaneFamily::Sink => Some(entries),
            _ => None,
        })
        .collect();
    assert_eq!(sends, calls(&recorder).iter().map(Vec::len).collect::<Vec<_>>());
    assert!(!after.iter().any(|r| matches!(r.fact, Fact::Commit { .. })));
    assert_eq!(
        after
            .iter()
            .filter_map(|r| match r.fact {
                Fact::Entries { class: EntryClass::Delivered, count } => Some(count),
                _ => None,
            })
            .sum::<usize>(),
        3
    );
}

#[test]
fn only_a_wait_reaching_the_deadline_expires() {
    for (backoff, expired) in [(5_000, true), (5_001, false)] {
        let (memory, recorder) = memory(1);
        let memory = memory.with_observations();
        memory
            .set_limits(Limits { base_backoff: backoff, max_backoff: backoff, ..Limits::default() })
            .unwrap();
        recorder.0.borrow_mut().down = true;
        let token = add(&memory, "a", 1);
        assert!(!memory.projected("Feed", &token).unwrap().caught_up);
        let facts = memory.take_observations();
        assert_eq!(
            facts.iter().filter(|r| r.fact == Fact::WaitExpired(Operation::Projected)).count(),
            usize::from(expired)
        );
        assert_eq!(
            facts
                .iter()
                .filter(|r| matches!(
                    r.fact,
                    Fact::Operation {
                        operation: Operation::Projected,
                        outcome: Outcome::NotCaughtUp,
                        ..
                    }
                ))
                .count(),
            1
        );
    }
}

#[test]
fn the_default_outage_threshold_is_checked_only_on_unavailable_answers() {
    use gesta_host::Change;
    let (memory, recorder) = memory(1);
    let memory = memory.with_observations();
    memory.set_limits(Limits { base_backoff: 1, max_backoff: 1, ..Limits::default() }).unwrap();
    recorder.0.borrow_mut().down = true;
    let target = Address::aggregate("Tally", "a");
    add(&memory, "a", 1);
    memory.alarm(&target).unwrap();
    memory.advance(MINUTE - 1);
    memory.alarm(&target).unwrap();
    memory.advance(1);
    let transitions = || {
        memory
            .take_observations()
            .iter()
            .filter_map(|r| match r.fact {
                Fact::Transition { change, .. } => Some(change),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert!(transitions().is_empty());
    assert_eq!(calls(&recorder), [vec![1], vec![1]]);
    memory.alarm(&target).unwrap();
    memory.advance(1);
    memory.alarm(&target).unwrap();
    assert_eq!(transitions(), [Change::Outage { elapsed: MINUTE }]);
    recorder.0.borrow_mut().down = false;
    memory.advance(1);
    memory.settle().unwrap();
    assert_eq!(transitions(), [Change::Recovered { elapsed: MINUTE + 2 }]);
    assert_eq!(held(&recorder, "a"), [1]);
}

#[test]
fn a_failed_resume_emits_nothing_and_a_success_names_the_action_once() {
    use gesta_host::{Change, Resume};

    let (memory, recorder) = memory(1);
    let memory = memory.with_observations();
    memory.set_limits(Limits { max_attempts: 1, ..Limits::default() }).unwrap();
    recorder.0.borrow_mut().refuse.insert(1);
    add(&memory, "a", 1);
    memory.settle().unwrap();
    memory.replay("Feed", &stream("a")).unwrap();
    memory.settle().unwrap();
    memory.skip("Feed", &stream("a")).unwrap();
    assert!(memory.skip("Feed", &stream("a")).is_err());
    let changes: Vec<_> = memory
        .take_observations()
        .into_iter()
        .filter_map(|obs| {
            let Fact::Transition { lane, change, action } = obs.fact else { return None };
            assert_eq!(lane.projection.unwrap().name(), "Feed");
            if change == Change::Stopped {
                assert_eq!(obs.fact.log(), Some((Level::Error, "gesta.lane.stopped")));
            }
            Some((change, action))
        })
        .collect();
    assert_eq!(
        changes,
        [
            (Change::Stopped, None),
            (Change::Resumed, Some(Resume::Replay)),
            (Change::Stopped, None),
            (Change::Resumed, Some(Resume::Skip)),
        ]
    );
}

#[test]
fn a_memory_refuses_handlers_that_miss_a_declared_pair() {
    let error = Memory::new(model(10)).with_handlers(Handlers::new()).err().unwrap();
    assert!(error.contains("no handler for Feed of Tally"), "{error}");
}

#[test]
fn each_stream_reaches_its_handler_in_order_in_batches() {
    let (memory, recorder) = memory(2);
    for n in 1..=5 {
        add(&memory, "a", n);
    }
    for n in 1..=3 {
        add(&memory, "b", n);
    }
    memory.settle().unwrap();
    assert_eq!(held(&recorder, "a"), [1, 2, 3, 4, 5]);
    assert_eq!(held(&recorder, "b"), [1, 2, 3]);
    let store = recorder.0.borrow();
    let of = |id: &str| -> Vec<Vec<u64>> {
        let stream = format!("Tally/{id}");
        store.calls.iter().filter(|(s, _)| *s == stream).map(|(_, seqs)| seqs.clone()).collect()
    };
    assert_eq!(of("a"), [vec![1, 2], vec![3, 4], vec![5]]);
    assert_eq!(of("b"), [vec![1, 2], vec![3]]);
}

#[test]
fn a_refused_call_narrows_the_next_delivery_to_one_entry_at_a_time() {
    let (memory, recorder) = memory(4);
    recorder.0.borrow_mut().script = vec![Answer::Refuse];
    for n in 1..=6 {
        add(&memory, "a", n);
    }
    memory.settle_for(MINUTE).unwrap();
    assert_eq!(
        calls(&recorder),
        [vec![1, 2, 3, 4], vec![1], vec![2], vec![3], vec![4], vec![5], vec![6]]
    );
    assert_eq!(held(&recorder, "a"), [1, 2, 3, 4, 5, 6]);
    // Through: the next delivery batches again.
    for n in 7..=9 {
        add(&memory, "a", n);
    }
    memory.settle_for(MINUTE).unwrap();
    assert_eq!(calls(&recorder).last().unwrap(), &vec![7, 8, 9]);
}

#[test]
fn a_panicking_handler_counts_as_a_refused_attempt() {
    let (memory, recorder) = memory(4);
    recorder.0.borrow_mut().script = vec![Answer::Panic];
    for n in 1..=2 {
        add(&memory, "a", n);
    }
    memory.settle_for(MINUTE).unwrap();
    assert_eq!(held(&recorder, "a"), [1, 2]);
    assert_eq!(dead(&memory, "a"), 0);
}

#[test]
fn an_unavailable_answer_sends_the_batch_again_whole() {
    let (memory, recorder) = memory(4);
    recorder.0.borrow_mut().script = vec![Answer::Unavailable];
    for n in 1..=3 {
        add(&memory, "a", n);
    }
    memory.settle_for(MINUTE).unwrap();
    assert_eq!(calls(&recorder), [vec![1, 2, 3], vec![1, 2, 3]]);
}

#[test]
fn an_unavailable_store_counts_no_attempt_and_its_events_wait() {
    let (memory, recorder) = memory(10);
    recorder.0.borrow_mut().down = true;
    for n in 1..=3 {
        add(&memory, "a", n);
    }
    memory.settle_for(HOUR).unwrap();
    assert_eq!(dead(&memory, "a"), 0);
    let tries = calls(&recorder).len();
    assert!((10..=30).contains(&tries), "{tries} calls");
    recorder.0.borrow_mut().down = false;
    memory.settle_for(10 * MINUTE).unwrap();
    assert_eq!(held(&recorder, "a"), [1, 2, 3]);
}

#[test]
fn a_successful_retry_past_the_threshold_never_reports_an_outage() {
    let (memory, recorder) = memory(2);
    let memory = memory.with_observations();
    memory.set_limits(Limits { projection_outage: 50, ..Limits::default() }).unwrap();
    // Hold any status reports in the outbox so a recovery cannot mask a false alarm.
    memory.set_fault_targets(["Test.proj:Feed/"]);
    memory.set_faults(Faults { fail_delivery: 1.0, ..Faults::default() });
    recorder.0.borrow_mut().script = vec![Answer::Unavailable];
    add(&memory, "a", 1);
    memory.settle_for(50).unwrap();
    assert_eq!(memory.pending().unwrap(), 1);
    memory.settle_for(950).unwrap();
    assert_eq!(held(&recorder, "a"), [1]);
    assert_eq!(memory.pending().unwrap(), 0);
    assert!(!memory.take_observations().iter().any(|r| matches!(r.fact, Fact::Transition { .. })));
}

#[test]
fn a_refusal_breaks_an_unreported_streak_and_only_a_failed_retry_confirms_the_next() {
    let (memory, recorder) = memory(2);
    memory
        .set_limits(Limits {
            base_backoff: 100,
            max_backoff: 100,
            projection_outage: 150,
            ..Limits::default()
        })
        .unwrap();
    let start = memory.now();
    recorder.0.borrow_mut().script = vec![
        Answer::Unavailable,
        Answer::Refuse,
        Answer::Unavailable,
        Answer::Unavailable,
        Answer::Unavailable,
    ];
    add(&memory, "a", 1);
    // The refusal at 100 ms breaks the streak. The next starts at 200 ms.
    memory.settle_for(399).unwrap();
    assert_eq!(memory.projection_status("Feed").unwrap().unavailable, 0);
    memory.settle_for(1).unwrap();
    let status = memory.projection_status("Feed").unwrap();
    assert_eq!(status.unavailable, 1);
    assert_eq!(status.outages[0].since, start + 200);
    memory.settle().unwrap();
    assert_eq!(held(&recorder, "a"), [1]);
    assert_eq!(memory.projection_status("Feed").unwrap().unavailable, 0);
}

#[test]
fn a_reported_outage_survives_a_stop_replay_and_skip_until_a_write_applies() {
    let (memory, recorder) = memory(2);
    memory
        .set_limits(Limits { projection_outage: 0, max_attempts: 2, ..Limits::default() })
        .unwrap();
    let since = memory.now();
    recorder.0.borrow_mut().down = true;
    add(&memory, "a", 1);
    memory.settle_for(MINUTE).unwrap();
    let down = memory.projection_status("Feed").unwrap();
    assert_eq!((down.stopped, down.unavailable), (0, 1));
    let outage = &down.outages[0];
    assert_eq!(outage.stream, stream("a"));
    assert_eq!(outage.lane, "sink:Feed");
    assert_eq!(outage.since, since);

    let tries = recorder.0.borrow().calls.len();
    recorder.0.borrow_mut().down = false;
    recorder.0.borrow_mut().refuse.insert(1);
    memory.settle().unwrap();
    assert_eq!(recorder.0.borrow().calls.len() - tries, 2);
    let stopped = memory.projection_status("Feed").unwrap();
    assert_eq!((stopped.stopped, stopped.unavailable), (1, 1));
    assert_eq!(stopped.lanes[0].seq, Some(1));
    assert_eq!(stopped.outages, down.outages);
    assert_eq!(dead(&memory, "a"), 1);

    memory.replay("Feed", &stream("a")).unwrap();
    memory.settle_for(0).unwrap();
    assert_eq!(memory.projection_status("Feed").unwrap(), down);
    assert_eq!(dead(&memory, "a"), 0);
    memory.settle().unwrap();
    assert_eq!(recorder.0.borrow().calls.len() - tries, 4);
    memory.skip("Feed", &stream("a")).unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.projection_status("Feed").unwrap(), down);
    assert_eq!(dead(&memory, "a"), 1);
    assert!(held(&recorder, "a").is_empty());

    add(&memory, "a", 2);
    memory.settle().unwrap();
    assert_eq!(held(&recorder, "a"), [2]);
    let status = memory.projection_status("Feed").unwrap();
    assert_eq!((status.stopped, status.unavailable), (0, 0));
    assert!(status.lanes.is_empty() && status.outages.is_empty());
}

/// An entry refused at every try stops its lane after `max_attempts`: dead-lettered once, the
/// events after it never sent, however long the lane waits.
fn stopped() -> (Memory, Recorder) {
    let (memory, recorder) = memory(10);
    recorder.0.borrow_mut().refuse.insert(2);
    for n in 1..=4 {
        add(&memory, "a", n);
    }
    memory.settle_for(4 * HOUR).unwrap();
    (memory, recorder)
}

#[test]
fn an_entry_refused_ten_times_is_dead_lettered_once_and_its_lane_stops() {
    let (memory, recorder) = stopped();
    assert_eq!(held(&recorder, "a"), [1]);
    assert_eq!(dead(&memory, "a"), 1);
    // The batch that first held it charged its head, seq 1; then seq 2 alone, ten times.
    assert_eq!(calls(&recorder)[0], [1, 2, 3, 4]);
    let alone = calls(&recorder).iter().filter(|seqs| *seqs == &[2]).count();
    assert_eq!(alone, 10, "{:?}", calls(&recorder));
    // Stopped: nothing more is sent, and a later event waits behind the stop.
    let before = calls(&recorder).len();
    add(&memory, "a", 5);
    memory.settle_for(4 * HOUR).unwrap();
    assert_eq!(calls(&recorder).len(), before);
    assert_eq!(held(&recorder, "a"), [1]);
}

#[test]
fn the_status_object_hears_of_a_stop_and_of_its_end() {
    let (memory, _) = stopped();
    let status = memory.projection_status("Feed").unwrap();
    assert_eq!((status.stopped, status.open), (1, 0));
    let lane = &status.lanes[0];
    assert_eq!((lane.stream.to_string().as_str(), lane.lane.as_str()), ("Tally/a", "sink:Feed"));
    assert_eq!((lane.state.as_str(), lane.seq), ("stopped", Some(2)));
    assert!(lane.error.contains("refused"), "{}", lane.error);
    memory.skip("Feed", &stream("a")).unwrap();
    memory.settle_for(MINUTE).unwrap();
    let status = memory.projection_status("Feed").unwrap();
    assert_eq!((status.stopped, status.lanes.len()), (0, 0));
}

#[test]
fn a_full_outage_list_keeps_the_oldest_with_stable_ties_and_never_hides_a_stop() {
    let (memory, recorder) = stopped();
    let target = Address::projection("Feed");
    let report = |id: &str, since| {
        let message = Message::Lane {
            projection: "Feed".into(),
            source: stream(id),
            lane: "sink:Feed".into(),
            event: LaneEvent::Outage { since },
            at: memory.now(),
        };
        memory.deliver(&target, &message).unwrap();
    };
    // Deliver only the reports, not a thousand aggregate instances. The oldest arrives last.
    for n in (0..STATUS_ROWS).rev() {
        report(&format!("{n:08}"), 200);
    }
    report("z", 100);
    let status = memory.projection_status("Feed").unwrap();
    assert_eq!(status.unavailable, STATUS_ROWS as u64 + 1);
    assert_eq!(status.outages.len(), STATUS_ROWS);
    assert_eq!(status.outages[0].stream, stream("z"));
    for (n, outage) in status.outages[1..].iter().enumerate() {
        assert_eq!(outage.stream.id, format!("{n:08}"));
    }
    assert_eq!(status.stopped, 1);
    assert_eq!(status.lanes[0].stream, stream("a"));
    memory.skip("Feed", &status.lanes[0].stream).unwrap();
    memory.settle().unwrap();
    assert_eq!(held(&recorder, "a"), [1, 3, 4]);
    let resumed = memory.projection_status("Feed").unwrap();
    assert_eq!(resumed.stopped, 0);
    assert_eq!(resumed.outages, status.outages);
}

#[test]
fn replay_gives_the_stopped_entry_fresh_attempts_and_drops_its_dead_letter() {
    let (memory, recorder) = stopped();
    recorder.0.borrow_mut().refuse.clear();
    memory.replay("Feed", &stream("a")).unwrap();
    memory.settle_for(MINUTE).unwrap();
    assert_eq!(held(&recorder, "a"), [1, 2, 3, 4]);
    assert_eq!(dead(&memory, "a"), 0);
}

#[test]
fn a_replayed_entry_still_refused_gets_ten_fresh_attempts_before_it_stops_again() {
    let (memory, recorder) = stopped();
    let before = calls(&recorder).len();
    memory.replay("Feed", &stream("a")).unwrap();
    memory.settle_for(4 * HOUR).unwrap();
    assert_eq!(calls(&recorder).len() - before, 10, "{:?}", calls(&recorder));
    assert_eq!(dead(&memory, "a"), 1);
    assert_eq!(held(&recorder, "a"), [1]);
}

#[test]
fn skip_drops_the_stopped_entry_and_the_lane_carries_on() {
    let (memory, recorder) = stopped();
    memory.skip("Feed", &stream("a")).unwrap();
    memory.settle_for(MINUTE).unwrap();
    assert_eq!(held(&recorder, "a"), [1, 3, 4]);
    assert_eq!(dead(&memory, "a"), 1);
}

#[test]
fn replay_and_skip_refuse_a_lane_that_is_not_stopped() {
    let (memory, _) = memory(10);
    add(&memory, "a", 1);
    memory.settle().unwrap();
    for error in [memory.replay("Feed", &stream("a")), memory.skip("Feed", &stream("a"))] {
        assert!(matches!(error, Err(HostError::NotStopped { .. })), "{error:?}");
    }
}

#[test]
fn a_receipts_token_names_the_handler_and_handled_waits_until_it_has_written() {
    let (memory, recorder) = memory(10);
    let token = add(&memory, "a", 1);
    assert!(held(&recorder, "a").is_empty());
    let handled = pollster::block_on(memory.handled::<Feed>(&token)).unwrap();
    assert!(handled.caught_up, "{handled:?}");
    assert!(handled.skipped.is_empty() && handled.stopped.is_empty());
    assert_eq!(held(&recorder, "a"), [1]);
}

#[test]
fn handled_names_the_stream_whose_lane_stopped() {
    let (memory, recorder) = memory(10);
    recorder.0.borrow_mut().refuse.insert(2);
    add(&memory, "a", 1);
    let token = add(&memory, "a", 2);
    memory.settle_for(4 * HOUR).unwrap();
    let handled = pollster::block_on(memory.handled::<Feed>(&token)).unwrap();
    assert!(!handled.caught_up);
    assert_eq!(handled.stopped, [stream("a")]);
    // Skipped, it is through: the entry it waited for was dropped.
    memory.skip("Feed", &stream("a")).unwrap();
    let handled = pollster::block_on(memory.handled::<Feed>(&token)).unwrap();
    assert!(handled.caught_up, "{handled:?}");
    assert_eq!(handled.skipped.len(), 1);
    assert_eq!((handled.skipped[0].stream.clone(), handled.skipped[0].seq), (stream("a"), 2));
}

// ---------------------------------------------------------------------------------------------
// The built-in HTTP handler, against an endpoint in memory
// ---------------------------------------------------------------------------------------------

fn posting(batch: usize, endpoint: &FakeEndpoint) -> Memory {
    let handler =
        HttpHandler::<_, Feed>::new(endpoint.clone(), "https://store.test/feed").bearer("k");
    let handlers = Handlers::new().with::<Tally, _>(handler);
    Memory::new(model(batch)).with_handlers(handlers).unwrap()
}

#[test]
fn an_endpoint_holds_every_stream_in_order_whatever_posts_fail_or_lose_their_answer() {
    let mut repeated = 0;
    for seed in 0..8 {
        let faults = EndpointFaults { fail: 0.3, lose: 0.3, partial: 0.3, seed };
        let endpoint = FakeEndpoint::new().with_faults(faults);
        let memory = posting(3, &endpoint);
        for n in 1..=8 {
            for id in ["a", "b", "c"] {
                add(&memory, id, n);
            }
        }
        memory.settle_for(HOUR).unwrap();
        for id in ["a", "b", "c"] {
            let stream = format!("Tally/{id}");
            assert_eq!(endpoint.held(&stream), (1..=8).collect::<Vec<_>>(), "seed {seed} {id}");
            repeated += endpoint.arrivals(&stream).len() - 8;
            assert_eq!(dead(&memory, id), 0);
        }
        assert!(
            endpoint
                .requests()
                .iter()
                .all(|r| r.headers.contains(&("authorization".into(), "Bearer k".into())))
        );
    }
    // The faults struck: some entries came more than once.
    assert!(repeated > 0);
}

#[test]
fn an_endpoint_that_refuses_an_entry_stops_its_lane_and_a_replay_resumes_it() {
    let endpoint = FakeEndpoint::new();
    let memory = posting(10, &endpoint);
    endpoint.refuse("Feed/Tally/a/3");
    for n in 1..=5 {
        add(&memory, "a", n);
    }
    memory.settle_for(4 * HOUR).unwrap();
    assert_eq!(endpoint.held("Tally/a"), [1, 2]);
    assert_eq!(dead(&memory, "a"), 1);
    endpoint.accept("Feed/Tally/a/3");
    memory.replay("Feed", &stream("a")).unwrap();
    memory.settle_for(MINUTE).unwrap();
    assert_eq!(endpoint.held("Tally/a"), [1, 2, 3, 4, 5]);
}

#[test]
fn an_endpoint_that_is_down_costs_no_attempt_and_its_events_wait() {
    let endpoint = FakeEndpoint::new();
    let memory = posting(10, &endpoint);
    endpoint.take_down();
    add(&memory, "a", 1);
    add(&memory, "a", 2);
    memory.settle_for(4 * HOUR).unwrap();
    assert!(endpoint.held("Tally/a").is_empty());
    assert_eq!(dead(&memory, "a"), 0);
    endpoint.bring_up();
    memory.settle_for(10 * MINUTE).unwrap();
    assert_eq!(endpoint.held("Tally/a"), [1, 2]);
}
