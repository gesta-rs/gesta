//! Watches: a socket that follows a view key or an aggregate instance, in state mode (the state
//! after each transaction that moves it) or events mode (its log past a cursor, then what
//! commits). A watcher resumes from its cursor.

mod coins;

use coins::*;
use gesta_core::bindings::{Binding, BlobStore};
use gesta_core::directory::Shape;
use gesta_core::{Aggregate, Envelope, Keys, View, ViewOf};
use gesta_core::{Json, Model, SendMeta};
use gesta_host::observe::{CloseReason, Fact, Operation, Outcome};
use gesta_host::watch::{Cursor, Frame, Mode, PING, PONG, UNSUPPORTED, UNSUPPORTED_REASON};
use gesta_host::{CommandRequest, DomainError, Limits, SqlValue, Token};
use gesta_memory::{Bounds, Crash, Explorer, Faults, Memory, Story, Watcher};
use serde_json::json;

const ARCHIVE: Binding<BlobStore> = Binding::new("ARCHIVE");

/// Pots, a decision that moves coins, the views over them, and an archive.
fn watched() -> Model {
    Model::builder("Coins")
        .aggregate::<Pot>(|a| a.handles::<Fill>())
        .decision::<Move>(|d| d.reads::<Pot>())
        .view::<Total>(|v| v.of::<Pot>())
        .view::<Purse>(|v| v.of::<Pot>())
        .archive(ARCHIVE)
        .build()
        .expect("valid model")
}

fn watching() -> Memory {
    Memory::new(watched())
}

/// The frames a watcher has coming, until nothing more is due.
fn frames(watcher: &mut Watcher<'_>) -> Vec<Frame> {
    let mut frames = Vec::new();
    while let Some(frame) = watcher.next_frame().expect("next frame") {
        frames.push(frame);
    }
    frames
}

/// The state frames' `(version, state)`, in order.
fn states(watcher: &mut Watcher<'_>) -> Vec<(u64, Json)> {
    frames(watcher)
        .into_iter()
        .map(|frame| match frame {
            Frame::State { version, state, .. } => (version, state),
            other => panic!("not a state frame: {other:?}"),
        })
        .collect()
}

/// The events frames as their entries' positions, and `live` as `{"live": position}`.
fn log(watcher: &mut Watcher<'_>) -> Vec<Json> {
    frames(watcher)
        .into_iter()
        .map(|frame| match frame {
            Frame::Events { entries } => {
                json!(entries.iter().map(|e| e.position).collect::<Vec<_>>())
            }
            Frame::Live { position } => json!({ "live": position }),
            other => panic!("not an events frame: {other:?}"),
        })
        .collect()
}

/// Fill pot `id` with `n` coins and return the receipt's token.
fn fill_token(memory: &Memory, id: &str, n: i64) -> Token {
    let request = CommandRequest {
        command: "Fill".into(),
        payload: json!({ "n": n }),
        meta: SendMeta { command_id: format!("fill-{id}-{n}"), ..SendMeta::default() },
    };
    let receipt = accepted(memory.send(&pot(id), &request));
    Token::decode(&receipt.token).expect("token")
}

fn tables(memory: &Memory, target: &gesta_core::Address) -> Vec<Vec<SqlValue>> {
    memory.object_query(target, "SELECT name FROM sqlite_master").expect("query")
}

#[test]
fn a_state_watch_starts_with_the_current_state_and_hears_each_transaction_that_moves_it() {
    let memory = watching();
    fill(&memory, "a", 10);
    memory.settle().unwrap();
    let mut watcher = memory.watch(&total(), Mode::State, None, None).unwrap();
    assert_eq!(states(&mut watcher), vec![(1, json!(10))]);
    fill(&memory, "b", 5);
    assert_eq!(states(&mut watcher), vec![(2, json!(15))]);
    fill(&memory, "a", 1);
    assert_eq!(states(&mut watcher), vec![(3, json!(16))]);
    assert_eq!(watcher.cursor(), Some(Cursor::State { rev: 1, version: 3, rewrites: 0 }));
    // A transaction that moves nothing pushes nothing.
    memory.read(&total()).unwrap();
    assert_eq!(states(&mut watcher), vec![]);
}

#[test]
fn a_watch_resumed_from_its_cursor_hears_only_what_it_missed() {
    let memory = watching();
    fill(&memory, "a", 10);
    memory.settle().unwrap();
    let mut first = memory.watch(&total(), Mode::State, None, None).unwrap();
    assert_eq!(states(&mut first), vec![(1, json!(10))]);
    let cursor = first.cursor();
    first.disconnect();
    fill(&memory, "b", 5);
    memory.settle().unwrap();
    let mut again = memory.watch(&total(), Mode::State, cursor, None).unwrap();
    assert_eq!(states(&mut again), vec![(2, json!(15))]);
    // A cursor at the key's point gets nothing until the key moves.
    let current = Some(Cursor::State { rev: 1, version: 2, rewrites: 0 });
    let mut current = memory.watch(&total(), Mode::State, current, None).unwrap();
    assert_eq!(states(&mut current), vec![]);
}

#[test]
fn a_watch_answers_ping_with_pong_and_closes_with_1003_on_anything_else() {
    let memory = watching();
    fill(&memory, "a", 10);
    memory.settle().unwrap();
    let mut watcher = memory.watch(&total(), Mode::State, None, None).unwrap();
    assert_eq!(states(&mut watcher), vec![(1, json!(10))]);
    assert_eq!(watcher.message(PING), Some(PONG.to_string()));
    // Answering a ping leaves the socket open.
    fill(&memory, "b", 5);
    assert_eq!(states(&mut watcher), vec![(2, json!(15))]);
    assert_eq!(watcher.message("hello"), None);
    assert_eq!(watcher.closed(), Some((UNSUPPORTED, UNSUPPORTED_REASON)));
    fill(&memory, "a", 1);
    assert_eq!(states(&mut watcher), vec![]);
}

#[test]
fn a_key_never_written_is_watched_from_its_initial_state_and_nothing_is_stored() {
    let memory = watching();
    let mut state = memory.watch(&purse("never"), Mode::State, None, None).unwrap();
    assert_eq!(states(&mut state), vec![(0, json!(0))]);
    let mut events = memory.watch(&pot("never"), Mode::Events, None, None).unwrap();
    assert_eq!(log(&mut events), vec![json!({ "live": 0 })]);
    assert_eq!(tables(&memory, &purse("never")), Vec::<Vec<SqlValue>>::new());
    assert_eq!(tables(&memory, &pot("never")), Vec::<Vec<SqlValue>>::new());
}

#[test]
fn a_decision_reaches_a_state_watch_in_one_frame() {
    let memory = watching();
    fill(&memory, "a", 10);
    fill(&memory, "b", 5);
    memory.settle().unwrap();
    let mut watcher = memory.watch(&total(), Mode::State, None, None).unwrap();
    assert_eq!(states(&mut watcher), vec![(2, json!(15))]);
    accepted(memory.decide(&shift("m-1", "a", &["b"], 4)));
    // Both pots' events apply at the key in one transaction: one frame, never 11 or 19.
    assert_eq!(states(&mut watcher), vec![(4, json!(15))]);
}

#[test]
fn an_events_watch_replays_the_log_then_goes_live_and_follows_what_commits() {
    let memory = watching();
    for n in 1..=3 {
        fill(&memory, "a", n);
    }
    let mut watcher = memory.watch(&pot("a"), Mode::Events, None, None).unwrap();
    let replay = frames(&mut watcher);
    let Some(Frame::Events { entries }) = replay.first() else { panic!("{replay:?}") };
    let first = entries.first().expect("an entry");
    assert_eq!((first.position, first.event.seq, first.event.kind.as_str()), (1, 1, "In"));
    assert_eq!((first.source.aggregate.as_str(), first.source.id.as_str()), ("Pot", "a"));
    assert_eq!(replay.last(), Some(&Frame::Live { position: 3 }));
    fill(&memory, "a", 4);
    assert_eq!(log(&mut watcher), vec![json!([4])]);
    assert_eq!(watcher.cursor(), Some(Cursor::Events(4)));
}

#[test]
fn a_view_keys_events_watch_replays_its_inbox() {
    let memory = watching();
    fill(&memory, "a", 1);
    fill(&memory, "b", 2);
    memory.settle().unwrap();
    let mut watcher = memory.watch(&total(), Mode::Events, None, None).unwrap();
    let replay = frames(&mut watcher);
    let Some(Frame::Events { entries }) = replay.first() else { panic!("{replay:?}") };
    let sources: Vec<(u64, &str, u64)> =
        entries.iter().map(|e| (e.position, e.source.id.as_str(), e.event.seq)).collect();
    assert_eq!(sources.len(), 2);
    assert!(sources.contains(&(1, "a", 1)) || sources.contains(&(1, "b", 1)), "{sources:?}");
    assert_eq!(replay.last(), Some(&Frame::Live { position: 2 }));
    // Resumed from the middle of the inbox.
    let mut resumed = memory.watch(&total(), Mode::Events, Some(Cursor::Events(1)), None).unwrap();
    assert_eq!(log(&mut resumed), vec![json!([2]), json!({ "live": 2 })]);
}

#[test]
fn replay_uses_virtual_time_and_socket_close_is_terminal() {
    let memory = watching().with_observations();
    memory
        .set_limits(Limits { watch_page_rows: 1, watch_max_sockets: 1, ..Limits::default() })
        .unwrap();
    for n in 1..=3 {
        fill(&memory, "a", n);
    }
    let mut watch = memory.watch(&pot("a"), Mode::Events, None, None).unwrap();
    assert!(memory.watch(&pot("a"), Mode::Events, None, None).is_err());
    let opening = memory.take_observations();
    let outcomes: Vec<_> = opening
        .iter()
        .filter_map(|record| match record.fact {
            Fact::Operation { operation: Operation::Watch, outcome, .. } => Some(outcome),
            _ => None,
        })
        .collect();
    assert_eq!(outcomes, [Outcome::Accepted, Outcome::Unavailable]);
    assert!(
        !opening
            .iter()
            .any(|record| matches!(record.fact, Fact::WatchReplay { .. } | Fact::WatchClose(_)))
    );
    memory.advance(17);
    assert_eq!(watch.message("unsupported"), None);
    drop(watch);
    let cancelled = memory.take_observations();
    assert!(matches!(cancelled.as_slice(), [
        gesta_memory::Observation { fact: Fact::WatchReplay { elapsed, outcome: Outcome::Cancelled }, .. },
        gesta_memory::Observation { fact: Fact::WatchClose(CloseReason::Client), .. }
    ] if elapsed.as_millis() == 17));

    let mut watch = memory.watch(&pot("a"), Mode::Events, None, None).unwrap();
    memory.advance(23);
    assert_eq!(frames(&mut watch).last(), Some(&Frame::Live { position: 3 }));
    fill(&memory, "a", 4);
    assert_eq!(log(&mut watch), vec![json!([4])]);
    drop(watch);
    let complete = memory.take_observations();
    let mut lifecycle = complete.iter().filter_map(|record| match record.fact {
        fact @ (Fact::WatchReplay { .. } | Fact::WatchClose(_)) => Some(fact),
        _ => None,
    });
    assert!(
        matches!(lifecycle.next(), Some(Fact::WatchReplay { elapsed, outcome: Outcome::Succeeded }) if elapsed.as_millis() == 23)
    );
    assert_eq!(lifecycle.next(), Some(Fact::WatchClose(CloseReason::Client)));
    assert_eq!(lifecycle.next(), None);
}

#[test]
fn events_frames_hold_at_most_a_page_of_rows_and_bytes() {
    let memory = watching();
    memory.set_limits(Limits { watch_page_rows: 2, ..Limits::default() }).unwrap();
    for n in 1..=5 {
        fill(&memory, "a", n);
    }
    let mut watcher = memory.watch(&pot("a"), Mode::Events, None, None).unwrap();
    assert_eq!(
        log(&mut watcher),
        vec![json!([1, 2]), json!([3, 4]), json!([5]), json!({ "live": 5 })]
    );
    // A byte limit below one entry still sends one entry a frame.
    memory.set_limits(Limits { watch_page_bytes: 1, ..Limits::default() }).unwrap();
    let mut small = memory.watch(&pot("a"), Mode::Events, Some(Cursor::Events(2)), None).unwrap();
    assert_eq!(log(&mut small), vec![json!([3]), json!([4]), json!([5]), json!({ "live": 5 })]);
}

#[test]
fn an_events_watch_replays_archived_segments_then_the_local_tail() {
    let memory = watching().with_observations();
    memory.set_limits(Limits { archive_keep: 2, segment_rows: 3, ..Limits::default() }).unwrap();
    for n in 1..=9 {
        fill(&memory, "a", n);
    }
    memory.settle().unwrap();
    assert!(memory.segments(&pot("a")).unwrap().len() >= 2, "history archived");
    let mut watcher = memory.watch(&pot("a"), Mode::Events, None, None).unwrap();
    let replay = log(&mut watcher);
    let positions: Vec<u64> =
        replay.iter().filter_map(Json::as_array).flatten().filter_map(Json::as_u64).collect();
    assert_eq!(positions, (1..=9).collect::<Vec<_>>());
    assert_eq!(replay.last(), Some(&json!({ "live": 9 })));
    let observations = memory.take_observations();
    assert!(observations.iter().any(|record| matches!(
        record.fact,
        Fact::Progress {
            job: gesta_host::driver::Job::Watch,
            outcome: Outcome::Succeeded,
            items: Some(1),
            ..
        }
    )));
    assert_eq!(
        observations
            .iter()
            .filter(|record| matches!(
                record.fact,
                Fact::WatchReplay { outcome: Outcome::Succeeded, .. }
            ))
            .count(),
        1
    );
}

#[test]
fn a_watch_after_a_token_says_in_its_first_frame_whether_the_key_caught_up() {
    let memory = watching();
    let token = fill_token(&memory, "a", 10);
    let mut watcher = memory.watch(&total(), Mode::State, None, Some(&token)).unwrap();
    let first = frames(&mut watcher);
    assert!(
        matches!(first.as_slice(), [Frame::State { version: 1, caught_up: Some(true), .. }]),
        "{first:?}"
    );
    // At the key's point already, it still gets that first frame.
    let current = Some(Cursor::State { rev: 1, version: 1, rewrites: 0 });
    let mut current = memory.watch(&total(), Mode::State, current, Some(&token)).unwrap();
    assert!(matches!(
        frames(&mut current).as_slice(),
        [Frame::State { caught_up: Some(true), .. }]
    ));
    // A key that never gets there: the first frame says so.
    memory.set_fault_targets(["Coins.view:Total/"]);
    memory.set_faults(Faults { fail_delivery: 1.0, ..Faults::default() });
    let token = fill_token(&memory, "b", 5);
    let mut late = memory.watch(&total(), Mode::State, None, Some(&token)).unwrap();
    assert!(
        matches!(
            frames(&mut late).as_slice(),
            [Frame::State { version: 1, caught_up: Some(false), .. }]
        ),
        "the key never applies b's fill"
    );
}

#[test]
fn a_watch_refuses_a_retired_token_before_running_any_alarms() {
    let memory = watching();
    let token = fill_token(&memory, "a", 10);
    let pending = memory.pending().unwrap();
    let now = memory.now();
    memory.set_token_keys(gesta_host::TokenKeys::new(&"Q".repeat(43), &[]).unwrap());
    let error = memory.watch(&total(), Mode::State, None, Some(&token)).err();
    assert!(matches!(
        error,
        Some(gesta_memory::MemoryError::Host(gesta_host::HostError::InvalidToken))
    ));
    assert_eq!(memory.pending().unwrap(), pending);
    assert_eq!(memory.now(), now);
    assert_eq!(memory.read(&total()).unwrap().version, 0);
}

#[test]
fn a_bad_cursor_is_refused_with_400_and_what_is_not_a_view_or_aggregate_with_404() {
    let memory = watching();
    fill(&memory, "a", 1);
    let past = memory.watch(&pot("a"), Mode::Events, Some(Cursor::Events(5)), None).err();
    assert_eq!(past.map(|e| e.status()), Some(400));
    let other = Some(Cursor::State { rev: 1, version: 1, rewrites: 0 });
    let mismatched = memory.watch(&pot("a"), Mode::Events, other, None).err();
    assert_eq!(mismatched.map(|e| e.status()), Some(400));
    let token = fill_token(&memory, "a", 2);
    let after = memory.watch(&pot("a"), Mode::State, None, Some(&token)).err();
    assert_eq!(after.map(|e| e.status()), Some(400), "after is for a view's state watch");
    let reactive = Memory::new(reactive());
    let policy = reactive.watch(&spill("x"), Mode::State, None, None).err();
    assert_eq!(policy.map(|e| e.status()), Some(404));
}

#[test]
fn sockets_close_at_their_maximum_age_in_batches_and_a_watcher_resumes_from_its_cursor() {
    let memory = watching();
    memory.set_limits(Limits { watch_max_age: 100_000, ..Limits::default() }).unwrap();
    fill(&memory, "a", 10);
    memory.settle().unwrap();
    let mut first = memory.watch(&total(), Mode::State, None, None).unwrap();
    memory.advance(5_000);
    let mut second = memory.watch(&total(), Mode::State, None, None).unwrap();
    memory.advance(20_000);
    let mut third = memory.watch(&total(), Mode::State, None, None).unwrap();
    for watcher in [&mut first, &mut second, &mut third] {
        assert_eq!(states(watcher), vec![(1, json!(10))]);
    }
    // At the first deadline, every socket due within a tenth of the maximum age closes with it.
    memory.advance(75_000);
    for watcher in [&mut first, &mut second] {
        assert_eq!(states(watcher), vec![]);
        assert_eq!(watcher.closed(), Some((4001, "reauthorize")));
    }
    assert_eq!(third.closed(), None);
    fill(&memory, "b", 5);
    assert_eq!(states(&mut third), vec![(2, json!(15))]);
    // A reconnect resumes from the cursor.
    first.reconnect().unwrap();
    assert_eq!(states(&mut first), vec![(2, json!(15))]);
    memory.advance(25_000);
    assert_eq!(states(&mut third), vec![]);
    assert_eq!(third.closed(), Some((4001, "reauthorize")));
    assert_eq!(first.closed(), None, "its new socket has its own deadline");
}

#[test]
fn an_object_refuses_a_watcher_past_its_most_with_503() {
    let memory = watching();
    memory.set_limits(Limits { watch_max_sockets: 2, ..Limits::default() }).unwrap();
    let _first = memory.watch(&total(), Mode::State, None, None).unwrap();
    let mut second = memory.watch(&total(), Mode::Events, None, None).unwrap();
    let full = memory.watch(&total(), Mode::State, None, None).err();
    assert_eq!(full.as_ref().map(|e| e.status()), Some(503));
    assert_eq!(full.and_then(|e| e.defer()), Some(1_000));
    second.disconnect();
    assert!(memory.watch(&total(), Mode::State, None, None).is_ok());
}

/// Positions an events watch of pot `a` hears, archived history included, reconnecting after
/// every close, and the steps it took; `crash` strikes at a step counted from the watch.
fn replay(crash: Option<(usize, Crash)>) -> (Vec<u64>, usize) {
    let memory = watching();
    memory.set_limits(Limits { archive_keep: 2, segment_rows: 3, ..Limits::default() }).unwrap();
    for n in 1..=9 {
        fill(&memory, "a", n);
    }
    memory.settle().unwrap();
    let start = memory.steps();
    if let Some((step, crash)) = crash {
        memory.crash_at(start + step, crash);
    }
    let mut watcher = memory.watch(&pot("a"), Mode::Events, None, None).unwrap();
    let mut positions = Vec::new();
    let mut live = 0;
    while live < 2 {
        match watcher.next_frame().unwrap() {
            Some(Frame::Events { entries }) => positions.extend(entries.iter().map(|e| e.position)),
            Some(Frame::Live { .. }) => {
                live += 1;
                fill(&memory, "a", 10);
            }
            Some(other) => panic!("not an events frame: {other:?}"),
            None if watcher.closed().is_some() => watcher.reconnect().unwrap(),
            None => break,
        }
    }
    (positions, memory.steps() - start)
}

#[test]
fn crashes_around_every_watch_step_lose_no_entry_and_repeat_none() {
    let (positions, steps) = replay(None);
    assert_eq!(positions, (1..=10).collect::<Vec<_>>());
    assert!(steps >= 8, "the replay fetched segments in steps: {steps}");
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let (crashed, _) = replay(Some((step, crash)));
            assert_eq!(crashed, positions, "crash {crash:?} at step {step}");
        }
    }
}

/// `Total`, now counting the events it applied too: a `REV` bump, refolded from its inbox.
struct TotalV2;

impl View for TotalV2 {
    const NAME: &'static str = "Total";
    const REV: u32 = 2;
    type State = (i64, u64);

    fn initial(_: &str) -> (i64, u64) {
        (0, 0)
    }
}

impl ViewOf<Pot> for TotalV2 {
    fn keys(_: &Envelope<Coins>) -> Keys {
        Keys::one("all")
    }

    fn evolve(total: &mut (i64, u64), e: &Envelope<Coins>) {
        Pot::evolve(&mut total.0, &e.event);
        total.1 += 1;
    }
}

/// The watched model with `TotalV2`, a new revision of the total.
fn watched_v2() -> Model {
    Model::builder("Coins")
        .aggregate::<Pot>(|a| a.handles::<Fill>())
        .decision::<Move>(|d| d.reads::<Pot>())
        .view::<TotalV2>(|v| v.of::<Pot>())
        .view::<Purse>(|v| v.of::<Pot>())
        .archive(ARCHIVE)
        .build()
        .expect("valid model")
}

#[test]
fn a_deploy_keeps_sockets_and_each_hears_the_new_revision() {
    let memory = watching();
    fill(&memory, "a", 10);
    fill(&memory, "b", 5);
    memory.settle().unwrap();
    let mut watcher = memory.watch(&total(), Mode::State, None, None).unwrap();
    assert_eq!(states(&mut watcher), vec![(2, json!(15))]);
    // A deploy restarts the object on the new build, which takes over its sockets.
    memory.upgrade(watched_v2());
    assert_eq!(states(&mut watcher), vec![]);
    assert_eq!(watcher.closed(), None);
    // The next request refolds the key, and the socket hears the new revision.
    memory.read(&total()).unwrap();
    let refolded = frames(&mut watcher);
    assert!(
        matches!(refolded.as_slice(), [Frame::State { rev: 2, version: 2, .. }]),
        "{refolded:?}"
    );
    assert_eq!(watcher.cursor(), Some(Cursor::State { rev: 2, version: 2, rewrites: 0 }));
    assert_eq!(watcher.closed(), None);
}

#[test]
fn a_watcher_back_on_a_new_revision_hears_it_whatever_its_version() {
    let memory = watching();
    fill(&memory, "a", 10);
    fill(&memory, "b", 5);
    memory.settle().unwrap();
    let mut watcher = memory.watch(&total(), Mode::State, None, None).unwrap();
    assert_eq!(states(&mut watcher), vec![(2, json!(15))]);
    watcher.disconnect();
    memory.upgrade(watched_v2());
    assert_eq!(watcher.closed(), Some((1006, "")));
    watcher.reconnect().unwrap();
    let refolded = frames(&mut watcher);
    assert!(
        matches!(refolded.as_slice(), [Frame::State { rev: 2, version: 2, .. }]),
        "{refolded:?}"
    );
    assert_eq!(watcher.cursor(), Some(Cursor::State { rev: 2, version: 2, rewrites: 0 }));
}

#[test]
fn every_state_frame_holds_the_state_the_key_had_at_its_point() {
    let memory = watching();
    let mut watcher = memory.watch(&total(), Mode::State, None, None).unwrap();
    let mut seen = frames(&mut watcher);
    for n in 1..=3 {
        fill(&memory, "a", n);
        seen.extend(frames(&mut watcher));
        accepted(memory.decide(&shift(&format!("m-{n}"), "a", &["b"], 1)));
        seen.extend(frames(&mut watcher));
    }
    assert_eq!(seen.len(), 7, "{seen:?}");
    for frame in seen {
        let Frame::State { rev, version, state, .. } = frame else { panic!("{frame:?}") };
        assert_eq!(memory.state_at(&total(), rev, version), Some(state), "at {rev}.{version}");
    }
    assert_eq!(memory.state_at(&total(), 1, 99), None, "a point the key never had");
}

/// Two decisions move coins between pots while a state watch of the total and an events watch
/// of pot `a` follow them; the state watch drops its connection between them and reconnects.
/// Under every schedule each total frame shows 15, never part of a move, and the explorer's
/// own checks hold: every frame matches the key at its point, events are gap-free, and at the
/// end every watcher holds the current point.
#[test]
fn watchers_see_whole_decisions_and_resume_without_a_gap_under_every_schedule() {
    let explored = Explorer::new(watched())
        .limits(Limits { directory: Shape { depth: 0, leaf: 256 }, ..Limits::default() })
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 400 }.with_env())
        .invariant(|memory| {
            for frame in memory.watched(&total()) {
                if let Frame::State { version, state, .. } = &frame
                    && *version > 0
                    && state != &json!(15)
                {
                    return Err(format!("the total's watch shows {state} at {version}"));
                }
            }
            Ok(())
        })
        .explore(|world| {
            fill(world.memory(), "a", 10);
            fill(world.memory(), "b", 5);
            world.memory().settle().expect("settle");
            let total = world.watch(&total(), Mode::State).expect("watch the total");
            world.watch(&pot("a"), Mode::Events).expect("watch pot a");
            accepted(world.decide(&shift("m-1", "a", &["b"], 4)));
            world.disconnect(total);
            accepted(world.decide(&shift("m-2", "b", &["a"], 1)));
            world.reconnect(total).expect("reconnect");
        })
        .unwrap();
    println!("watch: {explored}");
    assert!(explored.schedules > 20, "{explored}");
}

/// A state watch of the total and an events watch of pot `a` stay open while a build with
/// `TotalV2` rolls out, each object moving to it at its own step, and a fill races the
/// rollout; a schedule may crash once, at any background step. Under every schedule the total's
/// watcher ends on the new revision without reconnecting, and the explorer's own checks hold:
/// every frame matches the key at its point, events are gap-free, and each watcher ends at the
/// current point.
#[test]
fn watchers_keep_their_sockets_through_a_rollout_under_every_schedule() {
    let explored = Explorer::new(watched())
        .limits(Limits { directory: Shape { depth: 0, leaf: 256 }, ..Limits::default() })
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 1, depth: 400 }.with_env())
        .check(|memory| {
            let last = memory.watched(&total()).into_iter().rev().find_map(|frame| match frame {
                Frame::State { rev, version, .. } => Some((rev, version)),
                _ => None,
            });
            match last {
                Some((2, _)) => Ok(()),
                other => Err(format!("the total's watch ended at {other:?}, not revision 2")),
            }
        })
        .explore(|world| {
            fill(world.memory(), "a", 10);
            fill(world.memory(), "b", 5);
            world.memory().settle().expect("settle");
            world.watch(&total(), Mode::State).expect("watch the total");
            world.watch(&pot("a"), Mode::Events).expect("watch pot a");
            world.rollout(watched_v2());
            world.send(&pot("a"), &fill_request("a", 1)).expect("fill after the rollout");
        })
        .unwrap();
    println!("rollout: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}

#[test]
fn a_story_watches_a_view_key_and_asserts_every_state_it_showed() {
    Story::new(watched())
        .given::<Pot>("a", [Coins::In { n: 10 }])
        .given::<Pot>("b", [Coins::In { n: 5 }])
        .watch_view::<Total>("all")
        .decide::<Move>(Shift { from: "a".into(), to: vec!["b".into()], n: 4 })
        .then_reply(vec![6, 9])
        .then_events::<Pot>("a", [Coins::Out { n: 4 }])
        .then_events::<Pot>("b", [Coins::In { n: 4 }])
        .then_watched::<Total>("all", [15, 15]);
}

#[test]
#[should_panic(
    expected = "then_watched Coins.view:Total/all:\n  expected [15]\n  actual   [15,15]"
)]
fn a_story_fails_when_a_watch_showed_other_states() {
    Story::new(watched())
        .given::<Pot>("a", [Coins::In { n: 10 }])
        .given::<Pot>("b", [Coins::In { n: 5 }])
        .watch_view::<Total>("all")
        .decide::<Move>(Shift { from: "a".into(), to: vec!["b".into()], n: 4 })
        .then_reply(vec![6, 9])
        .then_events::<Pot>("a", [Coins::Out { n: 4 }])
        .then_events::<Pot>("b", [Coins::In { n: 4 }])
        .then_watched::<Total>("all", [15]);
}

fn fill_request(id: &str, n: i64) -> CommandRequest {
    CommandRequest {
        command: "Fill".into(),
        payload: json!({ "n": n }),
        meta: SendMeta { command_id: format!("fill-{id}-{n}"), ..SendMeta::default() },
    }
}

/// Events watches replay pot `a`'s log and the total's inbox, most of both archived, while two
/// more fills race the replay; a schedule may crash once, at any background step, the watch
/// step's fetches included. Each watcher hears exactly the stored log, with no gap or repeat,
/// and ends at its end.
#[test]
fn events_watches_replay_archived_history_while_commands_race_them_under_every_schedule() {
    let explored = Explorer::new(watched())
        .limits(Limits {
            archive_keep: 2,
            segment_rows: 3,
            directory: Shape { depth: 0, leaf: 256 },
            ..Limits::default()
        })
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 1, depth: 600 }.with_env())
        .explore(|world| {
            for n in 1..=7 {
                fill(world.memory(), "a", n);
            }
            world.memory().settle().expect("settle");
            world.watch(&pot("a"), Mode::Events).expect("watch pot a");
            world.watch(&total(), Mode::Events).expect("watch the total");
            for n in 8..=9 {
                accepted(world.send(&pot("a"), &fill_request("a", n)));
            }
        })
        .unwrap();
    println!("archived replay: {explored}");
    assert!(explored.schedules > 20, "{explored}");
}
