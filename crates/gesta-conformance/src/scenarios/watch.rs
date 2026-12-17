//! Watches: a view key or an aggregate instance followed over a socket.

use gesta_core::{Json, StreamId};
use gesta_host::watch::{Cursor, Frame, Mode, PING, PONG, UNSUPPORTED, Watch, Watcher};
use gesta_host::{Mark, Token};
use serde_json::json;

use super::{Outcome, accepted, credit, ensure, ids, ledger, read_until, request, send, view};
use crate::fixture::{Ledger, Totals};
use crate::{Harness, WatchReply, failure};

/// Most frames a scenario reads from one watch before giving up.
const MAX_FRAMES: usize = 64;

fn totals() -> &'static str {
    <Totals as gesta_core::View>::NAME
}

/// The watch's frames, up to and including the first for which `done` holds.
pub(super) async fn frames_until<W: Watcher>(
    watcher: &mut W,
    what: &str,
    done: impl Fn(&Frame) -> bool,
) -> Result<Vec<Frame>, String> {
    let mut frames = Vec::new();
    while frames.len() < MAX_FRAMES {
        match watcher.next().await {
            Some(Ok(frame)) => {
                let last = done(&frame);
                frames.push(frame);
                if last {
                    return Ok(frames);
                }
            }
            Some(Err(error)) => return Err(format!("{what}: {}", failure(error))),
            None => return Err(format!("{what}: the watch ended after {frames:?}")),
        }
    }
    Err(format!("{what}: {MAX_FRAMES} frames and still not done: {frames:?}"))
}

/// Open a watch, as the suite compares errors.
pub(super) async fn watch<'a, H: Harness>(
    harness: &'a H,
    target: &gesta_core::Address,
    mode: Mode,
    cursor: Option<Cursor>,
    after: Option<&Token>,
) -> Result<H::Watcher<'a>, String> {
    Ok(Watch::watch(harness, target, mode, cursor, after).await.map_err(failure)?)
}

/// The status a watch that must be refused was refused with (`0` if it opened).
async fn refused<H: Harness>(
    harness: &H,
    target: &gesta_core::Address,
    mode: Mode,
    cursor: Option<Cursor>,
    after: Option<&Token>,
) -> u16 {
    match Watch::watch(harness, target, mode, cursor, after).await {
        Ok(_) => 0,
        Err(error) => failure(error).status,
    }
}

/// A top-level field of JSON (`null` if absent).
fn at<'a>(json: &'a Json, field: &str) -> &'a Json {
    json.get(field).unwrap_or(&Json::Null)
}

/// An entry of an events frame: its position, its event's kind and its amount.
type Entry = (u64, String, Json);

fn version_of(frame: &Frame) -> Option<u64> {
    match frame {
        Frame::State { version, .. } => Some(*version),
        _ => None,
    }
}

fn last_position(frame: &Frame) -> Option<u64> {
    match frame {
        Frame::Events { entries } => entries.last().map(|entry| entry.position),
        _ => None,
    }
}

/// Every frame is a `Totals` state whose version moved past the last one's, showing the
/// balance `sums[version]`: what the key held at that version, its events in order.
fn check_totals(frames: &[Frame], sums: &[u64]) -> Outcome {
    let mut last = None;
    for frame in frames {
        let Frame::State { version, state, .. } = frame else {
            return Err(format!("a state watch sent {frame:?}"));
        };
        ensure(last.is_none_or(|last| *version > last), || {
            format!("versions must only move forward: {frames:?}")
        })?;
        last = Some(*version);
        let expected = usize::try_from(*version).ok().and_then(|v| sums.get(v));
        ensure(
            expected.is_some_and(|sum| *at(state, "balance") == json!(sum))
                && *at(state, "in_order") == json!(true),
            || format!("version {version} must show balance {expected:?}, in order: {state}"),
        )?;
    }
    Ok(())
}

/// The entries of events frames, as (position, kind, amount), and the position of the `Live`
/// frame, if one came.
fn entries(frames: &[Frame]) -> Result<(Vec<Entry>, Option<u64>), String> {
    let mut entries = Vec::new();
    let mut live = None;
    for frame in frames {
        match frame {
            Frame::Events { entries: page } => entries.extend(page.iter().map(|entry| {
                let event = &entry.event;
                (entry.position, event.kind.clone(), at(&event.payload, "amount").clone())
            })),
            Frame::Live { position } => live = Some(*position),
            Frame::State { .. } => return Err(format!("an events watch sent {frame:?}")),
        }
    }
    Ok((entries, live))
}

fn credited(position: u64, amount: u64) -> Entry {
    (position, "Credited".to_string(), json!(amount))
}

pub(crate) async fn a_state_watch_sees_each_change_and_resumes_from_its_cursor<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "watch-state");
    let key = id("l");
    let target = view(totals(), &key);
    let sums = [0, 1, 3, 7, 15];

    let mut watcher = watch(harness, &target, Mode::State, None, None).await?;
    let first = frames_until(&mut watcher, "the first frame", |_| true).await?;
    ensure(first.iter().map(version_of).eq([Some(0)]), || {
        format!("a key never written is watched from its initial state: {first:?}")
    })?;
    check_totals(&first, &sums)?;

    for (n, amount) in [1, 2, 4].into_iter().enumerate() {
        accepted(send(harness, &ledger(&key), &credit(&id(&format!("c{n}")), amount)).await?)?;
    }
    let seen = frames_until(&mut watcher, "the credits", |f| version_of(f) == Some(3)).await?;
    check_totals(&seen, &sums)?;
    let cursor = Watcher::cursor(&watcher);
    ensure(cursor == Some(Cursor::State { rev: 1, version: 3, rewrites: 0 }), || {
        format!("the cursor is the last frame's point: {cursor:?}")
    })?;
    drop(watcher);

    // Resumed from its cursor, the watch shows only what it missed.
    accepted(send(harness, &ledger(&key), &credit(&id("c3"), 8)).await?)?;
    let mut again = watch(harness, &target, Mode::State, cursor, None).await?;
    let resumed =
        frames_until(&mut again, "the resumed watch", |f| version_of(f) == Some(4)).await?;
    ensure(resumed.iter().map(version_of).eq([Some(4)]), || {
        format!("a resumed watch starts past its cursor: {resumed:?}")
    })?;
    check_totals(&resumed, &sums)
}

pub(crate) async fn an_events_watch_replays_a_view_keys_inbox_then_follows<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "watch-events");
    let key = id("l");
    let target = view(totals(), &key);
    for (n, amount) in [1, 2].into_iter().enumerate() {
        accepted(send(harness, &ledger(&key), &credit(&id(&format!("c{n}")), amount)).await?)?;
    }
    read_until(harness, &target, |snapshot| snapshot.version == 2).await?;

    let mut watcher = watch(harness, &target, Mode::Events, None, None).await?;
    let replay =
        frames_until(&mut watcher, "the replay", |f| matches!(f, Frame::Live { .. })).await?;
    let (replayed, live) = entries(&replay)?;
    ensure(replayed == [credited(1, 1), credited(2, 2)] && live == Some(2), || {
        format!("the inbox, then live at its end: {replay:?}")
    })?;

    accepted(send(harness, &ledger(&key), &credit(&id("c2"), 4)).await?)?;
    let follow = frames_until(&mut watcher, "the follow", |f| last_position(f) == Some(3)).await?;
    let (followed, _) = entries(&follow)?;
    ensure(followed == [credited(3, 4)], || format!("then each entry as it applies: {follow:?}"))?;

    // Resumed inside the inbox: the rest of it, then live.
    let mut again = watch(harness, &target, Mode::Events, Some(Cursor::Events(1)), None).await?;
    let rest =
        frames_until(&mut again, "the resumed replay", |f| matches!(f, Frame::Live { .. })).await?;
    let (rest_entries, live) = entries(&rest)?;
    ensure(rest_entries == [credited(2, 2), credited(3, 4)] && live == Some(3), || {
        format!("a resumed events watch replays only what follows its cursor: {rest:?}")
    })
}

pub(crate) async fn an_aggregate_is_watched_in_both_modes<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "watch-aggregate");
    let target = ledger(&id("l"));
    accepted(send(harness, &target, &credit(&id("c1"), 3)).await?)?;
    accepted(send(harness, &target, &request(&id("d1"), "Debit", json!({ "amount": 1 }))).await?)?;

    let mut state = watch(harness, &target, Mode::State, None, None).await?;
    let mut events = watch(harness, &target, Mode::Events, None, None).await?;
    let first = frames_until(&mut state, "the state", |_| true).await?;
    ensure(
        matches!(first.as_slice(), [Frame::State { version: 2, state, .. }]
            if *at(state, "balance") == json!(2)),
        || format!("an aggregate's state watch starts at its state: {first:?}"),
    )?;
    let replay = frames_until(&mut events, "the log", |f| matches!(f, Frame::Live { .. })).await?;
    let (replayed, live) = entries(&replay)?;
    let debited = (2, "Debited".to_string(), json!(1));
    ensure(replayed == [credited(1, 3), debited] && live == Some(2), || {
        format!("an aggregate's events watch replays its log: {replay:?}")
    })?;

    accepted(send(harness, &target, &credit(&id("c2"), 5)).await?)?;
    let moved = frames_until(&mut state, "the next state", |f| version_of(f) == Some(3)).await?;
    ensure(
        matches!(moved.as_slice(), [Frame::State { version: 3, state, .. }]
            if *at(state, "balance") == json!(7)),
        || format!("each command moves the state watch: {moved:?}"),
    )?;
    let follow =
        frames_until(&mut events, "the next event", |f| last_position(f) == Some(3)).await?;
    let (followed, _) = entries(&follow)?;
    ensure(followed == [credited(3, 5)], || format!("and the events watch: {follow:?}"))
}

pub(crate) async fn a_state_watch_after_a_token_starts_caught_up<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "watch-after");
    let key = id("l");
    let target = view(totals(), &key);
    let receipt = accepted(send(harness, &ledger(&key), &credit(&id("c1"), 5)).await?)?;
    let token = Token::decode(&receipt.token).map_err(|e| format!("token: {e}"))?;

    // No settle: the watch waits for the delivery, as a read after the token does. A wait that
    // runs out (under injected faults) says so, and the suite tries again.
    let mut last = Vec::new();
    for _ in 0..harness.patience().max(1) {
        let mut watcher = watch(harness, &target, Mode::State, None, Some(&token)).await?;
        last = frames_until(&mut watcher, "the first frame", |_| true).await?;
        match last.as_slice() {
            [Frame::State { caught_up: Some(true), state, .. }] => {
                ensure(*at(state, "balance") == json!(5), || {
                    format!("a caught-up first frame shows the token's write: {last:?}")
                })?;
                break;
            }
            [Frame::State { caught_up: Some(false), .. }] => harness.settle().await?,
            _ => return Err(format!("the first frame says whether it caught up: {last:?}")),
        }
    }
    ensure(matches!(last.as_slice(), [Frame::State { caught_up: Some(true), .. }]), || {
        format!("the watch never caught up: {last:?}")
    })?;

    // A mark the key never reaches: the watch opens when the wait runs out, and says so.
    let mut beyond = Token::default();
    let source = StreamId::new(<Ledger as gesta_core::Aggregate>::NAME, &key);
    beyond.add(Mark { view: totals().into(), key: key.clone(), source, seq: 99 });
    let mut watcher = watch(harness, &target, Mode::State, None, Some(&beyond)).await?;
    let first = frames_until(&mut watcher, "a first frame that cannot catch up", |_| true).await?;
    ensure(
        matches!(first.as_slice(), [Frame::State { caught_up: Some(false), version: 1, .. }]),
        || format!("a key that never catches up says so, at its state then: {first:?}"),
    )?;
    drop(watcher);

    // A key the token never reached does not wait for it.
    let never = view(totals(), &id("never"));
    let mut watcher = watch(harness, &never, Mode::State, None, Some(&token)).await?;
    let first = frames_until(&mut watcher, "an unreached key's first frame", |_| true).await?;
    ensure(
        matches!(first.as_slice(), [Frame::State { version: 0, caught_up: Some(true), .. }]),
        || format!("a key the token did not reach is caught up at once: {first:?}"),
    )?;

    // `after` is for a view's state watch only.
    let status = refused(harness, &target, Mode::Events, None, Some(&token)).await;
    ensure(status == 400, || format!("`after` on an events watch is refused with 400: {status}"))?;
    let status = refused(harness, &ledger(&key), Mode::State, None, Some(&token)).await;
    ensure(status == 400, || format!("`after` on an aggregate is refused with 400: {status}"))
}

pub(crate) async fn a_watch_answers_ping_and_refuses_what_it_cannot_serve<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "watch-refuse");
    let key = id("l");
    let target = view(totals(), &key);
    accepted(send(harness, &ledger(&key), &credit(&id("c1"), 1)).await?)?;
    read_until(harness, &target, |snapshot| snapshot.version == 1).await?;

    let reply = harness.send_on_watch(&target, PING).await?;
    ensure(reply == WatchReply::Text(PONG.to_string()), || {
        format!("ping is answered pong: {reply:?}")
    })?;
    let reply = harness.send_on_watch(&target, "hello").await?;
    ensure(reply == WatchReply::Closed(UNSUPPORTED), || {
        format!("anything else closes the socket with 1003: {reply:?}")
    })?;

    let other_mode = Some(Cursor::State { rev: 1, version: 1, rewrites: 0 });
    let status = refused(harness, &target, Mode::Events, other_mode, None).await;
    ensure(status == 400, || format!("a cursor of the other mode is refused with 400: {status}"))?;
    let past = Some(Cursor::Events(5));
    let status = refused(harness, &target, Mode::Events, past, None).await;
    ensure(status == 400, || format!("a cursor past the inbox is refused with 400: {status}"))
}
