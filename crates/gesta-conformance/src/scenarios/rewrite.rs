//! Rewriting history: a rewrite that clears a field, one that drops events, a delete, and the
//! rewrites a policy and a saga send.

use gesta_core::{Address, Json, directory};
use gesta_host::watch::{Frame, Mode};
use gesta_host::{
    DomainExt, Revealed, RewriteReceipt, RewriteRequest, RewriteResponse, RunState, RunStatus,
};
use serde_json::json;

use super::watch::{frames_until, watch};
use super::{
    Outcome, accepted, at, decode, ensure, field, ids, ledger, name, note, profile, read,
    read_after, read_until, request, reveal, send, view,
};
use crate::fixture::profile::{Closer, Closure, DropNotes, Profile};
use crate::fixture::{ClearMemos, Totals};
use crate::{Harness, failure};

/// The receipt of a rewrite that ended, or what it answered instead.
fn done(answer: RewriteResponse) -> Result<RewriteReceipt, String> {
    match answer {
        RewriteResponse::Done { receipt } => Ok(receipt),
        other => Err(format!("expected a finished rewrite, got {other:?}")),
    }
}

/// Every event of `target`'s log, as an events watch replays it up to `live`: each one's kind
/// and payload.
async fn log<H: Harness>(
    harness: &H,
    target: &gesta_core::Address,
) -> Result<Vec<(String, Json)>, String> {
    let mut events = watch(harness, target, Mode::Events, None, None).await?;
    let replay = frames_until(&mut events, "the log", |f| matches!(f, Frame::Live { .. })).await?;
    let mut log = Vec::new();
    for frame in replay {
        if let Frame::Events { entries } = frame {
            log.extend(entries.into_iter().map(|e| (e.event.kind, e.event.payload)));
        }
    }
    Ok(log)
}

pub(crate) async fn a_rewrite_clears_a_field_in_history_and_a_resend_answers_its_receipt<
    H: Harness,
>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "rewrite-memos");
    let key = id("l");
    let target = ledger(&key);
    let bulk = request(&id("b1"), "Bulk", json!({ "count": 3, "memo_bytes": 16 }));
    accepted(send(harness, &target, &bulk).await?)?;
    accepted(send(harness, &target, &request(&id("c1"), "Credit", json!({ "amount": 2 }))).await?)?;
    let before = read(harness, &target).await?;

    let receipt = done(harness.rewrite::<ClearMemos>(&key, &(), id("r1")).await.map_err(failure)?)?;
    ensure(receipt.changed == 3, || format!("three memos cleared: {receipt:?}"))?;
    let again = done(harness.rewrite::<ClearMemos>(&key, &(), id("r1")).await.map_err(failure)?)?;
    ensure(again == receipt, || format!("a resend answers the receipt: {again:?}"))?;

    let log = log(harness, &target).await?;
    let memos: Vec<_> = log.iter().filter(|(_, payload)| payload.get("memo").is_some()).collect();
    ensure(log.len() == 4 && memos.is_empty(), || format!("the log after the rewrite: {log:?}"))?;
    let after = read(harness, &target).await?;
    ensure((&after.state, after.version) == (&before.state, before.version), || {
        format!("the state and version are kept: {before:?} then {after:?}")
    })?;
    let totals = view(<Totals as gesta_core::View>::NAME, &key);
    let totals = read_after(harness, &totals, &receipt.token).await?;
    ensure(field(&totals, "credits") == json!(4), || format!("the totals: {totals:?}"))
}

/// A rewrite the aggregate does not have, and a delete of an aggregate not declared
/// `.deletable()`, are not found: `404` on every platform, before the instance is reached.
pub(crate) async fn a_rewrite_the_aggregate_lacks_is_not_found<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "rewrite-unknown");
    let key = id("l");
    let target = ledger(&key);
    accepted(send(harness, &target, &request(&id("c1"), "Credit", json!({ "amount": 1 }))).await?)?;
    for rewrite in ["Nowhere", gesta_core::DELETE_REWRITE] {
        let sent = RewriteRequest { rewrite: rewrite.into(), input: Json::Null, id: id("r1") };
        match harness.rewrite_history(&target, &sent).await.map_err(failure) {
            Err(refused) if refused.status == 404 => {}
            other => return Err(format!("{rewrite} of a ledger must answer 404, got {other:?}")),
        }
    }
    Ok(())
}

pub(crate) async fn a_rewrite_drops_events_and_the_view_they_reached_refolds<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "rewrite-drop");
    let key = id("p");
    let target = profile(&key);
    accepted(send(harness, &target, &name(&id("c1"), "Dee")).await?)?;
    accepted(send(harness, &target, &note(&id("c2"), &id("owner"), "one")).await?)?;
    let last = accepted(send(harness, &target, &note(&id("c3"), &id("owner"), "two")).await?)?;

    let receipt = done(harness.rewrite::<DropNotes>(&key, &(), id("r1")).await.map_err(failure)?)?;
    ensure(receipt.changed == 2, || format!("two notes dropped: {receipt:?}"))?;
    let card = read(harness, &target).await?;
    ensure(at(&card, "/notes") == json!([]) && card.version == 3, || {
        format!("the profile keeps its name and version: {card:?}")
    })?;
    let profiles = view("Profiles", &key);
    let write = decode(&last.token)?;
    let rewrite = decode(&receipt.token)?;
    let merged = harness.merge_tokens(&write, &rewrite).await.map_err(failure)?;
    ensure(
        merged.marks_for(&profiles) == [(last.stream.clone(), last.version)]
            && merged.rewrites_for(&profiles) == [(last.stream, id("r1"))],
        || "a merge must keep the event and rewrite marks".into(),
    )?;
    let shown = read_after(harness, &profiles, &merged.encode()).await?;
    ensure(at(&shown, "/notes") == json!([]) && field(&shown, "name") != Json::Null, || {
        format!("the view refolded without the notes: {shown:?}")
    })
}

const DROP: &str = <DropNotes as gesta_core::Rewrite>::NAME;

async fn rewrite_until<H: Harness>(
    harness: &H,
    run: &str,
    state: RunState,
) -> Result<RunStatus, String> {
    let mut last = None;
    for _ in 0..harness.patience().max(1) * 3 {
        harness.settle().await?;
        let status = harness.rewrite_run_status(DROP, run).await?;
        if status.state == state {
            return Ok(status);
        }
        last = Some(status);
    }
    Err(format!("{DROP}/{run} never reached {state:?}: {last:?}"))
}

/// A leaf with no listings when the pass arrives need not remember it. Put all three profiles
/// on the same leaf so the open run and the closed run face the same late listing.
fn sibling(leaf: &Address, prefix: &str) -> Result<String, String> {
    (0..=u16::MAX)
        .map(|n| format!("{prefix}-{n}"))
        .find(|key| directory::hash_of(&leaf.name, key).starts_with(&leaf.key))
        .ok_or_else(|| format!("no profile for {leaf}"))
}

async fn list_profile<H: Harness>(harness: &H, key: &str) -> Outcome {
    let target = profile(key);
    accepted(send(harness, &target, &note("note", key, "one")).await?)?;
    harness.drain(&target).await
}

pub(crate) async fn closing_a_rewrite_run_ends_late_rewrites_and_keeps_the_report<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "close");
    let run = harness.run_id();
    let first = profile(&id("first"));
    let hash = directory::hash_of(&first.name, &first.key);
    let leaf = Address::directory(&first.name, directory::Shape::default().leaf_path(&hash));
    let late = sibling(&leaf, &id("late"))?;
    let after = sibling(&leaf, &id("after"))?;

    let invalid = [(DROP, "bad.run", 400), ("Nowhere", &run, 404), (DROP, &run, 409)];
    for (rewrite, name, status) in invalid {
        let answer = harness.close_rewrite_run(rewrite, name).await;
        ensure(matches!(&answer, Err(e) if e.status == status), || {
            format!("closing {rewrite}/{name} must answer {status}: {answer:?}")
        })?;
    }
    let idle = harness.rewrite_run_status(DROP, &run).await?;
    ensure(idle.state == RunState::Idle, || format!("a refused close began a run: {idle:?}"))?;

    list_profile(harness, &first.key).await?;
    let begun = harness.rewrite_run(DROP, &run, &Json::Null).await?;
    ensure(begun.state == RunState::Rewriting, || format!("starting {DROP}: {begun:?}"))?;
    let complete = rewrite_until(harness, &run, RunState::Complete).await?;
    ensure(
        complete.finished.is_some()
            && complete.closed_at.is_none()
            && complete.passes.last().is_some_and(|p| p.counts.events > 0 && p.counts.failed == 0),
        || format!("the run must have dropped the first note: {complete:?}"),
    )?;
    ensure(field(&read(harness, &first).await?, "notes") == json!([]), || {
        "the first profile kept its note".into()
    })?;

    // Complete is still open. An instance first listed now receives the run's null input.
    list_profile(harness, &late).await?;
    read_until(harness, &profile(&late), |s| field(s, "notes") == json!([])).await?;

    let closing = harness.close_rewrite_run(DROP, &run).await?;
    let mut expected = RunStatus { state: RunState::Closing, ..complete };
    ensure(closing == expected, || {
        format!("expected the original report while closing: {expected:?}, got {closing:?}")
    })?;
    let retry = harness.close_rewrite_run(DROP, &run).await?;
    let closed = rewrite_until(harness, &run, RunState::Closed).await?;
    expected.state = RunState::Closed;
    expected.closed_at = closed.closed_at;
    ensure(closed.closed_at >= closed.finished && closed == expected, || {
        format!("closing changed the report: expected {expected:?}, got {closed:?}")
    })?;
    ensure(retry == closing || retry == closed, || {
        format!("a repeated close lost progress: {retry:?}")
    })?;
    let again = harness.close_rewrite_run(DROP, &run).await?;
    let restarted = harness.rewrite_run(DROP, &run, &Json::Null).await?;
    ensure(again == closed && restarted == closed, || {
        format!("close and start must return the closed run: {again:?}, {restarted:?}")
    })?;

    // The listing reached the leaf. Drain its replies before testing that the note is still
    // available to an explicit rewrite. A queued or running late rewrite cannot pass this check.
    list_profile(harness, &after).await?;
    harness.drain(&leaf).await?;
    let answer = harness.rewrite::<DropNotes>(&after, &(), id("probe")).await.map_err(failure)?;
    let receipt = done(answer)?;
    ensure(receipt.changed == 1, || format!("the closed run took the new note: {receipt:?}"))
}

pub(crate) async fn a_delete_empties_an_instance_and_forgets_its_own_subject<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "delete");
    let key = id("p");
    let target = profile(&key);
    accepted(send(harness, &target, &name(&id("c1"), "Eve")).await?)?;
    accepted(send(harness, &target, &note(&id("c2"), &id("owner"), "three")).await?)?;
    let name_box = field(&read(harness, &target).await?, "name");

    let receipt = done(harness.delete::<Profile>(&key, id("d1")).await.map_err(failure)?)?;
    ensure(receipt.changed == 2, || format!("both events deleted: {receipt:?}"))?;
    let card = read(harness, &target).await?;
    ensure(
        card.state == json!({ "name": null, "notes": [], "erased": false }) && card.version == 2,
        || format!("the profile reads as initial at its version: {card:?}"),
    )?;
    let answers = reveal(harness, &[name_box]).await?;
    ensure(answers == [Ok(Revealed::Forgotten)], || format!("after the delete, {answers:?}"))?;
    let shown = read_after(harness, &view("Profiles", &key), &receipt.token).await?;
    ensure(at(&shown, "/notes") == json!([]) && field(&shown, "name") == Json::Null, || {
        format!("the view is back to initial: {shown:?}")
    })?;
    // A command id applies once, though its receipt went with the delete. (`c1` seals under the
    // profile's own subject, which is forgotten: refused before its receipt is read.)
    match send(harness, &target, &note(&id("c2"), &id("owner"), "three")).await {
        Err(refused) if refused.status == 410 && refused.error.contains("receipt") => {}
        other => return Err(format!("a resend after the delete: expected 410, got {other:?}")),
    }
    let later = request(&id("c3"), "Leave", json!({ "owner": id("nobody") }));
    let receipt = accepted(send(harness, &target, &later).await?)?;
    ensure(receipt.version == 3, || format!("a later command commits after the floor: {receipt:?}"))
}

pub(crate) async fn a_policy_deletes_through_the_outbox<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "delete-policy");
    let target = profile(&id("p"));
    accepted(send(harness, &target, &name(&id("c1"), "Fay")).await?)?;
    let close = request(&id("c2"), "Close", json!({ "how": "policy" }));
    accepted(send(harness, &target, &close).await?)?;
    super::read_until(harness, &target, |card| {
        card.version == 2 && card.state.get("name") == Some(&Json::Null)
    })
    .await
    .map(drop)
}

pub(crate) async fn a_saga_rewrites_then_deletes_and_hears_each_outcome<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "delete-saga");
    let key = id("p");
    let target = profile(&key);
    accepted(send(harness, &target, &name(&id("c1"), "Gil")).await?)?;
    accepted(send(harness, &target, &note(&id("c2"), &id("owner"), "four")).await?)?;
    let close = request(&id("c3"), "Close", json!({ "how": "saga" }));
    accepted(send(harness, &target, &close).await?)?;
    let heard = heard(harness, &key).await?;
    ensure(heard == ["dropped 1", "deleted 3"], || format!("the saga heard {heard:?}"))
}

/// What the [`Closure`] of profile `key` heard, once it has finished.
async fn heard<H: Harness>(harness: &H, key: &str) -> Result<Vec<String>, String> {
    let mut last = None;
    for _ in 0..harness.patience().max(1) {
        harness.settle().await?;
        let saga = harness.saga::<Closure>(key).await.map_err(failure)?.state;
        if saga.finished {
            return Ok(saga.state.map(|closed| closed.heard).unwrap_or_default());
        }
        last = Some(saga);
    }
    Err(format!("the saga never finished: {last:?}"))
}

/// A rewrite whose handler panics ends failed. A saga hears that once; a policy hears nothing, so
/// the failure is dead-lettered there, once. (`nothing_was_dead_lettered` passes over `stuck` ids.)
/// A delete that fails is answered, heard and dead-lettered the same way.
pub(crate) async fn a_failed_rewrite_is_heard_by_a_saga_and_dead_lettered_at_a_policy<
    H: Harness,
>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "stuck-rewrite");
    for how in ["stuck-saga", "stuck-policy"] {
        let target = profile(&id(how));
        let named = name(&id(&format!("{how}-c1")), "Hal");
        accepted(send(harness, &target, &named).await?)?;
        let close = request(&id(&format!("{how}-c2")), "Close", json!({ "how": how }));
        accepted(send(harness, &target, &close).await?)?;
    }
    let heard = heard(harness, &id("stuck-saga")).await?;
    ensure(matches!(&heard[..], [one] if one.starts_with("jammed: ")), || {
        format!("the saga heard {heard:?}")
    })?;

    let policy = Address::policy(<Closer as gesta_core::Policy>::NAME, id("stuck-policy"));
    let dead = super::dead_until(harness, &policy, |dead| !dead.is_empty()).await?;
    let [letter] = dead.as_slice() else { return Err(format!("dead-lettered {dead:?}")) };
    let sent = letter.message.get("rewrite") == Some(&json!("Jam"));
    let quotes_nothing = letter.error == "Jam failed after 0 events: a handler panicked";
    ensure(sent && quotes_nothing, || format!("{letter:?}"))
}
