//! Rewriting history: a rewrite that clears a field, one that drops events, a delete, and the
//! rewrites a policy and a saga send.

use gesta_core::Json;
use gesta_host::watch::{Frame, Mode};
use gesta_host::{DomainExt, Revealed, RewriteReceipt, RewriteRequest, RewriteResponse};
use serde_json::json;

use super::watch::{frames_until, watch};
use super::{
    Outcome, accepted, at, decode, ensure, field, ids, ledger, name, note, profile, read,
    read_after, request, reveal, send, view,
};
use crate::fixture::profile::{Closure, DropNotes, Profile};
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
    let mut last = None;
    for _ in 0..harness.patience().max(1) {
        harness.settle().await?;
        let saga = harness.saga::<Closure>(&key).await.map_err(failure)?.state;
        if saga.finished {
            let heard = saga.state.map(|closed| closed.heard).unwrap_or_default();
            return ensure(heard == ["dropped 1", "deleted 3"], || {
                format!("the saga heard {heard:?}")
            });
        }
        last = Some(saga);
    }
    Err(format!("the saga never finished: {last:?}"))
}
