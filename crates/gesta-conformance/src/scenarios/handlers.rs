//! Handler projections: the recorder hears each ledger's events in order, each once however often
//! it is sent them; an entry it refuses stops its lane until a replay or a skip, and a read
//! after a token reports the lane behind meanwhile.

use gesta_core::StreamId;
use gesta_host::{DomainExt, MAX_PROJECTED_STREAMS, Token};

use super::{Outcome, accepted, credit, decode, ensure, ids, ledger, send};
use crate::fixture::{Ledger, Recorded, recorded_key};
use crate::{Harness, failure};

fn stream(id: &str) -> StreamId {
    StreamId::new(<Ledger as gesta_core::Aggregate>::NAME, id)
}

/// Settle and read the recorder until it holds exactly `seqs` of `stream`, within `rounds`
/// settles. Every read must be a prefix of `seqs`: the lane delivers a stream in order.
async fn recorded_until<H: Harness>(
    harness: &H,
    stream: &StreamId,
    seqs: &[u64],
    rounds: u32,
) -> Outcome {
    let mut last = Vec::new();
    for _ in 0..rounds.max(1) {
        harness.settle().await?;
        last = harness.recorded(stream).await?;
        ensure(seqs.starts_with(&last), || {
            format!("{stream} reached the recorder out of order: {last:?}, expected {seqs:?}")
        })?;
        if last == seqs {
            return Ok(());
        }
    }
    Err(format!("the recorder holds {last:?} of {stream}, expected {seqs:?}"))
}

/// Settle and ask for `Recorded`'s status until it lists `stream`'s lane stopped at `seq`, or
/// (`None`) not stopped. A refused entry is dead-lettered only once its attempts run out, which
/// over HTTP takes the backoff's time: six times the harness's patience.
async fn stopped_until<H: Harness>(harness: &H, stream: &StreamId, seq: Option<u64>) -> Outcome {
    let mut last = None;
    for _ in 0..harness.patience().max(1) * 6 {
        harness.settle().await?;
        let status = harness.projection_status(<Recorded as gesta_core::Handler>::NAME).await?;
        let stopped = status
            .lanes
            .iter()
            .find(|lane| &lane.stream == stream && lane.state == "stopped")
            .map(|lane| lane.seq);
        if stopped == seq.map(Some) {
            return Ok(());
        }
        last = Some(status);
    }
    Err(format!("{stream}'s lane never stood stopped at {seq:?}; last status {last:?}"))
}

async fn handled<H: Harness>(harness: &H, token: &str) -> Result<bool, String> {
    let token = Token::decode(token).map_err(|e| format!("token: {e}"))?;
    let read = harness.handled::<Recorded>(&token).await.map_err(failure)?;
    Ok(read.caught_up)
}

/// Credit ledger `id` with 1..=`n`, the last receipt's token kept.
async fn credits<H: Harness>(harness: &H, id: &str, n: u64) -> Result<String, String> {
    let mut token = String::new();
    for amount in 1..=n {
        let command_id = format!("{id}-c{amount}");
        token = accepted(send(harness, &ledger(id), &credit(&command_id, amount)).await?)?.token;
    }
    Ok(token)
}

pub(crate) async fn a_handler_hears_each_stream_in_order_and_once<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "recorded");
    let (a, b) = (id("a"), id("b"));
    // Nine events a stream: three calls of at most four, and one of one.
    credits(harness, &a, 9).await?;
    let token = credits(harness, &b, 9).await?;
    let all: Vec<u64> = (1..=9).collect();
    recorded_until(harness, &stream(&a), &all, harness.patience()).await?;
    recorded_until(harness, &stream(&b), &all, harness.patience()).await?;
    ensure(handled(harness, &token).await?, || "the handler holds b's credits".into())
}

/// The endpoint can stay down indefinitely. Move only to the next poll, never until idle.
async fn outage_until<H: Harness>(harness: &H, stream: &StreamId, down: bool) -> Outcome {
    let projection = <Recorded as gesta_core::Handler>::NAME;
    let mut last = None;
    for _ in 0..harness.patience().max(100) {
        harness.wait(100).await?;
        let status = harness.projection_status(projection).await?;
        ensure(!status.lanes.iter().any(|lane| &lane.stream == stream), || {
            format!("an outage must not stop {stream}: {status:?}")
        })?;
        ensure(status.unavailable == status.outages.len() as u64, || {
            format!("wrong outage count: {status:?}")
        })?;
        let mut rows = status.outages.iter().filter(|row| &row.stream == stream);
        match rows.next() {
            Some(row) if down => {
                return ensure(
                    row.lane == "sink:Recorded" && row.since > 0 && rows.next().is_none(),
                    || format!("wrong outage report for {stream}: {status:?}"),
                );
            }
            None if !down => return Ok(()),
            _ => {}
        }
        last = Some(status);
    }
    Err(format!("expected {stream} unavailable={down}: {last:?}"))
}

pub(crate) async fn a_handler_outage_clears_when_the_recorder_catches_up<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "outage")("ledger");
    let source = stream(&id);
    harness.recorder_down(&source, true).await?;
    let observed = async {
        let token = credits(harness, &id, 3).await?;
        outage_until(harness, &source, true).await?;
        let held = harness.recorded(&source).await?;
        ensure(held.is_empty(), || format!("an unavailable recorder kept {held:?}"))?;
        Ok::<_, String>(token)
    }
    .await;
    harness.recorder_down(&source, false).await?;
    let token = observed?;
    recorded_until(harness, &source, &[1, 2, 3], harness.patience()).await?;
    outage_until(harness, &source, false).await?;
    ensure(handled(harness, &token).await?, || format!("{source} never caught up"))
}

pub(crate) async fn a_refused_entry_stops_its_lane_until_replayed_or_skipped<H: Harness>(
    harness: &H,
) -> Outcome {
    let projection = <Recorded as gesta_core::Handler>::NAME;
    // Replayed: the entry is taken once it is accepted again, and its dead letter goes.
    // Both ledgers' dead letters are this scenario's (`nothing_was_dead_lettered` passes over
    // them): memory's journal keeps the one a replay drops.
    let id = ids(harness, "stopped");
    let (a, b) = (id("a"), id("b"));
    harness.refuse(&recorded_key(&a, 2), true).await?;
    let token = credits(harness, &a, 4).await?;
    stopped_until(harness, &stream(&a), Some(2)).await?;
    recorded_until(harness, &stream(&a), &[1], 1).await?;
    ensure(!handled(harness, &token).await?, || "a stopped lane is not caught up".into())?;
    harness.refuse(&recorded_key(&a, 2), false).await?;
    harness.resume(projection, &stream(&a), true).await?;
    recorded_until(harness, &stream(&a), &[1, 2, 3, 4], harness.patience()).await?;
    stopped_until(harness, &stream(&a), None).await?;
    ensure(handled(harness, &token).await?, || "a replayed lane catches up".into())?;
    let dead = harness.dead_at(&ledger(&a)).await?;
    ensure(dead.is_empty(), || format!("a replay drops the dead letter: {dead:?}"))?;

    // Skipped: the lane carries on without the entry, whose dead letter stays.
    harness.refuse(&recorded_key(&b, 2), true).await?;
    let token = credits(harness, &b, 3).await?;
    stopped_until(harness, &stream(&b), Some(2)).await?;
    harness.resume(projection, &stream(&b), false).await?;
    recorded_until(harness, &stream(&b), &[1, 3], harness.patience()).await?;
    ensure(handled(harness, &token).await?, || "a skipped lane catches up".into())?;
    let dead = harness.dead_at(&ledger(&b)).await?;
    ensure(dead.len() == 1, || format!("a skip keeps the dead letter: {dead:?}"))
}

/// A valid merged credential can still name too many streams for a single read.
pub(crate) async fn a_projection_read_asks_at_most_32_streams<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "fan");
    let name = <Recorded as gesta_core::Handler>::NAME;
    let mut token = Token::new();
    for i in 0..MAX_PROJECTED_STREAMS {
        let next = credits(harness, &id(&i.to_string()), 1).await?;
        token = harness.merge_tokens(&token, &decode(&next)?).await.map_err(failure)?;
    }
    let mut read = harness.projected(name, &token).await.map_err(failure)?;
    // One stream of 32 can lose more deliveries than one read waits for.
    for _ in 0..harness.patience().max(1) {
        if read.caught_up {
            break;
        }
        harness.settle().await?;
        read = harness.projected(name, &token).await.map_err(failure)?;
    }
    ensure(read.caught_up && read.stopped.is_empty() && read.skipped.is_empty(), || {
        format!("the read at the fan-out cap must catch up: {read:?}")
    })?;
    let extra = decode(&credits(harness, &id("extra"), 1).await?)?;
    let too_many = harness.merge_tokens(&token, &extra).await.map_err(failure)?;
    ensure(!too_many.overflowed(), || "the extra stream must fit the token".into())?;
    match harness.projected(name, &too_many).await.map_err(failure) {
        Err(refused) if refused.status == 400 => Ok(()),
        other => Err(format!("a read naming 33 streams must answer 400, got {other:?}")),
    }
}
