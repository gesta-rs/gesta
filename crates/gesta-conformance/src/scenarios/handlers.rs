//! Handler projections: the recorder hears each ledger's events in order, each once however often
//! it is sent them; an entry it refuses stops its lane until a replay or a skip, and a read
//! after a token reports the lane behind meanwhile.

use gesta_core::StreamId;
use gesta_host::{DomainExt, MAX_MARKS, Token};

use super::{Outcome, accepted, credit, ensure, ids, ledger, send};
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

/// A read of a projection after a token asks each stream the token names for it, and a token is
/// the client's to forge: a read naming more than 32 streams is refused before any is asked. A
/// stream never written holds nothing to wait for. An overflowed token names no stream, so a read
/// after it cannot tell, and answers not caught up.
pub(crate) async fn a_projection_read_asks_at_most_32_streams<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "forged");
    let name = <Recorded as gesta_core::Handler>::NAME;
    let forged = |streams: usize, seq: u64| {
        let mut token = Token::new();
        for i in 0..streams {
            token.add_projection(name, &stream(&id(&format!("s{i}"))), seq);
        }
        token
    };
    match harness.projected(name, &forged(33, 5)).await.map_err(failure) {
        Err(refused) if refused.status == 400 => {}
        other => return Err(format!("a read naming 33 streams must answer 400, got {other:?}")),
    }
    let read = harness.projected(name, &forged(32, 5)).await.map_err(failure)?;
    ensure(read.caught_up && read.stopped.is_empty() && read.skipped.is_empty(), || {
        format!("32 streams never written hold nothing to wait for: {read:?}")
    })?;
    let overflowed =
        Token::decode(&forged(MAX_MARKS + 1, 5).encode()).map_err(|e| format!("token: {e}"))?;
    ensure(overflowed.overflowed(), || "a token of 513 marks encodes overflowed".into())?;
    let read = harness.projected(name, &overflowed).await.map_err(failure)?;
    ensure(!read.caught_up, || format!("an overflowed token cannot tell: {read:?}"))
}
