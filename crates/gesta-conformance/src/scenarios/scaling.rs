//! Long histories and hot keys: a till's history compacted, and views read and watched through
//! partitions and relays.

use gesta_core::{Address, Aggregate, DROPPED_KIND, Json, View, directory::partition_of};
use gesta_host::{
    CommandRequest, CompactionStatus, DomainExt, Receipt, RewriteResponse, Token,
    watch::{Cursor, Frame, Mode, Watcher},
};
use serde_json::json;

use super::watch::{frames_until, watch};
use super::{
    Outcome, accepted, at, credit, decode, ensure, ids, ledger, read, read_after, request, send,
    view,
};
use crate::fixture::prefix_of;
use crate::fixture::till::{
    Anonymize, Buyer, MOST_CARRIED, PARTS, RELAYS, Shop, Takings, Till, kept_of, recalled_of,
};
use crate::{Harness, failure};

pub(super) fn till(id: &str) -> Address {
    Address::aggregate(<Till as Aggregate>::NAME, id)
}

pub(super) fn takings(id: &str) -> Address {
    view(<Takings as View>::NAME, id)
}

fn shop(id: &str) -> Address {
    view(<Shop as View>::NAME, prefix_of(id))
}

fn sell(command_id: &str, amount: u64, buyer: &str) -> CommandRequest {
    request(command_id, "Sell", json!({ "amount": amount, "buyer": buyer }))
}

/// Ring up `amounts` at till `id`, each to `buyer`; the last sale's receipt.
pub(super) async fn sales<H: Harness>(
    harness: &H,
    id: &str,
    amounts: &[u64],
    buyer: &str,
) -> Result<Receipt, String> {
    let mut last = Err("no sales".to_string());
    for amount in amounts {
        let command_id = format!("{id}-{buyer}-{amount}");
        last = accepted(send(harness, &till(id), &sell(&command_id, *amount, buyer)).await?);
    }
    last
}

/// A view's state for these sales.
pub(super) fn sold(sales: u64, total: u64, buyers: &[(&str, u64)]) -> Json {
    let buyers: serde_json::Map<String, Json> =
        buyers.iter().map(|(buyer, spent)| (buyer.to_string(), json!(spent))).collect();
    json!({ "taken": { "sales": sales, "total": total }, "buyers": buyers })
}

/// Settle until till `id`'s compaction has removed everything through its base.
async fn compacted<H: Harness>(harness: &H, id: &str) -> Result<CompactionStatus, String> {
    let mut last = None;
    for _ in 0..harness.patience().max(1) {
        harness.settle().await?;
        let status = harness.compaction_status(&till(id)).await?;
        if status.floor == status.base && !status.removing {
            return Ok(status);
        }
        last = Some(status);
    }
    Err(format!("{id} was never compacted: {last:?}"))
}

/// The kinds of till `id`'s events, as an events watch replays its log.
async fn log<H: Harness>(harness: &H, id: &str) -> Result<Vec<String>, String> {
    let mut events = watch(harness, &till(id), Mode::Events, None, None).await?;
    let replay = frames_until(&mut events, "the log", |f| matches!(f, Frame::Live { .. })).await?;
    let mut kinds = Vec::new();
    for frame in replay {
        if let Frame::Events { entries } = frame {
            kinds.extend(entries.into_iter().map(|entry| entry.event.kind));
        }
    }
    Ok(kinds)
}

pub(crate) async fn a_compaction_keeps_what_was_built_and_hands_over_what_it_removes<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "compact");
    let key = id("t");
    let last = sales(harness, &key, &[1, 2, 3, 4, 5], "ann").await?;
    read_after(harness, &takings(&key), &last.token).await?;

    let answer = harness.compact_history(&till(&key)).await.map_err(failure)?;
    ensure((answer.version, answer.rolled, answer.base) == (6, 1, 5), || {
        format!("five sales rolled up into one event: {answer:?}")
    })?;
    let again = harness.compact_history(&till(&key)).await.map_err(failure)?;
    ensure((again.version, again.base) == (6, 5), || {
        format!("nothing appended since, so nothing more to roll up: {again:?}")
    })?;
    let status = compacted(harness, &key).await?;
    ensure((status.base, status.floor, status.removed) == (5, 5, 5), || {
        format!("every sale removed, once: {status:?}")
    })?;
    // In memory the recorder takes each page whole, and over HTTP too: in order, each sale once.
    let kept = harness.recorded(&kept_of(&key)).await?;
    ensure(kept == [1, 2, 3, 4, 5], || format!("the keeper holds each sale once: {kept:?}"))?;
    let kinds = log(harness, &key).await?;
    let mut expected = vec![DROPPED_KIND; 5];
    expected.push("Carried");
    ensure(kinds == expected, || {
        format!("five positions with nothing, then the roll-up: {kinds:?}")
    })?;

    // The state, its version and what the views built stand; what comes next adds to them.
    let state = read(harness, &till(&key)).await?;
    ensure(state.state == json!({ "sales": 5, "total": 15 }) && state.version == 6, || {
        format!("the till's state is kept: {state:?}")
    })?;
    let last = sales(harness, &key, &[6], "ann").await?;
    ensure(last.version == 7, || format!("the next sale follows the roll-up: {last:?}"))?;
    for target in [takings(&key), shop(&key)] {
        let shown = read_after(harness, &target, &last.token).await?;
        ensure(shown.state == sold(6, 21, &[("ann", 21)]), || {
            format!("{target} heard six sales and no roll-up: {shown:?}")
        })?;
    }
    Ok(())
}

/// A roll-up that would lose state is refused with `422` and changes nothing; an aggregate
/// without a compaction answers `404`.
pub(crate) async fn a_compaction_that_loses_state_is_refused<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "compact-lossy");
    let key = id("t");
    sales(harness, &key, &[MOST_CARRIED, 1], "ann").await?;
    match harness.compact_history(&till(&key)).await.map_err(failure) {
        Err(refused) if refused.status == 422 => {}
        other => return Err(format!("a lossy roll-up must answer 422, got {other:?}")),
    }
    ensure(log(harness, &key).await? == ["Sold", "Sold"], || "the log is untouched".into())?;

    accepted(send(harness, &ledger(&id("l")), &credit(&id("c1"), 1)).await?)?;
    match harness.compact_history(&ledger(&id("l"))).await.map_err(failure) {
        Err(refused) if refused.status == 404 => Ok(()),
        other => Err(format!("a ledger has no compaction: expected 404, got {other:?}")),
    }
}

pub(crate) async fn a_rewrite_and_a_delete_reach_what_a_compaction_removed<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "compact-recall");
    let key = id("t");
    sales(harness, &key, &[1, 2], "ann").await?;
    let last = sales(harness, &key, &[4], "bob").await?;
    for target in [takings(&key), shop(&key)] {
        read_after(harness, &target, &last.token).await?;
    }
    harness.compact_history(&till(&key)).await.map_err(failure)?;
    compacted(harness, &key).await?;

    let buyer = Buyer { buyer: "ann".into() };
    let receipt = ended(harness, &key, Some(&buyer), &id("r1")).await?;
    for target in [takings(&key), shop(&key)] {
        let shown = read_after(harness, &target, &receipt).await?;
        ensure(shown.state == sold(3, 7, &[("", 3), ("bob", 4)]), || {
            format!("{target} must forget the buyer of the sales removed: {shown:?}")
        })?;
    }
    recorded_until(harness, &recalled_of(&key), &[3]).await?;

    let receipt = ended(harness, &key, None, &id("d1")).await?;
    for target in [takings(&key), shop(&key)] {
        let shown = read_after(harness, &target, &receipt).await?;
        ensure(shown.state == sold(0, 0, &[]), || {
            format!("{target} must drop every sale of a deleted till: {shown:?}")
        })?;
    }
    recorded_until(harness, &recalled_of(&key), &[3, 3]).await?;
    recorded_until(harness, &kept_of(&key), &[]).await
}

/// Anonymize `buyer` at till `key`, or delete the till, until it ends; its receipt's token.
pub(super) async fn ended<H: Harness>(
    harness: &H,
    key: &str,
    buyer: Option<&Buyer>,
    id: &str,
) -> Result<String, String> {
    let mut last = None;
    for _ in 0..harness.patience().max(1) {
        let answer = match buyer {
            Some(buyer) => harness.rewrite::<Anonymize>(key, buyer, id).await,
            None => harness.delete::<Till>(key, id).await,
        };
        match answer.map_err(failure)? {
            RewriteResponse::Done { receipt } => return Ok(receipt.token),
            other => last = Some(other),
        }
        harness.settle().await?;
    }
    Err(format!("rewrite {id} of {key} never ended: {last:?}"))
}

/// Settle until the recorder holds exactly `seqs` of `stream`.
async fn recorded_until<H: Harness>(
    harness: &H,
    stream: &gesta_core::StreamId,
    seqs: &[u64],
) -> Outcome {
    let mut last = Vec::new();
    for _ in 0..harness.patience().max(1) {
        harness.settle().await?;
        last = harness.recorded(stream).await?;
        if last == seqs {
            return Ok(());
        }
    }
    Err(format!("the recorder holds {last:?} of {stream}, expected {seqs:?}"))
}

/// Every till's sales reach one partition, by its hash; the key reads as all of them, and a read
/// after every sale's token never answers caught up with one missing.
pub(crate) async fn a_split_view_reads_as_one_key<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "split");
    let tills: Vec<String> = (0..12).map(|n| id(&format!("t{n}"))).collect();
    let mut token = Token::default();
    for (n, key) in tills.iter().enumerate() {
        let amount = u64::try_from(n).unwrap_or(0) + 1;
        let receipt = sales(harness, key, &[amount, 100 + amount], "ann").await?;
        token = harness.merge_tokens(&token, &decode(&receipt.token)?).await.map_err(failure)?;
    }
    let target = shop(&id("t0"));
    let total: u64 = (1..=12).map(|n| 100 + 2 * n).sum();
    let all = sold(24, total, &[("ann", total)]);
    let shown = read_after(harness, &target, &token.encode()).await?;
    ensure(shown.state == all, || format!("the key shows every partition's sales: {shown:?}"))?;

    // Each partition holds the sales of the tills that hash to it, and no others.
    let mut reported = 0;
    for part in 0..PARTS {
        let here = tills.iter().filter(|key| {
            let stream = gesta_core::StreamId::new(<Till as Aggregate>::NAME, key.as_str());
            partition_of(&stream, PARTS) == part
        });
        let expected = here.count() * 2;
        let partition = Address::part(target.name.as_str(), part, &target.key);
        let shown = read(harness, &partition).await?;
        ensure(at(&shown, "/taken/sales") == json!(expected), || {
            format!("partition {part} holds {expected} sales: {shown:?}")
        })?;
        reported += u64::from(expected > 0);
    }
    let status = harness.hot_status(&target).await?;
    let versions: u64 = status.parts.iter().map(|part| part.version).sum();
    ensure(status.parts.len() as u64 >= reported && versions == 24, || {
        format!("each partition with sales reported to the root: {status:?}")
    })
}

/// Many watchers of one key, spread over its relays, each see its last state, and one resumes
/// from its cursor at whichever relay it reaches.
pub(crate) async fn relayed_watchers_all_reach_the_last_state<H: Harness>(harness: &H) -> Outcome {
    for (name, target_of) in [("takings", takings as fn(&str) -> Address), ("shop", shop)] {
        // An id prefix of its own, so a shop key of its own.
        let key = ids(harness, &format!("relays-{name}"))("t");
        let target = target_of(&key);
        let mut watchers = Vec::new();
        for _ in 0..6 {
            let mut watcher = watch(harness, &target, Mode::State, None, None).await?;
            frames_until(&mut watcher, "the first frame", |_| true).await?;
            watchers.push(watcher);
        }
        let last = sales(harness, &key, &[1, 2, 3], "ann").await?;
        let shown = read_after(harness, &target, &last.token).await?;
        ensure(shown.state == sold(3, 6, &[("ann", 6)]), || {
            format!("{target} holds the sales: {shown:?}")
        })?;
        let mut cursor = None;
        for watcher in &mut watchers {
            frames_until(watcher, "the sales", |f| state_of(f) == Some(&shown.state)).await?;
            cursor = Watcher::cursor(watcher);
        }
        let version = shown.version;
        ensure(matches!(cursor, Some(Cursor::State { version: v, .. }) if v == version), || {
            format!("the cursor is the last frame's, at version {version}: {cursor:?}")
        })?;
        let status = harness.hot_status(&target).await?;
        ensure(
            !status.relays.is_empty() && status.relays.iter().all(|relay| *relay < RELAYS),
            || format!("{target}'s watchers are at its relays: {status:?}"),
        )?;

        // Twice as many as relays: some resume at a relay that never saw their first watch.
        drop(watchers);
        let last = sales(harness, &key, &[4], "ann").await?;
        let missed = read_after(harness, &target, &last.token).await?;
        for _ in 0..RELAYS * 2 {
            let mut watcher = watch(harness, &target, Mode::State, cursor, None).await?;
            let frames =
                frames_until(&mut watcher, "what it missed", |f| state_of(f).is_some()).await?;
            ensure(
                matches!(frames.as_slice(), [frame] if state_of(frame) == Some(&missed.state)),
                || format!("a resumed watch starts at what it missed: {frames:?}"),
            )?;
        }
    }
    Ok(())
}

fn state_of(frame: &Frame) -> Option<&Json> {
    match frame {
        Frame::State { state, .. } => Some(state),
        _ => None,
    }
}

/// A state watch opened with a token waits for it across the relay, the key and its partitions.
pub(crate) async fn a_relayed_watch_after_a_token_starts_caught_up<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "relays-token");
    let key = id("t");
    for (amount, target) in [(1, takings(&key)), (2, shop(&key))] {
        let last = sales(harness, &key, &[amount], "ann").await?;
        let token = decode(&last.token)?;
        let mut caught_up = false;
        // Under injected faults the wait can run out: it must then say so, and be asked again.
        for _ in 0..harness.patience().max(1) {
            let mut watcher = watch(harness, &target, Mode::State, None, Some(&token)).await?;
            let frames = frames_until(&mut watcher, "the first frame", |_| true).await?;
            let [Frame::State { caught_up: Some(caught), state, .. }] = frames.as_slice() else {
                return Err(format!("the first frame says whether it caught up: {frames:?}"));
            };
            caught_up = *caught;
            let sales = state.pointer("/taken/sales");
            ensure(!caught || sales == Some(&json!(amount)), || {
                format!("{target} caught up without the sale: {frames:?}")
            })?;
            if caught_up {
                break;
            }
            harness.settle().await?;
        }
        ensure(caught_up, || format!("a watch of {target} never caught up"))?;
    }
    Ok(())
}
