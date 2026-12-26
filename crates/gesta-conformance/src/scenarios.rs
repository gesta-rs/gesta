use gesta_core::{Address, Json, MAX_OBJECT_NAME_LEN, Sealed, SendMeta, StreamId, sealed::SEALED};
use gesta_host::{
    CommandRequest, CommandResponse, DeadLetter, DecideRequest, DomainExt, ReadAfter, Receipt,
    RevealError, Revealed, RunState, RunStatus, SagaState, Snapshot, Token, Touched, reveal,
};
use serde_json::json;

use crate::{
    Failure, Harness, failure,
    fixture::{
        Activity, Causal, Ledger, LedgerRejection, MODEL, Mirror, Move, MoveState, POISON, Totals,
        UNCOUNTED, mirror_of, prefix_of,
        profile::Profile,
        settle::{ESCROW, ESCROW_PREFIX, Escrow, EscrowState, settled_of},
    },
};

mod handlers;
#[cfg(feature = "postgres")]
mod postgres;
mod rewrite;
mod rollback;
mod scaling;
mod tokens;
mod watch;
pub(crate) use handlers::*;
#[cfg(feature = "postgres")]
pub(crate) use postgres::*;
pub(crate) use rewrite::*;
pub(crate) use rollback::*;
pub(crate) use scaling::*;
pub(crate) use tokens::*;
pub(crate) use watch::*;

type Outcome = Result<(), String>;

/// Send through the harness's client, its error as the suite compares them.
async fn send<H: Harness>(
    harness: &H,
    target: &Address,
    request: &CommandRequest,
) -> Result<CommandResponse, Failure> {
    harness.command(target, request).await.map_err(failure)
}

async fn read<H: Harness>(harness: &H, target: &Address) -> Result<Snapshot, Failure> {
    harness.read(target).await.map_err(failure)
}

/// One read after an encoded token, without settling first: the platform waits (in memory: runs
/// deliveries) until the key has applied what the token lists, or answers its state then with
/// `caught_up: false`.
async fn read_once<H: Harness>(
    harness: &H,
    target: &Address,
    token: &str,
) -> Result<ReadAfter, String> {
    let token = Token::decode(token).map_err(|e| format!("token: {e}"))?;
    Ok(harness.read_after(target, &token).await.map_err(failure)?)
}

fn ensure(condition: bool, message: impl FnOnce() -> String) -> Outcome {
    if condition { Ok(()) } else { Err(message()) }
}

/// A top-level field of a snapshot's JSON state (`null` if absent).
fn field(snapshot: &Snapshot, key: &str) -> Json {
    snapshot.state.get(key).cloned().unwrap_or(Json::Null)
}

fn ledger(id: &str) -> Address {
    Address::aggregate(<Ledger as gesta_core::Aggregate>::NAME, id)
}

fn view(name: &str, key: &str) -> Address {
    Address::view(name, key)
}

fn request(command_id: &str, command: &str, payload: Json) -> CommandRequest {
    CommandRequest {
        command: command.to_string(),
        payload,
        meta: SendMeta {
            command_id: command_id.to_string(),
            correlation_id: command_id.to_string(),
            ..SendMeta::default()
        },
    }
}

fn credit(command_id: &str, amount: u64) -> CommandRequest {
    request(command_id, "Credit", json!({ "amount": amount }))
}

fn accepted(response: CommandResponse) -> Result<Receipt, String> {
    match response {
        CommandResponse::Accepted { receipt } => Ok(receipt),
        other => Err(format!("expected acceptance, got {other:?}")),
    }
}

/// Settle and read until `done` holds, within the harness's patience.
async fn read_until<H: Harness>(
    harness: &H,
    target: &Address,
    done: impl Fn(&Snapshot) -> bool,
) -> Result<Snapshot, String> {
    let mut last = None;
    for _ in 0..harness.patience().max(1) {
        harness.settle().await?;
        let snapshot = read(harness, target).await?;
        if done(&snapshot) {
            return Ok(snapshot);
        }
        last = Some(snapshot);
    }
    Err(format!("{target} never reached the expected state; last read {last:?}"))
}

/// Settle and ask for `target`'s backfill run until `done` holds, within the harness's patience.
async fn run_until<H: Harness>(
    harness: &H,
    target: &str,
    done: impl Fn(&RunStatus) -> bool,
) -> Result<RunStatus, String> {
    let mut last = None;
    for _ in 0..harness.patience().max(1) {
        harness.settle().await?;
        let status = harness.backfill_status(target).await?;
        if done(&status) {
            return Ok(status);
        }
        last = Some(status);
    }
    Err(format!("{target}'s run never reached the expected state; last status {last:?}"))
}

/// Read after `token` until caught up, within the harness's patience (a platform's wait can run out
/// under injected faults; it must then answer, not hang).
async fn read_after<H: Harness>(
    harness: &H,
    target: &Address,
    token: &str,
) -> Result<Snapshot, String> {
    let mut last = None;
    for _ in 0..harness.patience().max(1) {
        let ReadAfter { snapshot, caught_up } = read_once(harness, target, token).await?;
        if caught_up {
            return Ok(snapshot);
        }
        last = Some(snapshot);
    }
    Err(format!("{target} never caught up with the token; last read {last:?}"))
}

/// Ids unique to one scenario of one run: `{run}-{scenario}:{name}`.
fn ids<H: Harness>(harness: &H, scenario: &str) -> impl Fn(&str) -> String {
    let prefix = format!("{}-{scenario}", harness.run_id());
    move |name| format!("{prefix}:{name}")
}

pub(crate) async fn accepted_commands_reply_and_commit<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "accept");
    let target = ledger(&id("l"));
    let receipt = accepted(send(harness, &target, &credit(&id("c1"), 10)).await?)?;
    ensure(receipt.stream == StreamId::new("Ledger", id("l")), || {
        format!("wrong stream {receipt:?}")
    })?;
    ensure((receipt.version, receipt.events) == (1, 1), || {
        format!("expected version 1 with 1 event, got {receipt:?}")
    })?;
    ensure(receipt.reply == json!({ "balance": 10 }), || format!("wrong reply {}", receipt.reply))?;
    ensure(!receipt.duplicate, || "a first send is not a duplicate".into())?;
    let snapshot = read(harness, &target).await?;
    ensure(snapshot == Snapshot::new(1, json!({ "balance": 10 })), || {
        format!("wrong snapshot {snapshot:?}")
    })
}

pub(crate) async fn rejections_commit_nothing<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "reject");
    let target = ledger(&id("l"));
    let response =
        send(harness, &target, &request(&id("d1"), "Debit", json!({ "amount": 5 }))).await?;
    let expected = json!({ "type": "Insufficient", "balance": 0, "requested": 5 });
    ensure(response == CommandResponse::Rejected { rejection: expected }, || {
        format!("expected an Insufficient rejection, got {response:?}")
    })?;
    let snapshot = read(harness, &target).await?;
    ensure(snapshot.version == 0, || format!("a rejection must not commit: {snapshot:?}"))
}

pub(crate) async fn resends_return_the_original_receipt<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "resend");
    let target = ledger(&id("l"));
    let first = accepted(send(harness, &target, &credit(&id("c1"), 7)).await?)?;
    let again = accepted(send(harness, &target, &credit(&id("c1"), 7)).await?)?;
    ensure(again.duplicate, || format!("a resend must be flagged duplicate: {again:?}"))?;
    ensure(Receipt { duplicate: false, ..again.clone() } == first, || {
        format!("a resend must return the original receipt:\n  first {first:?}\n  again {again:?}")
    })?;
    let snapshot = read(harness, &target).await?;
    ensure(snapshot.version == 1, || format!("a resend must not commit again: {snapshot:?}"))
}

pub(crate) async fn reused_command_ids_are_refused<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "reuse");
    let target = ledger(&id("l"));
    accepted(send(harness, &target, &credit(&id("c1"), 1)).await?)?;
    let response = send(harness, &target, &credit(&id("c1"), 2)).await?;
    ensure(response == CommandResponse::CommandIdReused { command_id: id("c1") }, || {
        format!("expected CommandIdReused, got {response:?}")
    })?;
    let snapshot = read(harness, &target).await?;
    ensure(snapshot == Snapshot::new(1, json!({ "balance": 1 })), || {
        format!("a refused command must not commit: {snapshot:?}")
    })
}

pub(crate) async fn untouched_objects_read_as_initial<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "untouched");
    let aggregate = read(harness, &ledger(&id("never"))).await?;
    ensure(aggregate == Snapshot::new(0, json!({ "balance": 0 })), || {
        format!("wrong initial aggregate {aggregate:?}")
    })?;
    let totals = read(harness, &view(<Totals as gesta_core::View>::NAME, &id("never"))).await?;
    ensure(totals.version == 0 && field(&totals, "credits") == json!(0), || {
        format!("wrong initial view {totals:?}")
    })
}

pub(crate) async fn views_converge_across_streams<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "views");
    for ledger_name in ["a", "b", "c"] {
        for n in 1..=4u64 {
            let command_id = id(&format!("{ledger_name}{n}"));
            accepted(send(harness, &ledger(&id(ledger_name)), &credit(&command_id, n)).await?)?;
        }
    }
    for ledger_name in ["a", "b", "c"] {
        let key = id(ledger_name);
        let totals = read_until(harness, &view(<Totals as gesta_core::View>::NAME, &key), |s| {
            field(s, "credits") == json!(4)
        })
        .await?;
        ensure(
            field(&totals, "balance") == json!(10) && field(&totals, "in_order") == json!(true),
            || format!("{key}: wrong totals {totals:?}"),
        )?;
    }
    let prefix = crate::fixture::prefix_of(&id("a")).to_string();
    let activity = read_until(harness, &view(<Activity as gesta_core::View>::NAME, &prefix), |s| {
        field(s, "events") == json!(12)
    })
    .await?;
    ensure(activity.version == 12, || format!("fan-in must apply each event once: {activity:?}"))
}

pub(crate) async fn deliveries_keep_per_source_order<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "order");
    let target = ledger(&id("l"));
    accepted(send(harness, &target, &credit(&id("c0"), 100)).await?)?;
    for n in 1..=9u64 {
        let command = if n % 3 == 0 {
            request(&id(&format!("c{n}")), "Debit", json!({ "amount": n }))
        } else {
            credit(&id(&format!("c{n}")), n)
        };
        accepted(send(harness, &target, &command).await?)?;
    }
    let totals = read_until(harness, &view(<Totals as gesta_core::View>::NAME, &id("l")), |s| {
        field(s, "last_seq") == json!(10)
    })
    .await?;
    ensure(field(&totals, "in_order") == json!(true), || {
        format!("events arrived out of order: {totals:?}")
    })?;
    ensure((field(&totals, "credits"), field(&totals, "debits")) == (json!(7), json!(3)), || {
        format!("wrong counts {totals:?}")
    })
}

pub(crate) async fn timers_wake_without_another_request<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "wake");
    for delay in [0, 100] {
        let key = id(&format!("source{delay}"));
        let command = request(&id(&format!("later{delay}")), "Later", json!({ "delay": delay }));
        accepted(send(harness, &ledger(&key), &command).await?)?;
        harness.wait(delay + 1).await?;
        let target = ledger(&mirror_of(&key));
        let mirror = read_until(harness, &target, |s| s.version >= 1).await?;
        ensure(mirror == Snapshot::new(1, json!({ "balance": 7 })), || {
            format!("the timer due after {delay} ms must credit its mirror once: {mirror:?}")
        })?;
    }
    Ok(())
}

pub(crate) async fn policy_effects_apply_once<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "policy");
    let source = ledger(&id("src"));
    let mirrored = ledger(&mirror_of(&id("src")));
    let command = request(&id("c1"), "Credit", json!({ "amount": 5, "mirror": true }));
    accepted(send(harness, &source, &command).await?)?;
    let snapshot = read_until(harness, &mirrored, |s| s.version >= 1).await?;
    ensure(snapshot == Snapshot::new(1, json!({ "balance": 5 })), || {
        format!(
            "{} must credit the mirror once: {snapshot:?}",
            <Mirror as gesta_core::Policy>::NAME
        )
    })?;

    // A resend is deduped at the source, so the policy has nothing new to react to.
    let again = accepted(send(harness, &source, &command).await?)?;
    ensure(again.duplicate, || format!("expected a duplicate receipt, got {again:?}"))?;
    harness.settle().await?;
    let snapshot = read(harness, &mirrored).await?;
    ensure(snapshot.version == 1, || format!("the mirror was credited twice: {snapshot:?}"))
}

/// Runs last: a correct platform never gives up on a scenario's message (a redelivery that the
/// receiver refuses, for example, retries until it is dead-lettered). The stuck cause's scenario
/// dead-letters on purpose, and checks its own; so does the stopped handler lanes' (a skip
/// keeps its entry's dead letter).
pub(crate) async fn nothing_was_dead_lettered<H: Harness>(harness: &H) -> Outcome {
    harness.settle().await?;
    let stuck = format!("{}-stuck", harness.run_id());
    let stopped = format!("{}-stopped", harness.run_id());
    let mut dead = harness.dead_letters().await?;
    dead.retain(|entry| !entry.contains(&stuck) && !entry.contains(&stopped));
    ensure(dead.is_empty(), || {
        format!("{} dead letter(s):\n    {}", dead.len(), dead.join("\n    "))
    })
}

pub(crate) async fn reads_after_a_token_see_the_write<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "token");
    let totals = <Totals as gesta_core::View>::NAME;
    let activity = <Activity as gesta_core::View>::NAME;
    let first = accepted(send(harness, &ledger(&id("a")), &credit(&id("c1"), 5)).await?)?;
    ensure(!first.token.is_empty(), || {
        format!("a command that reaches views has a token: {first:?}")
    })?;

    // No settle: the read itself waits for the delivery.
    let seen = read_after(harness, &view(totals, &id("a")), &first.token).await?;
    ensure(field(&seen, "balance") == json!(5) && field(&seen, "credits") == json!(1), || {
        format!("a read after the token must see the credit: {seen:?}")
    })?;

    // Tokens merge: a fan-in key reached by two streams waits for both.
    let second = accepted(send(harness, &ledger(&id("b")), &credit(&id("c2"), 7)).await?)?;
    let left = decode(&first.token)?;
    let right = decode(&second.token)?;
    let both = harness.merge_tokens(&left, &right).await.map_err(failure)?;
    ensure(both.hlc() == first.hlc.max(second.hlc), || "a merge lost the later stamp".into())?;
    let prefix = crate::fixture::prefix_of(&id("a")).to_string();
    let seen = read_after(harness, &view(activity, &prefix), &both.encode()).await?;
    ensure(field(&seen, "events") == json!(2), || {
        format!("the fan-in key must see both: {seen:?}")
    })?;

    // A key the token never reached does not wait for it.
    let untouched = read_once(harness, &view(totals, &id("never")), &first.token).await?;
    ensure(untouched.caught_up && untouched.snapshot.version == 0, || {
        format!("a key the token did not reach must answer at once: {untouched:?}")
    })?;

    // A resend returns the same token.
    let again = accepted(send(harness, &ledger(&id("a")), &credit(&id("c1"), 5)).await?)?;
    ensure(again.token == first.token, || format!("a resend must return the token: {again:?}"))
}

pub(crate) async fn a_token_too_large_to_list_is_flagged<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "overflow");
    let totals = <Totals as gesta_core::View>::NAME;
    let first = accepted(send(harness, &ledger(&id("a")), &credit(&id("c1"), 5)).await?)?;
    // Each long id occurs in the Totals key and in three or more source marks. Four receipts
    // exceed the byte cap even without Postgres.
    let mut merged = decode(&first.token)?;
    let mut latest = first.hlc;
    let pad = "x".repeat(900);
    for i in 0..4 {
        let other = ledger(&id(&format!("{i}-{pad}")));
        let receipt =
            accepted(send(harness, &other, &credit(&id(&format!("long-{i}")), 1)).await?)?;
        latest = latest.max(receipt.hlc);
        merged = harness.merge_tokens(&merged, &decode(&receipt.token)?).await.map_err(failure)?;
    }
    let flagged = merged.encode();
    let token = decode(&flagged)?;
    ensure((token.overflowed(), token.hlc(), token.len()) == (true, latest, 0), || {
        "expected a flagged token carrying only the latest stamp".into()
    })?;
    let projected = harness.handled::<crate::fixture::Recorded>(&token).await.map_err(failure)?;
    ensure(!projected.caught_up, || "an overflowed token cannot confirm delivery".into())?;
    let (_, _, tag) = tokens::parts(&first.token)?;
    let bad = decode(&first.token.replace(tag, &tokens::altered(tag)?))?;
    tokens::refused("merge after overflow", harness.merge_tokens(&token, &bad).await)?;
    let sticky = harness.merge_tokens(&token, &decode(&first.token)?).await.map_err(failure)?;
    ensure(sticky.overflowed() && sticky.hlc() == latest, || "a merge lost overflow".into())?;

    // A read after it cannot confirm anything, so it never claims to be caught up.
    let read = read_once(harness, &view(totals, &id("a")), &flagged).await?;
    ensure(!read.caught_up, || {
        format!("a read after a flagged token must not be caught up: {read:?}")
    })?;

    // The credit itself is delivered as usual.
    read_until(harness, &view(totals, &id("a")), |s| field(s, "balance") == json!(5)).await?;
    Ok(())
}

/// Object names are capped at [`MAX_OBJECT_NAME_LEN`] bytes, the longest a Durable Object keeps.
/// A command or read whose own object's name is longer answers `400`; a commit whose events would
/// reach a key with a longer name answers `413` and writes nothing; a name of exactly the limit
/// works everywhere.
pub(crate) async fn object_names_over_1024_bytes_are_refused<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "names");
    let base = id("n");
    // An id that makes `address(id)`'s object name `bytes` long.
    let sized = |address: fn(&str) -> Address, bytes: usize| -> String {
        let pad = bytes.saturating_sub(address(&base).object_name_len(MODEL));
        format!("{base}{}", "x".repeat(pad))
    };
    let totals = |key: &str| view(<Totals as gesta_core::View>::NAME, key);
    let mirror = |key: &str| Address::policy(<Mirror as gesta_core::Policy>::NAME, key);

    // The ledger's own name is one byte over: refused before any object is reached.
    let over = ledger(&sized(ledger, MAX_OBJECT_NAME_LEN + 1));
    let sent = send(harness, &over, &credit(&id("c1"), 1)).await;
    ensure(over_the_limit(&sent, 400), || {
        format!("a command to a name over the limit must answer 400, got {}", summary(&sent))
    })?;
    let refused = read(harness, &over).await;
    ensure(over_the_limit(&refused, 400), || {
        format!("a read of a name over the limit must answer 400, got {}", summary(&refused))
    })?;

    // The ledger's name fits, but the Totals key its events go to is one byte over: the commit
    // is refused whole.
    let routed = ledger(&sized(totals, MAX_OBJECT_NAME_LEN + 1));
    ensure(routed.object_name_len(MODEL) <= MAX_OBJECT_NAME_LEN, || {
        "the fixture's ledger names must be shorter than its Totals names".into()
    })?;
    let sent = send(harness, &routed, &credit(&id("c2"), 1)).await;
    ensure(over_the_limit(&sent, 413), || {
        format!("routing to a key over the limit must answer 413, got {}", summary(&sent))
    })?;
    let snapshot = read(harness, &routed).await?;
    ensure(snapshot.version == 0, || format!("a refused commit must write nothing: {snapshot:?}"))?;

    // The longest name it reaches, the Mirror policy key, is exactly at the limit: it works.
    let fits = sized(mirror, MAX_OBJECT_NAME_LEN);
    ensure(mirror(&fits).object_name_len(MODEL) == MAX_OBJECT_NAME_LEN, || {
        format!("the Mirror key must make a {MAX_OBJECT_NAME_LEN}-byte name")
    })?;
    let sent = send(harness, &ledger(&fits), &credit(&id("c3"), 4)).await;
    ensure(matches!(sent, Ok(CommandResponse::Accepted { .. })), || {
        format!("names at the limit must work, got {}", summary(&sent))
    })?;
    read_until(harness, &mirror(&fits), |s| s.version == 1).await?;
    read_until(harness, &totals(&fits), |s| field(s, "balance") == json!(4)).await?;
    Ok(())
}

/// Whether `result` is a refusal with `status` for a name over the limit.
fn over_the_limit<T>(result: &Result<T, Failure>, status: u16) -> bool {
    matches!(result, Err(f) if f.status == status && f.error.contains("over the 1024-byte limit"))
}

/// A request's result in a line: these scenarios' ids are too long to print whole.
fn summary<T>(result: &Result<T, Failure>) -> String {
    match result {
        Ok(_) => "a success".into(),
        Err(failure) => failure.to_string(),
    }
}

/// `Activity` merges many ledgers at one key, so a new ledger holds what it routes there until
/// the view's backfill run has passed its barrier. The run starts by itself, completes with the
/// go pass last, and the key applies every event once.
pub(crate) async fn merge_views_backfill_by_themselves<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "merge");
    for name in ["a", "b", "c"] {
        accepted(send(harness, &ledger(&id(name)), &credit(&id(&format!("{name}1")), 5)).await?)?;
    }
    let prefix = crate::fixture::prefix_of(&id("a")).to_string();
    let activity = read_until(harness, &view(<Activity as gesta_core::View>::NAME, &prefix), |s| {
        field(s, "events") == json!(3)
    })
    .await?;
    ensure(activity.version == 3, || format!("each event applies once: {activity:?}"))?;
    let status = run_until(harness, "view:Activity", |s| s.state == RunState::Complete).await?;
    ensure(status.passes.last().is_some_and(|pass| pass.go), || {
        format!("a merge run ends with its go pass: {status:?}")
    })
}

/// Starting a backfill again, by hand, over consumers that are up to date: a stream view
/// (`Totals`, keyed by source) and a merge view (`Activity`). Both runs complete, and no key
/// changes: history already delivered is never delivered twice.
pub(crate) async fn a_repeated_backfill_changes_nothing<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "again");
    let source = ledger(&id("a"));
    accepted(send(harness, &source, &credit(&id("c1"), 7)).await?)?;
    accepted(send(harness, &source, &credit(&id("c2"), 8)).await?)?;
    let totals = view(<Totals as gesta_core::View>::NAME, &id("a"));
    let prefix = crate::fixture::prefix_of(&id("a")).to_string();
    let activity = view(<Activity as gesta_core::View>::NAME, &prefix);
    let totals_before = read_until(harness, &totals, |s| field(s, "credits") == json!(2)).await?;
    let activity_before =
        read_until(harness, &activity, |s| field(s, "events") == json!(2)).await?;
    for target in ["view:Totals", "view:Activity"] {
        let started = harness.backfill(target).await?;
        ensure(started.state != RunState::Idle, || format!("{target} did not start: {started:?}"))?;
        run_until(harness, target, |s| s.state == RunState::Complete).await?;
    }
    harness.settle().await?;
    let (totals_after, activity_after) =
        (read(harness, &totals).await?, read(harness, &activity).await?);
    ensure(totals_after == totals_before, || {
        format!("totals changed: {totals_before:?} -> {totals_after:?}")
    })?;
    ensure(activity_after == activity_before, || {
        format!("activity changed: {activity_before:?} -> {activity_after:?}")
    })
}

/// Objects woken by id (how operators reach objects that predate the directory): one that
/// exists is touched; an id with no object behind it is missing, and touching it creates none.
pub(crate) async fn objects_are_touched_by_id<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "touch");
    let existing = ledger(&id("l"));
    accepted(send(harness, &existing, &credit(&id("c1"), 3)).await?)?;
    let never = ledger(&id("never"));
    let touched = harness.touch(&[existing, never.clone()]).await?;
    ensure(touched == Touched { touched: 1, missing: 1 }, || {
        format!("expected one touched and one missing, got {touched:?}")
    })?;
    let again = harness.touch(&[never]).await?;
    ensure(again == Touched { touched: 0, missing: 1 }, || {
        format!("a touch must not create the object it misses: {again:?}")
    })
}

fn transfer(command_id: &str, key: &str, to: &str, amount: u64, within_ms: u64) -> CommandRequest {
    let payload = json!({ "key": key, "to": to, "amount": amount, "within_ms": within_ms });
    request(command_id, "Transfer", payload)
}

fn confirm(command_id: &str, key: &str) -> CommandRequest {
    request(command_id, "Confirm", json!({ "key": key }))
}

fn mirrored_credit(command_id: &str, amount: u64) -> CommandRequest {
    request(command_id, "Credit", json!({ "amount": amount, "mirror": true }))
}

/// The `Move` saga at `key`, settled and read until `done` holds, within the harness's patience.
async fn saga_until<H: Harness>(
    harness: &H,
    key: &str,
    done: impl Fn(&SagaState<MoveState>) -> bool,
) -> Result<SagaState<MoveState>, String> {
    let mut last = None;
    for _ in 0..harness.patience().max(1) {
        harness.settle().await?;
        let read = harness.saga::<Move>(key).await.map_err(failure)?;
        if done(&read.state) {
            return Ok(read.state);
        }
        last = Some(read.state);
    }
    Err(format!("Move/{key} never reached the expected state; last read {last:?}"))
}

/// `target`'s dead letters, settled and read until `done` holds, within the harness's patience.
async fn dead_until<H: Harness>(
    harness: &H,
    target: &Address,
    done: impl Fn(&[DeadLetter]) -> bool,
) -> Result<Vec<DeadLetter>, String> {
    let mut last = Vec::new();
    for _ in 0..harness.patience().max(1) {
        harness.settle().await?;
        last = harness.dead_at(target).await?;
        if done(&last) {
            return Ok(last);
        }
    }
    Err(format!("{target} never had the expected dead letters; last {last:?}"))
}

fn phase(saga: &SagaState<MoveState>) -> &str {
    saga.state.as_ref().map_or("", |state| state.phase.as_str())
}

fn log(saga: &SagaState<MoveState>) -> Vec<&str> {
    saga.state
        .as_ref()
        .map_or_else(Vec::new, |state| state.log.iter().map(String::as_str).collect())
}

async fn balance<H: Harness>(harness: &H, id: &str) -> Result<Json, String> {
    Ok(field(&read(harness, &ledger(id)).await?, "balance"))
}

/// The `Move` saga debits one ledger, credits another (each a command whose reply it hears),
/// then waits for the second to confirm (an event). Finishing cancels its deadline, which then
/// never fires.
pub(crate) async fn a_saga_hears_replies_and_events_to_the_end<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "saga");
    let (from, to, key) = (id("a"), id("b"), id("m"));
    accepted(send(harness, &ledger(&from), &credit(&id("c1"), 10)).await?)?;
    accepted(send(harness, &ledger(&from), &transfer(&id("t1"), &key, &to, 3, 8_000)).await?)?;
    saga_until(harness, &key, |s| phase(s) == "credited").await?;
    accepted(send(harness, &ledger(&to), &confirm(&id("k1"), &key)).await?)?;
    let done = saga_until(harness, &key, |s| s.finished).await?;
    ensure(log(&done) == ["debiting", "crediting", "credited", "done"], || {
        format!("wrong steps {done:?}")
    })?;
    let balances = (balance(harness, &from).await?, balance(harness, &to).await?);
    ensure(balances == (json!(7), json!(3)), || format!("wrong balances {balances:?}"))?;

    harness.wait(9_000).await?;
    let later = harness.saga::<Move>(&key).await.map_err(failure)?.state;
    ensure(later == done, || format!("a cancelled deadline fired: {later:?}"))
}

/// A refused debit (the ledger is empty) ends the saga: nothing is credited.
pub(crate) async fn a_saga_finishes_on_a_rejection<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "refuse");
    let (from, to, key) = (id("a"), id("b"), id("m"));
    accepted(send(harness, &ledger(&from), &transfer(&id("t1"), &key, &to, 50, 60_000)).await?)?;
    let refused = saga_until(harness, &key, |s| s.finished).await?;
    ensure(log(&refused) == ["debiting", "refused"], || format!("wrong steps {refused:?}"))?;
    let credited = balance(harness, &to).await?;
    ensure(credited == json!(0), || format!("a refused transfer credited {credited}"))
}

/// Unconfirmed, the saga gives up at its deadline, once.
pub(crate) async fn a_saga_times_out_once<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "timeout");
    let (from, to, key) = (id("a"), id("b"), id("m"));
    accepted(send(harness, &ledger(&from), &credit(&id("c1"), 1)).await?)?;
    accepted(send(harness, &ledger(&from), &transfer(&id("t1"), &key, &to, 1, 3_000)).await?)?;
    saga_until(harness, &key, |s| phase(s) == "credited" || s.finished).await?;
    harness.wait(4_000).await?;
    let given_up = saga_until(harness, &key, |s| s.finished).await?;
    let timeouts = log(&given_up).iter().filter(|step| step.starts_with("timed out")).count();
    let last = log(&given_up).last().copied().unwrap_or_default().to_string();
    ensure(timeouts == 1 && last.starts_with("timed out"), || {
        format!("the deadline must end the saga, once: {given_up:?}")
    })?;
    harness.wait(4_000).await?;
    let later = harness.saga::<Move>(&key).await.map_err(failure)?.state;
    ensure(later == given_up, || format!("the saga changed after finishing: {later:?}"))
}

/// Each mirrored credit reaches `Causal` along two lanes: from its ledger, and from the mirror
/// that `Mirror`'s command credited. The mirror's credit carries a mark of the first, so the key
/// parks it until the first is applied, however the lanes interleave.
pub(crate) async fn an_effect_never_reaches_a_view_before_its_cause<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "causal");
    for n in 1..=4u64 {
        let ledger_id = id(&format!("l{n}"));
        accepted(
            send(harness, &ledger(&ledger_id), &mirrored_credit(&id(&format!("c{n}")), n)).await?,
        )?;
    }
    let key = prefix_of(&id("l1")).to_string();
    let causal = view(<Causal as gesta_core::View>::NAME, &key);
    let seen = read_until(harness, &causal, |s| {
        s.state.get("applied").and_then(Json::as_array).is_some_and(|applied| applied.len() == 8)
    })
    .await?;
    ensure(field(&seen, "early") == json!([]), || {
        format!("effects were applied before their causes: {seen:?}")
    })
}

/// A cause that cannot be delivered (`Causal` cannot apply a credit of [`POISON`]) is
/// dead-lettered at its source, without the key's reason, which could quote another ledger. The
/// source tells the key. The key dead-letters the effect that waits
/// on it, with the reason, rather than apply it out of order or hold it forever.
pub(crate) async fn a_stuck_cause_dead_letters_what_waits_on_it<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "stuck");
    let poisoned = id("p");
    let receipt =
        accepted(send(harness, &ledger(&poisoned), &mirrored_credit(&id("c1"), POISON)).await?)?;
    let causal = view(<Causal as gesta_core::View>::NAME, prefix_of(&poisoned));
    let causal_name = causal.object_name(MODEL);
    let dead = dead_until(harness, &ledger(&poisoned), |dead| {
        dead.iter().any(|letter| letter.target == causal_name)
    })
    .await?;
    let refused = dead.iter().filter(|letter| letter.target == causal_name);
    ensure(refused.clone().all(|letter| letter.error == "refused: see the Worker's log"), || {
        format!("the source must not hear why: {dead:?}")
    })?;
    let waiting = dead_until(harness, &causal, |dead| !dead.is_empty()).await?;
    ensure(
        waiting.len() == 1 && waiting.iter().all(|w| w.error.contains("was dead-lettered")),
        || format!("the effect must be dead-lettered with its cause's reason: {waiting:?}"),
    )?;
    let seen = read(harness, &causal).await?;
    ensure(field(&seen, "applied") == json!([]), || format!("nothing may be applied: {seen:?}"))?;
    watch::watch_after_a_missing_delivery(harness, &causal, &decode(&receipt.token)?).await?;
    // Only `Causal` was stuck: the mirror was credited.
    read_until(harness, &ledger(&mirror_of(&poisoned)), |s| field(s, "balance") == json!(POISON))
        .await?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Sealed values
// ---------------------------------------------------------------------------------------------

/// What a snapshot's state holds at a JSON pointer (`null` if nothing).
fn at(snapshot: &Snapshot, pointer: &str) -> Json {
    snapshot.state.pointer(pointer).cloned().unwrap_or(Json::Null)
}

fn profile(id: &str) -> Address {
    Address::aggregate(<Profile as gesta_core::Aggregate>::NAME, id)
}

fn name(command_id: &str, text: &str) -> CommandRequest {
    request(command_id, "Name", json!({ "name": Sealed::own(text.to_string()) }))
}

fn note(command_id: &str, owner: &str, text: &str) -> CommandRequest {
    request(command_id, "Note", json!({ "note": Sealed::to(owner, text.to_string()) }))
}

fn value(text: &str) -> Result<Revealed<Json>, RevealError> {
    Ok(Revealed::Value(json!(text)))
}

/// What `values` hold, through the harness's client.
async fn reveal<H: Harness>(harness: &H, values: &[Json]) -> Result<Vec<reveal::Answer>, String> {
    Ok(harness.reveal(values).await.map_err(failure)?)
}

/// A sealed value's form as stored: `box`, `plain` or `forgotten`, and its subject.
fn form(value: &Json) -> (String, String) {
    let inner = value.get(SEALED);
    let form = ["box", "plain", "forgotten"]
        .into_iter()
        .find(|form| inner.and_then(|inner| inner.get(form)).is_some())
        .unwrap_or("none");
    let to = inner.and_then(|inner| inner.get("to")).and_then(Json::as_str).unwrap_or_default();
    (form.to_string(), to.to_string())
}

pub(crate) async fn sealed_values_are_stored_as_boxes_and_revealed<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "sealed");
    let target = profile(&id("p"));
    accepted(send(harness, &target, &name(&id("c1"), "Ada")).await?)?;
    accepted(send(harness, &target, &note(&id("c2"), &id("owner"), "alpha")).await?)?;
    let card = read(harness, &target).await?;
    let (name, note) = (field(&card, "name"), at(&card, "/notes/0"));
    let own = format!("o:{MODEL}.agg:Profile/{}", id("p"));
    ensure(form(&name) == ("box".into(), own.clone()), || format!("the name is stored as {name}"))?;
    let named = format!("s:{}", id("owner"));
    ensure(form(&note) == ("box".into(), named), || format!("the note is stored as {note}"))?;
    let answers = reveal(harness, &[name, note]).await?;
    ensure(answers == [value("Ada"), value("alpha")], || format!("revealed {answers:?}"))
}

pub(crate) async fn a_client_cannot_send_a_box<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "replay");
    let (theirs, mine) = (profile(&id("theirs")), profile(&id("mine")));
    accepted(send(harness, &theirs, &note(&id("c1"), &id("owner"), "alpha")).await?)?;
    let copied = at(&read(harness, &theirs).await?, "/notes/0");
    let replay = request(&id("c2"), "Note", json!({ "note": copied }));
    match send(harness, &mine, &replay).await {
        Err(refused) if refused.status == 400 => {}
        other => return Err(format!("a box sent by a client: expected 400, got {other:?}")),
    }
    let card = read(harness, &mine).await?;
    ensure(card.version == 0, || format!("the refused command wrote {card:?}"))
}

pub(crate) async fn a_forgotten_subject_reads_as_forgotten_and_refuses_sealing<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "forget");
    let target = profile(&id("p"));
    accepted(send(harness, &target, &note(&id("c1"), &id("owner"), "alpha")).await?)?;
    harness.forget(&id("owner")).await.map_err(failure)?;
    let alpha = at(&read(harness, &target).await?, "/notes/0");
    let answers = reveal(harness, &[alpha]).await?;
    ensure(answers == [Ok(Revealed::Forgotten)], || format!("after the forget, {answers:?}"))?;
    // Forgotten before anything was sealed under it, so no cache holds its key: refused at once.
    harness.forget(&id("never")).await.map_err(failure)?;
    match send(harness, &target, &note(&id("c2"), &id("never"), "beta")).await {
        Err(refused) if refused.status == 410 => Ok(()),
        other => Err(format!("sealing under a forgotten subject: expected 410, got {other:?}")),
    }
}

pub(crate) async fn forget_self_forgets_in_the_commit_that_records_it<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "erase");
    let target = profile(&id("p"));
    accepted(send(harness, &target, &name(&id("c1"), "Bob")).await?)?;
    let name_box = field(&read(harness, &target).await?, "name");
    accepted(send(harness, &target, &request(&id("c2"), "Erase", Json::Null)).await?)?;
    let answers = reveal(harness, &[name_box]).await?;
    ensure(answers == [Ok(Revealed::Forgotten)], || format!("after the erase, {answers:?}"))?;
    match send(harness, &target, &name(&id("c3"), "Bob again")).await {
        Err(refused) if refused.status == 410 => Ok(()),
        other => Err(format!("sealing under an erased profile: expected 410, got {other:?}")),
    }
}

pub(crate) async fn a_policy_forgets_through_the_outbox<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "shred");
    let target = profile(&id("p"));
    accepted(send(harness, &target, &note(&id("c1"), &id("owner"), "alpha")).await?)?;
    let alpha = at(&read(harness, &target).await?, "/notes/0");
    let leave = request(&id("c2"), "Leave", json!({ "owner": id("owner") }));
    accepted(send(harness, &profile(&id("q")), &leave).await?)?;
    let mut last = Vec::new();
    for _ in 0..harness.patience().max(1) {
        harness.settle().await?;
        last = reveal(harness, std::slice::from_ref(&alpha)).await?;
        if last == [Ok(Revealed::Forgotten)] {
            return Ok(());
        }
    }
    Err(format!("the policy's forget never took effect: {last:?}"))
}

pub(crate) async fn a_view_reads_revealed<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "view");
    let target = profile(&id("p"));
    accepted(send(harness, &target, &name(&id("c1"), "Cy")).await?)?;
    accepted(send(harness, &target, &note(&id("c2"), &id("owner"), "delta")).await?)?;
    let key = view("Profiles", &id("p"));
    read_until(harness, &key, |card| at(card, "/notes").as_array().is_some_and(|n| n.len() == 1))
        .await?;
    let card = harness.read_revealed(&key).await?;
    let shown = (field(&card, "name"), at(&card, "/notes"));
    ensure(shown == (json!("Cy"), json!(["delta"])), || format!("revealed {shown:?}"))?;
    harness.forget(&id("owner")).await.map_err(failure)?;
    let notes = at(&harness.read_revealed(&key).await?, "/notes");
    let forgotten = json!([{ SEALED: { "to": format!("s:{}", id("owner")), "forgotten": true } }]);
    ensure(notes == forgotten, || format!("after the forget, the notes read {notes}"))
}

fn settle_up(command_id: &str, from: &str, to: &str, amount: u64) -> DecideRequest {
    DecideRequest {
        decision: "Settle".into(),
        payload: json!({ "from": from, "to": to, "amount": amount }),
        meta: SendMeta {
            command_id: command_id.to_string(),
            correlation_id: command_id.to_string(),
            ..SendMeta::default()
        },
    }
}

/// Send a decision through the harness's client, its error as the suite compares them.
async fn decide<H: Harness>(
    harness: &H,
    request: &DecideRequest,
) -> Result<CommandResponse, Failure> {
    harness.decision(request).await.map_err(failure)
}

/// The `Escrow` saga at `key`, settled and read until `done` holds, within the harness's
/// patience.
async fn escrow_until<H: Harness>(
    harness: &H,
    key: &str,
    done: impl Fn(&SagaState<EscrowState>) -> bool,
) -> Result<SagaState<EscrowState>, String> {
    let mut last = None;
    for _ in 0..harness.patience().max(1) {
        harness.settle().await?;
        let read = harness.saga::<Escrow>(key).await.map_err(failure)?;
        if done(&read.state) {
            return Ok(read.state);
        }
        last = Some(read.state);
    }
    Err(format!("Escrow/{key} never reached the expected state; last read {last:?}"))
}

fn escrow_outcome(saga: &SagaState<EscrowState>) -> &str {
    saga.state.as_ref().map_or("", |state| state.outcome.as_str())
}

/// `target`, read until its `events` reach `whole`, failing at any read that shows `part`: a
/// key that applies a decision's events together never shows some without the others.
async fn never_in_part<H: Harness>(
    harness: &H,
    target: &Address,
    part: &[u64],
    whole: u64,
) -> Result<Snapshot, String> {
    let mut last = None;
    // A read before the first settle too: in memory, the only one that can see a key midway.
    for round in 0..=harness.patience().max(1) {
        if round > 0 {
            harness.settle().await?;
        }
        let snapshot = read(harness, target).await?;
        let events = field(&snapshot, "events");
        ensure(!part.iter().any(|n| events == json!(n)), || {
            format!("{target} showed part of a decision: {snapshot:?}")
        })?;
        if events == json!(whole) {
            return Ok(snapshot);
        }
        last = Some(snapshot);
    }
    Err(format!("{target} never applied the decision; last read {last:?}"))
}

/// A decision records its part at each ledger it involves and answers one receipt naming both.
/// Both parts reach one `Activity` key, which applies them together: no read shows one without
/// the other, and a read after the receipt's token waits for both.
pub(crate) async fn a_decision_commits_at_every_instance_and_a_key_applies_it_whole<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "decide");
    let (a, b) = (id("a"), id("b"));
    accepted(send(harness, &ledger(&a), &credit(&id("c1"), 10)).await?)?;
    let activity = view(<Activity as gesta_core::View>::NAME, prefix_of(&a));
    read_until(harness, &activity, |s| field(s, "events") == json!(1)).await?;

    let receipt = accepted(decide(harness, &settle_up(&id("d1"), &a, &b, 4)).await?)?;
    ensure(receipt.reply == json!({ "from": 6, "to": 4 }), || {
        format!("the reply is both balances after: {receipt:?}")
    })?;
    let parts: Vec<(&str, u64)> =
        receipt.parts.iter().map(|part| (part.stream.id.as_str(), part.version)).collect();
    ensure(parts == [(a.as_str(), 2), (b.as_str(), 1)], || {
        format!("the receipt names each part: {receipt:?}")
    })?;

    never_in_part(harness, &activity, &[2], 3).await?;
    let after = read_after(harness, &activity, &receipt.token).await?;
    ensure(field(&after, "events") == json!(3), || format!("after the token: {after:?}"))?;
    ensure(balance(harness, &a).await? == json!(6), || format!("{a} keeps 6"))?;
    ensure(balance(harness, &b).await? == json!(4), || format!("{b} has 4"))
}

/// An event a view key holds and its view cannot apply costs only itself, and the rest of its
/// decision: the key dead-letters both with fixed words, never the panic's, and applies what
/// every other ledger sends it.
pub(crate) async fn a_key_gives_up_a_decision_its_view_cannot_apply_and_carries_on<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "uncounted");
    let (a, b, c) = (id("a"), id("b"), id("c"));
    accepted(send(harness, &ledger(&a), &credit(&id("c1"), UNCOUNTED + 1)).await?)?;
    let activity = view(<Activity as gesta_core::View>::NAME, prefix_of(&a));
    read_until(harness, &activity, |s| field(s, "events") == json!(1)).await?;

    accepted(decide(harness, &settle_up(&id("d1"), &a, &b, UNCOUNTED)).await?)?;
    let dead = dead_until(harness, &activity, |dead| dead.len() >= 2).await?;
    let mut errors: Vec<&str> = dead.iter().map(|letter| letter.error.as_str()).collect();
    errors.sort_unstable();
    let refused = "refused: see the Worker's log";
    ensure(
        matches!(errors.as_slice(), [other, own]
            if other.starts_with("Ledger/") && other.ends_with(refused) && *own == refused),
        || format!("both events are given up, without the reason: {dead:?}"),
    )?;

    // The decision's ledgers and another still reach the key.
    accepted(send(harness, &ledger(&b), &credit(&id("c2"), 1)).await?)?;
    accepted(send(harness, &ledger(&c), &credit(&id("c3"), 1)).await?)?;
    read_until(harness, &activity, |s| field(s, "events") == json!(3)).await?;
    let dead = harness.dead_at(&activity).await?;
    ensure(dead.len() == 2, || format!("nothing else is given up: {dead:?}"))?;
    ensure(balance(harness, &b).await? == json!(UNCOUNTED + 1), || "both ledgers settled".into())
}

/// A decision sent again under its command id answers its receipt; under the id with another
/// command, `CommandIdReused`. A rejected decision writes nothing at any instance.
pub(crate) async fn a_resent_decision_answers_its_receipt_and_a_rejection_writes_nothing<
    H: Harness,
>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "redecide");
    let (a, b, c) = (id("a"), id("b"), id("c"));
    accepted(send(harness, &ledger(&a), &credit(&id("c1"), 10)).await?)?;
    let first = accepted(decide(harness, &settle_up(&id("d1"), &a, &b, 4)).await?)?;
    let again = accepted(decide(harness, &settle_up(&id("d1"), &a, &b, 4)).await?)?;
    ensure(again.duplicate && Receipt { duplicate: false, ..again.clone() } == first, || {
        format!("a resend answers the receipt: {first:?} then {again:?}")
    })?;
    let reused = decide(harness, &settle_up(&id("d1"), &a, &b, 5)).await?;
    ensure(matches!(reused, CommandResponse::CommandIdReused { .. }), || {
        format!("the id with another command is refused: {reused:?}")
    })?;

    let refused = decide(harness, &settle_up(&id("d2"), &a, &c, 100)).await?;
    let insufficient = LedgerRejection::Insufficient { balance: 6, requested: 100 };
    ensure(refused == CommandResponse::Rejected { rejection: json!(insufficient) }, || {
        format!("a decision that cannot be met is rejected: {refused:?}")
    })?;
    harness.settle().await?;
    let (at_a, at_c) = (read(harness, &ledger(&a)).await?, read(harness, &ledger(&c)).await?);
    ensure(at_a.version == 2 && at_c.version == 0, || {
        format!("the rejection wrote nothing: {at_a:?}, {at_c:?}")
    })
}

/// A policy's decision: a credit to a `~settle` ledger is settled into its `~settled` ledger. A
/// saga's: a ledger's confirmation of `escrow:{to}` settles [`ESCROW`] into `to`, and the saga
/// hears the reply, or the rejection when the ledger cannot pay.
pub(crate) async fn a_policy_and_a_saga_send_decisions_and_the_saga_hears_each_outcome<
    H: Harness,
>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "senders");
    let source = id("p~settle");
    accepted(send(harness, &ledger(&source), &credit(&id("c1"), 5)).await?)?;
    read_until(harness, &ledger(&settled_of(&source)), |s| field(s, "balance") == json!(5)).await?;
    ensure(balance(harness, &source).await? == json!(0), || format!("{source} was settled"))?;

    let (rich, poor) = (id("rich"), id("poor"));
    accepted(send(harness, &ledger(&rich), &credit(&id("c2"), 30)).await?)?;
    let paid = format!("{ESCROW_PREFIX}{}", id("to"));
    accepted(send(harness, &ledger(&rich), &confirm(&id("k1"), &paid)).await?)?;
    let settled = escrow_until(harness, &paid, |s| s.finished).await?;
    ensure(escrow_outcome(&settled) == format!("settled: 5 {ESCROW}"), || {
        format!("the saga hears the reply: {settled:?}")
    })?;

    let unpaid = format!("{ESCROW_PREFIX}{}", id("to2"));
    accepted(send(harness, &ledger(&poor), &confirm(&id("k2"), &unpaid)).await?)?;
    let refused = escrow_until(harness, &unpaid, |s| s.finished).await?;
    let why = LedgerRejection::Insufficient { balance: 0, requested: ESCROW };
    ensure(escrow_outcome(&refused) == format!("refused: {why:?}"), || {
        format!("the saga hears the rejection: {refused:?}")
    })?;
    ensure(balance(harness, &id("to2")).await? == json!(0), || "nothing was paid".into())
}

/// Decisions racing each other and commands at one ledger. Each decision ends accepted, or 503
/// (`Contended` after its attempts); each command accepted, or 503 `Held`. None is half
/// applied: a ledger a decision credits holds the amount exactly when the decision was
/// accepted, the source lost what was moved, and the `Activity` key never shows one part.
pub(crate) async fn racing_decisions_each_commit_whole_or_not_at_all<H: Harness>(
    harness: &H,
) -> Outcome {
    let id = ids(harness, "contend");
    let hub = id("hub");
    accepted(send(harness, &ledger(&hub), &credit(&id("c0"), 100)).await?)?;
    let activity = view(<Activity as gesta_core::View>::NAME, prefix_of(&hub));
    read_until(harness, &activity, |s| field(s, "events") == json!(1)).await?;

    let spokes: Vec<String> = (1..=6).map(|n| id(&format!("s{n}"))).collect();
    let decisions: Vec<DecideRequest> = spokes
        .iter()
        .enumerate()
        .map(|(n, spoke)| settle_up(&id(&format!("d{n}")), &hub, spoke, 5))
        .collect();
    let credits: Vec<CommandRequest> = (1..=4).map(|n| credit(&id(&format!("c{n}")), 1)).collect();
    let target = ledger(&hub);
    let (decided, credited) = futures_util::future::join(
        futures_util::future::join_all(decisions.iter().map(|r| decide(harness, r))),
        futures_util::future::join_all(credits.iter().map(|r| send(harness, &target, r))),
    )
    .await;

    let mut moved = Vec::new();
    for (spoke, answer) in spokes.iter().zip(&decided) {
        match answer {
            Ok(CommandResponse::Accepted { .. }) => moved.push(spoke.as_str()),
            Err(failure) if failure.status == 503 => {}
            other => return Err(format!("decision to {spoke}: {other:?}")),
        }
    }
    let mut added = 0;
    for answer in &credited {
        match answer {
            Ok(CommandResponse::Accepted { .. }) => added += 1,
            Err(failure) if failure.status == 503 && failure.error.contains("held") => {}
            other => return Err(format!("a credit to the hub: {other:?}")),
        }
    }

    // Each accepted decision adds both its parts to the key, so the count stays odd.
    let events = 1 + added + 2 * moved.len() as u64;
    let snapshot = read_until(harness, &activity, |s| field(s, "events") == json!(events)).await?;
    ensure(snapshot.version == events, || format!("each event applies once: {snapshot:?}"))?;
    for spoke in &spokes {
        let expected = if moved.contains(&spoke.as_str()) { 5 } else { 0 };
        ensure(balance(harness, spoke).await? == json!(expected), || {
            format!("{spoke} holds {expected} by its decision's answer")
        })?;
    }
    let left = 100 + added - 5 * moved.len() as u64;
    ensure(balance(harness, &hub).await? == json!(left), || {
        format!("the hub keeps {left}: {} moved, {added} credited", moved.len())
    })
}
