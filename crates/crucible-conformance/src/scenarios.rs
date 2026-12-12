use crucible_core::{Address, Json, MAX_OBJECT_NAME_LEN, SendMeta, StreamId};
use crucible_host::{
    CommandRequest, CommandResponse, MAX_MARKS, Mark, ReadAfter, Receipt, RunState, RunStatus,
    Snapshot, Token, Touched,
};
use serde_json::json;

use crate::{
    Driver, Failure,
    fixture::{Activity, Ledger, MODEL, Mirror, Totals, mirror_of},
};

type Outcome = Result<(), String>;

fn ensure(condition: bool, message: impl FnOnce() -> String) -> Outcome {
    if condition { Ok(()) } else { Err(message()) }
}

/// A top-level field of a snapshot's JSON state (`null` if absent).
fn field(snapshot: &Snapshot, key: &str) -> Json {
    snapshot.state.get(key).cloned().unwrap_or(Json::Null)
}

fn ledger(id: &str) -> Address {
    Address::aggregate(<Ledger as crucible_core::Aggregate>::NAME, id)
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

/// Settle and read until `done` holds, within the driver's patience.
async fn read_until<D: Driver>(
    driver: &D,
    target: &Address,
    done: impl Fn(&Snapshot) -> bool,
) -> Result<Snapshot, String> {
    let mut last = None;
    for _ in 0..driver.patience().max(1) {
        driver.settle().await?;
        let snapshot = driver.read(target).await?;
        if done(&snapshot) {
            return Ok(snapshot);
        }
        last = Some(snapshot);
    }
    Err(format!("{target} never reached the expected state; last read {last:?}"))
}

/// Settle and ask for `target`'s backfill run until `done` holds, within the driver's patience.
async fn run_until<D: Driver>(
    driver: &D,
    target: &str,
    done: impl Fn(&RunStatus) -> bool,
) -> Result<RunStatus, String> {
    let mut last = None;
    for _ in 0..driver.patience().max(1) {
        driver.settle().await?;
        let status = driver.backfill_status(target).await?;
        if done(&status) {
            return Ok(status);
        }
        last = Some(status);
    }
    Err(format!("{target}'s run never reached the expected state; last status {last:?}"))
}

/// Read after `token` until caught up, within the driver's patience (a platform's wait can run out
/// under injected faults; it must then answer, not hang).
async fn read_after<D: Driver>(
    driver: &D,
    target: &Address,
    token: &str,
) -> Result<Snapshot, String> {
    let mut last = None;
    for _ in 0..driver.patience().max(1) {
        let ReadAfter { snapshot, caught_up } = driver.read_after(target, token).await?;
        if caught_up {
            return Ok(snapshot);
        }
        last = Some(snapshot);
    }
    Err(format!("{target} never caught up with the token; last read {last:?}"))
}

/// Ids unique to one scenario of one run: `{run}-{scenario}:{name}`.
fn ids<D: Driver>(driver: &D, scenario: &str) -> impl Fn(&str) -> String {
    let prefix = format!("{}-{scenario}", driver.run_id());
    move |name| format!("{prefix}:{name}")
}

pub(crate) async fn accepted_commands_reply_and_commit<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "accept");
    let target = ledger(&id("l"));
    let receipt = accepted(driver.send(&target, &credit(&id("c1"), 10)).await?)?;
    ensure(receipt.stream == StreamId::new("Ledger", id("l")), || {
        format!("wrong stream {receipt:?}")
    })?;
    ensure((receipt.version, receipt.events) == (1, 1), || {
        format!("expected version 1 with 1 event, got {receipt:?}")
    })?;
    ensure(receipt.reply == json!({ "balance": 10 }), || format!("wrong reply {}", receipt.reply))?;
    ensure(!receipt.duplicate, || "a first send is not a duplicate".into())?;
    let snapshot = driver.read(&target).await?;
    ensure(
        snapshot == Snapshot { version: 1, state: json!({ "balance": 10 }), merging: false },
        || format!("wrong snapshot {snapshot:?}"),
    )
}

pub(crate) async fn rejections_commit_nothing<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "reject");
    let target = ledger(&id("l"));
    let response =
        driver.send(&target, &request(&id("d1"), "Debit", json!({ "amount": 5 }))).await?;
    let expected = json!({ "type": "Insufficient", "balance": 0, "requested": 5 });
    ensure(response == CommandResponse::Rejected { rejection: expected }, || {
        format!("expected an Insufficient rejection, got {response:?}")
    })?;
    let snapshot = driver.read(&target).await?;
    ensure(snapshot.version == 0, || format!("a rejection must not commit: {snapshot:?}"))
}

pub(crate) async fn resends_return_the_original_receipt<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "resend");
    let target = ledger(&id("l"));
    let first = accepted(driver.send(&target, &credit(&id("c1"), 7)).await?)?;
    let again = accepted(driver.send(&target, &credit(&id("c1"), 7)).await?)?;
    ensure(again.duplicate, || format!("a resend must be flagged duplicate: {again:?}"))?;
    ensure(Receipt { duplicate: false, ..again.clone() } == first, || {
        format!("a resend must return the original receipt:\n  first {first:?}\n  again {again:?}")
    })?;
    let snapshot = driver.read(&target).await?;
    ensure(snapshot.version == 1, || format!("a resend must not commit again: {snapshot:?}"))
}

pub(crate) async fn reused_command_ids_are_refused<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "reuse");
    let target = ledger(&id("l"));
    accepted(driver.send(&target, &credit(&id("c1"), 1)).await?)?;
    let response = driver.send(&target, &credit(&id("c1"), 2)).await?;
    ensure(response == CommandResponse::CommandIdReused { command_id: id("c1") }, || {
        format!("expected CommandIdReused, got {response:?}")
    })?;
    let snapshot = driver.read(&target).await?;
    ensure(
        snapshot == Snapshot { version: 1, state: json!({ "balance": 1 }), merging: false },
        || format!("a refused command must not commit: {snapshot:?}"),
    )
}

pub(crate) async fn untouched_objects_read_as_initial<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "untouched");
    let aggregate = driver.read(&ledger(&id("never"))).await?;
    ensure(
        aggregate == Snapshot { version: 0, state: json!({ "balance": 0 }), merging: false },
        || format!("wrong initial aggregate {aggregate:?}"),
    )?;
    let totals = driver.read(&view(<Totals as crucible_core::View>::NAME, &id("never"))).await?;
    ensure(totals.version == 0 && field(&totals, "credits") == json!(0), || {
        format!("wrong initial view {totals:?}")
    })
}

pub(crate) async fn views_converge_across_streams<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "views");
    for ledger_name in ["a", "b", "c"] {
        for n in 1..=4u64 {
            let command_id = id(&format!("{ledger_name}{n}"));
            accepted(driver.send(&ledger(&id(ledger_name)), &credit(&command_id, n)).await?)?;
        }
    }
    for ledger_name in ["a", "b", "c"] {
        let key = id(ledger_name);
        let totals = read_until(driver, &view(<Totals as crucible_core::View>::NAME, &key), |s| {
            field(s, "credits") == json!(4)
        })
        .await?;
        ensure(
            field(&totals, "balance") == json!(10) && field(&totals, "in_order") == json!(true),
            || format!("{key}: wrong totals {totals:?}"),
        )?;
    }
    let prefix = crate::fixture::prefix_of(&id("a")).to_string();
    let activity =
        read_until(driver, &view(<Activity as crucible_core::View>::NAME, &prefix), |s| {
            field(s, "events") == json!(12)
        })
        .await?;
    ensure(activity.version == 12, || format!("fan-in must apply each event once: {activity:?}"))
}

pub(crate) async fn deliveries_keep_per_source_order<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "order");
    let target = ledger(&id("l"));
    accepted(driver.send(&target, &credit(&id("c0"), 100)).await?)?;
    for n in 1..=9u64 {
        let command = if n % 3 == 0 {
            request(&id(&format!("c{n}")), "Debit", json!({ "amount": n }))
        } else {
            credit(&id(&format!("c{n}")), n)
        };
        accepted(driver.send(&target, &command).await?)?;
    }
    let totals = read_until(driver, &view(<Totals as crucible_core::View>::NAME, &id("l")), |s| {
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

pub(crate) async fn policy_effects_apply_once<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "policy");
    let source = ledger(&id("src"));
    let mirrored = ledger(&mirror_of(&id("src")));
    let command = request(&id("c1"), "Credit", json!({ "amount": 5, "mirror": true }));
    accepted(driver.send(&source, &command).await?)?;
    let snapshot = read_until(driver, &mirrored, |s| s.version >= 1).await?;
    ensure(
        snapshot == Snapshot { version: 1, state: json!({ "balance": 5 }), merging: false },
        || {
            format!(
                "{} must credit the mirror once: {snapshot:?}",
                <Mirror as crucible_core::Policy>::NAME
            )
        },
    )?;

    // A resend is deduped at the source, so the policy has nothing new to react to.
    let again = accepted(driver.send(&source, &command).await?)?;
    ensure(again.duplicate, || format!("expected a duplicate receipt, got {again:?}"))?;
    driver.settle().await?;
    let snapshot = driver.read(&mirrored).await?;
    ensure(snapshot.version == 1, || format!("the mirror was credited twice: {snapshot:?}"))
}

/// Runs last: a correct platform never gives up on a scenario's message (a redelivery that the
/// receiver refuses, for example, retries until it is dead-lettered).
pub(crate) async fn nothing_was_dead_lettered<D: Driver>(driver: &D) -> Outcome {
    driver.settle().await?;
    let dead = driver.dead_letters().await?;
    ensure(dead.is_empty(), || {
        format!("{} dead letter(s):\n    {}", dead.len(), dead.join("\n    "))
    })
}

pub(crate) async fn reads_after_a_token_see_the_write<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "token");
    let totals = <Totals as crucible_core::View>::NAME;
    let activity = <Activity as crucible_core::View>::NAME;
    let first = accepted(driver.send(&ledger(&id("a")), &credit(&id("c1"), 5)).await?)?;
    ensure(!first.token.is_empty(), || {
        format!("a command that reaches views has a token: {first:?}")
    })?;

    // No settle: the read itself waits for the delivery.
    let seen = read_after(driver, &view(totals, &id("a")), &first.token).await?;
    ensure(field(&seen, "balance") == json!(5) && field(&seen, "credits") == json!(1), || {
        format!("a read after the token must see the credit: {seen:?}")
    })?;

    // Tokens merge: a fan-in key reached by two streams waits for both.
    let second = accepted(driver.send(&ledger(&id("b")), &credit(&id("c2"), 7)).await?)?;
    let mut both = Token::decode(&first.token).map_err(|e| e.to_string())?;
    both.merge(&Token::decode(&second.token).map_err(|e| e.to_string())?);
    let prefix = crate::fixture::prefix_of(&id("a")).to_string();
    let seen = read_after(driver, &view(activity, &prefix), &both.encode()).await?;
    ensure(field(&seen, "events") == json!(2), || {
        format!("the fan-in key must see both: {seen:?}")
    })?;

    // A key the token never reached does not wait for it.
    let untouched = driver.read_after(&view(totals, &id("never")), &first.token).await?;
    ensure(untouched.caught_up && untouched.snapshot.version == 0, || {
        format!("a key the token did not reach must answer at once: {untouched:?}")
    })?;

    // A resend returns the same token.
    let again = accepted(driver.send(&ledger(&id("a")), &credit(&id("c1"), 5)).await?)?;
    ensure(again.token == first.token, || format!("a resend must return the token: {again:?}"))
}

pub(crate) async fn a_token_too_large_to_list_is_flagged<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "overflow");
    let totals = <Totals as crucible_core::View>::NAME;
    let first = accepted(driver.send(&ledger(&id("a")), &credit(&id("c1"), 5)).await?)?;
    // Merged with more marks than a token lists, it encodes its stamp alone, flagged. (A receipt
    // gets the same from a commit reaching that many view keys; the fixture's reach two.)
    let mut merged = Token::decode(&first.token).map_err(|e| e.to_string())?;
    for i in 0..MAX_MARKS {
        let other = id(&format!("other-{i}"));
        let source = StreamId::new(<Ledger as crucible_core::Aggregate>::NAME, &other);
        merged.add(Mark { view: totals.into(), key: other, source, seq: 1 });
    }
    let flagged = merged.encode();
    let token = Token::decode(&flagged).map_err(|e| format!("the token must decode: {e}"))?;
    ensure(token.overflowed() && token.hlc() == first.hlc, || {
        format!("expected a flagged token carrying the stamp: {token:?}")
    })?;

    // A read after it cannot confirm anything, so it never claims to be caught up.
    let read = driver.read_after(&view(totals, &id("a")), &flagged).await?;
    ensure(!read.caught_up, || {
        format!("a read after a flagged token must not be caught up: {read:?}")
    })?;

    // The credit itself is delivered as usual.
    read_until(driver, &view(totals, &id("a")), |s| field(s, "balance") == json!(5)).await?;
    Ok(())
}

/// Object names are capped at [`MAX_OBJECT_NAME_LEN`] bytes, the longest a Durable Object keeps.
/// A command or read whose own object's name is longer answers `400`; a commit whose events would
/// reach a key with a longer name answers `413` and writes nothing; a name of exactly the limit
/// works everywhere.
pub(crate) async fn object_names_over_1024_bytes_are_refused<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "names");
    let base = id("n");
    // An id that makes `address(id)`'s object name `bytes` long.
    let sized = |address: fn(&str) -> Address, bytes: usize| -> String {
        let pad = bytes.saturating_sub(address(&base).object_name_len(MODEL));
        format!("{base}{}", "x".repeat(pad))
    };
    let totals = |key: &str| view(<Totals as crucible_core::View>::NAME, key);
    let mirror = |key: &str| Address::policy(<Mirror as crucible_core::Policy>::NAME, key);

    // The ledger's own name is one byte over: refused before any object is reached.
    let over = ledger(&sized(ledger, MAX_OBJECT_NAME_LEN + 1));
    let sent = driver.send(&over, &credit(&id("c1"), 1)).await;
    ensure(over_the_limit(&sent, 400), || {
        format!("a command to a name over the limit must answer 400, got {}", summary(&sent))
    })?;
    let read = driver.read(&over).await;
    ensure(over_the_limit(&read, 400), || {
        format!("a read of a name over the limit must answer 400, got {}", summary(&read))
    })?;

    // The ledger's name fits, but the Totals key its events go to is one byte over: the commit
    // is refused whole.
    let routed = ledger(&sized(totals, MAX_OBJECT_NAME_LEN + 1));
    ensure(routed.object_name_len(MODEL) <= MAX_OBJECT_NAME_LEN, || {
        "the fixture's ledger names must be shorter than its Totals names".into()
    })?;
    let sent = driver.send(&routed, &credit(&id("c2"), 1)).await;
    ensure(over_the_limit(&sent, 413), || {
        format!("routing to a key over the limit must answer 413, got {}", summary(&sent))
    })?;
    let snapshot = driver.read(&routed).await?;
    ensure(snapshot.version == 0, || format!("a refused commit must write nothing: {snapshot:?}"))?;

    // The longest name it reaches, the Mirror policy key, is exactly at the limit: it works.
    let fits = sized(mirror, MAX_OBJECT_NAME_LEN);
    ensure(mirror(&fits).object_name_len(MODEL) == MAX_OBJECT_NAME_LEN, || {
        format!("the Mirror key must make a {MAX_OBJECT_NAME_LEN}-byte name")
    })?;
    let sent = driver.send(&ledger(&fits), &credit(&id("c3"), 4)).await;
    ensure(matches!(sent, Ok(CommandResponse::Accepted { .. })), || {
        format!("names at the limit must work, got {}", summary(&sent))
    })?;
    read_until(driver, &mirror(&fits), |s| s.version == 1).await?;
    read_until(driver, &totals(&fits), |s| field(s, "balance") == json!(4)).await?;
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
pub(crate) async fn merge_views_backfill_by_themselves<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "merge");
    for name in ["a", "b", "c"] {
        accepted(driver.send(&ledger(&id(name)), &credit(&id(&format!("{name}1")), 5)).await?)?;
    }
    let prefix = crate::fixture::prefix_of(&id("a")).to_string();
    let activity =
        read_until(driver, &view(<Activity as crucible_core::View>::NAME, &prefix), |s| {
            field(s, "events") == json!(3)
        })
        .await?;
    ensure(activity.version == 3, || format!("each event applies once: {activity:?}"))?;
    let status = run_until(driver, "view:Activity", |s| s.state == RunState::Complete).await?;
    ensure(status.passes.last().is_some_and(|pass| pass.go), || {
        format!("a merge run ends with its go pass: {status:?}")
    })
}

/// Starting a backfill again, by hand, over consumers that are up to date: a stream view
/// (`Totals`, keyed by source) and a merge view (`Activity`). Both runs complete, and no key
/// changes: history already delivered is never delivered twice.
pub(crate) async fn a_repeated_backfill_changes_nothing<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "again");
    let source = ledger(&id("a"));
    accepted(driver.send(&source, &credit(&id("c1"), 7)).await?)?;
    accepted(driver.send(&source, &credit(&id("c2"), 8)).await?)?;
    let totals = view(<Totals as crucible_core::View>::NAME, &id("a"));
    let prefix = crate::fixture::prefix_of(&id("a")).to_string();
    let activity = view(<Activity as crucible_core::View>::NAME, &prefix);
    let totals_before = read_until(driver, &totals, |s| field(s, "credits") == json!(2)).await?;
    let activity_before = read_until(driver, &activity, |s| field(s, "events") == json!(2)).await?;
    for target in ["view:Totals", "view:Activity"] {
        let started = driver.backfill(target).await?;
        ensure(started.state != RunState::Idle, || format!("{target} did not start: {started:?}"))?;
        run_until(driver, target, |s| s.state == RunState::Complete).await?;
    }
    driver.settle().await?;
    let (totals_after, activity_after) =
        (driver.read(&totals).await?, driver.read(&activity).await?);
    ensure(totals_after == totals_before, || {
        format!("totals changed: {totals_before:?} -> {totals_after:?}")
    })?;
    ensure(activity_after == activity_before, || {
        format!("activity changed: {activity_before:?} -> {activity_after:?}")
    })
}

/// Objects woken by id (how operators reach objects that predate the directory): one that
/// exists is touched; an id with no object behind it is missing, and touching it creates none.
pub(crate) async fn objects_are_touched_by_id<D: Driver>(driver: &D) -> Outcome {
    let id = ids(driver, "touch");
    let existing = ledger(&id("l"));
    accepted(driver.send(&existing, &credit(&id("c1"), 3)).await?)?;
    let never = ledger(&id("never"));
    let touched = driver.touch(&[existing, never.clone()]).await?;
    ensure(touched == Touched { touched: 1, missing: 1 }, || {
        format!("expected one touched and one missing, got {touched:?}")
    })?;
    let again = driver.touch(&[never]).await?;
    ensure(again == Touched { touched: 0, missing: 1 }, || {
        format!("a touch must not create the object it misses: {again:?}")
    })
}
