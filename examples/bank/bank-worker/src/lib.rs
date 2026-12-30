//! The bank on Cloudflare: [`bank_domain`]'s objects in one Durable Object class, behind
//! Gesta's generic HTTP routes (`POST /cmd/Account/{id}/{command}` with an `Idempotency-Key`,
//! for `Open`, `Deposit`, `Withdraw` and `Transfer`, `GET /view/AccountSummary/{id}[?after=<token>]`,
//! and the watches `GET /watch/view/{view}/{key}` (state only) and
//! `GET /watch/aggregate/Account/{id}`), plus
//! routes reading the ledger database:
//! - `GET /accounts[?id={id}]`: the [`bank_domain::Accounts`] projection, the last 100 accounts
//!   by id, or one. Each row's `holder` is the box the ledger keeps, never the name;
//! - `GET /accounts/{id}/holder`: the holder's name, `{"holder": name}`, opened by its owner's key
//!   on request, or `{"forgotten": true}` once the owner is forgotten;
//! - `GET /accounts/{id}/compacted`: the events account `id`'s compactions removed, which the
//!   keeper wrote to the archive's bucket, first to last;
//! - `GET /alerts`: what this Worker's queue consumer recorded;
//! - `GET /movements?account={id}`: one account's rows of the [`bank_domain::Movements`]
//!   projection, which the `late-consumers` build keeps. A deposit's `note` is as the account
//!   stored it: plain in the base build, a box in the `sealed-notes` build;
//! - `GET /pg/accounts?id={id}`: one account's row of [`bank_domain::PgAccounts`] in Postgres,
//!   in the `postgres` build;
//! - `POST /delete/Account/{id}`: delete an account, its history and its ledger rows
//!   ([`Router::rewrites`]). No other rewrite is served here: `SealNotes` runs over every
//!   account from the admin route, `rewrite start SealNotes`.
//!
//! Deployed (see `bank-infra`), every request must carry `Authorization: Bearer {key}`, where the
//! key is what the deployment binds as [`ACCESS_KEY`] (a Worker secret, or a Secrets Store
//! secret). Under `wrangler dev` without a key the bank is open. A real app would authenticate
//! users, pass the actor to [`Router::context`], and reveal a holder or a payment's memos only to
//! the people they belong to. Here the key stands for all of them: `GET
//! /view/Payments/{payment}?reveal=1` reveals a payment's memos to anyone who holds it.
//!
//! [`bank_domain::Feed`] posts every account event to the recorder at `BANK_RECORDER_URL`
//! (`{url}/entries`), with `BANK_RECORDER_KEY` as a bearer token when it is bound. Without the
//! URL the Worker logs that its handlers are missing, and the feed's events wait in the
//! accounts' outboxes.

use std::{pin::pin, time::Duration};

use bank_domain::{
    ACCESS_KEY, ARCHIVE, Account, Alert, BringForward, LEDGER, compacted,
    http::{self, Query},
    record_alert,
};
use futures_util::future::{Either, select};
use gesta_cloudflare::{Bindings, Client, ModelFn, Router, SecretError, consume, query, secret};
use gesta_core::{Json, Queued, Statement, StreamId};
use gesta_host::{
    compaction::{KeepError, Keeper, Recall, Removed},
    handlers::Handlers,
};
use worker::{Bucket, Context, Delay, Env, MessageBatch, Method, Request, Response, Result, event};

/// The model this build deploys. The `late-consumers` feature adds consumers to a bank whose
/// accounts already have history ([`bank_domain::late_consumers`]), which backfill fills.
#[cfg(not(feature = "late-consumers"))]
const MODEL: ModelFn = bank_domain::definition;
#[cfg(feature = "late-consumers")]
const MODEL: ModelFn = bank_domain::definition_with_late_consumers;

// ANCHOR: export-model
gesta_cloudflare::export_model!(class = BankDomain, model = MODEL, handlers = model_handlers);
// ANCHOR_END: export-model

// ANCHOR: handlers
/// [`bank_domain::Feed`]'s writer: posts to the recorder at `BANK_RECORDER_URL`, with the key
/// `BANK_RECORDER_KEY` when one is bound. And [`BringForward`]'s keeper, [`CompactedPages`].
fn handlers(env: &Env) -> std::result::Result<Handlers, String> {
    let url = env
        .var("BANK_RECORDER_URL")
        .map_err(|_| "BANK_RECORDER_URL is not set: Feed has nowhere to post".to_string())?
        .to_string();
    let url = format!("{}/entries", url.trim_end_matches('/'));
    let key = env.secret("BANK_RECORDER_KEY").ok().map(|key| key.to_string());
    let feed = bank_domain::feed(gesta_cloudflare::WorkerFetch::new(), &url, key.as_deref());
    let bucket = env.bucket(ARCHIVE.name()).map_err(|e| e.to_string())?;
    Ok(feed.keeper::<BringForward, _>(CompactedPages(bucket)))
}
// ANCHOR_END: handlers

// ANCHOR: keeper
/// Keeps the events [`BringForward`] removes in the archive's bucket: each page a JSON file under
/// its account's prefix ([`compacted`]), named by its first position. A page sent again starts at
/// the same one, so it replaces its file.
struct CompactedPages(Bucket);

impl Keeper<BringForward> for CompactedPages {
    async fn keep(&self, page: &Removed<'_, Account>) -> std::result::Result<(), KeepError> {
        let name = format!("{}{:016}.json", compacted(page.stream()), page.first());
        let events = serde_json::to_string(page.stored()).map_err(|e| e.to_string())?;
        within("put a page", self.0.put(name, events).execute()).await?;
        Ok(())
    }

    /// The bank keeps removed events for reference alone, so a rewrite drops them as a delete
    /// does, rather than reading each page back to rewrite it.
    async fn recall(&self, recall: &Recall<'_>) -> std::result::Result<(), KeepError> {
        let prefix = compacted(recall.stream);
        loop {
            let listed =
                within("list pages", self.0.list().prefix(prefix.as_str()).execute()).await?;
            let names: Vec<String> = listed.objects().iter().map(|page| page.key()).collect();
            if names.is_empty() {
                return Ok(());
            }
            within("delete pages", self.0.delete_multiple(names)).await?;
        }
    }
}

/// `call`, bounded: a keeper that never answers would hold its account's alarm.
async fn within<T>(
    what: &str,
    call: impl Future<Output = Result<T>>,
) -> std::result::Result<T, KeepError> {
    match select(pin!(call), pin!(Delay::from(Duration::from_secs(10)))).await {
        Either::Left((done, _)) => done.map_err(|e| format!("{what}: {e}").into()),
        Either::Right(_) => Err(format!("{what}: no answer within 10 s").into()),
    }
}
// ANCHOR_END: keeper

/// The writers this build's model declares: [`handlers`], and with `late-consumers` the audit
/// trail ([`bank_domain::Audit`]) too, posting to the same recorder.
fn model_handlers(env: &Env) -> std::result::Result<Handlers, String> {
    let handlers = handlers(env)?;
    #[cfg(feature = "late-consumers")]
    let handlers = {
        let url = env.var("BANK_RECORDER_URL").map_err(|e| e.to_string())?.to_string();
        let url = format!("{}/entries", url.trim_end_matches('/'));
        let key = env.secret("BANK_RECORDER_KEY").ok().map(|key| key.to_string());
        let fetch = gesta_cloudflare::WorkerFetch::new();
        bank_domain::audit(handlers, fetch, &url, key.as_deref())
    };
    Ok(handlers)
}

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    // ANCHOR: access-key-check
    match secret(&env, ACCESS_KEY).await {
        Ok(key) => {
            let expected = format!("Bearer {key}");
            let given = req.headers().get("authorization")?.unwrap_or_default();
            if !same(given.as_bytes(), expected.as_bytes()) {
                return Response::error("unauthorized", 401);
            }
        }
        // Not bound: a local run without a key.
        Err(SecretError::Missing(_)) => {}
        // Bound but unreadable: refuse rather than serve unchecked.
        Err(error) => return Response::error(error.to_string(), 500),
    }
    // ANCHOR_END: access-key-check
    #[cfg(feature = "local-observe")]
    if req.method() == Method::Post && req.path() == "/_test/observations" {
        return observations();
    }
    if req.method() == Method::Get {
        let url = req.url()?;
        let param = |wanted: &str| {
            let found = url.query_pairs().find(|(name, _)| name == wanted);
            found.map(|(_, value)| value.into_owned())
        };
        match http::query(&req.path(), param) {
            Some(Query::Ledger(statement)) => {
                return match query(&env.d1_of(LEDGER)?, &statement).await {
                    Ok(rows) => Response::from_json(&rows),
                    Err(error) => Response::error(error, 500),
                };
            }
            Some(Query::Holder(statement)) => return holder(&env, &statement).await,
            Some(Query::Compacted(stream)) => return removed(&env, &stream).await,
            #[cfg(feature = "postgres")]
            Some(Query::Postgres(statement)) => return pg_account(&env, &statement).await,
            _ => {}
        }
    }
    // ANCHOR: router
    let client = match Client::new(&env, MODEL) {
        Ok(client) => client,
        Err(error) => return Response::error(error.to_string(), 500),
    };
    // Admin routes (every object's state, dead letters) only when the deployment opts in.
    let admin = env.var("GESTA_ADMIN").is_ok_and(|v| v.to_string() == "1");
    Router::new(&client)
        .admin(admin)
        // ANCHOR: reveal-views
        // `?reveal=1` opens the memos in a payment's timeline; every other view stays sealed.
        .reveal_views(http::reveal_view)
        // ANCHOR_END: reveal-views
        // ANCHOR: watch-aggregates
        // An account's events can be watched; no other aggregate's.
        .watch_aggregates(http::watch_aggregate)
        // ANCHOR_END: watch-aggregates
        // ANCHOR: rewrites-hook
        // An account can be deleted; nothing is rewritten through the router.
        .rewrites(http::rewrite)
        // ANCHOR_END: rewrites-hook
        // ANCHOR: projection-reads
        // A read of a projection after a token, for any stream: callers already hold the
        // access key the front checks above. An app whose users may see only their own data
        // checks `streams` here.
        .projection_reads(http::projection_read)
        // ANCHOR_END: projection-reads
        .serve(req)
        .await
    // ANCHOR_END: router
}

/// Only the isolated local fixture shares a wasm instance across the front and objects.
/// Take frequently so unrelated alarm and read facts cannot fill the diagnostic buffer.
#[cfg(feature = "local-observe")]
fn observations() -> Result<Response> {
    use gesta_host::{
        Change,
        observe::{EntryClass, Fact, Lane, LaneFamily, Operation, Outcome},
    };

    let feed = |lane: Lane| {
        lane.family == LaneFamily::Sink && lane.projection.is_some_and(|name| name.name() == "Feed")
    };
    let (facts, lost) = gesta_cloudflare::take_local_observations();
    let mut events = 0u64;
    let mut rows = 0u64;
    let mut alarms = 0u64;
    let mut accepted = 0;
    let mut duplicate = 0;
    let mut reused = 0;
    let mut rejected = 0;
    let mut writes = 0;
    let mut failures = 0;
    let mut unavailable = 0usize;
    let mut spent = 0usize;
    let mut outages = 0;
    let mut recoveries = 0;
    let mut unexpected = 0;
    for fact in facts {
        match fact {
            Fact::Commit { events: count, .. } => events += count,
            Fact::WorkerRows { rows: written, alarms: scheduled } => {
                rows += written;
                alarms += scheduled;
            }
            Fact::Operation { operation: Operation::Command, outcome, .. } => match outcome {
                Outcome::Accepted => accepted += 1,
                Outcome::Duplicate => duplicate += 1,
                Outcome::IdReused => reused += 1,
                Outcome::Rejected => rejected += 1,
                _ => unexpected += 1,
            },
            Fact::Send { lane, outcome, .. } if feed(lane) => match outcome {
                Outcome::Succeeded => writes += 1,
                Outcome::Unavailable => failures += 1,
                _ => unexpected += 1,
            },
            Fact::Entries { class: EntryClass::Unavailable, count } => unavailable += count,
            Fact::Entries { class: EntryClass::Retrying | EntryClass::Dead, count } => {
                spent += count;
            }
            Fact::Transition { lane, change, .. } if feed(lane) => match change {
                Change::Outage { .. } => outages += 1,
                Change::Recovered { .. } => recoveries += 1,
                _ => unexpected += 1,
            },
            _ => {}
        }
    }
    Response::from_json(&serde_json::json!({
        "events": events, "accepted": accepted, "duplicate": duplicate, "reused": reused,
        "rejected": rejected, "writes": writes, "failures": failures, "unavailable": unavailable,
        "spent": spent, "outages": outages, "recoveries": recoveries, "unexpected": unexpected,
        "lost": lost, "rows": rows, "alarms": alarms,
    }))
}

// ANCHOR: pg-account
/// Account `id`'s row in Postgres ([`bank_domain::PgAccounts`]), read through Hyperdrive.
#[cfg(feature = "postgres")]
async fn pg_account(env: &Env, statement: &Statement) -> Result<Response> {
    match gesta_cloudflare::postgres_query(env, bank_domain::PG.name(), statement).await {
        Ok(rows) => Response::from_json(&rows),
        Err(error) => Response::error(error, 500),
    }
}
// ANCHOR_END: pg-account

// ANCHOR: holder
/// The holder of account `id`: the box the ledger keeps, opened by its owner's key.
async fn holder(env: &Env, statement: &Statement) -> Result<Response> {
    let rows = match query(&env.d1_of(LEDGER)?, statement).await {
        Ok(rows) => rows,
        Err(error) => return Response::error(error, 500),
    };
    let client = match Client::new(env, MODEL) {
        Ok(client) => client,
        Err(error) => return Response::error(error.to_string(), 500),
    };
    match http::holder(&client, &rows).await {
        Ok(value) => Response::from_json(&value),
        Err((status, message)) => Response::error(message, status),
    }
}
// ANCHOR_END: holder

/// The events account `id`'s compactions removed, as [`CompactedPages`] keeps them. A page's name
/// is its first position, padded, so the bucket lists pages in order.
async fn removed(env: &Env, stream: &StreamId) -> Result<Response> {
    let bucket = env.bucket(ARCHIVE.name())?;
    let prefix = compacted(stream);
    let mut events: Vec<Json> = Vec::new();
    let mut cursor = None;
    loop {
        let list = bucket.list().prefix(prefix.as_str());
        let listed = match cursor.take() {
            Some(cursor) => list.cursor(cursor),
            None => list,
        };
        let listed = listed.execute().await?;
        for page in listed.objects() {
            let page = bucket.get(page.key()).execute().await?;
            if let Some(body) = page.as_ref().and_then(|page| page.body()) {
                events.extend(serde_json::from_str::<Vec<Json>>(&body.text().await?)?);
            }
        }
        cursor = listed.cursor().filter(|_| listed.truncated());
        if cursor.is_none() {
            return Response::from_json(&events);
        }
    }
}

// ANCHOR: queue-consumer
/// Record each alert [`bank_domain::LargeWithdrawals`] raised, once (the queue may deliver one
/// more than once; the insert ignores an id it has seen).
#[event(queue)]
async fn queue(batch: MessageBatch<serde_json::Value>, env: Env, _ctx: Context) -> Result<()> {
    let ledger = env.d1_of(LEDGER)?;
    consume(batch, |alert: Queued<Alert>| {
        let ledger = &ledger;
        async move { query(ledger, &record_alert(&alert)).await.map(|_| ()) }
    })
    .await;
    Ok(())
}
// ANCHOR_END: queue-consumer

/// Compare without revealing, through timing, how much of a guess was right.
fn same(given: &[u8], expected: &[u8]) -> bool {
    let differences = given.iter().zip(expected).fold(0u8, |acc, (a, b)| acc | (a ^ b));
    std::hint::black_box(differences) == 0 && given.len() == expected.len()
}
