//! The bank on Cloudflare: [`bank_domain`]'s objects in one Durable Object class, behind
//! Crucible's generic HTTP routes (`POST /cmd/Account/{id}/{command}` with an `Idempotency-Key`,
//! for `Open`, `Deposit`, `Withdraw` and `Transfer`, and
//! `GET /view/AccountSummary/{id}[?after=<token>]`), plus routes reading the ledger database:
//! - `GET /accounts[?id={id}]`: the [`bank_domain::Accounts`] projection, the last 100 accounts
//!   by id, or one;
//! - `GET /alerts`: what this Worker's queue consumer recorded;
//! - `GET /movements?account={id}`: one account's rows of the [`bank_domain::Movements`]
//!   projection, which the `late-consumers` build keeps.
//!
//! Deployed (see `bank-infra`), every request must carry `Authorization: Bearer {key}`, where the
//! key is what the deployment binds as [`ACCESS_KEY`] (a Worker secret, or a Secrets Store
//! secret). Under `wrangler dev` without a key the bank is open. A real app would authenticate
//! users and pass the actor to [`Router::context`].

use bank_domain::{ACCESS_KEY, Alert, LEDGER, record_alert};
use crucible_cloudflare::{Bindings, Client, ModelFn, Router, SecretError, consume, query, secret};
use crucible_core::{Queued, Statement};
use worker::{Context, Env, MessageBatch, Method, Request, Response, Result, event};

/// The model this build deploys. The `late-consumers` feature adds consumers to a bank whose
/// accounts already have history ([`bank_domain::late_consumers`]), which backfill fills.
#[cfg(not(feature = "late-consumers"))]
const MODEL: ModelFn = bank_domain::definition;
#[cfg(feature = "late-consumers")]
const MODEL: ModelFn = bank_domain::definition_with_late_consumers;

// ANCHOR: export-model
crucible_cloudflare::export_model!(class = BankDomain, model = MODEL);
// ANCHOR_END: export-model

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
    if req.method() == Method::Get {
        let listing = match req.path().as_str() {
            "/accounts" => Some(
                "SELECT id, owner, balance, transactions FROM accounts ORDER BY id DESC LIMIT 100",
            ),
            "/alerts" => Some("SELECT id, account, amount FROM alerts ORDER BY id DESC LIMIT 100"),
            _ => None,
        };
        let url = req.url()?;
        let param = |wanted: &str| {
            let found = url.query_pairs().find(|(name, _)| name == wanted);
            found.map(|(_, value)| value.into_owned())
        };
        let statement = match (listing, req.path().as_str()) {
            (Some(_), "/accounts") if param("id").is_some() => Some(Statement::new(
                "SELECT id, owner, balance, transactions FROM accounts WHERE id = ?1",
                [param("id").unwrap_or_default().into()],
            )),
            (Some(sql), _) => Some(Statement::new(sql, [])),
            (None, "/movements") => Some(Statement::new(
                "SELECT account, seq, kind, amount, counterparty FROM movements
                 WHERE account = ?1 ORDER BY seq",
                [param("account").unwrap_or_default().into()],
            )),
            (None, _) => None,
        };
        if let Some(statement) = statement {
            return match query(&env.d1_of(LEDGER)?, &statement).await {
                Ok(rows) => Response::from_json(&rows),
                Err(error) => Response::error(error, 500),
            };
        }
    }
    // ANCHOR: router
    let client = match Client::new(&env, MODEL) {
        Ok(client) => client,
        Err(error) => return Response::error(error.to_string(), 500),
    };
    // Admin routes (every object's state, dead letters) only when the deployment opts in.
    let admin = env.var("CRUCIBLE_ADMIN").is_ok_and(|v| v.to_string() == "1");
    Router::new(&client).admin(admin).serve(req).await
    // ANCHOR_END: router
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
