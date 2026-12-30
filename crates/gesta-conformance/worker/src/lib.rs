//! The conformance fixture model as a Worker, with the admin routes on, for
//! `crates/gesta-conformance/tests/http.rs`. Never deploy it anywhere public.
//!
//! Besides the [`Router`]'s routes, `GET /id?kind=&name=&key=` answers `{"id": …}`: an object's
//! Durable Object id, so the suite can wake objects by id (`POST /_gesta/touch`). Every view
//! reads revealed with `?reveal=1`, which a real Worker allows only to callers it trusts. Every
//! aggregate but `Profile` can be watched, and the events of every view but `Profiles`, so the
//! suite sees each hook refuse one with `403`. Ledgers, profiles and tills may be rewritten, and
//! profiles and tills deleted: a ledger's delete is refused.
//!
//! The `Recorded` handler projection posts through the built-in `HttpHandler` to the `Recorder`
//! Durable Object (one object, every stream), never over the network. `GET /recorder/held?stream=`
//! answers the seqs it holds of a stream, in the order each first arrived, and
//! `POST /recorder/refuse?key=&refused=true|false` makes it refuse (`422`) every call holding an
//! entry, or take it again. `POST /recorder/down?stream=&down=true|false` makes it answer
//! `503` for one stream, or take that stream's entries again.
//!
//! Built with `postgres` (`wrangler.postgres.toml`), the fixture also projects ledgers to
//! Postgres through the Hyperdrive binding `PG`, and `GET /pg/balances?ledger=` answers the
//! ledger's row (`null` before it has one).

mod recorder;

use gesta_cloudflare::{Client, Router};
use gesta_conformance::fixture::{
    self,
    profile::{Profile, Profiles},
};
use gesta_core::{Address, Aggregate, ObjectKind, View};
use worker::{Context, Env, Request, Response, Result, event};

gesta_cloudflare::export_model!(
    class = ConformanceDomain,
    model = fixture::model,
    handlers = recorder::handlers,
);

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let client = match Client::new(&env, fixture::model) {
        Ok(client) => client,
        Err(error) => return Response::error(error.to_string(), 500),
    };
    #[cfg(feature = "local-observe")]
    if req.path() == "/_test/observations" && req.method() == worker::Method::Post {
        return observations(&client).await;
    }
    if req.path() == "/id" {
        return object_id(&client, &req);
    }
    if req.path().starts_with("/recorder/") {
        return recorder::forward(&env, req).await;
    }
    #[cfg(feature = "postgres")]
    if req.path() == "/pg/balances" {
        return balances(&env, &req).await;
    }
    let profile = <Profile as Aggregate>::NAME;
    let profiles = <Profiles as View>::NAME;
    let ledger = <fixture::Ledger as Aggregate>::NAME;
    let till = <fixture::till::Till as Aggregate>::NAME;
    Router::new(&client)
        .admin(true)
        .reveal_views(|_, _, _| true)
        .watch_aggregates(|_, aggregate, _| aggregate != profile)
        .watch_view_events(|_, view, _| view != profiles)
        // Every rewrite and delete of a ledger, a profile or a till, but none of an id ending
        // `:refused`: the model answers what the hook lets through, `404` for a ledger's delete.
        .rewrites(|_, aggregate, id, _| {
            [ledger, profile, till].contains(&aggregate) && !id.ends_with(":refused")
        })
        // Every projection read but one naming a ledger whose id ends `:hidden` (`403`).
        .projection_reads(|_, _, streams| streams.iter().all(|s| !s.id.ends_with(":hidden")))
        .serve(req)
        .await
}

/// Run in an otherwise idle local isolate, where the front and objects share the wasm instance.
/// Return only checks, never the diagnostic buffer.
#[cfg(feature = "local-observe")]
async fn observations(client: &Client) -> Result<Response> {
    use gesta_cloudflare::{DomainExt, Sent, take_local_observations};
    use gesta_host::observe::{EntryClass, Fact, Operation, Outcome};

    let id = format!("probe-{}", worker::Date::now().as_millis());
    let credit = fixture::Credit { amount: 1, mirror: false, of: None };
    take_local_observations();
    let first = client.send::<fixture::Ledger, _>(&id, &credit, "one").await;
    let second = client.send::<fixture::Ledger, _>(&id, &credit, "one").await;
    let caught_up = if let Ok(Sent::Accepted { receipt, .. }) = &first
        && let Ok(token) = gesta_host::Token::decode(&receipt.token)
    {
        client.handled::<fixture::Recorded>(&token).await.is_ok_and(|answer| answer.caught_up)
    } else {
        false
    };
    let (facts, lost) = take_local_observations();
    let mut commands = facts.iter().filter_map(|fact| match fact {
        Fact::Operation { operation: Operation::Command, outcome, .. } => Some(*outcome),
        _ => None,
    });
    let events: u64 = facts
        .iter()
        .filter_map(|fact| match fact {
            Fact::Commit { events, .. } => Some(*events),
            _ => None,
        })
        .sum();
    Response::from_json(&serde_json::json!({
        "accepted": matches!(first, Ok(Sent::Accepted { receipt, .. }) if !receipt.duplicate),
        "duplicate": matches!(second, Ok(Sent::Accepted { receipt, .. }) if receipt.duplicate),
        "one_append": events == 1,
        "caught_up": caught_up && facts.iter().any(|fact| matches!(fact, Fact::Operation {
            operation: Operation::Projected, outcome: Outcome::CaughtUp, ..
        })),
        "sent_batch": facts.iter().any(|fact| matches!(fact, Fact::Send {
            lane, entries: 1, outcome: Outcome::Succeeded, ..
        } if lane.projection.is_some_and(|name| name.name() == "Recorded"))),
        "acknowledged": facts.iter().any(|fact| matches!(fact, Fact::Entries {
            class: EntryClass::Delivered, count: 1..,
        })),
        "completed_lap": facts.iter().any(|fact| matches!(fact, Fact::Drain {
            outcome: Outcome::Succeeded, ..
        })),
        "two_commands": commands.next() == Some(Outcome::Accepted)
            && commands.next() == Some(Outcome::Duplicate) && commands.next().is_none(),
        "wrote_rows": facts.iter().any(|fact| matches!(fact, Fact::WorkerRows { rows, .. } if *rows > 0)),
        "complete": lost == 0,
    }))
}

/// `GET /pg/balances?ledger=`: the ledger's row of [`fixture::Balances`] in Postgres, or `null`.
#[cfg(feature = "postgres")]
async fn balances(env: &Env, req: &Request) -> Result<Response> {
    let url = req.url()?;
    let Some(ledger) = url.query_pairs().find(|(k, _)| k == "ledger").map(|(_, v)| v.into_owned())
    else {
        return Response::error("ledger is required", 400);
    };
    let sql = format!(
        "SELECT credited, debited, entries FROM {} WHERE ledger = $1",
        fixture::BALANCES_TABLE
    );
    let statement = gesta_core::Statement::new(&sql, [ledger.into()]);
    match gesta_cloudflare::postgres_query(env, fixture::PG.name(), &statement).await {
        Ok(rows) => Response::from_json(&rows.into_iter().next()),
        // Before the first delivery made the table, the ledger has no row.
        Err(error) if error.contains("42P01") => Response::from_json(&serde_json::Value::Null),
        Err(error) => Response::error(error, 500),
    }
}

fn object_id(client: &Client, req: &Request) -> Result<Response> {
    let url = req.url()?;
    let query =
        |name: &str| url.query_pairs().find(|(k, _)| k == name).map(|(_, v)| v.into_owned());
    let (Some(kind), Some(name), Some(key)) = (query("kind"), query("name"), query("key")) else {
        return Response::error("kind, name and key are required", 400);
    };
    let Some(kind) = ObjectKind::from_tag(&kind) else {
        return Response::error(format!("no object kind {kind}"), 400);
    };
    match client.id_of(&Address::new(kind, name, key)) {
        Ok(id) => Response::from_json(&serde_json::json!({ "id": id })),
        Err(error) => Response::error(error.to_string(), error.status()),
    }
}
