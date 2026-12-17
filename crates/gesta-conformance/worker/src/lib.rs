//! The conformance fixture model as a Worker, with the admin routes on, for
//! `crates/gesta-conformance/tests/http.rs`. Never deploy it anywhere public.
//!
//! Besides the [`Router`]'s routes, `GET /id?kind=&name=&key=` answers `{"id": …}`: an object's
//! Durable Object id, so the suite can wake objects by id (`POST /_gesta/touch`). Every view
//! reads revealed with `?reveal=1`, which a real Worker allows only to callers it trusts. Every
//! aggregate but `Profile` can be watched, and the events of every view but `Profiles`, so the
//! suite sees each hook refuse one with `403`. Ledgers and profiles may be rewritten, and
//! profiles deleted: a ledger's delete is refused.

use gesta_cloudflare::{Client, Router};
use gesta_conformance::fixture::{
    self,
    profile::{Profile, Profiles},
};
use gesta_core::{Address, Aggregate, ObjectKind, View};
use worker::{Context, Env, Request, Response, Result, event};

gesta_cloudflare::export_model!(class = ConformanceDomain, model = fixture::model);

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let client = match Client::new(&env, fixture::model) {
        Ok(client) => client,
        Err(error) => return Response::error(error.to_string(), 500),
    };
    if req.path() == "/id" {
        return object_id(&client, &req);
    }
    let profile = <Profile as Aggregate>::NAME;
    let profiles = <Profiles as View>::NAME;
    let ledger = <fixture::Ledger as Aggregate>::NAME;
    Router::new(&client)
        .admin(true)
        .reveal_views(|_, _, _| true)
        .watch_aggregates(|_, aggregate, _| aggregate != profile)
        .watch_view_events(|_, view, _| view != profiles)
        // Every rewrite and delete of a ledger or a profile, but none of an id ending
        // `:refused`: the model answers what the hook lets through, `404` for a ledger's delete.
        .rewrites(|_, aggregate, id, _| {
            (aggregate == ledger || aggregate == profile) && !id.ends_with(":refused")
        })
        .serve(req)
        .await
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
