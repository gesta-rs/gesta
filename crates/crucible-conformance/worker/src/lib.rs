//! The conformance fixture model as a Worker, with the admin routes on, for
//! `crates/crucible-conformance/tests/http.rs`. Never deploy it anywhere public.
//!
//! Besides the [`Router`]'s routes, `GET /id?kind=&name=&key=` answers `{"id": …}`: an object's
//! Durable Object id, so the suite can wake objects by id (`POST /_crucible/touch`). Every view
//! reads revealed with `?reveal=1`, which a real Worker allows only to callers it trusts.

use crucible_cloudflare::{Client, Router};
use crucible_conformance::fixture;
use crucible_core::{Address, ObjectKind};
use worker::{Context, Env, Request, Response, Result, event};

crucible_cloudflare::export_model!(class = ConformanceDomain, model = fixture::model);

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let client = match Client::new(&env, fixture::model) {
        Ok(client) => client,
        Err(error) => return Response::error(error.to_string(), 500),
    };
    if req.path() == "/id" {
        return object_id(&client, &req);
    }
    Router::new(&client).admin(true).reveal_views(|_, _, _| true).serve(req).await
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
