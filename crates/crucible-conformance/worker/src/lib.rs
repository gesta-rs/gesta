//! The conformance fixture model as a Worker, with the admin routes on, for
//! `crates/crucible-conformance/tests/http.rs`. Never deploy it anywhere public.

use crucible_cloudflare::{Client, Router};
use crucible_conformance::fixture;
use worker::{Context, Env, Request, Response, Result, event};

crucible_cloudflare::export_model!(class = ConformanceDomain, model = fixture::model);

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    match Client::new(&env, fixture::model) {
        Ok(client) => Router::new(&client).admin(true).serve(req).await,
        Err(error) => Response::error(error.to_string(), 500),
    }
}
