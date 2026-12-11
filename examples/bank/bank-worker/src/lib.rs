//! The bank on Cloudflare: [`bank_domain`]'s objects in one Durable Object class, behind
//! Crucible's generic HTTP routes (`POST /cmd/Account/{id}/{Open|Deposit|Withdraw}` with an
//! `Idempotency-Key`, `GET /view/AccountSummary/{id}`).
//!
//! A real app would authenticate requests and pass the actor to [`Router::context`]; this one is
//! open, so run it locally only (M4 adds deployment).

use crucible_cloudflare::{Client, Router};
use worker::{Context, Env, Request, Response, Result, event};

crucible_cloudflare::export_model!(class = BankDomain, model = bank_domain::definition);

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let client = match Client::new(&env, bank_domain::definition) {
        Ok(client) => client,
        Err(error) => return Response::error(error.to_string(), 500),
    };
    // Admin routes (every object's state, dead letters) only when the deployment opts in.
    let admin = env.var("CRUCIBLE_ADMIN").is_ok_and(|v| v.to_string() == "1");
    Router::new(&client).admin(admin).serve(req).await
}
