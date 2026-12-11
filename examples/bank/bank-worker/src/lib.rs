//! The bank on Cloudflare: [`bank_domain`]'s objects in one Durable Object class, behind
//! Crucible's generic HTTP routes (`POST /cmd/Account/{id}/{Open|Deposit|Withdraw}` with an
//! `Idempotency-Key`, `GET /view/AccountSummary/{id}`).
//!
//! Deployed (see `bank-infra`), every request must carry `Authorization: Bearer {BANK_ACCESS_KEY}`,
//! the secret the deployment binds. Under `wrangler dev` no key is bound and the bank is open. A
//! real app would authenticate users and pass the actor to [`Router::context`].

use crucible_cloudflare::{Client, Router};
use worker::{Context, Env, Request, Response, Result, event};

crucible_cloudflare::export_model!(class = BankDomain, model = bank_domain::definition);

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    if let Ok(key) = env.secret("BANK_ACCESS_KEY") {
        let expected = format!("Bearer {key}");
        let given = req.headers().get("authorization")?.unwrap_or_default();
        if !same(given.as_bytes(), expected.as_bytes()) {
            return Response::error("unauthorized", 401);
        }
    }
    let client = match Client::new(&env, bank_domain::definition) {
        Ok(client) => client,
        Err(error) => return Response::error(error.to_string(), 500),
    };
    // Admin routes (every object's state, dead letters) only when the deployment opts in.
    let admin = env.var("CRUCIBLE_ADMIN").is_ok_and(|v| v.to_string() == "1");
    Router::new(&client).admin(admin).serve(req).await
}

/// Compare without revealing, through timing, how much of a guess was right.
fn same(given: &[u8], expected: &[u8]) -> bool {
    let differences = given.iter().zip(expected).fold(0u8, |acc, (a, b)| acc | (a ^ b));
    std::hint::black_box(differences) == 0 && given.len() == expected.len()
}
