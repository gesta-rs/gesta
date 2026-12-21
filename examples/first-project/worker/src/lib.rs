// ANCHOR: worker
use first_domain::{ACCESS_KEY, definition};
use gesta_cloudflare::{Client, Router};
use subtle::ConstantTimeEq;
use worker::{Context, Env, Error, Request, Response, Result, event};

gesta_cloudflare::export_model!(class = BookingDomain, model = definition);

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let key = env.secret(ACCESS_KEY)?.to_string();
    let header = req.headers().get("authorization")?.unwrap_or_default();
    let token = header.strip_prefix("Bearer ").unwrap_or_default();
    if key.is_empty() || !bool::from(token.as_bytes().ct_eq(key.as_bytes())) {
        return Response::error("unauthorized", 401);
    }

    let client = Client::new(&env, definition).map_err(|e| Error::RustError(e.to_string()))?;
    Router::new(&client).serve(req).await
}
// ANCHOR_END: worker
