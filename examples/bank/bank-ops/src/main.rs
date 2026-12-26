//! The bank's operations stack: one JavaScript Worker, `ops`, that checks the bank. It gets the
//! bank's url and access key from the bank's stage through stack references, so nothing is
//! copied between the two programs: a new bank url or key reaches ops at its next deploy.
//!
//! ```text
//! cargo run -p bank-ops -- plan|deploy|destroy|outputs [--stage NAME] [--yes]
//! OPS_URL=<url> cargo test -p bank-e2e --test ops -- --ignored
//! ```
//!
//! The bank's stage is `BANK_STAGE`, else the same name as ops' stage. Both stages must be in one
//! state store (`GESTA_STATE`), and ops' state key must open the bank's stage: the bank's
//! access key is a secret output, sealed under its data key. Deploying needs
//! `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`.
//!
//! `GET /check` on ops calls the bank's `/accounts` twice, with the key and without, and answers
//! `{"with_key": 200, "without_key": 401}` when the bank is up and the key is the bank's.

use std::process::ExitCode;

use gesta_iac::secrets::DotEnv;
use gesta_iac::{Secret, Stack};
use gesta_iac_cloudflare::{COMPATIBILITY_DATE, Module, Runner, WorkerScript};

/// The ops Worker: two fetches to the bank, and the statuses they got.
const OPS_JS: &str = r#"
export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname !== "/check") {
      return new Response("not found", { status: 404 });
    }
    const accounts = new URL("/accounts", env.BANK_URL);
    const authorization = `Bearer ${env.BANK_ACCESS_KEY}`;
    const withKey = await fetch(accounts, { headers: { authorization } });
    const withoutKey = await fetch(accounts);
    return Response.json({ with_key: withKey.status, without_key: withoutKey.status });
  },
};
"#;

// ANCHOR: ops
fn ops(stack: &mut Stack) {
    let stage = std::env::var("BANK_STAGE").unwrap_or_else(|_| stack.stage().stage().to_owned());
    let bank = stack.reference("bank", &stage);
    let worker = WorkerScript::new(Module::text("index.js", OPS_JS), COMPATIBILITY_DATE)
        .var("BANK_URL", bank.output::<String>("url"))
        .secret("BANK_ACCESS_KEY", bank.output::<Secret>("access_key"))
        // Its fetches to the bank, another Worker on the same workers.dev subdomain, go out
        // through the public front door; without this they fail with 1042.
        .compatibility_flag("global_fetch_strictly_public")
        .workers_dev(true);
    let ops = stack.add("ops", worker);
    stack.output("url", ops.output::<String>("url"));
}
// ANCHOR_END: ops

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    Runner::new("bank-ops")
        .backend(gesta_state_client::UrlStore)
        .backend(gesta_state_cloudflare::Opener::default())
        .secrets(|_stage| vec![DotEnv::file(".env").optional().into()])
        .run(ops)
        .await
}
