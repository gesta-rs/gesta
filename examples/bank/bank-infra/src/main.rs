//! The bank on Cloudflare: `bank-worker` (built with worker-build) with the model's Durable
//! Object class, served on workers.dev behind an access key.
//!
//! ```text
//! cargo run -p bank-infra -- plan|deploy|destroy|outputs|unlock [--stage NAME] [--yes]
//! ```
//!
//! Needs `CLOUDFLARE_API_TOKEN`, `CLOUDFLARE_ACCOUNT_ID` and `BANK_ACCESS_KEY` (a long random
//! string; clients send `Authorization: Bearer {key}`; state keeps only its hash). Building uses
//! worker-build's `--panic-unwind`, which needs a nightly toolchain with `rust-src`. State is
//! written to `.crucible/state/bank/{stage}/` under the current directory.

use std::process::ExitCode;

use crucible_iac::{Secret, Stack};
use crucible_iac_cloudflare::{Api, DomainWorker, providers};

const WORKER_CRATE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../bank-worker");

fn bank(stack: &mut Stack) {
    let model = match bank_domain::definition() {
        Ok(model) => model,
        Err(errors) => {
            for error in errors {
                stack.error(format!("bank model: {error}"));
            }
            return;
        }
    };
    let mut worker = DomainWorker::build(model.manifest(), WORKER_CRATE)
        // The admin routes (event streams, dead letters) are behind the access key too.
        .var("CRUCIBLE_ADMIN", "1")
        .workers_dev(true);
    match Secret::env("BANK_ACCESS_KEY") {
        Ok(key) => worker = worker.secret("BANK_ACCESS_KEY", key),
        Err(e) => stack.error(e.to_string()),
    }
    let api = worker.add(stack, "api");
    stack.output("url", api.output::<String>("url"));
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    crucible_iac::run("bank", providers(&Api::from_env()), bank).await
}
