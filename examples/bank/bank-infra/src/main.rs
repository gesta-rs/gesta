//! The bank on Cloudflare: `bank-worker` (built with worker-build) with the model's Durable
//! Object class, served on workers.dev behind an access key; the ledger database (the Accounts
//! projection and recorded alerts, migrated from `bank-domain/migrations`); and the alerts queue,
//! which the same Worker consumes.
//!
//! ```text
//! cargo run -p bank-infra -- plan|deploy|destroy|outputs|unlock [--stage NAME] [--yes]
//! cargo run -p bank-infra -- dev [--port 8787] [-- --var CRUCIBLE_FAULT_DELIVER:0.3]
//! ```
//!
//! Deploying needs `CLOUDFLARE_API_TOKEN`, `CLOUDFLARE_ACCOUNT_ID` and `BANK_ACCESS_KEY` (a long
//! random string; clients send `Authorization: Bearer {key}`; state keeps only its hash). Building
//! uses worker-build's `--panic-unwind`, which needs a nightly toolchain with `rust-src`. State is
//! written to `.crucible/state/bank/{stage}/` under the current directory.
//!
//! `dev` runs the same stack under `wrangler dev` (config rendered to `.crucible/dev/{stage}/`):
//! no credentials, the access key only if `BANK_ACCESS_KEY` is set, and fast retries.

use std::process::ExitCode;

use bank_domain::{ALERTS, LEDGER, MIGRATIONS};
use crucible_iac::{Secret, Stack};
use crucible_iac_cloudflare::{ConsumerSettings, D1Database, DomainWorker, Queue, QueueConsumer};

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
    let ledger = stack.add("ledger", D1Database::default().migrations(MIGRATIONS));
    let alerts = stack.add("alerts", Queue::default());
    let mut worker = DomainWorker::build(model.manifest(), WORKER_CRATE)
        .d1(LEDGER, &ledger)
        .queue(ALERTS, &alerts)
        // The admin routes (event streams, dead letters) are behind the access key too.
        .var("CRUCIBLE_ADMIN", "1")
        .workers_dev(true);
    match Secret::env("BANK_ACCESS_KEY") {
        Ok(key) => worker = worker.secret("BANK_ACCESS_KEY", key),
        // Locally the bank may stay open.
        Err(_) if stack.is_dev() => {}
        Err(e) => stack.error(e.to_string()),
    }
    if stack.is_dev() {
        // Retry fast, so tests under injected faults converge in seconds.
        for (name, value) in [
            ("CRUCIBLE_CALL_TIMEOUT_MS", "5000"),
            ("CRUCIBLE_MAX_ATTEMPTS", "50"),
            ("CRUCIBLE_BASE_BACKOFF_MS", "20"),
            ("CRUCIBLE_MAX_BACKOFF_MS", "500"),
        ] {
            worker = worker.var(name, value);
        }
    }
    let api = worker.add(stack, "api");
    // Alerts are few: deliver each within a second rather than waiting to fill a batch.
    let settings = ConsumerSettings {
        batch_size: Some(10),
        max_wait_time_ms: Some(1_000),
        ..ConsumerSettings::default()
    };
    stack.add("alert-consumer", QueueConsumer::new(&alerts, &api).settings(settings));
    stack.output("url", api.output::<String>("url"));
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    crucible_iac_cloudflare::run("bank", bank).await
}
