//! The bank on Cloudflare: `bank-worker` (built with worker-build) with the model's Durable
//! Object class, served on workers.dev behind an access key; the ledger database (the Accounts
//! projection and recorded alerts, migrated from `bank-domain/migrations`); the alerts queue,
//! which the same Worker consumes; and the history archive, an R2 bucket.
//!
//! The archive holds history, so it is protected: `destroy` refuses to delete it until
//! `unprotect archive` (and, on every stage but `prod`, then deletes its contents with it).
//!
//! ```text
//! cargo run -p bank-infra -- plan|deploy|destroy|outputs|unlock [--stage NAME] [--yes]
//! cargo run -p bank-infra -- unprotect archive [--stage NAME] [--yes]
//! cargo run -p bank-infra -- dev [--port 8787] [-- --var GESTA_FAULT_DELIVER:0.3]
//! cargo run -p bank-infra -- directory seed [--stage NAME]
//! cargo run -p bank-infra -- backfill start|status view/NAME [--stage NAME] [--wait]
//! ```
//!
//! Deploying needs `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`, and an access key that
//! clients send as `Authorization: Bearer {key}`. The key is `BANK_ACCESS_KEY`, from the
//! environment or a `.env` file in the current directory; state keeps only its hash. A sealed
//! stage without one makes its own on the first deploy and keeps it in its state:
//! `outputs --reveal` prints it. `BANK_SECRETS_STORE=1` binds the key from the account's Secrets
//! Store instead of as a Worker secret. Building uses worker-build's `--panic-unwind`, which needs
//! a nightly toolchain with `rust-src`. State is written to `.gesta/state/bank/{stage}/` under
//! the current directory.
//!
//! The vault's root key, which wraps every data key that seals personal data, is
//! `BANK_VAULT_ROOT` (32 bytes of base64url) from the same sources. A sealed stage without one
//! makes its own on the first deploy and keeps it in its state; an unsealed stage needs one.
//! Losing it loses every sealed value, so a stage keeps one root for life (rotation is deferred).
//!
//! `dev` runs the same stack under `wrangler dev` (config rendered to `.gesta/dev/{stage}/`):
//! no credentials, the access key only if `BANK_ACCESS_KEY` is set, a local vault root kept in
//! `.gesta/dev/{stage}/vault-root`, and fast retries.
//!
//! For testing history at scale on a deployment: `BANK_ARCHIVE_KEEP` and `BANK_SEGMENT_ROWS`
//! archive sooner than the defaults (the Worker's `GESTA_ARCHIVE_KEEP` and
//! `GESTA_SEGMENT_ROWS`), and `BANK_FEATURES=rev2` builds the Worker with `bank-domain`'s
//! revisions bumped, so it refolds every account and summary from its (archived) history.
//! `BANK_FEATURES=late-consumers` adds consumers that backfill fills from the accounts' history
//! (`bank_domain::late_consumers`); `backfill status` follows their runs.
//! `BANK_FEATURES=late-consumers,sealed-notes` seals deposits' notes and adds the `SealNotes`
//! rewrite, which `rewrite start SealNotes --wait` runs over every account the base build wrote.
//!
//! For testing watches: `BANK_WATCH_MAX_AGE_MS` closes sockets sooner than the hour of
//! `GESTA_WATCH_MAX_AGE_MS` (at least 1,000), and `BANK_WATCH_MAX_SOCKETS` lowers the cap of
//! `GESTA_WATCH_MAX_SOCKETS` (1,000 per object).

use std::process::ExitCode;

use bank_domain::{ACCESS_KEY, ALERTS, ARCHIVE, LEDGER, MIGRATIONS, VAULT_ROOT};
use gesta_iac::secrets::DotEnv;
use gesta_iac::{GeneratedSecret, Secret, Stack};
use gesta_iac_cloudflare::{
    BuildOptions, ConsumerSettings, D1Database, DomainWorker, Queue, QueueConsumer, R2Bucket,
    Runner, SecretsStore, StoreSecret,
};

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
    // ANCHOR: ledger-and-alerts
    let ledger = stack.add("ledger", D1Database::default().migrations(MIGRATIONS));
    let alerts = stack.add("alerts", Queue::default());
    // ANCHOR_END: ledger-and-alerts
    // ANCHOR: archive-bucket
    // Production history is never deleted with its bucket; other stages' may be, once unprotected.
    let disposable = stack.stage().stage() != "prod";
    let archive = stack.add("archive", R2Bucket::default().force_destroy(disposable));
    stack.protect(&archive);
    // ANCHOR_END: archive-bucket
    // ANCHOR: build-features
    // ANCHOR: worker
    let features = std::env::var("BANK_FEATURES").unwrap_or_default();
    let features = features.split(',').filter(|f| !f.is_empty()).map(str::to_owned).collect();
    let mut worker = DomainWorker::build(model.manifest(), WORKER_CRATE)
        .build_options(BuildOptions { features, ..BuildOptions::default() })
        // ANCHOR_END: build-features
        .d1(LEDGER, &ledger)
        .queue(ALERTS, &alerts)
        .r2(ARCHIVE, &archive)
        // The admin routes (event streams, dead letters) are behind the access key too.
        .var("GESTA_ADMIN", "1")
        .workers_dev(true);
    // ANCHOR_END: worker
    // ANCHOR: access-key
    if let Some(key) = access_key(stack) {
        worker = if std::env::var("BANK_SECRETS_STORE").is_ok_and(|v| v == "1") {
            let store = stack.add("secrets", SecretsStore::default());
            let secret = stack.add("access-key-secret", StoreSecret::new(&store, key));
            worker.store_secret(ACCESS_KEY, &secret)
        } else {
            worker.secret(ACCESS_KEY.name(), key)
        };
    }
    // ANCHOR_END: access-key
    // ANCHOR: vault-root
    if let Some(root) = vault_root(stack) {
        worker = worker.secret(VAULT_ROOT.name(), root);
    }
    // ANCHOR_END: vault-root
    // ANCHOR: archive-knobs
    for (knob, var) in
        [("BANK_ARCHIVE_KEEP", "GESTA_ARCHIVE_KEEP"), ("BANK_SEGMENT_ROWS", "GESTA_SEGMENT_ROWS")]
    {
        if let Ok(value) = std::env::var(knob) {
            worker = worker.var(var, value);
        }
    }
    // ANCHOR_END: archive-knobs
    // ANCHOR: watch-knobs
    for (knob, var) in [
        ("BANK_WATCH_MAX_AGE_MS", "GESTA_WATCH_MAX_AGE_MS"),
        ("BANK_WATCH_MAX_SOCKETS", "GESTA_WATCH_MAX_SOCKETS"),
    ] {
        if let Ok(value) = std::env::var(knob) {
            worker = worker.var(var, value);
        }
    }
    // ANCHOR_END: watch-knobs
    // ANCHOR: dev-vars
    if stack.is_dev() {
        // Retry fast, so tests under injected faults converge in seconds.
        for (name, value) in [
            ("GESTA_CALL_TIMEOUT_MS", "5000"),
            ("GESTA_MAX_ATTEMPTS", "50"),
            ("GESTA_BASE_BACKOFF_MS", "20"),
            ("GESTA_MAX_BACKOFF_MS", "500"),
        ] {
            worker = worker.var(name, value);
        }
    }
    // ANCHOR_END: dev-vars
    // ANCHOR: consumer
    let api = worker.add(stack, "api");
    // Alerts are few: deliver each within a second rather than waiting to fill a batch.
    let settings = ConsumerSettings {
        batch_size: Some(10),
        max_wait_time_ms: Some(1_000),
        ..ConsumerSettings::default()
    };
    stack.add("alert-consumer", QueueConsumer::new(&alerts, &api).settings(settings));
    stack.output("url", api.output::<String>("url"));
    // ANCHOR_END: consumer
}

// ANCHOR: access-key-source
/// `BANK_ACCESS_KEY` from the secret sources; else, on a sealed stage, a key of the stage's own,
/// published as the `access_key` output. Locally the bank may stay open.
fn access_key(stack: &mut Stack) -> Option<Secret> {
    match stack.secret("BANK_ACCESS_KEY") {
        Ok(key) => Some(key),
        Err(_) if stack.is_sealed() => {
            let key = stack.generated_secret("access-key", GeneratedSecret::bytes(32));
            stack.output_secret("access_key", &key);
            Some(key)
        }
        Err(_) if stack.is_dev() => None,
        Err(e) => {
            stack.error(e.to_string());
            None
        }
    }
}
// ANCHOR_END: access-key-source

// ANCHOR: vault-root-source
/// `BANK_VAULT_ROOT` from the secret sources; else, on a sealed stage, a root of the stage's own,
/// never published. `dev` makes a local root when none is bound.
fn vault_root(stack: &mut Stack) -> Option<Secret> {
    match stack.secret("BANK_VAULT_ROOT") {
        Ok(root) => Some(root),
        Err(_) if stack.is_sealed() => {
            Some(stack.generated_secret("vault-root", GeneratedSecret::bytes(32)))
        }
        Err(_) if stack.is_dev() => None,
        Err(e) => {
            stack.error(format!(
                "{e}: an unsealed stage needs a vault root, or seal it to make one"
            ));
            None
        }
    }
}
// ANCHOR_END: vault-root-source

// ANCHOR: main
#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    Runner::new("bank")
        .secrets(|_stage| vec![DotEnv::file(".env").optional().into()])
        // `directory seed` and `backfill` send it to the admin routes, which it guards.
        .admin_key("BANK_ACCESS_KEY")
        .run(bank)
        .await
}
// ANCHOR_END: main
