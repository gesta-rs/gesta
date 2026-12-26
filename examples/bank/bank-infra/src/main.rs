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
//! `BANK_TOKEN_KEY` signs consistency tokens. Use a separate secret per stage: 32 random bytes
//! in unpadded base64url. A sealed stage makes its own key when none is supplied. `dev` keeps
//! a local one in `.gesta/dev/{stage}/token-key`. During rotation, `BANK_TOKEN_OLDER` holds
//! other accepted keys, separated by commas. Neither key binding is an output.
//!
//! The vault's root key, which wraps every data key that seals personal data, is
//! `BANK_VAULT_ROOT` (32 bytes of base64url) from the same sources. A sealed stage without one
//! makes its own on the first deploy and keeps it in its state; an unsealed stage needs one.
//! Deploy with `--features vault-overlap` and `BANK_VAULT_OLDER` to bind both roots. Swap the
//! values, deploy again and run `vault rotate start`. After completion and draining old isolates,
//! deploy without the feature and set `BANK_VAULT_RETIRE=RUN:EPOCH:TARGET` from status.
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
//! `BANK_FEATURES=totals` adds `bank_domain::BankTotals`, the whole bank's totals at one key, split
//! into partitions and watched through relays.
//!
//! `BANK_COMPACT_AFTER=N` builds the Worker so that an account compacts itself once it holds `N`
//! events more than its last roll-up (`bank_domain::BringForward`). Without it, an account is
//! compacted when asked: `POST /_gesta/compact/Account/{id}`.
//!
//! For testing watches: `BANK_WATCH_MAX_AGE_MS` closes sockets sooner than the hour of
//! `GESTA_WATCH_MAX_AGE_MS` (at least 1,000), and `BANK_WATCH_MAX_SOCKETS` lowers the cap of
//! `GESTA_WATCH_MAX_SOCKETS` (1,000 per object).
//!
//! For measuring a run: `BANK_ROW_LOG=1` turns on `GESTA_ROW_LOG` in the bank and the recorder,
//! so each Durable Object call that writes rows logs a line (`wrangler tail` shows them). `dev`
//! turns it on without it.
//!
//! The stack also holds the recorder (`recorder/index.js`), a JavaScript Worker with one
//! Durable Object that keeps what `Feed` posts, behind the same access key. The bank's Worker
//! reaches it through `BANK_RECORDER_URL`. Under `dev` the bank is the Worker `dev` runs; run
//! the recorder beside it with `dev --worker recorder --port 8789` (`BANK_RECORDER_URL` says
//! where it listens, `http://127.0.0.1:8789` by default).
//!
//! `BANK_POSTGRES_URL` (a connection string, from any secret source) adds the `pg` Hyperdrive
//! config, binds it as `PG` and builds the Worker with `postgres`, which projects accounts to it
//! (`bank_domain::PgAccounts`). Under `dev`, `BANK_POSTGRES_LOCAL` does the same with a local
//! database.
//!
//! `BANK_HOSTNAME` (a hostname in a zone of the account, such as `bank.example.com`) adds the
//! `domain` custom domain, which serves the bank's Worker there beside workers.dev, and the
//! `domain_url` output. `dev` ignores it.

use std::process::ExitCode;

use bank_domain::{ACCESS_KEY, ALERTS, ARCHIVE, LEDGER, MIGRATIONS, VAULT_ROOT};
use gesta_deploy_cloudflare::{COMPATIBILITY_DATE, DomainWorker, Runner};
use gesta_iac::secrets::DotEnv;
use gesta_iac::{GeneratedSecret, Input, Secret, Stack};
use gesta_iac_cloudflare::{
    BuildOptions, ConsumerSettings, CustomDomain, D1Database, Hyperdrive, Module, Queue,
    QueueConsumer, R2Bucket, SecretsStore, StoreSecret, WorkerScript,
};

const WORKER_CRATE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../bank-worker");

/// Where `Feed` posts: see `recorder/index.js`.
const RECORDER_JS: &str = include_str!("../recorder/index.js");

/// Where the recorder listens under `dev --worker recorder --port 8789`.
const LOCAL_RECORDER: &str = "http://127.0.0.1:8789";

fn bank(stack: &mut Stack) {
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
    let key = access_key(stack);
    // ANCHOR: recorder
    // Feed's store, behind the bank's access key.
    let mut recorder = WorkerScript::new(Module::text("index.js", RECORDER_JS), COMPATIBILITY_DATE)
        .durable_object("RECORDER", "Recorder")
        .workers_dev(true);
    if let Some(key) = &key {
        recorder = recorder.secret("RECORDER_KEY", key.clone());
    }
    if let Ok(value) = std::env::var("BANK_ROW_LOG") {
        recorder = recorder.var("GESTA_ROW_LOG", value);
    }
    let recorder = stack.add("recorder", recorder);
    let recorder_url: Input<String> = match stack.is_dev() {
        true => std::env::var("BANK_RECORDER_URL").unwrap_or_else(|_| LOCAL_RECORDER.into()).into(),
        false => recorder.output::<String>("url"),
    };
    stack.output("recorder_url", recorder.output::<String>("url"));
    // ANCHOR_END: recorder
    // ANCHOR: postgres
    // A Postgres database to project accounts to: the Worker gets the `postgres` build.
    let postgres = match stack.is_dev() {
        true => stack.secret("BANK_POSTGRES_LOCAL").ok().map(|url| (url.clone(), Some(url))),
        false => stack.secret("BANK_POSTGRES_URL").ok().map(|url| (url, None)),
    };
    let pg = postgres.and_then(|(url, local)| match Hyperdrive::from_url(&url) {
        Ok(config) => Some(stack.add("pg", local.into_iter().fold(config, Hyperdrive::local))),
        Err(e) => {
            stack.error(format!("the bank's Postgres database: {e}"));
            None
        }
    });
    // ANCHOR_END: postgres
    // ANCHOR: build-features
    // ANCHOR: worker
    let features = std::env::var("BANK_FEATURES").unwrap_or_default();
    let mut features: Vec<String> =
        features.split(',').filter(|f| !f.is_empty()).map(str::to_owned).collect();
    if cfg!(feature = "vault-overlap") {
        features.push("vault-overlap".into());
    } else if features.iter().any(|f| f == "vault-overlap") {
        stack.error("use cargo run -p bank-infra --features vault-overlap, not BANK_FEATURES");
        return;
    }
    // The build reads it: a value it cannot parse would leave accounts uncompacted, silently.
    if let Ok(after) = std::env::var("BANK_COMPACT_AFTER")
        && !after.parse::<u64>().is_ok_and(|events| events > 0)
    {
        stack.error(format!("BANK_COMPACT_AFTER is {after}: give a number of events, at least 1"));
    }
    if pg.is_some() && !features.iter().any(|f| f == "postgres") {
        features.push("postgres".into());
    }
    let builder = bank_domain::builder_with_postgres(features.iter().any(|f| f == "postgres"));
    let model = match builder.build() {
        Ok(model) => model,
        Err(errors) => {
            for error in errors {
                stack.error(format!("bank model: {error}"));
            }
            return;
        }
    };
    let mut worker = DomainWorker::build(model.manifest(), WORKER_CRATE)
        .build_options(BuildOptions { features, ..BuildOptions::default() })
        // ANCHOR_END: build-features
        .d1(LEDGER, &ledger)
        .queue(ALERTS, &alerts)
        .r2(ARCHIVE, &archive)
        // The admin routes (event streams, dead letters) are behind the access key too.
        .var("GESTA_ADMIN", "1")
        .var("BANK_RECORDER_URL", recorder_url)
        .workers_dev(true);
    // ANCHOR_END: worker
    if let Some(pg) = &pg {
        worker = worker.hyperdrive(bank_domain::PG, pg);
    }
    if !stack.is_dev() {
        // Its posts to the recorder, another Worker on the same workers.dev subdomain, go out
        // through the public front door; without this they fail with 1042.
        worker = worker.compatibility_flag("global_fetch_strictly_public");
    }
    if let Some(key) = &key {
        worker = worker.secret("BANK_RECORDER_KEY", key.clone());
    }
    // ANCHOR: access-key
    if let Some(key) = key {
        worker = if std::env::var("BANK_SECRETS_STORE").is_ok_and(|v| v == "1") {
            let store = stack.add("secrets", SecretsStore::default());
            let secret = stack.add("access-key-secret", StoreSecret::new(&store, key));
            worker.store_secret(ACCESS_KEY, &secret)
        } else {
            worker.secret(ACCESS_KEY.name(), key)
        };
    }
    // ANCHOR_END: access-key
    // ANCHOR: token-keys
    match stack.secret("BANK_TOKEN_KEY") {
        Ok(key) => worker = worker.secret("GESTA_TOKEN_KEY", key),
        Err(gesta_iac::SecretError::NotFound { .. }) if stack.is_sealed() => {
            let key = stack.generated_secret("token-key", GeneratedSecret::bytes(32));
            worker = worker.secret("GESTA_TOKEN_KEY", key);
        }
        Err(gesta_iac::SecretError::NotFound { .. }) if stack.is_dev() => {}
        Err(error) => stack.error(error.to_string()),
    }
    match stack.secret("BANK_TOKEN_OLDER") {
        Ok(keys) => worker = worker.secret("GESTA_TOKEN_OLDER", keys),
        Err(gesta_iac::SecretError::NotFound { .. }) => {}
        Err(error) => stack.error(error.to_string()),
    }
    // ANCHOR_END: token-keys
    // ANCHOR: vault-root
    if let Some(root) = vault_root(stack) {
        worker = worker.secret(VAULT_ROOT.name(), root);
    }
    #[cfg(feature = "vault-overlap")]
    match stack.secret(bank_domain::VAULT_OLDER.name()) {
        Ok(older) => worker = worker.secret(bank_domain::VAULT_OLDER.name(), older),
        Err(e) => stack.error(e.to_string()),
    }
    if let Ok(pin) = std::env::var("BANK_VAULT_RETIRE") {
        let mut fields = pin.split(':');
        match (
            fields.next(),
            fields.next().and_then(|n| n.parse().ok()),
            fields.next(),
            fields.next(),
        ) {
            (Some(run), Some(epoch), Some(target), None) => {
                worker = worker.retire_roots(run, epoch, target);
            }
            _ => stack.error("BANK_VAULT_RETIRE must be RUN:EPOCH:TARGET"),
        }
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
    // ANCHOR: row-log
    // Measuring a run on the account: every object call that writes rows logs a line.
    if let Ok(value) = std::env::var("BANK_ROW_LOG") {
        worker = worker.var("GESTA_ROW_LOG", value);
    }
    // ANCHOR_END: row-log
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
    // ANCHOR: hostname
    // A hostname of the account's own, beside workers.dev.
    if let Ok(hostname) = std::env::var("BANK_HOSTNAME")
        && !stack.is_dev()
    {
        let domain = stack.add("domain", CustomDomain::new(hostname, &api));
        stack.output("domain_url", domain.output::<String>("url"));
    }
    // ANCHOR_END: hostname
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
        .backend(gesta_state_client::UrlStore)
        .backend(gesta_state_cloudflare::Opener::default())
        .secrets(|_stage| vec![DotEnv::file(".env").optional().into()])
        // `dev` and the admin commands address the bank, not its recorder, unless `--worker`.
        .worker("api")
        // `directory seed` and `backfill` send it to the admin routes, which it guards.
        .admin_key("BANK_ACCESS_KEY")
        .run(bank)
        .await
}
// ANCHOR_END: main
