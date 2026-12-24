//! # gesta-iac-cloudflare
//!
//! Cloudflare resources for [`gesta_iac`], over the REST API (no wrangler):
//!
//! - [`WorkerScript`]: a Worker's modules, bindings (D1, queues, R2, vars, secrets, store
//!   secrets), Durable Object classes (declared on every upload) and workers.dev route.
//!   [`DomainWorker`] declares a Gesta model's Worker from its manifest, building it with
//!   worker-build.
//! - [`D1Database`] (with migrations), [`Queue`], [`QueueConsumer`] and [`R2Bucket`].
//! - [`Hyperdrive`]: a config in front of a Postgres database, for projections on a
//!   `Binding<Postgres>`.
//! - [`KvNamespace`]: a Workers KV namespace, bound with [`WorkerScript::kv`].
//! - [`Route`] and [`CustomDomain`]: a pattern or a hostname of one of the account's zones,
//!   served by a Worker.
//! - [`SecretsStore`] (the account's one store, adopted or created) and [`StoreSecret`] (a value in
//!   it, bound into Workers with [`WorkerScript::store_secret`]).
//!
//! An infra program hands its stack to [`run`], which registers every provider ([`providers`])
//! over an [`Api`] configured from `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID` (only
//! commands that call the API need them), and adds `dev` to `gesta_iac`'s commands:
//!
//! ```ignore
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> std::process::ExitCode {
//!     gesta_iac_cloudflare::run("bank", |stack| { /* stack.add(...) */ }).await
//! }
//! ```
//!
//! Every provider observes before it acts: it finds what an earlier, interrupted attempt made
//! (by recorded id, else by the derived name) instead of making another, so a deploy can be
//! retried after any crash. Requests that are throttled, fail on the server or get no answer
//! are retried with backoff.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod admin;
mod api;
mod bundle;
mod classes;
mod custom_domain;
mod d1;
mod dev;
mod domain;
mod hyperdrive;
mod kv;
mod names;
mod queue;
mod r2;
mod remote;
mod route;
mod rows;
mod secrets_store;
mod state;
mod usage;
mod vault;
mod worker;
mod zones;

pub use api::{
    API_BASE, Api, ApiError, Base, Body, Http, Message, Method, Part, Request, Response, Retry,
    Transport,
};
pub use bundle::{BuildOptions, Bundle, WORKER_BUILD_VERSION, exports_of};
pub use classes::{ALIAS_MODULE, ClassChange, ClassRecord, Peer};
pub use custom_domain::{CustomDomain, CustomDomainAttrs, CustomDomains};
pub use d1::{D1Database, D1DatabaseAttrs, D1Databases, MAX_DATABASE_NAME, MigrationFile};
pub use dev::{
    DEV_DIR, DevConfig, Runner, WRANGLER, dev_dir, local_connection_env, render as render_dev, run,
    write as write_dev,
};
pub use domain::{COMPATIBILITY_DATE, DomainWorker};
pub use hyperdrive::{
    Caching, DEFAULT_MAX_AGE, DEFAULT_STALE_WHILE_REVALIDATE, Hyperdrive, HyperdriveAttrs,
    HyperdriveConfigs, MAX_CONFIG_NAME, Origin, OriginAttrs,
};
pub use kv::{KvNamespace, KvNamespaceAttrs, KvNamespaces, MAX_DERIVED_TITLE, MAX_NAMESPACE_TITLE};
pub use names::{AnyQueue, BindingName};
pub use queue::{
    ConsumerSettings, MAX_QUEUE_NAME, Queue, QueueAttrs, QueueConsumer, QueueConsumerAttrs,
    QueueConsumers, QueueSettings, Queues,
};
pub use r2::{MAX_BUCKET_NAME, R2Bucket, R2BucketAttrs, R2Buckets};
pub use remote::{
    DEFAULT_HISTORY_DAYS, Opener, STATE_SCRIPT, STATE_TOKEN, StateWorkerBuild, build_state_worker,
    deploy_state_worker, destroy_refusal, probe, stage_summaries, state_script_name, state_url,
    state_worker,
};
pub use route::{Route, RouteAttrs, Routes};
pub use rows::{Counts, ROWS_FILE, Tally};
pub use secrets_store::{
    MAX_STORE_SECRET_BYTES, MAX_STORE_SECRET_NAME, SecretsStore, SecretsStoreAttrs, SecretsStores,
    StoreSecret, StoreSecretAttrs, StoreSecrets,
};
pub use state::{Connect, DEFAULT_TTL, DurableStateStore, HttpTransport, StateTransport};
pub use usage::{
    FREE_D1_ROWS_READ, FREE_D1_ROWS_WRITTEN, FREE_DURABLE_OBJECT_ROWS_READ,
    FREE_DURABLE_OBJECT_ROWS_WRITTEN, FREE_HYPERDRIVE_QUERIES, Figures, Usage, read_usage,
    today_utc,
};
pub use vault::Retirement;
pub use worker::{
    Binding, MAX_SCRIPT_NAME, Module, Source, WorkerScript, WorkerScriptAttrs, WorkerScripts,
    content_type,
};
pub use zones::Zone;

use gesta_iac::Providers;

/// Every Cloudflare provider, over `api`.
pub fn providers(api: &Api) -> Providers {
    Providers::new()
        .with::<WorkerScript>(WorkerScripts { api: api.clone() })
        .with::<D1Database>(D1Databases { api: api.clone() })
        .with::<Queue>(Queues { api: api.clone() })
        .with::<QueueConsumer>(QueueConsumers { api: api.clone() })
        .with::<R2Bucket>(R2Buckets { api: api.clone() })
        .with::<Hyperdrive>(HyperdriveConfigs { api: api.clone() })
        .with::<KvNamespace>(KvNamespaces { api: api.clone() })
        .with::<Route>(Routes { api: api.clone() })
        .with::<CustomDomain>(CustomDomains { api: api.clone() })
        .with::<SecretsStore>(SecretsStores { api: api.clone() })
        .with::<StoreSecret>(StoreSecrets { api: api.clone() })
}
