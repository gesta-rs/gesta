//! # crucible-cloudflare
//!
//! Runs a Crucible model on Cloudflare. One Durable Object class per model hosts every object (an
//! aggregate instance, a view key or a policy key; see [`crucible_core::Address`]), each with its
//! own SQLite database, running `crucible-host`'s object protocol inside `transactionSync`. A
//! Worker reaches objects through [`Client`] (and optionally serves [`Router`]'s HTTP routes);
//! objects reach each other the same way when their alarms drain outboxes.
//!
//! ```ignore
//! use worker::*;
//!
//! crucible_cloudflare::export_model!(class = BankDomain, model = bank_domain::definition);
//!
//! #[event(fetch)]
//! async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
//!     let client = crucible_cloudflare::Client::new(&env, bank_domain::definition)
//!         .map_err(|e| Error::RustError(e.to_string()))?;
//!     crucible_cloudflare::Router::new(&client).serve(req).await
//! }
//! ```
//!
//! `model` is a [`ModelFn`]: a function returning the model or its definition errors. The Worker
//! crate must depend on `worker` directly (`#[durable_object]` emits `::worker` paths). Its
//! deployment binds the class named by [`crucible_core::Model::class_name`] under
//! [`crucible_core::Model::binding`] as a SQLite-backed Durable Object class; `crucible-iac-cloudflare`'s
//! `DomainWorker` does this from the model's manifest, for deploys and for `dev`.
//!
//! ## Panics: build with `worker-build --release --panic-unwind`
//!
//! With `--panic-unwind` (nightly + `rust-src`, which worker-build installs if missing), the host
//! catches a panic in `decide`, `evolve` or `react`, rolls the transaction back and answers 500
//! (`HostError::Panicked`, not retryable, so a poison delivery is dead-lettered). Validated under
//! `wrangler dev`: 500 in ~20 ms, the next command succeeds.
//!
//! With the default `panic = "abort"`, a panic is a wasm trap: the transaction still rolls back,
//! but the request never answers, every other in-flight request and drain in that wasm instance is
//! lost, and the shim re-creates the instance on the next request. When the Worker front shares
//! the instance (always under `wrangler dev`), its call timeouts die with it, so clients hang.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod archive;
mod client;
mod config;
mod d1;
mod host;
mod models;
mod protocol;
mod queues;
mod router;
mod secrets;
mod sql;
mod tx;
mod vault;
mod waiters;

pub use client::{Client, ClientError};
pub use config::{Config, Faults};
pub use crucible_host::{Domain, DomainExt, RevealError, Revealed, SagaState, Sent, Versioned};
pub use d1::{Bindings, error_text, query};
pub use host::Host;
pub use models::{ModelFn, load_model};
pub use protocol::{CallError, ErrorBody, MAX_TOUCH_IDS};
pub use queues::consume;
pub use router::{AFTER, CORRELATION_ID, IDEMPOTENCY_KEY, Router};
pub use secrets::{SecretError, secret};
pub use sql::DoSql;

/// Exports `class` as the Durable Object class hosting `model`'s objects.
///
/// `model` is a `fn() -> Result<Model, Vec<DefinitionError>>`; `class` must equal the model's
/// [`crucible_core::Model::class_name`] (by default `{Model}Domain`).
#[macro_export]
macro_rules! export_model {
    (class = $class:ident, model = $model:path $(,)?) => {
        // An anonymous scope, so the `wasm_bindgen` paths `#[durable_object]` emits resolve
        // without the user crate importing anything. Nothing here is named from Rust: the class is
        // reached through its wasm-bindgen export.
        const _: () = {
            use ::worker::wasm_bindgen;

            #[::worker::durable_object]
            pub struct $class {
                host: $crate::Host,
            }

            impl ::worker::DurableObject for $class {
                fn new(state: ::worker::State, env: ::worker::Env) -> Self {
                    Self { host: $crate::Host::new(state, env, $model) }
                }

                async fn fetch(
                    &self,
                    req: ::worker::Request,
                ) -> ::worker::Result<::worker::Response> {
                    self.host.fetch(req).await
                }

                async fn alarm(&self) -> ::worker::Result<::worker::Response> {
                    self.host.alarm().await
                }
            }
        };
    };
}
