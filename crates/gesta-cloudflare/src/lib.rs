//! # gesta-cloudflare
//!
//! Runs a Gesta model on Cloudflare. One Durable Object class per model hosts every object (an
//! aggregate instance, a view key or a policy key; see [`gesta_core::Address`]), each with its
//! own SQLite database, running `gesta-host`'s object protocol inside `transactionSync`. A
//! Worker reaches objects through [`Client`] (and optionally serves [`Router`]'s HTTP routes);
//! objects reach each other the same way when their alarms drain outboxes.
//!
//! ```ignore
//! use worker::*;
//!
//! gesta_cloudflare::export_model!(class = BankDomain, model = bank_domain::definition);
//!
//! #[event(fetch)]
//! async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
//!     let client = gesta_cloudflare::Client::new(&env, bank_domain::definition)
//!         .map_err(|e| Error::RustError(e.to_string()))?;
//!     gesta_cloudflare::Router::new(&client).serve(req).await
//! }
//! ```
//!
//! `model` is a [`ModelFn`]: a function returning the model or its definition errors. The Worker
//! crate must depend on `worker` directly (`#[durable_object]` emits `::worker` paths). Its
//! deployment binds the class named by [`gesta_core::Model::class_name`] under
//! [`gesta_core::Model::binding`] as a SQLite-backed Durable Object class; `gesta-iac-cloudflare`'s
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
mod console;
mod d1;
mod fetch;
mod host;
mod models;
#[cfg(feature = "local-observe")]
mod observe;
#[cfg(feature = "local-observe")]
#[doc(hidden)]
pub use observe::take_local_observations;
#[cfg(feature = "postgres")]
mod postgres;
mod protocol;
mod queues;
mod router;
mod rows;
mod secrets;
mod sql;
mod tx;
mod vault;
mod waiters;

pub use client::{Client, ClientError};
pub use config::{Config, Faults};
pub use d1::{Bindings, error_text, query};
pub use fetch::{FETCH_TIMEOUT, WorkerFetch};
pub use gesta_host::{Domain, DomainExt, RevealError, Revealed, SagaState, Sent, Versioned};
pub use host::Host;
pub use models::{HandlersFn, ModelFn, load_handlers, load_model};
#[cfg(feature = "postgres")]
pub use postgres::query as postgres_query;
pub use protocol::{CallError, ErrorBody, MAX_TOUCH_IDS};
pub use queues::consume;
pub use router::{AFTER, CORRELATION_ID, IDEMPOTENCY_KEY, Router};
pub use secrets::{SecretError, secret};
pub use sql::DoSql;

/// Exports `class` as the Durable Object class hosting `model`'s objects.
///
/// `model` is a `fn() -> Result<Model, Vec<DefinitionError>>`; `class` must equal the model's
/// [`gesta_core::Model::class_name`] (by default `{Model}Domain`). A model with handler
/// projections also passes `handlers`, a [`HandlersFn`] that builds their writers from the
/// Worker's bindings, once per isolate:
///
/// ```ignore
/// gesta_cloudflare::export_model!(
///     class = BankDomain,
///     model = bank_domain::definition,
///     handlers = handlers,
/// );
///
/// fn handlers(env: &Env) -> Result<Handlers, String> {
///     let url = env.var("FEED_URL").map_err(|e| e.to_string())?.to_string();
///     Ok(Handlers::new().with::<Account, _>(HttpHandler::<_, Feed>::new(WorkerFetch::new(), url)))
/// }
/// ```
#[macro_export]
macro_rules! export_model {
    (class = $class:ident, model = $model:path $(, handlers = $handlers:path)? $(,)?) => {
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
                    let host = $crate::Host::new(state, env, $model);
                    $(let host = host.with_handlers($handlers);)?
                    Self { host }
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

                // All three socket handlers, because the trait's defaults panic.
                async fn websocket_message(
                    &self,
                    ws: ::worker::WebSocket,
                    message: ::worker::WebSocketIncomingMessage,
                ) -> ::worker::Result<()> {
                    self.host.websocket_message(ws, message).await
                }

                async fn websocket_close(
                    &self,
                    ws: ::worker::WebSocket,
                    code: usize,
                    reason: ::std::string::String,
                    was_clean: bool,
                ) -> ::worker::Result<()> {
                    self.host.websocket_close(ws, code, reason, was_clean).await
                }

                async fn websocket_error(
                    &self,
                    ws: ::worker::WebSocket,
                    error: ::worker::Error,
                ) -> ::worker::Result<()> {
                    self.host.websocket_error(ws, error).await
                }
            }
        };
    };
}
