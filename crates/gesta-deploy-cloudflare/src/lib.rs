//! Deploy a Gesta application through the Cloudflare resources in [`gesta_iac_cloudflare`].
//!
//! Declare the model with [`DomainWorker`] and run the stack with [`Runner`]. The runner
//! installs the Worker guard for both fresh deployments and interrupted operations. Plain
//! Workers can share the stack without a model, vault or signing key.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod admin;
mod dev;
mod domain;
mod names;
mod vault;

pub use dev::Runner;
pub use domain::{COMPATIBILITY_DATE, DomainWorker};
pub use names::{AnyQueue, BindingName};
pub use vault::*;
