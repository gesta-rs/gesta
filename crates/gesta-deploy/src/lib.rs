//! Validate a model's requirements before deployment and administer a running application.
//!
//! A target supplies logical capabilities and discovers the application's endpoint. Neither
//! validation nor an explicit endpoint requires an infrastructure state store.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

pub mod admin;
pub mod requirements;
