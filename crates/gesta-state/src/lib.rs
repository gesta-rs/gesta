//! # gesta-state
//!
//! The protocol of Gesta's remote state store: what the state Worker answers, written once and
//! run on Durable Object SQLite by `gesta-state-worker` and on rusqlite by `server` (tests;
//! the `rusqlite` feature).
//!
//! The store keeps each stage's rows, its keyring, its outputs record and its moved marker as
//! bytes. It never sees a key: on a sealed stage every value it holds is ciphertext. Its job is to
//! keep those bytes safe from two runs writing at once:
//!
//! - **Leases with fencing tokens.** A run takes the stage's lease and gets a token, a per-stage
//!   counter that only grows. Every write carries it, and the stage refuses any other token with
//!   409, so a run that paused past its lease cannot overwrite the run that took over.
//! - **Idempotent requests.** A take carries a nonce and a write a request id, so a request
//!   repeated after a lost answer takes effect once.
//!
//! The pieces:
//!
//! - [`front::route`]: the Worker's entry. Checks the protocol and the bearer token, and says
//!   which object answers.
//! - [`stage::handle`]: one stage's object, `{stack}/{stage}`.
//! - [`index::handle`]: the index object, listing every stage that has taken a lease.
//! - [`sql::Sql`]: the sync SQL they run on. The platform runs each call of `handle` in one
//!   transaction and rolls it back when it returns `Err`.
//!
//! [`http`] and [`wire`] are the request, response and JSON types the client shares.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

pub mod front;
pub mod http;
pub mod index;
mod names;
#[cfg(any(test, feature = "rusqlite"))]
pub mod server;
pub mod sql;
pub mod stage;
pub mod v2;
pub mod wire;

pub use names::{decode_segment, encode_segment, valid_fqn, valid_name};

/// The protocol version. A Worker refuses requests that send another with 426.
pub const PROTOCOL: u32 = 1;

/// The largest value a write may carry: a row, the keyring or the outputs record. Larger
/// writes are refused with 413.
pub const MAX_VALUE_BYTES: usize = 4 * 1024 * 1024;

#[cfg(test)]
mod tests {
    mod log;
    mod stage;
    mod support;
}
