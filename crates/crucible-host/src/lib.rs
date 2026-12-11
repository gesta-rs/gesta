//! # crucible-host
//!
//! The object protocol, written once and run by every platform. Each [`Object`] is one
//! single-writer address (an aggregate instance, a view key or a policy key) with its own SQLite
//! database, reached through the tiny synchronous [`SqlConn`] trait:
//!
//! - **Commands** ([`Object::handle`]): receipt check (resend → original receipt, reused id →
//!   refused), `STATE_REV` refold, decide, then events + state (behind a version fence) + receipt +
//!   outbox rows + the drain job, all in one transaction.
//! - **Deliveries** ([`Object::receive`]): consumers skip `seq <= checkpoint[source]`, views fold
//!   and keep an inbox (for refolds), policies stage the commands they send in their own outbox.
//! - **Drain** ([`Object::plan_drain`] → transport → [`Object::complete_drain`]): up to N lanes,
//!   one per target, each delivered in order and stopped at its first failure; failures back off and
//!   dead-letter after `max_attempts`.
//!
//! **Transactions are the platform's job.** Every `Object` method must run inside one storage
//! transaction (rusqlite `BEGIN`/`COMMIT`, Durable Object `transactionSync`); an `Err` must roll it
//! back. When a method returns [`Applied::alarm`], the platform arms the object's alarm in the same
//! transaction.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod error;
mod object;
mod schema;
mod sql;
pub mod wire;

pub use error::HostError;
pub use object::{Applied, Limits, Object};
pub use schema::SCHEMA_VERSION;
pub use sql::{Row, SqlConn, SqlError, SqlValue};
pub use wire::{
    CommandRequest, CommandResponse, DeadLetter, DeliverItem, DeliverRequest, DeliverResponse,
    DrainPlan, DrainSummary, ItemOutcome, Lane, LaneFailure, LaneReport, Note, Receipt, Snapshot,
};
