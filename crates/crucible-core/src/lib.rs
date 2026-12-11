//! # crucible-core
//!
//! The pure domain kernel. You describe your business with a handful of traits:
//!
//! - [`Event`]: something that happened, persisted forever.
//! - [`Command`]: a request with a typed [`Command::Reply`] and typed [`Command::Rejection`].
//! - [`Aggregate`] + [`Handles<C>`]: a consistency boundary that `decide`s commands into events and
//!   `evolve`s its state from them.
//! - [`View`] + [`ViewOf<A>`]: a keyed read model folded from aggregate events.
//! - [`Policy`] + [`PolicyOf<A>`]: reacts to events by sending commands, at least once, in order.
//!
//! [`Model::builder`] registers them and validates the whole model up front. The result exposes
//! type-erased *kits* ([`AggregateKit`], [`ConsumerKit`]) that speak JSON, which is all a host
//! (in-memory, Cloudflare Durable Objects, ...) needs to run the model.
//!
//! Everything here is synchronous and deterministic: no I/O, no clocks, no randomness. The same
//! code runs in native tests and in `wasm32-unknown-unknown` Workers.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod address;
mod domain;
mod error;
mod json;
mod kit;
mod model;

pub use address::{Address, ObjectKind, StreamId};
pub use domain::{
    Aggregate, Command, Context, Cx, Effects, Envelope, Event, Handles, Keys, Millis, Policy,
    PolicyOf, View, ViewOf,
};
pub use error::{CommandIdError, DefinitionError, KitError};
pub use json::{
    Json, MAX_COMMAND_ID_LEN, RESERVED_ID_PREFIX, canonical_json, check_command_id, derive_id,
    fingerprint,
};
pub use kit::{
    AggregateKit, Commit, ConsumerKit, EventMeta, HandleInput, Handled, Message, Outgoing,
    RecordInput, SendMeta, StoredEvent,
};
pub use model::{
    AggregateBuilder, AggregateInfo, Manifest, Model, ModelBuilder, PolicyBuilder, ViewBuilder,
};

/// Version of the wire format between hosts (outbox bodies, receipts, object names).
pub const WIRE_REV: u32 = 1;
