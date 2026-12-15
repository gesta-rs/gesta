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

// The macros' expansions name `::crucible_core`; this lets them work inside this crate too.
extern crate self as crucible_core;

mod address;
pub mod bindings;
mod decision;
pub mod directory;
mod domain;
mod error;
pub mod hlc;
mod json;
mod kit;
mod model;
mod projection;
mod saga;
pub mod sealed;
pub mod upcast;

pub use address::{Address, MAX_OBJECT_NAME_LEN, ObjectKind, StreamId};
pub use bindings::{Binding, BindingKind, RequiredBinding};
/// Derives for [`Event`] and [`Command`], [`macro@aggregate`] for [`Aggregate`] and
/// [`Handles`], and [`macro@saga`] for [`Saga`], [`SagaOf`] and [`SagaSends`]. See
/// `crucible-macros`.
#[cfg(feature = "macros")]
pub use crucible_macros::{Command, Event, aggregate, saga};
pub use decision::{
    DecideInput, Decided, Decision, DecisionBuilder, DecisionCx, DecisionKit, DecisionPart,
    DecisionRead, Involves, Reads, Records,
};
pub use domain::{
    Aggregate, Command, Context, Cx, Effects, Envelope, Event, Handles, Keys, MAX_TIMER_KEY_LEN,
    Millis, Policy, PolicyOf, View, ViewOf, When,
};
pub use error::{CommandIdError, DefinitionError, KitError, ObjectNameTooLong};
pub use json::{
    Json, MAX_COMMAND_ID_LEN, RESERVED_ID_PREFIX, canonical_json, check_command_id, derive_id,
    fingerprint,
};
pub use kit::{
    AggregateKit, Commit, ConsumerKit, Control, Counts, DecisionTag, EventMeta, Group, HandleInput,
    Handled, Joiner, MAX_MARKS, Mark, Member, Message, Outcome, Outgoing, Path, Plan, Queued,
    Reaction, RecordInput, Report, Route, SendMeta, Span, StoredEvent, Target, Timer, TimerOp,
};
pub use model::{
    AggregateBuilder, AggregateInfo, Manifest, Model, ModelBuilder, PolicyBuilder,
    ProjectionBuilder, VaultManifest, ViewBuilder,
};
pub use projection::{
    MAX_SAFE_INTEGER, MIGRATIONS_TABLE, Migration, Projection, ProjectionOf, Sql, SqlArg,
    Statement, check_migration_name, migration_sql,
};
pub use saga::{Saga, SagaBuilder, SagaOf, SagaRecord, SagaSends, Steps};
pub use sealed::{Sealed, SealedError, Subject, Vault};
pub use upcast::Upcaster;

/// Version of the wire format between hosts (outbox bodies, receipts, object names).
pub const WIRE_REV: u32 = 1;
