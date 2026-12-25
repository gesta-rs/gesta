//! # gesta-core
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

// The macros' expansions name `::gesta_core`; this lets them work inside this crate too.
extern crate self as gesta_core;

mod address;
pub mod bindings;
mod compaction;
mod decision;
pub mod directory;
mod domain;
mod error;
pub mod hlc;
mod json;
mod kit;
mod model;
mod projection;
mod rewrite;
mod saga;
pub mod sealed;
pub mod upcast;

pub use address::{Address, MAX_OBJECT_NAME_LEN, ObjectKind, StreamId};
pub use bindings::{Binding, BindingKind, Dialect, RequiredBinding, SqlDatabase};
pub use compaction::{
    Compaction, CompactionBuilder, CompactionKit, RecallOf, Recalled, RollUp, RollUpInput,
};
pub use decision::{
    DecideInput, Decided, Decision, DecisionBuilder, DecisionCx, DecisionKit, DecisionPart,
    DecisionRead, Involves, Reads, Records,
};
pub use domain::{
    Aggregate, Combine, Command, Context, Cx, Effects, Envelope, Event, Handles, Keys,
    MAX_TIMER_KEY_LEN, Millis, Policy, PolicyOf, View, ViewOf, When,
};
pub use error::{CommandIdError, DefinitionError, KitError, ObjectNameTooLong};
/// Derives for [`Event`] and [`Command`], [`macro@aggregate`] for [`Aggregate`] and
/// [`Handles`], and [`macro@saga`] for [`Saga`], [`SagaOf`] and [`SagaSends`]. See
/// `gesta-macros`.
#[cfg(feature = "macros")]
pub use gesta_macros::{Command, Event, aggregate, saga};
pub use json::{
    Json, MAX_COMMAND_ID_LEN, RESERVED_ID_PREFIX, canonical_json, check_command_id, derive_id,
    fingerprint, input_fingerprint,
};
pub use kit::{
    AggregateKit, Commit, ConsumerKit, Control, Counts, DecisionTag, EventMeta, Group, HandleInput,
    Handled, Joiner, LaneEvent, MAX_MARKS, MAX_RUN_FAILURES, MadeFrom, Mark, Member, Message,
    Outcome, Outgoing, Path, Plan, Queued, Reaction, RecordInput, Report, Route, RunFailure,
    SendMeta, Span, StoredEvent, Target, Timer, TimerOp,
};
pub use model::{
    AggregateBuilder, AggregateInfo, DEFAULT_HANDLER_BATCH, HandlerBuilder, HandlerInfo,
    MAX_HANDLER_BATCH, MAX_PARTS, MAX_RELAYS, Manifest, Model, ModelBuilder, PolicyBuilder,
    ProjectionBuilder, VaultManifest, ViewBuilder, check_name, decode_stored, envelope,
};
pub use projection::{
    Handler, MAX_SAFE_INTEGER, MIGRATIONS_TABLE, Migration, PG_MAX_PARAMS, Projection,
    ProjectionOf, Sql, SqlArg, Statement, check_migration_name, migration_sql,
};
pub use rewrite::{
    DELETE_REWRITE, DROPPED_KIND, MAX_RUN_LEN, Rewrite, RewriteDone, RewriteFailure, RewriteKit,
    RewriteOf, RewriteSql, Rewritten, Stored, check_run, outcome_name, rewrite_of_outcome,
    rewrite_of_target, rewrite_target, run_rewrite_id,
};
pub use saga::{
    Saga, SagaBuilder, SagaDeletes, SagaOf, SagaRecord, SagaRewrites, SagaSends, Steps,
};
pub use sealed::{Sealed, SealedError, Subject, Vault};
pub use upcast::Upcaster;

/// Version of the wire format between hosts (outbox bodies, receipts, object names).
pub const WIRE_REV: u32 = 1;
