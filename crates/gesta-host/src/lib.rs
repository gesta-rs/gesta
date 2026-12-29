//! # gesta-host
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
//! - **Reads after a write** ([`Object::caught_up`]): a receipt's [`Token`] lists the view keys
//!   its events were sent to; a view key has caught up once its checkpoints reach them.
//! - **Drain** ([`Object::plan_drain`] → transport → [`Object::complete_drain`]): up to N lanes,
//!   one per target, each delivered in order and stopped at its first failure; failures back off and
//!   dead-letter after `max_attempts`.
//!
//! [`driver`] runs the protocol between transactions. A host serializes storage calls at one
//! address, rolls back on error or panic, and releases storage before external I/O. Commit the
//! wake in [`Applied::alarm`] with the SQL or guarantee its recovery without another request.
//! Publish changes only after commit. A fired wake remains the host's responsibility until the
//! pass finishes or another wake takes over.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

pub mod archive;
pub mod compaction;
pub mod decision;
mod domain;
pub mod driver;
mod error;
pub mod fetch;
pub mod follow;
pub mod handlers;
pub mod http;
pub mod ingress;
mod object;
#[doc(hidden)]
pub mod observe;
pub mod projections;
pub mod reveal;
pub mod rotation;
mod schema;
mod sql;
mod token;
pub mod vault;
pub mod watch;
pub mod wire;

pub use archive::{Archive, ArchiveError, HistoryEntry, Log, SegmentRef};
pub use decision::{
    Attempt, DecideRequest, DecisionCalls, DecisionJobs, DecisionPlan, Finished, Hold,
    InstanceRead, PlannedPart, Prepare, PrepareAnswer, ReadAnswer, Sender, Verdict,
};
pub use domain::{
    CodecError, Domain, DomainError, DomainExt, SagaState, SendCommand, SendDecision, SendRewrite,
    Sent, Versioned,
};
pub use error::{
    BUILD_RETRY, HELD_RETRY, HostError, REFOLDING_RETRY, REWRITING_RETRY, STORAGE_FULL_RETRY,
    WATCH_RETRY, panic_message,
};
pub use ingress::{SealKeys, SealPlan};
pub use object::{
    Applied, CompactStep, Cursor, DiscoverStep, HistoryPage, LaneStatus, Limits, LocalStep,
    MAX_QUEUE_MESSAGE_BYTES, MergeStep, Object, Outage, ProjectionStatus, PullStep, RefoldStep,
    RemovedPage, RewriteStep, STATUS_ROWS, SegmentPlan, SegmentPut, Warnings, Work,
};
pub use reveal::{RevealError, Revealed};
pub use schema::SCHEMA_VERSION;
pub use sql::{Row, SqlConn, SqlError, SqlValue};
pub use token::{
    MAX_MARKS, MAX_PROJECTED_STREAMS, MAX_TOKEN_LEN, Mark, ProjectionRead, Token, TokenError,
    TokenKeys,
};
pub use wire::{
    CaughtUp, Change, CommandRequest, CommandResponse, Compacted, CompactionStatus, DeadLetter,
    DeliverItem, DeliverRequest, DeliverResponse, DrainPlan, DrainSummary, HotKey, ItemOutcome,
    KeyAnswer, Lane, LaneChange, LaneFailure, LaneReport, NotErased, Note, Part, PassStatus,
    Projected, PullAnswer, PullRequest, ReadAfter, Receipt, Refusal, Resume, RevealRequest,
    RevealResponse, RewriteProgress, RewriteReceipt, RewriteRequest, RewriteResponse, RunState,
    RunStatus, Skip, Snapshot, Touched,
};
