//! # gesta-memory
//!
//! Runs a [`gesta_core::Model`] in-process, for tests: every object gets its own in-memory
//! SQLite database and runs the exact `gesta-host` protocol production runs. Alarms are driven
//! by a deterministic single-threaded scheduler over a virtual clock, with optional seeded fault
//! injection (failed deliveries, lost acknowledgements).
//!
//! [`Story`] layers given / when / then specifications on top: every event committed, rejection
//! made (the command's or a policy's) and message enqueued after `when` must be asserted, and any
//! dead letter fails the story.
//!
//! [`Explorer`] runs a scenario under many schedules instead of one: every order of deliveries,
//! background steps, client actions and upgrades within bounds, with faults and crashes, and
//! checks that each converges ([`explore`]).
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod archive;
mod d1;
mod endpoint;
pub mod explore;
mod memory;
mod oracle;
#[cfg(feature = "postgres")]
pub mod postgres;
mod sqlite;
mod story;

/// Re-exported so tests can tune delivery limits without depending on `gesta-host`.
pub use archive::ArchiveFaults;
pub use endpoint::{EndpointFaults, FakeEndpoint};
pub use explore::{Bounds, Explored, Explorer, Failure, Fault, Step, World};
pub use gesta_host::Limits;
pub use memory::{
    Crash, Faults, JournalEntry, Memory, MemoryError, Observation, Origin, Settled, SinkEntry,
    WatchId, Watcher,
};
pub use sqlite::SqliteConn;
pub use story::{Story, Then};

/// Virtual clock start (2026-01-01T00:00:00Z), so stories never depend on the wall clock.
pub const EPOCH: gesta_core::Millis = 1_767_225_600_000;
