//! # crucible-conformance
//!
//! What every Crucible platform must do, as scenarios over the [`fixture`] model. A platform
//! passes by implementing [`Driver`] (front-door send, read, settle) and running [`run_all`]:
//! in-process for `crucible-memory`, over HTTP for a Worker under `wrangler dev` or deployed.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

use std::fmt;

use crucible_core::Address;
use crucible_host::{CommandRequest, CommandResponse, ReadAfter, RunStatus, Snapshot, Touched};

pub mod fixture;
mod scenarios;

/// How the suite reaches a platform running [`fixture::model`].
///
/// Futures need not be `Send` (Workers' are not).
#[allow(async_fn_in_trait)]
pub trait Driver {
    /// Send a command to an aggregate instance through the platform's front door.
    async fn send(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, Failure>;

    async fn read(&self, target: &Address) -> Result<Snapshot, Failure>;

    /// Read a view key after a consistency token, without settling first: the platform waits
    /// (in memory: runs deliveries) until the key has applied what the token lists, or gives up
    /// and answers its state then with `caught_up: false`.
    async fn read_after(&self, target: &Address, token: &str) -> Result<ReadAfter, String>;

    /// Let deliveries caused so far make progress. In memory: run until idle. Over HTTP: wait.
    async fn settle(&self) -> Result<(), String>;

    /// Messages the platform gave up on since the run started, described for humans. Every
    /// scenario is designed to dead-letter nothing, so any entry fails the run.
    async fn dead_letters(&self) -> Result<Vec<String>, String>;

    /// Start the backfill run of `target` (`view:{Name}` or `projection:{Name}`), or another
    /// round over a complete one. Over HTTP: `POST /_crucible/backfill/…`.
    async fn backfill(&self, target: &str) -> Result<RunStatus, Failure>;

    /// Where the backfill run of `target` stands. Over HTTP: `GET /_crucible/backfill/…`.
    async fn backfill_status(&self, target: &str) -> Result<RunStatus, Failure>;

    /// Wake objects by their platform id, not by name: over HTTP, each address's Durable
    /// Object id posted to `/_crucible/touch`. An address with no object behind it is missing,
    /// and stays without one.
    async fn touch(&self, targets: &[Address]) -> Result<Touched, Failure>;

    /// How many settle-and-check rounds an eventual check gets before failing.
    fn patience(&self) -> u32 {
        1
    }

    /// Prefix for every id a run touches, so runs against a persistent deployment never collide.
    fn run_id(&self) -> String;
}

/// A request the platform answered with an error, or did not answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// The HTTP status: what the front answers over HTTP, and in memory the status the error maps
    /// to ([`crucible_host::HostError::status`]). `0` when the request got no answer.
    pub status: u16,
    /// The error's message, for people (and for checks that the platforms agree on it).
    pub error: String,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.status, self.error)
    }
}

impl From<Failure> for String {
    fn from(failure: Failure) -> Self {
        failure.to_string()
    }
}

/// Each scenario's name and outcome.
#[derive(Debug, Default)]
pub struct Report {
    pub results: Vec<(&'static str, Result<(), String>)>,
}

impl Report {
    pub fn passed(&self) -> bool {
        self.results.iter().all(|(_, result)| result.is_ok())
    }

    pub fn failures(&self) -> Vec<(&'static str, &str)> {
        self.results
            .iter()
            .filter_map(|(name, result)| result.as_ref().err().map(|e| (*name, e.as_str())))
            .collect()
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (name, result) in &self.results {
            match result {
                Ok(()) => writeln!(f, "  ok    {name}")?,
                Err(error) => writeln!(f, "  FAIL  {name}: {error}")?,
            }
        }
        Ok(())
    }
}

/// Run every scenario, in order, and report each one's outcome.
pub async fn run_all<D: Driver>(driver: &D) -> Report {
    let mut report = Report::default();
    macro_rules! run {
        ($($scenario:ident),* $(,)?) => {
            $(report.results.push((stringify!($scenario), scenarios::$scenario(driver).await));)*
        };
    }
    run!(
        accepted_commands_reply_and_commit,
        rejections_commit_nothing,
        resends_return_the_original_receipt,
        reused_command_ids_are_refused,
        untouched_objects_read_as_initial,
        views_converge_across_streams,
        deliveries_keep_per_source_order,
        policy_effects_apply_once,
        reads_after_a_token_see_the_write,
        a_token_too_large_to_list_is_flagged,
        object_names_over_1024_bytes_are_refused,
        merge_views_backfill_by_themselves,
        a_repeated_backfill_changes_nothing,
        objects_are_touched_by_id,
    );
    report
        .results
        .push(("nothing_was_dead_lettered", scenarios::nothing_was_dead_lettered(driver).await));
    report
}
