//! # gesta-conformance
//!
//! What every Gesta platform must do, as scenarios over the [`fixture`] model. A platform
//! passes by implementing [`Harness`] over its client (a [`Domain`]) and running [`run_all`]:
//! in-process for `gesta-memory`, over HTTP for a Worker under `wrangler dev` or deployed.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

use std::fmt;

use gesta_core::{Address, Json, Millis, StreamId};
use gesta_host::{
    CompactionStatus, DeadLetter, Domain, DomainError, ProjectionStatus, RunStatus, Snapshot,
    Touched, follow::HotStatus, watch::Watch,
};

pub mod fixture;
mod scenarios;

/// How the suite reaches a platform running [`fixture::model`]: its client ([`Domain`] and
/// [`Watch`]), and the hooks a test needs besides.
///
/// Futures need not be `Send` (Workers' are not).
#[allow(async_fn_in_trait)]
pub trait Harness: Domain + Watch {
    /// Let deliveries caused so far make progress. In memory: run until idle. Over HTTP: wait.
    async fn settle(&self) -> Result<(), String>;

    /// Let `millis` pass and run due alarms, without waiting out future retries.
    async fn wait(&self, millis: Millis) -> Result<(), String>;

    /// Messages the platform gave up on since the run started, described for humans. Every
    /// scenario but the stuck cause's is designed to dead-letter nothing, so any other entry
    /// fails the run.
    async fn dead_letters(&self) -> Result<Vec<String>, String>;

    /// Messages `target` gave up on, oldest first.
    async fn dead_at(&self, target: &Address) -> Result<Vec<DeadLetter>, Failure>;

    /// Wait for `target`'s outbox to empty. A dead letter is not a successful delivery.
    async fn drain(&self, target: &Address) -> Result<(), String>;

    /// Start the backfill run of `target` (`view:{Name}` or `projection:{Name}`), or another
    /// round over a complete one. Over HTTP: `POST /_gesta/backfill/…`.
    async fn backfill(&self, target: &str) -> Result<RunStatus, Failure>;

    /// Where the backfill run of `target` stands. Over HTTP: `GET /_gesta/backfill/…`.
    async fn backfill_status(&self, target: &str) -> Result<RunStatus, Failure>;

    /// Start a rewrite pass or fetch the result of an earlier start with the same input.
    async fn rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<RunStatus, Failure>;

    /// Where the pass or its close stands.
    async fn rewrite_run_status(&self, rewrite: &str, run: &str) -> Result<RunStatus, Failure>;

    /// Close a completed rewrite run to late listings.
    async fn close_rewrite_run(&self, rewrite: &str, run: &str) -> Result<RunStatus, Failure>;

    /// How aggregate instance `target`'s compaction stands. Over HTTP: `GET /_gesta/compact/…`.
    async fn compaction_status(&self, target: &Address) -> Result<CompactionStatus, Failure>;

    /// View key `target`'s relays and partitions. Over HTTP: `GET /_gesta/hot/…`.
    async fn hot_status(&self, target: &Address) -> Result<HotStatus, Failure>;

    /// Wake objects by their platform id, not by name: over HTTP, each address's Durable
    /// Object id posted to `/_gesta/touch`. An address with no object behind it is missing,
    /// and stays without one.
    async fn touch(&self, targets: &[Address]) -> Result<Touched, Failure>;

    /// A view key's state with each sealed value replaced by what it holds, or by its
    /// `forgotten` form. Over HTTP: `GET /view/{view}/{key}?reveal=1`, which the Worker allows
    /// with `Router::reveal_views`.
    async fn read_revealed(&self, target: &Address) -> Result<Snapshot, Failure>;

    /// Open a state watch of `target`, wait for its first frame, send `text` on the socket as
    /// a client may, and report what came back. Over HTTP: a WebSocket of its own.
    async fn send_on_watch(&self, target: &Address, text: &str) -> Result<WatchReply, Failure>;

    /// What the recorder holds of `stream` for [`fixture::Recorded`]: each seq once, in the
    /// order it first arrived. In memory: the endpoint's. Over HTTP: the conformance Worker's
    /// `GET /recorder/held?stream=`.
    async fn recorded(&self, stream: &StreamId) -> Result<Vec<u64>, Failure>;

    /// Make the recorder refuse every call holding the entry at `key` (`refused`), or take it
    /// again. Over HTTP: `POST /recorder/refuse?key=&refused=`.
    async fn refuse(&self, key: &str, refused: bool) -> Result<(), Failure>;

    /// Make the recorder unavailable to `stream`, or bring it back.
    async fn recorder_down(&self, stream: &StreamId, down: bool) -> Result<(), Failure>;

    /// Where `projection`'s lanes stand: stops, open breakers and outages. Over HTTP:
    /// `GET /_gesta/projection/{projection}`.
    async fn projection_status(&self, projection: &str) -> Result<ProjectionStatus, Failure>;

    /// Give the entry that stopped `projection`'s lane at `stream` fresh attempts (`replay`), or
    /// drop it and carry on. Over HTTP: `POST /_gesta/projection/{projection}/stopped`.
    async fn resume(
        &self,
        projection: &str,
        stream: &StreamId,
        replay: bool,
    ) -> Result<(), Failure>;

    /// `fixture::Balances`' row for `ledger`, `{credited, debited, entries}`, or `None`. In
    /// memory: a query of memory's Postgres. Over HTTP: the conformance Worker's
    /// `GET /pg/balances?ledger=`. Only the `postgres` build has the table.
    async fn balances(&self, ledger: &str) -> Result<Option<Json>, Failure>;

    /// How many settle-and-check rounds an eventual check gets before failing.
    fn patience(&self) -> u32 {
        1
    }

    /// Prefix for every id a run touches, so runs against a persistent deployment never collide.
    fn run_id(&self) -> String;
}

/// What a watch's socket answered a message with ([`Harness::send_on_watch`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchReply {
    /// A text frame that is not a watch frame.
    Text(String),
    /// It closed, with this code.
    Closed(u16),
}

/// A request the platform answered with an error, or did not answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// The HTTP status: what the front answers over HTTP, and in memory the status the error maps
    /// to ([`gesta_host::HostError::status`]). `0` when the request got no answer.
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

/// A client's error as the suite compares them: its status and message.
pub fn failure<E: DomainError>(error: E) -> Failure {
    Failure { status: error.status(), error: error.to_string() }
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

/// A deploy that adds a view, a rollback past it, and the next deploy, as three phases of one
/// scenario: each needs the build it names, over the storage and the [`Harness::run_id`] of the one
/// before it. Not part of [`run_all`], which has one build.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rollback {
    /// [`fixture::model`].
    Fed,
    /// [`fixture::rolled_back`].
    Refused,
    /// [`fixture::model`] again.
    Erased,
}

/// Run one phase of a rollback.
pub async fn run_rollback<H: Harness>(harness: &H, phase: Rollback) -> Result<(), String> {
    match phase {
        Rollback::Fed => scenarios::rollback_fed(harness).await,
        Rollback::Refused => scenarios::rollback_refused(harness).await,
        Rollback::Erased => scenarios::rollback_erased(harness).await,
    }
}

/// Run every scenario, in order, and report each one's outcome.
pub async fn run_all<H: Harness>(harness: &H) -> Report {
    let mut report = Report::default();
    macro_rules! run {
        ($($scenario:ident),* $(,)?) => {
            $(report.results.push((stringify!($scenario), scenarios::$scenario(harness).await));)*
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
        timers_wake_without_another_request,
        reads_after_a_token_see_the_write,
        a_forged_token_never_reaches_an_object,
        only_verified_tokens_order_commands_and_decisions,
        a_token_too_large_to_list_is_flagged,
        object_names_over_1024_bytes_are_refused,
        merge_views_backfill_by_themselves,
        a_repeated_backfill_changes_nothing,
        objects_are_touched_by_id,
        a_saga_hears_replies_and_events_to_the_end,
        a_saga_finishes_on_a_rejection,
        a_saga_times_out_once,
        an_effect_never_reaches_a_view_before_its_cause,
        a_stuck_cause_dead_letters_what_waits_on_it,
        sealed_values_are_stored_as_boxes_and_revealed,
        a_client_cannot_send_a_box,
        a_forgotten_subject_reads_as_forgotten_and_refuses_sealing,
        forget_self_forgets_in_the_commit_that_records_it,
        a_policy_forgets_through_the_outbox,
        a_view_reads_revealed,
        a_decision_commits_at_every_instance_and_a_key_applies_it_whole,
        a_key_gives_up_a_decision_its_view_cannot_apply_and_carries_on,
        a_resent_decision_answers_its_receipt_and_a_rejection_writes_nothing,
        a_policy_and_a_saga_send_decisions_and_the_saga_hears_each_outcome,
        racing_decisions_each_commit_whole_or_not_at_all,
        a_state_watch_sees_each_change_and_resumes_from_its_cursor,
        an_events_watch_replays_a_view_keys_inbox_then_follows,
        an_aggregate_is_watched_in_both_modes,
        a_state_watch_after_a_token_starts_caught_up,
        a_watch_answers_ping_and_refuses_what_it_cannot_serve,
        a_rewrite_clears_a_field_in_history_and_a_resend_answers_its_receipt,
        a_rewrite_the_aggregate_lacks_is_not_found,
        a_rewrite_drops_events_and_the_view_they_reached_refolds,
        a_delete_empties_an_instance_and_forgets_its_own_subject,
        a_policy_deletes_through_the_outbox,
        a_saga_rewrites_then_deletes_and_hears_each_outcome,
        a_failed_rewrite_is_heard_by_a_saga_and_dead_lettered_at_a_policy,
        closing_a_rewrite_run_ends_late_rewrites_and_keeps_the_report,
        a_handler_hears_each_stream_in_order_and_once,
        a_handler_outage_clears_when_the_recorder_catches_up,
        a_refused_entry_stops_its_lane_until_replayed_or_skipped,
        a_projection_read_asks_at_most_32_streams,
        a_compaction_keeps_what_was_built_and_hands_over_what_it_removes,
        a_compaction_that_loses_state_is_refused,
        a_rewrite_and_a_delete_reach_what_a_compaction_removed,
        a_split_view_reads_as_one_key,
        relayed_watchers_all_reach_the_last_state,
        a_relayed_watch_after_a_token_starts_caught_up,
    );
    #[cfg(feature = "postgres")]
    run!(postgres_applies_each_event_once);
    report
        .results
        .push(("nothing_was_dead_lettered", scenarios::nothing_was_dead_lettered(harness).await));
    report
}
