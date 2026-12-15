use std::{str::FromStr, time::Duration};

use crucible_host::Limits;
use worker::Env;

/// Runtime settings, read from the Worker's vars. Every var is optional.
///
/// | var | default | what it sets |
/// |---|---|---|
/// | `CRUCIBLE_CALL_TIMEOUT_MS` | 10000 | per call to an object (front → object, object → object) |
/// | `CRUCIBLE_DRAIN_BUDGET_MS` | 10000 | how long one alarm keeps draining before handing over to the next |
/// | `CRUCIBLE_MAX_ATTEMPTS` | 10 | deliveries before a message is dead-lettered |
/// | `CRUCIBLE_BASE_BACKOFF_MS` / `CRUCIBLE_MAX_BACKOFF_MS` | 1000 / 300000 | retry backoff |
/// | `CRUCIBLE_LANES` / `CRUCIBLE_ROWS_PER_LANE` | 6 / 128 | drain fan-out and batch size |
/// | `CRUCIBLE_RECEIPT_RETENTION_MS` | 2592000000 (30 days) | how long receipts are kept: a command resent within it returns the original receipt, after it is decided again; never less than the outbox retry window plus an hour |
/// | `CRUCIBLE_STORAGE_BUDGET` | 9000000000 | bytes an object may store; at the budget it refuses commands and deliveries with 507 (retried later without counting attempts) until archiving makes room |
/// | `CRUCIBLE_MAX_COMMIT_BYTES` | 500000000 | most storage one commit may add (its events, receipt and outbox messages, with their indexes); a larger one is refused with 413. With the budget, it must stay under the platform's 10 GB |
/// | `CRUCIBLE_ARCHIVE_KEEP` | 1000 | with an archive: history rows (events, a view's inbox) an object keeps locally; it archives a segment once it has a whole one more; above 70% of the storage budget, at once and these rows too |
/// | `CRUCIBLE_SEGMENT_ROWS` / `CRUCIBLE_SEGMENT_BYTES` | 10000 / 16000000 | most rows and bytes in one archive segment or history page; a longer (or archived) history is refolded in the background |
/// | `CRUCIBLE_REFOLD_PAGES` | 16 | history pages a background refold folds per alarm |
/// | `CRUCIBLE_DISCOVER_ROWS` | 1000 | history rows one backfill discovery step routes; discovery also pauses while a view key or projection it fills has this many messages pending |
/// | `CRUCIBLE_FEED_PAGE` | 100 | backfill of a view not keyed by source: events of a key's share a source pushes during discovery; the key pulls the rest, this many per pull |
/// | `CRUCIBLE_MERGE_ROWS` | 200 | buffered events a merging view key applies per step |
/// | `CRUCIBLE_KEY_CACHE_MS` | 60000 | with a vault: how long an object keeps a named subject's key for sealing after fetching it from the subject's key object; a command sealing under a subject forgotten meanwhile is accepted until it expires (its value never opens). `0` fetches the key for every command. Reveals never use it |
/// | `CRUCIBLE_HOLD_TIMEOUT_MS` | 10000 | how long a decision's participant keeps its intent before asking the primary for the outcome; it asks again each time this passes until it has one. No clock decides an outcome: this only sets when a participant asks |
/// | `CRUCIBLE_READ_WAIT_MS` | 5000 | how long a read after a consistency token waits for the view key to catch up (at most 30000) |
/// | `CRUCIBLE_FAULT_DELIVER` / `CRUCIBLE_FAULT_ACK` | 0 / 0 | chaos testing only: probability that a lane delivery fails before sending, or that its acknowledgement is lost after the target applied it |
/// | `CRUCIBLE_FAULT_TARGETS` | (every lane) | chaos testing only: comma-separated prefixes of target names (`Bank.view:Payments/`) whose lanes the two faults above reach |
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub limits: Limits,
    pub call_timeout: Duration,
    pub drain_budget: Duration,
    pub read_wait: Duration,
    pub faults: Faults,
}

/// The longest a read after a token may wait.
pub const MAX_READ_WAIT: Duration = Duration::from_secs(30);

/// Injected transport faults, for chaos tests. Both are probabilities in `0.0..=1.0`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Faults {
    pub fail_delivery: f64,
    pub lose_ack: f64,
    /// Prefixes of the target names whose lanes the faults reach; every lane when empty.
    pub targets: Vec<String>,
}

impl Faults {
    /// Whether the faults reach the lane to `target`.
    pub fn aimed_at(&self, target: &str) -> bool {
        self.targets.is_empty() || self.targets.iter().any(|prefix| target.starts_with(prefix))
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            call_timeout: Duration::from_secs(10),
            drain_budget: Duration::from_secs(10),
            read_wait: Duration::from_secs(5),
            faults: Faults::default(),
        }
    }
}

impl Config {
    pub fn from_env(env: &Env) -> Self {
        let read = |name: &str| env.var(name).ok().map(|value| value.to_string());
        Self::from_vars(read)
    }

    /// Like [`Config::from_env`], reading vars through `read` (for tests).
    pub fn from_vars(read: impl Fn(&str) -> Option<String>) -> Self {
        fn parse<T: FromStr>(read: &impl Fn(&str) -> Option<String>, name: &str) -> Option<T> {
            read(name).and_then(|value| value.trim().parse().ok())
        }
        let defaults = Self::default();
        let limits = Limits {
            lanes: parse(&read, "CRUCIBLE_LANES").unwrap_or(defaults.limits.lanes),
            rows_per_lane: parse(&read, "CRUCIBLE_ROWS_PER_LANE")
                .unwrap_or(defaults.limits.rows_per_lane),
            max_attempts: parse(&read, "CRUCIBLE_MAX_ATTEMPTS")
                .unwrap_or(defaults.limits.max_attempts),
            base_backoff: parse(&read, "CRUCIBLE_BASE_BACKOFF_MS")
                .unwrap_or(defaults.limits.base_backoff),
            max_backoff: parse(&read, "CRUCIBLE_MAX_BACKOFF_MS")
                .unwrap_or(defaults.limits.max_backoff),
            receipt_retention: parse(&read, "CRUCIBLE_RECEIPT_RETENTION_MS")
                .unwrap_or(defaults.limits.receipt_retention),
            storage_budget: parse(&read, "CRUCIBLE_STORAGE_BUDGET")
                .unwrap_or(defaults.limits.storage_budget),
            max_commit_bytes: parse(&read, "CRUCIBLE_MAX_COMMIT_BYTES")
                .unwrap_or(defaults.limits.max_commit_bytes),
            archive_keep: parse(&read, "CRUCIBLE_ARCHIVE_KEEP")
                .unwrap_or(defaults.limits.archive_keep),
            segment_rows: parse(&read, "CRUCIBLE_SEGMENT_ROWS")
                .unwrap_or(defaults.limits.segment_rows),
            segment_bytes: parse(&read, "CRUCIBLE_SEGMENT_BYTES")
                .unwrap_or(defaults.limits.segment_bytes),
            refold_pages: parse(&read, "CRUCIBLE_REFOLD_PAGES")
                .unwrap_or(defaults.limits.refold_pages),
            discover_rows: parse(&read, "CRUCIBLE_DISCOVER_ROWS")
                .unwrap_or(defaults.limits.discover_rows),
            feed_page: parse(&read, "CRUCIBLE_FEED_PAGE").unwrap_or(defaults.limits.feed_page),
            merge_rows: parse(&read, "CRUCIBLE_MERGE_ROWS").unwrap_or(defaults.limits.merge_rows),
            key_cache: parse(&read, "CRUCIBLE_KEY_CACHE_MS").unwrap_or(defaults.limits.key_cache),
            hold_timeout: parse(&read, "CRUCIBLE_HOLD_TIMEOUT_MS")
                .unwrap_or(defaults.limits.hold_timeout),
            ..defaults.limits
        };
        let millis = |name: &str, default: Duration| {
            parse::<u64>(&read, name).map_or(default, Duration::from_millis)
        };
        let probability = |name: &str| {
            parse::<f64>(&read, name).filter(|p| (0.0..=1.0).contains(p)).unwrap_or(0.0)
        };
        Self {
            limits,
            call_timeout: millis("CRUCIBLE_CALL_TIMEOUT_MS", defaults.call_timeout),
            drain_budget: millis("CRUCIBLE_DRAIN_BUDGET_MS", defaults.drain_budget),
            read_wait: millis("CRUCIBLE_READ_WAIT_MS", defaults.read_wait).min(MAX_READ_WAIT),
            faults: Faults {
                fail_delivery: probability("CRUCIBLE_FAULT_DELIVER"),
                lose_ack: probability("CRUCIBLE_FAULT_ACK"),
                targets: read("CRUCIBLE_FAULT_TARGETS")
                    .map(|targets| {
                        targets
                            .split(',')
                            .map(str::trim)
                            .filter(|prefix| !prefix.is_empty())
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn vars_override_defaults_and_bad_values_are_ignored() {
        let vars: HashMap<&str, &str> = HashMap::from([
            ("CRUCIBLE_MAX_ATTEMPTS", "50"),
            ("CRUCIBLE_CALL_TIMEOUT_MS", " 2500 "),
            ("CRUCIBLE_FAULT_DELIVER", "0.3"),
            ("CRUCIBLE_FAULT_ACK", "1.5"),
            ("CRUCIBLE_LANES", "many"),
            ("CRUCIBLE_FAULT_TARGETS", " Bank.view:Payments/ ,, Bank.agg:"),
            ("CRUCIBLE_HOLD_TIMEOUT_MS", "2000"),
        ]);
        let config = Config::from_vars(|name| vars.get(name).map(|v| v.to_string()));
        assert_eq!(config.limits.max_attempts, 50);
        assert_eq!(config.limits.hold_timeout, 2_000);
        assert_eq!(config.limits.lanes, 6);
        assert_eq!(config.call_timeout, Duration::from_millis(2500));
        let targets = vec!["Bank.view:Payments/".to_string(), "Bank.agg:".to_string()];
        assert_eq!(config.faults, Faults { fail_delivery: 0.3, lose_ack: 0.0, targets });
        assert!(config.faults.aimed_at("Bank.view:Payments/p1"));
        assert!(!config.faults.aimed_at("Bank.view:AccountSummary/a1"));
        assert!(Faults::default().aimed_at("anything"));
        assert_eq!(Config::from_vars(|_| None), Config::default());
    }
}
