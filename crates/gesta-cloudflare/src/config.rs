use std::{str::FromStr, time::Duration};

use gesta_host::{Limits, watch::MAX_AGE_RANGE};
use worker::Env;

/// Runtime settings. Token keys are Worker secrets read by the front. Other settings are optional vars.
///
/// | var | default | what it sets |
/// |---|---|---|
/// | `GESTA_TOKEN_KEY` | required | Worker secret: 32 random bytes as unpadded base64url, unique to this deployment, for signing consistency tokens |
/// | `GESTA_TOKEN_OLDER` | none | Worker secret: comma-separated additional verification keys in the same format, for rolling a signer |
/// | `GESTA_VAULT_NAMESPACE` | coordinator id | namespace generation for rotation evidence, set by provisioning |
/// | `GESTA_VAULT_FRESH` | unset | `1` only when provisioning a new namespace with holder indexing from its first key. Never set this on an existing namespace |
/// | `GESTA_CALL_TIMEOUT_MS` | 10000 | per call to an object (front → object, object → object) |
/// | `GESTA_DRAIN_BUDGET_MS` | 10000 | how long one alarm keeps draining before handing over to the next |
/// | `GESTA_MAX_ATTEMPTS` | 10 | deliveries before a message is dead-lettered |
/// | `GESTA_BASE_BACKOFF_MS` / `GESTA_MAX_BACKOFF_MS` | 1000 / 300000 | retry backoff |
/// | `GESTA_PROJECTION_OUTAGE_MS` | 60000 | how long a projection store must be unavailable before its lane reports an outage on a failed retry. `0` reports the first unavailable result. Retries do not change |
/// | `GESTA_STATE_WORKER_DIR` | unset | native `state init` only: build a local state Worker crate instead of the matching published version. For development from a checkout. Not a Worker binding |
/// | `GESTA_LANES` / `GESTA_ROWS_PER_LANE` | 6 / 128 | drain fan-out and batch size |
/// | `GESTA_RECEIPT_RETENTION_MS` | 2592000000 (30 days) | how long receipts are kept: a command resent within it returns the original receipt, after it is decided again; never less than the outbox retry window plus an hour |
/// | `GESTA_STORAGE_BUDGET` | 9000000000 | bytes an object may store; at the budget it refuses commands and deliveries with 507 (retried later without counting attempts) until archiving makes room |
/// | `GESTA_MAX_COMMIT_BYTES` | 500000000 | most storage one commit may add (its events, receipt and outbox messages, with their indexes); a larger one is refused with 413. With the budget, it must stay under the platform's 10 GB |
/// | `GESTA_ARCHIVE_KEEP` | 1000 | with an archive: history rows (events, a view's inbox) an object keeps locally; it archives a segment once it has a whole one more; above 70% of the storage budget, at once and these rows too |
/// | `GESTA_SEGMENT_ROWS` / `GESTA_SEGMENT_BYTES` | 10000 / 16000000 | most rows and bytes in one archive segment or history page; a longer (or archived) history is refolded in the background |
/// | `GESTA_REFOLD_PAGES` | 16 | history pages a background refold folds per alarm |
/// | `GESTA_COMPACT_ROWS` | 1000 | events a compaction hands to its keeper, and then removes, at a time |
/// | `GESTA_DISCOVER_ROWS` | 1000 | history rows one backfill discovery step routes; discovery also pauses while a view key or projection it fills has this many messages pending |
/// | `GESTA_FEED_PAGE` | 100 | backfill of a view not keyed by source: events of a key's share a source pushes during discovery; the key pulls the rest, this many per pull |
/// | `GESTA_MERGE_ROWS` | 200 | buffered events a merging view key applies per step |
/// | `GESTA_KEY_CACHE_MS` | 60000 | with a vault: how long an object keeps a named subject's key for sealing after fetching it from the subject's key object; a command sealing under a subject forgotten meanwhile is accepted until it expires (its value never opens). `0` fetches the key for every command. Reveals never use it |
/// | `GESTA_HOLD_TIMEOUT_MS` | 10000 | how long a decision's participant keeps its intent before asking the primary for the outcome; it asks again each time this passes until it has one. No clock decides an outcome: this only sets when a participant asks |
/// | `GESTA_READ_WAIT_MS` | 5000 | how long a read after a consistency token waits for the view key to catch up (at most 30000); a watch opened with `after` waits as long |
/// | `GESTA_WATCH_MAX_SOCKETS` | 1000 | WebSockets one object holds open for watches; past it, a watch is refused with 503 and `Retry-After: 1`. Each relay of a view key ([`gesta_core::ViewBuilder::relays`]) holds as many |
/// | `GESTA_WATCH_MAX_AGE_MS` | 3600000 (1 h) | how long a watch stays open before it closes with `4001` `reauthorize`, so its client passes the Worker's checks again and resumes from its cursor; 1000 to 86400000. Sockets due within a tenth of it close together |
/// | `GESTA_PUSH_MS` | 2000 | how long a view key waits for one relay to take its state, and a split view's partition for its root; a push that fails is tried again after the lanes' backoff |
/// | `GESTA_FAULT_DELIVER` / `GESTA_FAULT_ACK` | 0 / 0 | chaos testing only: probability that a lane delivery fails before sending, or that its acknowledgement is lost after the target applied it |
/// | `GESTA_FAULT_OVERLOAD` | 0 | chaos testing only: probability that a lane delivery is refused as if its target were overloaded: no attempt is counted |
/// | `GESTA_FAULT_TARGETS` | (every lane) | chaos testing only: comma-separated prefixes of target names (`Bank.view:Payments/`) whose lanes the faults above reach |
/// | `GESTA_ROW_LOG` | (off) | log one line per object call that wrote rows (`{"gesta":"rows",…}`), for measuring a run; any value but empty, `0` or `false` turns it on. `dev` turns it on |
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub limits: Limits,
    pub call_timeout: Duration,
    pub drain_budget: Duration,
    pub read_wait: Duration,
    /// How long one push to a relay, or one report to a root, may take.
    pub push_timeout: Duration,
    pub faults: Faults,
    /// Log one line per object call that wrote rows (`GESTA_ROW_LOG`).
    pub row_log: bool,
}

/// The longest a read after a token may wait.
pub const MAX_READ_WAIT: Duration = Duration::from_secs(30);

/// Injected transport faults, for chaos tests. Each is a probability in `0.0..=1.0`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Faults {
    pub fail_delivery: f64,
    pub lose_ack: f64,
    /// The target refuses the delivery as an overloaded object does.
    pub overloaded: f64,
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
            push_timeout: Duration::from_secs(2),
            faults: Faults::default(),
            row_log: false,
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
            lanes: parse(&read, "GESTA_LANES").unwrap_or(defaults.limits.lanes),
            rows_per_lane: parse(&read, "GESTA_ROWS_PER_LANE")
                .unwrap_or(defaults.limits.rows_per_lane),
            max_attempts: parse(&read, "GESTA_MAX_ATTEMPTS")
                .unwrap_or(defaults.limits.max_attempts),
            base_backoff: parse(&read, "GESTA_BASE_BACKOFF_MS")
                .unwrap_or(defaults.limits.base_backoff),
            max_backoff: parse(&read, "GESTA_MAX_BACKOFF_MS")
                .unwrap_or(defaults.limits.max_backoff),
            projection_outage: parse(&read, "GESTA_PROJECTION_OUTAGE_MS")
                .unwrap_or(defaults.limits.projection_outage),
            receipt_retention: parse(&read, "GESTA_RECEIPT_RETENTION_MS")
                .unwrap_or(defaults.limits.receipt_retention),
            storage_budget: parse(&read, "GESTA_STORAGE_BUDGET")
                .unwrap_or(defaults.limits.storage_budget),
            max_commit_bytes: parse(&read, "GESTA_MAX_COMMIT_BYTES")
                .unwrap_or(defaults.limits.max_commit_bytes),
            archive_keep: parse(&read, "GESTA_ARCHIVE_KEEP")
                .unwrap_or(defaults.limits.archive_keep),
            segment_rows: parse(&read, "GESTA_SEGMENT_ROWS")
                .unwrap_or(defaults.limits.segment_rows),
            segment_bytes: parse(&read, "GESTA_SEGMENT_BYTES")
                .unwrap_or(defaults.limits.segment_bytes),
            refold_pages: parse(&read, "GESTA_REFOLD_PAGES")
                .unwrap_or(defaults.limits.refold_pages),
            compact_rows: parse(&read, "GESTA_COMPACT_ROWS")
                .unwrap_or(defaults.limits.compact_rows),
            discover_rows: parse(&read, "GESTA_DISCOVER_ROWS")
                .unwrap_or(defaults.limits.discover_rows),
            feed_page: parse(&read, "GESTA_FEED_PAGE").unwrap_or(defaults.limits.feed_page),
            merge_rows: parse(&read, "GESTA_MERGE_ROWS").unwrap_or(defaults.limits.merge_rows),
            key_cache: parse(&read, "GESTA_KEY_CACHE_MS").unwrap_or(defaults.limits.key_cache),
            hold_timeout: parse(&read, "GESTA_HOLD_TIMEOUT_MS")
                .unwrap_or(defaults.limits.hold_timeout),
            watch_max_sockets: parse(&read, "GESTA_WATCH_MAX_SOCKETS")
                .unwrap_or(defaults.limits.watch_max_sockets),
            watch_max_age: parse(&read, "GESTA_WATCH_MAX_AGE_MS")
                .filter(|age| MAX_AGE_RANGE.contains(age))
                .unwrap_or(defaults.limits.watch_max_age),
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
            call_timeout: millis("GESTA_CALL_TIMEOUT_MS", defaults.call_timeout),
            drain_budget: millis("GESTA_DRAIN_BUDGET_MS", defaults.drain_budget),
            read_wait: millis("GESTA_READ_WAIT_MS", defaults.read_wait).min(MAX_READ_WAIT),
            push_timeout: millis("GESTA_PUSH_MS", defaults.push_timeout),
            faults: Faults {
                fail_delivery: probability("GESTA_FAULT_DELIVER"),
                lose_ack: probability("GESTA_FAULT_ACK"),
                overloaded: probability("GESTA_FAULT_OVERLOAD"),
                targets: read("GESTA_FAULT_TARGETS")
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
            row_log: read("GESTA_ROW_LOG").is_some_and(|value| {
                let value = value.trim();
                !value.is_empty() && value != "0" && !value.eq_ignore_ascii_case("false")
            }),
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
            ("GESTA_MAX_ATTEMPTS", "50"),
            ("GESTA_CALL_TIMEOUT_MS", " 2500 "),
            ("GESTA_FAULT_DELIVER", "0.3"),
            ("GESTA_FAULT_ACK", "1.5"),
            ("GESTA_LANES", "many"),
            ("GESTA_FAULT_TARGETS", " Bank.view:Payments/ ,, Bank.agg:"),
            ("GESTA_HOLD_TIMEOUT_MS", "2000"),
            ("GESTA_PROJECTION_OUTAGE_MS", "0"),
        ]);
        let config = Config::from_vars(|name| vars.get(name).map(|v| v.to_string()));
        assert_eq!(config.limits.max_attempts, 50);
        assert_eq!(config.limits.hold_timeout, 2_000);
        assert_eq!(config.limits.projection_outage, 0);
        assert_eq!(config.limits.lanes, 6);
        assert_eq!(config.call_timeout, Duration::from_millis(2500));
        let targets = vec!["Bank.view:Payments/".to_string(), "Bank.agg:".to_string()];
        assert_eq!(config.faults, Faults { fail_delivery: 0.3, targets, ..Faults::default() });
        assert!(config.faults.aimed_at("Bank.view:Payments/p1"));
        assert!(!config.faults.aimed_at("Bank.view:AccountSummary/a1"));
        assert!(Faults::default().aimed_at("anything"));
        assert_eq!(Config::from_vars(|_| None), Config::default());
    }

    #[test]
    fn watch_limits_come_from_vars_and_a_max_age_out_of_range_is_ignored() {
        let vars: HashMap<&str, &str> =
            HashMap::from([("GESTA_WATCH_MAX_SOCKETS", "50"), ("GESTA_WATCH_MAX_AGE_MS", "60000")]);
        let config = Config::from_vars(|name| vars.get(name).map(|v| v.to_string()));
        assert_eq!(config.limits.watch_max_sockets, 50);
        assert_eq!(config.limits.watch_max_age, 60_000);
        for age in ["999", "86400001"] {
            let config =
                Config::from_vars(|name| (name == "GESTA_WATCH_MAX_AGE_MS").then(|| age.into()));
            assert_eq!(config.limits.watch_max_age, Limits::default().watch_max_age, "{age}");
        }
        let edges = ["1000", "86400000"];
        for (age, expected) in edges.into_iter().zip([1_000, 86_400_000]) {
            let config =
                Config::from_vars(|name| (name == "GESTA_WATCH_MAX_AGE_MS").then(|| age.into()));
            assert_eq!(config.limits.watch_max_age, expected);
        }
    }

    #[test]
    fn the_row_log_is_off_unless_a_var_turns_it_on() {
        let cases = [
            ("1", true),
            ("yes", true),
            (" true ", true),
            ("", false),
            (" ", false),
            ("0", false),
            ("false", false),
            ("FALSE", false),
        ];
        for (value, on) in cases {
            let config = Config::from_vars(|name| (name == "GESTA_ROW_LOG").then(|| value.into()));
            assert_eq!(config.row_log, on, "{value:?}");
        }
        assert!(!Config::default().row_log);
    }
}
