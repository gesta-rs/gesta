//! The happens-before oracle: causality recorded from the transactions memory runs, never from
//! marks, so it can check what marks promise ([`crate::Memory::causes`]).
//!
//! An event's causes are what its commit followed:
//!
//! - the earlier events of the same commit;
//! - the command, timer or local step that caused the commit, and its causes;
//! - for a command a policy sent, the event the policy applied, and its causes;
//! - for a command a saga sent, every step the saga took before it (a saga's steps are causally
//!   ordered), and for an outcome, the events the answered command recorded.
//!
//! An aggregate's earlier, separate commits are not causes of a later one: marks follow chains
//! of messages, and the aggregate keeps none between commits. A view key applies events of one
//! stream in order anyway.

use std::collections::{BTreeMap, BTreeSet};

/// An event: its stream (`Aggregate/id`) and seq.
pub type EventId = (String, u64);

/// A set of causes.
pub type Causes = BTreeSet<EventId>;

/// What one traced transaction did, read from the object's database.
pub(crate) struct Traced {
    /// The stream and the seqs it committed (aggregates).
    pub committed: Option<(String, Vec<u64>)>,
    /// The outbox rows it staged.
    pub staged: Vec<i64>,
    /// Whether a saga's record changed: a step.
    pub stepped: bool,
}

#[derive(Default)]
pub(crate) struct Oracle {
    /// Each event's causes.
    events: BTreeMap<EventId, Causes>,
    /// What each staged outbox row follows, by (object, row id).
    rows: BTreeMap<(String, i64), Causes>,
    /// What each saga's steps follow so far.
    sagas: BTreeMap<String, Causes>,
    /// What a command row's outcome follows: the row and the events the command recorded.
    replies: BTreeMap<(String, i64), Causes>,
}

impl Oracle {
    /// `event` and its causes: what a delivery of it carries.
    pub fn through(&self, event: &EventId) -> Causes {
        let mut causes = self.events.get(event).cloned().unwrap_or_default();
        causes.insert(event.clone());
        causes
    }

    pub fn causes(&self, event: &EventId) -> Causes {
        self.events.get(event).cloned().unwrap_or_default()
    }

    /// What outbox row `id` of `object` follows.
    pub fn row(&self, object: &str, id: i64) -> Causes {
        self.rows.get(&(object.to_string(), id)).cloned().unwrap_or_default()
    }

    pub fn reply(&self, object: &str, id: i64) -> Causes {
        self.replies.get(&(object.to_string(), id)).cloned().unwrap_or_default()
    }

    /// Command row `id` of `object` was answered: its outcome follows `causes`.
    pub fn answered(&mut self, object: &str, id: i64, causes: Causes) {
        self.replies.insert((object.to_string(), id), causes);
    }

    /// Row `id` of `object` follows `causes` (an outcome staged for a saga).
    pub fn stage(&mut self, object: &str, id: i64, causes: Causes) {
        self.rows.insert((object.to_string(), id), causes);
    }

    /// Row `id` of `object` is gone.
    pub fn delivered(&mut self, object: &str, id: i64) {
        let key = (object.to_string(), id);
        self.rows.remove(&key);
        self.replies.remove(&key);
    }

    /// Record a transaction of `object` (a `saga` or not) that received `input` and did
    /// `traced`.
    pub fn record(&mut self, object: &str, saga: bool, input: &Causes, traced: Traced) {
        let mut out = input.clone();
        if let Some((stream, seqs)) = traced.committed {
            for seq in seqs {
                let id = (stream.clone(), seq);
                self.events.insert(id.clone(), out.clone());
                out.insert(id);
            }
        }
        if saga {
            let steps = self.sagas.entry(object.to_string()).or_default();
            if traced.stepped || !traced.staged.is_empty() {
                steps.extend(input.iter().cloned());
            }
            out = steps.clone();
        }
        for id in traced.staged {
            self.rows.insert((object.to_string(), id), out.clone());
        }
    }
}
