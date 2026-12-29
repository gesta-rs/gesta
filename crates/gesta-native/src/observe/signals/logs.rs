use std::{cell::RefCell, panic::catch_unwind};

use gesta_host::{
    Change,
    observe::{Declared, Fact, Level},
};

use super::labels;

tokio::task_local! {
    static FAILURES: RefCell<Failures>;
}

pub(in crate::observe) async fn pass<F: Future>(work: F) -> F::Output {
    FAILURES.scope(RefCell::default(), work).await
}

pub(in crate::observe) fn discard_pass() {
    let _ = FAILURES.try_with(|pass| pass.borrow_mut().0.clear());
}

// Per alarm, not per object or thread. Only refused erasures can add a group per
// declared name. Emit excess groups immediately rather than suppressing a record.
#[derive(Default)]
struct Failures(Vec<(Fact, u64)>);

impl Failures {
    fn add(&mut self, key: Fact, count: u64) -> bool {
        if let Some((_, total)) = self.0.iter_mut().find(|(fact, _)| *fact == key) {
            *total = total.saturating_add(count);
        } else if self.0.len() < 32 {
            self.0.push((key, count));
        } else {
            return false;
        }
        true
    }
}

impl Drop for Failures {
    fn drop(&mut self) {
        // Also runs on cancellation. A failed subscriber must not be called again
        // while unwinding, or escape into the scheduler during normal finalization.
        let groups = &self.0;
        if !groups.is_empty() && !std::thread::panicking() {
            let _ = catch_unwind(|| {
                for &(fact, count) in groups {
                    if let Some((level, name)) = fact.log() {
                        log(fact, count, level, name);
                    }
                }
            });
        }
    }
}

pub(super) fn emit(fact: Fact) {
    let Some((level, name)) = fact.log() else { return };
    if matches!(fact, Fact::Transition { .. }) {
        log(fact, 1, level, name);
        return;
    }
    // Normalize the delta out of the grouping key. Metrics have already received
    // the original measurement, even when log delivery is deferred.
    let (key, count) = match fact {
        Fact::Warning { kind, count } => (Fact::Warning { kind, count: 1 }, count as u64),
        Fact::Entries { class, count } => (Fact::Entries { class, count: 1 }, count as u64),
        _ => (fact, 1),
    };
    if !FAILURES.try_with(|pass| pass.borrow_mut().add(key, count)).unwrap_or(false) {
        log(fact, count, level, name);
    }
}

// tracing requires static callsite names and levels. Dispatch the host's log
// classification to those callsites without formatting a fact or an error.
fn log(fact: Fact, count: u64, level: Level, name: &'static str) {
    macro_rules! event {
        ($id:literal, $fields:tt) => {
            match level {
                Level::Info => event!(@emit $id, INFO, $fields),
                Level::Warn => event!(@emit $id, WARN, $fields),
                Level::Error => event!(@emit $id, ERROR, $fields),
                _ => (),
            }
        };
        (@emit $id:literal, $severity:ident, { $($fields:tt)* }) => {
            tracing::event!(name: $id, target: "gesta", tracing::Level::$severity,
                message = name, gesta.event = name, gesta.count = count, $($fields)*)
        };
        ([$($id:literal),+], $fields:tt) => {
            match name {
                $($id => event!($id, $fields),)+
                _ => debug_assert!(false, "missing event callsite"),
            }
        };
    }
    match fact {
        Fact::Transition { lane, change, action } => {
            let elapsed = match change {
                Change::Outage { elapsed } | Change::Recovered { elapsed } => Some(elapsed),
                _ => None,
            };
            event!(
                ["gesta.breaker.opened", "gesta.breaker.closed", "gesta.lane.stopped",
                 "gesta.lane.resumed", "gesta.dependency.outage", "gesta.dependency.recovered"],
                {
                    gesta.lane.family = labels::lane_family(lane.family),
                    gesta.projection = labels::projection(lane),
                    gesta.transition = labels::transition(change),
                    gesta.action = action.map(labels::action),
                    gesta.elapsed_ms = elapsed,
                }
            );
        }
        Fact::Warning { kind, .. } => event!(["gesta.protocol.warning", "gesta.schema.repaired"], {
            gesta.warning = labels::warning(kind),
        }),
        Fact::Entries { class, .. } => event!("gesta.delivery.dead_lettered", {
            gesta.entry.class = labels::entry(class),
        }),
        Fact::Local { kind, outcome } => event!("gesta.delivery.dead_lettered", {
            gesta.local.kind = labels::local_kind(kind),
            gesta.outcome = labels::outcome(outcome),
        }),
        Fact::ErasureRefused { projection, delete } => event!("gesta.erasure.refused", {
            gesta.projection = projection.map_or("unknown", Declared::name),
            gesta.erasure.class = labels::erasure(delete),
        }),
        Fact::AlarmFailure(phase) => event!("gesta.alarm.failed", {
            gesta.phase = labels::phase(phase),
        }),
        Fact::StorageRefused => event!("gesta.storage.full", { gesta.refusal = "full" }),
        _ => debug_assert!(false, "missing event fields"),
    }
}
