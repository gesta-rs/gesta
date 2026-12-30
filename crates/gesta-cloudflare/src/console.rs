//! Local console only. Project facts onto an explicit field list, never the protocol value
//! or its Debug representation. The optional test FIFO is independent of the JS sink.

use std::{cell::RefCell, future::poll_fn, pin::pin};

use gesta_host::{
    Change, Resume,
    observe::{AlarmPhase, Declared, Fact, LaneFamily, Level, LocalKind, Warning},
};
use serde_json::{Value, json};
use worker::{
    js_sys,
    wasm_bindgen::{JsCast, JsValue},
};

pub(crate) fn emit(fact: Fact) {
    #[cfg(feature = "local-observe")]
    crate::observe::emit(fact);
    if fact.log().is_none() {
        return;
    }
    if !matches!(fact, Fact::Transition { .. }) {
        let (key, count) = match fact {
            Fact::Warning { kind, count } => (Fact::Warning { kind, count: 1 }, count),
            Fact::Entries { class, count } => (Fact::Entries { class, count: 1 }, count),
            _ => (fact, 1),
        };
        if defer(Issue::Host(key), count) {
            return;
        }
    }
    if let Some((level, fields)) = record(&fact) {
        write(level, fields);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Issue {
    Host(Fact),
    Adapter(&'static str),
}

#[derive(Default)]
struct Failures(Vec<(Issue, usize)>);

impl Failures {
    fn add(&mut self, key: Issue, count: usize) -> bool {
        if let Some((_, total)) = self.0.iter_mut().find(|(issue, _)| *issue == key) {
            *total = total.saturating_add(count);
        } else if self.0.len() < 32 && self.0.try_reserve(1).is_ok() {
            self.0.push((key, count));
        } else {
            return false;
        }
        true
    }

    fn flush(self) {
        for (issue, count) in self.0 {
            let (level, mut fields) = match issue {
                Issue::Host(fact) => {
                    let Some(record) = record(&fact) else { continue };
                    record
                }
                Issue::Adapter(event) => (Level::Error, json!({"event":event})),
            };
            if let Some(fields) = fields.as_object_mut() {
                fields.insert("count".into(), count.into());
            }
            write(level, fields);
        }
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Failures>> = const { RefCell::new(None) };
}

fn defer(issue: Issue, count: usize) -> bool {
    CURRENT.with_borrow_mut(|active| active.as_mut().is_some_and(|f| f.add(issue, count)))
}

// An isolate can poll unrelated calls between awaits. Install the alarm's groups only
// during its own poll and restore the previous scope even on unwind.
struct Poll<'a> {
    groups: &'a mut Option<Failures>,
    previous: Option<Failures>,
}

impl Drop for Poll<'_> {
    fn drop(&mut self) {
        *self.groups = CURRENT.replace(self.previous.take());
    }
}

pub(crate) async fn pass<F: Future>(work: F) -> F::Output {
    let mut groups = Some(Failures::default());
    let mut work = pin!(work);
    let result = poll_fn(|cx| {
        let previous = CURRENT.replace(groups.take());
        let _scope = Poll { groups: &mut groups, previous };
        work.as_mut().poll(cx)
    })
    .await;
    if let Some(groups) = groups {
        groups.flush();
    }
    result
}

fn record(fact: &Fact) -> Option<(Level, Value)> {
    let (level, event) = fact.log()?;
    let mut fields = serde_json::Map::new();
    let mut put = |key: &str, value: Value| {
        fields.insert(key.into(), value);
    };
    put("event", event.into());
    match *fact {
        Fact::Transition { lane, change, action } => {
            put(
                "family",
                match lane.family {
                    LaneFamily::Object => "object",
                    LaneFamily::Sqlite => "sqlite",
                    LaneFamily::Postgres => "postgres",
                    LaneFamily::Sink => "sink",
                    LaneFamily::Keeper => "keeper",
                    LaneFamily::Queue => "queue",
                    LaneFamily::Decision => "decision",
                    _ => "unknown",
                }
                .into(),
            );
            if let Some(projection) = lane.projection {
                put("projection", projection.name().into());
            } else if lane.family == LaneFamily::Sink {
                put("projection", "unknown".into());
            }
            if let Change::Outage { elapsed } | Change::Recovered { elapsed } = change {
                put("elapsed_ms", elapsed.into());
            }
            if let Some(action) = action {
                put(
                    "action",
                    match action {
                        Resume::Replay => "replay",
                        Resume::Skip => "skip",
                    }
                    .into(),
                );
            }
        }
        Fact::Warning { kind, count } => {
            put(
                "kind",
                match kind {
                    Warning::DroppedMarks => "dropped_marks",
                    Warning::ParkExpired => "park_expired",
                    Warning::OversizedParts => "oversized_parts",
                    Warning::UndecidedRecall => "undecided_recall",
                    Warning::RefusedView => "refused_view",
                    Warning::RepairedSchema => "repaired_schema",
                    _ => "unknown",
                }
                .into(),
            );
            put("count", count.into());
        }
        Fact::Entries { count, .. } => put("count", count.into()),
        Fact::Local { kind, .. } => {
            put(
                "kind",
                match kind {
                    LocalKind::Timer => "timer",
                    LocalKind::SagaOutcome => "saga_outcome",
                    _ => "unknown",
                }
                .into(),
            );
        }
        Fact::ErasureRefused { projection, delete } => {
            put("projection", projection.map_or("unknown", Declared::name).into());
            put("operation", if delete { "delete" } else { "rewrite" }.into());
        }
        Fact::AlarmFailure(phase) => {
            put(
                "phase",
                match phase {
                    AlarmPhase::Claim => "claim",
                    AlarmPhase::Drain => "drain",
                    AlarmPhase::Background => "background",
                    AlarmPhase::Handoff => "handoff",
                    _ => "unknown",
                }
                .into(),
            );
        }
        _ => {}
    }
    Some((level, Value::Object(fields)))
}

/// Adapter failures outside the host fact vocabulary carry only a fixed event name.
pub(crate) fn error(event: &'static str) {
    if !defer(Issue::Adapter(event), 1) {
        write(Level::Error, json!({"event":event}));
    }
}

fn write(level: Level, fields: Value) {
    let method = match level {
        Level::Error => "error",
        Level::Warn => "warn",
        _ => "info",
    };
    if let Ok(value) = js_sys::JSON::parse(&fields.to_string()) {
        let _ = call(method, &value);
    }
}

/// The development tally consumes a JSON line rather than a console object.
pub(crate) fn rows(line: &str) {
    let _ = call("log", &JsValue::from_str(line));
}

// Both property access and invocation can throw. Never propagate either exception into
// storage, an alarm handoff, or a caller's future. Do not retry a throwing sink.
fn call(method: &str, value: &JsValue) -> Result<(), JsValue> {
    let console = js_sys::Reflect::get(&js_sys::global(), &JsValue::from_str("console"))?;
    let log = js_sys::Reflect::get(&console, &JsValue::from_str(method))?
        .dyn_into::<js_sys::Function>()?;
    log.call1(&console, value)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use gesta_core::Model;
    use gesta_host::{DeadLetter, DrainSummary, LaneChange, NotErased};

    #[test]
    fn failure_groups_keep_counts_but_never_cross_poll_boundaries() {
        let issue = Issue::Host(Fact::StorageRefused);
        let mut groups = Some(Failures::default());
        for count in [2, 3] {
            let previous = CURRENT.replace(groups.take());
            let _scope = Poll { groups: &mut groups, previous };
            assert!(defer(issue, count));
        }
        assert!(!defer(issue, 10));
        let mut failures = groups.unwrap();
        assert_eq!(failures.0[0].1, 5);
        for i in 1..32 {
            assert!(failures.add(Issue::Host(Fact::Remaining(i)), 1));
        }
        assert!(!failures.add(Issue::Adapter("gesta.keeper.failed"), 1));
        assert!(failures.add(issue, 1));
        assert_eq!(failures.0[0].1, 6);
    }

    #[test]
    fn drain_records_exclude_unknown_names_and_failure_details() {
        let model = Model::builder("Probe").build().unwrap();
        let summary = DrainSummary {
            dead: vec![DeadLetter {
                target: "private-target".into(),
                message: json!("private-body"),
                attempts: 4,
                error: "private-handler".into(),
            }],
            changes: vec![LaneChange {
                lane: "sink:private-name".into(),
                change: Change::Outage { elapsed: 71 },
            }],
            not_erased: vec![NotErased {
                projection: "private-projection".into(),
                rewrite: "private-rewrite".into(),
                error: "private-sql".into(),
            }],
            delivered: 2,
            ..DrainSummary::default()
        };
        let mut logs = Vec::new();
        Fact::drain(&model, &summary, |fact| logs.extend(record(&fact)));
        assert_eq!(
            logs,
            [
                (Level::Error, json!({"event":"gesta.delivery.dead_lettered","count":1})),
                (
                    Level::Warn,
                    json!({"event":"gesta.dependency.outage","family":"sink","projection":"unknown","elapsed_ms":71})
                ),
                (
                    Level::Error,
                    json!({"event":"gesta.erasure.refused","projection":"unknown","operation":"rewrite"})
                ),
            ]
        );
    }

    #[test]
    fn admin_resume_is_distinct_from_automatic_recovery() {
        let model = Model::builder("Probe").build().unwrap();
        let change = LaneChange { lane: "sink:private-name".into(), change: Change::Resumed };
        let resumed = Fact::transition(&model, &change, Some(Resume::Skip));
        assert_eq!(
            record(&resumed),
            Some((
                Level::Info,
                json!({
                    "event":"gesta.lane.resumed", "family":"sink", "projection":"unknown", "action":"skip"
                })
            ))
        );
        let recovered = Fact::transition(
            &model,
            &LaneChange { change: Change::Recovered { elapsed: 321 }, ..change },
            None,
        );
        assert_eq!(
            record(&recovered),
            Some((
                Level::Info,
                json!({
                    "event":"gesta.dependency.recovered", "family":"sink", "projection":"unknown", "elapsed_ms":321
                })
            ))
        );
    }

    #[test]
    fn alarm_handoff_and_committed_warnings_have_distinct_fields() {
        assert_eq!(
            record(&Fact::AlarmFailure(AlarmPhase::Handoff)),
            Some((Level::Error, json!({"event":"gesta.alarm.failed","phase":"handoff"})))
        );
        assert_eq!(
            record(&Fact::Warning { kind: Warning::DroppedMarks, count: 7 }),
            Some((
                Level::Warn,
                json!({"event":"gesta.protocol.warning","kind":"dropped_marks","count":7})
            ))
        );
    }
}
