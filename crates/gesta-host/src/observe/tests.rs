use super::*;
use crate::{DeadLetter, NotErased};

#[test]
fn dropping_a_pending_call_cancels_once_without_reclassifying_a_finished_call() {
    let mut outcomes = Vec::new();
    let task = async {
        let scope = Scope::begin(|outcome| outcomes.push(outcome));
        std::future::pending::<()>().await;
        scope.finish(Outcome::Succeeded);
    };
    assert!(crate::projections::ready(task).is_none());
    Scope::begin(|outcome| outcomes.push(outcome)).finish(Outcome::Rejected);
    assert_eq!(outcomes, [Outcome::Cancelled, Outcome::Rejected]);
}

fn samples(fact: Fact) -> Vec<(Metric, Value)> {
    let mut samples = vec![];
    fact.measurements(|metric, value| samples.push((metric, value)));
    samples
}

#[test]
fn rescheduling_does_not_recreate_the_original_deadline() {
    let delay = Duration::from_millis(125);
    let dispatch =
        |kind, original_deadline| samples(Fact::Dispatch { kind, delay, original_deadline });
    let current = (Metric::LocalLateness, Value::Seconds(0.125));
    assert_eq!(dispatch(LocalKind::Timer, false), [current]);
    assert_eq!(dispatch(LocalKind::SagaOutcome, true), [current]);
    assert_eq!(
        dispatch(LocalKind::Timer, true),
        [current, (Metric::TimerLateness, Value::Seconds(0.125))]
    );
}

#[test]
fn a_rollup_and_an_unknown_size_do_not_report_an_append_or_a_zero_size() {
    let kind = ObjectKind::Aggregate;
    assert!(samples(Fact::Commit { kind, events: 0, bytes: None }).is_empty());
    assert_eq!(
        samples(Fact::Commit { kind, events: 0, bytes: Some(32) }),
        [(Metric::CommitSize, Value::Integer(32))]
    );
    assert_eq!(samples(Fact::Remaining(0)), [(Metric::OutboxRemaining, Value::Integer(0))]);
}

#[test]
fn committed_counts_do_not_expose_dead_letters_or_retired_targets() {
    let model = Model::builder("Probe").build().unwrap();
    let summary = DrainSummary {
        dead: vec![DeadLetter {
            target: "private-target".into(),
            message: serde_json::json!("private-message"),
            attempts: 3,
            error: "private-error".into(),
        }],
        held: 1,
        not_erased: vec![NotErased {
            projection: "private-projection".into(),
            rewrite: DELETE_REWRITE.into(),
            error: "private-sql".into(),
        }],
        changes: vec![LaneChange { lane: "sink:private-name".into(), change: Change::Stopped }],
        ..DrainSummary::default()
    };
    let mut facts = Vec::new();
    Fact::drain(&model, &summary, |fact| facts.push(fact));
    assert!(!format!("{facts:?}").contains("private-"));
    assert!(facts.contains(&Fact::ErasureRefused { projection: None, delete: true }));
    assert!(facts.contains(&Fact::Entries { class: EntryClass::Held, count: 1 }));
    assert!(facts.contains(&Fact::Entries { class: EntryClass::Dead, count: 1 }));
    assert!(
        !facts.iter().any(|fact| matches!(fact, Fact::Entries { class: EntryClass::Retrying, .. }))
    );
}
