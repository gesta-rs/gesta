use super::*;
use gesta_core::{Aggregate, Command, Cx, Envelope, Event, Handles, View, ViewOf, When};
use gesta_host::observe::{EntryClass, LaneFamily, LocalKind};
use serde::{Deserialize, Serialize};
use serde_json::json;

struct Clock;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Tick {
    again: bool,
}

impl Command for Tick {
    const NAME: &'static str = "Tick";
    type Reply = ();
    type Rejection = ();
}

impl Event for Tick {
    fn kind(&self) -> &'static str {
        "Tick"
    }
}

impl Aggregate for Clock {
    const NAME: &'static str = "Clock";
    type State = u64;
    type Event = Tick;
    fn initial() -> u64 {
        0
    }
    fn evolve(n: &mut u64, _: &Tick) {
        *n += 1;
    }
}

impl Handles<Tick> for Clock {
    fn decide(_: &u64, tick: &Tick, cx: &Cx<'_>) -> Result<Vec<Tick>, ()> {
        if tick.again {
            cx.schedule_self(When::After(10), Tick { again: false });
        }
        Ok(vec![tick.clone()])
    }
    fn reply(_: &u64, _: &[Tick]) {}
}

struct Heard;
impl View for Heard {
    const NAME: &'static str = "Heard";
    type State = Vec<bool>;
    fn initial(_: &str) -> Vec<bool> {
        Vec::new()
    }
}
impl ViewOf<Clock> for Heard {
    fn evolve(values: &mut Vec<bool>, e: &Envelope<Tick>) {
        values.push(e.event.again);
    }
}

fn clock() -> (Memory, Address, String) {
    let model = Model::builder("Wake")
        .aggregate::<Clock>(|a| a.handles::<Tick>())
        .view::<Heard>(|v| v.of::<Clock>().keyed_by_source())
        .build()
        .unwrap();
    let address = Address::aggregate("Clock", "a");
    let name = model.object_name(&address);
    (Memory::new(model), address, name)
}

fn tick(id: &str, again: bool) -> CommandRequest {
    CommandRequest {
        command: "Tick".into(),
        payload: json!({ "again": again }),
        meta: SendMeta { command_id: id.into(), ..Default::default() },
    }
}

fn heard(memory: &Memory) -> Json {
    memory.read(&Address::view("Heard", "a")).unwrap().state
}

fn archiving_clock() -> (Memory, Address, String) {
    let model = Model::builder("Wake")
        .archive(gesta_core::Binding::new("ARCHIVE"))
        .aggregate::<Clock>(|a| a.handles::<Tick>())
        .build()
        .unwrap();
    let address = Address::aggregate("Clock", "a");
    let name = model.object_name(&address);
    let memory = Memory::new(model).with_observations();
    memory.set_limits(Limits { archive_keep: 0, segment_rows: 2, ..Limits::default() }).unwrap();
    (memory, address, name)
}

#[test]
fn a_lost_put_reports_retry_but_only_the_committed_seal_counts_items() {
    let (memory, address, _) = archiving_clock();
    let steps = || {
        memory
            .take_observations()
            .into_iter()
            .filter_map(|r| match r.fact {
                Fact::Progress { job: Job::Archive, outcome, items, .. } => Some((outcome, items)),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    memory.send(&address, &tick("one", false)).unwrap();
    memory.alarm(&address).unwrap();
    assert!(steps().is_empty());

    memory.send(&address, &tick("two", false)).unwrap();
    memory.set_archive_faults(ArchiveFaults { lose_put: 1.0, ..Default::default() });
    memory.alarm(&address).unwrap();
    assert_eq!(memory.archive_writes(), 1);
    assert!(memory.segments(&address).unwrap().is_empty());
    let failed = steps();
    assert!(failed.contains(&(Outcome::Retrying, None)));
    assert!(failed.iter().all(|(_, items)| items.is_none()));

    memory.alarm(&address).unwrap();
    assert!(steps().is_empty());
    memory.set_archive_faults(ArchiveFaults::default());
    memory.settle().unwrap();
    assert_eq!(memory.segments(&address).unwrap()[0].count, 2);
    assert_eq!(
        steps().into_iter().filter(|(_, n)| n.is_some()).collect::<Vec<_>>(),
        [(Outcome::Succeeded, Some(2))]
    );
}

#[test]
fn discovery_counts_the_committed_pages_and_not_the_wait_for_delivery() {
    let (memory, address, _) = archiving_clock();
    memory.set_limits(Limits { discover_rows: 1, ..Limits::default() }).unwrap();
    memory.send(&address, &tick("one", false)).unwrap();
    memory.send(&address, &tick("two", false)).unwrap();
    memory.upgrade(
        Model::builder("Wake")
            .archive(gesta_core::Binding::new("ARCHIVE"))
            .aggregate::<Clock>(|a| a.handles::<Tick>())
            .view::<Heard>(|v| v.of::<Clock>().keyed_by_source())
            .build()
            .unwrap(),
    );
    memory.touch(&address).unwrap();
    memory.settle().unwrap();
    assert_eq!(heard(&memory), json!([false, false]));
    let steps: Vec<_> = memory
        .take_observations()
        .into_iter()
        .filter_map(|r| match r.fact {
            Fact::Progress { job: Job::Discover, outcome, items, .. } => Some((outcome, items)),
            _ => None,
        })
        .collect();
    assert!(steps.contains(&(Outcome::Deferred, None)));
    assert_eq!(steps.into_iter().filter_map(|(_, n)| n).sum::<u64>(), 2);
}

#[test]
fn a_rolled_back_seal_loses_the_page_count_not_the_failure() {
    let (memory, address, name) = archiving_clock();
    memory.send(&address, &tick("one", false)).unwrap();
    memory.send(&address, &tick("two", false)).unwrap();
    let mut inner = memory.inner.borrow_mut();
    let slot = inner.slot(&name).unwrap();
    let plan = slot.tx(|db, object| object.plan_archive(db, EPOCH)).unwrap().unwrap();
    let failed = slot.tx::<()>(|db, object| {
        object.seal_segment(db, &plan.segment, EPOCH)?;
        Err(HostError::Sql(gesta_host::SqlError("rollback".into())))
    });
    assert!(failed.is_err());
    drop(inner);
    assert!(memory.segments(&address).unwrap().is_empty());
    let records = memory.take_observations();
    assert!(records.iter().any(|r| matches!(
        r.fact,
        Fact::Progress { job: Job::Archive, outcome: Outcome::Unavailable, items: None, .. }
    )));
    assert!(
        !records
            .iter()
            .any(|r| matches!(r.fact, Fact::Progress { job: Job::Archive, items: Some(_), .. }))
    );
}

#[test]
fn a_receipt_retry_and_id_reuse_are_not_new_acceptances() {
    let (memory, address, _) = clock();
    let memory = memory.with_observations();
    for again in [false, false, true] {
        pollster::block_on(gesta_host::Domain::command(
            &memory,
            &address,
            &tick("private-command", again),
        ))
        .unwrap();
    }
    let records = memory.take_observations();
    let calls: Vec<_> = records
        .iter()
        .filter_map(|record| {
            let Fact::Operation { target, operation, outcome, .. } = record.fact else {
                return None;
            };
            assert_eq!(record.at, EPOCH);
            assert_eq!(operation, Operation::Command);
            assert_eq!(target.unwrap().name(), "Clock");
            Some(outcome)
        })
        .collect();
    assert_eq!(calls, [Outcome::Accepted, Outcome::Duplicate, Outcome::IdReused]);
    let commits: Vec<_> = records
        .iter()
        .filter_map(|record| match record.fact {
            Fact::Commit { events, bytes, .. } => Some((events, bytes)),
            _ => None,
        })
        .collect();
    assert!(matches!(commits.as_slice(), [(1, Some(_))]), "{commits:?}");
    assert_eq!(memory.read(&address).unwrap().version, 1);
    assert!(!format!("{records:?}").contains("private-command"));
}

#[test]
fn commit_before_notification_keeps_the_wake_and_receipt() {
    let (memory, address, name) = clock();
    let request = tick("first", true);
    let mut inner = memory.inner.borrow_mut();
    let slot = inner.slot(&name).unwrap();
    let committed = slot.commit(|db, o| o.handle(db, &request, EPOCH)).unwrap();
    assert!(committed.wrote);
    // Lose the reply and skip publish entirely. Drop the live object before dispatch.
    inner.evict(&name).unwrap();
    drop(inner);
    memory.run_registered_for(10).unwrap();
    assert_eq!(heard(&memory), json!([true, false]));
    let CommandResponse::Accepted { receipt } = memory.send(&address, &request).unwrap() else {
        panic!()
    };
    assert!(receipt.duplicate);
}

#[test]
fn failed_commit_and_failed_arm_leave_the_previous_wake() {
    for fail_commit in [false, true] {
        let (memory, address, name) = clock();
        memory.send(&address, &tick("first", true)).unwrap();
        memory.run_registered_for(0).unwrap();
        let memory = memory.with_observations();
        let mut inner = memory.inner.borrow_mut();
        let slot = inner.slot(&name).unwrap();
        let before = slot.alarm;
        let failed = slot.tx(|db, object| {
            let applied = object.handle(db, &tick("lost", false), EPOCH)?;
            assert_eq!(applied.alarm, Some(EPOCH));
            if fail_commit {
                // SQLite has already rolled back when the wrapper attempts COMMIT.
                db.rollback()?;
                Ok(applied)
            } else {
                Err(HostError::Sql(gesta_host::SqlError("arm refused".into())))
            }
        });
        assert!(matches!(failed, Err(HostError::Sql(_))));
        assert_eq!(slot.alarm, before);
        drop(inner);
        let records = memory.take_observations();
        assert!(
            records
                .iter()
                .any(|r| matches!(r.fact, Fact::Write { outcome: Outcome::Unavailable, .. }))
        );
        assert!(
            !records.iter().any(|r| matches!(r.fact, Fact::Commit { .. } | Fact::Warning { .. }))
        );
        memory.run_registered_for(10).unwrap();
        assert_eq!(heard(&memory), json!([true, false]));
        let CommandResponse::Accepted { receipt } =
            memory.send(&address, &tick("lost", false)).unwrap()
        else {
            panic!()
        };
        assert!(!receipt.duplicate);
    }
}

#[test]
fn a_full_slot_reports_the_budget_check_but_no_append() {
    let (memory, address, _) = clock();
    memory.send(&address, &tick("first", false)).unwrap();
    let memory = memory.with_observations();
    memory.set_limits(Limits { storage_budget: 0, ..Limits::default() }).unwrap();
    let error = memory.send(&address, &tick("second", false)).unwrap_err();
    let HostError::StorageFull { size, .. } = error else { panic!("{error:?}") };
    let facts = memory.take_observations();
    assert_eq!(facts.iter().filter(|r| r.fact == Fact::StorageSize(size)).count(), 1);
    assert_eq!(facts.iter().filter(|r| r.fact == Fact::StorageRefused).count(), 1);
    assert!(!facts.iter().any(|r| matches!(r.fact, Fact::Commit { .. })));
    assert_eq!(memory.read(&address).unwrap().version, 1);
}

#[test]
fn a_panic_discards_the_staged_append_before_the_next_turn() {
    let (memory, address, name) = clock();
    let memory = memory.with_observations();
    let failed = memory.inner.borrow_mut().slot(&name).unwrap().tx::<()>(|db, object| {
        object.handle(db, &tick("retry", false), EPOCH)?;
        panic!("private reason")
    });
    assert!(matches!(failed, Err(HostError::Panicked(_))));
    assert_eq!(memory.read(&address).unwrap().version, 0);
    let failed = memory.take_observations();
    assert!(failed.iter().any(|r| matches!(r.fact, Fact::Write { outcome: Outcome::Failed, .. })));
    assert!(!failed.iter().any(|r| matches!(r.fact, Fact::Commit { .. })));
    assert!(!format!("{failed:?}").contains("private reason"));

    memory.send(&address, &tick("retry", false)).unwrap();
    assert_eq!(memory.read(&address).unwrap().version, 1);
    assert_eq!(
        memory
            .take_observations()
            .iter()
            .filter_map(|r| match r.fact {
                Fact::Commit { events, .. } => Some(events),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [1]
    );
}

#[test]
fn a_failed_completion_reports_the_send_and_alarm_but_no_source_progress() {
    let (memory, address, _) = clock();
    memory.send(&address, &tick("tick", false)).unwrap();
    memory
        .object_query(
            &address,
            "CREATE TRIGGER fail_ack BEFORE DELETE ON gesta_outbox
        BEGIN SELECT RAISE(ABORT, 'private completion failure'); END",
        )
        .unwrap();
    let memory = memory.with_observations();
    memory.advance(17);
    memory.set_skew(&address, 500);
    assert!(memory.alarm(&address).is_err());
    assert_eq!(heard(&memory), json!([false]));
    let failed = memory.take_observations();
    assert!(
        failed
            .iter()
            .any(|r| matches!(r.fact, Fact::Send { outcome: Outcome::Succeeded, entries: 1, .. }))
    );
    assert!(failed.iter().any(|r| matches!(r.fact, Fact::Drain { outcome: Outcome::Failed, .. })));
    assert!(failed.iter().any(|r| r.fact == Fact::AlarmFailure(AlarmPhase::Drain)));
    assert!(failed.iter().any(|r| matches!(r.fact, Fact::Alarm { outcome: Outcome::Unavailable, lateness: Some(delay), .. } if delay == Duration::from_millis(17))));
    assert!(failed.iter().any(|r| matches!(r.fact, Fact::OutboxLateness { family: LaneFamily::Object, delay } if delay == Duration::from_millis(17))));
    assert!(!failed.iter().any(|r| matches!(r.fact, Fact::Entries { .. } | Fact::Remaining(_))));
    assert!(!format!("{failed:?}").contains("private completion failure"));

    memory.object_query(&address, "DROP TRIGGER fail_ack").unwrap();
    let settled = memory.settle().unwrap();
    assert_eq!(heard(&memory), json!([false]));
    assert_eq!(
        memory
            .take_observations()
            .iter()
            .filter_map(|r| match r.fact {
                Fact::Entries { class: EntryClass::Delivered, count } => Some(count),
                _ => None,
            })
            .sum::<usize>(),
        settled.delivered
    );
    assert_eq!(memory.pending().unwrap(), 0);
}

#[test]
fn explorer_redelivery_and_a_late_reply_count_only_one_acknowledgement() {
    let (memory, address, name) = clock();
    let memory = memory.with_observations();
    memory.send(&address, &tick("tick", false)).unwrap();
    let mut inner = memory.inner.borrow_mut();
    let to = inner.model.object_name(&Address::view("Heard", "a"));
    let lane = inner.slot(&name).unwrap().tx(|db, o| o.plan_lane(db, EPOCH, &to)).unwrap().unwrap();
    let outstanding =
        inner.slot(&name).unwrap().tx(|db, o| o.pending(db).map(Applied::new)).unwrap();
    let late = inner.deliver_lane(&name, &lane);
    inner.deliver_step(&name, &to, Some(Fault::CrashAfter)).unwrap();
    inner.deliver_step(&name, &to, None).unwrap();
    let summary = inner.complete(&name, &[late], EPOCH).unwrap();
    inner.observed_drain(&name, summary);
    drop(inner);
    assert_eq!(heard(&memory), json!([false]));
    let records = memory.take_observations();
    assert_eq!(
        records.iter().filter(|r| matches!(r.fact, Fact::Send { entries: 1, .. })).count(),
        3
    );
    assert_eq!(
        records
            .iter()
            .filter_map(|r| match r.fact {
                Fact::Entries { class: EntryClass::Delivered, count } => Some(count),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [1]
    );
    assert_eq!(memory.pending().unwrap(), outstanding - 1);
    assert_eq!(records.iter().filter(|r| r.fact == Fact::Remaining(outstanding - 1)).count(), 2);
}

#[test]
fn a_timer_measures_the_deadline_left_on_disk_after_eviction() {
    for failure in [
        None,
        Some(HostError::Held { object: "busy".into() }),
        Some(HostError::Sql(gesta_host::SqlError("storage".into()))),
    ] {
        let (memory, address, name) = clock();
        let memory = memory.with_observations();
        memory.send(&address, &tick("first", true)).unwrap();
        memory.run_registered_for(0).unwrap();
        memory.advance(10);
        if let Some(error) = &failure {
            let mut inner = memory.inner.borrow_mut();
            let now = inner.now;
            let slot = inner.slot(&name).unwrap();
            let lane = slot.object.due_local(&slot.db, now).unwrap().remove(0);
            slot.tx(|db, o| o.local_failed(db, &lane, error, now)).unwrap();
            let attempts =
                ints(&slot.db, "SELECT attempts FROM gesta_outbox WHERE lane = ?1", &[lane.into()]);
            assert_eq!(attempts, [i64::from(error.defer().is_none())]);
            inner.now = slot.alarm.unwrap();
        }
        memory.evict(&address).unwrap();
        memory.advance(7);
        memory.alarm(&address).unwrap();
        assert_eq!(memory.read(&address).unwrap().version, 2);
        let records = memory.take_observations();
        let dispatches: Vec<_> = records
            .iter()
            .filter_map(|r| match r.fact {
                Fact::Dispatch { kind: LocalKind::Timer, delay, original_deadline } => {
                    Some((delay, original_deadline))
                }
                _ => None,
            })
            .collect();
        assert_eq!(dispatches, [(Duration::from_millis(7), failure.is_none())]);
        let outcomes: Vec<_> = records
            .iter()
            .filter_map(|r| match r.fact {
                Fact::Local { kind: LocalKind::Timer, outcome } => Some(outcome),
                _ => None,
            })
            .collect();
        match failure {
            None => assert_eq!(outcomes, [Outcome::Succeeded]),
            Some(HostError::Held { .. }) => {
                assert_eq!(outcomes, [Outcome::Deferred, Outcome::Succeeded])
            }
            Some(_) => assert_eq!(outcomes, [Outcome::Retrying, Outcome::Succeeded]),
        }
    }
}

#[test]
fn a_crash_before_dispatch_interrupts_the_alarm_without_charging_a_timer() {
    let (memory, address, _) = clock();
    memory.send(&address, &tick("first", true)).unwrap();
    memory.run_registered_for(0).unwrap();
    let memory = memory.with_observations();
    memory.crash_at(memory.steps(), Crash::Before);
    memory.advance(10);
    memory.alarm(&address).unwrap();
    let records = memory.take_observations();
    assert!(records.iter().any(|r| r.fact == Fact::AlarmFailure(AlarmPhase::Background)));
    assert!(
        records.iter().any(|r| matches!(r.fact, Fact::Alarm { outcome: Outcome::Cancelled, .. }))
    );
    assert!(!records.iter().any(|r| matches!(r.fact, Fact::Dispatch { .. } | Fact::Local { .. })));
    memory.run_registered_for(0).unwrap();
    assert_eq!(heard(&memory), json!([true, false]));
}

#[test]
fn lost_invocation_and_returned_failure_charge_different_attempts() {
    for lost_invocation in [true, false] {
        let (memory, address, name) = clock();
        memory.send(&address, &tick("first", true)).unwrap();
        let mut inner = memory.inner.borrow_mut();
        let slot = inner.slot(&name).unwrap();
        let fired = slot.alarm.take().unwrap();
        let plan = slot.tx(|db, o| o.plan_drain(db, fired)).unwrap();
        let mut reports = Vec::new();
        for lane in &plan.lanes {
            let report = inner.deliver_lane(&name, lane);
            assert!(report.failure.is_none());
            reports.push(LaneReport::failed(lane, "reply lost", true));
        }
        drop(inner);
        memory.send(&address, &tick("second", false)).unwrap();
        let mut inner = memory.inner.borrow_mut();
        if lost_invocation {
            inner.evict(&name).unwrap();
            // Only an interrupted invocation is redelivered, not every evicted object.
            inner.run_alarm(&name).unwrap();
        } else {
            let summary = inner.complete(&name, &reports, fired).unwrap();
            assert!(summary.retrying > 0);
        }
        drop(inner);
        memory.run_registered_for(10).unwrap();
        assert_eq!(
            heard(&memory),
            if lost_invocation { json!([true, false, false]) } else { json!([true]) }
        );
        memory.run_registered_for(1000).unwrap();
        assert_eq!(heard(&memory), json!([true, false, false]));
    }
}
