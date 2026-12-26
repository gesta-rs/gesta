use super::*;
use gesta_core::{Aggregate, Command, Cx, Envelope, Event, Handles, View, ViewOf, When};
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
