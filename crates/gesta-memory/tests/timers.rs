//! Durable timers: an aggregate's `schedule_self`, a policy's `schedule` and `cancel`, the local
//! steps that fire them, and time in tests (`settle`, `advance`, `Story::wait`, early timers in
//! the explorer).

use std::{cell::Cell, rc::Rc};

use gesta_core::{
    Address, Aggregate, Command, Cx, Effects, Envelope, Event, Handles, Json, Model, Policy,
    PolicyOf, SendMeta, StreamId, When,
};
use gesta_host::{
    CommandRequest, CommandResponse, Limits,
    observe::{Fact, LocalKind, Operation, Outcome},
};
use gesta_memory::{Bounds, Crash, Explorer, Faults, JournalEntry, Memory, Origin, Story};
use serde::{Deserialize, Serialize};
use serde_json::json;

// ---------------------------------------------------------------------------------------------
// An order that expires unless it is paid, and a policy that reminds its payer.
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum OrderEvent {
    Placed { expires_in: u64 },
    Paid,
    Expired,
    Reminded,
    Nudged { after: u64 },
}

impl Event for OrderEvent {
    fn kind(&self) -> &'static str {
        match self {
            Self::Placed { .. } => "Placed",
            Self::Paid => "Paid",
            Self::Expired => "Expired",
            Self::Reminded => "Reminded",
            Self::Nudged { .. } => "Nudged",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct OrderState {
    placed: bool,
    paid: bool,
    expired: bool,
    reminders: u32,
}

struct Order;

impl Aggregate for Order {
    const NAME: &'static str = "Order";
    type State = OrderState;
    type Event = OrderEvent;

    fn initial() -> OrderState {
        OrderState::default()
    }

    fn evolve(state: &mut OrderState, event: &OrderEvent) {
        match event {
            OrderEvent::Placed { .. } => state.placed = true,
            OrderEvent::Paid => state.paid = true,
            OrderEvent::Expired => state.expired = true,
            OrderEvent::Reminded => state.reminders += 1,
            OrderEvent::Nudged { .. } => {}
        }
    }
}

macro_rules! command {
    ($name:ident { $($field:ident: $ty:ty),* }) => {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        struct $name { $($field: $ty),* }
        impl Command for $name {
            const NAME: &'static str = stringify!($name);
            type Reply = ();
            type Rejection = String;
        }
    };
}

command!(Place { expires_in: u64 });
command!(Pay {});
command!(Expire {});
command!(Remind {});
command!(Nudge { after: u64 });
command!(Refuse {});
command!(Doom {});
command!(Explode {});

impl Handles<Place> for Order {
    fn decide(s: &OrderState, c: &Place, cx: &Cx<'_>) -> Result<Vec<OrderEvent>, String> {
        if s.placed {
            return Err("already placed".into());
        }
        cx.schedule_self(When::After(c.expires_in), Expire {});
        Ok(vec![OrderEvent::Placed { expires_in: c.expires_in }])
    }

    fn reply(_: &OrderState, _: &[OrderEvent]) {}
}

impl Handles<Pay> for Order {
    fn decide(s: &OrderState, _: &Pay, _: &Cx<'_>) -> Result<Vec<OrderEvent>, String> {
        match () {
            _ if s.expired => Err("expired".into()),
            _ if s.paid => Err("already paid".into()),
            _ => Ok(vec![OrderEvent::Paid]),
        }
    }

    fn reply(_: &OrderState, _: &[OrderEvent]) {}
}

impl Handles<Expire> for Order {
    fn decide(s: &OrderState, _: &Expire, _: &Cx<'_>) -> Result<Vec<OrderEvent>, String> {
        match () {
            _ if s.paid => Err("paid".into()),
            _ if s.expired => Err("already expired".into()),
            _ => Ok(vec![OrderEvent::Expired]),
        }
    }

    fn reply(_: &OrderState, _: &[OrderEvent]) {}
}

impl Handles<Remind> for Order {
    fn decide(_: &OrderState, _: &Remind, _: &Cx<'_>) -> Result<Vec<OrderEvent>, String> {
        Ok(vec![OrderEvent::Reminded])
    }

    fn reply(_: &OrderState, _: &[OrderEvent]) {}
}

impl Handles<Nudge> for Order {
    fn decide(_: &OrderState, c: &Nudge, _: &Cx<'_>) -> Result<Vec<OrderEvent>, String> {
        Ok(vec![OrderEvent::Nudged { after: c.after }])
    }

    fn reply(_: &OrderState, _: &[OrderEvent]) {}
}

/// Schedules a timer, then refuses: the timer must not survive the rejection.
impl Handles<Refuse> for Order {
    fn decide(_: &OrderState, _: &Refuse, cx: &Cx<'_>) -> Result<Vec<OrderEvent>, String> {
        cx.schedule_self(When::After(10), Expire {});
        Err("refused".into())
    }

    fn reply(_: &OrderState, _: &[OrderEvent]) {}
}

/// Schedules `Explode`, whose `decide` panics: a timer that can never succeed.
impl Handles<Doom> for Order {
    fn decide(_: &OrderState, _: &Doom, cx: &Cx<'_>) -> Result<Vec<OrderEvent>, String> {
        cx.schedule_self(When::After(10), Explode {});
        Ok(vec![OrderEvent::Nudged { after: 0 }])
    }

    fn reply(_: &OrderState, _: &[OrderEvent]) {}
}

impl Handles<Explode> for Order {
    fn decide(_: &OrderState, _: &Explode, _: &Cx<'_>) -> Result<Vec<OrderEvent>, String> {
        panic!("boom")
    }

    fn reply(_: &OrderState, _: &[OrderEvent]) {}
}

/// Reminds the payer a second after an order is placed; a nudge moves the reminder; paying
/// cancels it.
struct Reminder;

impl Policy for Reminder {
    const NAME: &'static str = "Reminder";
}

impl PolicyOf<Order> for Reminder {
    fn react(e: &Envelope<OrderEvent>, effects: &mut Effects) {
        let id = &e.stream.id;
        match &e.event {
            OrderEvent::Placed { .. } => {
                effects.schedule::<Order, Remind>("remind", When::After(1_000), id, Remind {});
            }
            OrderEvent::Nudged { after } if *after > 0 => {
                effects.schedule::<Order, Remind>("remind", When::After(*after), id, Remind {});
            }
            OrderEvent::Paid => effects.cancel("remind"),
            _ => {}
        }
    }
}

fn model() -> Model {
    Model::builder("Shop")
        .aggregate::<Order>(|a| {
            a.handles::<Place>()
                .handles::<Pay>()
                .handles::<Expire>()
                .handles::<Remind>()
                .handles::<Nudge>()
                .handles::<Refuse>()
                .handles::<Doom>()
                .handles::<Explode>()
        })
        .policy::<Reminder>(|p| p.of::<Order>().sends::<Order, Remind>())
        .build()
        .unwrap()
}

fn order(id: &str) -> Address {
    Address::aggregate("Order", id)
}

fn request<C: Command>(command_id: &str, command: &C) -> CommandRequest {
    CommandRequest {
        command: C::NAME.into(),
        payload: serde_json::to_value(command).unwrap(),
        meta: SendMeta {
            command_id: command_id.into(),
            correlation_id: command_id.into(),
            ..SendMeta::default()
        },
    }
}

fn send<C: Command>(memory: &Memory, id: &str, command_id: &str, command: &C) -> CommandResponse {
    memory.send(&order(id), &request(command_id, command)).unwrap()
}

fn accepted(response: CommandResponse) {
    assert!(matches!(response, CommandResponse::Accepted { .. }), "{response:?}");
}

fn state(memory: &Memory, id: &str) -> OrderState {
    serde_json::from_value(memory.read(&order(id)).unwrap().state).unwrap()
}

fn kinds(memory: &Memory, id: &str) -> Vec<String> {
    let stream = StreamId::new("Order", id);
    memory.events(&stream).unwrap().into_iter().map(|e| e.kind).collect()
}

// ---------------------------------------------------------------------------------------------
// Firing
// ---------------------------------------------------------------------------------------------

#[test]
fn timers_fire_at_their_time_and_once() {
    let memory = Memory::new(model());
    accepted(send(&memory, "o1", "place", &Place { expires_in: 5_000 }));
    let start = memory.now();
    memory.settle().unwrap();
    assert_eq!(memory.now(), start, "settle never moves time forward to a pending timer");
    assert_eq!(state(&memory, "o1"), OrderState { placed: true, ..OrderState::default() });

    memory.advance(999);
    memory.settle().unwrap();
    assert_eq!(state(&memory, "o1").reminders, 0, "the policy's timer is not due yet");

    memory.advance(1);
    memory.settle().unwrap();
    assert_eq!(state(&memory, "o1").reminders, 1, "the policy's timer fired at its time");
    assert!(!state(&memory, "o1").expired, "the order's own timer is not due yet");

    memory.advance(4_000);
    memory.settle().unwrap();
    assert!(state(&memory, "o1").expired, "the order's own timer fired at its time");

    memory.advance(60_000);
    memory.settle().unwrap();
    assert_eq!(kinds(&memory, "o1"), ["Placed", "Reminded", "Expired"]);
    assert_eq!(memory.pending().unwrap(), 0, "nothing is left to fire");
}

#[test]
fn registered_wakes_survive_eviction_without_a_work_scan() {
    let memory = Memory::new(model());
    accepted(send(&memory, "cold", "place", &Place { expires_in: 5_000 }));
    memory.evict(&order("cold")).unwrap();
    memory.run_registered_for(999).unwrap();
    let start = memory.journal_len();
    memory.run_registered_for(1).unwrap();
    assert!(memory.journal_since(start).iter().any(|entry| matches!(
        entry, JournalEntry::Committed { origin: Origin::Delivery { .. }, events, .. }
            if events.iter().any(|event| event.kind == "Reminded")
    )));
    memory.evict(&order("cold")).unwrap();
    memory.run_registered_for(4_000).unwrap();
    assert_eq!(kinds(&memory, "cold"), ["Placed", "Reminded", "Expired"]);
}

#[test]
fn early_empty_and_repeated_wakes_preserve_the_deadline() {
    let memory = Memory::new(model());
    let target = order("early");
    accepted(send(&memory, "early", "place", &Place { expires_in: 5_000 }));
    memory.run_registered_for(1_000).unwrap();
    memory.set_now(memory.now() - 500);
    memory.alarm(&target).unwrap();
    memory.evict(&target).unwrap();
    memory.run_registered_for(4_499).unwrap();
    assert!(!state(&memory, "early").expired);
    memory.run_registered_for(1).unwrap();
    assert!(state(&memory, "early").expired);
    memory.alarm(&target).unwrap();
    assert_eq!(kinds(&memory, "early"), ["Placed", "Reminded", "Expired"]);
}

#[test]
fn a_timer_in_the_past_fires_at_once() {
    let memory = Memory::new(model());
    accepted(send(&memory, "o1", "place", &Place { expires_in: 0 }));
    memory.settle().unwrap();
    assert!(state(&memory, "o1").expired);
}

#[test]
fn stories_wait_for_timers() {
    Story::new(model())
        .when::<Order, Place>("o1", Place { expires_in: 5_000 })
        .then_reply(())
        .then_events::<Order>("o1", [OrderEvent::Placed { expires_in: 5_000 }])
        .wait(1_000)
        .then_events::<Order>("o1", [OrderEvent::Reminded])
        .wait(4_000)
        .then_events::<Order>("o1", [OrderEvent::Expired]);
}

#[test]
fn a_timer_whose_command_no_longer_applies_is_refused_by_decide() {
    Story::new(model())
        .when::<Order, Place>("o1", Place { expires_in: 5_000 })
        .then_events::<Order>("o1", [OrderEvent::Placed { expires_in: 5_000 }])
        .when::<Order, Pay>("o1", Pay {})
        .then_events::<Order>("o1", [OrderEvent::Paid])
        .wait(10_000)
        .then_rejected_by::<Order, Expire>("o1", "paid".into());
}

#[test]
#[should_panic(expected = "rejected Expire")]
fn stories_fail_on_an_unasserted_timer_rejection() {
    Story::new(model())
        .when::<Order, Place>("o1", Place { expires_in: 5_000 })
        .then_events::<Order>("o1", [OrderEvent::Placed { expires_in: 5_000 }])
        .when::<Order, Pay>("o1", Pay {})
        .then_events::<Order>("o1", [OrderEvent::Paid])
        .wait(10_000);
}

// ---------------------------------------------------------------------------------------------
// Cancelling and rescheduling
// ---------------------------------------------------------------------------------------------

#[test]
fn a_cancelled_timer_never_fires() {
    let memory = Memory::new(model());
    accepted(send(&memory, "o1", "place", &Place { expires_in: 5_000 }));
    memory.settle().unwrap();
    memory.advance(500);
    accepted(send(&memory, "o1", "pay", &Pay {}));
    memory.settle().unwrap();
    memory.advance(60_000);
    memory.settle().unwrap();
    assert_eq!(kinds(&memory, "o1"), ["Placed", "Paid"], "no reminder, no expiry");
    let refused = memory.journal().into_iter().any(|entry| {
        matches!(entry, JournalEntry::Rejected { command, origin: Origin::Timer, .. } if command == "Expire")
    });
    assert!(refused, "the order's own timer fired, and decide refused it");
}

#[test]
fn scheduling_a_key_again_replaces_its_timer() {
    let memory = Memory::new(model()).with_observations();
    accepted(send(&memory, "o1", "place", &Place { expires_in: 60_000 }));
    memory.settle().unwrap();
    memory.advance(100);
    accepted(send(&memory, "o1", "nudge", &Nudge { after: 3_000 }));
    memory.settle().unwrap();

    memory.advance(1_000);
    memory.settle().unwrap();
    assert_eq!(state(&memory, "o1").reminders, 0, "the first reminder was replaced");
    memory.evict(&Address::policy("Reminder", "o1")).unwrap();
    memory.advance(2_000);
    memory.settle().unwrap();
    assert_eq!(state(&memory, "o1").reminders, 1, "the second fires at its own time");
    let dispatches: Vec<_> = memory
        .take_observations()
        .iter()
        .filter_map(|r| match r.fact {
            Fact::Dispatch { kind: LocalKind::Timer, delay, original_deadline } => {
                Some((delay.as_millis(), original_deadline))
            }
            _ => None,
        })
        .collect();
    assert_eq!(dispatches, [(0, true)]);
    memory.advance(10_000);
    memory.settle().unwrap();
    assert_eq!(state(&memory, "o1").reminders, 1, "and only once");
}

#[test]
fn a_rejected_decision_schedules_nothing() {
    let memory = Memory::new(model()).with_observations();
    let refused = send(&memory, "o1", "refuse", &Refuse {});
    assert!(matches!(refused, CommandResponse::Rejected { .. }), "{refused:?}");
    let records = memory.take_observations();
    assert!(records.iter().any(|r| matches!(
        r.fact,
        Fact::Operation { operation: Operation::Command, outcome: Outcome::Rejected, .. }
    )));
    assert!(!records.iter().any(|r| matches!(r.fact, Fact::Commit { events: 1.., .. })));
    memory.advance(60_000);
    memory.settle().unwrap();
    assert_eq!(memory.pending().unwrap(), 0);
    assert!(kinds(&memory, "o1").is_empty());
}

#[test]
fn a_timer_that_keeps_failing_is_dead_lettered_and_the_object_carries_on() {
    let memory = Memory::new(model());
    accepted(send(&memory, "o1", "doom", &Doom {}));
    memory.advance(10);
    memory.settle().unwrap();
    let dead: Vec<_> = memory
        .journal()
        .into_iter()
        .filter_map(|entry| match entry {
            JournalEntry::DeadLettered { dead, .. } => Some(dead),
            _ => None,
        })
        .collect();
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert!(dead[0].error.contains("boom"), "{}", dead[0].error);
    accepted(send(&memory, "o1", "place", &Place { expires_in: 5_000 }));
    memory.settle().unwrap();
    assert_eq!(memory.pending().unwrap(), 2, "the order's and the policy's timers wait");
}

// ---------------------------------------------------------------------------------------------
// Exactly once, under faults and crashes
// ---------------------------------------------------------------------------------------------

/// Place two orders, let every timer fire, and return the end state.
fn place_and_wait(memory: &Memory) -> Json {
    accepted(send(memory, "o1", "place-1", &Place { expires_in: 5_000 }));
    accepted(send(memory, "o2", "place-2", &Place { expires_in: 2_000 }));
    memory.settle().unwrap();
    for _ in 0..6 {
        memory.advance(1_000);
        memory.settle().unwrap();
    }
    memory.advance(600_000);
    memory.settle().unwrap();
    memory.fingerprint().unwrap()
}

#[test]
fn timers_fire_once_under_failed_deliveries_and_lost_acks() {
    for seed in 0..20 {
        let memory = Memory::new(model());
        memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() });
        let end = place_and_wait(&memory);
        assert_eq!(end["dead"], json!({}), "seed {seed}");
        // A reminder's delivery may be retried past the order's own expiry: the order of the
        // two varies, each happening once does not.
        for id in ["o1", "o2"] {
            let mut kinds = kinds(&memory, id);
            kinds.sort();
            assert_eq!(kinds, ["Expired", "Placed", "Reminded"], "seed {seed}, {id}");
        }
    }
}

#[test]
fn timers_fire_once_whatever_step_crashes() {
    let calm = Memory::new(model());
    let expected = place_and_wait(&calm);
    let steps = calm.steps();
    assert!(steps >= 6, "every local step is a step: {steps}");
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let memory = Memory::new(model());
            memory.crash_at(step, crash);
            assert_eq!(place_and_wait(&memory), expected, "{crash:?} step {step}");
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The explorer fires timers early
// ---------------------------------------------------------------------------------------------

#[test]
fn the_explorer_fires_a_timer_before_a_racing_command() {
    let expired_first = Rc::new(Cell::new(0usize));
    let counter = expired_first.clone();
    let explored = Explorer::new(model())
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 200 })
        // Who wins the race depends on the schedule; that both never win does not.
        .fingerprint(|_| Ok(Json::Null))
        .check(move |memory| {
            let state = state(memory, "o1");
            if state.paid == state.expired {
                return Err(format!("paid and expired must exclude each other: {state:?}"));
            }
            if state.expired {
                counter.set(counter.get() + 1);
            }
            Ok(())
        })
        .explore(|world| {
            let place = request("place", &Place { expires_in: 5_000 });
            world.send(&order("o1"), &place).unwrap();
            let pay = world.send(&order("o1"), &request("pay", &Pay {})).unwrap();
            assert!(
                matches!(&pay, CommandResponse::Accepted { .. })
                    || matches!(&pay, CommandResponse::Rejected { rejection } if *rejection == json!("expired")),
                "{pay:?}"
            );
        })
        .unwrap();
    assert!(expired_first.get() > 0, "no schedule fired the timer first: {explored}");
}

// ---------------------------------------------------------------------------------------------
// Objects written before lanes keep their outbox
// ---------------------------------------------------------------------------------------------

#[test]
fn an_outbox_from_schema_4_keeps_its_messages() {
    use gesta_host::{Object, SCHEMA_VERSION, SqlConn, SqlValue};
    use gesta_memory::SqliteConn;

    let model = std::sync::Arc::new(model());
    let db = SqliteConn::open_in_memory().unwrap();
    let object = Object::new(model.clone(), order("o1")).unwrap();
    let placed = object.handle(&db, &request("place", &Place { expires_in: 5_000 }), 1_000);
    accepted(placed.unwrap().value);

    // What schema 4 wrote: an outbox without lanes, indexed by target (and no timers,
    // decisions or rewrites yet).
    for statement in [
        "ALTER TABLE gesta_meta DROP COLUMN floor",
        "ALTER TABLE gesta_meta DROP COLUMN rewrites",
        "ALTER TABLE gesta_meta DROP COLUMN attempts",
        "ALTER TABLE gesta_events DROP COLUMN decision",
        "ALTER TABLE gesta_receipts DROP COLUMN parts",
        "DELETE FROM gesta_outbox WHERE lane LIKE '~%'",
        "DROP INDEX gesta_outbox_lane",
        "ALTER TABLE gesta_outbox DROP COLUMN lane",
        "CREATE INDEX gesta_outbox_target ON gesta_outbox (target, id)",
        "UPDATE gesta_meta SET schema = 4",
    ] {
        db.exec(statement, &[]).unwrap();
    }

    let object = Object::new(model, order("o1")).unwrap();
    let plan = object.plan_drain(&db, 2_000).unwrap().value;
    let targets: Vec<&str> = plan.lanes.iter().map(|lane| lane.target.as_str()).collect();
    assert!(
        targets.contains(&"Shop.policy:Reminder/o1"),
        "the delivery is in its lane: {targets:?}"
    );
    let lanes = object.lanes(&db).unwrap();
    assert!(lanes.iter().all(|(lane, _)| !lane.starts_with('~')), "{lanes:?}");
    let schema = db.query("SELECT schema FROM gesta_meta", &[]).unwrap();
    assert_eq!(schema[0][0], SqlValue::int(u64::from(SCHEMA_VERSION)));
    let index =
        db.query("SELECT 1 FROM sqlite_master WHERE name = 'gesta_outbox_target'", &[]).unwrap();
    assert!(index.is_empty(), "the old index is dropped");
}

// ---------------------------------------------------------------------------------------------
// Limits
// ---------------------------------------------------------------------------------------------

#[test]
fn a_panicking_timer_is_dead_lettered_without_retries() {
    let memory = Memory::new(model()).with_observations();
    memory.set_limits(Limits { max_attempts: 3, base_backoff: 100, ..Limits::default() }).unwrap();
    accepted(send(&memory, "o1", "doom", &Doom {}));
    memory.advance(10);
    memory.settle().unwrap();
    let dead = memory.journal().into_iter().find_map(|entry| match entry {
        JournalEntry::DeadLettered { dead, .. } => Some(dead),
        _ => None,
    });
    let dead = dead.expect("dead-lettered");
    assert_eq!(dead.attempts, 1, "a panic is not retried: domain code is deterministic");
    let records = memory.take_observations();
    let timer: Vec<_> = records
        .iter()
        .filter_map(|r| match r.fact {
            Fact::Local { kind: LocalKind::Timer, outcome } => Some(outcome),
            _ => None,
        })
        .collect();
    assert_eq!(timer, [Outcome::Dead]);
    assert_eq!(
        records
            .iter()
            .filter(|r| matches!(
                r.fact,
                Fact::Dispatch { kind: LocalKind::Timer, original_deadline: true, .. }
            ))
            .count(),
        1
    );
    assert_eq!(
        records
            .iter()
            .filter(|r| matches!(r.fact, Fact::Operation { operation: Operation::Command, .. }))
            .count(),
        1
    );
}
