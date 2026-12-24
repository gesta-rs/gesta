//! Sagas: a stateful process at a key that starts on an event, sends commands, hears each one's
//! reply or rejection once, sets timers, and finishes; and the finished saga's pruning.

use std::{cell::Cell, rc::Rc};

use gesta_core::{
    Address, Aggregate, Command, Cx, Envelope, Event, Handles, Json, Keys, Model, ObjectKind,
    RESERVED_ID_PREFIX, SendMeta, Steps, StreamId, When, derive_id, saga,
};
use gesta_host::{CommandRequest, CommandResponse, Limits, SqlValue};
use gesta_memory::{Bounds, Crash, Explorer, Faults, JournalEntry, Memory};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------------------------
// Wallets, and a saga that moves money between two of them.
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum WalletEvent {
    Funded { n: i64 },
    Taken { n: i64 },
    Given { n: i64 },
    Requested { id: String, to: String, n: i64 },
}

impl Event for WalletEvent {
    fn kind(&self) -> &'static str {
        match self {
            Self::Funded { .. } => "Funded",
            Self::Taken { .. } => "Taken",
            Self::Given { .. } => "Given",
            Self::Requested { .. } => "Requested",
        }
    }
}

struct Wallet;

impl Aggregate for Wallet {
    const NAME: &'static str = "Wallet";
    type State = i64;
    type Event = WalletEvent;

    fn initial() -> i64 {
        0
    }

    fn evolve(balance: &mut i64, event: &WalletEvent) {
        match event {
            WalletEvent::Funded { n } | WalletEvent::Given { n } => *balance += n,
            WalletEvent::Taken { n } => *balance -= n,
            WalletEvent::Requested { .. } => {}
        }
    }
}

macro_rules! command {
    ($name:ident { $($field:ident: $ty:ty),* }) => {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        struct $name { $($field: $ty),* }

        impl Command for $name {
            const NAME: &'static str = stringify!($name);
            type Reply = i64;
            type Rejection = String;
        }
    };
}

command!(Fund { n: i64 });
command!(Take { n: i64 });
command!(Give { n: i64 });
command!(Request { id: String, to: String, n: i64 });

impl Handles<Fund> for Wallet {
    fn decide(_: &i64, c: &Fund, _: &Cx<'_>) -> Result<Vec<WalletEvent>, String> {
        Ok(vec![WalletEvent::Funded { n: c.n }])
    }

    fn reply(balance: &i64, _: &[WalletEvent]) -> i64 {
        *balance
    }
}

impl Handles<Take> for Wallet {
    fn decide(balance: &i64, c: &Take, _: &Cx<'_>) -> Result<Vec<WalletEvent>, String> {
        if *balance < c.n {
            Err("insufficient".into())
        } else {
            Ok(vec![WalletEvent::Taken { n: c.n }])
        }
    }

    fn reply(balance: &i64, _: &[WalletEvent]) -> i64 {
        *balance
    }
}

impl Handles<Give> for Wallet {
    fn decide(_: &i64, c: &Give, _: &Cx<'_>) -> Result<Vec<WalletEvent>, String> {
        match c.n {
            13 => Err("unlucky".into()),
            99 => panic!("boom"),
            n => Ok(vec![WalletEvent::Given { n }]),
        }
    }

    fn reply(balance: &i64, _: &[WalletEvent]) -> i64 {
        *balance
    }
}

impl Handles<Request> for Wallet {
    fn decide(_: &i64, c: &Request, _: &Cx<'_>) -> Result<Vec<WalletEvent>, String> {
        Ok(vec![WalletEvent::Requested { id: c.id.clone(), to: c.to.clone(), n: c.n }])
    }

    fn reply(balance: &i64, _: &[WalletEvent]) -> i64 {
        *balance
    }
}

/// How long [`Move`] waits for its steps: longer than any delivery's retries take, so faults
/// alone never make it give up.
const HOUR: u64 = 60 * 60 * 1_000;

/// Takes `n` from the wallet that asked, gives it to `to`, and gives it back if `to` refuses.
/// Gives up (and finishes) after an hour without an answer.
struct Move;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct MoveState {
    from: String,
    to: String,
    n: i64,
    phase: String,
    /// Every step the saga took, in order: each must appear once.
    log: Vec<String>,
}

impl MoveState {
    fn step(&mut self, phase: &str) {
        self.phase = phase.into();
        self.log.push(phase.into());
    }
}

#[saga(state = MoveState)]
impl Move {
    #[keys(Wallet)]
    fn key(e: &Envelope<WalletEvent>) -> Keys {
        match &e.event {
            WalletEvent::Requested { id, .. } => Keys::one(id),
            _ => Keys::none(),
        }
    }

    #[start(Wallet)]
    fn requested(e: &Envelope<WalletEvent>, steps: &mut Steps) -> Option<MoveState> {
        let WalletEvent::Requested { to, n, .. } = &e.event else { return None };
        steps.send::<Wallet, Take>(&e.stream.id, Take { n: *n });
        steps.schedule("give up", When::After(HOUR));
        let mut state = MoveState {
            from: e.stream.id.clone(),
            to: to.clone(),
            n: *n,
            phase: String::new(),
            log: Vec::new(),
        };
        state.step("taking");
        Some(state)
    }

    #[reply(Wallet)]
    fn taken(state: &mut MoveState, _: &Take, _: &i64, steps: &mut Steps) {
        steps.send::<Wallet, Give>(&state.to, Give { n: state.n });
        state.step("giving");
    }

    #[rejected(Wallet)]
    fn take_refused(state: &mut MoveState, _: &Take, rejection: &String, steps: &mut Steps) {
        state.step(&format!("refused: {rejection}"));
        steps.finish();
    }

    #[reply(Wallet)]
    fn given(state: &mut MoveState, _: &Give, _: &i64, steps: &mut Steps) {
        state.step("done");
        steps.finish();
    }

    #[rejected(Wallet)]
    fn give_refused(state: &mut MoveState, _: &Give, _: &String, steps: &mut Steps) {
        steps.send::<Wallet, Fund>(&state.from, Fund { n: state.n });
        state.step("refunding");
    }

    #[reply(Wallet)]
    fn refunded(state: &mut MoveState, _: &Fund, _: &i64, steps: &mut Steps) {
        state.step("refunded");
        steps.finish();
    }

    #[timeout]
    fn gave_up(state: &mut MoveState, key: &str, steps: &mut Steps) {
        state.step(&format!("timed out ({key})"));
        steps.finish();
    }
}

fn model() -> Model {
    Model::builder("Bank")
        .aggregate::<Wallet>(|a| {
            a.handles::<Fund>().handles::<Take>().handles::<Give>().handles::<Request>()
        })
        .saga::<Move>(Move::wire)
        .build()
        .unwrap()
}

fn wallet(id: &str) -> Address {
    Address::aggregate("Wallet", id)
}

fn saga(key: &str) -> Address {
    Address::new(ObjectKind::Saga, "Move", key)
}

fn request_of<C: Command>(command_id: &str, command: &C) -> CommandRequest {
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

fn send<C: Command>(memory: &Memory, id: &str, command_id: &str, command: &C) {
    let response = memory.send(&wallet(id), &request_of(command_id, command)).unwrap();
    assert!(matches!(response, CommandResponse::Accepted { .. }), "{response:?}");
}

fn balance(memory: &Memory, id: &str) -> i64 {
    serde_json::from_value(memory.read(&wallet(id)).unwrap().state).unwrap()
}

fn moved(memory: &Memory, key: &str) -> Option<MoveState> {
    serde_json::from_value(memory.read(&saga(key)).unwrap().state).unwrap()
}

/// Fund `a` with 100 and ask it to move `n` to `b`.
fn request(memory: &Memory, n: i64) {
    send(memory, "a", "fund-a", &Fund { n: 100 });
    send(memory, "a", "move-1", &Request { id: "m1".into(), to: "b".into(), n });
}

// ---------------------------------------------------------------------------------------------
// Steps
// ---------------------------------------------------------------------------------------------

#[test]
fn a_saga_runs_its_steps_to_the_end() {
    let memory = Memory::new(model());
    request(&memory, 30);
    memory.settle().unwrap();
    assert_eq!((balance(&memory, "a"), balance(&memory, "b")), (70, 30));
    let state = moved(&memory, "m1").unwrap();
    assert_eq!(state.log, ["taking", "giving", "done"]);
    let snapshot = memory.read(&saga("m1")).unwrap();
    assert!(snapshot.finished, "{snapshot:?}");
    // Finishing cancelled its timer: nothing fires later.
    memory.advance(60_000);
    memory.settle().unwrap();
    assert_eq!(moved(&memory, "m1").unwrap().log, ["taking", "giving", "done"]);
}

#[test]
fn an_event_that_starts_nothing_leaves_no_saga() {
    let memory = Memory::new(model());
    send(&memory, "a", "fund-a", &Fund { n: 100 });
    memory.settle().unwrap();
    let snapshot = memory.read(&saga("m1")).unwrap();
    assert_eq!(
        (snapshot.version, snapshot.state.clone(), snapshot.finished),
        (0, Json::Null, false)
    );
}

#[test]
fn a_refused_step_is_heard_once() {
    let memory = Memory::new(model());
    request(&memory, 500);
    memory.settle().unwrap();
    assert_eq!(moved(&memory, "m1").unwrap().log, ["taking", "refused: insufficient"]);
    assert_eq!(balance(&memory, "a"), 100);
}

#[test]
fn a_rejected_step_runs_its_compensation() {
    let memory = Memory::new(model());
    request(&memory, 13);
    memory.settle().unwrap();
    assert_eq!(moved(&memory, "m1").unwrap().log, ["taking", "giving", "refunding", "refunded"]);
    assert_eq!((balance(&memory, "a"), balance(&memory, "b")), (100, 0));
}

#[test]
fn a_step_that_is_dead_lettered_is_covered_by_the_timeout() {
    let memory = Memory::new(model());
    request(&memory, 99);
    memory.settle().unwrap();
    assert_eq!(moved(&memory, "m1").unwrap().log, ["taking", "giving"]);
    let dead = memory
        .journal()
        .into_iter()
        .filter(|entry| matches!(entry, JournalEntry::DeadLettered { .. }))
        .count();
    assert_eq!(dead, 1, "the panicking Give");
    memory.advance(HOUR);
    memory.settle().unwrap();
    assert_eq!(moved(&memory, "m1").unwrap().log, ["taking", "giving", "timed out (give up)"]);
    assert!(memory.read(&saga("m1")).unwrap().finished);
}

#[test]
fn commands_are_numbered_from_the_saga_key() {
    let memory = Memory::new(model());
    request(&memory, 30);
    memory.settle().unwrap();
    let ids: Vec<String> = ["a", "b"]
        .into_iter()
        .flat_map(|id| memory.events(&StreamId::new("Wallet", id)).unwrap())
        .filter(|event| event.kind == "Taken" || event.kind == "Given")
        .map(|event| event.meta.command_id)
        .collect();
    let id = |n: &str| format!("{RESERVED_ID_PREFIX}{}", derive_id(&["saga", "Move", "m1", n]));
    assert_eq!(ids, [id("0"), id("1")]);
    let correlations: Vec<String> = memory
        .events(&StreamId::new("Wallet", "b"))
        .unwrap()
        .into_iter()
        .map(|event| event.meta.correlation_id)
        .collect();
    assert_eq!(correlations, ["move-1"], "the start event's correlation id");
}

// ---------------------------------------------------------------------------------------------
// Exactly once
// ---------------------------------------------------------------------------------------------

fn run(memory: &Memory, n: i64) -> Json {
    request(memory, n);
    memory.settle().unwrap();
    memory.advance(HOUR);
    memory.settle().unwrap();
    memory.fingerprint().unwrap()
}

#[test]
fn every_outcome_is_heard_once_under_failed_deliveries_and_lost_acks() {
    for n in [30, 13, 500] {
        let calm = run(&Memory::new(model()), n);
        for seed in 0..20 {
            let memory = Memory::new(model());
            memory.set_faults(Faults {
                fail_delivery: 0.3,
                lose_ack: 0.3,
                seed,
                ..Faults::default()
            });
            assert_eq!(run(&memory, n), calm, "n {n}, seed {seed}");
        }
    }
}

#[test]
fn every_outcome_is_heard_once_whatever_step_crashes() {
    for n in [30, 13] {
        let calm = Memory::new(model());
        let expected = run(&calm, n);
        let steps = calm.steps();
        assert!(steps >= 6, "{steps} steps");
        for step in 0..steps {
            for crash in [Crash::Before, Crash::After] {
                let memory = Memory::new(model());
                memory.crash_at(step, crash);
                assert_eq!(run(&memory, n), expected, "n {n}, step {step}, {crash:?}");
            }
        }
    }
}

#[test]
fn the_explorer_races_the_timeout_against_the_replies() {
    let timed_out_first = Rc::new(Cell::new(0usize));
    let counter = timed_out_first.clone();
    let explored = Explorer::new(model())
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 200 })
        // Whether the timeout wins depends on the schedule; that every step runs once does not.
        .fingerprint(|_| Ok(Json::Null))
        .check(move |memory| {
            let state = moved(memory, "m1").ok_or("no saga")?;
            let mut seen = std::collections::BTreeSet::new();
            if !state.log.iter().all(|step| seen.insert(step)) {
                return Err(format!("a step ran twice: {:?}", state.log));
            }
            if !memory.read(&saga("m1")).map_err(|e| e.to_string())?.finished {
                return Err(format!("not finished: {:?}", state.log));
            }
            if state.log.iter().any(|step| step.starts_with("timed out")) {
                counter.set(counter.get() + 1);
            }
            Ok(())
        })
        .explore(|world| {
            world.send(&wallet("a"), &request_of("fund-a", &Fund { n: 100 })).unwrap();
            let move_1 = Request { id: "m1".into(), to: "b".into(), n: 30 };
            world.send(&wallet("a"), &request_of("move-1", &move_1)).unwrap();
        })
        .unwrap();
    assert!(timed_out_first.get() > 0, "no schedule fired the timeout first: {explored}");
}

// ---------------------------------------------------------------------------------------------
// Finishing and pruning
// ---------------------------------------------------------------------------------------------

#[test]
fn a_finished_saga_is_pruned_after_its_retention() {
    let memory = Memory::new(model());
    request(&memory, 30);
    memory.settle().unwrap();
    assert!(memory.read(&saga("m1")).unwrap().finished);
    let retention = Limits::default().retry_window() + 7 * 24 * 60 * 60 * 1_000;
    memory.advance(retention + 60 * 60 * 1_000);
    memory.settle().unwrap();
    let snapshot = memory.read(&saga("m1")).unwrap();
    assert_eq!((snapshot.version, snapshot.state, snapshot.finished), (0, Json::Null, false));
    assert!(memory.lanes(&saga("m1")).unwrap().is_empty(), "the object holds nothing");
}

#[test]
fn a_saga_finished_under_schema_5_is_still_pruned_after_the_upgrade() {
    let memory = Memory::new(model());
    request(&memory, 30);
    memory.settle().unwrap();
    assert!(memory.read(&saga("m1")).unwrap().finished);
    let jobs =
        |memory: &Memory| memory.object_query(&saga("m1"), "SELECT name FROM gesta_jobs").unwrap();
    assert!(jobs(&memory).contains(&vec![SqlValue::Text("retire".into())]), "{:?}", jobs(&memory));
    // What schema 5 stored: the same job, named `forget` (and no decisions or rewrites yet; a
    // saga keeps no log).
    memory
        .object_query(&saga("m1"), "UPDATE gesta_jobs SET name = 'forget' WHERE name = 'retire'")
        .unwrap();
    for statement in [
        "ALTER TABLE gesta_meta DROP COLUMN floor",
        "ALTER TABLE gesta_meta DROP COLUMN rewrites",
        "ALTER TABLE gesta_meta DROP COLUMN attempts",
        "UPDATE gesta_meta SET schema = 5",
    ] {
        memory.object_query(&saga("m1"), statement).unwrap();
    }
    // Every object restarts, and upgrades on its next touch.
    memory.set_limits(Limits::default()).unwrap();
    let retention = Limits::default().retry_window() + 7 * 24 * 60 * 60 * 1_000;
    memory.advance(retention + 60 * 60 * 1_000);
    memory.settle().unwrap();
    let snapshot = memory.read(&saga("m1")).unwrap();
    assert_eq!((snapshot.version, snapshot.state, snapshot.finished), (0, Json::Null, false));
    assert!(memory.lanes(&saga("m1")).unwrap().is_empty(), "the object holds nothing");
}

#[test]
fn a_saga_needs_a_source_and_handlers_for_what_it_sends() {
    let errors = Model::builder("Bank")
        .aggregate::<Wallet>(|a| a.handles::<Fund>())
        .saga::<Move>(|s| s.sends::<Wallet, Fund>().sends::<Wallet, Take>())
        .build()
        .unwrap_err();
    let errors: Vec<String> = errors.iter().map(ToString::to_string).collect();
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert!(errors[0].contains("consumes no aggregates"), "{errors:?}");
    assert!(errors[1].contains("Take"), "{errors:?}");
}
