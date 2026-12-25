//! Pots of coins, a decision that moves coins between them, and views over every pot: the
//! fixture of the decisions and groups suites.
#![allow(dead_code)]

use gesta_core::{
    Address, Aggregate, Command, Cx, Decision, DecisionCx, Effects, Envelope, Event, Handles,
    Involves, Json, Keys, Model, Policy, PolicyOf, Reads, Records, Saga, SagaOf, SagaSends,
    SendMeta, Steps, View, ViewOf,
};
use gesta_host::{CommandRequest, CommandResponse, DecideRequest, HostError, Receipt};
use gesta_memory::Memory;
use serde::{Deserialize, Serialize};
use serde_json::json;

// ---------------------------------------------------------------------------------------------
// Pots of coins, and a decision that moves coins between two of them.
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Coins {
    In { n: i64 },
    Out { n: i64 },
}

impl Event for Coins {
    fn kind(&self) -> &'static str {
        match self {
            Self::In { .. } => "In",
            Self::Out { .. } => "Out",
        }
    }
}

pub struct Pot;

impl Aggregate for Pot {
    const NAME: &'static str = "Pot";
    type State = i64;
    type Event = Coins;

    fn initial() -> i64 {
        0
    }

    fn evolve(state: &mut i64, event: &Coins) {
        match event {
            Coins::In { n } => *state += n,
            Coins::Out { n } => *state -= n,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Fill {
    n: i64,
}

impl Command for Fill {
    const NAME: &'static str = "Fill";
    type Reply = ();
    type Rejection = String;
}

impl Handles<Fill> for Pot {
    fn decide(_: &i64, c: &Fill, _: &Cx<'_>) -> Result<Vec<Coins>, String> {
        Ok(vec![Coins::In { n: c.n }])
    }

    fn reply(_: &i64, _: &[Coins]) {}
}

/// Move `n` coins from pot `from` to each pot in `to`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Shift {
    pub from: String,
    pub to: Vec<String>,
    pub n: i64,
}

impl Command for Shift {
    const NAME: &'static str = "Shift";
    type Reply = Vec<i64>;
    type Rejection = String;
}

pub struct Move;

impl Decision for Move {
    const NAME: &'static str = "Move";
    type Command = Shift;

    fn involves(c: &Shift, parts: &mut Involves) {
        parts.of::<Pot>(&c.from);
        for to in &c.to {
            parts.of::<Pot>(to);
        }
    }

    fn decide(reads: &Reads, c: &Shift, _: &DecisionCx<'_>) -> Result<Records, String> {
        let have = reads.state::<Pot>(&c.from).copied().unwrap_or(0);
        let need = c.n * c.to.len() as i64;
        if have < need {
            return Err(format!("short by {}", need - have));
        }
        // One `Out` per destination: a move to two pots records two events at the source.
        let mut records = Records::new();
        for to in &c.to {
            records.record::<Pot>(&c.from, Coins::Out { n: c.n });
            records.record::<Pot>(to, Coins::In { n: c.n });
        }
        Ok(records)
    }

    fn reply(after: &Reads, c: &Shift) -> Vec<i64> {
        std::iter::once(&c.from)
            .chain(&c.to)
            .map(|id| after.state::<Pot>(id).copied().unwrap_or(0))
            .collect()
    }
}

/// Move `n` coins from pot `from` to pot `to`, one coin an event there.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Scatter {
    pub from: String,
    pub to: String,
    pub n: i64,
}

impl Command for Scatter {
    const NAME: &'static str = "Scatter";
    type Reply = ();
    type Rejection = String;
}

/// Decides a [`Scatter`]: a part of `n` events at its destination.
pub struct Spread;

impl Decision for Spread {
    const NAME: &'static str = "Spread";
    type Command = Scatter;

    fn involves(c: &Scatter, parts: &mut Involves) {
        parts.of::<Pot>(&c.from).of::<Pot>(&c.to);
    }

    fn decide(_: &Reads, c: &Scatter, _: &DecisionCx<'_>) -> Result<Records, String> {
        let mut records = Records::new();
        records.record::<Pot>(&c.from, Coins::Out { n: c.n });
        for _ in 0..c.n {
            records.record::<Pot>(&c.to, Coins::In { n: 1 });
        }
        Ok(records)
    }

    fn reply(_: &Reads, _: &Scatter) {}
}

pub fn scatter(command_id: &str, from: &str, to: &str, n: i64) -> DecideRequest {
    DecideRequest {
        decision: "Spread".into(),
        payload: json!({ "from": from, "to": to, "n": n }),
        meta: SendMeta { command_id: command_id.into(), ..SendMeta::default() },
    }
}

pub fn model() -> Model {
    Model::builder("Coins")
        .aggregate::<Pot>(|a| a.handles::<Fill>())
        .decision::<Move>(|d| d.reads::<Pot>())
        .decision::<Spread>(|d| d.reads::<Pot>())
        .build()
        .expect("valid model")
}

pub fn memory() -> Memory {
    Memory::new(model())
}

pub fn pot(id: &str) -> Address {
    Address::aggregate("Pot", id)
}

pub fn filling(id: &str, n: i64) -> CommandRequest {
    CommandRequest {
        command: "Fill".into(),
        payload: json!({ "n": n }),
        meta: SendMeta { command_id: format!("fill-{id}-{n}"), ..SendMeta::default() },
    }
}

pub fn fill(memory: &Memory, id: &str, n: i64) {
    match memory.send(&pot(id), &filling(id, n)) {
        Ok(CommandResponse::Accepted { .. }) => {}
        other => panic!("fill {id}: {other:?}"),
    }
}

pub fn shift(command_id: &str, from: &str, to: &[&str], n: i64) -> DecideRequest {
    DecideRequest {
        decision: "Move".into(),
        payload: json!({ "from": from, "to": to, "n": n }),
        meta: SendMeta { command_id: command_id.into(), ..SendMeta::default() },
    }
}

pub fn accepted(response: Result<CommandResponse, HostError>) -> Receipt {
    match response {
        Ok(CommandResponse::Accepted { receipt }) => receipt,
        other => panic!("expected a receipt, got {other:?}"),
    }
}

pub fn balance(memory: &Memory, id: &str) -> (Json, u64) {
    let snapshot = memory.read(&pot(id)).expect("read");
    (snapshot.state, snapshot.version)
}

pub fn held(memory: &Memory) -> (usize, usize) {
    let decisions = memory.decisions().expect("decisions");
    let intents = memory.intents().expect("intents");
    (decisions.len(), intents.len())
}

// ---------------------------------------------------------------------------------------------
// Views over every pot. A move never changes the total.
// ---------------------------------------------------------------------------------------------

/// Coins in every pot, at key `all`: ordered, so a decision's events apply there together. It
/// cannot apply an event of pot `poison`.
pub struct Total;

impl View for Total {
    const NAME: &'static str = "Total";
    type State = i64;

    fn initial(_: &str) -> i64 {
        0
    }
}

impl ViewOf<Pot> for Total {
    fn keys(_: &Envelope<Coins>) -> Keys {
        Keys::one("all")
    }

    fn evolve(total: &mut i64, e: &Envelope<Coins>) {
        assert!(e.stream.id != "poison", "poisoned");
        Pot::evolve(total, &e.event);
    }
}

/// The same total, declared `unordered()`: it may show part of a decision.
pub struct Seen;

impl View for Seen {
    const NAME: &'static str = "Seen";
    type State = i64;

    fn initial(_: &str) -> i64 {
        0
    }
}

impl ViewOf<Pot> for Seen {
    fn keys(_: &Envelope<Coins>) -> Keys {
        Keys::one("all")
    }

    fn evolve(total: &mut i64, e: &Envelope<Coins>) {
        Pot::evolve(total, &e.event);
    }
}

/// Each pot's coins, at its own key: a move reaches each key once, so it makes no group.
pub struct Purse;

impl View for Purse {
    const NAME: &'static str = "Purse";
    type State = i64;

    fn initial(_: &str) -> i64 {
        0
    }
}

impl ViewOf<Pot> for Purse {
    fn keys(e: &Envelope<Coins>) -> Keys {
        Keys::one(&e.stream.id)
    }

    fn evolve(total: &mut i64, e: &Envelope<Coins>) {
        Pot::evolve(total, &e.event);
    }
}

/// The model with the views.
pub fn viewed() -> Model {
    Model::builder("Coins")
        .aggregate::<Pot>(|a| a.handles::<Fill>())
        .decision::<Move>(|d| d.reads::<Pot>())
        .view::<Total>(|v| v.of::<Pot>())
        .view::<Seen>(|v| v.of::<Pot>().unordered())
        .view::<Purse>(|v| v.of::<Pot>())
        .build()
        .expect("valid model")
}

pub fn total() -> Address {
    Address::view("Total", "all")
}

pub fn seen() -> Address {
    Address::view("Seen", "all")
}

pub fn purse(id: &str) -> Address {
    Address::view("Purse", id)
}

/// What a view key holds now.
pub fn state(memory: &Memory, key: &Address) -> Json {
    memory.read(key).expect("read").state
}

// ---------------------------------------------------------------------------------------------
// A policy and a saga that decide.
// ---------------------------------------------------------------------------------------------

/// Spills whatever fills pot `cup` into pot `jug`, by a decision.
pub struct Spill;

impl Policy for Spill {
    const NAME: &'static str = "Spill";
}

impl PolicyOf<Pot> for Spill {
    fn react(e: &Envelope<Coins>, effects: &mut Effects) {
        if let (Coins::In { n }, "cup") = (&e.event, e.stream.id.as_str()) {
            effects.decide::<Move>(Shift { from: "cup".into(), to: vec!["jug".into()], n: *n });
        }
    }
}

/// At each pot whose id starts with `tray`, moves 10 coins to pot `box` once it is first
/// filled, and keeps what became of the move.
pub struct Sweeper;

impl Saga for Sweeper {
    const NAME: &'static str = "Sweeper";
    type State = Vec<String>;
}

impl SagaOf<Pot> for Sweeper {
    fn keys(e: &Envelope<Coins>) -> Keys {
        if e.stream.id.starts_with("tray") { Keys::one(&e.stream.id) } else { Keys::none() }
    }

    fn start(e: &Envelope<Coins>, steps: &mut Steps) -> Option<Vec<String>> {
        let Coins::In { .. } = e.event else { return None };
        let from = e.stream.id.clone();
        steps.decide::<Move>(Shift { from, to: vec!["box".into()], n: 10 });
        Some(Vec::new())
    }
}

impl SagaSends<Shift> for Sweeper {
    fn on_reply(heard: &mut Vec<String>, _: &Shift, reply: &Vec<i64>, _: &mut Steps) {
        heard.push(format!("moved: {reply:?}"));
    }

    fn on_rejection(heard: &mut Vec<String>, _: &Shift, why: &String, _: &mut Steps) {
        heard.push(format!("refused: {why}"));
    }
}

/// The model with the views, the policy and the saga.
pub fn reactive() -> Model {
    Model::builder("Coins")
        .aggregate::<Pot>(|a| a.handles::<Fill>())
        .decision::<Move>(|d| d.reads::<Pot>())
        .view::<Total>(|v| v.of::<Pot>())
        .view::<Purse>(|v| v.of::<Pot>())
        .policy::<Spill>(|p| p.of::<Pot>().decides::<Move>())
        .saga::<Sweeper>(|s| s.of::<Pot>().decides::<Move>())
        .build()
        .expect("valid model")
}

pub fn sweeper(id: &str) -> Address {
    Address::new(gesta_core::ObjectKind::Saga, "Sweeper", id)
}

/// The `Spill` policy's object, keyed by the pot it reacts to.
pub fn spill(id: &str) -> Address {
    Address::new(gesta_core::ObjectKind::Policy, "Spill", id)
}
