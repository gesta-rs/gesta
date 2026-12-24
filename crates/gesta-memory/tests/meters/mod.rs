//! Meters that tick, and views many of them feed: the fixture of M22's hot-key suites.
#![allow(dead_code)]

use std::collections::BTreeMap;

use gesta_core::{
    Address, Aggregate, Combine, Command, Cx, Envelope, Event, Handles, Keys, Message, Model,
    ModelBuilder, SendMeta, StoredEvent, StreamId, View, ViewOf, directory::Shape,
};
use gesta_host::{CommandRequest, CommandResponse, Limits};
use gesta_memory::Memory;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Metered {
    Ticked { n: i64 },
}

impl Event for Metered {
    fn kind(&self) -> &'static str {
        "Ticked"
    }
}

/// A meter's total.
pub struct Meter;

impl Aggregate for Meter {
    const NAME: &'static str = "Meter";
    type State = i64;
    type Event = Metered;

    fn initial() -> i64 {
        0
    }

    fn evolve(total: &mut i64, event: &Metered) {
        let Metered::Ticked { n } = event;
        *total += n;
    }
}

/// Tick once for each number, in one commit.
#[derive(Debug, Serialize, Deserialize)]
pub struct Tick {
    pub by: Vec<i64>,
}

impl Command for Tick {
    const NAME: &'static str = "Tick";
    type Reply = i64;
    type Rejection = String;
}

impl Handles<Tick> for Meter {
    fn decide(_: &i64, tick: &Tick, _: &Cx<'_>) -> Result<Vec<Metered>, String> {
        Ok(tick.by.iter().map(|n| Metered::Ticked { n: *n }).collect())
    }

    fn reply(total: &i64, _: &[Metered]) -> i64 {
        *total
    }
}

/// Every meter's ticks, in the order the key applied them. A tick of [`POISON`] cannot be applied.
pub struct Load;

pub const POISON: i64 = 13;

impl View for Load {
    const NAME: &'static str = "Load";
    type State = Vec<(String, i64)>;

    fn initial(_: &str) -> Vec<(String, i64)> {
        Vec::new()
    }
}

impl ViewOf<Meter> for Load {
    fn keys(_: &Envelope<Metered>) -> Keys {
        Keys::one("all")
    }

    fn evolve(load: &mut Vec<(String, i64)>, e: &Envelope<Metered>) {
        let Metered::Ticked { n } = e.event;
        assert_ne!(n, POISON, "poisoned");
        load.push((e.stream.id.clone(), n));
    }
}

/// Every meter's ticks by meter, each meter's in its order: a state that shows which events it
/// holds. `REV` 2 shows each doubled.
pub struct Ticks<const REV: u32 = 1>;

pub type Ticked = BTreeMap<String, Vec<i64>>;

impl<const REV: u32> View for Ticks<REV> {
    const NAME: &'static str = "Ticks";
    const REV: u32 = REV;
    type State = Ticked;

    fn initial(_: &str) -> Ticked {
        Ticked::new()
    }
}

impl<const REV: u32> ViewOf<Meter> for Ticks<REV> {
    fn keys(_: &Envelope<Metered>) -> Keys {
        Keys::one("all")
    }

    fn evolve(ticks: &mut Ticked, e: &Envelope<Metered>) {
        let Metered::Ticked { n } = e.event;
        ticks.entry(e.stream.id.clone()).or_default().push(n * i64::from(REV));
    }
}

impl<const REV: u32> Combine for Ticks<REV> {
    fn combine(_: &str, parts: &[Ticked]) -> Ticked {
        parts.iter().flatten().map(|(id, ns)| (id.clone(), ns.clone())).collect()
    }
}

/// Meters, and `Ticks` split into `parts`, unsplit when `None`, with `relays` if any.
pub fn ticking<const REV: u32>(parts: Option<u32>, relays: Option<u32>) -> Model {
    let model = Model::builder("Test").aggregate::<Meter>(|a| a.handles::<Tick>());
    let model = model.view::<Ticks<REV>>(|v| {
        let v = v.of::<Meter>().unordered();
        let v = parts.into_iter().fold(v, |v, parts| v.split(parts));
        relays.into_iter().fold(v, |v, relays| v.relays(relays))
    });
    model.build().unwrap()
}

pub fn all_ticks() -> Address {
    Address::view("Ticks", "all")
}

pub fn builder() -> ModelBuilder {
    Model::builder("Test")
        .aggregate::<Meter>(|a| a.handles::<Tick>())
        .view::<Load>(|v| v.of::<Meter>())
}

/// A memory of the fixture: one directory node, and attempts enough for any run of faults.
pub fn meters() -> Memory {
    memory(builder().build().unwrap())
}

pub fn memory(model: Model) -> Memory {
    let memory = Memory::new(model);
    memory.set_limits(limits()).unwrap();
    memory
}

pub fn limits() -> Limits {
    Limits { directory: Shape { depth: 0, leaf: 256 }, max_attempts: 1_000, ..Limits::default() }
}

pub fn meter(id: &str) -> Address {
    Address::aggregate("Meter", id)
}

pub fn load() -> Address {
    Address::view("Load", "all")
}

pub fn tick(command_id: &str, by: &[i64]) -> CommandRequest {
    CommandRequest {
        command: "Tick".into(),
        payload: json!({ "by": by }),
        meta: SendMeta {
            command_id: command_id.into(),
            correlation_id: command_id.into(),
            ..SendMeta::default()
        },
    }
}

/// Meter `id` ticks once for each of `by`, in one commit.
#[track_caller]
pub fn ticks(memory: &Memory, id: &str, by: &[i64]) {
    let next = memory.read(&meter(id)).unwrap().version + 1;
    let answer = memory.send(&meter(id), &tick(&format!("{id}-{next}"), by));
    assert!(matches!(answer, Ok(CommandResponse::Accepted { .. })), "{answer:?}");
}

/// Meter `id`'s events, as deliveries to a view key.
pub fn deliveries(memory: &Memory, id: &str) -> Vec<Message> {
    let source = StreamId::new("Meter", id);
    let events: Vec<StoredEvent> = memory.events(&source).unwrap();
    events
        .into_iter()
        .map(|event| Message::Event {
            source: source.clone(),
            event,
            marks: Vec::new(),
            group: None,
        })
        .collect()
}
