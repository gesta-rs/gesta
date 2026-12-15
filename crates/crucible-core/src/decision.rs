//! Decisions: one command decided against several aggregate instances at once.
//!
//! A [`Decision`] names the instances a command involves ([`Decision::involves`]), reads them
//! together, and records events on each ([`Records`]). Every event commits, or none does: the
//! host runs a two-phase commit across the instances' objects. Each instance folds what is
//! recorded on it with its own `evolve`, so views, projections and policies see those events like
//! any other.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;

use crate::kit::{Message, Outgoing};
use crate::model::{decode, encode};
use crate::{Address, Aggregate, Command, Context, Json, KitError, Millis, SendMeta};

/// A command decided against several aggregate instances at once.
///
/// It reads the instances [`Decision::involves`] names, decides against all their states
/// together, and records events on them. Every event commits, or none does: a move between
/// accounts never debits one without crediting the other. A decision keeps no state of its own.
///
/// `decide` and `reply` are pure and synchronous, as an aggregate's are, and must not panic.
pub trait Decision: 'static {
    /// Stable name, e.g. `"Move"`: on the wire and in routes (`POST /decide/Move`).
    const NAME: &'static str;
    /// The command decided. Its `Reply` and `Rejection` are the decision's.
    type Command: Command;

    /// The instances `command` involves, of any aggregate types the decision reads
    /// ([`DecisionBuilder::reads`]). Naming an instance twice names it once.
    fn involves(command: &Self::Command, parts: &mut Involves);

    /// Decide against every involved instance's state: the events to record on each, an empty
    /// [`Records`] for an accepted no-op, or a rejection.
    fn decide(
        reads: &Reads,
        command: &Self::Command,
        cx: &DecisionCx<'_>,
    ) -> Result<Records, <Self::Command as Command>::Rejection>;

    /// The reply, from each instance's state after the events recorded on it.
    fn reply(after: &Reads, command: &Self::Command) -> <Self::Command as Command>::Reply;
}

/// The instances one command involves ([`Decision::involves`]), in the order named.
#[derive(Debug, Default)]
pub struct Involves {
    parts: Vec<Address>,
}

impl Involves {
    /// Involve instance `id` of aggregate `A`.
    pub fn of<A: Aggregate>(&mut self, id: impl Into<String>) -> &mut Self {
        let address = Address::aggregate(A::NAME, id);
        if !self.parts.contains(&address) {
            self.parts.push(address);
        }
        self
    }
}

/// The instances `command` involves, in the order named: at least one.
fn involved<D: Decision>(command: &D::Command) -> Result<Vec<Address>, KitError> {
    let mut involves = Involves::default();
    D::involves(command, &mut involves);
    if involves.parts.is_empty() {
        return Err(KitError::NothingInvolved { decision: D::NAME.into() });
    }
    Ok(involves.parts)
}

/// A decision a policy or saga sent ([`crate::Effects::decide`], [`crate::Steps::decide`]),
/// before its kit gives it an id.
#[derive(Debug)]
pub(crate) struct PendingDecide {
    decision: &'static str,
    /// The instance its command involves whose object name sorts first.
    primary: Address,
    payload: Json,
}

impl PendingDecide {
    pub(crate) fn new<D: Decision>(command: &D::Command) -> Result<Self, KitError> {
        let payload = serde_json::to_value(command)
            .map_err(|error| KitError::encode(<D::Command as Command>::NAME, error))?;
        // Every object name of a model is `{model}.` and then the address, so ordering the
        // addresses' text orders their object names.
        let primary = involved::<D>(command)?
            .into_iter()
            .min_by_key(ToString::to_string)
            .ok_or_else(|| KitError::NothingInvolved { decision: D::NAME.into() })?;
        Ok(Self { decision: D::NAME, primary, payload })
    }

    /// The message to the primary, under `meta`'s id, if `consumer` declared the decision.
    pub(crate) fn outgoing(
        self,
        consumer: &str,
        declared: &BTreeSet<&'static str>,
        meta: SendMeta,
    ) -> Result<Outgoing, KitError> {
        if !declared.contains(self.decision) {
            return Err(KitError::UndeclaredDecision {
                consumer: consumer.into(),
                decision: self.decision.into(),
            });
        }
        Ok(Outgoing {
            target: self.primary.into(),
            message: Message::Decide {
                decision: self.decision.into(),
                payload: self.payload,
                meta,
            },
        })
    }
}

/// What a decision knows besides the states and the command.
#[derive(Debug, Clone, Copy)]
pub struct DecisionCx<'a> {
    /// The host's clock when the decision was made.
    pub now: Millis,
    pub command_id: &'a str,
    pub context: &'a Context,
}

struct Entry {
    version: u64,
    state: Box<dyn Any>,
}

/// The involved instances' states: as read, in `decide`; after their events, in `reply`.
pub struct Reads {
    entries: BTreeMap<Address, Entry>,
}

impl Reads {
    /// Instance `id` of `A`'s state: `A::initial()` for one that never committed. `None` for an
    /// instance the command does not involve.
    pub fn state<A: Aggregate>(&self, id: &str) -> Option<&A::State> {
        let entry = self.entries.get(&Address::aggregate(A::NAME, id))?;
        entry.state.downcast_ref::<A::State>()
    }

    /// Instance `id` of `A`'s version: 0 for one that never committed.
    pub fn version<A: Aggregate>(&self, id: &str) -> Option<u64> {
        self.entries.get(&Address::aggregate(A::NAME, id)).map(|entry| entry.version)
    }
}

/// The events a decision records, each on one involved instance ([`Records::record`]).
#[derive(Debug, Default)]
pub struct Records {
    records: Vec<(Address, Json)>,
    error: Option<KitError>,
}

impl Records {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record `event` on instance `id` of `A`, which folds it with its own `evolve`.
    pub fn record<A: Aggregate>(&mut self, id: impl Into<String>, event: A::Event) -> &mut Self {
        match encode(format_args!("{} event", A::NAME), &event) {
            Ok(json) => self.records.push((Address::aggregate(A::NAME, id), json)),
            Err(error) => {
                self.error.get_or_insert(error);
            }
        }
        self
    }
}

type DecodeStateFn = Box<dyn Fn(Option<&Json>) -> Result<Box<dyn Any>, KitError> + Send + Sync>;
type EvolveFn = Box<dyn Fn(&mut dyn Any, &Json) -> Result<(), KitError> + Send + Sync>;

/// How a decision reads one aggregate type: its state decoded, its events folded.
pub(crate) struct ReadCodec {
    decode: DecodeStateFn,
    evolve: EvolveFn,
}

/// Declares the aggregate types a decision reads. See [`crate::ModelBuilder::decision`].
pub struct DecisionBuilder<D: Decision> {
    pub(crate) reads: Vec<(&'static str, ReadCodec)>,
    _marker: PhantomData<fn() -> D>,
}

impl<D: Decision> DecisionBuilder<D> {
    pub(crate) fn new() -> Self {
        Self { reads: Vec::new(), _marker: PhantomData }
    }

    /// The decision reads, and records on, instances of `A`.
    pub fn reads<A: Aggregate>(mut self) -> Self {
        if self.reads.iter().any(|(name, _)| *name == A::NAME) {
            return self;
        }
        let codec = ReadCodec {
            decode: Box::new(|json| {
                let state: A::State = match json {
                    Some(json) => decode(format_args!("{} state", A::NAME), json)?,
                    None => A::initial(),
                };
                Ok(Box::new(state))
            }),
            evolve: Box::new(|state, json| {
                let event: A::Event = decode(format_args!("{} event", A::NAME), json)?;
                if let Some(state) = state.downcast_mut::<A::State>() {
                    A::evolve(state, &event);
                }
                Ok(())
            }),
        };
        self.reads.push((A::NAME, codec));
        self
    }
}

/// One involved instance as the primary read it: its state (`None` before its first commit)
/// and version.
#[derive(Debug, Clone, PartialEq)]
pub struct DecisionRead {
    pub address: Address,
    pub state: Option<Json>,
    pub version: u64,
}

/// What a decision decides from ([`DecisionKit::decide`]).
pub struct DecideInput<'a> {
    pub payload: &'a Json,
    /// Every involved instance, in the order [`DecisionKit::involves`] gave them.
    pub reads: &'a [DecisionRead],
    pub meta: &'a SendMeta,
    pub now: Millis,
}

/// What one involved instance records: none for one that was only read.
#[derive(Debug, Clone, PartialEq)]
pub struct DecisionPart {
    pub address: Address,
    pub events: Vec<Json>,
}

/// What a decision decided.
#[derive(Debug, Clone, PartialEq)]
pub enum Decided {
    Rejected {
        rejection: Json,
    },
    /// A part for every involved instance, in the order read.
    Accepted {
        parts: Vec<DecisionPart>,
        reply: Json,
    },
}

/// A decision, erased to JSON.
pub trait DecisionKit: Send + Sync {
    fn name(&self) -> &'static str;
    /// Its command's name, which a saga's outcome handlers are keyed by.
    fn command(&self) -> &'static str;
    /// The aggregate types it reads.
    fn reads(&self) -> Vec<&'static str>;
    /// The instances a command involves, each once, in the order named.
    fn involves(&self, payload: &Json) -> Result<Vec<Address>, KitError>;
    /// Decide, record and reply. Pure: the host commits the parts.
    fn decide(&self, input: DecideInput<'_>) -> Result<Decided, KitError>;
}

pub(crate) struct DecisionKitImpl<D: Decision> {
    reads: BTreeMap<&'static str, ReadCodec>,
    _marker: PhantomData<fn() -> D>,
}

impl<D: Decision> DecisionKitImpl<D> {
    pub(crate) fn new(builder: DecisionBuilder<D>) -> Self {
        Self { reads: builder.reads.into_iter().collect(), _marker: PhantomData }
    }

    fn decode(&self, payload: &Json) -> Result<D::Command, KitError> {
        decode(format_args!("command {}", <D::Command as Command>::NAME), payload)
    }

    fn codec(&self, address: &Address) -> Result<&ReadCodec, KitError> {
        self.reads.get(address.name.as_str()).ok_or_else(|| KitError::UndeclaredRead {
            decision: D::NAME.into(),
            aggregate: address.name.clone(),
        })
    }
}

impl<D: Decision> DecisionKit for DecisionKitImpl<D> {
    fn name(&self) -> &'static str {
        D::NAME
    }

    fn reads(&self) -> Vec<&'static str> {
        self.reads.keys().copied().collect()
    }

    fn command(&self) -> &'static str {
        <D::Command as Command>::NAME
    }

    fn involves(&self, payload: &Json) -> Result<Vec<Address>, KitError> {
        let command = self.decode(payload)?;
        let parts = involved::<D>(&command)?;
        for address in &parts {
            self.codec(address)?;
        }
        Ok(parts)
    }

    fn decide(&self, input: DecideInput<'_>) -> Result<Decided, KitError> {
        let command = self.decode(input.payload)?;
        let mut entries = BTreeMap::new();
        for read in input.reads {
            let codec = self.codec(&read.address)?;
            let state = (codec.decode)(read.state.as_ref())?;
            entries.insert(read.address.clone(), Entry { version: read.version, state });
        }
        let mut reads = Reads { entries };
        let cx = DecisionCx {
            now: input.now,
            command_id: &input.meta.command_id,
            context: &input.meta.context,
        };
        let records = match D::decide(&reads, &command, &cx) {
            Err(rejection) => {
                let what = format_args!("{} rejection", D::NAME);
                return Ok(Decided::Rejected { rejection: encode(what, &rejection)? });
            }
            Ok(records) => records,
        };
        if let Some(error) = records.error {
            return Err(error);
        }
        let mut parts: Vec<DecisionPart> = input
            .reads
            .iter()
            .map(|read| DecisionPart { address: read.address.clone(), events: Vec::new() })
            .collect();
        for (address, event) in records.records {
            let (Some(part), Some(entry)) = (
                parts.iter_mut().find(|part| part.address == address),
                reads.entries.get_mut(&address),
            ) else {
                return Err(KitError::NotInvolved {
                    decision: D::NAME.into(),
                    instance: format!("{}/{}", address.name, address.key),
                });
            };
            (self.codec(&address)?.evolve)(entry.state.as_mut(), &event)?;
            entry.version = entry.version.saturating_add(1);
            part.events.push(event);
        }
        let reply = D::reply(&reads, &command);
        let reply = encode(format_args!("{} reply", D::NAME), &reply)?;
        Ok(Decided::Accepted { parts, reply })
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use super::*;
    use crate::{
        Address, Aggregate, Command, Cx, DefinitionError, Effects, Envelope, Event, EventMeta,
        Handles, Keys, KitError, Message, Model, ObjectKind, Outcome, Policy, PolicyOf,
        RESERVED_ID_PREFIX, RecordInput, Saga, SagaOf, SagaSends, SendMeta, Steps, StoredEvent,
        StreamId,
    };

    struct Pot;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(tag = "type")]
    enum PotEvent {
        In { n: i64 },
        Out { n: i64 },
    }

    impl Event for PotEvent {
        fn kind(&self) -> &'static str {
            match self {
                Self::In { .. } => "In",
                Self::Out { .. } => "Out",
            }
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Fill {
        n: i64,
    }

    impl Command for Fill {
        const NAME: &'static str = "Fill";
        type Reply = ();
        type Rejection = ();
    }

    impl Aggregate for Pot {
        const NAME: &'static str = "Pot";
        type State = i64;
        type Event = PotEvent;

        fn initial() -> i64 {
            0
        }

        fn evolve(state: &mut i64, event: &PotEvent) {
            match event {
                PotEvent::In { n } => *state += n,
                PotEvent::Out { n } => *state -= n,
            }
        }
    }

    impl Handles<Fill> for Pot {
        fn decide(_: &i64, command: &Fill, _: &Cx<'_>) -> Result<Vec<PotEvent>, ()> {
            Ok(vec![PotEvent::In { n: command.n }])
        }

        fn reply(_: &i64, _: &[PotEvent]) {}
    }

    struct Log;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(tag = "type")]
    enum LogEvent {
        Noted { text: String },
    }

    impl Event for LogEvent {
        fn kind(&self) -> &'static str {
            "Noted"
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Note {
        text: String,
    }

    impl Command for Note {
        const NAME: &'static str = "Note";
        type Reply = ();
        type Rejection = ();
    }

    impl Aggregate for Log {
        const NAME: &'static str = "Log";
        type State = Vec<String>;
        type Event = LogEvent;

        fn initial() -> Vec<String> {
            Vec::new()
        }

        fn evolve(state: &mut Vec<String>, event: &LogEvent) {
            let LogEvent::Noted { text } = event;
            state.push(text.clone());
        }
    }

    impl Handles<Note> for Log {
        fn decide(_: &Vec<String>, command: &Note, _: &Cx<'_>) -> Result<Vec<LogEvent>, ()> {
            Ok(vec![LogEvent::Noted { text: command.text.clone() }])
        }

        fn reply(_: &Vec<String>, _: &[LogEvent]) {}
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Shift {
        from: String,
        to: String,
        n: i64,
        #[serde(default)]
        note: Option<String>,
    }

    impl Command for Shift {
        const NAME: &'static str = "Shift";
        type Reply = (i64, i64);
        type Rejection = String;
    }

    /// Moves `n` from one pot to another, and notes it in the log when asked.
    struct Move;

    impl Decision for Move {
        const NAME: &'static str = "Move";
        type Command = Shift;

        fn involves(command: &Shift, parts: &mut Involves) {
            parts.of::<Pot>(&command.from).of::<Pot>(&command.to);
            if command.note.is_some() {
                parts.of::<Log>("log");
            }
        }

        fn decide(reads: &Reads, command: &Shift, cx: &DecisionCx<'_>) -> Result<Records, String> {
            let from = reads.state::<Pot>(&command.from).copied().unwrap_or_default();
            if from < command.n {
                return Err(format!("short by {}", command.n - from));
            }
            let mut records = Records::new();
            records
                .record::<Pot>(&command.from, PotEvent::Out { n: command.n })
                .record::<Pot>(&command.to, PotEvent::In { n: command.n });
            if let Some(note) = &command.note {
                let text = format!("{} at {}: {note}", cx.command_id, cx.now);
                records.record::<Log>("log", LogEvent::Noted { text });
            }
            Ok(records)
        }

        fn reply(after: &Reads, command: &Shift) -> (i64, i64) {
            let balance = |id: &str| after.state::<Pot>(id).copied().unwrap_or_default();
            (balance(&command.from), balance(&command.to))
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Look {
        id: String,
    }

    impl Command for Look {
        const NAME: &'static str = "Look";
        type Reply = (i64, u64);
        type Rejection = ();
    }

    /// Reads one pot and records nothing.
    struct Peek;

    impl Decision for Peek {
        const NAME: &'static str = "Peek";
        type Command = Look;

        fn involves(command: &Look, parts: &mut Involves) {
            parts.of::<Pot>(&command.id);
        }

        fn decide(_: &Reads, _: &Look, _: &DecisionCx<'_>) -> Result<Records, ()> {
            Ok(Records::new())
        }

        fn reply(after: &Reads, command: &Look) -> (i64, u64) {
            let state = after.state::<Pot>(&command.id).copied().unwrap_or(-1);
            (state, after.version::<Pot>(&command.id).unwrap_or(u64::MAX))
        }
    }

    /// Records on a pot it does not involve.
    struct Stray;

    impl Decision for Stray {
        const NAME: &'static str = "Stray";
        type Command = Look;

        fn involves(command: &Look, parts: &mut Involves) {
            parts.of::<Pot>(&command.id);
        }

        fn decide(_: &Reads, _: &Look, _: &DecisionCx<'_>) -> Result<Records, ()> {
            let mut records = Records::new();
            records.record::<Pot>("elsewhere", PotEvent::In { n: 1 });
            Ok(records)
        }

        fn reply(_: &Reads, _: &Look) -> (i64, u64) {
            (0, 0)
        }
    }

    struct Echo;

    impl Policy for Echo {
        const NAME: &'static str = "Echo";
    }

    impl PolicyOf<Pot> for Echo {
        fn react(envelope: &Envelope<PotEvent>, effects: &mut Effects) {
            if let PotEvent::In { .. } = envelope.event {
                effects.send::<Log, Note>("log", Note { text: "filled".into() });
            }
        }
    }

    /// Involves no one.
    struct Void;

    impl Decision for Void {
        const NAME: &'static str = "Void";
        type Command = Look;

        fn involves(_: &Look, _: &mut Involves) {}

        fn decide(_: &Reads, _: &Look, _: &DecisionCx<'_>) -> Result<Records, ()> {
            Ok(Records::new())
        }

        fn reply(_: &Reads, _: &Look) -> (i64, u64) {
            (0, 0)
        }
    }

    /// Moves whatever fills a pot on to pot `a`, by a decision.
    struct Sweep;

    impl Policy for Sweep {
        const NAME: &'static str = "Sweep";
    }

    impl PolicyOf<Pot> for Sweep {
        fn react(envelope: &Envelope<PotEvent>, effects: &mut Effects) {
            if let PotEvent::In { n } = envelope.event {
                let from = envelope.stream.id.clone();
                effects.decide::<Move>(Shift { from, to: "a".into(), n, note: None });
                effects.decide::<Void>(Look { id: "none".into() });
            }
        }
    }

    /// The same, as a saga that keeps what became of each move.
    struct Mover;

    impl Saga for Mover {
        const NAME: &'static str = "Mover";
        type State = Vec<String>;
    }

    impl SagaOf<Pot> for Mover {
        fn keys(envelope: &Envelope<PotEvent>) -> Keys {
            Keys::one(&envelope.stream.id)
        }

        fn start(envelope: &Envelope<PotEvent>, steps: &mut Steps) -> Option<Vec<String>> {
            let PotEvent::In { n } = envelope.event else { return None };
            let from = envelope.stream.id.clone();
            steps.decide::<Move>(Shift { from, to: "a".into(), n, note: None });
            Some(Vec::new())
        }
    }

    impl SagaSends<Shift> for Mover {
        fn on_reply(heard: &mut Vec<String>, _: &Shift, reply: &(i64, i64), _: &mut Steps) {
            heard.push(format!("moved: {reply:?}"));
        }

        fn on_rejection(heard: &mut Vec<String>, _: &Shift, why: &String, _: &mut Steps) {
            heard.push(format!("refused: {why}"));
        }
    }

    fn model() -> Model {
        Model::builder("Test")
            .aggregate::<Pot>(|a| a.handles::<Fill>())
            .aggregate::<Log>(|a| a.handles::<Note>())
            .policy::<Echo>(|p| p.of::<Pot>().sends::<Log, Note>())
            .decision::<Move>(|d| d.reads::<Pot>().reads::<Log>())
            .decision::<Peek>(|d| d.reads::<Pot>())
            .decision::<Stray>(|d| d.reads::<Pot>())
            .decision::<Void>(|d| d.reads::<Pot>())
            .build()
            .unwrap()
    }

    fn stored(seq: u64, payload: Json, hlc: u64) -> StoredEvent {
        StoredEvent {
            seq,
            kind: "In".into(),
            rev: 1,
            payload,
            meta: EventMeta {
                command_id: "fill-1".into(),
                correlation_id: "corr".into(),
                at: 0,
                hlc,
                decision: None,
            },
        }
    }

    fn meta(id: &str) -> SendMeta {
        SendMeta { command_id: id.into(), correlation_id: id.into(), ..SendMeta::default() }
    }

    fn pot(id: &str, state: Option<i64>, version: u64) -> DecisionRead {
        DecisionRead {
            address: Address::aggregate("Pot", id),
            state: state.map(|n| json!(n)),
            version,
        }
    }

    fn decide(name: &str, payload: Json, reads: &[DecisionRead]) -> Result<Decided, KitError> {
        let model = model();
        let kit = model.decision(name).unwrap();
        kit.decide(DecideInput { payload: &payload, reads, meta: &meta("cmd-1"), now: 42 })
    }

    #[test]
    fn a_decision_reads_every_instance_and_records_on_each() {
        let payload = json!({"from": "a", "to": "b", "n": 4});
        let decided = decide("Move", payload, &[pot("a", Some(10), 3), pot("b", None, 0)]).unwrap();
        assert_eq!(
            decided,
            Decided::Accepted {
                parts: vec![
                    DecisionPart {
                        address: Address::aggregate("Pot", "a"),
                        events: vec![json!({"type": "Out", "n": 4})],
                    },
                    DecisionPart {
                        address: Address::aggregate("Pot", "b"),
                        events: vec![json!({"type": "In", "n": 4})],
                    },
                ],
                reply: json!([6, 4]),
            }
        );
    }

    #[test]
    fn involves_names_each_instance_once_in_the_order_given() {
        let model = model();
        let kit = model.decision("Move").unwrap();
        let involved = kit.involves(&json!({"from": "b", "to": "a", "n": 1, "note": "x"})).unwrap();
        assert_eq!(
            involved,
            [
                Address::aggregate("Pot", "b"),
                Address::aggregate("Pot", "a"),
                Address::aggregate("Log", "log"),
            ]
        );
        let once = kit.involves(&json!({"from": "a", "to": "a", "n": 1})).unwrap();
        assert_eq!(once, [Address::aggregate("Pot", "a")]);
    }

    #[test]
    fn a_decision_records_on_instances_of_several_aggregate_types() {
        let payload = json!({"from": "a", "to": "b", "n": 1, "note": "rent"});
        let log =
            DecisionRead { address: Address::aggregate("Log", "log"), state: None, version: 0 };
        let decided =
            decide("Move", payload, &[pot("a", Some(5), 1), pot("b", Some(0), 1), log]).unwrap();
        let Decided::Accepted { parts, .. } = decided else { panic!("expected accept") };
        assert_eq!(parts[2].address, Address::aggregate("Log", "log"));
        assert_eq!(parts[2].events, [json!({"type": "Noted", "text": "cmd-1 at 42: rent"})]);
    }

    #[test]
    fn a_rejection_records_nothing() {
        let payload = json!({"from": "a", "to": "b", "n": 4});
        let decided = decide("Move", payload, &[pot("a", Some(1), 1), pot("b", None, 0)]).unwrap();
        assert_eq!(decided, Decided::Rejected { rejection: json!("short by 3") });
    }

    #[test]
    fn an_instance_never_committed_reads_as_initial_at_version_zero() {
        let decided = decide("Peek", json!({"id": "new"}), &[pot("new", None, 0)]).unwrap();
        assert_eq!(
            decided,
            Decided::Accepted {
                parts: vec![DecisionPart {
                    address: Address::aggregate("Pot", "new"),
                    events: vec![]
                }],
                reply: json!([0, 0]),
            }
        );
        let decided = decide("Peek", json!({"id": "old"}), &[pot("old", Some(7), 5)]).unwrap();
        let Decided::Accepted { reply, .. } = decided else { panic!("expected accept") };
        assert_eq!(reply, json!([7, 5]));
    }

    #[test]
    fn recording_on_an_instance_not_involved_fails() {
        let error = decide("Stray", json!({"id": "a"}), &[pot("a", None, 0)]).unwrap_err();
        assert_eq!(
            error,
            KitError::NotInvolved { decision: "Stray".into(), instance: "Pot/elsewhere".into() }
        );
    }

    #[test]
    fn involving_an_aggregate_the_decision_does_not_read_fails() {
        let model = Model::builder("Test")
            .aggregate::<Pot>(|a| a.handles::<Fill>())
            .aggregate::<Log>(|a| a.handles::<Note>())
            .decision::<Move>(|d| d.reads::<Pot>())
            .build()
            .unwrap();
        let kit = model.decision("Move").unwrap();
        let error =
            kit.involves(&json!({"from": "a", "to": "b", "n": 1, "note": "x"})).unwrap_err();
        assert_eq!(
            error,
            KitError::UndeclaredRead { decision: "Move".into(), aggregate: "Log".into() }
        );
    }

    #[test]
    fn the_builder_reports_every_decision_error() {
        let errors = Model::builder("Test")
            .aggregate::<Pot>(|a| a.handles::<Fill>())
            .decision::<Move>(|d| d.reads::<Pot>().reads::<Log>())
            .decision::<Peek>(|d| d)
            .decision::<Stray>(|d| d.reads::<Pot>())
            .decision::<Stray>(|d| d.reads::<Pot>())
            .build()
            .unwrap_err();
        assert!(errors.contains(&DefinitionError::UnknownRead {
            decision: "Move".into(),
            aggregate: "Log".into()
        }));
        assert!(errors.contains(&DefinitionError::NoReads { decision: "Peek".into() }));
        assert!(errors.contains(&DefinitionError::DuplicateDecision { decision: "Stray".into() }));
        assert_eq!(errors.len(), 3, "{errors:?}");
    }

    #[test]
    fn a_part_reaches_policies_as_a_commands_events_do_unlike_recorded_history() {
        let model = model();
        let kit = model.aggregate("Pot").unwrap();
        let events = [json!({"type": "In", "n": 2})];
        let meta = meta("cmd-1");
        let input = || RecordInput {
            id: "a",
            state: None,
            version: 0,
            events: &events,
            stored_as: &[],
            meta: &meta,
            now: 42,
            hlc: 9_000,
            decision: None,
        };
        let to_echo = |commit: &crate::Commit| {
            commit
                .outbox
                .iter()
                .filter(|out| out.target.object().is_some_and(|address| address.name == "Echo"))
                .count()
        };
        let part = kit.part(input()).unwrap();
        assert_eq!(part.state, json!(2));
        assert_eq!(part.version, 1);
        assert_eq!(to_echo(&part), 1);
        assert_eq!(to_echo(&kit.record(input()).unwrap()), 0);
    }

    #[test]
    fn a_decision_that_involves_no_one_fails() {
        let model = model();
        let kit = model.decision("Void").unwrap();
        let error = kit.involves(&json!({"id": "a"})).unwrap_err();
        assert_eq!(error, KitError::NothingInvolved { decision: "Void".into() });
    }

    fn swept() -> Model {
        Model::builder("Test")
            .aggregate::<Pot>(|a| a.handles::<Fill>())
            .aggregate::<Log>(|a| a.handles::<Note>())
            .policy::<Sweep>(|p| p.of::<Pot>().decides::<Move>().decides::<Void>())
            .saga::<Mover>(|s| s.of::<Pot>().decides::<Move>())
            .decision::<Move>(|d| d.reads::<Pot>().reads::<Log>())
            .decision::<Void>(|d| d.reads::<Pot>())
            .build()
            .unwrap()
    }

    #[test]
    fn a_policy_deciding_what_it_did_not_declare_or_what_involves_no_one_fails() {
        let model = Model::builder("Test")
            .aggregate::<Pot>(|a| a.handles::<Fill>())
            .aggregate::<Log>(|a| a.handles::<Note>())
            .policy::<Only>(|p| p.of::<Pot>())
            .decision::<Move>(|d| d.reads::<Pot>().reads::<Log>())
            .build()
            .unwrap();
        let policy = model.consumer(ObjectKind::Policy, "Only").unwrap();
        let source = StreamId::new("Pot", "b");
        let event = stored(3, json!({"type": "In", "n": 2}), 77);
        let error = policy.apply("b", &mut Json::Null, &source, &event, &[]).unwrap_err();
        assert_eq!(
            error,
            KitError::UndeclaredDecision { consumer: "Only".into(), decision: "Move".into() }
        );

        let model = swept();
        let policy = model.consumer(ObjectKind::Policy, "Sweep").unwrap();
        let error = policy.apply("b", &mut Json::Null, &source, &event, &[]).unwrap_err();
        // A decision with no primary fails the reaction.
        assert_eq!(error, KitError::NothingInvolved { decision: "Void".into() });
    }

    #[test]
    fn a_policys_decision_is_sent_to_the_instance_whose_name_sorts_first() {
        let model = Model::builder("Test")
            .aggregate::<Pot>(|a| a.handles::<Fill>())
            .aggregate::<Log>(|a| a.handles::<Note>())
            .policy::<Only>(|p| p.of::<Pot>().decides::<Move>())
            .decision::<Move>(|d| d.reads::<Pot>().reads::<Log>())
            .build()
            .unwrap();
        let policy = model.consumer(ObjectKind::Policy, "Only").unwrap();
        let source = StreamId::new("Pot", "b");
        let event = stored(3, json!({"type": "In", "n": 2}), 77);
        let first = policy.apply("b", &mut Json::Null, &source, &event, &[]).unwrap();
        let again = policy.apply("b", &mut Json::Null, &source, &event, &[]).unwrap();
        assert_eq!(first, again);
        assert_eq!(first.outbox.len(), 1);
        // `Pot/a` sorts before `Pot/b`: the decision goes to it.
        assert_eq!(first.outbox[0].target, Address::aggregate("Pot", "a").into());
        let Message::Decide { decision, payload, meta } = &first.outbox[0].message else {
            panic!("expected a decision, got {:?}", first.outbox[0].message)
        };
        assert_eq!(decision, "Move");
        assert_eq!(payload, &json!({"from": "b", "to": "a", "n": 2, "note": null}));
        assert_eq!(meta.correlation_id, "corr");
        // What the decision records is stamped after the event that caused it.
        assert_eq!(meta.hlc, 77);
        assert!(meta.command_id.starts_with(RESERVED_ID_PREFIX), "{}", meta.command_id);

        let later = stored(4, json!({"type": "In", "n": 2}), 78);
        let next = policy.apply("b", &mut Json::Null, &source, &later, &[]).unwrap();
        let Message::Decide { meta: next, .. } = &next.outbox[0].message else { panic!() };
        assert_ne!(next.command_id, meta.command_id);
    }

    /// Sweeps with one decision only.
    struct Only;

    impl Policy for Only {
        const NAME: &'static str = "Only";
    }

    impl PolicyOf<Pot> for Only {
        fn react(envelope: &Envelope<PotEvent>, effects: &mut Effects) {
            if let PotEvent::In { n } = envelope.event {
                let from = envelope.stream.id.clone();
                effects.decide::<Move>(Shift { from, to: "a".into(), n, note: None });
            }
        }
    }

    #[test]
    fn a_saga_decides_under_its_numbered_ids_and_hears_the_outcome_by_its_command() {
        let model = swept();
        let saga = model.consumer(ObjectKind::Saga, "Mover").unwrap();
        let source = StreamId::new("Pot", "b");
        let event = stored(3, json!({"type": "In", "n": 2}), 77);
        let mut record = Json::Null;
        let started = saga.apply("b", &mut record, &source, &event, &[]).unwrap();
        assert_eq!(started.outbox.len(), 1);
        assert_eq!(started.outbox[0].target, Address::aggregate("Pot", "a").into());
        let Message::Decide { decision, payload, meta } = &started.outbox[0].message else {
            panic!("expected a decision, got {:?}", started.outbox[0].message)
        };
        assert_eq!(decision, "Move");
        assert!(meta.command_id.starts_with(RESERVED_ID_PREFIX), "{}", meta.command_id);
        assert_eq!(record["sent"], json!(1));

        let refused = Outcome::Rejected { rejection: json!("short by 1") };
        saga.outcome("b", &mut record, "Shift", payload, &refused, 0).unwrap();
        let accepted = Outcome::Accepted { reply: json!([0, 2]), hlc: 90, marks: Vec::new() };
        saga.outcome("b", &mut record, "Shift", payload, &accepted, 0).unwrap();
        assert_eq!(record["state"], json!(["refused: short by 1", "moved: (0, 2)"]));
    }

    #[test]
    fn a_consumer_that_decides_a_decision_the_model_lacks_is_a_definition_error() {
        let errors = Model::builder("Test")
            .aggregate::<Pot>(|a| a.handles::<Fill>())
            .aggregate::<Log>(|a| a.handles::<Note>())
            .policy::<Sweep>(|p| p.of::<Pot>().decides::<Move>().decides::<Void>())
            .saga::<Mover>(|s| s.of::<Pot>().decides::<Move>())
            .decision::<Void>(|d| d.reads::<Pot>())
            .build()
            .unwrap_err();
        assert!(errors.contains(&DefinitionError::UnknownDecision {
            kind: ObjectKind::Policy,
            name: "Sweep".into(),
            decision: "Move".into(),
        }));
        assert!(errors.contains(&DefinitionError::UnknownDecision {
            kind: ObjectKind::Saga,
            name: "Mover".into(),
            decision: "Move".into(),
        }));
        assert_eq!(errors.len(), 2, "{errors:?}");
    }
}
