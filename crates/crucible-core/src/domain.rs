use std::{collections::BTreeMap, fmt::Debug};

use serde::{Serialize, de::DeserializeOwned};

use crate::{
    Json, KitError, StreamId,
    bindings::{Binding, Queue},
    json::derive_id,
};

/// Milliseconds since the Unix epoch. Always supplied by the host; domain code never reads a clock.
pub type Millis = u64;

/// Request context captured at the edge (e.g. the authenticated actor) and passed to `decide`.
///
/// It is part of a command's idempotency fingerprint, so it must be the same on every resend of
/// one command: per-attempt data such as trace ids belongs in `SendMeta::correlation_id`.
pub type Context = BTreeMap<String, Json>;

/// Something that happened. Stored forever, so its serialised form is a compatibility contract.
///
/// Typically an enum with `#[serde(tag = "type")]`; `kind` names the variant.
pub trait Event: Serialize + DeserializeOwned + Clone + Debug + 'static {
    /// Stable discriminator, stored alongside the payload (for routing, filtering and tooling).
    fn kind(&self) -> &'static str;

    /// Schema revision of this event's payload (of its kind), stored with it. Bump it when the
    /// kind's shape changes, and add an upcaster from the old revision ([`crate::upcast`]).
    fn rev(&self) -> u32 {
        1
    }

    /// The current revision of every kind, so a model can check each has upcasters from every
    /// older revision. `#[derive(Event)]` lists them; empty means unknown (only the upcasters
    /// themselves are checked).
    fn revisions() -> &'static [(&'static str, u32)] {
        &[]
    }

    /// Upcasters from older revisions of this event's kinds ([`crate::upcast`]).
    fn upcasters() -> &'static [crate::Upcaster] {
        &[]
    }
}

/// A request to an aggregate, with a typed reply and a typed rejection.
///
/// Rejections are part of the contract ("insufficient funds"), never persisted, and re-decided if
/// the same command is sent again.
pub trait Command: Serialize + DeserializeOwned + Debug + 'static {
    /// Stable wire name, e.g. `"Withdraw"`.
    const NAME: &'static str;
    type Reply: Serialize + DeserializeOwned + Debug + 'static;
    type Rejection: Serialize + DeserializeOwned + Debug + 'static;
}

/// A consistency boundary: one single-writer stream of events per id.
///
/// Implement it on a marker type (`pub struct Account;`); state lives in [`Aggregate::State`].
pub trait Aggregate: Sized + 'static {
    /// Stable name, e.g. `"Account"`. Part of every stored object's name: renaming orphans data.
    const NAME: &'static str;
    /// Bump when `State`'s shape or `evolve` changes: hosts discard the stored snapshot and refold
    /// the state from the instance's own event log.
    const STATE_REV: u32 = 1;
    type State: Serialize + DeserializeOwned + Clone + Debug;
    type Event: Event;

    fn initial() -> Self::State;
    fn evolve(state: &mut Self::State, event: &Self::Event);
}

/// How an aggregate handles one command type. `decide` must be pure, total and must not panic.
pub trait Handles<C: Command>: Aggregate {
    fn decide(
        state: &Self::State,
        command: &C,
        cx: &Cx<'_>,
    ) -> Result<Vec<Self::Event>, C::Rejection>;

    /// Computed from the state *after* the new events were applied.
    fn reply(state: &Self::State, events: &[Self::Event]) -> C::Reply;
}

/// What `decide` may know besides state and command.
#[derive(Debug, Clone, Copy)]
pub struct Cx<'a> {
    /// The aggregate instance id.
    pub id: &'a str,
    /// Version before this command (number of events so far).
    pub version: u64,
    /// The host's clock when the command arrived.
    pub now: Millis,
    pub command_id: &'a str,
    pub context: &'a Context,
}

impl Cx<'_> {
    /// A deterministic id for something this command creates (stable across resends).
    pub fn derive_id(&self, salt: &str) -> String {
        derive_id(&[self.command_id, salt])
    }
}

/// An event together with where and when it happened, as seen by views and policies.
#[derive(Debug, Clone, PartialEq)]
pub struct Envelope<E> {
    pub stream: StreamId,
    pub seq: u64,
    /// Business time: when the event was committed, by its object's wall clock.
    pub at: Millis,
    /// Causal stamp ([`crate::hlc`]): a cause's stamp is always smaller than its effect's.
    pub hlc: u64,
    pub command_id: String,
    pub correlation_id: String,
    pub event: E,
}

/// The keys an event is routed to for one consumer (a view key or a policy key).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Keys(Vec<String>);

impl Keys {
    pub fn none() -> Self {
        Self(Vec::new())
    }

    pub fn one(key: impl Into<String>) -> Self {
        Self(vec![key.into()])
    }

    pub fn many<I, K>(keys: I) -> Self
    where
        I: IntoIterator<Item = K>,
        K: Into<String>,
    {
        Self(keys.into_iter().map(Into::into).collect())
    }

    pub fn iter(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(String::as_str)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// A keyed read model. Each key is its own single-writer object.
pub trait View: 'static {
    /// Stable name, e.g. `"AccountSummary"`.
    const NAME: &'static str;
    /// Bump when `State` or `evolve` changes: each key refolds from its own stored inputs.
    const REV: u32 = 1;
    type State: Serialize + DeserializeOwned + Clone + Debug;

    fn initial(key: &str) -> Self::State;
}

/// How a view folds events of aggregate `A`.
pub trait ViewOf<A: Aggregate>: View {
    /// Which keys of this view an event updates. Defaults to the aggregate id.
    fn keys(event: &Envelope<A::Event>) -> Keys {
        Keys::one(&event.stream.id)
    }

    fn evolve(state: &mut Self::State, event: &Envelope<A::Event>);
}

/// Reacts to events by sending commands. Delivery is at least once and in order per key, and the
/// commands it sends get deterministic ids, so each reaction takes effect once.
pub trait Policy: 'static {
    /// Stable name, e.g. `"WelcomeBonus"`.
    const NAME: &'static str;
}

/// How a policy reacts to events of aggregate `A`. `react` must be pure and must not panic.
pub trait PolicyOf<A: Aggregate>: Policy {
    /// Which policy key (ordering lane) an event goes to. Defaults to the aggregate id.
    fn keys(event: &Envelope<A::Event>) -> Keys {
        Keys::one(&event.stream.id)
    }

    fn react(event: &Envelope<A::Event>, effects: &mut Effects);
}

/// What a policy wants done: commands to send (each declared with `PolicyBuilder::sends`) and
/// messages to enqueue (each queue declared with `PolicyBuilder::enqueues`).
#[derive(Debug, Default)]
pub struct Effects {
    pub(crate) sends: Vec<PendingSend>,
    pub(crate) enqueues: Vec<(&'static str, Json)>,
    pub(crate) error: Option<KitError>,
}

#[derive(Debug)]
pub(crate) struct PendingSend {
    pub aggregate: &'static str,
    pub id: String,
    pub command: &'static str,
    pub payload: Json,
}

impl Effects {
    /// Send `command` to aggregate `A` instance `id`.
    pub fn send<A, C>(&mut self, id: impl Into<String>, command: C)
    where
        A: Handles<C>,
        C: Command,
    {
        match serde_json::to_value(&command) {
            Ok(payload) => self.sends.push(PendingSend {
                aggregate: A::NAME,
                id: id.into(),
                command: C::NAME,
                payload,
            }),
            Err(error) => {
                self.error.get_or_insert(KitError::encode(C::NAME, error));
            }
        }
    }

    /// Put `message` on the queue bound as `queue`. It is sent from the outbox like a command
    /// (once the reaction commits, retried until it is accepted) and reaches the queue's consumer
    /// as a [`crate::Queued`] with a stable id.
    pub fn enqueue<M: serde::Serialize + 'static>(
        &mut self,
        queue: Binding<Queue<M>>,
        message: &M,
    ) {
        match serde_json::to_value(message) {
            Ok(body) => self.enqueues.push((queue.name(), body)),
            Err(error) => {
                self.error.get_or_insert(KitError::encode(queue.name(), error));
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.sends.is_empty() && self.enqueues.is_empty()
    }
}
