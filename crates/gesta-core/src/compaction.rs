//! Compaction: an aggregate instance's history replaced by events that rebuild its state.
//!
//! A [`Compaction`] computes a **roll-up** from an instance's state: ordinary events of the
//! aggregate which, folded from `initial()`, give that state back. A host appends them to the
//! instance's log, hands the events before them to a keeper, and removes them. Views and
//! projections that were sent the removed events keep what they built and never hear the roll-up;
//! a consumer added later folds the roll-up in their place. Policies and sagas never hear one.
//!
//! A rewrite or a delete after a compaction must still reach the copies consumers keep of events
//! the instance no longer holds. The instance sends each of them a **recall** ([`Recalled`]): a
//! view key runs the rewrite over its own copies, and a SQL projection declares what to do
//! ([`RecallOf`]), or the model does not build.

use std::marker::PhantomData;

use crate::{
    Aggregate, DELETE_REWRITE, Event, EventMeta, Json, KitError, Millis, ProjectionOf,
    RESERVED_ID_PREFIX, Rewrite, Sql, StoredEvent, StreamId,
    model::{decode, decode_stored, encode},
};

/// What a roll-up's command id starts with, after [`RESERVED_ID_PREFIX`]: the version it was
/// computed at follows.
const ROLL_UP_ID: &str = "compact:";

/// How the history of one aggregate type is compacted, one instance at a time. Registered with
/// [`crate::ModelBuilder::compaction`].
pub trait Compaction: 'static {
    /// Stable name, such as `"BringForward"`: in errors, logs and statuses.
    const NAME: &'static str;
    type Of: Aggregate;

    /// Events that rebuild `state` when folded from `initial()`, or the compaction is refused
    /// ([`KitError::CompactionLossy`]). None is right only for the initial state. Pure, like
    /// `decide`: no clock, no randomness, no I/O and no panics.
    ///
    /// They are ordinary events: `evolve` handles each, and so does every view and projection
    /// that should start from one when it is added later. They may carry sealed boxes out of the
    /// state, but cannot seal a plain value. A rewrite must handle them as it handles the others:
    /// what the removed events held may live on only here.
    fn roll_up(
        state: &<Self::Of as Aggregate>::State,
        cx: &RollUp<'_>,
    ) -> Vec<<Self::Of as Aggregate>::Event>;
}

/// The instance a [`Compaction`] rolls up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RollUp<'a> {
    /// The aggregate instance's id.
    pub id: &'a str,
    /// Its version: how many events the roll-up stands for.
    pub version: u64,
}

/// Configures a compaction. See [`crate::ModelBuilder::compaction`].
pub struct CompactionBuilder<C: Compaction> {
    pub(crate) after_events: Option<u64>,
    _marker: PhantomData<fn() -> C>,
}

impl<C: Compaction> CompactionBuilder<C> {
    pub(crate) fn new() -> Self {
        Self { after_events: None, _marker: PhantomData }
    }

    /// Compact an instance once it holds `events` events or more since its last roll-up. Without
    /// it, an instance is compacted only when asked.
    pub fn after_events(mut self, events: u64) -> Self {
        self.after_events = Some(events);
        self
    }
}

/// What a recall applies to the copies of events an instance removed: the rewrite, or the
/// delete, that the instance itself has just run.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Recalled<'a> {
    /// The instance was deleted: every copy goes.
    Delete,
    /// Rewrite `name` ran with `input`.
    Rewrite { name: &'a str, input: &'a Json },
}

impl<'a> Recalled<'a> {
    /// What request `rewrite` with `input` recalls: [`DELETE_REWRITE`] is a delete.
    pub fn new(rewrite: &'a str, input: &'a Json) -> Self {
        match rewrite {
            DELETE_REWRITE => Self::Delete,
            name => Self::Rewrite { name, input },
        }
    }

    /// Rewrite `R`'s input, if this recalls `R` and the input decodes.
    pub fn input_of<R: Rewrite>(&self) -> Option<R::Input> {
        match self {
            Self::Rewrite { name, input } if *name == R::NAME => decode(R::NAME, input).ok(),
            _ => None,
        }
    }
}

/// How projection `Self` fixes what it projected of events an instance of `A` has since removed
/// ([`Compaction`]), when that instance is rewritten or deleted. Declared with
/// [`crate::ProjectionBuilder::recalls`].
pub trait RecallOf<A: Aggregate>: ProjectionOf<A> {
    /// Add the statements that apply `what` to the rows this projection made of `stream`'s events
    /// at or below `through`. The events are gone, so it cannot compute a replacement from one:
    /// it deletes or blanks what it wrote. Pure, like `project`, and applied once per rewrite.
    fn recall(stream: &StreamId, through: u64, what: &Recalled<'_>, sql: &mut Sql);
}

/// How a projection's [`RecallOf`] handler is called, erased: `(stream, through, what)`.
pub(crate) type ProjectRecallFn = Box<dyn Fn(&StreamId, u64, &Recalled<'_>) -> Sql + Send + Sync>;

/// `P`'s recall handler for `A`, erased.
pub(crate) fn project_recall<P, A>() -> ProjectRecallFn
where
    A: Aggregate,
    P: RecallOf<A>,
{
    Box::new(|stream, through, what| {
        let mut sql = Sql::new(<P::Database as crate::SqlDatabase>::DIALECT);
        <P as RecallOf<A>>::recall(stream, through, what, &mut sql);
        sql
    })
}

/// Input to [`CompactionKit::roll_up`].
#[derive(Debug, Clone, Copy)]
pub struct RollUpInput<'a> {
    pub id: &'a str,
    /// Current state; `None` means the aggregate's initial state.
    pub state: Option<&'a Json>,
    pub version: u64,
    pub now: Millis,
    /// Stamp of the first event ([`crate::hlc::next`]); the rest follow it.
    pub hlc: u64,
}

/// A [`Compaction`], erased to JSON.
pub trait CompactionKit: Send + Sync {
    fn name(&self) -> &'static str;
    /// The aggregate type it compacts.
    fn aggregate(&self) -> &'static str;
    /// Events since the last roll-up at which an instance compacts itself
    /// ([`CompactionBuilder::after_events`]).
    fn after_events(&self) -> Option<u64>;
    /// The roll-up of an instance, as it will be stored: positions `version + 1…`, each event
    /// marked with the version ([`EventMeta::rollup`]). Fails with [`KitError::CompactionLossy`]
    /// unless folding what is stored from `initial()` gives the state back.
    fn roll_up(&self, input: RollUpInput<'_>) -> Result<Vec<StoredEvent>, KitError>;
}

pub(crate) struct CompactionKitImpl<C: Compaction> {
    after_events: Option<u64>,
    _marker: PhantomData<fn() -> C>,
}

impl<C: Compaction> CompactionKitImpl<C> {
    pub(crate) fn new(builder: CompactionBuilder<C>) -> Self {
        Self { after_events: builder.after_events, _marker: PhantomData }
    }
}

impl<C: Compaction> CompactionKit for CompactionKitImpl<C> {
    fn name(&self) -> &'static str {
        C::NAME
    }

    fn aggregate(&self) -> &'static str {
        <C::Of as Aggregate>::NAME
    }

    fn after_events(&self) -> Option<u64> {
        self.after_events
    }

    fn roll_up(&self, input: RollUpInput<'_>) -> Result<Vec<StoredEvent>, KitError> {
        let aggregate = self.aggregate();
        let state: <C::Of as Aggregate>::State = match input.state {
            Some(json) => decode(format_args!("{aggregate} state"), json)?,
            None => C::Of::initial(),
        };
        let events = C::roll_up(&state, &RollUp { id: input.id, version: input.version });
        let command_id = roll_up_id(input.version);
        let mut stored = Vec::with_capacity(events.len());
        let mut folded = C::Of::initial();
        for (offset, event) in (0u64..).zip(&events) {
            let payload = encode(format_args!("{aggregate} event {}", event.kind()), event)?;
            // Folded as a refold will read it back, not as the compaction built it.
            let read = decode_stored::<C::Of>(event.kind(), event.rev(), &payload)?;
            C::Of::evolve(&mut folded, &read);
            stored.push(StoredEvent {
                seq: input.version.saturating_add(offset).saturating_add(1),
                kind: event.kind().to_string(),
                rev: event.rev(),
                payload,
                meta: EventMeta {
                    command_id: command_id.clone(),
                    correlation_id: command_id.clone(),
                    at: input.now,
                    hlc: input.hlc.saturating_add(offset),
                    decision: None,
                },
            });
        }
        // Both through the current type: a state stored before a defaulted field was added
        // encodes as the fold does.
        let what = format_args!("{aggregate} state");
        if encode(what, &folded)? != encode(what, &state)? {
            return Err(KitError::CompactionLossy {
                compaction: C::NAME.into(),
                stream: StreamId::new(aggregate, input.id).to_string(),
                version: input.version,
            });
        }
        Ok(stored)
    }
}

/// The command id of the roll-up computed at `version`: reserved, so no client can send it.
pub(crate) fn roll_up_id(version: u64) -> String {
    format!("{RESERVED_ID_PREFIX}{ROLL_UP_ID}{version}")
}

impl EventMeta {
    /// For an event of a roll-up ([`Compaction`]), the version the roll-up was computed at: the
    /// event stands for every event through it. `None` for any other event.
    pub fn rollup(&self) -> Option<u64> {
        self.command_id.strip_prefix(RESERVED_ID_PREFIX)?.strip_prefix(ROLL_UP_ID)?.parse().ok()
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use super::*;
    use crate::{
        Binding, Command, Cx, DefinitionError, Envelope, Handler, Handles, Keys, Model, Projection,
        RewriteOf, Rewritten, Stored, View, ViewOf,
    };

    struct Ledger;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(tag = "type")]
    enum LedgerEvent {
        Added {
            n: u32,
        },
        BroughtForward {
            total: u32,
            /// Lost when stored: a field that does not survive its own encoding.
            #[serde(skip)]
            unstored: u32,
        },
    }

    impl Event for LedgerEvent {
        fn kind(&self) -> &'static str {
            match self {
                Self::Added { .. } => "Added",
                Self::BroughtForward { .. } => "BroughtForward",
            }
        }
    }

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    struct Totals {
        total: u32,
        #[serde(default)]
        extra: u32,
    }

    impl Aggregate for Ledger {
        const NAME: &'static str = "Ledger";
        type State = Totals;
        type Event = LedgerEvent;

        fn initial() -> Totals {
            Totals::default()
        }

        fn evolve(state: &mut Totals, event: &LedgerEvent) {
            match event {
                LedgerEvent::Added { n } => state.total += n,
                LedgerEvent::BroughtForward { total, unstored } => {
                    state.total = *total;
                    state.extra = *unstored;
                }
            }
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Add {
        n: u32,
    }

    impl Command for Add {
        const NAME: &'static str = "Add";
        type Reply = ();
        type Rejection = String;
    }

    impl Handles<Add> for Ledger {
        fn decide(_: &Totals, cmd: &Add, _: &Cx<'_>) -> Result<Vec<LedgerEvent>, String> {
            Ok(vec![LedgerEvent::Added { n: cmd.n }])
        }

        fn reply(_: &Totals, _: &[LedgerEvent]) {}
    }

    /// Forgets what is over 1,000: lossy there, faithful below. Carries `extra` where storing
    /// loses it.
    struct BringForward;

    impl Compaction for BringForward {
        const NAME: &'static str = "BringForward";
        type Of = Ledger;

        fn roll_up(state: &Totals, cx: &RollUp<'_>) -> Vec<LedgerEvent> {
            assert_eq!(cx.id, "l-1");
            if state.total == 0 && state.extra == 0 {
                return Vec::new();
            }
            let total = state.total.min(1_000);
            vec![LedgerEvent::BroughtForward { total, unstored: state.extra }]
        }
    }

    struct Sum;

    impl View for Sum {
        const NAME: &'static str = "Sum";
        type State = u32;

        fn initial(_: &str) -> u32 {
            0
        }
    }

    impl ViewOf<Ledger> for Sum {
        fn keys(_: &Envelope<LedgerEvent>) -> Keys {
            Keys::one("all")
        }

        fn evolve(_: &mut u32, _: &Envelope<LedgerEvent>) {}
    }

    struct Tally;

    impl Projection for Tally {
        const NAME: &'static str = "Tally";
        type Database = crate::bindings::Sqlite;
        const DATABASE: Binding<crate::bindings::Sqlite> = Binding::new("DB");
    }

    impl ProjectionOf<Ledger> for Tally {
        fn project(e: &Envelope<LedgerEvent>, sql: &mut Sql) {
            sql.exec("INSERT INTO tally (seq) VALUES (?1)", [(e.seq as i64).into()]);
        }
    }

    impl RewriteOf<Ledger> for Tally {
        fn rewrite(old: &Envelope<LedgerEvent>, _: Option<&Envelope<LedgerEvent>>, sql: &mut Sql) {
            sql.exec("DELETE FROM tally WHERE seq = ?1", [(old.seq as i64).into()]);
        }
    }

    impl RecallOf<Ledger> for Tally {
        fn recall(stream: &StreamId, through: u64, what: &Recalled<'_>, sql: &mut Sql) {
            if what.input_of::<Scrub>().is_some_and(|input| !input.all) {
                return;
            }
            sql.exec(
                "DELETE FROM tally WHERE id = ?1 AND seq <= ?2",
                [stream.id.as_str().into(), (through as i64).into()],
            );
        }
    }

    struct Feed;

    impl Handler for Feed {
        const NAME: &'static str = "Feed";
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct ScrubInput {
        all: bool,
    }

    struct Scrub;

    impl Rewrite for Scrub {
        const NAME: &'static str = "Scrub";
        type Of = Ledger;
        type Input = ScrubInput;

        fn rewrite(_: &Stored<'_, Ledger>, _: &ScrubInput) -> Rewritten<LedgerEvent> {
            Rewritten::Drop
        }
    }

    fn model() -> Model {
        Model::builder("Test")
            .aggregate::<Ledger>(|a| a.handles::<Add>())
            .view::<Sum>(|v| v.of::<Ledger>())
            .projection::<Tally>(|p| p.of::<Ledger>().rewrites::<Ledger>().recalls::<Ledger>())
            .rewrite::<Scrub>()
            .compaction::<BringForward>(|c| c.after_events(500))
            .retire("view:Gone")
            .build()
            .unwrap()
    }

    fn input<'a>(state: &'a Json, version: u64) -> RollUpInput<'a> {
        RollUpInput { id: "l-1", state: Some(state), version, now: 7_000, hlc: 9_000 }
    }

    #[test]
    fn a_roll_up_is_events_after_the_version_marked_with_it() {
        let model = model();
        assert!(model.can_compact("Ledger") && !model.can_compact("Nope"));
        let kit = model.compaction("Ledger").unwrap();
        assert_eq!(
            (kit.name(), kit.aggregate(), kit.after_events()),
            ("BringForward", "Ledger", Some(500))
        );
        let events = kit.roll_up(input(&json!({"total": 42, "extra": 0}), 12)).unwrap();
        let [event] = events.as_slice() else { panic!("one event, got {events:?}") };
        assert_eq!((event.seq, event.kind.as_str(), event.rev), (13, "BroughtForward", 1));
        assert_eq!(event.payload, json!({"type": "BroughtForward", "total": 42}));
        assert_eq!((event.meta.at, event.meta.hlc), (7_000, 9_000));
        assert_eq!(event.meta.rollup(), Some(12));

        // No client can send its id, and no other id reads as a roll-up.
        assert!(crate::check_command_id(&event.meta.command_id).is_err());
        for id in ["compact:12", "~compact:", "~compact:x", "cmd-1", "~run:Scrub.a"] {
            let meta = EventMeta { command_id: id.into(), ..event.meta.clone() };
            assert_eq!(meta.rollup(), None, "{id}");
        }
    }

    #[test]
    fn a_roll_up_that_does_not_rebuild_the_state_is_refused() {
        let model = model();
        let kit = model.compaction("Ledger").unwrap();
        let lossy = |state: Json| match kit.roll_up(input(&state, 12)) {
            Err(KitError::CompactionLossy { compaction, stream, version }) => {
                assert_eq!(
                    (compaction.as_str(), stream.as_str(), version),
                    ("BringForward", "Ledger/l-1", 12)
                );
            }
            other => panic!("expected CompactionLossy for {state}, got {other:?}"),
        };
        // The compaction drops part of the state.
        lossy(json!({"total": 1_001, "extra": 0}));
        // The event carries it, but its stored form does not.
        lossy(json!({"total": 1, "extra": 5}));

        // Nothing rebuilds only the initial state, and a state stored before `extra` existed is
        // compared as today's type encodes it.
        assert_eq!(kit.roll_up(input(&json!({"total": 0}), 3)).unwrap(), []);
        assert_eq!(kit.roll_up(input(&json!({"total": 9}), 3)).unwrap().len(), 1);
        let none = RollUpInput { state: None, ..input(&Json::Null, 3) };
        assert_eq!(kit.roll_up(none).unwrap(), []);
    }

    #[test]
    fn a_projection_recalls_what_it_made_of_removed_events() {
        let model = model();
        let kit = model.aggregate("Ledger").unwrap();
        let recall = |rewrite: &str, input: &Json| {
            kit.recall_projection("Tally", "l-1", 40, &Recalled::new(rewrite, input)).unwrap()
        };
        let all = recall("Scrub", &json!({"all": true})).unwrap();
        assert_eq!((all.projection.as_str(), all.statements.len()), ("Tally", 1));
        assert_eq!(recall(DELETE_REWRITE, &Json::Null), Some(all));
        assert_eq!(recall("Scrub", &json!({"all": false})), None, "it added no statements");
        let what = Recalled::Delete;
        assert!(kit.recall_projection("Nope", "l-1", 40, &what).unwrap().is_none());
    }

    #[test]
    fn a_retired_target_is_known_and_a_declared_one_cannot_be_retired() {
        assert!(model().retired("view:Gone") && !model().retired("view:Sum"));
        let errors = Model::builder("Test")
            .aggregate::<Ledger>(|a| a.handles::<Add>())
            .view::<Sum>(|v| v.of::<Ledger>())
            .retire("view:Sum")
            .retire("Gone")
            .build()
            .unwrap_err();
        let errors: Vec<String> = errors.iter().map(ToString::to_string).collect();
        assert_eq!(
            errors,
            [
                "cannot retire Gone: name a consumer as view:Name or projection:Name",
                "cannot retire view:Sum: the model still declares it",
            ]
        );
    }

    #[test]
    fn the_model_refuses_compactions_it_cannot_run_and_projections_that_cannot_be_recalled() {
        struct Again;

        impl Compaction for Again {
            const NAME: &'static str = "BringForward";
            type Of = Ledger;

            fn roll_up(_: &Totals, _: &RollUp<'_>) -> Vec<LedgerEvent> {
                Vec::new()
            }
        }

        let errors = Model::builder("Test")
            .aggregate::<Ledger>(|a| a.handles::<Add>().deletable())
            .projection::<Tally>(|p| p.of::<Ledger>().rewrites::<Ledger>())
            .handler::<Feed>(|h| h.of::<Ledger>().rewrites::<Ledger>())
            .compaction::<BringForward>(|c| c.after_events(0))
            .compaction::<Again>(|c| c)
            .build()
            .unwrap_err();
        let errors: Vec<String> = errors.iter().map(ToString::to_string).collect();
        let expected = [
            "projection Tally: reads Ledger, which can be compacted and rewritten, without a \
             recall handler",
            "compaction BringForward: compacts after 0 events (at least 1)",
            "compaction BringForward: is registered twice",
            "compaction BringForward: Ledger already has a compaction",
        ];
        for expected in expected {
            assert!(
                errors.iter().any(|error| error.starts_with(expected)),
                "missing {expected:?} in {errors:#?}"
            );
        }
        assert_eq!(errors.len(), expected.len(), "{errors:#?}");

        let errors = Model::builder("Test").compaction::<BringForward>(|c| c).build().unwrap_err();
        assert!(
            matches!(errors.as_slice(), [DefinitionError::Compaction { .. }]),
            "an aggregate the model does not host: {errors:?}"
        );

        // History that nothing can change needs no recall handler.
        let model = Model::builder("Test")
            .aggregate::<Ledger>(|a| a.handles::<Add>())
            .projection::<Tally>(|p| p.of::<Ledger>())
            .compaction::<BringForward>(|c| c)
            .build();
        assert!(model.is_ok(), "{:?}", model.err());
    }
}
