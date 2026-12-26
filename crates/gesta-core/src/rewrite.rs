//! Rewriting history: a declared, pure change to an aggregate instance's stored events.
//!
//! Stored events are kept forever and copied into view inboxes, outboxes, archive segments and
//! D1 rows. A [`Rewrite`] changes them where they are: it seals a field that was stored before it
//! was sealed ([`crate::Sealed`]), or erases what was stored by mistake. Its handler is given each
//! stored event and keeps it, replaces it or drops it ([`Rewritten`]). A host runs it over an
//! instance's whole history, archived segments included, then over every copy.
//!
//! A dropped event keeps its place: its `seq` and meta stay, its kind becomes [`DROPPED_KIND`],
//! its revision 0 and its payload `null` ([`StoredEvent::dropped`]). Folds, views, policies, sagas
//! and projections skip it, so versions, marks, groups and archive ranges all still hold.
//!
//! A projection of an aggregate that can be rewritten (it has a rewrite, or is
//! [`crate::AggregateBuilder::deletable`]) declares how to fix what it projected ([`RewriteOf`]),
//! or the model does not build.

use std::{fmt::Debug, marker::PhantomData};

use serde::{Serialize, de::DeserializeOwned};

use crate::{
    Aggregate, Envelope, Event, EventMeta, Json, KitError, ProjectionOf, Sql, Statement,
    StoredEvent, StreamId,
    model::{decode, decode_stored, encode, envelope},
};

/// The kind of a dropped event ([`StoredEvent::dropped`]). `$` makes it a kind no event type
/// can have.
pub const DROPPED_KIND: &str = "$gesta:dropped";

/// The name a delete goes by where a rewrite's name goes: in requests, rows and receipts. An
/// aggregate allows it with [`crate::AggregateBuilder::deletable`]. `$` makes it a name no
/// [`Rewrite`] can have.
pub const DELETE_REWRITE: &str = "$delete";

/// A declared change to the stored history of one aggregate type, run over one instance at a
/// time. Registered with [`crate::ModelBuilder::rewrite`].
pub trait Rewrite: 'static {
    /// Stable name, such as `"SealNotes"`: in routes, run names and receipts.
    const NAME: &'static str;
    type Of: Aggregate;
    /// What a rewrite is given, such as whose data to drop. `()` when nothing.
    type Input: Serialize + DeserializeOwned + Debug + 'static;

    /// Keep, replace or drop one stored event. Pure, like `decide`: no clock, no randomness, no
    /// I/O and no panics. The same event and input give the same answer, so a rewrite run twice
    /// changes nothing the second time.
    ///
    /// A replacement is stored at its kind's current revision. Its sealed values may be in the
    /// plain form ([`crate::Sealed::to`], [`crate::Sealed::own`]): the object seals them as it
    /// seals a command's. It must reach the view keys the event reached, or the rewrite fails.
    fn rewrite(
        event: &Stored<'_, Self::Of>,
        input: &Self::Input,
    ) -> Rewritten<<Self::Of as Aggregate>::Event>;
}

/// What a [`Rewrite`] makes of one stored event.
#[derive(Debug, Clone, PartialEq)]
pub enum Rewritten<E> {
    /// Leave it as stored.
    Keep,
    /// Store this in its place. A replacement equal to the stored row leaves it as it is.
    Replace(E),
    /// Drop it, keeping its place ([`StoredEvent::dropped`]).
    Drop,
}

/// What a saga hears when a rewrite or delete it sent is done ([`crate::SagaRewrites`],
/// [`crate::SagaDeletes`]): the instance's receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct RewriteDone {
    pub stream: StreamId,
    /// The id it was sent under.
    pub rewrite_id: String,
    /// How many events it replaced or dropped.
    pub changed: u64,
}

/// What a saga hears when a rewrite or delete it sent stopped: at an event a handler could not
/// rewrite, or at a rollback past a consumer it had to tell. Events rewritten before it stay
/// rewritten; a delete keeps every event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct RewriteFailure {
    /// Why it stopped. It can quote an event: a handler's panic, a value that does not decode, a
    /// view key. Kept in a saga's state, it outlives a later erasure.
    pub error: String,
    /// How many events it had replaced or dropped. For a delete, how many it had told the
    /// consumers of.
    pub changed: u64,
}

/// The name a saga's outcome of rewrite `rewrite` (or [`DELETE_REWRITE`]) of aggregate
/// `aggregate` is heard under: `$` keeps it apart from every command's name.
#[doc(hidden)]
pub fn outcome_name(aggregate: &str, rewrite: &str) -> String {
    format!("$rewrite:{aggregate}/{rewrite}")
}

/// The rewrite an [`outcome_name`] names. `None` for a command's name.
#[doc(hidden)]
pub fn rewrite_of_outcome(name: &str) -> Option<&str> {
    name.strip_prefix("$rewrite:")?.split_once('/').map(|(_, rewrite)| rewrite)
}

/// The longest name of a rewrite run.
pub const MAX_RUN_LEN: usize = 64;

/// The target of rewrite run `run` of rewrite `rewrite`: `rewrite:{rewrite}.{run}`. A rewrite's
/// name holds no `.`, so the two parts split back apart ([`rewrite_of_target`]).
pub fn rewrite_target(rewrite: &str, run: &str) -> String {
    format!("rewrite:{rewrite}.{run}")
}

/// The rewrite and run a rewrite run's target names, if `target` is one.
pub fn rewrite_of_target(target: &str) -> Option<(&str, &str)> {
    target.strip_prefix("rewrite:")?.split_once('.')
}

/// The id each instance a rewrite run reaches accepts its rewrite under: reserved, so no client
/// can send it.
#[doc(hidden)]
pub fn run_rewrite_id(rewrite: &str, run: &str) -> String {
    format!("~run:{rewrite}.{run}")
}

/// Whether `run` names a rewrite run: 1 to [`MAX_RUN_LEN`] of `[a-z0-9-]`.
pub fn check_run(run: &str) -> Result<(), KitError> {
    let fits = (1..=MAX_RUN_LEN).contains(&run.len());
    match fits && run.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') {
        true => Ok(()),
        false => Err(KitError::BadRun { run: run.to_string() }),
    }
}

/// A stored event as a [`Rewrite`] sees it: the row as stored, and the event read through the
/// upcasters.
pub struct Stored<'a, A: Aggregate> {
    stored: &'a StoredEvent,
    event: Result<A::Event, KitError>,
}

impl<'a, A: Aggregate> Stored<'a, A> {
    /// `stored`, decoded through `A`'s upcasters.
    pub fn new(stored: &'a StoredEvent) -> Self {
        Self { stored, event: decode_stored::<A>(&stored.kind, stored.rev, &stored.payload) }
    }

    /// Its position in its stream, from 1.
    pub fn seq(&self) -> u64 {
        self.stored.seq
    }

    /// Its kind, as stored.
    pub fn kind(&self) -> &str {
        &self.stored.kind
    }

    /// The revision of its kind it was stored at.
    pub fn rev(&self) -> u32 {
        self.stored.rev
    }

    /// Who stored it and when.
    pub fn meta(&self) -> &EventMeta {
        &self.stored.meta
    }

    /// The payload exactly as stored, at [`Self::rev`]: for a field the current type no longer
    /// reads, such as a `String` that became a `Sealed<String>`.
    pub fn payload(&self) -> &Json {
        &self.stored.payload
    }

    /// The event through the upcasters, or why the current code cannot read it.
    pub fn event(&self) -> Result<&A::Event, &KitError> {
        self.event.as_ref()
    }
}

/// How projection `Self` fixes what it projected of `A`'s events when an instance of `A` is
/// rewritten or deleted. Declared with [`crate::ProjectionBuilder::rewrites`].
pub trait RewriteOf<A: Aggregate>: ProjectionOf<A> {
    /// Add the statements that turn what [`ProjectionOf::project`] made of `old` into what it
    /// would make of `new` (`None`: dropped, or deleted). Pure, like `project`.
    ///
    /// They only ever run on what `project` made of `old`, exactly once, so they may apply a
    /// difference (`total = total - old + new`). An event is dropped once, even if a delete stops
    /// and another follows.
    ///
    /// Statements the database refuses are sent until it takes them, made again by the handler of
    /// the build then running: a fixed handler repairs what an older build's could not.
    fn rewrite(old: &Envelope<A::Event>, new: Option<&Envelope<A::Event>>, sql: &mut Sql);
}

/// What a projection runs to fix what it projected of one event ([`RewriteOf`]).
#[derive(Debug, Clone, PartialEq, Serialize, serde::Deserialize)]
pub struct RewriteSql {
    pub projection: String,
    /// The lane of the projection's database (`d1:` or `pg:`).
    pub target: crate::Target,
    pub statements: Vec<Statement>,
}

/// A [`Rewrite`], erased to JSON.
pub trait RewriteKit: Send + Sync {
    fn name(&self) -> &'static str;
    /// The aggregate type it rewrites.
    fn aggregate(&self) -> &'static str;
    /// Whether `input` decodes as the rewrite's input.
    fn check_input(&self, input: &Json) -> Result<(), KitError>;
    /// What the handler makes of `event`, as stored: `None` to keep it, or the row to store in its
    /// place. A dropped event is never given to the handler and always kept. Use
    /// [`crate::Model::rewrite_event`], which also checks the replacement's view keys.
    fn rewrite(&self, input: &Json, event: &StoredEvent) -> Result<Option<StoredEvent>, KitError>;
}

pub(crate) struct RewriteKitImpl<R: Rewrite>(PhantomData<fn() -> R>);

impl<R: Rewrite> RewriteKitImpl<R> {
    pub(crate) fn new() -> Self {
        Self(PhantomData)
    }

    fn input(&self, input: &Json) -> Result<R::Input, KitError> {
        decode(format_args!("rewrite {} input", R::NAME), input)
    }
}

impl<R: Rewrite> RewriteKit for RewriteKitImpl<R> {
    fn name(&self) -> &'static str {
        R::NAME
    }

    fn aggregate(&self) -> &'static str {
        <R::Of as Aggregate>::NAME
    }

    fn check_input(&self, input: &Json) -> Result<(), KitError> {
        self.input(input).map(drop)
    }

    fn rewrite(&self, input: &Json, event: &StoredEvent) -> Result<Option<StoredEvent>, KitError> {
        let input = self.input(input)?;
        if event.is_dropped() {
            return Ok(None);
        }
        match R::rewrite(&Stored::new(event), &input) {
            Rewritten::Keep => Ok(None),
            Rewritten::Drop => Ok(Some(event.dropped())),
            Rewritten::Replace(replacement) => {
                let what =
                    format_args!("{} event {}", <R::Of as Aggregate>::NAME, replacement.kind());
                let payload = encode(what, &replacement)?;
                let (kind, rev) = (replacement.kind(), replacement.rev());
                if kind == event.kind && rev == event.rev && payload == event.payload {
                    return Ok(None);
                }
                Ok(Some(StoredEvent {
                    seq: event.seq,
                    kind: kind.to_string(),
                    rev,
                    payload,
                    meta: event.meta.clone(),
                }))
            }
        }
    }
}

/// How a projection's [`RewriteOf`] handler is called, erased: `(source, old, new)`.
pub(crate) type ProjectRewriteFn = Box<
    dyn Fn(&StreamId, &StoredEvent, Option<&StoredEvent>) -> Result<Sql, KitError> + Send + Sync,
>;

/// `P`'s handler for `A`, erased.
pub(crate) fn project_rewrite<P, A>() -> ProjectRewriteFn
where
    A: Aggregate,
    P: RewriteOf<A>,
{
    Box::new(|source, old, new| {
        let old = envelope::<A>(source, old)?;
        let new = match new {
            Some(new) if !new.is_dropped() => Some(envelope::<A>(source, new)?),
            _ => None,
        };
        let mut sql = Sql::new(<P::Database as crate::SqlDatabase>::DIALECT);
        <P as RewriteOf<A>>::rewrite(&old, new.as_ref(), &mut sql);
        Ok(sql)
    })
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use super::*;
    use crate::{
        Binding, Command, Cx, DefinitionError, Effects, Handles, Keys, Model, ObjectKind, Policy,
        PolicyOf, Projection, Upcaster, View, ViewOf,
    };

    struct Ledger;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(tag = "type")]
    enum LedgerEvent {
        Added {
            n: u32,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            memo: Option<String>,
        },
        Tagged {
            tag: String,
        },
    }

    /// Revision 1 of `Added` carried a plain `note`; revision 2 reads none of it.
    fn drop_note(mut payload: Json) -> Result<Json, String> {
        payload.as_object_mut().ok_or("Added is not an object")?.remove("note");
        Ok(payload)
    }

    const UPCASTERS: &[Upcaster] = &[Upcaster { kind: "Added", from: 1, up: drop_note }];

    impl Event for LedgerEvent {
        fn kind(&self) -> &'static str {
            match self {
                Self::Added { .. } => "Added",
                Self::Tagged { .. } => "Tagged",
            }
        }

        fn rev(&self) -> u32 {
            match self {
                Self::Added { .. } => 2,
                Self::Tagged { .. } => 1,
            }
        }

        fn revisions() -> &'static [(&'static str, u32)] {
            &[("Added", 2), ("Tagged", 1)]
        }

        fn upcasters() -> &'static [Upcaster] {
            UPCASTERS
        }
    }

    impl Aggregate for Ledger {
        const NAME: &'static str = "Ledger";
        type State = u32;
        type Event = LedgerEvent;

        fn initial() -> u32 {
            0
        }

        fn evolve(state: &mut u32, event: &LedgerEvent) {
            if let LedgerEvent::Added { n, .. } = event {
                *state += n;
            }
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Add {
        n: u32,
    }

    impl Command for Add {
        const NAME: &'static str = "Add";
        type Reply = u32;
        type Rejection = String;
    }

    impl Handles<Add> for Ledger {
        fn decide(_: &u32, cmd: &Add, _: &Cx<'_>) -> Result<Vec<LedgerEvent>, String> {
            Ok(vec![LedgerEvent::Added { n: cmd.n, memo: None }])
        }

        fn reply(state: &u32, _: &[LedgerEvent]) -> u32 {
            *state
        }
    }

    /// Sums `Added` by parity: a key per parity.
    struct ByParity;

    impl View for ByParity {
        const NAME: &'static str = "ByParity";
        type State = u32;

        fn initial(_: &str) -> u32 {
            0
        }
    }

    impl ViewOf<Ledger> for ByParity {
        fn keys(e: &Envelope<LedgerEvent>) -> Keys {
            match &e.event {
                LedgerEvent::Added { n, .. } => Keys::one(if n % 2 == 0 { "even" } else { "odd" }),
                LedgerEvent::Tagged { .. } => Keys::none(),
            }
        }

        fn evolve(state: &mut u32, e: &Envelope<LedgerEvent>) {
            if let LedgerEvent::Added { n, .. } = e.event {
                *state += n;
            }
        }
    }

    struct Echo;

    impl Policy for Echo {
        const NAME: &'static str = "Echo";
    }

    impl PolicyOf<Ledger> for Echo {
        fn react(_: &Envelope<LedgerEvent>, fx: &mut Effects) {
            fx.send::<Ledger, Add>("echo", Add { n: 1 });
        }
    }

    struct Tally;

    impl Projection for Tally {
        const NAME: &'static str = "Tally";
        type Database = crate::bindings::Sqlite;
        const DATABASE: Binding<crate::bindings::Sqlite> = Binding::new("DB");
    }

    impl ProjectionOf<Ledger> for Tally {
        fn project(e: &Envelope<LedgerEvent>, sql: &mut Sql) {
            if let LedgerEvent::Added { n, .. } = e.event {
                sql.exec(
                    "INSERT INTO tally (seq, n) VALUES (?1, ?2)",
                    [(e.seq as i64).into(), i64::from(n).into()],
                );
            }
        }
    }

    impl RewriteOf<Ledger> for Tally {
        fn rewrite(
            old: &Envelope<LedgerEvent>,
            new: Option<&Envelope<LedgerEvent>>,
            sql: &mut Sql,
        ) {
            match new.map(|new| &new.event) {
                Some(LedgerEvent::Added { n, .. }) => {
                    sql.exec(
                        "UPDATE tally SET n = ?2 WHERE seq = ?1",
                        [(old.seq as i64).into(), i64::from(*n).into()],
                    );
                }
                _ => sql.exec("DELETE FROM tally WHERE seq = ?1", [(old.seq as i64).into()]),
            }
        }
    }

    /// Another projection, which never declares a rewrite handler.
    struct Plain;

    impl Projection for Plain {
        const NAME: &'static str = "Plain";
        type Database = crate::bindings::Sqlite;
        const DATABASE: Binding<crate::bindings::Sqlite> = Binding::new("DB");
    }

    impl ProjectionOf<Ledger> for Plain {
        fn project(_: &Envelope<LedgerEvent>, _: &mut Sql) {}
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Redaction {
        tag: String,
    }

    /// Drops the tag named in its input, replaces a revision-1 `Added` (its plain note) with a
    /// memo, moves an `Added` of 100 or more to the other parity, and rewrites everything else to
    /// itself.
    struct Redact;

    impl Rewrite for Redact {
        const NAME: &'static str = "Redact";
        type Of = Ledger;
        type Input = Redaction;

        fn rewrite(event: &Stored<'_, Ledger>, input: &Redaction) -> Rewritten<LedgerEvent> {
            match event.event() {
                Ok(LedgerEvent::Tagged { tag }) if *tag == input.tag => Rewritten::Drop,
                Ok(LedgerEvent::Added { n, .. }) if event.payload().get("note").is_some() => {
                    Rewritten::Replace(LedgerEvent::Added { n: *n, memo: Some("redacted".into()) })
                }
                Ok(LedgerEvent::Added { n, memo }) if *n >= 100 => {
                    Rewritten::Replace(LedgerEvent::Added { n: n + 1, memo: memo.clone() })
                }
                Ok(event) => Rewritten::Replace(event.clone()),
                Err(_) => Rewritten::Keep,
            }
        }
    }

    fn model() -> Model {
        Model::builder("Test")
            .aggregate::<Ledger>(|a| a.handles::<Add>())
            .view::<ByParity>(|v| v.of::<Ledger>())
            .policy::<Echo>(|p| p.of::<Ledger>().sends::<Ledger, Add>())
            .projection::<Tally>(|p| p.of::<Ledger>().rewrites::<Ledger>())
            .rewrite::<Redact>()
            .build()
            .unwrap()
    }

    fn meta(seq: u64) -> EventMeta {
        EventMeta {
            command_id: format!("cmd-{seq}"),
            correlation_id: "corr".into(),
            at: 1_000 + seq,
            hlc: 9_000 + seq,
            decision: None,
        }
    }

    fn stored(seq: u64, rev: u32, payload: Json) -> StoredEvent {
        let kind = payload["type"].as_str().unwrap().to_string();
        StoredEvent { seq, kind, rev, payload, meta: meta(seq) }
    }

    fn input(tag: &str) -> Json {
        json!({ "tag": tag })
    }

    #[test]
    fn each_stored_event_is_kept_replaced_or_dropped_in_its_place() {
        let model = model();
        let rewrite =
            |event: &StoredEvent| model.rewrite_event("Redact", "l-1", &input("x"), event);

        // Already right: the handler rewrites it to itself, which keeps the row.
        let current = stored(1, 2, json!({"type": "Added", "n": 3}));
        assert_eq!(rewrite(&current).unwrap(), None);

        // A plain note, stored at revision 1: replaced at the kind's current revision, in the
        // same place, with the same meta.
        let noted = stored(2, 1, json!({"type": "Added", "n": 5, "note": "ann's rent"}));
        let replaced = rewrite(&noted).unwrap().unwrap();
        assert_eq!(replaced.seq, 2);
        assert_eq!(replaced.meta, noted.meta);
        assert_eq!((replaced.kind.as_str(), replaced.rev), ("Added", 2));
        assert_eq!(replaced.payload, json!({"type": "Added", "n": 5, "memo": "redacted"}));
        assert!(!replaced.is_dropped());

        // The input's tag: dropped, keeping its seq and meta.
        let tagged = stored(3, 1, json!({"type": "Tagged", "tag": "x"}));
        let dropped = rewrite(&tagged).unwrap().unwrap();
        assert!(dropped.is_dropped());
        assert_eq!(dropped, tagged.dropped());
        assert_eq!(
            (dropped.seq, dropped.kind.as_str(), dropped.rev, &dropped.payload),
            (3, DROPPED_KIND, 0, &Json::Null)
        );
        assert_eq!(dropped.meta, tagged.meta);

        // Another tag: kept.
        let other = stored(4, 1, json!({"type": "Tagged", "tag": "y"}));
        assert_eq!(rewrite(&other).unwrap(), None);
    }

    #[test]
    fn the_handler_sees_the_payload_as_stored_and_the_event_through_the_upcasters() {
        let noted = stored(2, 1, json!({"type": "Added", "n": 5, "note": "ann's rent"}));
        let view = Stored::<Ledger>::new(&noted);
        assert_eq!((view.seq(), view.kind(), view.rev()), (2, "Added", 1));
        assert_eq!(view.meta(), &noted.meta);
        assert_eq!(view.payload()["note"], "ann's rent");
        assert_eq!(view.event().unwrap(), &LedgerEvent::Added { n: 5, memo: None });

        // An event the code cannot read is given as its error, not refused.
        let unreadable = stored(3, 1, json!({"type": "Added", "n": "five"}));
        assert!(Stored::<Ledger>::new(&unreadable).event().is_err());
        assert_eq!(model().rewrite_event("Redact", "l-1", &input("x"), &unreadable).unwrap(), None);
    }

    #[test]
    fn a_replacement_that_reaches_other_view_keys_fails_the_rewrite() {
        let model = model();
        // 101 is odd; its replacement, 102, would move from key "odd" to key "even".
        let moved = stored(7, 2, json!({"type": "Added", "n": 101}));
        let error = model.rewrite_event("Redact", "l-1", &input("x"), &moved).unwrap_err();
        let KitError::RewriteMovesEvent { rewrite, stream, seq, from, to } = &error else {
            panic!("expected RewriteMovesEvent, got {error}");
        };
        assert_eq!((rewrite.as_str(), stream.as_str(), *seq), ("Redact", "Ledger/l-1", 7));
        assert_eq!(from, &vec!["view:ByParity/odd".to_string()]);
        assert_eq!(to, &vec!["view:ByParity/even".to_string()]);
    }

    #[test]
    fn a_rewrite_refuses_input_that_does_not_decode_and_a_name_it_does_not_know() {
        let model = model();
        let kit = model.rewrite("Redact").unwrap();
        assert_eq!((kit.name(), kit.aggregate()), ("Redact", "Ledger"));
        assert!(kit.check_input(&input("x")).is_ok());
        assert!(matches!(kit.check_input(&json!(5)), Err(KitError::Decode { .. })));
        let event = stored(1, 2, json!({"type": "Added", "n": 3}));
        assert!(model.rewrite_event("Redact", "l-1", &json!(5), &event).is_err());
        assert!(matches!(
            model.rewrite_event("Nope", "l-1", &input("x"), &event),
            Err(KitError::UnknownRewrite { .. })
        ));
        assert!(model.rewrite("Nope").is_none());
        assert_eq!(model.rewrites(), vec!["Redact"]);
    }

    #[test]
    fn a_dropped_event_is_never_rewritten_and_routes_folds_and_applies_to_nothing() {
        let model = model();
        let dropped = stored(3, 1, json!({"type": "Tagged", "tag": "x"})).dropped();
        // A second rewrite leaves it as it is, whatever its input.
        assert_eq!(model.rewrite_event("Redact", "l-1", &input("x"), &dropped).unwrap(), None);

        let kit = model.aggregate("Ledger").unwrap();
        let added = stored(1, 2, json!({"type": "Added", "n": 4}));
        let folded = kit.fold(json!(0), &[added.clone(), dropped.clone()]).unwrap();
        assert_eq!(folded, json!(4), "the fold skips it");
        assert_eq!(kit.upcast(dropped.clone()).unwrap(), dropped);
        for route in kit.routes() {
            assert!(kit.route(&route.target, "l-1", &dropped).unwrap().is_empty(), "{route:?}");
        }
        assert!(kit.view_keys("l-1", &dropped).unwrap().is_empty());

        let source = StreamId::new("Ledger", "l-1");
        let view = model.consumer(ObjectKind::View, "ByParity").unwrap();
        let mut state = json!(7);
        let reaction = view.apply("odd", &mut state, &source, &dropped, &[]).unwrap();
        assert_eq!((state, reaction.outbox.len()), (json!(7), 0));
        let policy = model.consumer(ObjectKind::Policy, "Echo").unwrap();
        let mut state = Json::Null;
        let reaction = policy.apply("l-1", &mut state, &source, &dropped, &[]).unwrap();
        assert!(reaction.outbox.is_empty() && reaction.timers.is_empty());
    }

    #[test]
    fn a_projection_turns_what_it_projected_of_the_old_event_into_the_new() {
        let model = model();
        let kit = model.aggregate("Ledger").unwrap();
        let old = stored(2, 2, json!({"type": "Added", "n": 5}));
        let new = stored(2, 2, json!({"type": "Added", "n": 6}));

        let replaced = kit.rewrite_projections("l-1", &old, Some(&new)).unwrap();
        assert_eq!(replaced.len(), 1);
        let fix = replaced.first().unwrap();
        assert_eq!(
            (fix.projection.as_str(), fix.target.clone()),
            ("Tally", crate::Target::d1("DB"))
        );
        let sql: Vec<&str> = fix.statements.iter().map(|s| s.sql.as_str()).collect();
        assert_eq!(sql, ["UPDATE tally SET n = ?2 WHERE seq = ?1"]);

        // Dropped (or deleted): the handler is told there is no new event.
        let gone = kit.rewrite_projections("l-1", &old, Some(&old.dropped())).unwrap();
        let deleted = kit.rewrite_projections("l-1", &old, None).unwrap();
        assert_eq!(gone, deleted);
        let sql: Vec<&str> =
            deleted.iter().flat_map(|f| &f.statements).map(|s| s.sql.as_str()).collect();
        assert_eq!(sql, ["DELETE FROM tally WHERE seq = ?1"]);

        // An event that was already dropped has nothing left to fix.
        assert!(kit.rewrite_projections("l-1", &old.dropped(), None).unwrap().is_empty());
    }

    #[test]
    fn delete_is_declared_per_aggregate() {
        assert!(!model().aggregate("Ledger").unwrap().deletable());
        let model = Model::builder("Test")
            .aggregate::<Ledger>(|a| a.handles::<Add>().deletable())
            .projection::<Tally>(|p| p.of::<Ledger>().rewrites::<Ledger>())
            .build()
            .unwrap();
        assert!(model.aggregate("Ledger").unwrap().deletable());
    }

    #[test]
    fn the_model_refuses_rewrites_it_cannot_run_and_projections_that_cannot_follow_them() {
        struct Lost;

        impl Aggregate for Lost {
            const NAME: &'static str = "Lost";
            type State = u32;
            type Event = LedgerEvent;

            fn initial() -> u32 {
                0
            }

            fn evolve(_: &mut u32, _: &LedgerEvent) {}
        }

        struct Strays;

        impl Rewrite for Strays {
            const NAME: &'static str = "Redact";
            type Of = Lost;
            type Input = ();

            fn rewrite(_: &Stored<'_, Lost>, _: &()) -> Rewritten<LedgerEvent> {
                Rewritten::Keep
            }
        }

        struct BadName;

        impl Rewrite for BadName {
            const NAME: &'static str = "$delete";
            type Of = Ledger;
            type Input = ();

            fn rewrite(_: &Stored<'_, Ledger>, _: &()) -> Rewritten<LedgerEvent> {
                Rewritten::Keep
            }
        }

        let errors = Model::builder("Test")
            .aggregate::<Ledger>(|a| a.handles::<Add>())
            .projection::<Plain>(|p| p.of::<Ledger>())
            .projection::<Tally>(|p| p.rewrites::<Ledger>())
            .rewrite::<Redact>()
            .rewrite::<Strays>()
            .rewrite::<BadName>()
            .build()
            .unwrap_err();
        let errors: Vec<String> = errors.iter().map(ToString::to_string).collect();
        let expected = [
            "invalid rewrite name \"$delete\": may only contain",
            "rewrite Redact is registered twice",
            "rewrite Redact rewrites Lost, which is not registered in the model",
            "projection Plain: reads Ledger, which can be rewritten, without a rewrite handler",
            "projection Tally: reads no aggregates",
            "projection Tally: rewrites Ledger, which it does not read",
        ];
        for expected in expected {
            assert!(
                errors.iter().any(|error| error.starts_with(expected)),
                "missing {expected:?} in {errors:#?}"
            );
        }
        assert_eq!(errors.len(), expected.len(), "{errors:#?}");

        // A deletable aggregate needs the same handlers.
        let errors = Model::builder("Test")
            .aggregate::<Ledger>(|a| a.handles::<Add>().deletable())
            .projection::<Plain>(|p| p.of::<Ledger>())
            .build()
            .unwrap_err();
        assert!(matches!(errors.as_slice(), [DefinitionError::Projection { .. }]), "{errors:?}");
    }

    #[test]
    fn a_policy_may_send_only_rewrites_the_model_registers_and_deletes_of_deletable_aggregates() {
        let errors = Model::builder("Test")
            .aggregate::<Ledger>(|a| a.handles::<Add>())
            .policy::<Echo>(|p| p.of::<Ledger>().rewrites::<Redact>().deletes::<Ledger>())
            .build()
            .unwrap_err();
        let errors: Vec<String> = errors.iter().map(ToString::to_string).collect();
        assert_eq!(
            errors,
            [
                "policy Echo rewrites Ledger with Redact, which the model does not register",
                "policy Echo deletes Ledger, which is not declared .deletable()",
            ],
        );

        let model = Model::builder("Test")
            .aggregate::<Ledger>(|a| a.handles::<Add>().deletable())
            .policy::<Echo>(|p| p.of::<Ledger>().rewrites::<Redact>().deletes::<Ledger>())
            .projection::<Tally>(|p| p.of::<Ledger>().rewrites::<Ledger>())
            .rewrite::<Redact>()
            .build();
        assert!(model.is_ok(), "{:?}", model.err());
    }
}
