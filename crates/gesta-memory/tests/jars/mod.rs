//! Jars of coins, compacted, and every kind of consumer: the fixture of M22's compaction suites.
//!
//! Every consumer adds up what it hears, a roll-up included, so one that hears both an event and
//! the roll-up that stands for it holds too much, and one that hears neither holds too little.
#![allow(dead_code)]

use gesta_core::{
    Address, Aggregate, Binding, Command, Compaction, Cx, Effects, Envelope, Event, Handler,
    Handles, Json, Keys, Model, ModelBuilder, Policy, PolicyOf, Projection, ProjectionOf, RecallOf,
    Recalled, Rewrite, RewriteOf, Rewritten, RollUp, Sealed, SendMeta, Sql, Stored, StreamId,
    Vault, View, ViewOf,
    bindings::{BlobStore, Secret, Sqlite},
};
use gesta_host::{CommandRequest, CommandResponse, RewriteRequest};
use gesta_memory::{Limits, Memory};
use gesta_sqlite_migrations::Migration;
use serde::{Deserialize, Serialize};
use serde_json::json;

pub const ARCHIVE: Binding<BlobStore> = Binding::new("ARCHIVE");
pub const DB: Binding<Sqlite> = Binding::new("DB");
pub const ROOT: Binding<Secret> = Binding::new("VAULT_ROOT");

pub const MIGRATIONS: &[Migration] = &[Migration {
    name: "0001_rows.sql",
    sql: "CREATE TABLE rows (jar TEXT NOT NULL, seq INTEGER NOT NULL, n INTEGER NOT NULL,
          label TEXT NOT NULL, PRIMARY KEY (jar, seq));
          CREATE TABLE late_rows (jar TEXT NOT NULL, seq INTEGER NOT NULL, n INTEGER NOT NULL,
          label TEXT NOT NULL, PRIMARY KEY (jar, seq));",
}];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Jarred {
    /// `n` coins put in, labelled.
    Put { n: i64, label: String },
    /// What a jar held when it was compacted, and the label put last.
    Carried { total: i64, label: String },
    /// A put whose label [`SealLabel`] sealed.
    Sealed { n: i64, label: Sealed<String> },
}

/// What consumers see of a sealed label.
pub const SEALED_LABEL: &str = "(sealed)";

impl Event for Jarred {
    fn kind(&self) -> &'static str {
        match self {
            Self::Put { .. } => "Put",
            Self::Carried { .. } => "Carried",
            Self::Sealed { .. } => "Sealed",
        }
    }
}

impl Jarred {
    fn parts(&self) -> (i64, &str) {
        match self {
            Self::Put { n, label } => (*n, label),
            Self::Carried { total, label } => (*total, label),
            Self::Sealed { n, .. } => (*n, SEALED_LABEL),
        }
    }

    /// As a consumer logs it.
    fn line(&self) -> String {
        match self {
            Self::Carried { total, label } => format!("carried {total} {label}"),
            event => format!("{} {}", event.parts().0, event.parts().1),
        }
    }
}

/// A jar's total, and the label put last. `REV` is its state's revision.
pub struct Jar<const REV: u32 = 1>;

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Held {
    pub total: i64,
    pub label: String,
}

impl<const REV: u32> Aggregate for Jar<REV> {
    const NAME: &'static str = "Jar";
    const STATE_REV: u32 = REV;
    type State = Held;
    type Event = Jarred;

    fn initial() -> Held {
        Held::default()
    }

    fn evolve(held: &mut Held, event: &Jarred) {
        // A roll-up adds too: a fold that began before its base would count twice.
        let (n, label) = event.parts();
        held.total += n;
        held.label = label.into();
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Put {
    pub n: i64,
    pub label: String,
}

impl Command for Put {
    const NAME: &'static str = "Put";
    type Reply = i64;
    type Rejection = String;
}

impl<const REV: u32> Handles<Put> for Jar<REV> {
    fn decide(_: &Held, put: &Put, _: &Cx<'_>) -> Result<Vec<Jarred>, String> {
        Ok(vec![Jarred::Put { n: put.n, label: put.label.clone() }])
    }

    fn reply(held: &Held, _: &[Jarred]) -> i64 {
        held.total
    }
}

/// One event that carries a jar's state. It forgets a total over 1,000,000, so it is lossy
/// there, and panics at the label `boom`.
pub struct BringForward<const REV: u32 = 1>;

impl<const REV: u32> Compaction for BringForward<REV> {
    const NAME: &'static str = "BringForward";
    type Of = Jar<REV>;

    fn roll_up(held: &Held, _: &RollUp<'_>) -> Vec<Jarred> {
        assert_ne!(held.label, "boom", "a jar labelled boom");
        if *held == Held::default() {
            return Vec::new();
        }
        vec![Jarred::Carried { total: held.total.min(1_000_000), label: held.label.clone() }]
    }
}

/// What a view adds up, and each event it heard.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Sum {
    pub total: i64,
    pub heard: Vec<String>,
}

macro_rules! sums {
    ($($(#[$doc:meta])* $view:ident, $key:expr;)+) => {$(
        $(#[$doc])*
        pub struct $view;

        impl View for $view {
            const NAME: &'static str = stringify!($view);
            type State = Sum;

            fn initial(_: &str) -> Sum {
                Sum::default()
            }
        }

        impl<const REV: u32> ViewOf<Jar<REV>> for $view {
            fn keys(e: &Envelope<Jarred>) -> Keys {
                let key: fn(&Envelope<Jarred>) -> &str = $key;
                Keys::one(key(e))
            }

            fn evolve(sum: &mut Sum, e: &Envelope<Jarred>) {
                sum.total += e.event.parts().0;
                sum.heard.push(format!("{}: {}", e.stream.id, e.event.line()));
            }
        }
    )+};
}

sums! {
    /// Every jar, at one key.
    Shelf, |_| "all";
    /// Each jar at its own key.
    Each, |e| e.stream.id.as_str();
    /// [`Shelf`], added late: its history is merged.
    LateShelf, |_| "all";
    /// [`Each`], added late: its history is streamed.
    LateEach, |e| e.stream.id.as_str();
}

macro_rules! row_tables {
    ($($(#[$doc:meta])* $projection:ident, $table:literal;)+) => {$(
        $(#[$doc])*
        pub struct $projection;

        impl Projection for $projection {
            const NAME: &'static str = stringify!($projection);
            type Database = Sqlite;
            const DATABASE: Binding<Sqlite> = DB;
        }

        impl<const REV: u32> ProjectionOf<Jar<REV>> for $projection {
            fn project(e: &Envelope<Jarred>, sql: &mut Sql) {
                let (n, label) = e.event.parts();
                sql.exec(
                    concat!("INSERT INTO ", $table, " (jar, seq, n, label) VALUES (?1, ?2, ?3, ?4)"),
                    [e.stream.id.as_str().into(), e.seq.into(), n.into(), label.into()],
                );
            }
        }

        impl<const REV: u32> RewriteOf<Jar<REV>> for $projection {
            fn rewrite(old: &Envelope<Jarred>, new: Option<&Envelope<Jarred>>, sql: &mut Sql) {
                let row = [old.stream.id.as_str().into(), old.seq.into()];
                match new {
                    Some(new) => {
                        let [jar, seq] = row;
                        let (n, label) = new.event.parts();
                        sql.exec(
                            concat!(
                                "UPDATE ", $table,
                                " SET n = ?3, label = ?4 WHERE jar = ?1 AND seq = ?2"
                            ),
                            [jar, seq, n.into(), label.into()],
                        );
                    }
                    None => sql.exec(
                        concat!("DELETE FROM ", $table, " WHERE jar = ?1 AND seq = ?2"),
                        row,
                    ),
                }
            }
        }

        impl<const REV: u32> RecallOf<Jar<REV>> for $projection {
            fn recall(stream: &StreamId, through: u64, what: &Recalled<'_>, sql: &mut Sql) {
                let jar = stream.id.as_str();
                if let Some(Word { word }) = what.input_of::<Relabel<REV>>() {
                    assert_ne!(word, "boom", "a recall of boom");
                    sql.exec(
                        concat!(
                            "UPDATE ", $table,
                            " SET label = replace(label, ?3, '***') WHERE jar = ?1 AND seq <= ?2"
                        ),
                        [jar.into(), through.into(), word.into()],
                    );
                } else if let Some(Seal { word, .. }) = what.input_of::<SealLabel<REV>>() {
                    sql.exec(
                        concat!(
                            "UPDATE ", $table, " SET label = ?4 WHERE jar = ?1 AND seq <= ?2",
                            " AND instr(label, ?3) > 0"
                        ),
                        [jar.into(), through.into(), word.into(), SEALED_LABEL.into()],
                    );
                } else {
                    sql.exec(
                        concat!("DELETE FROM ", $table, " WHERE jar = ?1 AND seq <= ?2"),
                        [jar.into(), through.into()],
                    );
                }
            }
        }
    )+};
}

row_tables! {
    /// A row an event, in D1.
    Rows, "rows";
    /// [`Rows`], added late.
    LateRows, "late_rows";
}

/// Every event, in a store gesta does not write SQL to.
pub struct Copies;

impl Handler for Copies {
    const NAME: &'static str = "Copies";
}

/// Puts what jar `src` hears into jar `echo`.
pub struct Echo;

impl Policy for Echo {
    const NAME: &'static str = "Echo";
}

impl<const REV: u32> PolicyOf<Jar<REV>> for Echo {
    fn keys(e: &Envelope<Jarred>) -> Keys {
        match e.stream.id.as_str() {
            "src" => Keys::one("src"),
            _ => Keys::none(),
        }
    }

    fn react(e: &Envelope<Jarred>, effects: &mut Effects) {
        let (n, label) = e.event.parts();
        effects.send::<Jar<REV>, Put>("echo", Put { n, label: label.into() });
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Word {
    pub word: String,
}

/// Blanks `word` out of every label.
pub struct Relabel<const REV: u32 = 1>;

impl<const REV: u32> Rewrite for Relabel<REV> {
    const NAME: &'static str = "Relabel";
    type Of = Jar<REV>;
    type Input = Word;

    fn rewrite(event: &Stored<'_, Jar<REV>>, input: &Word) -> Rewritten<Jarred> {
        let blank = |label: &str| label.replace(&input.word, "***");
        match event.event() {
            Ok(event) if !event.parts().1.contains(&input.word) => Rewritten::Keep,
            Ok(Jarred::Put { n, label }) => {
                Rewritten::Replace(Jarred::Put { n: *n, label: blank(label) })
            }
            Ok(Jarred::Carried { total, label }) => {
                Rewritten::Replace(Jarred::Carried { total: *total, label: blank(label) })
            }
            Ok(Jarred::Sealed { .. }) => Rewritten::Keep,
            Err(_) => Rewritten::Drop,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Seal {
    pub word: String,
    /// A named subject, or the jar's own when `None`.
    #[serde(default)]
    pub to: Option<String>,
}

/// Seals the label of every put whose label holds `word`.
pub struct SealLabel<const REV: u32 = 1>;

impl<const REV: u32> Rewrite for SealLabel<REV> {
    const NAME: &'static str = "SealLabel";
    type Of = Jar<REV>;
    type Input = Seal;

    fn rewrite(event: &Stored<'_, Jar<REV>>, input: &Seal) -> Rewritten<Jarred> {
        match event.event() {
            Ok(Jarred::Put { n, label }) if label.contains(&input.word) => {
                let label = match &input.to {
                    Some(to) => Sealed::to(to, label.clone()),
                    None => Sealed::own(label.clone()),
                };
                Rewritten::Replace(Jarred::Sealed { n: *n, label })
            }
            _ => Rewritten::Keep,
        }
    }
}

/// Panics at every event whose label holds `word`: a handler with a bug.
pub struct Explode<const REV: u32 = 1>;

impl<const REV: u32> Rewrite for Explode<REV> {
    const NAME: &'static str = "Explode";
    type Of = Jar<REV>;
    type Input = Word;

    fn rewrite(event: &Stored<'_, Jar<REV>>, input: &Word) -> Rewritten<Jarred> {
        let held = event.event().is_ok_and(|event| event.parts().1.contains(&input.word));
        assert!(!held, "a label holds {}", input.word);
        Rewritten::Keep
    }
}

/// What a build of the model declares beyond [`Shelf`], [`Each`], [`Rows`], [`Copies`] and
/// [`Echo`].
#[derive(Debug, Clone, Copy, Default)]
pub struct Build {
    /// Whether the late consumers are declared.
    pub late: bool,
    /// Jars compact themselves after this many events.
    pub after: Option<u64>,
}

pub fn builder<const REV: u32>(build: Build) -> ModelBuilder {
    let builder = Model::builder("Test")
        .archive(ARCHIVE)
        .vault(Vault::root(ROOT))
        .aggregate::<Jar<REV>>(|a| a.handles::<Put>().deletable())
        .view::<Shelf>(|v| v.of::<Jar<REV>>())
        .view::<Each>(|v| v.of::<Jar<REV>>().keyed_by_source())
        .projection::<Rows>(|p| p.of::<Jar<REV>>().rewrites::<Jar<REV>>().recalls::<Jar<REV>>())
        .handler::<Copies>(|h| h.of::<Jar<REV>>().rewrites::<Jar<REV>>())
        .policy::<Echo>(|p| p.of::<Jar<REV>>().sends::<Jar<REV>, Put>())
        .rewrite::<Relabel<REV>>()
        .rewrite::<SealLabel<REV>>()
        .rewrite::<Explode<REV>>()
        .compaction::<BringForward<REV>>(|c| match build.after {
            Some(events) => c.after_events(events),
            None => c,
        });
    if !build.late {
        return builder;
    }
    builder
        .view::<LateShelf>(|v| v.of::<Jar<REV>>())
        .view::<LateEach>(|v| v.of::<Jar<REV>>().keyed_by_source())
        .projection::<LateRows>(|p| p.of::<Jar<REV>>().rewrites::<Jar<REV>>().recalls::<Jar<REV>>())
}

pub fn model(build: Build) -> Model {
    builder::<1>(build).build().unwrap()
}

/// A memory of `model`, its database migrated.
pub fn memory(model: Model) -> Memory {
    let memory = Memory::new(model);
    memory.migrate("DB", MIGRATIONS).unwrap();
    memory
}

/// A memory of the plain build.
pub fn jars() -> Memory {
    memory(model(Build::default()))
}

/// Segments of ten rows, five kept locally, and pages of a few rows everywhere.
pub fn small() -> Limits {
    Limits {
        archive_keep: 5,
        segment_rows: 10,
        compact_rows: 4,
        max_attempts: 1_000,
        ..Limits::default()
    }
}

pub fn jar(id: &str) -> Address {
    Address::aggregate("Jar", id)
}

pub fn stream(id: &str) -> StreamId {
    StreamId::new("Jar", id)
}

pub fn put(command_id: &str, n: i64, label: &str) -> CommandRequest {
    CommandRequest {
        command: "Put".into(),
        payload: json!({ "n": n, "label": label }),
        meta: SendMeta {
            command_id: command_id.into(),
            correlation_id: command_id.into(),
            ..SendMeta::default()
        },
    }
}

/// Put 1, 2, … `n` coins in jar `id`, one command each, after those already there.
pub fn fill(memory: &Memory, id: &str, n: i64) {
    for _ in 0..n {
        fill_one(memory, id);
    }
}

fn fill_one(memory: &Memory, id: &str) {
    let next = memory.read(&jar(id)).unwrap().version as i64 + 1;
    let answer = memory.send(&jar(id), &put(&format!("{id}-{next}"), next, &format!("{id}{next}")));
    assert!(matches!(answer, Ok(CommandResponse::Accepted { .. })), "{answer:?}");
}

pub fn held(memory: &Memory, id: &str) -> Held {
    serde_json::from_value(memory.read(&jar(id)).unwrap().state).unwrap()
}

/// What view `view`'s key `key` holds.
pub fn sum(memory: &Memory, view: &str, key: &str) -> Sum {
    serde_json::from_value(memory.read(&Address::view(view, key)).unwrap().state).unwrap()
}

/// The rows of `table` for jar `id`: `(seq, n, label)`.
pub fn table(memory: &Memory, table: &str, id: &str) -> Vec<(i64, i64, String)> {
    let sql = format!("SELECT seq, n, label FROM {table} WHERE jar = ?1 ORDER BY seq");
    let rows = memory.query("DB", &sql, [id.into()]).unwrap();
    rows.iter()
        .map(|row| {
            let n = |column: &str| row[column].as_i64().unwrap();
            (n("seq"), n("n"), row["label"].as_str().unwrap().to_string())
        })
        .collect()
}

/// The coins each consumer of jar `id` counts, by consumer. [`Shelf`] counts every jar's.
pub fn counted(memory: &Memory, id: &str, late: bool) -> Vec<(&'static str, i64)> {
    let rows = |name: &str| table(memory, name, id).iter().map(|(_, n, _)| n).sum::<i64>();
    let copies = memory
        .sink("Copies")
        .iter()
        .filter(|entry| entry.stream.id == id)
        .map(|entry| entry.event["n"].as_i64().or(entry.event["total"].as_i64()).unwrap())
        .sum();
    let mut counted =
        vec![("Each", sum(memory, "Each", id).total), ("Rows", rows("rows")), ("Copies", copies)];
    if late {
        counted.push(("LateEach", sum(memory, "LateEach", id).total));
        counted.push(("LateRows", rows("late_rows")));
    }
    counted
}

/// Every consumer of jar `id` counts `total` coins.
#[track_caller]
pub fn assert_counted(memory: &Memory, id: &str, late: bool, total: i64) {
    for (consumer, counts) in counted(memory, id, late) {
        assert_eq!(counts, total, "{consumer} of {id}");
    }
}

pub fn seal(word: &str, to: Option<&str>, id: &str) -> RewriteRequest {
    let input = json!({ "word": word, "to": to });
    RewriteRequest { rewrite: "SealLabel".into(), input, id: id.into() }
}

pub fn explode(word: &str, id: &str) -> RewriteRequest {
    RewriteRequest { rewrite: "Explode".into(), input: json!({ "word": word }), id: id.into() }
}

pub fn relabel(word: &str, id: &str) -> RewriteRequest {
    RewriteRequest { rewrite: "Relabel".into(), input: json!({ "word": word }), id: id.into() }
}

pub fn delete(id: &str) -> RewriteRequest {
    RewriteRequest { rewrite: gesta_core::DELETE_REWRITE.into(), input: Json::Null, id: id.into() }
}
