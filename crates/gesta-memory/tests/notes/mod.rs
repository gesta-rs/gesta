//! Ledgers of notes, stored plain, and a view of every note: the fixture of M18's suites, which
//! rewrite that history.
#![allow(dead_code)]

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use gesta_core::{
    Address, Aggregate, Binding, Command, Cx, Decision, DecisionCx, Effects, Envelope, Event,
    Handler, Handles, Involves, Json, Keys, Model, ModelBuilder, Policy, PolicyOf, Projection,
    ProjectionOf, Reads, Records, Rewrite, RewriteDone, RewriteFailure, RewriteOf, Rewritten,
    Sealed, SendMeta, Sql, Steps, Stored, StreamId, Vault, View, ViewOf, When,
    bindings::{BlobStore, Secret, Sqlite},
};
use gesta_host::{
    CommandRequest, DecideRequest, RewriteReceipt, RewriteRequest, RewriteResponse,
    handlers::{Entry, HandlerOf, Handlers, RewriteEntry, SinkError},
};
use gesta_memory::{Limits, Memory};
use gesta_sqlite_migrations::Migration;
use serde::{Deserialize, Serialize};

pub const ARCHIVE: Binding<BlobStore> = Binding::new("ARCHIVE");
pub const DB: Binding<Sqlite> = Binding::new("DB");

/// The tables [`Texts`] writes: each note's text, and how many of each ledger's are secret.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        name: "0001_noted.sql",
        sql: "CREATE TABLE noted (ledger TEXT NOT NULL, seq INTEGER NOT NULL, text TEXT NOT NULL,
              PRIMARY KEY (ledger, seq));",
    },
    Migration {
        name: "0002_secrets.sql",
        sql: "CREATE TABLE secrets (ledger TEXT PRIMARY KEY, n INTEGER NOT NULL);",
    },
];
pub const ROOT: Binding<Secret> = Binding::new("VAULT_ROOT");

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Noted {
    /// A note as written before notes were sealed.
    Noted { text: String },
    /// A note sealed by [`SealText`].
    Sealed { text: Sealed<String> },
}

impl Event for Noted {
    fn kind(&self) -> &'static str {
        "Noted"
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Note {
    pub text: String,
}

impl Command for Note {
    const NAME: &'static str = "Note";
    type Reply = ();
    type Rejection = String;
}

/// How many notes a ledger holds.
pub struct Ledger;

impl Aggregate for Ledger {
    const NAME: &'static str = "Ledger";
    type State = u64;
    type Event = Noted;

    fn initial() -> u64 {
        0
    }

    fn evolve(count: &mut u64, _: &Noted) {
        *count += 1;
    }
}

impl Handles<Note> for Ledger {
    fn decide(_: &u64, note: &Note, _: &Cx<'_>) -> Result<Vec<Noted>, String> {
        Ok(vec![Noted::Noted { text: note.text.clone() }])
    }

    fn reply(_: &u64, _: &[Noted]) {}
}

/// Forget the ledger's own subject.
#[derive(Debug, Serialize, Deserialize)]
pub struct Shred;

impl Command for Shred {
    const NAME: &'static str = "Shred";
    type Reply = ();
    type Rejection = String;
}

impl Handles<Shred> for Ledger {
    fn decide(_: &u64, _: &Shred, cx: &Cx<'_>) -> Result<Vec<Noted>, String> {
        cx.forget_self();
        Ok(vec![Noted::Noted { text: "shredded".into() }])
    }

    fn reply(_: &u64, _: &[Noted]) {}
}

/// Notes `text` a minute from now, through a timer.
#[derive(Debug, Serialize, Deserialize)]
pub struct Later {
    pub text: String,
}

impl Command for Later {
    const NAME: &'static str = "Later";
    type Reply = ();
    type Rejection = String;
}

impl Handles<Later> for Ledger {
    fn decide(_: &u64, later: &Later, cx: &Cx<'_>) -> Result<Vec<Noted>, String> {
        cx.schedule_self(When::After(60_000), Note { text: later.text.clone() });
        Ok(vec![Noted::Noted { text: "later".into() }])
    }

    fn reply(_: &u64, _: &[Noted]) {}
}

/// Every ledger's notes, at one key. A view with a bug: it panics at the note `boom`.
pub struct Notes;

impl View for Notes {
    const NAME: &'static str = "Notes";
    type State = Vec<String>;

    fn initial(_: &str) -> Vec<String> {
        Vec::new()
    }
}

impl ViewOf<Ledger> for Notes {
    fn keys(_: &Envelope<Noted>) -> Keys {
        Keys::one("all")
    }

    fn evolve(notes: &mut Vec<String>, event: &Envelope<Noted>) {
        match &event.event {
            Noted::Noted { text } if text == "boom" => panic!("Notes cannot hold boom"),
            Noted::Noted { text } => notes.push(text.clone()),
            Noted::Sealed { .. } => notes.push("(sealed)".into()),
        }
    }
}

/// Every ledger's notes, at one key, as [`Notes`] holds them: a view added late, which a backfill
/// merges from history.
pub struct Digest;

impl View for Digest {
    const NAME: &'static str = "Digest";
    type State = Vec<String>;

    fn initial(_: &str) -> Vec<String> {
        Vec::new()
    }
}

impl ViewOf<Ledger> for Digest {
    fn keys(_: &Envelope<Noted>) -> Keys {
        Keys::one("all")
    }

    fn evolve(notes: &mut Vec<String>, event: &Envelope<Noted>) {
        match &event.event {
            Noted::Noted { text } => notes.push(text.clone()),
            Noted::Sealed { .. } => notes.push("(sealed)".into()),
        }
    }
}

/// Each note's text in D1, and a count of each ledger's secret notes. Its rewrite handler moves
/// the count by a difference, so a handler applied twice shows.
pub struct Texts;

impl Projection for Texts {
    const NAME: &'static str = "Texts";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = DB;
}

fn text_of(event: &Noted) -> String {
    match event {
        Noted::Noted { text } => text.clone(),
        Noted::Sealed { .. } => "(sealed)".into(),
    }
}

fn secret(event: Option<&Noted>) -> i64 {
    i64::from(event.is_some_and(|event| text_of(event).contains("secret")))
}

impl ProjectionOf<Ledger> for Texts {
    fn project(e: &Envelope<Noted>, sql: &mut Sql) {
        let ledger = e.stream.id.as_str();
        sql.exec(
            "INSERT INTO noted (ledger, seq, text) VALUES (?1, ?2, ?3)",
            [ledger.into(), e.seq.into(), text_of(&e.event).into()],
        );
        sql.exec(
            "INSERT INTO secrets (ledger, n) VALUES (?1, ?2)
             ON CONFLICT (ledger) DO UPDATE SET n = n + excluded.n",
            [ledger.into(), secret(Some(&e.event)).into()],
        );
    }
}

impl RewriteOf<Ledger> for Texts {
    fn rewrite(old: &Envelope<Noted>, new: Option<&Envelope<Noted>>, sql: &mut Sql) {
        let ledger = old.stream.id.as_str();
        match new {
            Some(new) => sql.exec(
                "UPDATE noted SET text = ?3 WHERE ledger = ?1 AND seq = ?2",
                [ledger.into(), old.seq.into(), text_of(&new.event).into()],
            ),
            None => sql.exec(
                "DELETE FROM noted WHERE ledger = ?1 AND seq = ?2",
                [ledger.into(), old.seq.into()],
            ),
        }
        let delta = secret(new.map(|new| &new.event)) - secret(Some(&old.event));
        sql.exec("UPDATE secrets SET n = n + ?2 WHERE ledger = ?1", [ledger.into(), delta.into()]);
    }
}

/// Copies each note of ledger `src` to ledger `a`.
pub struct Copier;

impl Policy for Copier {
    const NAME: &'static str = "Copier";
}

impl PolicyOf<Ledger> for Copier {
    fn keys(e: &Envelope<Noted>) -> Keys {
        match e.stream.id.as_str() {
            "src" => Keys::one("src"),
            _ => Keys::none(),
        }
    }

    fn react(e: &Envelope<Noted>, effects: &mut Effects) {
        if let Noted::Noted { text } = &e.event {
            effects.send::<Ledger, Note>("a", Note { text: text.clone() });
        }
    }
}

/// Reads ledger `ops`: a note `erase {id}` erases ledger `id`'s secret notes ([`Erase`]),
/// `explode {id}` runs [`Explode`] on it, and `delete {id}` deletes it.
pub struct Janitor;

impl Policy for Janitor {
    const NAME: &'static str = "Janitor";
}

impl PolicyOf<Ledger> for Janitor {
    fn keys(e: &Envelope<Noted>) -> Keys {
        match e.stream.id.as_str() {
            "ops" => Keys::one("janitor"),
            _ => Keys::none(),
        }
    }

    fn react(e: &Envelope<Noted>, effects: &mut Effects) {
        let Noted::Noted { text } = &e.event else { return };
        if let Some(id) = text.strip_prefix("erase ") {
            effects.rewrite::<Erase>(id, &Word { word: "secret".into() });
        } else if let Some(id) = text.strip_prefix("explode ") {
            effects.rewrite::<Explode>(id, &Word { word: "secret".into() });
        } else if let Some(id) = text.strip_prefix("delete ") {
            effects.delete::<Ledger>(id);
        }
    }
}

/// Reads ledger `sweep`: a note `erase {id}` erases ledger `id`'s secret notes ([`Erase`]),
/// `explode {id}` runs [`Explode`] on it, and `delete {id}` deletes it. It keeps each outcome it
/// hears, but for a failed [`Explode`] of ledger `clumsy`, which it panics at.
pub struct Sweeper;

/// What the [`Sweeper`] heard, in order.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Heard(pub Vec<String>);

#[gesta_core::saga(state = Heard)]
impl Sweeper {
    #[keys(Ledger)]
    fn keys(e: &Envelope<Noted>) -> Keys {
        match e.stream.id.as_str() {
            "sweep" => Keys::one("sweep"),
            _ => Keys::none(),
        }
    }

    #[start(Ledger)]
    fn start(e: &Envelope<Noted>, steps: &mut Steps) -> Option<Heard> {
        Self::act(e, steps);
        Some(Heard::default())
    }

    #[on(Ledger)]
    fn on(_: &mut Heard, e: &Envelope<Noted>, steps: &mut Steps) {
        Self::act(e, steps);
    }

    #[reply(rewrite = Erase)]
    fn erased(heard: &mut Heard, id: &str, input: &Word, done: &RewriteDone, _: &mut Steps) {
        heard.0.push(format!("erased {} from {id}: {} changed", input.word, done.changed));
    }

    #[rejected(rewrite = Erase)]
    fn not_erased(heard: &mut Heard, id: &str, _: &Word, failed: &RewriteFailure, _: &mut Steps) {
        heard.0.push(format!("erasing {id} failed: {}", failed.error));
    }

    #[reply(rewrite = Explode)]
    fn exploded(heard: &mut Heard, id: &str, _: &Word, done: &RewriteDone, _: &mut Steps) {
        heard.0.push(format!("exploded {id}: {} changed", done.changed));
    }

    #[rejected(rewrite = Explode)]
    fn not_exploded(heard: &mut Heard, id: &str, _: &Word, failed: &RewriteFailure, _: &mut Steps) {
        assert!(id != "clumsy", "cannot hear that {}", failed.error);
        heard.0.push(format!("exploding {id} failed after {} changed", failed.changed));
    }

    #[reply(delete = Ledger)]
    fn deleted(heard: &mut Heard, id: &str, done: &RewriteDone, _: &mut Steps) {
        heard.0.push(format!("deleted {id}: {} changed", done.changed));
    }

    #[rejected(delete = Ledger)]
    fn not_deleted(heard: &mut Heard, id: &str, failed: &RewriteFailure, _: &mut Steps) {
        heard.0.push(format!("deleting {id} failed: {}", failed.error));
    }

    fn act(e: &Envelope<Noted>, steps: &mut Steps) {
        let Noted::Noted { text } = &e.event else { return };
        let secret = Word { word: "secret".into() };
        if let Some(id) = text.strip_prefix("erase ") {
            steps.rewrite::<Erase>(id, &secret);
        } else if let Some(id) = text.strip_prefix("explode ") {
            steps.rewrite::<Explode>(id, &secret);
        } else if let Some(id) = text.strip_prefix("delete ") {
            steps.delete::<Ledger>(id);
        }
    }
}

/// One note on two ledgers at once.
#[derive(Debug, Serialize, Deserialize)]
pub struct Both {
    pub one: String,
    pub other: String,
    pub text: String,
}

impl Command for Both {
    const NAME: &'static str = "Both";
    type Reply = ();
    type Rejection = String;
}

pub struct Pair;

impl Decision for Pair {
    const NAME: &'static str = "Pair";
    type Command = Both;

    fn involves(c: &Both, parts: &mut Involves) {
        parts.of::<Ledger>(&c.one);
        parts.of::<Ledger>(&c.other);
    }

    fn decide(_: &Reads, c: &Both, _: &DecisionCx<'_>) -> Result<Records, String> {
        let mut records = Records::new();
        for id in [&c.one, &c.other] {
            records.record::<Ledger>(id, Noted::Noted { text: c.text.clone() });
        }
        Ok(records)
    }

    fn reply(_: &Reads, _: &Both) {}
}

/// What a rewrite looks for in each note.
#[derive(Debug, Serialize, Deserialize)]
pub struct Word {
    pub word: String,
}

/// Blanks `word` out of each note that holds it.
pub struct Redact;

impl Rewrite for Redact {
    const NAME: &'static str = "Redact";
    type Of = Ledger;
    type Input = Word;

    fn rewrite(event: &Stored<'_, Ledger>, input: &Word) -> Rewritten<Noted> {
        match event.event() {
            Ok(Noted::Noted { text }) if text.contains(&input.word) => {
                Rewritten::Replace(Noted::Noted { text: text.replace(&input.word, "***") })
            }
            _ => Rewritten::Keep,
        }
    }
}

/// Drops each note that holds `word`.
pub struct Erase;

impl Rewrite for Erase {
    const NAME: &'static str = "Erase";
    type Of = Ledger;
    type Input = Word;

    fn rewrite(event: &Stored<'_, Ledger>, input: &Word) -> Rewritten<Noted> {
        match event.event() {
            Ok(Noted::Noted { text }) if text.contains(&input.word) => Rewritten::Drop,
            _ => Rewritten::Keep,
        }
    }
}

/// What [`SealText`] seals, and under whose key.
#[derive(Debug, Serialize, Deserialize)]
pub struct Seal {
    pub word: String,
    /// A named subject; the ledger's own subject when `None`.
    #[serde(default)]
    pub to: Option<String>,
}

/// Seals each note that holds `word`, as a note sealed from the start would be stored.
pub struct SealText;

impl Rewrite for SealText {
    const NAME: &'static str = "SealText";
    type Of = Ledger;
    type Input = Seal;

    fn rewrite(event: &Stored<'_, Ledger>, input: &Seal) -> Rewritten<Noted> {
        match event.event() {
            Ok(Noted::Noted { text }) if text.contains(&input.word) => {
                let text = match &input.to {
                    Some(to) => Sealed::to(to, text.clone()),
                    None => Sealed::own(text.clone()),
                };
                Rewritten::Replace(Noted::Sealed { text })
            }
            _ => Rewritten::Keep,
        }
    }
}

/// Notes by their first word: a view whose keys a rewrite can move an event between.
pub struct Words;

impl View for Words {
    const NAME: &'static str = "Words";
    type State = u64;

    fn initial(_: &str) -> u64 {
        0
    }
}

impl ViewOf<Ledger> for Words {
    fn keys(event: &Envelope<Noted>) -> Keys {
        match &event.event {
            Noted::Noted { text } => Keys::one(text.split(' ').next().unwrap_or_default()),
            Noted::Sealed { .. } => Keys::one("(sealed)"),
        }
    }

    fn evolve(count: &mut u64, _: &Envelope<Noted>) {
        *count += 1;
    }
}

/// Panics at each note that holds `word`: a handler with a bug.
pub struct Explode;

impl Rewrite for Explode {
    const NAME: &'static str = "Explode";
    type Of = Ledger;
    type Input = Word;

    fn rewrite(event: &Stored<'_, Ledger>, input: &Word) -> Rewritten<Noted> {
        match event.event() {
            Ok(Noted::Noted { text }) if text.contains(&input.word) => {
                panic!("a note holds {}", input.word)
            }
            _ => Rewritten::Keep,
        }
    }
}

/// [`Redact`] in a build that reads its input as another shape.
pub struct RedactCounted;

#[derive(Debug, Serialize, Deserialize)]
pub struct Counted {
    pub word: u64,
}

impl Rewrite for RedactCounted {
    const NAME: &'static str = "Redact";
    type Of = Ledger;
    type Input = Counted;

    fn rewrite(_: &Stored<'_, Ledger>, _: &Counted) -> Rewritten<Noted> {
        Rewritten::Keep
    }
}

/// [`model_deletable`], with [`RedactCounted`] for [`Redact`] and no other rewrite.
pub fn model_with_redact_reshaped() -> Model {
    without_rewrites(true).rewrite::<RedactCounted>().build().unwrap()
}

/// Ledgers, the notes view and the rewrites, archived, with a vault.
pub fn model() -> Model {
    builder(false).build().unwrap()
}

/// [`model`], with the [`Words`] view.
pub fn model_with_words() -> Model {
    builder(false).view::<Words>(|v| v.of::<Ledger>()).build().unwrap()
}

/// [`model`], with the late [`Digest`] view.
pub fn model_with_digest() -> Model {
    builder(false).view::<Digest>(|v| v.of::<Ledger>()).build().unwrap()
}

/// [`model`], with the [`Texts`] projection, its ledgers deletable or not. Apply
/// [`MIGRATIONS`] to `DB` first ([`projected`]).
pub fn model_projected(deletable: bool) -> Model {
    builder(deletable)
        .projection::<Texts>(|p| p.of::<Ledger>().rewrites::<Ledger>())
        .build()
        .unwrap()
}

/// A memory of [`model_projected`], its database migrated.
pub fn projected(deletable: bool) -> Memory {
    let memory = Memory::new(model_projected(deletable));
    memory.migrate("DB", MIGRATIONS).unwrap();
    memory
}

/// [`model_deletable`], with the [`Janitor`] policy, its rewrite and delete declared or not.
pub fn model_with_janitor(declared: bool) -> Model {
    builder(true)
        .policy::<Janitor>(|p| {
            let p = p.of::<Ledger>();
            if declared {
                p.rewrites::<Erase>().rewrites::<Explode>().deletes::<Ledger>()
            } else {
                p
            }
        })
        .build()
        .unwrap()
}

/// [`model_deletable`], with the [`Sweeper`] saga.
pub fn model_with_sweeper() -> Model {
    builder(true).saga::<Sweeper>(Sweeper::wire).build().unwrap()
}

/// The [`Sweeper`]'s one key.
pub fn sweeper() -> Address {
    Address::new(gesta_core::ObjectKind::Saga, "Sweeper", "sweep")
}

/// What the [`Sweeper`] heard.
pub fn heard(memory: &Memory) -> Vec<String> {
    let heard: Heard = serde_json::from_value(memory.read(&sweeper()).unwrap().state).unwrap();
    heard.0
}

/// The [`Janitor`]'s one key.
pub fn janitor() -> Address {
    Address::new(gesta_core::ObjectKind::Policy, "Janitor", "janitor")
}

/// A handler projection of every note: a copy in a store gesta does not write SQL to.
pub struct Copies;

impl Handler for Copies {
    const NAME: &'static str = "Copies";
}

/// [`Copies`]' store: each note by its entry's key, as last written or rewritten (removed when
/// dropped or deleted), and every call it was sent.
#[derive(Clone, Default)]
pub struct CopyStore(pub Rc<RefCell<Copied>>);

#[derive(Default)]
pub struct Copied {
    pub held: BTreeMap<String, Json>,
    /// Each call, `("write" | "rewrite", keys)`, in order.
    pub calls: Vec<(&'static str, Vec<String>)>,
    /// Every note text a call it accepted carried, old versions included.
    pub seen: Vec<Json>,
    /// Calls fail as unavailable while set.
    pub down: bool,
    /// Calls holding one of these keys are refused.
    pub refuse: Vec<String>,
}

fn copy_of(event: &Noted) -> Json {
    match event {
        Noted::Noted { text } => Json::from(text.as_str()),
        Noted::Sealed { text } => serde_json::to_value(text).unwrap(),
    }
}

impl Copied {
    fn answer(&mut self, kind: &'static str, keys: Vec<String>) -> Result<(), SinkError> {
        let refused = keys.iter().any(|key| self.refuse.contains(key));
        self.calls.push((kind, keys));
        if self.down {
            return Err(SinkError::Unavailable("the store is down".into()));
        }
        if refused {
            return Err(SinkError::Refused("that note is refused".into()));
        }
        Ok(())
    }
}

impl HandlerOf<Ledger> for CopyStore {
    type For = Copies;

    async fn write(&self, batch: &[Entry<Noted>]) -> Result<(), SinkError> {
        let mut copied = self.0.borrow_mut();
        copied.answer("write", batch.iter().map(|entry| entry.key.clone()).collect())?;
        let texts: Vec<Json> = batch.iter().map(|entry| copy_of(&entry.envelope.event)).collect();
        copied.seen.extend(texts.iter().cloned());
        for (entry, text) in batch.iter().zip(texts) {
            copied.held.insert(entry.key.clone(), text);
        }
        Ok(())
    }

    async fn rewrite(&self, batch: &[RewriteEntry<Noted>]) -> Result<(), SinkError> {
        let mut copied = self.0.borrow_mut();
        copied.answer("rewrite", batch.iter().map(|entry| entry.key.clone()).collect())?;
        for entry in batch {
            if let Some(new) = &entry.new {
                copied.seen.push(copy_of(&new.event));
            }
            match &entry.new {
                Some(new) => copied.held.insert(entry.key.clone(), copy_of(&new.event)),
                None => copied.held.remove(&entry.key),
            };
        }
        Ok(())
    }
}

impl CopyStore {
    pub fn handlers(&self) -> Handlers {
        Handlers::new().with::<Ledger, _>(self.clone())
    }

    /// The notes held for ledger `id`, by seq.
    pub fn held(&self, id: &str) -> Vec<(u64, Json)> {
        let prefix = format!("Copies/Ledger/{id}/");
        let copied = self.0.borrow();
        let mut held: Vec<(u64, Json)> = copied
            .held
            .iter()
            .filter_map(|(key, text)| {
                Some((key.strip_prefix(&prefix)?.parse().ok()?, text.clone()))
            })
            .collect();
        held.sort_by_key(|(seq, _)| *seq);
        held
    }
}

/// [`model`] (deletable or not), with the [`Copies`] handler, which hears rewrites.
pub fn model_with_copies(deletable: bool) -> Model {
    builder(deletable).handler::<Copies>(|h| h.of::<Ledger>().rewrites::<Ledger>()).build().unwrap()
}

/// [`model`], with ledgers that can be deleted.
pub fn model_deletable() -> Model {
    builder(true).build().unwrap()
}

fn builder(deletable: bool) -> ModelBuilder {
    without_rewrites(deletable)
        .rewrite::<Redact>()
        .rewrite::<Erase>()
        .rewrite::<SealText>()
        .rewrite::<Explode>()
}

/// [`model_with_janitor`] in a build from before its rewrites.
pub fn model_before_rewrites() -> Model {
    without_rewrites(true).policy::<Janitor>(|p| p.of::<Ledger>()).build().unwrap()
}

fn without_rewrites(deletable: bool) -> ModelBuilder {
    Model::builder("Test")
        .archive(ARCHIVE)
        .vault(Vault::root(ROOT))
        .aggregate::<Ledger>(|a| {
            let a = a.handles::<Note>().handles::<Shred>().handles::<Later>();
            if deletable { a.deletable() } else { a }
        })
        .view::<Notes>(|v| v.of::<Ledger>())
        .policy::<Copier>(|p| p.of::<Ledger>().sends::<Ledger, Note>())
        .decision::<Pair>(|d| d.reads::<Ledger>())
}

pub fn stream(id: &str) -> StreamId {
    StreamId::new("Ledger", id)
}

pub fn redact(word: &str, id: &str) -> RewriteRequest {
    RewriteRequest {
        rewrite: "Redact".into(),
        input: serde_json::json!({ "word": word }),
        id: id.into(),
    }
}

pub fn explode(word: &str, id: &str) -> RewriteRequest {
    RewriteRequest {
        id: id.into(),
        rewrite: "Explode".into(),
        input: serde_json::json!({ "word": word }),
    }
}

pub fn erase(word: &str, id: &str) -> RewriteRequest {
    RewriteRequest {
        rewrite: "Erase".into(),
        input: serde_json::json!({ "word": word }),
        id: id.into(),
    }
}

pub fn seal(word: &str, to: Option<&str>, id: &str) -> RewriteRequest {
    RewriteRequest {
        rewrite: "SealText".into(),
        input: serde_json::json!({ "word": word, "to": to }),
        id: id.into(),
    }
}

/// The receipt of a rewrite that is done.
pub fn done(response: RewriteResponse) -> RewriteReceipt {
    match response {
        RewriteResponse::Done { receipt } => receipt,
        other => panic!("not done: {other:?}"),
    }
}

/// A ledger's notes as stored, a dropped event as `null`.
pub fn texts(memory: &Memory, id: &str) -> Vec<Json> {
    memory
        .events(&stream(id))
        .unwrap()
        .into_iter()
        .map(|event| event.payload.get("text").cloned().unwrap_or(Json::Null))
        .collect()
}

/// Small segments, five rows kept locally.
pub fn small_segments() -> Limits {
    Limits { archive_keep: 5, segment_rows: 10, max_attempts: 1_000, ..Limits::default() }
}

pub fn ledger(id: &str) -> Address {
    Address::aggregate("Ledger", id)
}

pub fn delete(id: &str) -> RewriteRequest {
    RewriteRequest {
        id: id.into(),
        rewrite: gesta_core::DELETE_REWRITE.into(),
        input: serde_json::Value::Null,
    }
}

pub fn later(command_id: &str, text: &str) -> CommandRequest {
    CommandRequest { command: "Later".into(), ..note(command_id, text) }
}

pub fn notes() -> Address {
    Address::view("Notes", "all")
}

pub fn note(command_id: &str, text: &str) -> CommandRequest {
    CommandRequest {
        command: "Note".into(),
        payload: serde_json::json!({ "text": text }),
        meta: SendMeta {
            command_id: command_id.into(),
            correlation_id: command_id.into(),
            ..SendMeta::default()
        },
    }
}

pub fn copier() -> Address {
    Address::policy("Copier", "src")
}

/// Note `text` on ledgers `one` and `other` at once.
pub fn pair(command_id: &str, one: &str, other: &str, text: &str) -> DecideRequest {
    DecideRequest {
        decision: "Pair".into(),
        payload: serde_json::json!({ "one": one, "other": other, "text": text }),
        meta: SendMeta { command_id: command_id.into(), ..SendMeta::default() },
    }
}

pub fn shred(command_id: &str) -> CommandRequest {
    CommandRequest {
        command: "Shred".into(),
        payload: Json::Null,
        meta: SendMeta {
            command_id: command_id.into(),
            correlation_id: command_id.into(),
            ..SendMeta::default()
        },
    }
}

/// `n` notes in each of `ledgers`, taking turns, then settled.
pub fn take_notes(memory: &Memory, ledgers: &[&str], n: u64) {
    for i in 1..=n {
        for id in ledgers {
            memory.send(&ledger(id), &note(&format!("{id}-{i}"), &format!("{id} {i}"))).unwrap();
        }
    }
    memory.settle().unwrap();
}

/// The rows of a SQL answer, as JSON values, for comparing.
pub fn rows(rows: Vec<gesta_host::Row>) -> Vec<Vec<Json>> {
    rows.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|value| match value {
                    gesta_host::SqlValue::Null => Json::Null,
                    gesta_host::SqlValue::Integer(n) => Json::from(n),
                    gesta_host::SqlValue::Real(x) => Json::from(x),
                    gesta_host::SqlValue::Text(s) => Json::from(s),
                    gesta_host::SqlValue::Blob(b) => Json::from(b),
                })
                .collect()
        })
        .collect()
}
