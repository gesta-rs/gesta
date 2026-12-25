//! Rewriting and deleting an instance that was compacted (M22): the copies of events it no longer
//! holds are recalled from whoever holds them.

mod jars;

use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use gesta_core::{Address, Json, Model, Recalled, StoredEvent, directory::Shape, sealed::SEALED};
use gesta_host::{
    HostError, RewriteReceipt, RewriteRequest, RewriteResponse, RunState,
    compaction::{KeepError, Keeper, Recall, Removed},
    handlers::{Entry, HandlerOf, Handlers, RecallHandlerOf, RewriteEntry, SinkError},
    reveal::Revealed,
};
use gesta_memory::{ArchiveFaults, Crash, Faults, JournalEntry, Limits, Memory};
use jars::{
    BringForward, Build, Copies, Jar, Jarred, SEALED_LABEL, assert_counted, builder, delete,
    explode, fill, held, jar, jars, memory, model, put, relabel, seal, small, stream, sum, table,
};
use serde_json::json;

/// Rewrite jar `id`, and settle.
#[track_caller]
fn rewrite(memory: &Memory, id: &str, request: &RewriteRequest) -> RewriteReceipt {
    let answer = memory.rewrite_waiting(&jar(id), request).unwrap();
    memory.settle().unwrap();
    match answer {
        RewriteResponse::Done { receipt } => receipt,
        other => panic!("{other:?}"),
    }
}

/// Put each of `labels` in jar `id`, one coin a put.
fn label(memory: &Memory, id: &str, labels: &[&str]) {
    let from = memory.read(&jar(id)).unwrap().version;
    for (n, label) in labels.iter().enumerate() {
        let command_id = format!("{id}-l{from}-{n}");
        memory.send(&jar(id), &put(&command_id, 1, label)).unwrap();
    }
}

fn compact(memory: &Memory, id: &str) {
    memory.settle().unwrap();
    memory.compact(&jar(id)).unwrap();
    memory.settle().unwrap();
}

/// Everywhere `needle` is stored: in memory's objects, archive and database, in the handler
/// projection's store and with the keeper.
fn found(memory: &Memory, needle: &str) -> Vec<String> {
    let mut found = memory.find(needle).unwrap();
    let copies = memory.sink("Copies");
    found.extend(
        copies
            .iter()
            .filter(|entry| entry.event.to_string().contains(needle))
            .map(|entry| format!("sink {}", entry.key)),
    );
    for id in ["a", "b"] {
        let kept = memory.kept(&stream(id));
        let holds = |event: &&StoredEvent| event.payload.to_string().contains(needle);
        found.extend(kept.iter().filter(holds).map(|event| format!("kept {id}/{}", event.seq)));
    }
    found
}

fn labels(memory: &Memory, id: &str) -> Vec<String> {
    table(memory, "rows", id).into_iter().map(|(_, _, label)| label).collect()
}

fn count(memory: &Memory, target: &Address, from: &str) -> u64 {
    let rows = memory.object_query(target, &format!("SELECT COUNT(*) FROM {from}")).unwrap();
    rows[0][0].as_u64().unwrap()
}

fn shelf() -> Address {
    Address::view("Shelf", "all")
}

// ---------------------------------------------------------------------------------------------
// Every holder.
// ---------------------------------------------------------------------------------------------

/// A rewrite of a compacted jar reaches every copy of the events it removed: the views' inboxes
/// and states, archived or not, the rows, the handler's store and the keeper. Jar `b`'s copies at
/// the same key stay.
#[test]
fn a_rewrite_reaches_every_copy_of_events_removed() {
    for archived in [false, true] {
        let memory = jars();
        if archived {
            memory.set_limits(small()).unwrap();
        }
        for id in ["a", "b"] {
            for round in 0..5 {
                let secret = format!("secret-{id} {round}");
                label(&memory, id, &["plain", &secret, "plain", &secret, "plain"]);
            }
        }
        compact(&memory, "a");
        label(&memory, "a", &["after", "secret-a after"]);
        memory.settle().unwrap();
        let archives = memory.segments(&shelf()).unwrap().len();
        assert_eq!(archives > 0, archived, "{archives} segments");
        let before = found(&memory, "secret-a");
        assert!(before.iter().any(|at| at.contains("view:Shelf")), "{before:?}");

        // The instance holds the roll-up, whose label is plain, and the two puts after it.
        assert_eq!(rewrite(&memory, "a", &relabel("secret-a", "r1")).changed, 1);
        assert_eq!(found(&memory, "secret-a"), [""; 0], "archived {archived}");
        assert_eq!(labels(&memory, "a")[..5], ["plain", "*** 0", "plain", "*** 0", "plain"]);
        assert_eq!(labels(&memory, "a").len(), 27);
        let shelved = sum(&memory, "Shelf", "all");
        assert_eq!(shelved.total, 27 + 25);
        let of_b = shelved.heard.iter().filter(|line| line.contains("secret-b")).count();
        assert_eq!(of_b, 10, "{:?}", shelved.heard);
        assert_counted(&memory, "a", false, 27);
        assert_counted(&memory, "b", false, 25);
        assert_eq!(memory.kept(&stream("a")).len(), 25);
        assert_eq!(memory.inbox_violations().unwrap(), [""; 0]);

        // Asked again, it answers the same and sends nothing.
        let fingerprint = memory.fingerprint().unwrap();
        assert_eq!(rewrite(&memory, "a", &relabel("secret-a", "r1")).changed, 1);
        assert_eq!(memory.fingerprint().unwrap(), fingerprint);
    }
}

/// A delete of a compacted jar leaves nothing of it with anyone, and nothing of its compactions:
/// the next event starts it over.
#[test]
fn a_delete_reaches_every_copy_of_events_removed() {
    for archived in [false, true] {
        let memory = jars();
        if archived {
            memory.set_limits(small()).unwrap();
        }
        fill(&memory, "a", 20);
        fill(&memory, "b", 3);
        compact(&memory, "a");
        fill(&memory, "a", 2);
        rewrite(&memory, "a", &delete("d1"));
        for word in ["a1", "a20", "a22", "a23"] {
            assert_eq!(found(&memory, &format!("\"{word}\"")), [""; 0], "{word}");
            assert_eq!(found(&memory, &format!(" {word}")), [""; 0], "{word}");
        }
        assert_eq!(memory.kept(&stream("a")), []);
        assert_counted(&memory, "a", false, 0);
        assert_eq!(sum(&memory, "Shelf", "all").total, 6);
        assert_eq!((held(&memory, "a").total, memory.read(&jar("a")).unwrap().version), (0, 23));
        let status = memory.compaction_status(&jar("a")).unwrap();
        assert_eq!((status.base, status.floor, status.holders), (0, 23, 0), "{status:?}");

        // It lives again, and can be compacted again.
        fill(&memory, "a", 2);
        compact(&memory, "a");
        assert_eq!(held(&memory, "a").total, 24 + 25);
        assert_counted(&memory, "a", false, 24 + 25);
    }
}

/// The recall reaches a consumer the instance fed only the roll-up: it holds that alone, which is
/// still at the instance, and is told as ever.
#[test]
fn a_consumer_that_heard_only_the_roll_up_hears_of_its_rewrite() {
    for gone in [true, false] {
        let memory = jars();
        label(&memory, "a", &["one", "secret-a"]);
        memory.settle().unwrap();
        memory.compact(&jar("a")).unwrap();
        if gone {
            memory.settle().unwrap();
        }
        // Added before the events went, or after: either way the roll-up is all it was sent.
        memory.upgrade(model(Build { late: true, ..Build::default() }));
        memory.backfill("view:LateEach").unwrap();
        memory.backfill("projection:LateRows").unwrap();
        memory.settle().unwrap();
        assert_eq!(memory.compaction_status(&jar("a")).unwrap().floor, 2);
        assert_eq!(sum(&memory, "LateEach", "a").heard, ["a: carried 2 secret-a"], "gone {gone}");
        assert_eq!(rewrite(&memory, "a", &relabel("secret-a", "r1")).changed, 1);
        assert_eq!(sum(&memory, "LateEach", "a").heard, ["a: carried 2 ***"], "gone {gone}");
        assert_eq!(table(&memory, "late_rows", "a"), [(3, 2, "***".into())]);
        assert_eq!(found(&memory, "secret-a"), [""; 0]);
    }
}

/// A key that cannot be reached is sent the recall for as long as it takes, whatever
/// `max_attempts` says: a dead letter would leave it the copies.
#[test]
fn a_key_out_of_reach_is_sent_the_recall_until_it_answers() {
    let memory = jars();
    memory.set_limits(Limits { max_attempts: 1, ..Limits::default() }).unwrap();
    label(&memory, "a", &["secret-a"; 3]);
    compact(&memory, "a");
    memory.set_fault_targets(["Test.view:Shelf"]);
    memory.set_faults(Faults { fail_delivery: 1.0, lose_ack: 0.0, seed: 1, ..Faults::default() });
    memory.rewrite(&jar("a"), &relabel("secret-a", "r1")).unwrap();
    memory.settle_for(3_600_000).unwrap();
    assert_eq!(memory.dead_letters(&jar("a")).unwrap(), []);
    assert!(!found(&memory, "secret-a").is_empty());
    memory.set_faults(Faults::default());
    memory.settle().unwrap();
    assert_eq!(found(&memory, "secret-a"), [""; 0]);
}

/// A key told of a rewrite, and then of a delete, before it has rewritten its archived segments:
/// the delete wins, though the rewrite left a new version of the same event to put there.
#[test]
fn a_delete_wins_over_a_rewrite_a_key_has_yet_to_apply() {
    let memory = jars();
    memory.set_limits(small()).unwrap();
    label(&memory, "a", &["secret-a"; 20]);
    memory.settle().unwrap();
    assert!(!memory.segments(&shelf()).unwrap().is_empty());
    for request in [relabel("secret-a", "r1"), delete("d1")] {
        memory.rewrite(&jar("a"), &request).unwrap();
        // The jar's alarms tell the key; the key's own do not run.
        for _ in 0..20 {
            memory.alarm(&jar("a")).unwrap();
        }
    }
    let pending = |of: &str| count(&memory, &shelf(), &format!("gesta_rewrite_pending WHERE {of}"));
    assert!(pending("event IS NULL") > 0 && pending("event IS NOT NULL") > 0);
    memory.settle().unwrap();
    assert_eq!((sum(&memory, "Shelf", "all").total, held(&memory, "a").total), (0, 0));
    for word in ["secret-a", "***"] {
        assert_eq!(found(&memory, word), [""; 0]);
    }
}

/// Rewrites of one jar compacted in between are applied in order, each to what the last left, by
/// a key that hears of them all before it applies the first.
#[test]
fn rewrites_across_compactions_apply_in_order() {
    let memory = jars();
    memory.set_limits(small()).unwrap();
    label(&memory, "a", &["uno"; 20]);
    compact(&memory, "a");
    rewrite(&memory, "a", &relabel("uno", "r1"));
    label(&memory, "a", &["dos"; 5]);
    compact(&memory, "a");
    for request in [relabel("dos", "r2"), relabel("***", "r3"), relabel("*", "r4")] {
        // The jar's alarms alone: they send the recall, and the keys only record it.
        while !matches!(memory.rewrite(&jar("a"), &request), Ok(RewriteResponse::Done { .. })) {
            memory.alarm(&jar("a")).unwrap();
        }
    }
    while memory.lanes(&jar("a")).unwrap().iter().any(|(lane, _)| lane.contains("view:")) {
        memory.alarm(&jar("a")).unwrap();
    }
    assert_eq!(count(&memory, &shelf(), "gesta_recalls WHERE applied = 0"), 3);
    memory.settle().unwrap();
    assert_eq!(found(&memory, "uno"), [""; 0]);
    assert_eq!(found(&memory, "dos"), [""; 0]);
    // r3 blanks each `***` with itself, and r4 each `*`.
    let heard = sum(&memory, "Shelf", "all").heard;
    assert_eq!(heard, ["a: 1 *********"; 25]);
    assert_eq!(labels(&memory, "a"), ["*********"; 25]);
}

/// A dead letter of an event the jar has since removed is rewritten too, so its replay sends the
/// store the new version.
#[test]
fn a_dead_letter_of_an_event_removed_is_rewritten() {
    let store = Store::default();
    let memory = store.memory();
    store.0.borrow_mut().refuse = Some("secret-a".into());
    label(&memory, "a", &["plain", "secret-a", "plain"]);
    memory.settle().unwrap();
    assert_eq!(memory.dead_letters(&jar("a")).unwrap().len(), 1);
    memory.skip("Copies", &stream("a")).unwrap();
    compact(&memory, "a");
    assert_eq!(memory.compaction_status(&jar("a")).unwrap().floor, 3);
    assert_ne!(memory.find("secret-a").unwrap(), [""; 0]);
    rewrite(&memory, "a", &relabel("secret-a", "r1"));
    assert_eq!(memory.find("secret-a").unwrap(), [""; 0]);
    let dead = &memory.dead_letters(&jar("a")).unwrap()[0].message;
    assert_eq!(dead["event"]["payload"]["label"], "***", "{dead}");
}

/// An event a run's late poke reaches is judged by what the jar removed, not by the oldest event
/// it still holds: a jar compacted after the run passed its leaf is rewritten too.
#[test]
fn a_compacted_instance_listed_late_is_rewritten_however_new_its_events() {
    let root_only = Shape { depth: 0, leaf: 256 };
    let memory = jars();
    let limits = Limits { directory: root_only, ..Limits::default() };
    memory.set_limits(limits).unwrap();
    label(&memory, "b", &["secret-a"]);
    memory.settle().unwrap();
    label(&memory, "a", &["secret-a", "plain"]);
    memory.rewrite_run("Relabel", "r1", &json!({ "word": "secret-a" })).unwrap();
    // `a`'s listing waits in its outbox until the run is complete.
    let driven = [
        Address::run("rewrite:Relabel.r1").unwrap(),
        Address::directory("Jar", ""),
        jar("b"),
        shelf(),
    ];
    for _ in 0..50 {
        if memory.rewrite_run_status("Relabel", "r1").unwrap().state == RunState::Complete {
            break;
        }
        for address in &driven {
            memory.alarm(address).unwrap();
        }
    }
    let status = memory.rewrite_run_status("Relabel", "r1").unwrap();
    assert_eq!((status.state, status.passes[0].counts.sources), (RunState::Complete, 1));
    // Every event `a` still holds is newer than the drift allowance once it is compacted.
    memory.advance(limits.max_drift + 1);
    memory.compact(&jar("a")).unwrap();
    for _ in 0..20 {
        memory.alarm(&jar("a")).unwrap();
    }
    memory.settle().unwrap();
    // The run keeps its input at the leaf until it is closed.
    assert_eq!(found(&memory, "secret-a"), ["Test.dir:Jar/ gesta_run_input"]);
}

// ---------------------------------------------------------------------------------------------
// Sealing.
// ---------------------------------------------------------------------------------------------

/// Every sealed label among the copies of jar `a`: at the shelf, inbox rows and archived
/// segments alike.
fn boxes(memory: &Memory) -> Vec<Json> {
    let history = memory.history(&shelf()).unwrap();
    history
        .iter()
        .map(|entry| entry.event.payload["label"].clone())
        .filter(|label| label.get(SEALED).is_some())
        .collect()
}

/// A rewrite that seals plain labels seals the copies of events removed too, under the jar's own
/// subject or a named one, wherever the key has to be fetched from: each box opens to the label
/// it replaced, and no copy holds it in plain. Forgetting the subject closes them all.
#[test]
fn copies_of_events_removed_are_sealed() {
    for (to, archived) in [(None, false), (None, true), (Some("ann"), false), (Some("ann"), true)] {
        let memory = jars();
        if archived {
            memory.set_limits(small()).unwrap();
        }
        label(&memory, "a", &["plain", "secret-a", "plain", "secret-a", "plain"].repeat(4));
        compact(&memory, "a");
        rewrite(&memory, "a", &seal("secret-a", to, "s1"));
        assert_eq!(found(&memory, "secret-a"), [""; 0], "to {to:?}, archived {archived}");
        let sealed = boxes(&memory);
        assert_eq!(sealed.len(), 8, "to {to:?}, archived {archived}");
        let subject = to.map_or("o:Test.agg:Jar/a".to_string(), |to| format!("s:{to}"));
        for (label, opened) in sealed.iter().zip(memory.reveal(&sealed).unwrap()) {
            assert_eq!(label[SEALED]["to"], json!(subject));
            assert_eq!(opened, Ok(Revealed::Value(json!("secret-a"))));
        }
        let rows = labels(&memory, "a");
        assert_eq!(rows.iter().filter(|label| *label == SEALED_LABEL).count(), 8);
        // Memory's stores have no key to seal with: a copy to be sealed goes.
        assert_eq!(memory.kept(&stream("a")).len(), 12);

        match to {
            Some(to) => memory.forget(to).unwrap(),
            None => drop(rewrite(&memory, "a", &delete("d1"))),
        }
        memory.settle().unwrap();
        for opened in memory.reveal(&sealed).unwrap() {
            assert_eq!(opened, Ok(Revealed::Forgotten), "to {to:?}");
        }
    }
}

/// Sealed under a subject already forgotten, a copy gets a box that never opens.
#[test]
fn copies_sealed_under_a_forgotten_subject_never_open() {
    let memory = jars();
    memory.forget("ann").unwrap();
    label(&memory, "a", &["secret-a", "plain"]);
    compact(&memory, "a");
    rewrite(&memory, "a", &seal("secret-a", Some("ann"), "s1"));
    assert_eq!(found(&memory, "secret-a"), [""; 0]);
    let sealed = boxes(&memory);
    assert_eq!(memory.reveal(&sealed).unwrap(), [Ok(Revealed::Forgotten)]);
}

// ---------------------------------------------------------------------------------------------
// The keeper, and a handler projection's store.
// ---------------------------------------------------------------------------------------------

/// A store that keeps what jars removed and copies every event, and applies recalls itself.
#[derive(Clone, Default)]
struct Store(Rc<RefCell<Stored>>);

#[derive(Default)]
struct Stored {
    /// `(jar, seq, label)`, by the keeper and by the handler.
    kept: Vec<(String, u64, String)>,
    copied: Vec<(String, u64, String)>,
    recalls: Vec<String>,
    /// Refuse an event whose label holds this.
    refuse: Option<String>,
}

impl Stored {
    fn recall(entries: &mut Vec<(String, u64, String)>, recall: &Recall<'_>) {
        let theirs = |jar: &str, seq: u64| jar == recall.stream.id && seq <= recall.through;
        match recall.what {
            Recalled::Delete => entries.retain(|(jar, seq, _)| !theirs(jar, *seq)),
            Recalled::Rewrite { input, .. } => {
                let word = input["word"].as_str().unwrap();
                for (_, _, label) in entries.iter_mut().filter(|(jar, seq, _)| theirs(jar, *seq)) {
                    *label = label.replace(word, "***");
                }
            }
        }
    }
}

fn label_of(event: &Jarred) -> String {
    match event {
        Jarred::Put { label, .. } | Jarred::Carried { label, .. } => label.clone(),
        Jarred::Sealed { .. } => SEALED_LABEL.into(),
    }
}

impl Keeper<BringForward> for Store {
    async fn keep(&self, removed: &Removed<'_, Jar>) -> Result<(), KeepError> {
        let mut store = self.0.borrow_mut();
        for event in removed.events() {
            let label = event.event().map(label_of).unwrap_or_default();
            store.kept.push((removed.stream().id.to_string(), event.seq(), label));
        }
        Ok(())
    }

    async fn recall(&self, recall: &Recall<'_>) -> Result<(), KeepError> {
        let mut store = self.0.borrow_mut();
        store.recalls.push(format!("keeper {} {}", recall.rewrite, recall.through));
        Stored::recall(&mut store.kept, recall);
        Ok(())
    }
}

impl HandlerOf<Jar> for Store {
    type For = Copies;

    async fn write(&self, batch: &[Entry<Jarred>]) -> Result<(), SinkError> {
        let mut store = self.0.borrow_mut();
        for entry in batch {
            let label = label_of(&entry.envelope.event);
            if store.refuse.as_ref().is_some_and(|word| label.contains(word)) {
                return Err(SinkError::Refused("that label is refused".into()));
            }
            store.copied.push((entry.envelope.stream.id.to_string(), entry.envelope.seq, label));
        }
        Ok(())
    }

    async fn rewrite(&self, batch: &[RewriteEntry<Jarred>]) -> Result<(), SinkError> {
        let mut store = self.0.borrow_mut();
        for entry in batch {
            let (jar, seq) = (entry.old.stream.id.to_string(), entry.old.seq);
            store.copied.retain(|(j, s, _)| (j, *s) != (&jar, seq));
            if let Some(new) = &entry.new {
                store.copied.push((jar, seq, label_of(&new.event)));
            }
        }
        Ok(())
    }
}

impl RecallHandlerOf<Jar> for Store {
    async fn recall(&self, recall: &Recall<'_>) -> Result<(), SinkError> {
        let mut store = self.0.borrow_mut();
        store.recalls.push(format!("copies {} {}", recall.rewrite, recall.through));
        Stored::recall(&mut store.copied, recall);
        Ok(())
    }
}

impl Store {
    fn handlers(&self) -> Handlers {
        Handlers::new().with_recall::<Jar, _>(self.clone()).keeper::<BringForward, _>(self.clone())
    }

    fn memory(&self) -> Memory {
        memory(model(Build::default())).with_handlers(self.handlers()).unwrap()
    }

    /// The labels the keeper holds, and the handler's.
    fn labels(&self) -> (Vec<String>, Vec<String>) {
        let store = self.0.borrow();
        let labels = |entries: &[(String, u64, String)]| {
            let mut entries = entries.to_vec();
            entries.sort_by_key(|(_, seq, _)| *seq);
            entries.into_iter().map(|(_, _, label)| label).collect()
        };
        (labels(&store.kept), labels(&store.copied))
    }
}

/// The platform's stores are sent the rewrite itself, the keeper through the last compaction's
/// version and the handler through the floor, then a delete.
#[test]
fn a_keeper_and_a_handler_are_sent_the_rewrite() {
    let store = Store::default();
    let memory = store.memory();
    label(&memory, "a", &["plain", "secret-a", "secret-a"]);
    compact(&memory, "a");
    label(&memory, "a", &["secret-a"]);
    memory.settle().unwrap();
    rewrite(&memory, "a", &relabel("secret-a", "r1"));
    let (kept, copied) = store.labels();
    assert_eq!(kept, ["plain", "***", "***"]);
    // 5 came after the roll-up, 4: the handler heard of it by itself.
    assert_eq!(copied, ["plain", "***", "***", "***"]);
    let recalls = std::mem::take(&mut store.0.borrow_mut().recalls);
    assert_eq!(recalls, ["copies r1 3", "keeper r1 3"]);

    rewrite(&memory, "a", &delete("d1"));
    assert_eq!(store.labels(), (Vec::new(), Vec::new()));
    let recalls = std::mem::take(&mut store.0.borrow_mut().recalls);
    assert_eq!(recalls, ["copies d1 3", "keeper d1 3"]);
}

/// A set without a recall for a handler that needs one, or without the keeper, is refused before
/// anything runs, naming both.
#[test]
fn handlers_without_a_recall_or_a_keeper_are_refused() {
    let store = Store::default();
    let bare = Handlers::new().with::<Jar, _>(store);
    let error = memory(model(Build::default())).with_handlers(bare).err().unwrap();
    assert!(error.contains("Copies of Jar") && error.contains("with_recall"), "{error}");
    assert!(error.contains("BringForward"), "{error}");
}

/// A keeper that fails is sent the recall again for as long as it takes, whatever `max_attempts`
/// says, and meanwhile is handed no page: it would hold what the rewrite made of its events, and
/// the recall would rewrite that again.
#[test]
fn a_keeper_hears_a_recall_before_any_later_page() {
    let memory = jars();
    memory.set_limits(Limits { max_attempts: 1, ..Limits::default() }).unwrap();
    label(&memory, "a", &["*"; 3]);
    compact(&memory, "a");
    label(&memory, "a", &["*"; 2]);
    memory.settle().unwrap();
    memory.set_fault_targets(["keeper:"]);
    memory.set_faults(Faults { fail_delivery: 1.0, lose_ack: 0.0, seed: 1, ..Faults::default() });
    memory.rewrite(&jar("a"), &relabel("*", "r1")).unwrap();
    memory.settle_for(600_000).unwrap();
    memory.compact(&jar("a")).unwrap();
    memory.settle_for(600_000).unwrap();
    assert_eq!(memory.dead_letters(&jar("a")).unwrap(), []);
    let status = memory.compaction_status(&jar("a")).unwrap();
    assert_eq!((status.floor, status.pinned.as_deref()), (3, Some("keeper")), "{status:?}");
    let kept = || -> Vec<String> {
        let label = |event: &StoredEvent| event.payload["label"].as_str().unwrap().to_string();
        memory.kept(&stream("a")).iter().map(label).collect()
    };
    assert_eq!(kept(), ["*"; 3]);

    memory.set_faults(Faults::default());
    memory.settle().unwrap();
    assert_eq!(kept(), ["***"; 6]);
    assert_eq!(memory.compaction_status(&jar("a")).unwrap().floor, 6);
}

/// A page the keeper took from a removal that then crashed is recalled too, though the jar still
/// holds the events: the keeper is recalled through the last compaction, not the floor.
#[test]
fn a_page_kept_and_not_removed_is_recalled() {
    let calm = {
        let memory = jars();
        label(&memory, "a", &["secret-a"; 3]);
        memory.settle().unwrap();
        memory.compact(&jar("a")).unwrap();
        memory
    };
    let start = calm.steps();
    calm.settle().unwrap();
    let mut caught = 0;
    for step in 0..calm.steps() - start {
        for crash in [Crash::Before, Crash::After] {
            let memory = jars();
            label(&memory, "a", &["secret-a"; 3]);
            memory.settle().unwrap();
            memory.compact(&jar("a")).unwrap();
            memory.crash_at(memory.steps() + step, crash);
            let _ = memory.alarm(&jar("a"));
            let floor = memory.compaction_status(&jar("a")).unwrap().floor;
            caught += usize::from(floor == 0 && !memory.kept(&stream("a")).is_empty());
            rewrite(&memory, "a", &relabel("secret-a", "r1"));
            assert_eq!(found(&memory, "secret-a"), [""; 0], "{crash:?} step {step}");
            assert_eq!(memory.kept(&stream("a")).len(), 3, "{crash:?} step {step}");
        }
    }
    assert!(caught > 0, "no crash fell between the keeper's page and its removal");
}

// ---------------------------------------------------------------------------------------------
// Handlers that fail.
// ---------------------------------------------------------------------------------------------

#[track_caller]
fn failed(memory: &Memory, request: &RewriteRequest) -> String {
    let answer = memory.rewrite_waiting(&jar("a"), request).unwrap();
    memory.settle().unwrap();
    match answer {
        RewriteResponse::Failed { error, .. } => error,
        other => panic!("{other:?}"),
    }
}

/// A projection's recall handler that panics fails the rewrite, which says so, and every other
/// holder is told all the same.
#[test]
fn a_recall_handler_that_panics_fails_the_rewrite_and_spares_the_rest() {
    let memory = jars();
    label(&memory, "a", &["boom", "plain"]);
    compact(&memory, "a");
    let error = failed(&memory, &relabel("boom", "r1"));
    assert!(error.contains("a recall of boom"), "{error}");
    let left = found(&memory, "boom");
    assert_eq!(left, ["Test.agg:Jar/a gesta_rewrites", "d1 DB"], "the rows, and the error");
    assert_eq!(labels(&memory, "a"), ["boom", "plain"]);

    // Another rewrite that can reach the rows does.
    rewrite(&memory, "a", &relabel("oo", "r2"));
    assert_eq!(labels(&memory, "a"), ["b***m", "plain"]);
}

/// The model with the late consumers, and the one before it, which a rollback runs again.
fn late() -> Model {
    model(Build { late: true, ..Build::default() })
}

/// A consumer the running build does not declare holds copies all the same. What it was sent
/// stays stored while a rollback compacts, so a rewrite or a delete after the roll forward finds
/// them.
#[test]
fn copies_of_a_consumer_a_rollback_forgot_are_reached_once_it_is_back() {
    for request in [relabel("secret-a", "r1"), delete("d1")] {
        let memory = memory(late());
        label(&memory, "a", &["secret-a", "plain"]);
        memory.settle().unwrap();
        memory.upgrade(model(Build::default()));
        label(&memory, "a", &["secret-a"]);
        compact(&memory, "a");
        let status = memory.compaction_status(&jar("a")).unwrap();
        assert_eq!((status.floor, status.pinned.as_deref()), (0, Some("projection:LateRows")));

        memory.upgrade(late());
        label(&memory, "a", &["plain"]);
        memory.settle().unwrap();
        assert!(found(&memory, "secret-a").iter().any(|at| at.contains("LateShelf")));
        rewrite(&memory, "a", &request);
        assert_eq!(found(&memory, "secret-a"), [""; 0], "{}", request.rewrite);
    }
}

/// A holder the running build does not declare cannot be told, so the rewrite or delete is refused,
/// naming it, and nothing is erased anywhere. The same one, sent again to a build that declares
/// the holder, reaches every copy.
#[test]
fn a_rewrite_is_refused_while_a_holder_is_not_declared_and_reaches_it_after() {
    for request in [relabel("secret-a", "x1"), delete("d1")] {
        let memory = memory(late());
        label(&memory, "a", &["secret-a", "plain"]);
        compact(&memory, "a");
        // An object the build does not host is listed after the ones it does.
        let copies = |memory: &Memory| BTreeSet::from_iter(found(memory, "secret-a"));
        let before = copies(&memory);
        memory.upgrade(model(Build::default()));

        let error = memory.rewrite(&jar("a"), &request).unwrap_err();
        let consumer = "projection:LateRows".to_string();
        let refused = HostError::Undeclared { object: "Test.agg:Jar/a".into(), consumer };
        assert_eq!(error, refused);
        memory.settle().unwrap();
        assert_eq!(copies(&memory), before);

        memory.upgrade(late());
        rewrite(&memory, "a", &request);
        assert_eq!(found(&memory, "secret-a"), [""; 0], "{}", request.rewrite);
    }
}

/// Retiring a consumer says its copies are not to be told: a rewrite passes over them.
#[test]
fn a_retired_holder_is_passed_over() {
    let memory = memory(late());
    label(&memory, "a", &["secret-a"]);
    compact(&memory, "a");
    let retired = ["view:LateShelf", "view:LateEach", "projection:LateRows"];
    let build = retired.iter().fold(builder::<1>(Build::default()), |b, target| b.retire(*target));
    memory.upgrade(build.build().unwrap());
    rewrite(&memory, "a", &relabel("secret-a", "r1"));
    let left = found(&memory, "secret-a");
    assert!(left.iter().all(|at| at.contains("Late") || at == "d1 DB"), "{left:?}");
}

/// Jars that nothing consumes: only the keeper holds copies.
fn bare(compacts: bool) -> Model {
    let builder = Model::builder("Test")
        .aggregate::<Jar>(|a| a.handles::<jars::Put>().deletable())
        .rewrite::<jars::Relabel>();
    let builder = if compacts { builder.compaction::<BringForward>(|c| c) } else { builder };
    builder.build().unwrap()
}

/// A run does not pass over an instance with no event and no holder left while its keeper has
/// pages, however late the instance is listed.
#[test]
fn a_run_reaches_an_instance_with_copies_only_at_the_keeper() {
    let memory = Memory::new(bare(true));
    let limits = Limits { directory: Shape { depth: 0, leaf: 256 }, ..Limits::default() };
    memory.set_limits(limits).unwrap();
    label(&memory, "b", &["plain"]);
    memory.settle().unwrap();
    // `a` cannot list itself for now.
    memory.set_fault_targets(["Test.dir:Jar/"]);
    memory.set_faults(Faults { overloaded: 1.0, ..Faults::default() });
    label(&memory, "a", &["secret-a"]);
    // Emptied: it is as it began, and rolls up into nothing.
    memory.send(&jar("a"), &put("a-empty", -1, "")).unwrap();
    memory.compact(&jar("a")).unwrap();
    for _ in 0..20 {
        memory.alarm(&jar("a")).unwrap();
    }
    assert_eq!(count(&memory, &jar("a"), "gesta_events"), 0);
    assert_eq!(count(&memory, &jar("a"), "gesta_holders"), 0);

    // The run completes before `a`'s next alarm lists it.
    memory.set_faults(Faults::default());
    memory.rewrite_run("Relabel", "r1", &json!({ "word": "secret-a" })).unwrap();
    let driven =
        [Address::run("rewrite:Relabel.r1").unwrap(), Address::directory("Jar", ""), jar("b")];
    for _ in 0..50 {
        for address in &driven {
            memory.alarm(address).unwrap();
        }
    }
    let status = memory.rewrite_run_status("Relabel", "r1").unwrap();
    assert_eq!((status.state, status.passes[0].counts.sources), (RunState::Complete, 1));
    memory.advance(limits.max_drift + 1);
    memory.settle().unwrap();
    assert_eq!(found(&memory, "secret-a"), ["Test.dir:Jar/ gesta_run_input"]);
}

/// The keeper is a holder too. A build without the compaction has no keeper to tell, so a rewrite
/// or delete fails; one with it again reaches what was kept.
#[test]
fn a_rewrite_fails_while_the_keeper_is_not_declared_and_reaches_it_after() {
    let requests = [relabel("secret-a", "x1"), relabel("secret-a", "x2")];
    for [first, second] in [requests, [delete("d1"), delete("d2")]] {
        let memory = Memory::new(bare(true));
        label(&memory, "a", &["secret-a", "plain"]);
        compact(&memory, "a");
        memory.upgrade(bare(false));
        let error = failed(&memory, &first);
        assert!(error.contains("compaction"), "{error}");
        assert_eq!(found(&memory, "secret-a"), ["kept a/1"]);

        memory.upgrade(bare(true));
        rewrite(&memory, "a", &second);
        assert_eq!(found(&memory, "secret-a"), [""; 0], "{}", first.rewrite);
    }
}

/// A rewrite that cannot decide a copy drops it: the copy could hold what the rewrite looks for.
/// The journal says how many. The jar itself holds no such event, so its rewrite is done.
#[test]
fn a_copy_the_rewrite_cannot_decide_is_dropped() {
    let memory = jars();
    label(&memory, "a", &["secret-a", "plain"]);
    compact(&memory, "a");
    let journal = memory.journal_len();
    rewrite(&memory, "a", &explode("secret-a", "x1"));
    assert_eq!(sum(&memory, "Shelf", "all").heard, ["a: 1 plain"]);
    assert_eq!(sum(&memory, "Each", "a").heard, ["a: 1 plain"]);
    let dropped: Vec<_> = memory
        .journal_since(journal)
        .into_iter()
        .filter_map(|entry| match entry {
            JournalEntry::RecallDropped { object, count } => Some((object, count)),
            _ => None,
        })
        .collect();
    assert_eq!(dropped, [("Test.view:Each/a".into(), 1), ("Test.view:Shelf/all".into(), 1)]);
}

/// A key on a build that does not know the rewrite answers "not yet", so the recall waits for the
/// build that does, and is never dead-lettered.
#[test]
fn a_recall_waits_for_a_build_that_knows_the_rewrite() {
    let newer = || builder::<1>(Build::default()).rewrite::<Renamed>().build().unwrap();
    let memory = memory(newer());
    memory.set_limits(Limits { max_attempts: 1, ..Limits::default() }).unwrap();
    label(&memory, "a", &["secret-a"]);
    compact(&memory, "a");
    memory
        .rewrite(
            &jar("a"),
            &RewriteRequest { rewrite: "Renamed".into(), ..relabel("secret-a", "r1") },
        )
        .unwrap();
    // The jar's alarms send the recall; the keys are on the older build.
    for _ in 0..5 {
        memory.alarm(&jar("a")).unwrap();
    }
    memory.upgrade(model(Build::default()));
    for _ in 0..5 {
        let _ = memory.alarm(&shelf());
    }
    assert_ne!(count(&memory, &shelf(), "gesta_inbox"), 0);
    memory.upgrade(newer());
    memory.settle().unwrap();
    assert_eq!(memory.dead_letters(&jar("a")).unwrap(), []);
    assert_eq!(found(&memory, "secret-a"), [""; 0]);
}

/// [`jars::Relabel`], under another name.
struct Renamed;

impl gesta_core::Rewrite for Renamed {
    const NAME: &'static str = "Renamed";
    type Of = Jar;
    type Input = jars::Word;

    fn rewrite(
        event: &gesta_core::Stored<'_, Jar>,
        input: &jars::Word,
    ) -> gesta_core::Rewritten<Jarred> {
        <jars::Relabel as gesta_core::Rewrite>::rewrite(event, input)
    }
}

// ---------------------------------------------------------------------------------------------
// Crashes and faults.
// ---------------------------------------------------------------------------------------------

/// A compacted jar with archived inboxes, its rewrite and then its delete accepted, and nothing
/// after that run. `*` becomes `***`, so a copy rewritten twice reads `*********`.
fn recalling(then: Option<RewriteRequest>) -> Memory {
    let memory = jars();
    let limits = Limits { archive_keep: 2, segment_rows: 4, compact_rows: 3, ..small() };
    memory.set_limits(limits).unwrap();
    label(&memory, "a", &["*", "plain", "*"].repeat(3));
    label(&memory, "b", &["*"; 3]);
    memory.settle().unwrap();
    memory.compact(&jar("a")).unwrap();
    memory.settle().unwrap();
    label(&memory, "a", &["*"]);
    let first = relabel("*", "r1");
    memory.rewrite(&jar("a"), then.as_ref().unwrap_or(&first)).unwrap();
    memory
}

fn outcome(memory: &Memory) -> Json {
    let sinks: Vec<_> =
        memory.sink("Copies").into_iter().map(|e| json!([e.key, e.event])).collect();
    let kept: Vec<_> =
        memory.kept(&stream("a")).into_iter().map(|e| json!([e.seq, e.payload])).collect();
    let blank = |target: &Address, table: &str, column: &str| {
        let sql = format!("SELECT COUNT(*) FROM {table} WHERE {column} IS NOT NULL");
        memory.object_query(target, &sql).map(|rows| rows[0][0].as_u64()).unwrap_or_default()
    };
    json!({
        "jar": held(memory, "a"),
        "shelf": sum(memory, "Shelf", "all"),
        "each": sum(memory, "Each", "a"),
        "rows": table(memory, "rows", "a"),
        "b": table(memory, "rows", "b"),
        "sinks": sinks,
        "kept": kept,
        "input": blank(&shelf(), "gesta_recalls", "input").unwrap_or(0),
        "holders": count(memory, &jar("a"), "gesta_holders"),
        "violations": memory.inbox_violations().unwrap(),
        "dead": memory.dead_letters(&jar("a")).unwrap().len(),
        "pending": memory.pending().unwrap(),
    })
}

const SHARDS: usize = 4;

/// Crash before and after each step of the recall that `shard` takes.
fn crash_every_step(then: fn() -> Option<RewriteRequest>, shard: usize) {
    let calm = recalling(then());
    let start = calm.steps();
    calm.settle().unwrap();
    let (steps, expected) = (calm.steps() - start, outcome(&calm));
    assert_eq!(expected["violations"], json!([]));
    assert_eq!((&expected["pending"], &expected["input"]), (&json!(0), &json!(0)));
    if then().is_none() {
        let mut rows = ["***", "plain", "***"].repeat(3);
        rows.push("***");
        let labels = expected["rows"].as_array().unwrap().iter().map(|row| row[2].as_str());
        assert_eq!(labels.map(Option::unwrap).collect::<Vec<_>>(), rows);
    }
    println!("{} crashed runs over {steps} steps, in {SHARDS} shards", 2 * steps);
    for step in (shard..steps).step_by(SHARDS) {
        for crash in [Crash::Before, Crash::After] {
            let memory = recalling(then());
            memory.crash_at(memory.steps() + step, crash);
            memory.settle().unwrap();
            assert_eq!(outcome(&memory), expected, "{crash:?} step {step}");
        }
    }
}

macro_rules! shards {
    ($($(#[$doc:meta])* $name:ident: $then:expr;)+) => {$(
        $(#[$doc])*
        mod $name {
            #[test]
            fn shard_0() {
                super::crash_every_step($then, 0);
            }

            #[test]
            fn shard_1() {
                super::crash_every_step($then, 1);
            }

            #[test]
            fn shard_2() {
                super::crash_every_step($then, 2);
            }

            #[test]
            fn shard_3() {
                super::crash_every_step($then, 3);
            }
        }
    )+};
}

shards! {
    /// Crashing around every step of a rewrite with a recall (each holder told, each key's
    /// copies, each archived segment, the refolds) changes each copy exactly once.
    a_crash_at_any_step_of_a_recall_converges: || None;
    /// The same of a delete.
    a_crash_at_any_step_of_a_deletes_recall_converges: || Some(crate::delete("d1"));
}

/// Failed deliveries, lost acknowledgements and a failing archive only delay a recall: no copy is
/// missed, and none is rewritten twice.
#[test]
fn a_recall_converges_through_faults() {
    for then in [None, Some(delete("d1"))] {
        let calm = recalling(then.clone());
        calm.settle().unwrap();
        let expected = outcome(&calm);
        for seed in 1..=15 {
            let memory = recalling(then.clone());
            memory.set_faults(Faults {
                fail_delivery: 0.3,
                lose_ack: 0.3,
                seed,
                ..Faults::default()
            });
            memory.set_archive_faults(ArchiveFaults {
                fail_put: 0.2,
                lose_put: 0.2,
                fail_get: 0.3,
                corrupt_get: 0.2,
                fail_delete: 0.3,
                lose_delete: 0.3,
                seed,
            });
            memory.settle().unwrap();
            memory.set_archive_faults(ArchiveFaults::default());
            assert_eq!(outcome(&memory), expected, "seed {seed}, {then:?}");
        }
    }
}
