//! Rewriting history (M18): the storage it needs, then rewrites of an instance.

mod close;
mod notes;

use std::collections::BTreeMap;

use gesta_core::{Address, directory::Shape};
use gesta_core::{
    Control, DROPPED_KIND, Json, Mark, Message, SendMeta, StoredEvent, sealed::SEALED,
};
use gesta_host::watch::{Cursor, Frame, Mode};
use gesta_host::{
    CommandResponse, DeadLetter, DomainExt, Hold, HostError, InstanceRead, MergeStep, Note,
    REWRITING_RETRY, ReadAnswer, Revealed, RewriteRequest, RewriteResponse, RewriteStep, RunState,
    RunStatus, SealKeys, Sender, reveal::Answer,
};
use gesta_host::{HistoryEntry, Object, SCHEMA_VERSION, SqlConn};
use gesta_memory::{
    ArchiveFaults, Bounds, Crash, Explorer, Faults, JournalEntry, Limits, Memory, SqliteConn, Story,
};
use notes::{
    Erase, Explode, Ledger, Noted, Redact, Word, copier, delete, done, erase, explode, heard,
    janitor, later, ledger, model, model_before_rewrites, model_deletable, model_projected,
    model_with_digest, model_with_janitor, model_with_redact_reshaped, model_with_sweeper,
    model_with_words, note, notes, pair, projected, redact, rows, seal, shred, small_segments,
    stream, sweeper, take_notes, texts,
};
use serde_json::json;

// ---------------------------------------------------------------------------------------------
// Storage: schema v8, the segment index, the garbage queue.
// ---------------------------------------------------------------------------------------------

/// Objects written before M18 gain a floor and a count of rewrites, both 0, and the tables
/// schema 8 added to groups they hold (the archive's). The groups new in schema 8 (rewrites,
/// heard) wait for their first write.
#[test]
fn the_schema_8_upgrade_adds_the_floor_the_rewrite_count_and_the_tables_of_groups_held() {
    let model = std::sync::Arc::new(model());
    let db = SqliteConn::open_in_memory().unwrap();
    let name = model.object_name(&ledger("a"));
    let object = Object::from_name(model.clone(), &name).unwrap();
    object.handle(&db, &note("1", "one"), 1_000).unwrap();
    // An object made before groups held every table: its archive's segments among them.
    object.ensure_table(&db, "gesta_segments").unwrap();
    // What schema 7 wrote: none of the tables schema 8 added.
    for statement in [
        "DROP INDEX gesta_held_route",
        "DROP INDEX gesta_segments_unsealed",
        "ALTER TABLE gesta_meta DROP COLUMN floor",
        "ALTER TABLE gesta_meta DROP COLUMN rewrites",
        "DROP TABLE IF EXISTS gesta_rewrites",
        "DROP TABLE IF EXISTS gesta_rewrite_changes",
        "DROP TABLE IF EXISTS gesta_rewrite_reached",
        "DROP TABLE gesta_garbage",
        "DROP TABLE gesta_segment_sources",
        "UPDATE gesta_meta SET schema = 7",
    ] {
        db.exec(statement, &[]).unwrap();
    }

    let object = Object::from_name(model, &name).unwrap();
    object.handle(&db, &note("2", "two"), 2_000).unwrap();
    let meta = db.query("SELECT schema, version, floor, rewrites FROM gesta_meta", &[]).unwrap();
    assert_eq!(rows(meta), [[json!(SCHEMA_VERSION), json!(2), json!(0), json!(0)]]);
    let tables = db
        .query(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('gesta_rewrites',
             'gesta_rewrite_changes', 'gesta_garbage', 'gesta_segment_sources',
             'gesta_rewrite_pending', 'gesta_rewrite_pass', 'gesta_rewritten_at') ORDER BY name",
            &[],
        )
        .unwrap();
    assert_eq!(rows(tables), [[json!("gesta_garbage")], [json!("gesta_segment_sources")]]);
    let indexes = db
        .query(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name IN
             ('gesta_held_route', 'gesta_segments_unsealed', 'gesta_garbage_at') ORDER BY name",
            &[],
        )
        .unwrap();
    assert_eq!(
        rows(indexes),
        [
            [json!("gesta_garbage_at")],
            [json!("gesta_held_route")],
            [json!("gesta_segments_unsealed")],
        ]
    );
}

/// A view key's inbox segment records, for each source it holds, the lowest and highest `seq`:
/// a rewrite of a source looks only in the segments that may hold its events. An aggregate's
/// events segments hold one source, the aggregate itself, and record nothing.
#[test]
fn inbox_segments_index_the_seqs_of_each_source_they_hold() {
    let memory = Memory::new(model());
    memory.set_limits(small_segments()).unwrap();
    take_notes(&memory, &["a", "b"], 24);

    let segments = memory.segments(&notes()).unwrap();
    assert!(segments.len() >= 3, "{} inbox segments", segments.len());
    let history = memory.history(&notes()).unwrap();
    let mut expected: Vec<Vec<serde_json::Value>> = Vec::new();
    for segment in &segments {
        let mut held: BTreeMap<String, (u64, u64)> = BTreeMap::new();
        let inside =
            |entry: &&HistoryEntry| (segment.first..=segment.last).contains(&entry.position);
        for entry in history.iter().filter(inside) {
            let (low, high) = held.entry(entry.source.to_string()).or_insert((u64::MAX, 0));
            (*low, *high) = ((*low).min(entry.event.seq), (*high).max(entry.event.seq));
        }
        for (source, (low, high)) in held {
            expected.push(vec![
                json!("inbox"),
                json!(segment.first),
                json!(source),
                json!(low),
                json!(high),
            ]);
        }
    }
    let index = memory
        .object_query(
            &notes(),
            "SELECT log, first, source, low, high FROM gesta_segment_sources ORDER BY first, source",
        )
        .unwrap();
    assert_eq!(rows(index), expected);

    assert!(!memory.segments(&ledger("a")).unwrap().is_empty());
    let own = memory.object_query(&ledger("a"), "SELECT * FROM gesta_segment_sources").unwrap();
    assert!(own.is_empty(), "{own:?}");
}

/// Archive keys no segment references any more, put there by another writer for these tests.
const GARBAGE: [&str; 3] = ["Test/old/events-1.jsonl", "Test/old/events-2.jsonl", "Test/gone"];

/// A ledger with sealed segments, and three keys queued for deletion in its garbage (the last
/// one never written): its alarm is due.
fn queued_garbage() -> Memory {
    let memory = Memory::new(model());
    memory.set_limits(small_segments()).unwrap();
    take_notes(&memory, &["a"], 30);
    for key in &GARBAGE[..2] {
        memory.archive_put(key, key.as_bytes().to_vec());
    }
    for key in GARBAGE {
        let queue = format!("INSERT INTO gesta_garbage (key, at, attempts) VALUES ('{key}', 0, 0)");
        memory.object_query(&ledger("a"), &queue).unwrap();
    }
    let job = "INSERT INTO gesta_jobs (name, due_at) VALUES ('garbage', 0)";
    memory.object_query(&ledger("a"), job).unwrap();
    memory
}

/// The archive keys `memory` should hold once its garbage is collected: the sealed segments.
fn sealed(memory: &Memory) -> Vec<String> {
    let mut keys: Vec<String> = [ledger("a"), notes()]
        .iter()
        .flat_map(|target| memory.segments(target).unwrap())
        .map(|segment| segment.key)
        .collect();
    keys.sort();
    keys
}

fn assert_collected(memory: &Memory) {
    assert_eq!(memory.archive_keys(), sealed(memory));
    let queued = memory.object_query(&ledger("a"), "SELECT key FROM gesta_garbage").unwrap();
    assert!(queued.is_empty(), "{:?}", rows(queued));
    let job = "SELECT name FROM gesta_jobs WHERE name = 'garbage'";
    assert!(memory.object_query(&ledger("a"), job).unwrap().is_empty());
}

#[test]
fn queued_garbage_is_deleted_from_the_archive_and_a_key_already_gone_is_collected_too() {
    let memory = queued_garbage();
    assert_eq!(memory.archive_keys().len(), sealed(&memory).len() + 2);
    memory.alarm(&ledger("a")).unwrap();
    memory.settle().unwrap();
    assert_collected(&memory);
}

/// A failed delete keeps its row and is retried later; a delete whose answer was lost is
/// retried too, and finds the key gone. Nothing else in the archive is touched.
#[test]
fn garbage_is_collected_through_failed_and_lost_deletes() {
    let memory = queued_garbage();
    memory.set_archive_faults(ArchiveFaults {
        fail_delete: 0.4,
        lose_delete: 0.4,
        seed: 7,
        ..ArchiveFaults::default()
    });
    memory.alarm(&ledger("a")).unwrap();
    // A failure backs off: the row waits, and the alarm comes back for it.
    let waiting = memory.object_query(&ledger("a"), "SELECT key FROM gesta_garbage").unwrap();
    assert!(!waiting.is_empty(), "every delete went through at the first try");
    memory.settle().unwrap();
    assert_collected(&memory);
}

/// Crashing before and after every step of collecting (each plan, delete and removal)
/// converges: every queued key is deleted, and no row is removed before its delete succeeds.
#[test]
fn a_crash_at_any_step_of_collecting_garbage_converges() {
    let calm = queued_garbage();
    let start = calm.steps();
    calm.alarm(&ledger("a")).unwrap();
    calm.settle().unwrap();
    let steps = calm.steps() - start;
    assert!(steps >= 3 * GARBAGE.len(), "{steps} steps");
    println!("{} crashed runs over {steps} steps", 2 * steps);
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let memory = queued_garbage();
            memory.crash_at(memory.steps() + step, crash);
            memory.alarm(&ledger("a")).unwrap();
            memory.settle().unwrap();
            assert_collected(&memory);
        }
    }
}

/// Garbage is collected by the object that queued it, whatever its kind: a view key too.
#[test]
fn a_view_key_collects_its_own_garbage() {
    let memory = queued_garbage();
    let target: Address = notes();
    memory.archive_put("Test/view/inbox-1.jsonl", b"old".to_vec());
    let queue =
        "INSERT INTO gesta_garbage (key, at, attempts) VALUES ('Test/view/inbox-1.jsonl', 0, 0)";
    memory.object_query(&target, queue).unwrap();
    memory
        .object_query(&target, "INSERT INTO gesta_jobs (name, due_at) VALUES ('garbage', 0)")
        .unwrap();
    memory.alarm(&target).unwrap();
    memory.alarm(&ledger("a")).unwrap();
    memory.settle().unwrap();
    assert_collected(&memory);
}

/// The explorer runs each step of collecting garbage as a step of its own: under every schedule
/// within one deviation and one crash, every queued key is deleted and its row removed.
#[test]
fn garbage_is_collected_under_every_schedule_with_a_crash() {
    let explored = Explorer::new(model())
        .limits(Limits { directory: Shape { depth: 0, leaf: 256 }, ..small_segments() })
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 1, depth: 300 })
        .check(|memory| {
            let keys = memory.archive_keys();
            if !keys.is_empty() {
                return Err(format!("archive keys {keys:?}"));
            }
            let queued = memory
                .object_query(&ledger("a"), "SELECT key FROM gesta_garbage")
                .map_err(|e| e.to_string())?;
            if !queued.is_empty() {
                return Err(format!("still queued: {:?}", rows(queued)));
            }
            Ok(())
        })
        .explore(|world| {
            world.send(&ledger("a"), &note("1", "one")).unwrap();
            let memory = world.memory();
            for key in &GARBAGE[..2] {
                memory.archive_put(key, key.as_bytes().to_vec());
            }
            memory.ensure_table(&ledger("a"), "gesta_garbage").unwrap();
            for key in GARBAGE {
                let queue =
                    format!("INSERT INTO gesta_garbage (key, at, attempts) VALUES ('{key}', 0, 0)");
                memory.object_query(&ledger("a"), &queue).unwrap();
            }
            let job = "INSERT INTO gesta_jobs (name, due_at) VALUES ('garbage', 0)";
            memory.object_query(&ledger("a"), job).unwrap();
            world.send(&ledger("a"), &note("2", "two")).unwrap();
        })
        .unwrap();
    println!("garbage: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}

// ---------------------------------------------------------------------------------------------
// The instance: local history.
// ---------------------------------------------------------------------------------------------

/// Ledger `a` with four notes, two of them holding "secret".
fn four_notes() -> Memory {
    let memory = Memory::new(model());
    for (n, text) in ["one", "two secret", "three", "four secret"].iter().enumerate() {
        memory.send(&ledger("a"), &note(&n.to_string(), text)).unwrap();
    }
    memory.settle().unwrap();
    memory
}

/// A short history, all local, is rewritten within the request: each event kept, replaced or
/// dropped in its place, then the state folded again from what is left.
#[test]
fn a_rewrite_replaces_and_drops_events_in_place_and_folds_the_state_again() {
    let memory = four_notes();
    let before = memory.events(&stream("a")).unwrap();

    let receipt = done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    assert_eq!(
        (&receipt.stream, receipt.rewrite_id.as_str(), receipt.changed),
        (&stream("a"), "r1", 2)
    );
    assert_eq!(
        texts(&memory, "a"),
        [json!("one"), json!("two ***"), json!("three"), json!("four ***")]
    );
    let after = memory.events(&stream("a")).unwrap();
    for (old, new) in before.iter().zip(&after) {
        assert_eq!((old.seq, &old.meta), (new.seq, &new.meta), "an event keeps its place and meta");
    }
    assert_eq!((&before[0], &before[2]), (&after[0], &after[2]), "kept events are untouched");

    let receipt = done(memory.rewrite(&ledger("a"), &erase("three", "r2")).unwrap());
    assert_eq!(receipt.changed, 1);
    let erased = &memory.events(&stream("a")).unwrap()[2];
    assert!(erased.is_dropped());
    assert_eq!(
        (erased.kind.as_str(), erased.rev, &erased.payload),
        (DROPPED_KIND, 0, &json!(null))
    );
    assert_eq!((erased.seq, &erased.meta), (before[2].seq, &before[2].meta));

    // Three notes are left; the version stays, and the next command follows it.
    let snapshot = memory.read(&ledger("a")).unwrap();
    assert_eq!((snapshot.state, snapshot.version), (json!(3), 4));
    memory.send(&ledger("a"), &note("5", "five")).unwrap();
    let snapshot = memory.read(&ledger("a")).unwrap();
    assert_eq!((snapshot.state, snapshot.version), (json!(4), 5));
}

/// Handlers leave right rows alone, so running a rewrite again changes nothing. A resend of an
/// id answers what the id answered; the id with another rewrite is refused.
#[test]
fn a_rewrite_run_again_changes_nothing_and_a_resend_of_its_id_answers_the_same() {
    let memory = four_notes();
    let first = done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    assert_eq!(first.changed, 2);
    assert_eq!(done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap()), first);
    assert_eq!(done(memory.rewrite(&ledger("a"), &redact("secret", "r2")).unwrap()).changed, 0);
    // Only a rewrite that changed something folds the state again.
    let meta = memory.object_query(&ledger("a"), "SELECT rewrites FROM gesta_meta").unwrap();
    assert_eq!(rows(meta), [[json!(1)]]);
    let reused = memory.rewrite(&ledger("a"), &erase("secret", "r1")).unwrap();
    assert_eq!(reused, RewriteResponse::RewriteIdReused { id: "r1".into() });
    assert_eq!(texts(&memory, "a")[1], json!("two ***"));
}

/// The input is blanked once a rewrite is done: what it looked for is not kept. A resend of
/// the id is then known by the rewrite's name alone.
#[test]
fn the_input_is_blanked_once_the_rewrite_is_done_and_a_resend_is_known_by_its_name() {
    let memory = four_notes();
    let receipt = done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    let stored = memory
        .object_query(
            &ledger("a"),
            "SELECT rewrite, input, fingerprint, state, changed FROM gesta_rewrites",
        )
        .unwrap();
    assert_eq!(
        rows(stored),
        [[json!("Redact"), json!(null), json!(null), json!("done"), json!(2)]]
    );
    let kept: Vec<String> = memory
        .find("secret")
        .unwrap()
        .into_iter()
        .filter(|at| at.contains("gesta_rewrites"))
        .collect();
    assert!(kept.is_empty(), "the input is kept in {kept:?}");
    assert_eq!(done(memory.rewrite(&ledger("a"), &redact("anything", "r1")).unwrap()), receipt);
    let reused = memory.rewrite(&ledger("a"), &erase("secret", "r1")).unwrap();
    assert_eq!(reused, RewriteResponse::RewriteIdReused { id: "r1".into() });
}

#[test]
fn unknown_rewrites_bad_input_and_reserved_ids_are_refused_before_anything_is_stored() {
    let memory = four_notes();
    let refused = |request: RewriteRequest| memory.rewrite(&ledger("a"), &request).unwrap_err();
    let unknown = RewriteRequest { rewrite: "Nope".into(), ..redact("secret", "r1") };
    assert_eq!(refused(unknown).status(), 400);
    let bad = RewriteRequest { input: json!({ "word": 7 }), ..redact("secret", "r1") };
    assert_eq!(refused(bad).status(), 400);
    let delete = RewriteRequest {
        rewrite: gesta_core::DELETE_REWRITE.into(),
        input: json!(null),
        id: "d1".into(),
    };
    assert_eq!(refused(delete).status(), 400, "a ledger is not deletable");
    assert_eq!(refused(redact("secret", "~mine")).status(), 400);
    let tables = memory.tables().unwrap();
    assert!(!tables["Test.agg:Ledger/a"].contains("gesta_rewrites"), "{tables:?}");
    assert_eq!(texts(&memory, "a")[1], json!("two secret"));
}

/// An instance never written has no history to rewrite: done at once, and nothing is stored.
#[test]
fn an_instance_never_written_is_rewritten_at_once_without_creating_storage() {
    let memory = Memory::new(model());
    let receipt = done(memory.rewrite(&ledger("z"), &redact("secret", "r1")).unwrap());
    assert_eq!((receipt.changed, &receipt.stream), (0, &stream("z")));
    let tables = memory.object_query(&ledger("z"), "SELECT name FROM sqlite_master").unwrap();
    assert!(tables.is_empty(), "{:?}", rows(tables));
}

/// A history longer than a page is rewritten by the instance's alarm, a page a step. The request
/// answers accepted, with its progress; a resend once it settled answers the receipt.
#[test]
fn a_history_longer_than_a_page_is_rewritten_in_the_background_a_page_at_a_time() {
    let memory = Memory::new(model());
    memory
        .set_limits(Limits { archive_keep: 1_000, segment_rows: 4, ..Limits::default() })
        .unwrap();
    for n in 0..10 {
        let text = if n % 3 == 0 { "a secret" } else { "plain" };
        memory.send(&ledger("a"), &note(&n.to_string(), text)).unwrap();
    }
    memory.settle().unwrap();

    let accepted = memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    let RewriteResponse::Accepted { progress } = accepted else { panic!("{accepted:?}") };
    assert_eq!((progress.state.as_str(), progress.through, progress.changed), ("running", 10, 0));
    assert_eq!(memory.read(&ledger("a")).unwrap().version, 10);
    // While it runs its input is kept, so the id with another input is refused.
    let reused = memory.rewrite(&ledger("a"), &redact("plain", "r1")).unwrap();
    assert_eq!(reused, RewriteResponse::RewriteIdReused { id: "r1".into() });
    let again = memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    assert!(matches!(again, RewriteResponse::Accepted { .. }), "{again:?}");
    memory.settle().unwrap();

    let receipt = done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    assert_eq!(receipt.changed, 4);
    let secrets: Vec<usize> = texts(&memory, "a")
        .iter()
        .enumerate()
        .filter(|(_, text)| text.as_str().is_some_and(|text| text.contains("secret")))
        .map(|(n, _)| n)
        .collect();
    assert!(secrets.is_empty(), "notes {secrets:?} still hold the secret");
    let meta =
        memory.object_query(&ledger("a"), "SELECT version, rewrites FROM gesta_meta").unwrap();
    assert_eq!(rows(meta), [[json!(10), json!(1)]]);
    let left = memory.object_query(&ledger("a"), "SELECT seq FROM gesta_rewrite_changes").unwrap();
    assert!(left.is_empty(), "{:?}", rows(left));
}

// ---------------------------------------------------------------------------------------------
// Sealing what was stored plain.
// ---------------------------------------------------------------------------------------------

fn opened(memory: &Memory, value: &Json) -> Answer {
    memory.reveal(std::slice::from_ref(value)).unwrap().remove(0)
}

/// The subject a stored sealed value names.
fn sealed_to(value: &Json) -> &Json {
    &value[SEALED]["to"]
}

const OWN: &str = "o:Test.agg:Ledger/a";

/// A replacement's plain values are sealed as a command's are: here under the ledger's own
/// subject, whose key the rewrite makes. Each box opens to the note it replaced, and nothing in
/// the ledger holds the note in plain any more.
#[test]
fn a_rewrite_seals_notes_stored_plain_under_the_ledgers_own_subject() {
    let memory = four_notes();
    let receipt = done(memory.rewrite(&ledger("a"), &seal("secret", None, "s1")).unwrap());
    assert_eq!(receipt.changed, 2);
    let texts = texts(&memory, "a");
    assert_eq!((&texts[0], &texts[2]), (&json!("one"), &json!("three")));
    for (n, plain) in [(1, "two secret"), (3, "four secret")] {
        assert_eq!(sealed_to(&texts[n]), &json!(OWN));
        assert_eq!(opened(&memory, &texts[n]), Ok(Revealed::Value(json!(plain))));
    }
    let stored = memory.object_query(&ledger("a"), "SELECT payload FROM gesta_events").unwrap();
    assert!(!format!("{:?}", rows(stored)).contains("secret"));
    // Sealed notes are kept by a second run: it changes nothing.
    let again = done(memory.rewrite(&ledger("a"), &seal("secret", None, "s2")).unwrap());
    assert_eq!(again.changed, 0);
}

/// Sealing under a named subject needs its key from the key object: the platform fetches it
/// before the rewrite's transaction, inline as in the background.
#[test]
fn a_rewrite_seals_under_a_named_subject_whose_key_it_fetches_first() {
    let memory = four_notes();
    done(memory.rewrite(&ledger("a"), &seal("secret", Some("ann"), "s1")).unwrap());
    let stored = texts(&memory, "a");
    for (n, plain) in [(1, "two secret"), (3, "four secret")] {
        assert_eq!(sealed_to(&stored[n]), &json!("s:ann"));
        assert_eq!(opened(&memory, &stored[n]), Ok(Revealed::Value(json!(plain))));
    }

    let memory = Memory::new(model());
    memory
        .set_limits(Limits { archive_keep: 1_000, segment_rows: 4, ..Limits::default() })
        .unwrap();
    for n in 0..10 {
        let text = if n % 3 == 0 { format!("secret {n}") } else { format!("plain {n}") };
        memory.send(&ledger("a"), &note(&n.to_string(), &text)).unwrap();
    }
    memory.settle().unwrap();
    let accepted = memory.rewrite(&ledger("a"), &seal("secret", Some("bo"), "s1")).unwrap();
    assert!(matches!(accepted, RewriteResponse::Accepted { .. }), "{accepted:?}");
    memory.settle().unwrap();
    assert_eq!(
        done(memory.rewrite(&ledger("a"), &seal("secret", Some("bo"), "s1")).unwrap()).changed,
        4
    );
    let texts = texts(&memory, "a");
    for n in [0, 3, 6, 9] {
        assert_eq!(sealed_to(&texts[n]), &json!("s:bo"));
        let plain = format!("secret {n}");
        assert_eq!(opened(&memory, &texts[n]), Ok(Revealed::Value(json!(plain))));
    }
}

/// A value sealed under a subject that was forgotten is sealed under a key made for it and
/// dropped at once: the box is stored and never opens, and the subject stays forgotten. So it
/// is for a named subject and for the ledger's own.
#[test]
fn sealing_under_a_forgotten_subject_stores_a_box_that_never_opens() {
    let memory = four_notes();
    memory.forget("ann").unwrap();
    done(memory.rewrite(&ledger("a"), &seal("two", Some("ann"), "s1")).unwrap());
    let sealed = texts(&memory, "a")[1].clone();
    assert_eq!(sealed_to(&sealed), &json!("s:ann"));
    assert_eq!(opened(&memory, &sealed), Ok(Revealed::Forgotten));
    assert!(memory.forgotten("ann").unwrap());

    memory.send(&ledger("a"), &shred("shred-1")).unwrap();
    memory.settle().unwrap();
    done(memory.rewrite(&ledger("a"), &seal("four", None, "s2")).unwrap());
    let sealed = texts(&memory, "a")[3].clone();
    assert_eq!(sealed_to(&sealed), &json!(OWN));
    assert_eq!(opened(&memory, &sealed), Ok(Revealed::Forgotten));
    let keys = memory
        .object_query(&ledger("a"), "SELECT subject, wrapped IS NULL FROM gesta_keys")
        .unwrap();
    assert_eq!(rows(keys), [[json!(OWN), json!(1)]], "only the tombstone is kept");
}

// ---------------------------------------------------------------------------------------------
// The hold.
// ---------------------------------------------------------------------------------------------

/// Pages of four rows, one page an alarm: a rewrite of ten notes takes several alarms.
fn slow_pages() -> Limits {
    Limits { archive_keep: 1_000, segment_rows: 4, refold_pages: 1, ..Limits::default() }
}

/// Ten notes in ledger `a`, four of them secret.
fn ten_notes(memory: &Memory) {
    for n in 0..10 {
        let text = if n % 3 == 0 { format!("secret {n}") } else { format!("plain {n}") };
        memory.send(&ledger("a"), &note(&n.to_string(), &text)).unwrap();
    }
}

/// Ledger `a` with ten notes, delivered, and a rewrite of them accepted and not yet run.
fn rewriting() -> Memory {
    let memory = Memory::new(model());
    memory.set_limits(slow_pages()).unwrap();
    ten_notes(&memory);
    memory.settle().unwrap();
    accepted(&memory);
    memory
}

fn accepted(memory: &Memory) {
    let answer = memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    assert!(matches!(answer, RewriteResponse::Accepted { .. }), "{answer:?}");
}

fn is_done(memory: &Memory) -> bool {
    let answer = memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    matches!(answer, RewriteResponse::Done { .. })
}

/// Refused as an instance that rewrites refuses: 503, sent again in five seconds, without
/// counting an attempt.
fn refused(error: HostError) {
    assert_eq!((error.status(), error.defer()), (503, Some(REWRITING_RETRY)), "{error}");
    assert!(error.to_string().contains("rewriting"), "{error}");
}

/// While a ledger rewrites, commands, records and other rewrites are refused with a retryable
/// 503, and reads answer the state as it was. A resend of a command it accepted before still
/// answers its receipt.
#[test]
fn a_rewriting_ledger_refuses_writes_with_503_and_answers_reads_as_they_were() {
    let memory = rewriting();
    refused(memory.send(&ledger("a"), &note("late", "late")).unwrap_err());
    let meta = SendMeta { command_id: "rec".into(), ..SendMeta::default() };
    let recorded = json!({"type": "Noted", "text": "recorded"});
    refused(memory.record(&stream("a"), std::slice::from_ref(&recorded), &meta).unwrap_err());
    refused(memory.rewrite(&ledger("a"), &erase("plain", "r2")).unwrap_err());
    let resent = memory.send(&ledger("a"), &note("0", "secret 0")).unwrap();
    assert!(matches!(resent, CommandResponse::Accepted { .. }), "{resent:?}");
    let read = memory.read(&ledger("a")).unwrap();
    assert_eq!((read.state, read.version), (json!(10), 10));

    memory.settle().unwrap();
    memory.send(&ledger("a"), &note("late", "late")).unwrap();
    memory.record(&stream("a"), &[recorded], &meta).unwrap();
    assert_eq!(memory.read(&ledger("a")).unwrap().version, 12);
}

/// A policy's command to a rewriting ledger is deferred without counting an attempt, and
/// applied once the rewrite is done.
#[test]
fn a_policys_command_to_a_rewriting_ledger_waits_without_counting_an_attempt() {
    let memory = rewriting();
    memory.send(&ledger("src"), &note("c", "copied")).unwrap();
    memory.alarm(&ledger("src")).unwrap();
    memory.alarm(&copier()).unwrap();
    let attempts = memory.object_query(&copier(), "SELECT attempts FROM gesta_outbox").unwrap();
    assert_eq!(rows(attempts), [[json!(0)]], "deferred, not failed");
    assert_eq!(memory.read(&ledger("a")).unwrap().version, 10);

    memory.settle().unwrap();
    assert_eq!(memory.read(&ledger("a")).unwrap().version, 11);
    assert!(memory.dead_letters(&copier()).unwrap().is_empty());
}

/// A decision that involves a rewriting ledger is refused with a retryable 503, whether the
/// ledger is its primary (`a` sorts before `b`) or a participant (`0` sorts before `a`).
#[test]
fn a_decision_involving_a_rewriting_ledger_is_refused_with_503() {
    let memory = rewriting();
    refused(memory.decide(&pair("p-1", "a", "b", "both")).unwrap_err());
    refused(memory.decide(&pair("p-2", "0", "a", "both")).unwrap_err());
    assert!(memory.intents().unwrap().is_empty());
    assert!(memory.decisions().unwrap().is_empty());

    memory.settle().unwrap();
    memory.decide(&pair("p-1", "a", "b", "both")).unwrap();
    memory.decide(&pair("p-2", "0", "a", "both")).unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.read(&ledger("a")).unwrap().version, 12);
}

/// While a ledger rewrites, its drain holds back every delivery of its events: the view hears of
/// none until the rewrite is done, then of all of them. (The ledger is live first: a new
/// instance's events wait at the source for the view's barrier.)
#[test]
fn the_drain_holds_back_a_rewriting_ledgers_events() {
    let memory = Memory::new(model());
    memory.set_limits(slow_pages()).unwrap();
    ten_notes(&memory);
    memory.settle().unwrap();
    for n in 10..14 {
        memory.send(&ledger("a"), &note(&n.to_string(), &format!("secret {n}"))).unwrap();
    }
    accepted(&memory);
    let heard = |memory: &Memory| memory.read(&notes()).unwrap().version;
    // A Worker's alarm follows the jobs: a drain job due for held lanes would wake it at once,
    // plan nothing and wake again.
    let drain = |memory: &Memory| {
        let job = "SELECT COUNT(*) FROM gesta_jobs WHERE name = 'drain'";
        rows(memory.object_query(&ledger("a"), job).unwrap())
    };
    let mut alarms = 0;
    while !is_done(&memory) {
        memory.alarm(&ledger("a")).unwrap();
        assert_eq!(heard(&memory), 10, "the view heard of an event during the rewrite");
        if !is_done(&memory) {
            assert_eq!(drain(&memory), [[json!(0)]], "a drain job for held lanes only");
        }
        alarms += 1;
        assert!(alarms < 20, "the rewrite never ends");
    }
    assert!(alarms > 1, "{alarms}");
    assert_eq!(drain(&memory), [[json!(1)]], "the end of the hold makes the drain due");
    memory.settle().unwrap();
    assert_eq!(heard(&memory), 14);
}

/// A participant that starts rewriting between its read and its prepare refuses the prepare: a
/// part decided against its old history is never recorded during the rewrite.
#[test]
fn a_participant_that_starts_rewriting_after_its_read_refuses_the_prepare() {
    const NOW: u64 = 1_767_225_600_000;
    let model = std::sync::Arc::new(model());
    let a = Object::from_name(model.clone(), "Test.agg:Ledger/a").unwrap();
    let b = Object::from_name(model, "Test.agg:Ledger/b").unwrap().with_limits(slow_pages());
    let at_a = SqliteConn::open_in_memory().unwrap();
    let at_b = SqliteConn::open_in_memory().unwrap();
    for n in 0..10 {
        b.handle(&at_b, &note(&n.to_string(), "secret"), NOW).unwrap();
    }
    let ReadAnswer::Read { state, version, hlc } = b.decision_read(&at_b, NOW).unwrap().value
    else {
        panic!("b is held");
    };
    let reads = [InstanceRead { object: "Test.agg:Ledger/b".into(), state, version, hlc }];
    let keys = SealKeys::default();
    let started = b.rewrite(&at_b, &redact("secret", "r1"), &keys, NOW).unwrap().value;
    assert!(matches!(started, RewriteResponse::Accepted { .. }), "{started:?}");
    let request = pair("p-1", "a", "b", "both");
    let held = a.hold_decision(&at_a, &request, Some(&reads), Sender::Client(&keys), NOW);
    let Hold::Planned(plan) = held.unwrap().value else { panic!("not planned") };
    for prepare in plan.prepares() {
        refused(b.prepare_decision(&at_b, &prepare, NOW).unwrap_err());
    }
}

/// A committed decision's outcomes keep moving while its primary rewrites, so its participants
/// are not held for the length of the rewrite.
#[test]
fn a_rewriting_primary_still_sends_its_decisions_outcomes() {
    let memory = Memory::new(model());
    memory.set_limits(slow_pages()).unwrap();
    ten_notes(&memory);
    memory.settle().unwrap();
    memory.decide(&pair("p-1", "a", "b", "both")).unwrap();
    assert_eq!(memory.intents().unwrap().len(), 1, "b waits for its outcome");
    accepted(&memory);
    memory.alarm(&ledger("a")).unwrap();
    assert!(memory.intents().unwrap().is_empty(), "b heard its outcome");
    assert_eq!(memory.read(&ledger("b")).unwrap().version, 1);
    assert!(!is_done(&memory), "the rewrite took more than one alarm");
    let lane = "SELECT COUNT(*) FROM gesta_outbox
                WHERE lane = 'Test.view:Notes/all' AND body LIKE '{\"type\":\"event\"%'";
    let waiting = rows(memory.object_query(&ledger("a"), lane).unwrap());
    assert_eq!(waiting, [[json!(1)]], "a's part was held back");
}

// ---------------------------------------------------------------------------------------------
// Archived segments.
// ---------------------------------------------------------------------------------------------

/// Twenty-five notes in ledger `a`, settled under small segments: notes 1–10 and 11–20 archived,
/// 21–25 local. Notes 3 and 23 are secret, so one segment and the local tail hold a secret.
fn archived_notes() -> Memory {
    let memory = Memory::new(model());
    memory.set_limits(small_segments()).unwrap();
    for n in 1..=25 {
        let text = if n == 3 || n == 23 { format!("secret {n}") } else { format!("plain {n}") };
        memory.send(&ledger("a"), &note(&n.to_string(), &text)).unwrap();
    }
    memory.settle().unwrap();
    let ranges: Vec<_> =
        memory.segments(&ledger("a")).unwrap().iter().map(|s| (s.first, s.last)).collect();
    assert_eq!(ranges, [(1, 10), (11, 20)]);
    memory
}

/// Where Memory holds `needle` for ledger `a`: its tables, and its segments in the archive.
fn ledger_holds(memory: &Memory, needle: &str) -> Vec<String> {
    let segments = memory.segments(&ledger("a")).unwrap();
    let prefix = segments[0].key.rsplit_once('/').unwrap().0.to_string();
    let found = memory.find(needle).unwrap();
    found
        .into_iter()
        .filter(|at| {
            at.starts_with("Test.agg:Ledger/a ") || at.starts_with(&format!("archive {prefix}"))
        })
        .collect()
}

/// A rewrite writes each archived segment it changes under the segment's next generation, swaps
/// the new key in, and queues the old one, which the garbage job deletes. A segment it does not
/// change keeps its key, and a second run writes nothing.
#[test]
fn a_rewrite_writes_each_changed_segment_as_a_new_generation_and_deletes_the_old_one() {
    let memory = archived_notes();
    let before = memory.segments(&ledger("a")).unwrap();
    assert!(!ledger_holds(&memory, "secret").is_empty());
    let accepted = memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    assert!(matches!(accepted, RewriteResponse::Accepted { .. }), "{accepted:?}");
    memory.settle().unwrap();
    let receipt = done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    assert_eq!(receipt.changed, 2);

    let after = memory.segments(&ledger("a")).unwrap();
    assert_eq!(after[0].key, gesta_host::archive::next_generation(&before[0].key));
    assert!(after[0].key.ends_with(".g1.jsonl"), "{}", after[0].key);
    assert_eq!(after[1], before[1], "a segment with nothing to change is left alone");
    let keys = memory.archive_keys();
    assert!(!keys.contains(&before[0].key), "the old generation is deleted");
    assert!(keys.contains(&after[0].key));
    assert_eq!(texts(&memory, "a")[2], json!("*** 3"));
    assert_eq!(texts(&memory, "a")[22], json!("*** 23"));
    assert_eq!(ledger_holds(&memory, "secret"), Vec::<String>::new());
    assert_eq!(
        rows(memory.object_query(&ledger("a"), "SELECT key FROM gesta_garbage").unwrap()).len(),
        0
    );

    let writes = memory.archive_writes();
    memory.rewrite(&ledger("a"), &redact("secret", "r2")).unwrap();
    memory.settle().unwrap();
    assert_eq!(done(memory.rewrite(&ledger("a"), &redact("secret", "r2")).unwrap()).changed, 0);
    assert_eq!(memory.segments(&ledger("a")).unwrap(), after);
    assert_eq!(memory.archive_writes(), writes, "a second run writes nothing");
}

/// The rows of a segment the rewrite does not change stay as they were, byte for byte: only the
/// changed lines of a new generation differ.
#[test]
fn a_new_generation_keeps_every_unchanged_row_byte_for_byte() {
    let memory = archived_notes();
    let before = memory.segments(&ledger("a")).unwrap();
    let old = memory.archive_get(&before[0].key).unwrap();
    memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    memory.settle().unwrap();
    let after = memory.segments(&ledger("a")).unwrap();
    let new = memory.archive_get(&after[0].key).unwrap();
    assert_eq!((after[0].count, after[0].bytes), (before[0].count, new.len() as u64));
    assert_eq!(after[0].sha256, gesta_host::archive::sha256_hex(&new));
    let lines = |bytes: &[u8]| -> Vec<Vec<u8>> {
        bytes.split(|b| *b == b'\n').map(<[u8]>::to_vec).collect()
    };
    let (old, new) = (lines(&old), lines(&new));
    assert_eq!(old.len(), new.len());
    let differ: Vec<usize> = (0..old.len()).filter(|&n| old[n] != new[n]).collect();
    assert_eq!(differ, [3], "the header and every row but note 3's are unchanged");
}

/// A segment left pending by a write that failed is sealed before the rewrite reads anything
/// (`waiting`), and archiving during the rewrite seals only rows the rewrite has passed, so a
/// pending segment never holds a row the rewrite changes.
#[test]
fn a_rewrite_waits_for_a_pending_segment_and_archiving_seals_only_what_it_has_passed() {
    let memory = Memory::new(model());
    memory
        .set_limits(Limits {
            archive_keep: 2,
            segment_rows: 4,
            refold_pages: 1,
            max_attempts: 1_000,
            ..Limits::default()
        })
        .unwrap();
    memory.set_archive_faults(ArchiveFaults { fail_put: 1.0, ..ArchiveFaults::default() });
    // Secrets only past the first segment: the rewrite passes it without writing anything,
    // and goes on to the local rows while every write fails.
    for n in 1..=12 {
        let secret = n % 2 == 0 && n > 4;
        let text = if secret { format!("secret {n}") } else { format!("plain {n}") };
        memory.send(&ledger("a"), &note(&n.to_string(), &text)).unwrap();
    }
    memory.alarm(&ledger("a")).unwrap();
    let pending = "SELECT first, last FROM gesta_segments WHERE sealed = 0";
    assert_eq!(rows(memory.object_query(&ledger("a"), pending).unwrap()), [[json!(1), json!(4)]]);

    let answer = memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    let RewriteResponse::Accepted { progress } = answer else { panic!("{answer:?}") };
    assert_eq!(progress.state, "waiting");
    // The write keeps failing: the rewrite waits, and nothing is rewritten.
    for _ in 0..3 {
        memory.advance(30_000);
        memory.alarm(&ledger("a")).unwrap();
    }
    assert_eq!(texts(&memory, "a")[5], json!("secret 6"));

    // Once the segment is sealed the rewrite runs, while every write of a segment fails: each
    // alarm tries to archive what the rewrite has passed, then rewrites a page.
    memory.set_archive_faults(ArchiveFaults::default());
    memory.advance(30_000);
    memory.alarm(&ledger("a")).unwrap();
    assert_eq!(rows(memory.object_query(&ledger("a"), pending).unwrap()), Vec::<Vec<Json>>::new());
    memory.set_archive_faults(ArchiveFaults { fail_put: 1.0, ..ArchiveFaults::default() });
    for _ in 0..12 {
        memory.advance(30_000);
        memory.alarm(&ledger("a")).unwrap();
    }
    memory.set_archive_faults(ArchiveFaults::default());
    memory.settle().unwrap();
    let receipt = done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    assert_eq!(receipt.changed, 4);
    assert!(texts(&memory, "a").iter().all(|text| !text.to_string().contains("secret")));
    assert_eq!(ledger_holds(&memory, "secret"), Vec::<String>::new());
    // Archiving caught up with what the rewrite passed: two whole segments, two rows kept.
    let ranges: Vec<_> =
        memory.segments(&ledger("a")).unwrap().iter().map(|s| (s.first, s.last)).collect();
    assert_eq!(ranges, [(1, 4), (5, 8)]);
}

// ---------------------------------------------------------------------------------------------
// Copies at the source: deliveries not yet sent, held rows, dead letters.
// ---------------------------------------------------------------------------------------------

/// Where ledger `a`'s own tables hold `needle`.
fn ledger_tables_hold(memory: &Memory, needle: &str) -> Vec<String> {
    let found = memory.find(needle).unwrap();
    found.into_iter().filter(|at| at.starts_with("Test.agg:Ledger/a ")).collect()
}

/// Alarms on ledger `a` until its rewrite `r1` has ended, and nothing else.
fn rewrite_alone(memory: &Memory) {
    let running = |memory: &Memory| {
        let answer = memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
        matches!(answer, RewriteResponse::Accepted { .. })
    };
    let mut alarms = 0;
    while running(memory) {
        memory.alarm(&ledger("a")).unwrap();
        alarms += 1;
        assert!(alarms < 50, "the rewrite never ends");
    }
}

/// Deliveries waiting in the outbox when the rewrite began are rewritten before the drain
/// resumes: the view hears only the new versions.
#[test]
fn deliveries_not_yet_sent_carry_the_rewritten_events() {
    let memory = Memory::new(model());
    memory.set_limits(slow_pages()).unwrap();
    ten_notes(&memory);
    memory.settle().unwrap();
    // More than a page (four rows) of copies.
    for n in 10..18 {
        memory.send(&ledger("a"), &note(&n.to_string(), &format!("secret {n}"))).unwrap();
    }
    assert!(
        ledger_tables_hold(&memory, "secret 1").contains(&"Test.agg:Ledger/a gesta_outbox".into())
    );
    accepted(&memory);
    rewrite_alone(&memory);
    assert_eq!(ledger_tables_hold(&memory, "secret"), Vec::<String>::new());
    memory.settle().unwrap();
    let heard: Vec<String> = serde_json::from_value(memory.read(&notes()).unwrap().state).unwrap();
    let expected: Vec<String> = (10..18).map(|n| format!("*** {n}")).collect();
    assert_eq!(heard[10..], expected);
}

/// A new instance's deliveries held at the source until its directory leaf passes the barrier
/// are rewritten in place, and released as rewritten.
#[test]
fn held_deliveries_of_a_new_instance_carry_the_rewritten_events() {
    let memory = Memory::new(model());
    ten_notes(&memory);
    let held = "SELECT COUNT(*) FROM gesta_held";
    assert_eq!(rows(memory.object_query(&ledger("a"), held).unwrap()), [[json!(10)]]);
    memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    rewrite_alone(&memory);
    assert_eq!(rows(memory.object_query(&ledger("a"), held).unwrap()), [[json!(10)]]);
    assert_eq!(ledger_tables_hold(&memory, "secret"), Vec::<String>::new());
    memory.settle().unwrap();
    let heard: Vec<String> = serde_json::from_value(memory.read(&notes()).unwrap().state).unwrap();
    assert_eq!(
        heard,
        [
            "*** 0", "plain 1", "plain 2", "*** 3", "plain 4", "plain 5", "*** 6", "plain 7",
            "plain 8", "*** 9"
        ]
    );
    assert_eq!(memory.find("secret").unwrap(), Vec::<String>::new());
}

/// A delivery dead-lettered at the source keeps no plain copy of what the rewrite changed.
#[test]
fn dead_letters_carry_the_rewritten_events() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { max_attempts: 1, ..slow_pages() }).unwrap();
    take_notes(&memory, &["a"], 2);
    memory.set_fault_targets(["Test.view:Notes"]);
    memory.set_faults(Faults { fail_delivery: 1.0, ..Faults::default() });
    for n in 10..13 {
        memory.send(&ledger("a"), &note(&n.to_string(), &format!("secret {n}"))).unwrap();
    }
    memory.settle().unwrap();
    // Each event, and the `Skipped` sent in its place, which the faults also fail.
    let before = memory.dead_letters(&ledger("a")).unwrap().len();
    assert_eq!(before, 6);
    assert!(ledger_tables_hold(&memory, "secret").contains(&"Test.agg:Ledger/a gesta_dead".into()));
    memory.set_faults(Faults::default());
    memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    rewrite_alone(&memory);
    assert_eq!(ledger_tables_hold(&memory, "secret"), Vec::<String>::new());
    let dead = memory.dead_letters(&ledger("a")).unwrap();
    assert_eq!(dead.len(), before, "the dead letters stay, rewritten");
}

// ---------------------------------------------------------------------------------------------
// Failure.
// ---------------------------------------------------------------------------------------------

/// The failure every resend of `r1` answers.
fn failed(memory: &Memory, request: &RewriteRequest) -> (String, u64) {
    match memory.rewrite(&ledger("a"), request).unwrap() {
        RewriteResponse::Failed { error, changed } => (error, changed),
        other => panic!("not failed: {other:?}"),
    }
}

/// A rewrite stops at the first page holding an event it cannot rewrite: here a replacement
/// that would reach another key of a view keyed by the note's first word. Pages before it stay
/// rewritten, the copies and the refold still run, the hold ends, and every resend of the id
/// answers the same failure.
#[test]
fn a_rewrite_that_moves_an_event_fails_there_and_keeps_what_it_rewrote() {
    let memory = Memory::new(model_with_words());
    memory.set_limits(slow_pages()).unwrap();
    // Not settled: a new instance's deliveries wait at the source, copies of every note.
    for n in 0..12 {
        let text = if n == 9 { "secret 9".to_string() } else { format!("a secret {n}") };
        memory.send(&ledger("a"), &note(&n.to_string(), &text)).unwrap();
    }
    accepted(&memory);
    rewrite_alone(&memory);
    let (error, changed) = failed(&memory, &redact("secret", "r1"));
    assert_eq!(changed, 8, "the two pages before the one holding note 9");
    assert!(error.contains("moves event 10 of Ledger/a"), "{error}");
    let stored = texts(&memory, "a");
    assert_eq!(
        (&stored[7], &stored[8], &stored[9]),
        (&json!("a *** 7"), &json!("a secret 8"), &json!("secret 9"))
    );
    assert_eq!(failed(&memory, &redact("secret", "r1")), (error, changed));
    // The refold ran, and the copies of what changed were rewritten.
    let rewrites = "SELECT rewrites FROM gesta_meta";
    assert_eq!(rows(memory.object_query(&ledger("a"), rewrites).unwrap()), [[json!(1)]]);
    memory.settle().unwrap();
    let heard: Vec<String> = serde_json::from_value(memory.read(&notes()).unwrap().state).unwrap();
    assert_eq!((&*heard[7], &*heard[8], &*heard[9]), ("a *** 7", "a secret 8", "secret 9"));
    let accepted = memory.send(&ledger("a"), &note("12", "after")).unwrap();
    assert!(matches!(accepted, CommandResponse::Accepted { .. }), "the hold ended: {accepted:?}");
}

/// A replacement over `max_value_bytes` stops the rewrite; one that runs inside the request
/// answers the failure at once.
#[test]
fn a_replacement_over_the_value_cap_fails_the_rewrite() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { max_value_bytes: 80, ..Limits::default() }).unwrap();
    ten_notes(&memory);
    memory.settle().unwrap();
    let (error, changed) = failed(&memory, &seal("secret", None, "r1"));
    assert_eq!(changed, 0);
    assert!(error.contains("80"), "{error}");
    assert_eq!(texts(&memory, "a")[0], json!("secret 0"));
    let accepted = memory.send(&ledger("a"), &note("10", "after")).unwrap();
    assert!(matches!(accepted, CommandResponse::Accepted { .. }), "{accepted:?}");
}

/// A handler that panics in the background fails the rewrite: it would panic the same way at
/// every retry, holding the instance for good.
#[test]
fn a_handler_that_panics_in_the_background_fails_the_rewrite_and_ends_the_hold() {
    let memory = Memory::new(model());
    memory.set_limits(slow_pages()).unwrap();
    ten_notes(&memory);
    memory.settle().unwrap();
    let answer = memory.rewrite(&ledger("a"), &explode("secret", "r1")).unwrap();
    assert!(matches!(answer, RewriteResponse::Accepted { .. }), "{answer:?}");
    memory.settle().unwrap();
    let (error, changed) = failed(&memory, &explode("secret", "r1"));
    assert_eq!(changed, 0);
    assert!(error.contains("panicked") && error.contains("a note holds secret"), "{error}");
    let accepted = memory.send(&ledger("a"), &note("10", "after")).unwrap();
    assert!(matches!(accepted, CommandResponse::Accepted { .. }), "{accepted:?}");
}

/// A handler that panics while the rewrite runs inside the request answers 500, and nothing is
/// recorded: not even the rewrite's tables, no hold.
#[test]
fn a_handler_that_panics_inside_the_request_answers_500_and_records_nothing() {
    let memory = Memory::new(model());
    ten_notes(&memory);
    memory.settle().unwrap();
    let error = memory.rewrite(&ledger("a"), &explode("secret", "r1")).unwrap_err();
    assert_eq!(error.status(), 500, "{error}");
    let tables = memory.tables().unwrap();
    assert!(!tables["Test.agg:Ledger/a"].contains("gesta_rewrites"), "{tables:?}");
    let accepted = memory.send(&ledger("a"), &note("10", "after")).unwrap();
    assert!(matches!(accepted, CommandResponse::Accepted { .. }), "{accepted:?}");
}

// ---------------------------------------------------------------------------------------------
// Delete.
// ---------------------------------------------------------------------------------------------

/// One value of ledger `a`'s tables.
fn ledger_value(memory: &Memory, sql: &str) -> Json {
    rows(memory.object_query(&ledger("a"), sql).unwrap()).remove(0).remove(0)
}

/// A delete drops every event below a floor: no rows, no segments (each deleted from the
/// archive), the state back to `initial()`, receipts blanked, timers gone, the ledger's own subject
/// forgotten. The version is kept, and the history reads as dropped events up to the floor.
#[test]
fn a_delete_drops_every_event_below_a_floor_and_keeps_the_version() {
    let memory = Memory::new(model_deletable());
    memory.set_limits(small_segments()).unwrap();
    for n in 1..=24 {
        memory.send(&ledger("a"), &note(&n.to_string(), &format!("plain {n}"))).unwrap();
    }
    memory.send(&ledger("a"), &later("25", "too late")).unwrap();
    // A note sealed under the ledger's own subject, so it has a key to forget.
    memory.rewrite(&ledger("a"), &seal("plain 7", None, "s1")).unwrap();
    memory.settle().unwrap();
    assert_eq!(
        done(memory.rewrite(&ledger("a"), &seal("plain 7", None, "s1")).unwrap()).changed,
        1
    );
    let segments = memory.segments(&ledger("a")).unwrap();
    assert_eq!(segments.len(), 2);

    let answer = memory.rewrite(&ledger("a"), &delete("d1")).unwrap();
    assert!(matches!(answer, RewriteResponse::Accepted { .. }), "{answer:?}");
    memory.settle().unwrap();
    assert_eq!(done(memory.rewrite(&ledger("a"), &delete("d1")).unwrap()).changed, 25);

    assert_eq!(memory.segments(&ledger("a")).unwrap(), []);
    let keys = memory.archive_keys();
    assert!(segments.iter().all(|segment| !keys.contains(&segment.key)), "{keys:?}");
    assert_eq!(ledger_value(&memory, "SELECT COUNT(*) FROM gesta_events"), json!(0));
    let blanked = "SELECT COUNT(*) FROM gesta_receipts
         WHERE fingerprint = '' AND reply = 'null' AND token = '' AND parts = ''";
    assert_eq!(ledger_value(&memory, blanked), json!(25), "only the command ids are left");
    assert_eq!(ledger_value(&memory, "SELECT COUNT(*) FROM gesta_receipts"), json!(25));
    assert_eq!(ledger_value(&memory, "SELECT floor FROM gesta_meta"), json!(25));
    let timers = "SELECT COUNT(*) FROM gesta_outbox WHERE lane LIKE '~timer:%'";
    assert_eq!(ledger_value(&memory, timers), json!(0));
    let own = "SELECT wrapped IS NULL AND forgotten_at IS NOT NULL FROM gesta_keys";
    assert_eq!(ledger_value(&memory, own), json!(1), "the own subject is forgotten");
    assert_eq!(texts(&memory, "a"), vec![Json::Null; 25]);
    assert_eq!(ledger_tables_hold(&memory, "plain"), Vec::<String>::new());
    let read = memory.read(&ledger("a")).unwrap();
    assert_eq!((read.state, read.version), (json!(0), 25));

    // The timer is gone; a later command starts from `initial()` at the version.
    memory.advance(120_000);
    memory.settle().unwrap();
    assert_eq!(memory.read(&ledger("a")).unwrap().version, 25, "the timer never fired");
    let resent = memory.send(&ledger("a"), &note("1", "plain 1")).unwrap_err();
    assert!(matches!(resent, HostError::ReceiptDeleted { .. }), "{resent:?}");
    memory.send(&ledger("a"), &note("26", "again")).unwrap();
    let read = memory.read(&ledger("a")).unwrap();
    assert_eq!((read.state, read.version), (json!(1), 26));
    assert_eq!(texts(&memory, "a")[25], json!("again"));
}

/// A delete reaches every view key its events reached: each copy of a deleted event becomes a
/// dropped event in place, in the key's tables and in its archived inbox segments (a new
/// generation of each), and the key refolds without them. Other sources' events are untouched,
/// and no segment generation is left behind.
#[test]
fn a_delete_drops_its_events_at_every_key_they_reached() {
    let memory = Memory::new(model_deletable());
    memory.set_limits(small_segments()).unwrap();
    for n in 1..=24 {
        let (id, text) =
            if n % 4 == 0 { ("b", format!("kept {n}")) } else { ("a", format!("gone {n}")) };
        memory.send(&ledger(id), &note(&n.to_string(), &text)).unwrap();
    }
    memory.settle().unwrap();
    assert!(!memory.segments(&notes()).unwrap().is_empty(), "the key archived its inbox");
    let version = memory.read(&notes()).unwrap().version;

    memory.rewrite(&ledger("a"), &delete("d1")).unwrap();
    memory.settle().unwrap();
    assert_eq!(anywhere(&memory, "gone "), Vec::<String>::new());
    let read = memory.read(&notes()).unwrap();
    let kept: Vec<String> = (1..=24).filter(|n| n % 4 == 0).map(|n| format!("kept {n}")).collect();
    assert_eq!((read.state, read.version), (json!(kept), version));
    let sealed: Vec<String> =
        memory.segments(&notes()).unwrap().into_iter().map(|segment| segment.key).collect();
    let mut archived = memory.archive_keys();
    archived.retain(|key| !memory.segments(&ledger("b")).unwrap().iter().any(|s| s.key == *key));
    let mut sealed = sealed;
    sealed.sort();
    archived.sort();
    assert_eq!(archived, sealed, "only the key's live generations are archived");
}

/// A delete of a ledger whose history fits one page runs inside the request.
#[test]
fn a_delete_that_fits_one_page_is_done_at_once() {
    let memory = Memory::new(model_deletable());
    ten_notes(&memory);
    memory.settle().unwrap();
    assert_eq!(done(memory.rewrite(&ledger("a"), &delete("d1")).unwrap()).changed, 10);
    assert_eq!(ledger_value(&memory, "SELECT floor FROM gesta_meta"), json!(10));
    assert_eq!(texts(&memory, "a"), vec![Json::Null; 10]);
}

/// Deliveries of deleted events not yet sent go as dropped events.
#[test]
fn deliveries_of_deleted_events_not_yet_sent_go_as_dropped_events() {
    let memory = Memory::new(model_deletable());
    memory.set_limits(slow_pages()).unwrap();
    ten_notes(&memory);
    memory.settle().unwrap();
    for n in 10..18 {
        memory.send(&ledger("a"), &note(&n.to_string(), &format!("secret {n}"))).unwrap();
    }
    memory.rewrite(&ledger("a"), &delete("d1")).unwrap();
    let mut alarms = 0;
    while !matches!(
        memory.rewrite(&ledger("a"), &delete("d1")).unwrap(),
        RewriteResponse::Done { .. }
    ) {
        memory.alarm(&ledger("a")).unwrap();
        alarms += 1;
        assert!(alarms < 50, "the delete never ends");
    }
    assert_eq!(ledger_tables_hold(&memory, "secret"), Vec::<String>::new());
    memory.settle().unwrap();
    assert_eq!(memory.find("secret 1").unwrap(), Vec::<String>::new());
    assert_eq!(memory.read(&notes()).unwrap().version, 18, "each dropped event keeps its place");
}

/// A delete archives nothing while it runs: whatever it would write is about to go.
#[test]
fn a_delete_writes_nothing_to_the_archive() {
    let memory = Memory::new(model_deletable());
    memory.set_limits(Limits { refold_pages: 1, ..small_segments() }).unwrap();
    for n in 1..=24 {
        memory.send(&ledger("a"), &note(&n.to_string(), &format!("plain {n}"))).unwrap();
    }
    let answer = memory.rewrite(&ledger("a"), &delete("d1")).unwrap();
    assert!(matches!(answer, RewriteResponse::Accepted { .. }), "{answer:?}");
    // The ledger's alarms alone: the view key archives its own inbox.
    let mut alarms = 0;
    while !matches!(
        memory.rewrite(&ledger("a"), &delete("d1")).unwrap(),
        RewriteResponse::Done { .. }
    ) {
        memory.alarm(&ledger("a")).unwrap();
        alarms += 1;
        assert!(alarms < 50, "the delete never ends");
    }
    assert!(alarms > 3, "{alarms}");
    assert_eq!(done(memory.rewrite(&ledger("a"), &delete("d1")).unwrap()).changed, 24);
    assert_eq!(memory.archive_writes(), 0);
}

// ---------------------------------------------------------------------------------------------
// Crashes.
// ---------------------------------------------------------------------------------------------

/// What a run leaves that a crash must not change: ledger `a`'s history, meta and segments, the
/// archive's keys (no generation left behind), the garbage left, the view, and the answer to
/// `request`.
fn outcome(memory: &Memory, request: &RewriteRequest) -> Json {
    let segments = |at: &Address| -> Vec<Json> {
        memory
            .segments(at)
            .unwrap()
            .iter()
            .map(|segment| json!([segment.first, segment.last, segment.key, segment.sha256]))
            .collect()
    };
    let query = |at: &Address, sql: &str| rows(memory.object_query(at, sql).unwrap());
    let mut keys = memory.archive_keys();
    keys.sort();
    let meta = "SELECT version, state, floor, rewrites FROM gesta_meta";
    json!({
        "texts": texts(memory, "a"),
        "meta": query(&ledger("a"), meta),
        "segments": segments(&ledger("a")),
        "keys": keys,
        "garbage": query(&ledger("a"), "SELECT key FROM gesta_garbage"),
        "view": memory.read(&notes()).unwrap().state,
        "view_meta": query(&notes(), "SELECT version, state, rewrites FROM gesta_meta"),
        "view_segments": segments(&notes()),
        "view_garbage": query(&notes(), "SELECT key FROM gesta_garbage"),
        "view_pending": query(&notes(), "SELECT * FROM gesta_rewrite_pending"),
        "covered": query(&notes(), "SELECT source, rewrite FROM gesta_rewritten_at"),
        "plain": anywhere(memory, "secret "),
        "answer": serde_json::to_value(memory.rewrite(&ledger("a"), request).unwrap()).unwrap(),
    })
}

/// Crash `scenario` before and after every background step it takes once accepted: each run
/// converges to the uncrashed outcome, which it returns.
fn crash_every_step(scenario: fn() -> Memory, request: &RewriteRequest) -> Json {
    let calm = scenario();
    let start = calm.steps();
    calm.settle().unwrap();
    let steps = calm.steps() - start;
    let expected = outcome(&calm, request);
    assert!(matches!(calm.rewrite(&ledger("a"), request).unwrap(), RewriteResponse::Done { .. }));
    println!("{} crashed runs over {steps} steps", 2 * steps);
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let memory = scenario();
            memory.crash_at(memory.steps() + step, crash);
            memory.settle().unwrap();
            assert_eq!(outcome(&memory, request), expected, "{crash:?} step {step}");
        }
    }
    expected
}

/// Twenty-five notes archived in two segments and the local tail, four more waiting in the
/// outbox, and a rewrite of the secret ones accepted.
fn rewriting_archived() -> Memory {
    let memory = archived_notes();
    for n in 26..30 {
        memory.send(&ledger("a"), &note(&n.to_string(), &format!("secret {n}"))).unwrap();
    }
    let answer = memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    assert!(matches!(answer, RewriteResponse::Accepted { .. }), "{answer:?}");
    memory
}

#[test]
fn crashes_around_every_step_of_a_rewrite_converge_to_the_uncrashed_result() {
    let calm = crash_every_step(rewriting_archived, &redact("secret", "r1"));
    assert_eq!(calm["plain"], json!([]), "the calm run left plain text");
}

/// The same history, every note secret, in a deletable ledger, and a delete accepted.
fn deleting_archived() -> Memory {
    let memory = Memory::new(model_deletable());
    memory.set_limits(small_segments()).unwrap();
    for n in 1..=25 {
        memory.send(&ledger("a"), &note(&n.to_string(), &format!("secret {n}"))).unwrap();
    }
    memory.settle().unwrap();
    for n in 26..30 {
        memory.send(&ledger("a"), &note(&n.to_string(), &format!("secret {n}"))).unwrap();
    }
    let answer = memory.rewrite(&ledger("a"), &delete("d1")).unwrap();
    assert!(matches!(answer, RewriteResponse::Accepted { .. }), "{answer:?}");
    memory
}

#[test]
fn crashes_around_every_step_of_a_delete_converge_to_the_uncrashed_result() {
    let calm = crash_every_step(deleting_archived, &delete("d1"));
    assert_eq!(calm["plain"], json!([]), "the calm run left plain text");
    assert_eq!(calm["view"], json!([]), "the key still shows deleted notes");
}

/// Archive faults (failed and lost writes, failed and corrupt reads, failed and lost deletes)
/// never leave a wrong history: a rewrite and a delete back off and retry (settling moves the
/// clock to each retry, so a run that met a fault ends later), and converge to their calm
/// outcome.
#[test]
fn archive_faults_are_retried_and_converge_to_the_calm_outcome() {
    let faults = |seed| ArchiveFaults {
        fail_put: 0.3,
        lose_put: 0.3,
        fail_get: 0.3,
        corrupt_get: 0.3,
        fail_delete: 0.3,
        lose_delete: 0.3,
        seed,
    };
    let scenarios: [(fn() -> Memory, RewriteRequest); 2] =
        [(rewriting_archived, redact("secret", "r1")), (deleting_archived, delete("d1"))];
    for (scenario, request) in scenarios {
        let calm = scenario();
        calm.settle().unwrap();
        let expected = outcome(&calm, &request);
        let mut retried = 0;
        for seed in 1..=8 {
            let memory = scenario();
            memory.set_archive_faults(faults(seed));
            memory.settle().unwrap();
            memory.set_archive_faults(ArchiveFaults::default());
            memory.settle().unwrap();
            assert_eq!(outcome(&memory, &request), expected, "seed {seed}");
            retried += usize::from(memory.now() > calm.now());
        }
        assert!(retried > 0, "no seed backed off ({})", request.rewrite);
        println!("{}: {retried} of 8 seeds backed off", request.rewrite);
    }
}

// ---------------------------------------------------------------------------------------------
// Retention.
// ---------------------------------------------------------------------------------------------

/// A finished rewrite's row is kept for the receipt retention window, so a resend inside it
/// gets the same answer, and pruned with the receipts once the window has passed.
#[test]
fn a_finished_rewrite_is_kept_for_the_retention_window_then_pruned() {
    let memory = Memory::new(model());
    ten_notes(&memory);
    memory.settle().unwrap();
    let retention = Limits::default().retention();
    memory.advance(retention / 2);
    let receipt = done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    let kept = "SELECT COUNT(*) FROM gesta_rewrites";
    // The notes' receipts expire first; the rewrite is kept.
    memory.advance(retention / 2 + 1_000);
    memory.settle().unwrap();
    assert_eq!(ledger_value(&memory, "SELECT COUNT(*) FROM gesta_receipts"), json!(0));
    assert_eq!(ledger_value(&memory, kept), json!(1));
    assert_eq!(done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap()), receipt);
    memory.advance(retention / 2);
    memory.settle().unwrap();
    assert_eq!(ledger_value(&memory, kept), json!(0));
    let jobs = "SELECT COUNT(*) FROM gesta_jobs WHERE name = 'prune'";
    assert_eq!(ledger_value(&memory, jobs), json!(0), "nothing left to prune");
    // With no prune job left, a rewrite's end schedules one.
    done(memory.rewrite(&ledger("a"), &redact("plain", "r2")).unwrap());
    memory.advance(retention + 1_000);
    memory.settle().unwrap();
    assert_eq!(ledger_value(&memory, kept), json!(0));
}

// ---------------------------------------------------------------------------------------------
// View keys: notices and patching.
// ---------------------------------------------------------------------------------------------

/// Where view key `Notes/all`'s tables hold `needle`.
fn notes_tables_hold(memory: &Memory, needle: &str) -> Vec<String> {
    let found = memory.find(needle).unwrap();
    found.into_iter().filter(|at| at.starts_with("Test.view:Notes/all ")).collect()
}

/// View key `Notes/all`'s inbox: each row's id, seq and text (`null` for a dropped event).
fn notes_inbox(memory: &Memory) -> Vec<Json> {
    let sql = "SELECT id, seq, event FROM gesta_inbox ORDER BY id";
    rows(memory.object_query(&notes(), sql).unwrap())
        .into_iter()
        .map(|row| {
            let event: Json = serde_json::from_str(row[2].as_str().unwrap()).unwrap();
            json!([row[0], row[1], event["payload"]["text"]])
        })
        .collect()
}

/// A view key that a changed event reached hears of the change and patches its copy in place:
/// each inbox row keeps its id and holds the new version.
#[test]
fn a_view_key_patches_its_inbox_rows_in_place() {
    let memory = Memory::new(model());
    ten_notes(&memory);
    memory.settle().unwrap();
    let before = notes_inbox(&memory);
    assert_eq!(before.len(), 10);
    done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    memory.settle().unwrap();
    let expected: Vec<Json> = before
        .iter()
        .map(|row| json!([row[0], row[1], row[2].as_str().unwrap().replace("secret", "***")]))
        .collect();
    assert_eq!(notes_inbox(&memory), expected);
}

/// Ledger `id`'s first event, and its new version with `text`.
fn first_and_rewritten(memory: &Memory, id: &str, text: &str) -> (StoredEvent, StoredEvent) {
    let old = memory.events(&stream(id)).unwrap().remove(0);
    let mut new = old.clone();
    new.payload["text"] = json!(text);
    (old, new)
}

/// Rewrite `r1`'s notice of `entries` of ledger `id`, the last it sends.
fn notice(id: &str, entries: Vec<StoredEvent>) -> Message {
    Message::Rewritten {
        source: stream(id),
        rewrite: "r1".into(),
        ordinal: 1,
        entries,
        dropped_through: None,
        done: true,
    }
}

/// Ledger `a`'s first event, waiting at `Notes/all` for ledger `b`'s first event.
fn parked_effect(memory: &Memory, effect: &StoredEvent) -> Message {
    let cause = memory.events(&stream("b")).unwrap().remove(0);
    let mark = Mark {
        target: Mark::view_target("Notes", "all"),
        source: stream("b"),
        seq: 1,
        hlc: cause.meta.stamp(),
    };
    Message::Event { source: stream("a"), event: effect.clone(), marks: vec![mark], group: None }
}

/// An event parked at a key (its cause not yet applied there) is patched where it waits, and
/// is applied as its new version once its cause comes.
#[test]
fn a_parked_event_is_patched_where_it_waits() {
    let memory = Memory::new(model());
    memory.send(&ledger("b"), &note("1", "the cause")).unwrap();
    memory.send(&ledger("a"), &note("2", "secret effect")).unwrap();
    let (old, new) = first_and_rewritten(&memory, "a", "*** effect");
    assert_eq!(memory.deliver(&notes(), &parked_effect(&memory, &old)).unwrap(), Note::Parked);
    assert_eq!(memory.deliver(&notes(), &notice("a", vec![new])).unwrap(), Note::Applied);
    assert_eq!(notes_tables_hold(&memory, "secret"), Vec::<String>::new());
    let cause = Message::Event {
        source: stream("b"),
        event: memory.events(&stream("b")).unwrap().remove(0),
        marks: Vec::new(),
        group: None,
    };
    assert_eq!(memory.deliver(&notes(), &cause).unwrap(), Note::Applied);
    let texts: Vec<Json> = notes_inbox(&memory).into_iter().map(|row| row[2].clone()).collect();
    assert_eq!(texts, [json!("the cause"), json!("*** effect")]);
}

/// An event a merging key buffered is patched in its buffer.
#[test]
fn a_buffered_event_is_patched_in_the_merge_buffer() {
    let memory = Memory::new(model());
    memory.send(&ledger("a"), &note("1", "secret 1")).unwrap();
    let (old, new) = first_and_rewritten(&memory, "a", "*** 1");
    let feed = Message::Control { control: Control::Feed { source: stream("a"), event: old } };
    assert_eq!(memory.deliver(&notes(), &feed).unwrap(), Note::Applied);
    assert_eq!(notes_tables_hold(&memory, "secret"), ["Test.view:Notes/all gesta_merge"]);
    assert_eq!(memory.deliver(&notes(), &notice("a", vec![new])).unwrap(), Note::Applied);
    assert_eq!(notes_tables_hold(&memory, "secret"), Vec::<String>::new());
    assert_eq!(notes_tables_hold(&memory, "*** 1"), ["Test.view:Notes/all gesta_merge"]);
}

/// An event a key dead-lettered (its cause was dead-lettered on its way) is patched in its
/// dead letter, so replaying it applies the new version.
#[test]
fn a_dead_lettered_event_is_patched_in_its_dead_letter() {
    let memory = Memory::new(model());
    memory.send(&ledger("b"), &note("1", "the cause")).unwrap();
    memory.send(&ledger("a"), &note("2", "secret effect")).unwrap();
    let (old, new) = first_and_rewritten(&memory, "a", "*** effect");
    assert_eq!(memory.deliver(&notes(), &parked_effect(&memory, &old)).unwrap(), Note::Parked);
    let skipped =
        Message::Skipped { source: stream("b"), seq: 1, error: "gone".into(), projection: None };
    memory.deliver(&notes(), &skipped).unwrap();
    assert_eq!(notes_tables_hold(&memory, "secret"), ["Test.view:Notes/all gesta_dead"]);
    assert_eq!(memory.deliver(&notes(), &notice("a", vec![new])).unwrap(), Note::Applied);
    assert_eq!(notes_tables_hold(&memory, "secret"), Vec::<String>::new());
    let dead = memory.dead_letters(&notes()).unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].message["event"]["payload"]["text"], json!("*** effect"));
}

/// The changes a page makes to one key go as several notices when one would pass the message
/// cap, each under it: the key hears every change, and nothing is dead-lettered.
#[test]
fn a_pages_notice_is_split_to_fit_the_message_cap() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { max_message_bytes: 1_500, ..slow_pages() }).unwrap();
    let pad = "x".repeat(300);
    for n in 0..8 {
        memory.send(&ledger("a"), &note(&n.to_string(), &format!("secret {n} {pad}"))).unwrap();
    }
    memory.settle().unwrap();
    let answer = memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    assert!(matches!(answer, RewriteResponse::Accepted { .. }), "{answer:?}");
    memory.settle().unwrap();
    assert_eq!(done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap()).changed, 8);
    assert_eq!(anywhere(&memory, "secret "), Vec::<String>::new());
    let expected: Vec<String> = (0..8).map(|n| format!("*** {n} {pad}")).collect();
    assert_eq!(memory.read(&notes()).unwrap().state, json!(expected));
    assert_eq!(memory.dead_letters(&notes()).unwrap().len(), 0);
}

/// A delete's notice drops the events it covers in the key's dead letters too, so a replay
/// applies a dropped event. A notice repeating a range already dropped changes nothing.
#[test]
fn a_deletes_notice_drops_its_range_in_dead_letters() {
    let memory = Memory::new(model_deletable());
    memory.send(&ledger("b"), &note("1", "the cause")).unwrap();
    memory.send(&ledger("a"), &note("2", "secret effect")).unwrap();
    let effect = memory.events(&stream("a")).unwrap().remove(0);
    assert_eq!(memory.deliver(&notes(), &parked_effect(&memory, &effect)).unwrap(), Note::Parked);
    let skipped =
        Message::Skipped { source: stream("b"), seq: 1, error: "gone".into(), projection: None };
    memory.deliver(&notes(), &skipped).unwrap();
    assert_eq!(notes_tables_hold(&memory, "secret"), ["Test.view:Notes/all gesta_dead"]);
    let drop = |through: u64| Message::Rewritten {
        source: stream("a"),
        rewrite: "d1".into(),
        ordinal: 1,
        entries: Vec::new(),
        dropped_through: Some(through),
        done: false,
    };
    assert_eq!(memory.deliver(&notes(), &drop(1)).unwrap(), Note::Applied);
    assert_eq!(notes_tables_hold(&memory, "secret"), Vec::<String>::new());
    let dead = memory.dead_letters(&notes()).unwrap();
    assert_eq!(dead[0].message["event"]["kind"], json!(DROPPED_KIND));
    assert_eq!(memory.deliver(&notes(), &drop(1)).unwrap(), Note::Applied);
    let heard = "SELECT dropped FROM gesta_rewrite_heard WHERE rewrite = 'd1'";
    assert_eq!(notes_value(&memory, heard), json!(1));
}

// ---------------------------------------------------------------------------------------------
// View keys: the pass.
// ---------------------------------------------------------------------------------------------

fn notes_value(memory: &Memory, sql: &str) -> Json {
    rows(memory.object_query(&notes(), sql).unwrap()).remove(0).remove(0)
}

/// A key refolds its state from its patched inbox in a pass of its own, a page at a time.
/// Reads answer the state as it was until the pass swaps the new one in; the swap counts the
/// rewrite, keeps the version and records that the key covered rewrite `r1` of ledger `a`.
#[test]
fn a_key_refolds_in_a_pass_and_reads_keep_the_old_state_until_the_swap() {
    let memory = Memory::new(model());
    memory.set_limits(slow_pages()).unwrap();
    ten_notes(&memory);
    memory.settle().unwrap();
    let old = memory.read(&notes()).unwrap();
    accepted(&memory);
    rewrite_alone(&memory);
    // The drain, due once the hold ends, delivers the notices.
    memory.alarm(&ledger("a")).unwrap();
    let rewrites = "SELECT rewrites FROM gesta_meta";
    let mut alarms = 0;
    while notes_value(&memory, rewrites) == json!(0) {
        assert_eq!(memory.read(&notes()).unwrap(), old, "a read saw the pass before its swap");
        memory.alarm(&notes()).unwrap();
        alarms += 1;
        assert!(alarms < 20, "the pass never swaps");
    }
    assert!(alarms > 1, "the pass took one alarm: {alarms}");
    let new = memory.read(&notes()).unwrap();
    assert_eq!(new.version, old.version);
    let expected: Vec<String> = (0..10)
        .map(|n| if n % 3 == 0 { format!("*** {n}") } else { format!("plain {n}") })
        .collect();
    assert_eq!(new.state, json!(expected));
    let covered = rows(
        memory.object_query(&notes(), "SELECT source, rewrite FROM gesta_rewritten_at").unwrap(),
    );
    assert_eq!(covered, [[json!("Ledger/a"), json!("r1")]]);
}

/// A notice heard while a pass runs joins the next pass: a patch to a row the pass had already
/// folded reaches the state. A rewrite counts as covered only once its last notice has come and
/// everything it patched is folded.
#[test]
fn a_notice_heard_during_a_pass_joins_the_next_one() {
    let memory = Memory::new(model());
    memory.set_limits(slow_pages()).unwrap();
    ten_notes(&memory);
    memory.settle().unwrap();
    let events = memory.events(&stream("a")).unwrap();
    let new = |n: usize| {
        let mut new = events[n].clone();
        new.payload["text"] = json!(format!("*** {n}"));
        new
    };
    let page = |entries: Vec<StoredEvent>, done: bool| Message::Rewritten {
        source: stream("a"),
        rewrite: "r1".into(),
        ordinal: 1,
        entries,
        dropped_through: None,
        done,
    };
    let covered = "SELECT COUNT(*) FROM gesta_rewritten_at";
    let rewrites = "SELECT rewrites FROM gesta_meta";
    memory.deliver(&notes(), &page(vec![new(0)], false)).unwrap();
    // The pass folds rows 1–4, then hears of row 4 (note 3), already folded.
    memory.alarm(&notes()).unwrap();
    assert_eq!(notes_value(&memory, rewrites), json!(0), "the pass is still running");
    memory.deliver(&notes(), &page(vec![new(3)], false)).unwrap();
    memory.settle().unwrap();
    assert_eq!(notes_value(&memory, rewrites), json!(2), "a second pass took the late notice");
    let state = memory.read(&notes()).unwrap().state;
    assert_eq!(state[0], json!("*** 0"));
    assert_eq!(state[3], json!("*** 3"));
    assert_eq!(notes_value(&memory, covered), json!(0), "r1 may still have more to say");
    memory.deliver(&notes(), &page(Vec::new(), true)).unwrap();
    assert_eq!(notes_value(&memory, covered), json!(1));
    assert_eq!(
        notes_value(&memory, rewrites),
        json!(2),
        "a last notice with nothing needs no pass"
    );
}

/// A pass whose view panics at a new version (a bug in `evolve`) gives up rather than retry
/// for good: the key keeps the state it had, the rewrite is not covered, and a later notice
/// tries again.
#[test]
fn a_pass_that_panics_gives_up_and_keeps_the_state_it_had() {
    let memory = Memory::new(model());
    ten_notes(&memory);
    memory.settle().unwrap();
    let old = memory.read(&notes()).unwrap();
    let (_, mut boom) = first_and_rewritten(&memory, "a", "boom");
    memory.deliver(&notes(), &notice("a", vec![boom.clone()])).unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.read(&notes()).unwrap(), old);
    assert_eq!(notes_value(&memory, "SELECT COUNT(*) FROM gesta_rewritten_at"), json!(0));
    assert_eq!(
        notes_value(&memory, "SELECT COUNT(*) FROM gesta_jobs WHERE name = 'rewrite'"),
        json!(0)
    );
    boom.payload["text"] = json!("*** 0");
    let again = Message::Rewritten {
        source: stream("a"),
        rewrite: "r2".into(),
        ordinal: 2,
        entries: vec![boom],
        dropped_through: None,
        done: true,
    };
    memory.deliver(&notes(), &again).unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.read(&notes()).unwrap().state[0], json!("*** 0"));
}

// ---------------------------------------------------------------------------------------------
// View keys: archived inbox segments.
// ---------------------------------------------------------------------------------------------

/// Where Memory holds `needle`, anywhere: every object's tables and the archive.
fn anywhere(memory: &Memory, needle: &str) -> Vec<String> {
    memory.find(needle).unwrap()
}

/// A view key whose copies of the changed events are archived rewrites those segments: each
/// becomes its next generation, the old one is deleted, and nothing anywhere holds the old text.
/// A segment with nothing to change is left alone.
#[test]
fn a_view_key_rewrites_its_archived_inbox_segments() {
    let memory = archived_notes();
    let ranges: Vec<_> =
        memory.segments(&notes()).unwrap().iter().map(|s| (s.first, s.last)).collect();
    assert_eq!(ranges, [(1, 10), (11, 20)]);
    assert!(anywhere(&memory, "secret 3").iter().any(|at| at.starts_with("archive ")));
    memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    memory.settle().unwrap();
    assert!(is_done(&memory));
    assert_eq!(anywhere(&memory, "secret 3"), Vec::<String>::new());
    assert_eq!(anywhere(&memory, "secret 23"), Vec::<String>::new());
    let generations: Vec<u32> = memory
        .segments(&notes())
        .unwrap()
        .iter()
        .map(|s| gesta_host::archive::generation(&s.key))
        .collect();
    assert_eq!(generations, [1, 0]);
    let mut sealed: Vec<String> = [ledger("a"), notes()]
        .iter()
        .flat_map(|at| memory.segments(at).unwrap())
        .map(|s| s.key)
        .collect();
    sealed.sort();
    assert_eq!(memory.archive_keys(), sealed, "a generation left behind");
    let state = memory.read(&notes()).unwrap().state;
    assert_eq!(state[2], json!("*** 3"));
    assert_eq!(state[22], json!("*** 23"));
}

/// A notice that patches a row of a segment planned and not yet sealed plans that segment again
/// from the patched rows: the seal of the write planned before is ignored, and the segment
/// archived holds the new version.
#[test]
fn a_patch_inside_a_planned_segment_plans_it_again() {
    const NOW: u64 = 1_767_225_600_000;
    let model = std::sync::Arc::new(model());
    let ledger_a = Object::from_name(model.clone(), "Test.agg:Ledger/a").unwrap();
    let at_ledger = SqliteConn::open_in_memory().unwrap();
    for n in 1..=15 {
        let text = if n == 3 { "secret 3".to_string() } else { format!("plain {n}") };
        ledger_a.handle(&at_ledger, &note(&n.to_string(), &text), NOW).unwrap();
    }
    let events = ledger_a.events(&at_ledger, 0, 100).unwrap();
    let key =
        Object::from_name(model, "Test.view:Notes/all").unwrap().with_limits(small_segments());
    let at_key = SqliteConn::open_in_memory().unwrap();
    for event in &events {
        let delivery = Message::Event {
            source: stream("a"),
            event: event.clone(),
            marks: vec![],
            group: None,
        };
        key.receive(&at_key, &delivery, NOW).unwrap();
    }
    let planned = key.plan_archive(&at_key, NOW).unwrap().value.unwrap();
    assert_eq!((planned.segment.first, planned.segment.last), (1, 10));
    assert!(String::from_utf8_lossy(&planned.bytes).contains("secret 3"));

    let mut new = events[2].clone();
    new.payload["text"] = json!("*** 3");
    key.receive(&at_key, &notice("a", vec![new]), NOW).unwrap();
    key.seal_segment(&at_key, &planned.segment, NOW).unwrap();
    let local = rows(at_key.query("SELECT COUNT(*) FROM gesta_inbox", &[]).unwrap());
    assert_eq!(local, [[json!(15)]], "the stale seal was taken");

    let replanned = key.plan_archive(&at_key, NOW).unwrap().value.unwrap();
    assert_eq!(replanned.segment.key, planned.segment.key);
    assert_ne!(replanned.segment.sha256, planned.segment.sha256);
    let text = String::from_utf8_lossy(&replanned.bytes).to_string();
    assert!(text.contains("*** 3") && !text.contains("secret 3"), "{text}");
    key.seal_segment(&at_key, &replanned.segment, NOW).unwrap();
    let local = rows(at_key.query("SELECT COUNT(*) FROM gesta_inbox", &[]).unwrap());
    assert_eq!(local, [[json!(5)]]);
}

/// Inbox segments sealed before segments had a source index may hold any source: a rewrite
/// fetches each, rewrites the one that holds the event, and indexes each as it goes.
#[test]
fn inbox_segments_sealed_before_the_index_are_rewritten_and_indexed() {
    let memory = archived_notes();
    memory.object_query(&notes(), "DELETE FROM gesta_segment_sources").unwrap();
    memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    memory.settle().unwrap();
    assert_eq!(anywhere(&memory, "secret 3"), Vec::<String>::new());
    let generations: Vec<u32> = memory
        .segments(&notes())
        .unwrap()
        .iter()
        .map(|s| gesta_host::archive::generation(&s.key))
        .collect();
    assert_eq!(generations, [1, 0]);
    let index = "SELECT first, source, low, high FROM gesta_segment_sources ORDER BY first";
    assert_eq!(
        rows(memory.object_query(&notes(), index).unwrap()),
        [
            [json!(1), json!("Ledger/a"), json!(1), json!(10)],
            [json!(11), json!("Ledger/a"), json!(11), json!(20)]
        ]
    );
}

/// A notice that changes an entry again while its segment's generation is being written leaves
/// that entry pending: the swap takes the generation, and the next writes the newer version.
#[test]
fn a_notice_during_a_segment_write_makes_another_generation() {
    const NOW: u64 = 1_767_225_600_000;
    let model = std::sync::Arc::new(model());
    let ledger_a = Object::from_name(model.clone(), "Test.agg:Ledger/a").unwrap();
    let at_ledger = SqliteConn::open_in_memory().unwrap();
    for n in 1..=15 {
        let text = if n == 3 { "secret 3".to_string() } else { format!("plain {n}") };
        ledger_a.handle(&at_ledger, &note(&n.to_string(), &text), NOW).unwrap();
    }
    let events = ledger_a.events(&at_ledger, 0, 100).unwrap();
    let key =
        Object::from_name(model, "Test.view:Notes/all").unwrap().with_limits(small_segments());
    let db = SqliteConn::open_in_memory().unwrap();
    for event in &events {
        let delivery = Message::Event {
            source: stream("a"),
            event: event.clone(),
            marks: vec![],
            group: None,
        };
        key.receive(&db, &delivery, NOW).unwrap();
    }
    let mut archive: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let planned = key.plan_archive(&db, NOW).unwrap().value.unwrap();
    archive.insert(planned.segment.key.clone(), planned.bytes.clone());
    key.seal_segment(&db, &planned.segment, NOW).unwrap();
    let version = |text: &str| {
        let mut new = events[2].clone();
        new.payload["text"] = json!(text);
        new
    };
    let keys = SealKeys::default();
    let put = |db: &SqliteConn, archive: &mut BTreeMap<String, Vec<u8>>| {
        let RewriteStep::Fetch(segment) = key.rewrite_step(db, None, &keys, NOW).unwrap().value
        else {
            panic!("no fetch");
        };
        let bytes = archive[&segment.key].clone();
        let step = key.rewrite_step(db, Some((&segment, Some(&bytes))), &keys, NOW).unwrap();
        let RewriteStep::Put(put) = step.value else { panic!("no put: {:?}", step.value) };
        archive.insert(put.segment.key.clone(), put.bytes.clone());
        put
    };

    key.receive(&db, &notice("a", vec![version("*** 3")]), NOW).unwrap();
    let first = put(&db, &mut archive);
    key.receive(&db, &notice("a", vec![version("### 3")]), NOW).unwrap();
    key.rewrite_swap(&db, &first, NOW).unwrap();
    let second = put(&db, &mut archive);
    assert_eq!(gesta_host::archive::generation(&second.segment.key), 2);
    assert!(String::from_utf8_lossy(&second.bytes).contains("### 3"));
    key.rewrite_swap(&db, &second, NOW).unwrap();
    let pending = rows(db.query("SELECT COUNT(*) FROM gesta_rewrite_pending", &[]).unwrap());
    assert_eq!(pending, [[json!(0)]]);
    let garbage = rows(db.query("SELECT key FROM gesta_garbage ORDER BY key", &[]).unwrap());
    let mut expected = [planned.segment.key, first.segment.key];
    expected.sort();
    assert_eq!(garbage, expected.map(|key| [json!(key)]));
}

// ---------------------------------------------------------------------------------------------
// View keys: tokens.
// ---------------------------------------------------------------------------------------------

/// A rewrite's receipt carries a token that names each view key it reached: a read of the key
/// after it waits until the key's pass has folded the rewrite.
#[test]
fn a_read_after_a_rewrites_token_waits_for_the_keys_pass() {
    let memory = Memory::new(model());
    memory.set_limits(slow_pages()).unwrap();
    ten_notes(&memory);
    memory.settle().unwrap();
    let old = memory.read(&notes()).unwrap().state;
    accepted(&memory);
    rewrite_alone(&memory);
    let answer = memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    let RewriteResponse::Done { receipt } = answer else { panic!("{answer:?}") };
    let token = gesta_host::Token::decode(&receipt.token).unwrap();
    assert_eq!(token.rewrites_for(&notes()), [(stream("a"), "r1".to_string())]);
    assert_eq!(memory.read(&notes()).unwrap().state, old, "the key heard nothing yet");
    let after = memory.read_after(&notes(), &token).unwrap();
    assert!(after.caught_up);
    assert_eq!(after.snapshot.state[0], json!("*** 0"));
}

/// A key keeps what each pass covered for the retention window, for reads after a rewrite's
/// token, then prunes it.
#[test]
fn a_key_prunes_what_it_covered_after_the_retention_window() {
    let memory = Memory::new(model());
    ten_notes(&memory);
    memory.settle().unwrap();
    done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    memory.settle().unwrap();
    let covered = "SELECT COUNT(*) FROM gesta_rewritten_at";
    assert_eq!(notes_value(&memory, covered), json!(1));
    let retention = Limits::default().retention();
    memory.advance(retention / 2);
    memory.settle().unwrap();
    assert_eq!(notes_value(&memory, covered), json!(1));
    memory.advance(retention / 2 + 1_000);
    memory.settle().unwrap();
    assert_eq!(notes_value(&memory, covered), json!(0));
    let jobs = "SELECT COUNT(*) FROM gesta_jobs WHERE name = 'prune'";
    assert_eq!(notes_value(&memory, jobs), json!(0), "nothing left to prune");
}

// ---------------------------------------------------------------------------------------------
// View keys: watchers.
// ---------------------------------------------------------------------------------------------

/// The frames a watcher has coming, until nothing more is due.
fn watched(watcher: &mut gesta_memory::Watcher<'_>) -> Vec<Frame> {
    let mut frames = Vec::new();
    while let Some(frame) = watcher.next_frame().unwrap() {
        frames.push(frame);
    }
    frames
}

/// A key's swap moves its point though its version stays: a state watcher gets one new frame,
/// and a watch resumed from the cursor it had before the swap gets it too.
#[test]
fn a_keys_swap_sends_its_state_watchers_a_frame() {
    let memory = Memory::new(model());
    ten_notes(&memory);
    memory.settle().unwrap();
    let mut live = memory.watch(&notes(), Mode::State, None, None).unwrap();
    assert_eq!(watched(&mut live).len(), 1);
    let before = live.cursor();
    assert_eq!(before, Some(Cursor::State { rev: 1, version: 10, rewrites: 0 }));
    done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    memory.settle().unwrap();
    let after = watched(&mut live);
    assert!(
        matches!(after.as_slice(), [Frame::State { version: 10, rewrites: 1, state, .. }]
            if state[0] == json!("*** 0")),
        "{after:?}"
    );
    assert_eq!(live.cursor(), Some(Cursor::State { rev: 1, version: 10, rewrites: 1 }));
    let mut resumed = memory.watch(&notes(), Mode::State, before, None).unwrap();
    assert_eq!(watched(&mut resumed).len(), 1);
    let current = live.cursor();
    let mut current = memory.watch(&notes(), Mode::State, current, None).unwrap();
    assert_eq!(watched(&mut current), Vec::<Frame>::new());
}

// ---------------------------------------------------------------------------------------------
// View keys: pulls.
// ---------------------------------------------------------------------------------------------

/// A rewriting source refuses a merge key's pull with 503, sent again in five seconds: its
/// history is half rewritten. Each answer carries how many rewrites the source has folded.
#[test]
fn a_rewriting_source_refuses_pulls_and_answers_its_rewrite_count() {
    const NOW: u64 = 1_767_225_600_000;
    let model = std::sync::Arc::new(model());
    let source = Object::from_name(model, "Test.agg:Ledger/a").unwrap().with_limits(slow_pages());
    let db = SqliteConn::open_in_memory().unwrap();
    for n in 0..10 {
        let text = if n % 3 == 0 { format!("secret {n}") } else { format!("plain {n}") };
        source.handle(&db, &note(&n.to_string(), &text), NOW).unwrap();
    }
    let request = gesta_host::PullRequest {
        target: "view:Notes".into(),
        key: "Test.view:Notes/all".into(),
        source: stream("a"),
        after: 0,
        until: 10,
        limit: 100,
    };
    let answer = |db: &SqliteConn| match source.pull(db, &request, None).unwrap() {
        gesta_host::PullStep::Answer(answer) => answer,
        other => panic!("{other:?}"),
    };
    let first = answer(&db);
    assert_eq!((first.events.len(), first.rewrites), (10, 0));
    let keys = SealKeys::default();
    let started = source.rewrite(&db, &redact("secret", "r1"), &keys, NOW).unwrap().value;
    assert!(matches!(started, RewriteResponse::Accepted { .. }), "{started:?}");
    refused(source.pull(&db, &request, None).unwrap_err());
    for _ in 0..50 {
        if source.rewrite_step(&db, None, &keys, NOW).unwrap().value == RewriteStep::Done {
            break;
        }
    }
    let after = answer(&db);
    assert_eq!(after.rewrites, 1);
    assert_eq!(after.events[0].payload["text"], json!("*** 0"));
}

/// Ledger `a`'s note `seq`, stamped `hlc`, as stored.
fn noted(seq: u64, text: &str) -> StoredEvent {
    StoredEvent {
        seq,
        kind: "Noted".into(),
        rev: 1,
        payload: json!({ "type": "Noted", "text": text }),
        meta: gesta_core::EventMeta {
            command_id: format!("c{seq}"),
            correlation_id: format!("c{seq}"),
            at: 1,
            hlc: seq * 10,
            decision: None,
        },
    }
}

/// A merging key, driven by hand, drops a pull answer its source gave before a rewrite the key
/// has since heard of, and asks again: kept, it would apply versions the rewrite replaced.
#[test]
fn a_merging_key_drops_a_pull_answer_from_before_a_rewrite_it_heard_of() {
    const NOW: u64 = 100;
    let db = SqliteConn::open_in_memory().unwrap();
    let model = std::sync::Arc::new(model_with_digest());
    let key = Object::new(model, Address::view("Digest", "all")).unwrap();
    let a = stream("a");
    for control in [
        Control::Feed { source: a.clone(), event: noted(1, "plain 0") },
        Control::FeedEnd { source: a.clone(), until: 3, more_after: Some(1) },
        Control::Go { source: a.clone() },
    ] {
        key.receive(&db, &Message::Control { control }, NOW).unwrap();
    }
    let MergeStep::Pull(request) = key.merge(&db, None, NOW).unwrap().value else { panic!() };
    assert_eq!((request.after, request.until), (1, 3));
    let answer = |rewrites: u64, second: &str| gesta_host::PullAnswer {
        source: a.clone(),
        after: 1,
        events: vec![noted(2, second), noted(3, "plain 2")],
        reached: 3,
        done: true,
        rewrites,
    };
    let stale = answer(0, "secret 1");
    key.receive(&db, &notice("a", vec![noted(2, "*** 1")]), NOW).unwrap();
    assert_eq!(key.merge(&db, Some(&stale), NOW).unwrap().value, MergeStep::Pull(request));
    assert_eq!(key.merge(&db, Some(&answer(1, "*** 1")), NOW).unwrap().value, MergeStep::Done);
    let read = key.read(&db).unwrap();
    assert_eq!(read.state, json!(["plain 0", "*** 1", "plain 2"]));
    assert!(!read.merging);
}

/// A feed that discovery staged for a merge key and the drain has not sent yet is rewritten in
/// the outbox by the copies step: the old version never leaves the instance.
#[test]
fn a_feed_waiting_in_the_outbox_is_rewritten_before_it_is_sent() {
    const NOW: u64 = 1_767_225_600_000;
    let db = SqliteConn::open_in_memory().unwrap();
    let before = Object::from_name(std::sync::Arc::new(model()), "Test.agg:Ledger/a").unwrap();
    before.handle(&db, &note("0", "secret 0"), NOW).unwrap();
    before.handle(&db, &note("1", "plain 1"), NOW).unwrap();
    let ledger =
        Object::from_name(std::sync::Arc::new(model_with_digest()), "Test.agg:Ledger/a").unwrap();
    // The backfill's poke, by hand: discovery finds `Digest` lagging and feeds its key.
    db.exec("INSERT INTO gesta_jobs (name, due_at) VALUES ('discover', 0)", &[]).unwrap();
    for _ in 0..10 {
        let step = ledger.discover(&db, None, NOW).unwrap().value;
        if matches!(step, gesta_host::DiscoverStep::Done | gesta_host::DiscoverStep::Idle) {
            break;
        }
    }
    let feeds = |db: &SqliteConn| -> Vec<String> {
        let query =
            "SELECT body FROM gesta_outbox WHERE body LIKE '%\"kind\":\"feed\"%' ORDER BY id";
        let rows = db.query(query, &[]).unwrap();
        notes::rows(rows).into_iter().map(|row| row[0].as_str().unwrap().to_string()).collect()
    };
    let staged = feeds(&db);
    assert!(staged.iter().any(|body| body.contains("secret 0")), "{staged:?}");
    let keys = SealKeys::default();
    let done = ledger.rewrite(&db, &redact("secret", "r1"), &keys, NOW).unwrap().value;
    assert!(matches!(done, RewriteResponse::Done { .. }), "{done:?}");
    let rewritten = feeds(&db);
    assert_eq!(rewritten.len(), staged.len());
    assert!(rewritten.iter().all(|body| !body.contains("secret ")), "{rewritten:?}");
    assert!(rewritten.iter().any(|body| body.contains("*** 0")), "{rewritten:?}");
}

/// A backfill started while a ledger rewrites in pages: discovery, its feeds and the merge
/// key's pulls race every step of the rewrite. Under every schedule the key ends with the new
/// versions and no plain secret is left anywhere: a feed staged in the outbox is rewritten
/// there, a pull is refused until the rewrite ends, and an answer from before it is dropped.
#[test]
fn a_backfill_racing_a_rewrite_merges_only_new_versions_under_every_schedule() {
    let expected = json!(["*** 0", "plain 1", "*** 2", "plain 3", "*** 4", "plain 5"]);
    let explored = Explorer::new(model())
        .limits(Limits { directory: Shape { depth: 0, leaf: 256 }, feed_page: 1, ..slow_pages() })
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 600 })
        .walks(60, Bounds { deviations: 6, faults: 0, crashes: 0, depth: 600 })
        .check(move |memory| {
            let digest = memory.read(&Address::view("Digest", "all")).map_err(|e| e.to_string())?;
            if digest.state != expected {
                return Err(format!("Digest holds {}", digest.state));
            }
            let plain = memory.find("secret ").map_err(|e| e.to_string())?;
            if !plain.is_empty() {
                return Err(format!("plain text at {plain:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            for n in 0..6 {
                let text = if n % 2 == 0 { format!("secret {n}") } else { format!("plain {n}") };
                world.send(&ledger("a"), &note(&n.to_string(), &text)).unwrap();
            }
            world.rollout(model_with_digest());
            world.rolled_out();
            let started = world.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
            assert!(matches!(started, RewriteResponse::Accepted { .. }), "{started:?}");
            world.backfill("view:Digest").unwrap();
        })
        .unwrap();
    println!("a backfill racing a rewrite: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}

// ---------------------------------------------------------------------------------------------
// Runs.
// ---------------------------------------------------------------------------------------------

/// The directory as one node: every instance is listed at the root.
const ROOT_ONLY: Shape = Shape { depth: 0, leaf: 256 };

/// Ten notes in ledger `id`, as [`ten_notes`] writes them: four of them secret.
fn ten_notes_in(memory: &Memory, id: &str) {
    for n in 0..10 {
        let text = if n % 3 == 0 { format!("secret {n}") } else { format!("plain {n}") };
        memory.send(&ledger(id), &note(&n.to_string(), &text)).unwrap();
    }
}

fn secret() -> Json {
    json!({ "word": "secret" })
}

/// What `query` reads at ledger `id`: the first column of its first row.
fn value_at(memory: &Memory, id: &str, query: &str) -> Json {
    rows(memory.object_query(&ledger(id), query).unwrap()).remove(0).remove(0)
}

/// A run walks the directory once: every listed instance rewrites its history under the run's
/// reserved id, and the run counts the instances it reached and the events they changed.
#[test]
fn a_run_rewrites_every_listed_instance_and_counts_what_it_changed() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { directory: Shape { depth: 1, leaf: 256 }, ..slow_pages() }).unwrap();
    for id in ["a", "b", "c"] {
        ten_notes_in(&memory, id);
    }
    memory.settle().unwrap();
    let started = memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    assert_eq!(started.target, "rewrite:Redact.r1");
    assert_eq!(started.state, RunState::Rewriting);
    memory.settle().unwrap();
    let status = memory.rewrite_run_status("Redact", "r1").unwrap();
    assert_eq!(status.state, RunState::Complete, "{status:?}");
    assert_eq!(status.passes.len(), 1, "{status:?}");
    let counts = status.passes[0].counts;
    assert_eq!((counts.sources, counts.events, counts.failed), (3, 12, 0), "{status:?}");
    assert!(status.failures.is_empty(), "{status:?}");
    for id in ["a", "b", "c"] {
        assert_eq!(texts(&memory, id), ten_redacted(), "ledger {id}");
        assert_eq!(value_at(&memory, id, "SELECT id FROM gesta_rewrites"), json!("~run:Redact.r1"));
    }
    assert_eq!(memory.find("secret ").unwrap(), Vec::<String>::new());
}

/// A run begun again with its input changes nothing: no second pass. Other input under the same
/// run is refused with 409.
#[test]
fn a_run_begun_again_with_its_input_changes_nothing_and_other_input_is_refused() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { directory: ROOT_ONLY, ..Limits::default() }).unwrap();
    ten_notes_in(&memory, "a");
    memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    memory.settle().unwrap();
    let complete = memory.rewrite_run_status("Redact", "r1").unwrap();
    assert_eq!(complete.state, RunState::Complete);
    assert_eq!(memory.rewrite_run("Redact", "r1", &secret()).unwrap(), complete);
    memory.settle().unwrap();
    assert_eq!(memory.rewrite_run_status("Redact", "r1").unwrap(), complete);
    let other = memory.rewrite_run("Redact", "r1", &json!({ "word": "plain" })).unwrap_err();
    assert!(matches!(other, HostError::PlanChanged { .. }), "{other:?}");
    assert_eq!(other.status(), 409);
}

/// A run keeps its input only where a late listing needs it: at the directory nodes its pass
/// reached. Its status, its own object and the instances it rewrote hold none of it once they are
/// done, and the run still tells its own input from other input.
#[test]
fn a_run_keeps_its_input_only_at_the_directory_nodes() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { directory: ROOT_ONLY, ..Limits::default() }).unwrap();
    ten_notes_in(&memory, "a");
    let input = json!({ "word": "whisper" });
    let print = gesta_core::input_fingerprint(&input);
    let shows = |status: &RunStatus| {
        let text = serde_json::to_string(status).unwrap();
        text.contains("whisper") || text.contains(&print)
    };
    let begun = memory.rewrite_run("Redact", "r1", &input).unwrap();
    assert!(!shows(&begun), "{begun:?}");
    memory.settle().unwrap();
    let complete = memory.rewrite_run_status("Redact", "r1").unwrap();
    assert_eq!(complete.state, RunState::Complete);
    assert!(!shows(&complete), "{complete:?}");
    let places = memory.find("whisper").unwrap();
    assert!(!places.is_empty());
    assert!(places.iter().all(|place| place.ends_with(" gesta_run_input")), "{places:?}");
    assert_eq!(memory.rewrite_run("Redact", "r1", &input).unwrap(), complete);
    let other = memory.rewrite_run("Redact", "r1", &json!({ "word": "plain" })).unwrap_err();
    assert_eq!(other.status(), 409);
}

/// Refused before anything is written: a rewrite the model lacks, a delete (runs carry rewrites
/// only), a run name outside 1 to 64 of `[a-z0-9-]`, and input the rewrite cannot read.
#[test]
fn a_run_of_an_unknown_rewrite_a_delete_a_bad_name_or_bad_input_is_refused() {
    let memory = Memory::new(model());
    ten_notes_in(&memory, "a");
    memory.settle().unwrap();
    let refused = |rewrite: &str, run: &str, input: Json| {
        memory.rewrite_run(rewrite, run, &input).unwrap_err().status()
    };
    assert_eq!(refused("Nowhere", "r1", secret()), 404);
    assert_eq!(refused(gesta_core::DELETE_REWRITE, "r1", Json::Null), 404);
    for run in ["", "R1", "r.1", "r_1", &"r".repeat(65)] {
        assert_eq!(refused("Redact", run, secret()), 400, "run {run:?}");
    }
    assert_eq!(refused("Redact", "r1", json!({ "words": 1 })), 400);
    assert_eq!(memory.rewrite_run_status("Redact", &"r".repeat(64)).unwrap().state, RunState::Idle);
}

/// A failure does not stop a run: the status counts it and lists the instance with the reason. A
/// handler that panics on an instance small enough for one page fails as one in the background.
#[test]
fn a_run_lists_the_instances_it_failed_and_carries_on() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { directory: ROOT_ONLY, ..Limits::default() }).unwrap();
    memory.send(&ledger("a"), &note("a0", "secret a0")).unwrap();
    memory.send(&ledger("b"), &note("b0", "plain b0")).unwrap();
    memory.send(&ledger("c"), &note("c0", "secret c0")).unwrap();
    memory.rewrite_run("Explode", "x1", &secret()).unwrap();
    memory.settle().unwrap();
    let status = memory.rewrite_run_status("Explode", "x1").unwrap();
    assert_eq!(status.state, RunState::Complete, "{status:?}");
    let counts = status.passes[0].counts;
    assert_eq!((counts.sources, counts.events, counts.failed), (3, 0, 2), "{status:?}");
    let failed: Vec<&str> = status.failures.iter().map(|f| f.id.as_str()).collect();
    assert_eq!(failed, ["a", "c"], "{status:?}");
    assert!(status.failures.iter().all(|f| f.error == "a handler panicked"), "{status:?}");
    assert_eq!(memory.dead_letters(&Address::directory("Ledger", "")).unwrap(), Vec::new());
    assert_eq!(texts(&memory, "a"), [json!("secret a0")]);

    memory.advance(100);
    let closing = memory.close_rewrite_run("Explode", "x1").unwrap();
    assert_eq!(closing, RunStatus { state: RunState::Closing, ..status.clone() });
    memory.advance(200);
    memory.settle().unwrap();
    let closed = memory.rewrite_run_status("Explode", "x1").unwrap();
    assert_eq!(
        closed,
        RunStatus { state: RunState::Closed, closed_at: Some(memory.now()), ..status }
    );
    memory.advance(300);
    assert_eq!(memory.close_rewrite_run("Explode", "x1").unwrap(), closed);
    assert_eq!(memory.rewrite_run("Explode", "x1", &secret()).unwrap(), closed);
    assert_eq!(memory.pending().unwrap(), 0);
}

/// A pass that meets an instance busy with another rewrite waits for it without counting an
/// attempt: the run completes with nothing dead-lettered. (The run's alarms are driven by hand:
/// `settle` would finish `a`'s rewrite before the pass reached it.)
#[test]
fn a_pass_meeting_an_instance_busy_rewriting_waits_without_counting_attempts() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { directory: ROOT_ONLY, max_attempts: 1, ..slow_pages() }).unwrap();
    for n in 0..40 {
        memory.send(&ledger("a"), &note(&n.to_string(), &format!("plain secret {n}"))).unwrap();
    }
    ten_notes_in(&memory, "b");
    memory.settle().unwrap();
    let busy = memory.rewrite(&ledger("a"), &redact("plain", "c1")).unwrap();
    assert!(matches!(busy, RewriteResponse::Accepted { .. }), "{busy:?}");
    memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    let root = Address::directory("Ledger", "");
    memory.alarm(&Address::run("rewrite:Redact.r1").unwrap()).unwrap();
    memory.alarm(&root).unwrap();
    let to_a = "SELECT attempts FROM gesta_outbox WHERE lane = 'Test.agg:Ledger/a'";
    assert_eq!(rows(memory.object_query(&root, to_a).unwrap()), [[json!(0)]], "deferred");
    memory.settle().unwrap();
    let status = memory.rewrite_run_status("Redact", "r1").unwrap();
    assert_eq!(status.state, RunState::Complete, "{status:?}");
    let counts = status.passes[0].counts;
    assert_eq!((counts.sources, counts.events, counts.failed), (2, 44, 0), "{status:?}");
    assert_eq!(memory.dead_letters(&Address::directory("Ledger", "")).unwrap(), Vec::new());
    assert!(
        texts(&memory, "a").iter().all(|text| text.as_str().is_some_and(|t| !t.contains("secret")))
    );
}

/// The leaf keeps each pass it served: an instance listed after the run passed it, first written
/// before the pass reached the leaf or within the clock-drift allowance after, is poked with the
/// run's input and rewritten too. The run, already complete, does not count it.
#[test]
fn an_instance_listed_after_the_run_passed_its_leaf_is_rewritten_too() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { directory: ROOT_ONLY, ..Limits::default() }).unwrap();
    ten_notes_in(&memory, "a");
    memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    memory.settle().unwrap();
    let complete = memory.rewrite_run_status("Redact", "r1").unwrap();
    memory.send(&ledger("d"), &note("d0", "secret 0")).unwrap();
    memory.send(&ledger("d"), &note("d1", "plain 1")).unwrap();
    memory.settle().unwrap();
    assert_eq!(texts(&memory, "d"), [json!("*** 0"), json!("plain 1")]);
    assert_eq!(memory.rewrite_run_status("Redact", "r1").unwrap(), complete);
}

/// An instance first written more than the clock-drift allowance after the run's pass reached
/// its leaf holds nothing from before the run: the leaf's poke reports it done, and it never
/// takes the rewrite, so its commands are never refused with `Rewriting`.
#[test]
fn an_instance_first_written_after_the_run_reached_its_leaf_is_not_rewritten() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { directory: ROOT_ONLY, ..Limits::default() }).unwrap();
    ten_notes_in(&memory, "a");
    memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    memory.settle().unwrap();
    let complete = memory.rewrite_run_status("Redact", "r1").unwrap();
    memory.advance(Limits::default().max_drift + 1);
    memory.send(&ledger("d"), &note("d0", "secret 0")).unwrap();
    memory.settle().unwrap();
    let tables = memory.tables().unwrap();
    assert!(!tables["Test.agg:Ledger/d"].contains("gesta_rewrites"), "{tables:?}");
    assert_eq!(texts(&memory, "d"), [json!("secret 0")]);
    assert_eq!(memory.rewrite_run_status("Redact", "r1").unwrap(), complete);
}

/// A late poke judges an instance by its oldest event, archived ones included: an instance
/// written before the pass, listed late, whose local rows are all newer than the drift allowance
/// because the rest is archived, is rewritten too. (The run's objects are driven by hand, so
/// `d`'s listing waits in its outbox until the run is complete.)
#[test]
fn an_instance_listed_late_with_archived_history_is_rewritten_however_new_its_local_rows() {
    let memory = Memory::new(model());
    let limits = Limits { directory: ROOT_ONLY, archive_keep: 2, segment_rows: 4, ..slow_pages() };
    memory.set_limits(limits).unwrap();
    ten_notes_in(&memory, "a");
    memory.settle().unwrap();
    ten_notes_in(&memory, "d");
    memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    let driven = [
        Address::run("rewrite:Redact.r1").unwrap(),
        Address::directory("Ledger", ""),
        ledger("a"),
        Address::view("Notes", "all"),
    ];
    for _ in 0..50 {
        if memory.rewrite_run_status("Redact", "r1").unwrap().state == RunState::Complete {
            break;
        }
        for address in &driven {
            memory.alarm(address).unwrap();
        }
    }
    let status = memory.rewrite_run_status("Redact", "r1").unwrap();
    assert_eq!((status.state, status.passes[0].counts.sources), (RunState::Complete, 1));
    let served = memory.now();
    memory.advance(limits.max_drift + 1);
    for n in 10..16 {
        memory.send(&ledger("d"), &note(&n.to_string(), &format!("plain {n}"))).unwrap();
    }
    for _ in 0..20 {
        memory.alarm(&ledger("d")).unwrap();
    }
    let archived = "SELECT COUNT(*) FROM gesta_segments WHERE log = 'events'";
    assert_eq!(value_at(&memory, "d", archived), json!(3));
    let first = value_at(&memory, "d", "SELECT at FROM gesta_events ORDER BY seq LIMIT 1");
    assert!(first.as_u64().is_some_and(|at| at > served + limits.max_drift), "{first}");
    memory.settle().unwrap();
    assert_eq!(value_at(&memory, "d", "SELECT id FROM gesta_rewrites"), json!("~run:Redact.r1"));
    let stored = texts(&memory, "d");
    assert!(stored.iter().all(|t| t.as_str().is_some_and(|t| !t.contains("secret"))), "{stored:?}");
}

/// A run racing a new instance's listing and its command: under every schedule within one
/// deviation and one fault, every instance ends with no secret, listed before the run's pass or
/// after it, and the run completes. The new instance's clock runs half the drift allowance
/// ahead of the directory's, so a listing that arrives after the pass looks written after it.
/// (One new instance: the notes view keeps every ledger's notes at one key, in the order they
/// commit.)
#[test]
fn a_run_racing_a_new_instances_listing_rewrites_it_under_every_schedule() {
    let explored = Explorer::new(model())
        .limits(Limits { directory: ROOT_ONLY, ..Limits::default() })
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 400 })
        .check(|memory| {
            for id in ["a", "c"] {
                let stored = texts(memory, id);
                if stored.iter().any(|text| text.as_str().is_some_and(|t| t.contains("secret"))) {
                    return Err(format!("ledger {id} holds {stored:?}"));
                }
            }
            let status = memory.rewrite_run_status("Redact", "r1").map_err(|e| e.to_string())?;
            if status.state != RunState::Complete {
                return Err(format!("run {status:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            let memory = world.memory();
            memory.send(&ledger("a"), &note("a0", "secret a0")).unwrap();
            memory.settle().unwrap();
            memory.set_skew(&ledger("c"), (Limits::default().max_drift / 2) as i64);
            world.send(&ledger("c"), &note("c0", "secret c0")).unwrap();
            world.run_rewrite("Redact", "r1", &secret()).unwrap();
        })
        .unwrap();
    println!("a run racing listings: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}

/// A delete racing the deliveries of the events it drops: under every schedule within one
/// deviation and one fault, the notes view ends with ledger `b`'s notes and none of `a`'s, and
/// no secret is stored anywhere. (Crashes around each of a delete's steps: the crash suite.)
#[test]
fn a_delete_racing_deliveries_leaves_nothing_of_what_it_dropped_under_every_schedule() {
    let explored = Explorer::new(model_deletable())
        .limits(Limits { directory: Shape { depth: 0, leaf: 256 }, ..slow_pages() })
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 400 })
        .check(|memory| {
            let notes = memory.read(&Address::view("Notes", "all")).map_err(|e| e.to_string())?;
            if notes.state != json!(["plain b"]) {
                return Err(format!("Notes holds {}", notes.state));
            }
            let plain = memory.find("secret ").map_err(|e| e.to_string())?;
            if !plain.is_empty() {
                return Err(format!("plain text at {plain:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            for n in 0..5 {
                world.send(&ledger("a"), &note(&n.to_string(), &format!("secret {n}"))).unwrap();
            }
            world.send(&ledger("b"), &note("b", "plain b")).unwrap();
            let started = world.delete(&ledger("a"), "d1").unwrap();
            assert!(matches!(started, RewriteResponse::Accepted { .. }), "{started:?}");
        })
        .unwrap();
    println!("a delete racing deliveries: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}

// ---------------------------------------------------------------------------------------------
// Projections.
// ---------------------------------------------------------------------------------------------

/// What the database holds of ledger `id`: each note's text, and how many are secret.
fn projected_texts(memory: &Memory, id: &str) -> (Vec<Json>, Json) {
    let sql = "SELECT text FROM noted WHERE ledger = ?1 ORDER BY seq";
    let texts = memory.query("DB", sql, [id.into()]).unwrap();
    let count = memory.query("DB", "SELECT n FROM secrets WHERE ledger = ?1", [id.into()]).unwrap();
    let texts = texts.into_iter().map(|row| row["text"].clone()).collect();
    (texts, count.first().map_or(Json::Null, |row| row["n"].clone()))
}

/// Ten notes of ledger `a` as `ten_notes` writes them, redacted.
fn ten_redacted() -> Vec<Json> {
    (0..10)
        .map(|n| if n % 3 == 0 { json!(format!("*** {n}")) } else { json!(format!("plain {n}")) })
        .collect()
}

/// A rewrite fixes what a projection made of each event it changed, through the projection's
/// handler, once: the new text, and the count moved once per change.
#[test]
fn a_rewrite_fixes_what_a_projection_made_of_each_event_it_changed() {
    let memory = projected(false);
    ten_notes(&memory);
    memory.settle().unwrap();
    assert_eq!(projected_texts(&memory, "a").1, json!(4));
    memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    memory.settle().unwrap();
    assert_eq!(projected_texts(&memory, "a"), (ten_redacted(), json!(0)));
    assert_eq!(anywhere(&memory, "secret "), Vec::<String>::new());
}

/// A projection batch still in the outbox when the rewrite runs is projected again from the new
/// version: it applies that, and the handler's batch behind it is a duplicate.
#[test]
fn a_projection_batch_not_yet_sent_is_projected_again_and_the_handler_is_dropped() {
    let memory = projected(false);
    ten_notes(&memory);
    memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    memory.settle().unwrap();
    assert_eq!(projected_texts(&memory, "a"), (ten_redacted(), json!(0)));
    assert_eq!(anywhere(&memory, "secret "), Vec::<String>::new());
    assert_eq!(memory.dead_letters(&ledger("a")).unwrap().len(), 0);
}

/// A projection batch that applied but whose answer was lost is still in the outbox: projected
/// again, it is refused by the event fence, and the handler's batch applies instead.
#[test]
fn a_projection_batch_whose_answer_was_lost_is_refused_and_the_handler_applies() {
    let memory = projected(false);
    ten_notes(&memory);
    memory.set_fault_targets(["d1:"]);
    memory.set_faults(Faults { fail_delivery: 0.0, lose_ack: 1.0, seed: 1, ..Faults::default() });
    memory.alarm(&ledger("a")).unwrap();
    memory.set_faults(Faults::default());
    let applied = memory.query("DB", "SELECT seq FROM gesta_projections", []).unwrap();
    assert_eq!(applied, [json!({ "seq": 10 })], "the batch applied, its answer lost");
    memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    memory.settle().unwrap();
    assert_eq!(projected_texts(&memory, "a"), (ten_redacted(), json!(0)));
    assert_eq!(memory.dead_letters(&ledger("a")).unwrap().len(), 0);
}

/// A delete removes what a projection made of every event it drops.
#[test]
fn a_delete_removes_what_a_projection_made_of_its_events() {
    let memory = projected(true);
    ten_notes(&memory);
    memory.send(&ledger("b"), &note("b1", "secret of b")).unwrap();
    memory.settle().unwrap();
    memory.rewrite(&ledger("a"), &delete("d1")).unwrap();
    memory.settle().unwrap();
    assert_eq!(projected_texts(&memory, "a"), (Vec::new(), json!(0)));
    assert_eq!(projected_texts(&memory, "b"), (vec![json!("secret of b")], json!(1)));
}

/// A projection batch dead-lettered at the source never applied: the rewrite projects it again
/// in its dead letter, and sends no handler batch for it.
#[test]
fn a_dead_lettered_projection_batch_is_projected_again_and_gets_no_handler() {
    let memory = projected(false);
    memory.set_limits(Limits { max_attempts: 1, ..Limits::default() }).unwrap();
    memory.query("DB", "DROP TABLE noted", []).unwrap();
    memory.send(&ledger("a"), &note("0", "secret 0")).unwrap();
    memory.settle().unwrap();
    let dead = memory.dead_letters(&ledger("a")).unwrap();
    assert_eq!(dead.len(), 1, "{dead:?}");
    memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
    memory.settle().unwrap();
    let dead = memory.dead_letters(&ledger("a")).unwrap();
    assert_eq!(dead.len(), 1, "{dead:?}");
    let body = dead[0].message.to_string();
    assert!(body.contains("*** 0") && !body.contains("secret 0"), "{body}");
    assert_eq!(dead[0].message["rewritten"], json!(["r1"]));
    let handlers = "SELECT COUNT(*) FROM gesta_outbox WHERE body LIKE '%rewrite_project%'";
    assert_eq!(ledger_value(&memory, handlers), json!(0));
    assert_eq!(
        memory.query("DB", "SELECT * FROM gesta_rewritten", []).unwrap(),
        Vec::<Json>::new()
    );
}

/// The database takes the event, then refuses the handler's batch: the erasure is not given up on.
#[test]
fn a_rewrites_batch_the_database_refuses_is_never_dead_lettered() {
    for (deletable, request) in [(false, redact("secret", "r1")), (true, delete("d1"))] {
        let memory = projected(deletable);
        memory.send(&ledger("a"), &note("0", "secret 0")).unwrap();
        memory.settle().unwrap();
        for op in ["UPDATE", "DELETE"] {
            let sql = format!(
                "CREATE TRIGGER no_{op} BEFORE {op} ON noted BEGIN SELECT RAISE(ABORT, 'no'); END"
            );
            memory.query("DB", &sql, []).unwrap();
        }
        memory.rewrite(&ledger("a"), &request).unwrap();
        memory.settle_for(24 * 60 * 60 * 1_000).unwrap();
        assert_eq!(memory.dead_letters(&ledger("a")).unwrap().len(), 0);
    }
}

/// Commands, the rewrite and the projection's deliveries, with one failed delivery or lost
/// answer anywhere: under every schedule the database holds each new text and moved the count
/// once per change.
#[test]
fn a_rewrite_racing_projection_deliveries_applies_each_change_once_under_every_schedule() {
    let explored = Explorer::new(model_projected(false))
        .limits(Limits { directory: Shape { depth: 0, leaf: 256 }, ..Limits::default() })
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 300 })
        .walks(40, Bounds { deviations: 4, faults: 1, crashes: 1, depth: 300 })
        .check(|memory| {
            let expected = (vec![json!("*** 0"), json!("plain 1"), json!("*** 2")], json!(0));
            let found = projected_texts(memory, "a");
            if found != expected {
                return Err(format!("the database holds {found:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            world.memory().migrate("DB", notes::MIGRATIONS).unwrap();
            for (n, text) in ["secret 0", "plain 1", "secret 2"].iter().enumerate() {
                world.send(&ledger("a"), &note(&n.to_string(), text)).unwrap();
            }
            world.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
        })
        .unwrap();
    println!("projection deliveries racing a rewrite: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}

/// A projection added after history exists, backfilling while its source rewrites in pages:
/// the source sends a handler batch only for events discovery sent it, and discovers the rest
/// already rewritten. Under every schedule the database ends with each new text, the count
/// moved once per change.
#[test]
fn a_projection_backfilling_while_its_source_rewrites_ends_with_the_new_versions() {
    let explored = Explorer::new(model())
        .limits(Limits {
            directory: Shape { depth: 0, leaf: 256 },
            discover_rows: 2,
            ..slow_pages()
        })
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 600 })
        .walks(60, Bounds { deviations: 6, faults: 1, crashes: 1, depth: 600 })
        .check(|memory| {
            let expected: Vec<Json> = (0..6)
                .map(|n| {
                    if n % 2 == 0 { json!(format!("*** {n}")) } else { json!(format!("plain {n}")) }
                })
                .collect();
            let found = projected_texts(memory, "a");
            if found != (expected, json!(0)) {
                return Err(format!("the database holds {found:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            world.memory().migrate("DB", notes::MIGRATIONS).unwrap();
            for n in 0..6 {
                let text = if n % 2 == 0 { format!("secret {n}") } else { format!("plain {n}") };
                world.send(&ledger("a"), &note(&n.to_string(), &text)).unwrap();
            }
            world.rollout(model_projected(false));
            world.rolled_out();
            world.backfill("projection:Texts").unwrap();
            let started = world.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
            assert!(matches!(started, RewriteResponse::Accepted { .. }), "{started:?}");
        })
        .unwrap();
    println!("a projection backfilling while its source rewrites: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}

/// A projection whose discovery has applied the first page of history while its route is still
/// lagging hears of those events when the source rewrites them: the source counts a lagging
/// route as sent everything up to its `through`, and sends a handler batch for each. Events
/// past it are discovered already rewritten.
#[test]
fn a_lagging_projection_hears_of_the_events_discovery_already_applied() {
    let memory = Memory::new(model());
    memory
        .set_limits(Limits {
            directory: Shape { depth: 0, leaf: 256 },
            discover_rows: 2,
            ..slow_pages()
        })
        .unwrap();
    memory.migrate("DB", notes::MIGRATIONS).unwrap();
    ten_notes(&memory);
    memory.settle().unwrap();
    memory.upgrade(model_projected(false));
    // A command finds the projection lagging; the ledger's own alarms then discover its history
    // a page at a time, and deliver each page.
    memory.send(&ledger("a"), &note("10", "plain 10")).unwrap();
    let mut alarms = 0;
    while projected_texts(&memory, "a").0.is_empty() {
        alarms += 1;
        assert!(alarms < 20, "discovery never delivered a page");
        memory.alarm(&ledger("a")).unwrap();
    }
    let (applied, _) = projected_texts(&memory, "a");
    assert!(applied.contains(&json!("secret 0")), "{applied:?}");
    let cursors = memory.cursors(&ledger("a")).unwrap();
    let lagging = cursors.get("projection:Texts");
    assert!(matches!(lagging, Some(gesta_host::Cursor::Lagging { .. })), "{cursors:?}");

    let secret = Word { word: "secret".into() };
    let sent = pollster::block_on(DomainExt::rewrite::<Redact>(&memory, "a", &secret, "r1"));
    assert_eq!(done(sent.unwrap()).changed, 4);
    memory.settle().unwrap();
    let mut expected = ten_redacted();
    expected.push(json!("plain 10"));
    assert_eq!(projected_texts(&memory, "a"), (expected, json!(0)));
}

// ---------------------------------------------------------------------------------------------
// Senders: clients.
// ---------------------------------------------------------------------------------------------

/// A client's typed rewrite waits until the rewrite is done, though it runs in the background,
/// and answers its receipt; a resend answers the same receipt, and the id sent for another
/// rewrite is refused. (Once a rewrite ends, its input is forgotten: the id sent with another
/// input answers the receipt.)
#[test]
fn a_clients_rewrite_waits_until_done_and_a_resend_answers_the_same_receipt() {
    let memory = Memory::new(model());
    memory.set_limits(slow_pages()).unwrap();
    ten_notes(&memory);
    let secret = Word { word: "secret".into() };
    let sent = pollster::block_on(DomainExt::rewrite::<Redact>(&memory, "a", &secret, "r1"));
    let receipt = done(sent.unwrap());
    assert_eq!(receipt.changed, 4);
    assert_eq!(texts(&memory, "a")[0], json!("*** 0"));
    let again = pollster::block_on(DomainExt::rewrite::<Redact>(&memory, "a", &secret, "r1"));
    assert_eq!(done(again.unwrap()), receipt);
    let reused = pollster::block_on(DomainExt::rewrite::<Erase>(&memory, "a", &secret, "r1"));
    assert_eq!(reused.unwrap(), RewriteResponse::RewriteIdReused { id: "r1".into() });
}

/// A client's typed delete waits until the delete is done.
#[test]
fn a_clients_delete_waits_until_done() {
    let memory = Memory::new(model_deletable());
    memory.set_limits(slow_pages()).unwrap();
    ten_notes(&memory);
    let sent = pollster::block_on(DomainExt::delete::<Ledger>(&memory, "a", "d1"));
    assert_eq!(done(sent.unwrap()).changed, 10);
    assert!(texts(&memory, "a").iter().all(Json::is_null));
}

// ---------------------------------------------------------------------------------------------
// Senders: policies.
// ---------------------------------------------------------------------------------------------

/// A policy's rewrite and delete reach the instances they name. Each waits in its lane while
/// the rewrite runs in the background (`202`), counting no attempt: with one attempt allowed,
/// nothing is dead-lettered.
#[test]
fn a_policy_rewrites_and_deletes_instances_waiting_without_counting_attempts() {
    let memory = Memory::new(model_with_janitor(true));
    memory.set_limits(Limits { max_attempts: 1, ..slow_pages() }).unwrap();
    ten_notes(&memory);
    for n in 0..10 {
        memory.send(&ledger("b"), &note(&format!("b{n}"), &format!("plain b{n}"))).unwrap();
    }
    memory.send(&ledger("ops"), &note("o1", "erase a")).unwrap();
    memory.send(&ledger("ops"), &note("o2", "delete b")).unwrap();
    memory.settle().unwrap();
    let a = texts(&memory, "a");
    assert_eq!(a.iter().filter(|text| text.is_null()).count(), 4, "{a:?}");
    assert_eq!(a[1], json!("plain 1"));
    assert!(texts(&memory, "b").iter().all(Json::is_null));
    assert_eq!(memory.dead_letters(&janitor()).unwrap(), Vec::new());
    let id = ledger_value(&memory, "SELECT id FROM gesta_rewrites");
    assert!(id.as_str().is_some_and(|id| id.starts_with('~')), "a reserved id: {id}");
}

/// A redelivered event rewrites once: the rewrite's id is derived from the event.
#[test]
fn a_policys_rewrite_is_sent_once_however_often_its_event_is_delivered() {
    let memory = Memory::new(model_with_janitor(true));
    memory.set_faults(Faults { fail_delivery: 0.0, lose_ack: 0.5, seed: 7, ..Faults::default() });
    ten_notes(&memory);
    memory.send(&ledger("ops"), &note("o1", "erase a")).unwrap();
    memory.settle().unwrap();
    assert_eq!(ledger_value(&memory, "SELECT COUNT(*) FROM gesta_rewrites"), json!(1));
    assert_eq!(texts(&memory, "a").iter().filter(|text| text.is_null()).count(), 4);
}

/// A policy hears nothing of what it sent, so a rewrite of its that fails is dead-lettered at the
/// policy, in place of the message: once, however often an acknowledgement is lost, and without the
/// input or the error, which can both quote what the rewrite was to erase. What it sent next still
/// arrives.
#[test]
fn a_policys_failed_rewrite_is_dead_lettered_once_and_quotes_nothing() {
    for seed in 0..5 {
        let memory = Memory::new(model_with_janitor(true));
        memory.set_limits(slow_pages()).unwrap();
        if seed > 0 {
            let faults = Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() };
            memory.set_faults(faults);
        }
        ten_notes(&memory);
        memory.send(&ledger("ops"), &note("o1", "explode a")).unwrap();
        memory.send(&ledger("ops"), &note("o2", "erase a")).unwrap();
        memory.settle().unwrap();

        let dead = memory.dead_letters(&janitor()).unwrap();
        let [letter] = dead.as_slice() else { panic!("seed {seed}: {dead:?}") };
        assert_eq!(letter.target, "Test.agg:Ledger/a", "seed {seed}");
        assert_eq!(letter.message["rewrite"], "Explode", "seed {seed}");
        assert_eq!(letter.message["input"], Json::Null, "seed {seed}");
        // The panic says "a note holds secret".
        assert_eq!(letter.error, "Explode failed after 0 events: a handler panicked");
        assert!(!format!("{letter:?}").contains("secret"), "seed {seed}: {letter:?}");
        assert_eq!(texts(&memory, "a").iter().filter(|text| text.is_null()).count(), 4);
    }
}

/// A policy that rewrites or deletes what it did not declare fails its reaction: the event's
/// delivery to it is dead-lettered, and nothing is rewritten.
#[test]
fn a_policys_undeclared_rewrite_fails_its_reaction() {
    let memory = Memory::new(model_with_janitor(false));
    memory.set_limits(Limits { max_attempts: 1, ..Limits::default() }).unwrap();
    ten_notes(&memory);
    memory.send(&ledger("ops"), &note("o1", "erase a")).unwrap();
    memory.send(&ledger("ops"), &note("o2", "delete a")).unwrap();
    memory.settle().unwrap();
    let dead = memory.dead_letters(&ledger("ops")).unwrap();
    assert_eq!(dead.len(), 2, "{dead:?}");
    assert!(dead[0].error.contains("Erase"), "{}", dead[0].error);
    assert!(dead[1].error.contains("delete"), "{}", dead[1].error);
    assert_eq!(texts(&memory, "a")[0], json!("secret 0"));
}

// ---------------------------------------------------------------------------------------------
// Senders: sagas.
// ---------------------------------------------------------------------------------------------

/// Ledger `a` with [`ten_notes`], ledger `b` with ten secret notes, and a [`Sweeper`] that
/// erases `a`, explodes `b` (a handler that panics on each secret note) and deletes `b`, each
/// sent once the one before was heard.
fn swept(faults: Option<Faults>) -> Memory {
    let memory = Memory::new(model_with_sweeper());
    memory.set_limits(slow_pages()).unwrap();
    if let Some(faults) = faults {
        memory.set_faults(faults);
    }
    ten_notes(&memory);
    for n in 0..10 {
        memory.send(&ledger("b"), &note(&format!("b{n}"), &format!("secret b{n}"))).unwrap();
    }
    for (n, text) in ["erase a", "explode b", "delete b"].into_iter().enumerate() {
        memory.send(&ledger("sweep"), &note(&format!("s{n}"), text)).unwrap();
        memory.settle().unwrap();
    }
    memory
}

const SWEPT: [&str; 3] = [
    "erased secret from a: 4 changed",
    "exploding b failed after 0 changed",
    "deleted b: 10 changed",
];

/// A saga hears each rewrite and delete it sent once, finished: a rewrite running in the
/// background waits in its lane, so the saga never hears one half done.
#[test]
fn a_saga_hears_each_rewrite_and_delete_it_sent_once_it_is_done_or_failed() {
    let memory = swept(None);
    assert_eq!(heard(&memory), SWEPT);
    assert_eq!(texts(&memory, "a").iter().filter(|text| text.is_null()).count(), 4);
    assert!(texts(&memory, "b").iter().all(Json::is_null));
    assert_eq!(memory.dead_letters(&sweeper()).unwrap(), Vec::new());
}

/// Each outcome is heard once however often its delivery fails or its answer is lost.
#[test]
fn every_rewrite_outcome_is_heard_once_under_failed_deliveries_and_lost_acks() {
    for seed in 1..=4 {
        let memory =
            swept(Some(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() }));
        assert_eq!(heard(&memory), SWEPT, "seed {seed}");
    }
}

/// A delivered rewrite never runs inline: a handler that panics on an instance small enough for
/// one page fails the rewrite, as it does in the background, and the saga hears it. Inline, the
/// panic would answer 500 and the delivery would be retried until dead-lettered.
#[test]
fn a_delivered_rewrite_whose_handler_panics_on_a_small_instance_fails_and_is_heard() {
    let memory = Memory::new(model_with_sweeper());
    memory.send(&ledger("c"), &note("c0", "secret c0")).unwrap();
    memory.send(&ledger("sweep"), &note("s0", "explode c")).unwrap();
    memory.settle().unwrap();
    assert_eq!(heard(&memory), ["exploding c failed after 0 changed"]);
    assert_eq!(memory.dead_letters(&sweeper()).unwrap(), Vec::new());
}

// ---------------------------------------------------------------------------------------------
// Stories.
// ---------------------------------------------------------------------------------------------

fn written(text: &str) -> Noted {
    Noted::Noted { text: text.into() }
}

fn word(word: &str) -> Word {
    Word { word: word.into() }
}

/// A story rewrites as a client does, and `then_history` asserts what is stored: each
/// replacement, and each dropped event in its place.
#[test]
fn a_story_rewrites_and_then_history_shows_each_event_in_its_place() {
    Story::new(model())
        .given::<Ledger>("a", [written("secret 0"), written("plain 1"), written("secret 2")])
        .rewrite::<Redact>("a", &word("secret"))
        .rewrite::<Erase>("a", &word("plain"))
        .when::<Ledger, notes::Note>("a", notes::Note { text: "after".into() })
        .then_events::<Ledger>("a", [written("after")])
        .then_history::<Ledger>(
            "a",
            [Some(written("*** 0")), None, Some(written("*** 2")), Some(written("after"))],
        );
}

/// A story deletes as a client does: every event up to the delete's floor reads as dropped.
#[test]
fn a_story_deletes_and_the_history_reads_dropped_up_to_the_floor() {
    Story::new(model_deletable())
        .given::<Ledger>("a", [written("secret 0"), written("plain 1")])
        .delete::<Ledger>("a")
        .when::<Ledger, notes::Note>("a", notes::Note { text: "after".into() })
        .then_events::<Ledger>("a", [written("after")])
        .then_history::<Ledger>("a", [None, None, Some(written("after"))]);
}

#[test]
#[should_panic(expected = "then_history Ledger/a")]
fn a_story_fails_when_the_stored_history_differs() {
    Story::new(model())
        .given::<Ledger>("a", [written("secret 0")])
        .rewrite::<Erase>("a", &word("secret"))
        .when::<Ledger, notes::Note>("a", notes::Note { text: "after".into() })
        .then_events::<Ledger>("a", [written("after")])
        .then_history::<Ledger>("a", [Some(written("secret 0")), Some(written("after"))]);
}

#[test]
#[should_panic(expected = "story: rewrite Explode of Ledger/a")]
fn a_story_fails_when_its_rewrite_does_not_finish() {
    let _ = Story::new(model())
        .given::<Ledger>("a", [written("secret 0")])
        .with_limits(slow_pages())
        .rewrite::<Explode>("a", &word("secret"));
}

/// Where `secret` is left once ledger `id` is deleted, but for the record the instance keeps of a
/// rewrite that failed, for the retention window.
fn left_once_deleted(memory: &Memory, id: &str) -> Vec<String> {
    memory.rewrite(&ledger(id), &delete("gone")).unwrap();
    memory.settle_for(120_000).unwrap();
    assert!(memory.events(&stream(id)).unwrap().iter().all(|event| event.kind == DROPPED_KIND));
    let record = format!("Test.agg:Ledger/{id} gesta_rewrites");
    let mut left = memory.find("secret").unwrap();
    left.retain(|place| *place != record);
    left
}

/// What the platform was told of each dead letter of `at`: on Cloudflare, what it logs.
fn told(memory: &Memory, at: &Address) -> Vec<DeadLetter> {
    let name = model().object_name(at);
    let dead = memory.journal().into_iter().filter_map(|entry| match entry {
        JournalEntry::DeadLettered { from, dead } if from == name => Some(dead),
        _ => None,
    });
    dead.collect()
}

/// A run's report goes up the directory to the run object, and stays in each. The panic it reports
/// quotes a note.
#[test]
fn a_runs_failures_quote_nothing_anywhere() {
    let memory = Memory::new(model_deletable());
    memory.send(&ledger("a"), &note("a0", "secret a0")).unwrap();
    memory.rewrite_run("Explode", "x1", &secret()).unwrap();
    memory.settle().unwrap();
    let status = memory.rewrite_run_status("Explode", "x1").unwrap();
    let [failure] = status.failures.as_slice() else { panic!("{status:?}") };
    assert_eq!((failure.id.as_str(), failure.error.as_str()), ("a", "a handler panicked"));
    memory.close_rewrite_run("Explode", "x1").unwrap();
    memory.settle().unwrap();
    assert_eq!(left_once_deleted(&memory, "a"), Vec::<String>::new());

    // Run on the instance alone, it answers with the error itself.
    memory.send(&ledger("b"), &note("b0", "secret b0")).unwrap();
    let error = memory.rewrite(&ledger("b"), &explode("secret", "one")).unwrap_err();
    assert_eq!(error.to_string(), "panicked: a note holds secret");
}

/// An instance reads the run's input again when the run reaches it. After a deploy that reads it as
/// another shape, the refusal quotes the input, and the report does not.
#[test]
fn a_run_an_instance_refuses_for_its_input_quotes_nothing_anywhere() {
    let memory = Memory::new(model_deletable());
    memory.send(&ledger("a"), &note("a0", "secret a0")).unwrap();
    memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    memory.upgrade(model_with_redact_reshaped());
    memory.settle().unwrap();
    let refused = memory.rewrite(&ledger("a"), &redact("secret", "one")).unwrap_err();
    assert!(refused.to_string().contains("secret"), "{refused}");
    let status = memory.rewrite_run_status("Redact", "r1").unwrap();
    let [failure] = status.failures.as_slice() else { panic!("{status:?}") };
    let why = "it was refused, with an error that can quote its input";
    assert_eq!((failure.id.as_str(), failure.error.as_str()), ("a", why));
    memory.close_rewrite_run("Redact", "r1").unwrap();
    memory.settle().unwrap();
    assert_eq!(left_once_deleted(&memory, "a"), Vec::<String>::new());
}

/// A pass whose acknowledgements are all lost took effect, and its sender dead-letters it: closing the
/// run removes the input there too, not only at the directory's nodes.
#[test]
fn a_runs_dead_pass_keeps_no_input() {
    let memory = Memory::new(model_deletable());
    memory.set_limits(Limits { max_attempts: 1, ..Limits::default() }).unwrap();
    memory.send(&ledger("a"), &note("a0", "secret a0")).unwrap();
    memory.settle().unwrap();
    memory.rewrite_run("Redact", "r1", &secret()).unwrap();
    // The run object's one delivery, to the directory's root.
    let run = Address::run("rewrite:Redact.r1").unwrap();
    memory.set_faults(Faults { lose_ack: 1.0, ..Faults::default() });
    memory.alarm(&run).unwrap();
    memory.set_faults(Faults::default());
    let dead = memory.dead_letters(&run).unwrap();
    let [letter] = dead.as_slice() else { panic!("{dead:?}") };
    let pass = json!({
        "type": "control",
        "control": {
            "kind": "pass",
            "target": "rewrite:Redact.r1",
            "pass": 1,
            "from": "Test.run:rewrite/Redact.r1",
        },
    });
    assert_eq!(letter.message, pass);
    assert_eq!(told(&memory, &run), dead);

    memory.settle().unwrap();
    assert_eq!(memory.rewrite_run_status("Redact", "r1").unwrap().state, RunState::Complete);
    assert_eq!(texts(&memory, "a"), [json!("*** a0")]);
    memory.close_rewrite_run("Redact", "r1").unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.rewrite_run_status("Redact", "r1").unwrap().state, RunState::Closed);
    assert_eq!(memory.find("secret").unwrap(), Vec::<String>::new());
}

/// A saga that panics at a rewrite's outcome: the step is dead-lettered with what the saga was to
/// hear, but for the input and the error. The handler itself was given both.
#[test]
fn a_saga_step_that_cannot_hear_a_rewrite_is_dead_lettered_and_quotes_nothing() {
    for seed in 0..5 {
        let memory = Memory::new(model_with_sweeper());
        if seed > 0 {
            let faults = Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() };
            memory.set_faults(faults);
        }
        memory.send(&ledger("clumsy"), &note("c0", "secret c0")).unwrap();
        memory.send(&ledger("sweep"), &note("s0", "explode clumsy")).unwrap();
        memory.settle_for(3_600_000).unwrap();
        let dead = memory.dead_letters(&sweeper()).unwrap();
        let [letter] = dead.as_slice() else { panic!("seed {seed}: {dead:?}") };
        assert_eq!(letter.error, "the saga's handler panicked", "seed {seed}");
        let outcome = json!({
            "type": "outcome",
            "command": "$rewrite:Ledger/Explode",
            "payload": { "id": "clumsy", "input": null },
            "outcome": {
                "type": "rejected",
                "rejection": { "error": "a handler panicked", "changed": 0 },
            },
        });
        assert_eq!(letter.message, outcome, "seed {seed}");
        assert_eq!(told(&memory, &sweeper()), dead, "seed {seed}");
        memory.set_faults(Faults::default());
        assert_eq!(left_once_deleted(&memory, "clumsy"), Vec::<String>::new(), "seed {seed}");
    }
}

/// A rewrite its target refuses for good, here for want of it after a rollback, is dead-lettered
/// without its input. The refusal names no data, and stays.
#[test]
fn a_refused_rewrite_is_dead_lettered_without_its_input() {
    let memory = Memory::new(model_with_janitor(true));
    memory.send(&ledger("a"), &note("a0", "secret a0")).unwrap();
    memory.send(&ledger("ops"), &note("o0", "erase a")).unwrap();
    // The event reaches the policy, which stages the rewrite.
    memory.alarm(&ledger("ops")).unwrap();
    memory.upgrade(model_before_rewrites());
    memory.settle_for(3_600_000).unwrap();
    let dead = memory.dead_letters(&janitor()).unwrap();
    let [letter] = dead.as_slice() else { panic!("{dead:?}") };
    assert_eq!(
        (letter.target.as_str(), letter.error.as_str()),
        ("Test.agg:Ledger/a", "no rewrite Erase")
    );
    let sent = (&letter.message["rewrite"], &letter.message["input"]);
    assert_eq!(sent, (&json!("Erase"), &Json::Null));
    assert_eq!(told(&memory, &janitor()), dead);
    assert_eq!(left_once_deleted(&memory, "a"), Vec::<String>::new());
}

/// A policy's rewrite that fails is a dead letter, and no story may end with one.
#[test]
#[should_panic(expected = "Explode failed after 0 events: a handler panicked")]
fn a_story_fails_when_a_policys_rewrite_does() {
    Story::new(model_with_janitor(true))
        .given::<Ledger>("a", [written("secret 0")])
        .when::<Ledger, notes::Note>("ops", notes::Note { text: "explode a".into() })
        .then_events::<Ledger>("ops", [written("explode a")]);
}

// ---------------------------------------------------------------------------------------------
// Searches over a running rewrite.
// ---------------------------------------------------------------------------------------------

/// What must hold after every step once rewrite `r1` of ledger `a` was accepted: the ledger's
/// version stays at the rewrite's `through` until it ends, so nothing is decided against
/// history the rewrite has not reached; and once it is done, the ledger's own tables hold no
/// secret, but for what a projection's batch is made from, until its database takes the batch.
fn nothing_commits_during_r1_and_nothing_plain_after(memory: &Memory) -> Result<(), String> {
    let query =
        |sql: &str| memory.object_query(&ledger("a"), sql).map(rows).map_err(|e| e.to_string());
    let tables = memory.tables().map_err(|e| e.to_string())?;
    if !tables.get("Test.agg:Ledger/a").is_some_and(|tables| tables.contains("gesta_rewrites")) {
        return Ok(());
    }
    let rewrite = query("SELECT state, through FROM gesta_rewrites WHERE id = 'r1'")?;
    let Some(row) = rewrite.first() else { return Ok(()) };
    let (state, through) = (row[0].as_str().unwrap_or_default(), &row[1]);
    match state {
        "done" => {
            let mut plain = ledger_tables_hold(memory, "secret ");
            let others = "SELECT id FROM gesta_outbox WHERE instr(body || COALESCE(last_error, ''),
                          'secret ') > 0 AND json_extract(body, '$.type') <> 'rewrite_project'";
            if query(others)?.is_empty() {
                plain.retain(|at| at != "Test.agg:Ledger/a gesta_outbox");
            }
            if !plain.is_empty() {
                return Err(format!("r1 is done and the ledger still holds {plain:?}"));
            }
        }
        "failed" => return Err("r1 failed".into()),
        _ => {
            let version = query("SELECT version FROM gesta_meta")?;
            if version.first().map(|row| &row[0]) != Some(through) {
                return Err(format!(
                    "ledger a committed during r1: {version:?}, through {through}"
                ));
            }
        }
    }
    Ok(())
}

/// Twenty-five notes of ledger `a` (3 and 23 secret) archived as [`archived_notes`] has them,
/// then two more sent while it rewrites, as [`notes`] and `Texts` show them once it is done.
fn archived_and_redacted() -> Vec<Json> {
    (1..=27)
        .map(|n| match n {
            3 | 23 => json!(format!("*** {n}")),
            n => json!(format!("plain {n}")),
        })
        .collect()
}

/// Commands and deliveries racing a rewrite of an archived ledger that feeds a view key and a
/// projection, with one failed delivery or lost answer anywhere (and walks with a crash): no
/// command commits during the rewrite, nothing plain is left at the ledger once it is done, and
/// once settled the view, the database and the archive hold the rewritten history, the commands
/// sent during it included.
#[test]
fn commands_racing_a_rewrite_of_an_archived_ledger_end_as_its_rewritten_history() {
    let explored = Explorer::new(model_projected(false))
        .limits(Limits { directory: ROOT_ONLY, ..small_segments() })
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 400 })
        .walks(30, Bounds { deviations: 4, faults: 1, crashes: 1, depth: 400 })
        .invariant(nothing_commits_during_r1_and_nothing_plain_after)
        .check(|memory| {
            let expected = archived_and_redacted();
            let view = memory.read(&notes()).map_err(|e| e.to_string())?;
            if view.state != json!(expected) {
                return Err(format!("Notes holds {}", view.state));
            }
            let found = projected_texts(memory, "a");
            if found != (expected, json!(0)) {
                return Err(format!("the database holds {found:?}"));
            }
            let plain = memory.find("secret ").map_err(|e| e.to_string())?;
            if !plain.is_empty() {
                return Err(format!("plain text at {plain:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            let memory = world.memory();
            memory.migrate("DB", notes::MIGRATIONS).unwrap();
            for n in 1..=25 {
                let text =
                    if n == 3 || n == 23 { format!("secret {n}") } else { format!("plain {n}") };
                memory.send(&ledger("a"), &note(&n.to_string(), &text)).unwrap();
            }
            memory.settle().unwrap();
            let started = world.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
            assert!(matches!(started, RewriteResponse::Accepted { .. }), "{started:?}");
            for n in 26..=27 {
                world.send(&ledger("a"), &note(&n.to_string(), &format!("plain {n}"))).unwrap();
            }
        })
        .unwrap();
    println!("commands racing a rewrite of an archived ledger: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}

/// A decision that involves a rewriting ledger as a participant, sent once (its prepare a step
/// of its own), then sent again until answered: under every schedule, with one failed delivery
/// or lost answer, nothing commits at the ledger during the rewrite, the view never shows part
/// of the decision, and once settled both ledgers hold it once and `a` its rewritten notes.
#[test]
fn a_decision_racing_a_rewrite_of_its_participant_commits_whole_after_it_under_every_schedule() {
    let pairs = |memory: &Memory| -> Result<usize, String> {
        let view = memory.read(&notes()).map_err(|e| e.to_string())?;
        Ok(view.state.as_array().into_iter().flatten().filter(|t| *t == "plain pair").count())
    };
    // The decision's part at `a` lands before the rewrite (which then covers 11 events) or
    // after it (10): the search must reach both.
    let sides = std::rc::Rc::new(std::cell::RefCell::new(std::collections::BTreeSet::new()));
    let seen = sides.clone();
    let explored = Explorer::new(model())
        .limits(Limits { directory: ROOT_ONLY, ..slow_pages() })
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 400 })
        .invariant(nothing_commits_during_r1_and_nothing_plain_after)
        .invariant(move |memory| match pairs(memory)? {
            0 | 2 => Ok(()),
            n => Err(format!("the view shows {n} of the decision's 2 parts")),
        })
        .fingerprint(|memory| {
            Ok(json!({
                "0": texts(memory, "0"),
                "a": texts(memory, "a"),
                "view": memory.read(&notes()).map_err(|e| e.to_string())?.state,
            }))
        })
        .check(move |memory| {
            let through = "SELECT through FROM gesta_rewrites WHERE id = 'r1'";
            seen.borrow_mut().insert(value_at(memory, "a", through).as_u64());
            let found = texts(memory, "a");
            let mut expected = ten_redacted();
            expected.push(json!("plain pair"));
            if found != expected {
                return Err(format!("ledger a holds {found:?}"));
            }
            if texts(memory, "0") != [json!("plain pair")] {
                return Err("ledger 0 lacks its part".into());
            }
            Ok(())
        })
        .explore(|world| {
            let memory = world.memory();
            ten_notes(memory);
            memory.settle().unwrap();
            let decision = pair("p-1", "0", "a", "plain pair");
            let _ = world.decide_once(&decision);
            world.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
            let answered = world.decide(&decision).unwrap();
            assert!(matches!(answered, CommandResponse::Accepted { .. }), "{answered:?}");
        })
        .unwrap();
    println!("a decision racing a rewrite of its participant: {explored}");
    assert_eq!(*sides.borrow(), [Some(10), Some(11)].into(), "{explored}");
}
