//! Handler projections and history: one added after history exists hears all of it, archived
//! events included, in order, and a read after a token waits while its route lags; a rewrite or
//! a delete tells it of each event it was sent that changed, and entries still waiting go out
//! rewritten, never as they were.

mod notes;

use std::sync::atomic::{AtomicU64, Ordering};

use gesta_core::StreamId;
use gesta_host::{CommandResponse, DomainExt, RewriteResponse, RunState, Token};
use gesta_memory::{Faults, Limits, Memory};
use notes::{
    Copies, CopyStore, delete, done, erase, ledger, model, model_with_copies, note, redact,
    small_segments,
};
use serde_json::{Value as Json, json};

const HOUR: u64 = 3_600_000;

/// Numbers commands: ids are unique across a test's writes.
static NEXT: AtomicU64 = AtomicU64::new(0);

/// Archive early, and dead-letter after the default 10 attempts.
fn limits() -> Limits {
    Limits { max_attempts: Limits::default().max_attempts, ..small_segments() }
}

fn copying(deletable: bool) -> (Memory, CopyStore) {
    let store = CopyStore::default();
    let memory = Memory::new(model_with_copies(deletable)).with_handlers(store.handlers()).unwrap();
    memory.set_limits(limits()).unwrap();
    (memory, store)
}

fn write(memory: &Memory, id: &str, texts: &[&str]) -> Token {
    let mut token = None;
    for text in texts {
        let command_id = format!("{id}-{}", NEXT.fetch_add(1, Ordering::Relaxed));
        match memory.send(&ledger(id), &note(&command_id, text)).unwrap() {
            CommandResponse::Accepted { receipt } => {
                token = Some(Token::decode(&receipt.token).unwrap());
            }
            other => panic!("{other:?}"),
        }
    }
    token.unwrap()
}

fn held(store: &CopyStore, id: &str) -> Vec<(u64, Json)> {
    store.held(id)
}

fn numbered(texts: &[&str]) -> Vec<(u64, Json)> {
    texts.iter().zip(1..).map(|(text, seq)| (seq, json!(text))).collect()
}

/// The keys of every call of `kind` (`"write"` or `"rewrite"`).
fn keys(store: &CopyStore, kind: &str) -> Vec<String> {
    let copied = store.0.borrow();
    copied.calls.iter().filter(|(k, _)| *k == kind).flat_map(|(_, keys)| keys.clone()).collect()
}

fn saw_secret(store: &CopyStore) -> bool {
    store.0.borrow().seen.iter().any(|text| text.as_str().is_some_and(|t| t.contains("secret")))
}

fn stream(id: &str) -> StreamId {
    StreamId::new("Ledger", id)
}

/// What memory keeps of `Copies` for ledger `id` when it was given no handler: (seq, text).
fn kept(memory: &Memory, id: &str) -> Vec<(u64, Json)> {
    let entries = memory.sink("Copies").into_iter().filter(|entry| entry.stream == stream(id));
    entries.map(|entry| (entry.seq, entry.event["text"].clone())).collect()
}

#[test]
fn without_a_handler_memory_keeps_each_entry_once_and_applies_rewrites_and_deletes() {
    let memory = Memory::new(model_with_copies(true));
    memory.set_limits(limits()).unwrap();
    memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed: 1, ..Faults::default() });
    write(&memory, "a", &["secret 0", "plain 1", "secret 2"]);
    write(&memory, "b", &["kept"]);
    memory.settle().unwrap();
    assert_eq!(kept(&memory, "a"), numbered(&["secret 0", "plain 1", "secret 2"]));
    let first = memory.sink("Copies").into_iter().next().map(|entry| entry.key);
    assert_eq!(first.as_deref(), Some("Copies/Ledger/a/1"));
    done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    memory.settle().unwrap();
    assert_eq!(kept(&memory, "a"), numbered(&["*** 0", "plain 1", "*** 2"]));
    done(memory.rewrite(&ledger("a"), &delete("d1")).unwrap());
    memory.settle().unwrap();
    assert_eq!(kept(&memory, "a"), []);
    assert_eq!(kept(&memory, "b"), numbered(&["kept"]));
    for id in ["a", "b"] {
        assert_eq!(memory.dead_letters(&ledger(id)).unwrap(), [], "{id}");
    }
}

#[test]
fn a_handler_added_after_history_exists_hears_all_of_it_archived_events_included_in_order() {
    let store = CopyStore::default();
    let memory = Memory::new(model()).with_handlers(store.handlers()).unwrap();
    memory.set_limits(limits()).unwrap();
    let a: Vec<String> = (1..=30).map(|n| format!("plain {n}")).collect();
    let a: Vec<&str> = a.iter().map(String::as_str).collect();
    write(&memory, "a", &a);
    write(&memory, "b", &["one", "two"]);
    memory.settle().unwrap();
    assert!(!memory.segments(&ledger("a")).unwrap().is_empty(), "nothing was archived");

    memory.upgrade(model_with_copies(false));
    memory.backfill("projection:Copies").unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.backfill_status("projection:Copies").unwrap().state, RunState::Complete);
    assert_eq!(held(&store, "a"), numbered(&a));
    assert_eq!(held(&store, "b"), numbered(&["one", "two"]));
    // Each stream's writes came in seq order.
    let writes = keys(&store, "write");
    for id in ["a", "b"] {
        let prefix = format!("Copies/Ledger/{id}/");
        let seqs: Vec<u64> =
            writes.iter().filter_map(|key| key.strip_prefix(&prefix)?.parse().ok()).collect();
        assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]), "{id}: {seqs:?}");
    }
}

#[test]
fn handled_after_a_token_waits_while_the_handlers_route_is_lagging() {
    let store = CopyStore::default();
    let memory = Memory::new(model()).with_handlers(store.handlers()).unwrap();
    memory.set_limits(limits()).unwrap();
    write(&memory, "a", &["one", "two", "three"]);
    memory.settle().unwrap();
    memory.upgrade(model_with_copies(false));
    // Sent after the rollout: its route is lagging, so its own entry is not staged live.
    let token = write(&memory, "a", &["four"]);
    let caught_up = pollster::block_on(memory.handled::<Copies>(&token)).unwrap();
    assert!(caught_up.caught_up, "{caught_up:?}");
    assert_eq!(held(&store, "a"), numbered(&["one", "two", "three", "four"]));
}

#[test]
fn a_rewrite_tells_the_handler_old_and_new_of_each_event_it_was_sent_that_changed() {
    let (memory, store) = copying(false);
    write(&memory, "a", &["secret 0", "plain 1", "secret 2"]);
    memory.settle().unwrap();
    done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    memory.settle().unwrap();
    assert_eq!(held(&store, "a"), numbered(&["*** 0", "plain 1", "*** 2"]));
    assert_eq!(keys(&store, "rewrite"), ["Copies/Ledger/a/1", "Copies/Ledger/a/3"]);
}

#[test]
fn an_erase_tells_the_handler_its_dropped_events_are_gone() {
    let (memory, store) = copying(false);
    write(&memory, "a", &["secret 0", "plain 1", "secret 2"]);
    memory.settle().unwrap();
    done(memory.rewrite(&ledger("a"), &erase("secret", "e1")).unwrap());
    memory.settle().unwrap();
    assert_eq!(held(&store, "a"), [(2, json!("plain 1"))]);
}

#[test]
fn a_delete_tells_the_handler_each_event_of_the_instance_is_gone() {
    let (memory, store) = copying(true);
    write(&memory, "a", &["one", "two", "three"]);
    write(&memory, "b", &["kept"]);
    memory.settle().unwrap();
    done(memory.rewrite(&ledger("a"), &delete("d1")).unwrap());
    memory.settle().unwrap();
    assert_eq!(held(&store, "a"), []);
    assert_eq!(held(&store, "b"), numbered(&["kept"]));
}

#[test]
fn entries_still_waiting_when_the_rewrite_runs_go_out_rewritten() {
    let (memory, store) = copying(false);
    store.0.borrow_mut().down = true;
    write(&memory, "a", &["secret 0", "plain 1", "secret 2"]);
    memory.settle_for(HOUR).unwrap();
    assert_eq!(held(&store, "a"), []);
    done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    store.0.borrow_mut().down = false;
    memory.settle_for(HOUR).unwrap();
    assert_eq!(held(&store, "a"), numbered(&["*** 0", "plain 1", "*** 2"]));
    assert!(!saw_secret(&store), "{:?}", store.0.borrow().seen);
}

/// A rewrite of several pages runs on the instance's alarm, and the drain holds back its handler
/// entries, due all along, until their copies are rewritten.
#[test]
fn the_drain_holds_back_a_handlers_entries_while_their_source_rewrites() {
    let (memory, store) = copying(false);
    // History in pages of 4, one page an alarm.
    let slow = Limits { archive_keep: 1_000, segment_rows: 4, refold_pages: 1, ..limits() };
    memory.set_limits(slow).unwrap();
    let plain: Vec<String> = (0..10).map(|n| format!("plain {n}")).collect();
    write(&memory, "a", &plain.iter().map(String::as_str).collect::<Vec<_>>());
    memory.settle().unwrap();
    // Not settled: their entries are due when the rewrite starts.
    write(&memory, "a", &["secret 10", "secret 11", "secret 12", "secret 13"]);
    let running = |memory: &Memory| {
        let answer = memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
        matches!(answer, RewriteResponse::Accepted { .. })
    };
    assert!(running(&memory), "the rewrite ran inside its request");
    let mut alarms = 0;
    while running(&memory) {
        memory.alarm(&ledger("a")).unwrap();
        assert_eq!(held(&store, "a").len(), 10, "an entry went out during the rewrite");
        alarms += 1;
        assert!(alarms < 20, "the rewrite never ends");
    }
    assert!(alarms > 1, "{alarms}");
    memory.settle().unwrap();
    let mut expected: Vec<&str> = plain.iter().map(String::as_str).collect();
    expected.extend(["*** 10", "*** 11", "*** 12", "*** 13"]);
    assert_eq!(held(&store, "a"), numbered(&expected));
    assert!(!saw_secret(&store), "{:?}", store.0.borrow().seen);
}

#[test]
fn a_dead_lettered_entry_hears_no_rewrite_and_a_replay_sends_it_rewritten() {
    let (memory, store) = copying(false);
    store.0.borrow_mut().refuse.push("Copies/Ledger/a/1".into());
    write(&memory, "a", &["secret 0", "plain 1", "secret 2"]);
    memory.settle_for(HOUR).unwrap();
    assert_eq!(memory.dead_letters(&ledger("a")).unwrap().len(), 1);
    done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    memory.settle_for(HOUR).unwrap();
    assert_eq!(held(&store, "a"), []);

    store.0.borrow_mut().refuse.clear();
    memory.replay("Copies", &stream("a")).unwrap();
    memory.settle_for(HOUR).unwrap();
    assert_eq!(held(&store, "a"), numbered(&["*** 0", "plain 1", "*** 2"]));
    assert!(!saw_secret(&store), "{:?}", store.0.borrow().seen);
    assert!(!keys(&store, "rewrite").contains(&"Copies/Ledger/a/1".to_string()));
}

/// A handler whose route has not yet been sent an event (still lagging) is told nothing of its
/// rewrite: discovery later sends it the rewritten version.
#[test]
fn a_rewrite_before_a_handlers_backfill_reaches_the_events_tells_it_nothing() {
    let store = CopyStore::default();
    let memory = Memory::new(model()).with_handlers(store.handlers()).unwrap();
    memory.set_limits(limits()).unwrap();
    write(&memory, "a", &["secret 0", "plain 1"]);
    memory.settle().unwrap();
    memory.upgrade(model_with_copies(false));
    done(memory.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap());
    memory.backfill("projection:Copies").unwrap();
    memory.settle().unwrap();
    assert_eq!(held(&store, "a"), numbered(&["*** 0", "plain 1"]));
    assert_eq!(keys(&store, "rewrite"), Vec::<String>::new());
    assert!(!saw_secret(&store));
}
