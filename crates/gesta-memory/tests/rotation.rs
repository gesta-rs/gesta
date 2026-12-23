//! A vault pass must cover keys, not just streams with events. A successful pass leaves every
//! surviving box usable when the old binding and every isolate cache are gone.

mod club;
mod notes;

use club::*;
use gesta_core::{Address, Binding, Model, Vault, bindings::StoreSecret};
use gesta_host::{CommandResponse, HostError, Revealed, SqlValue, rotation::SHARDS};
use gesta_memory::{Crash, Memory};

type Root = Binding<StoreSecret>;
const B: Root = Binding::new("ROOT_B");
const C: Root = Binding::new("ROOT_C");
const KEYS: &str = "SELECT subject, root, wrapped, forgotten_at FROM gesta_keys";

fn under(active: Root, older: impl IntoIterator<Item = Root>) -> Model {
    builder().vault(Vault::root(active).older(older)).build().unwrap()
}

#[test]
fn two_passes_preserve_boxes_receipts_rejected_commands_keys_and_tombstones() {
    let memory = Memory::new(model());
    let first = accepted(send(&memory, "a", "1", &join("Ada")));
    accepted(send(&memory, "a", "2", &note_for("shared", "private")));
    accepted(send(&memory, "a", "3", &note_for("retired", "old")));
    accepted(send(&memory, "b", "4", &join("Bob")));
    accepted(send(&memory, "b", "5", &Erase::default()));
    let rejected = send(&memory, "c", "6", &note_for("unused", "orphan")).unwrap();
    assert!(matches!(rejected, CommandResponse::Rejected { .. }));
    let unused = key_rows(&memory, "unused");
    let own_tombstone = rows(&memory, "b", KEYS);
    let history = "SELECT * FROM gesta_events ORDER BY seq";
    let receipts = "SELECT * FROM gesta_receipts ORDER BY command_id";
    let events = rows(&memory, "a", history);
    let stored = rows(&memory, "a", receipts);
    let boxes = [
        boxed(&memory, "a", 1, "name"),
        boxed(&memory, "a", 2, "text"),
        boxed(&memory, "a", 3, "text"),
        boxed(&memory, "b", 1, "name"),
    ];

    memory.upgrade(under(B, [ROOT]));
    let start = memory.rotate_start("to-b", 0).unwrap();
    assert_ne!(start.source, start.target);
    assert_eq!(memory.rotate_start("other", 0).unwrap_err().status(), 409);
    // Until the fence moves, existing keys still work and a new writer cannot register.
    assert_eq!(send(&memory, "d", "7", &join("Dan")).unwrap_err().status(), 503);
    assert!(accepted(send(&memory, "a", "1", &join("Ada"))).duplicate);
    while memory.rotate_status().unwrap().advanced < SHARDS {
        memory.rotate_step().unwrap();
    }
    memory.forget("retired").unwrap();
    let named_tombstone = key_rows(&memory, "retired");
    accepted(send(&memory, "d", "7", &join("Dan")));
    let new_key = rows(&memory, "d", KEYS);
    let b = memory.rotate("to-b", 0).unwrap();
    assert!(b.complete && !b.inventory_unverified);
    assert_eq!(b.scanned, SHARDS);
    assert_eq!(rows(&memory, "d", KEYS), new_key);
    assert_eq!(memory.rotate_start("stale", 0).unwrap_err().status(), 409);
    assert_eq!(memory.rotate_start("to-b", 0).unwrap().target, b.target);

    memory.upgrade(under(C, [B]));
    let c = memory.rotate("to-c", 1).unwrap();
    assert_eq!(c.source, b.target);
    memory.upgrade(under(C, []));
    assert_eq!(rows(&memory, "a", history), events);
    assert_eq!(rows(&memory, "a", receipts), stored);
    assert_eq!(rows(&memory, "b", KEYS), own_tombstone);
    assert_eq!(key_rows(&memory, "retired"), named_tombstone);
    assert_eq!(text(&key_rows(&memory, "unused")[0][1]), c.target);
    assert_ne!(key_rows(&memory, "unused")[0][2], unused[0][2]);
    assert_eq!(
        memory.reveal(&boxes).unwrap(),
        [value("Ada"), value("private"), Ok(Revealed::Forgotten), Ok(Revealed::Forgotten)]
    );
    let again = accepted(send(&memory, "a", "1", &join("Ada")));
    assert!(again.duplicate);
    assert_eq!(again.reply, first.reply);
    assert!(accepted(send(&memory, "a", "2", &note_for("shared", "private"))).duplicate);
    accepted(send(&memory, "a", "8", &note_for("unused", "now used")));
    assert_eq!(memory.reveal(&[boxed(&memory, "a", 4, "text")]).unwrap(), [value("now used")]);
    assert!(matches!(
        send(&memory, "a", "9", &note_for("retired", "never")),
        Err(HostError::Forgotten { .. })
    ));
}

#[test]
fn a_rewrite_registers_a_first_own_key_even_if_the_build_that_rotates_it_removes_its_type() {
    let memory = Memory::new(notes::model());
    let ledger = notes::ledger("a");
    memory.send(&ledger, &notes::note("1", "secret")).unwrap();
    notes::done(memory.rewrite_waiting(&ledger, &notes::seal("secret", None, "r")).unwrap());
    let boxes = notes::texts(&memory, "a");
    let removed = Model::builder("Test")
        .aggregate::<Member>(|a| a.handles::<Join>())
        .vault(Vault::root(B).older([notes::ROOT]))
        .build()
        .unwrap();
    memory.upgrade(removed);
    memory.rotate("to-b", 0).unwrap();
    let restored = Model::builder("Test")
        .aggregate::<notes::Ledger>(|a| a.handles::<notes::Note>())
        .vault(Vault::root(B))
        .build()
        .unwrap();
    memory.upgrade(restored);
    assert_eq!(memory.reveal(&boxes).unwrap(), [value("secret")]);
}

/// An aggregate creates its key table with its first key, so an inventory finds instances without
/// one. Where the table must exist, its absence is damage: in an instance of an older schema,
/// which holds every table, and in a key object.
#[test]
fn an_inventory_passes_an_instance_that_never_sealed_but_not_a_damaged_holder() {
    let holding = || {
        let memory = Memory::new(notes::model());
        memory.send(&notes::ledger("a"), &notes::note("1", "plain")).unwrap();
        let tables = "SELECT name FROM sqlite_master WHERE name = 'gesta_keys'";
        assert!(memory.object_query(&notes::ledger("a"), tables).unwrap().is_empty());
        memory
    };
    let memory = holding();
    memory.vault_inventory().unwrap();
    assert!(!memory.rotate_status().unwrap().inventory_unverified);

    let memory = holding();
    memory
        .object_query(&notes::ledger("a"), "UPDATE gesta_meta SET schema = 11 RETURNING id")
        .unwrap();
    let damaged = memory.vault_inventory().unwrap_err();
    assert!(matches!(damaged, HostError::Corrupt(_)), "{damaged}");

    let memory = Memory::new(model());
    accepted(send(&memory, "a", "1", &join("Ada")));
    accepted(send(&memory, "a", "2", &note_for("shared", "private")));
    memory.vault_inventory().unwrap();
    memory.object_query(&Address::key("shared"), "DROP TABLE gesta_keys").unwrap();
    let damaged = memory.vault_inventory().unwrap_err();
    assert!(matches!(damaged, HostError::Corrupt(_)), "{damaged}");
}

#[test]
fn a_bad_wrap_stops_the_pass_before_the_cursor_moves() {
    let memory = Memory::new(model());
    accepted(send(&memory, "a", "1", &join("Ada")));
    let original = rows(&memory, "a", KEYS);
    rows(&memory, "a", "UPDATE gesta_keys SET wrapped = 'bad'");
    memory.upgrade(under(B, [ROOT]));
    assert!(memory.rotate("to-b", 0).is_err());
    let stopped = memory.rotate_status().unwrap();
    assert!(!stopped.complete && stopped.failure.is_some());
    assert!(memory.rotate_step().is_err());
    assert_eq!(memory.rotate_status().unwrap().scanned, stopped.scanned);
    rows(&memory, "a", &format!("UPDATE gesta_keys SET wrapped = '{}'", text(&original[0][2])));
    assert!(memory.rotate("to-b", 0).unwrap().complete);
    memory.upgrade(under(B, []));
    assert_eq!(memory.reveal(&[boxed(&memory, "a", 1, "name")]).unwrap(), [value("Ada")]);
}

fn retry<T>(call: impl Fn() -> Result<T, HostError>) -> Result<T, HostError> {
    match call() {
        Err(HostError::VaultUnavailable(_)) => call(),
        result => result,
    }
}

/// A lost answer after any commit must converge to the very same wraps and receipts.
fn rotate_once(memory: &Memory) -> Vec<Vec<SqlValue>> {
    accepted(retry(|| send(memory, "a", "1", &join("Ada"))));
    accepted(retry(|| send(memory, "a", "2", &note_for("shared", "private"))));
    memory.upgrade(under(B, [ROOT]));
    let status = retry(|| memory.rotate("to-b", 0)).unwrap();
    assert!(status.complete && status.failure.is_none());
    memory.upgrade(under(B, []));
    let boxes = [boxed(memory, "a", 1, "name"), boxed(memory, "a", 2, "text")];
    assert_eq!(memory.reveal(&boxes).unwrap(), [value("Ada"), value("private")]);
    let mut result = rows(memory, "a", KEYS);
    result.extend(key_rows(memory, "shared"));
    result.extend(rows(memory, "a", "SELECT * FROM gesta_receipts ORDER BY command_id"));
    result
}

#[test]
fn crashes_around_every_registration_fence_page_visit_and_ack_converge() {
    let calm = Memory::new(model());
    let expected = rotate_once(&calm);
    for step in 0..calm.steps() {
        for crash in [Crash::Before, Crash::After] {
            let memory = Memory::new(model());
            memory.crash_at(step, crash);
            assert_eq!(rotate_once(&memory), expected, "{crash:?} at {step}");
        }
    }
}
