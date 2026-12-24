//! View keys under load (M22): a delivery's batch applied in one transaction, and an overloaded
//! object that costs its senders no attempt.

mod meters;

use gesta_core::{Address, Mark, Message};
use gesta_host::{Note, SqlValue};
use gesta_memory::{Faults, JournalEntry, Memory};
use meters::{POISON, deliveries, load, meters, tick, ticks};
use serde_json::json;

/// Table `table` of `target`, as stored.
fn stored(memory: &Memory, target: &Address, table: &str) -> Vec<Vec<SqlValue>> {
    memory.object_query(target, &format!("SELECT * FROM {table} ORDER BY 1, 2")).unwrap()
}

// ---------------------------------------------------------------------------------------------
// A batch.
// ---------------------------------------------------------------------------------------------

/// Everything a key keeps of what it applied.
fn kept(memory: &Memory, target: &Address) -> Vec<Vec<Vec<SqlValue>>> {
    ["gesta_inbox", "gesta_checkpoints", "gesta_parked", "gesta_meta", "gesta_jobs"]
        .map(|table| match table {
            "gesta_parked" => memory
                .object_query(target, "SELECT source, seq, event, marks FROM gesta_parked")
                .unwrap_or_default(),
            table => stored(memory, target, table),
        })
        .to_vec()
}

/// A batch leaves a key as its items one by one would: applied, parked or already applied, each
/// answered for itself.
#[test]
fn a_batch_equals_its_items_one_by_one() {
    let source = meters();
    ticks(&source, "a", &[1, 2, 3, 4]);
    ticks(&source, "b", &[5, 6]);
    let (a, mut b) = (deliveries(&source, "a"), deliveries(&source, "b"));
    // b's first event follows a's third: a cause that comes later in the batch.
    let Message::Event { source: cause, event, .. } = a[2].clone() else { panic!("no event") };
    let Some(Message::Event { marks, .. }) = b.first_mut() else { panic!("no event") };
    let target = Mark::view_target("Load", "all");
    marks.push(Mark { target, source: cause, seq: event.seq, hlc: event.meta.hlc });
    let batch: Vec<Message> =
        [&a[0], &a[1], &a[0], &b[0], &b[1], &a[2], &a[3]].into_iter().cloned().collect();

    let (one_by_one, together) = (meters(), meters());
    let notes: Vec<Note> =
        batch.iter().map(|message| one_by_one.deliver(&load(), message).unwrap()).collect();
    assert_eq!(together.deliver_all(&load(), &batch).unwrap(), notes);
    use Note::{Applied, Duplicate, Parked};
    assert_eq!(notes, [Applied, Applied, Duplicate, Parked, Parked, Applied, Applied]);

    // One by one, b's events are released as soon as a's third is applied; in a batch, once it is.
    let state = |memory: &Memory| memory.read(&load()).unwrap().state;
    assert_eq!(
        state(&one_by_one),
        json!([["a", 1], ["a", 2], ["a", 3], ["b", 5], ["b", 6], ["a", 4]])
    );
    assert_eq!(
        state(&together),
        json!([["a", 1], ["a", 2], ["a", 3], ["a", 4], ["b", 5], ["b", 6]])
    );

    let batch: Vec<Message> = [a, b.split_off(1)].concat();
    assert_eq!(together.deliver_all(&load(), &batch).unwrap(), vec![Duplicate; 5]);

    // Without a cause to wait for, the rows are the same too.
    let (one_by_one, together) = (meters(), meters());
    let batch = deliveries(&source, "a");
    for message in &batch {
        one_by_one.deliver(&load(), message).unwrap();
    }
    together.deliver_all(&load(), &batch).unwrap();
    assert_eq!(kept(&together, &load()), kept(&one_by_one, &load()));
}

/// A batch with an item that fails, by a panic or an error, applies nothing, and its items are then
/// taken one by one: those before it are applied, it is dead-lettered (a panic is not retried),
/// and those after it follow.
#[test]
fn an_item_that_fails_holds_back_only_what_follows_it() {
    let memory = meters();
    ticks(&memory, "a", &[0]);
    memory.settle().unwrap();
    ticks(&memory, "a", &[1, 2, POISON, 4]);
    let batch = deliveries(&memory, "a");
    let before = kept(&memory, &load());
    memory.deliver_all(&load(), &batch).unwrap_err();
    assert_eq!(kept(&memory, &load()), before);

    let mut unreadable = batch[..3].to_vec();
    let Some(Message::Event { event, .. }) = unreadable.last_mut() else { panic!("no event") };
    event.payload = json!("not a tick");
    memory.deliver_all(&load(), &unreadable).unwrap_err();
    assert_eq!(kept(&memory, &load()), before);
    assert_eq!(memory.read(&load()).unwrap().state, json!([["a", 0]]));

    memory.alarm(&meters::meter("a")).unwrap();
    assert_eq!(memory.read(&load()).unwrap().state, json!([["a", 0], ["a", 1], ["a", 2]]));
    memory.settle().unwrap();
    assert_eq!(
        memory.read(&load()).unwrap().state,
        json!([["a", 0], ["a", 1], ["a", 2], ["a", 4]])
    );
    let dead = memory.dead_letters(&meters::meter("a")).unwrap();
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert_eq!(dead[0].message["event"]["payload"]["n"], POISON);
}

/// Every seed ends where a calm run does, with batches cut short by failed deliveries and sent
/// again after lost acknowledgements.
#[test]
fn batches_converge_through_faults() {
    for seed in 0..40 {
        let memory = meters();
        memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, overloaded: 0.3, seed });
        for n in 0..5 {
            ticks(&memory, "a", &[n, n, n]);
            ticks(&memory, "b", &[n, n]);
        }
        memory.settle().unwrap();
        let load = memory.read(&load()).unwrap();
        let heard: Vec<(String, i64)> = serde_json::from_value(load.state).unwrap();
        for (id, times) in [("a", 3), ("b", 2)] {
            let ns: Vec<i64> =
                heard.iter().filter(|(from, _)| from == id).map(|(_, n)| *n).collect();
            let expected: Vec<i64> = (0..5).flat_map(|n| vec![n; times]).collect();
            assert_eq!(ns, expected, "{id}, seed {seed}");
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Overload.
// ---------------------------------------------------------------------------------------------

/// An overloaded key costs its senders no attempt: nothing is dead-lettered however long it
/// lasts, and everything arrives once it ends.
#[test]
fn an_overloaded_object_counts_no_attempt() {
    let memory = meters();
    memory.set_faults(Faults { overloaded: 1.0, ..Faults::default() });
    ticks(&memory, "a", &[1, 2]);
    memory.settle_for(3_600_000 * 24).unwrap();
    let a = meters::meter("a");
    assert_eq!(memory.dead_letters(&a).unwrap(), []);
    let attempts = memory.object_query(&a, "SELECT MAX(attempts) FROM gesta_outbox").unwrap();
    assert_eq!(attempts, [[SqlValue::Integer(0)]]);
    assert_eq!(memory.read(&load()).unwrap().version, 0);

    memory.set_faults(Faults::default());
    memory.settle().unwrap();
    assert_eq!(memory.read(&load()).unwrap().state, json!([["a", 1], ["a", 2]]));
    let committed = |entry: &JournalEntry| matches!(entry, JournalEntry::Committed { .. });
    assert_eq!(memory.journal().iter().filter(|entry| committed(entry)).count(), 1);
    assert!(memory.send(&a, &tick("later", &[3])).is_ok());
}
