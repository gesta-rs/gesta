//! Handler projections under every schedule: memory, given no handler, keeps what each handler
//! projection is sent ([`Memory::sink`]), as a store that dedupes by key would. After every step
//! of every schedule, what it holds of a stream is a prefix of the stream, in order; at the end,
//! all of it, rewritten where a rewrite changed it.

mod notes;

use gesta_core::directory::Shape;
use gesta_host::{Limits, RewriteResponse};
use gesta_memory::{Bounds, Explorer, Memory};
use notes::{ledger, model, model_with_copies, note, redact};
use serde_json::{Value as Json, json};

/// What memory keeps of `Copies` for ledger `id`: (seq, text), in the order each first arrived.
fn kept(memory: &Memory, id: &str) -> Vec<(u64, Json)> {
    let entries = memory.sink("Copies").into_iter().filter(|entry| entry.stream.id == id);
    entries.map(|entry| (entry.seq, entry.event["text"].clone())).collect()
}

/// After every step: each ledger's entries are its seqs 1, 2, 3, … in order, never one ahead.
fn a_prefix(memory: &Memory, ids: &[&str]) -> Result<(), String> {
    for id in ids {
        let kept = kept(memory, id);
        if kept.iter().zip(1..).any(|((seq, _), expected)| *seq != expected) {
            return Err(format!("the store holds {kept:?} of {id}"));
        }
    }
    Ok(())
}

fn texts(texts: &[&str]) -> Vec<(u64, Json)> {
    texts.iter().zip(1..).map(|(text, seq)| (seq, json!(text))).collect()
}

/// One directory node: these searches are not about the directory's walk.
fn limits() -> Limits {
    Limits { directory: Shape { depth: 0, leaf: 256 }, discover_rows: 2, ..Limits::default() }
}

#[test]
fn sink_deliveries_racing_commands_hold_each_stream_in_order_under_every_schedule() {
    // No crashes: a sink delivery is no crash step, and a fault already fails it or loses its
    // answer, which is what a crash before or after it would do.
    let explored = Explorer::new(model_with_copies(false))
        .limits(limits())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 300 })
        // The `Notes` view merges both ledgers in arrival order, which the schedule decides;
        // what the store holds of each ledger must not depend on it.
        .fingerprint(|memory| Ok(json!([kept(memory, "a"), kept(memory, "b")])))
        .invariant(|memory| a_prefix(memory, &["a", "b"]))
        .check(|memory| {
            let (a, b) = (kept(memory, "a"), kept(memory, "b"));
            if (&a, &b) != (&texts(&["a 1", "a 2", "a 3"]), &texts(&["b 1", "b 2"])) {
                return Err(format!("the store holds {a:?} and {b:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            for (id, n) in [("a", 1), ("b", 1), ("a", 2), ("b", 2), ("a", 3)] {
                world.send(&ledger(id), &note(&format!("{id}{n}"), &format!("{id} {n}"))).unwrap();
            }
        })
        .unwrap();
    println!("sink deliveries racing commands: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}

#[test]
fn a_sink_backfill_racing_commands_holds_the_whole_stream_in_order_under_every_schedule() {
    let explored = Explorer::new(model())
        .limits(limits())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 1, depth: 600 })
        .invariant(|memory| a_prefix(memory, &["a"]))
        .check(|memory| {
            let a = kept(memory, "a");
            if a != texts(&["one", "two", "three", "four", "five", "six"]) {
                return Err(format!("the store holds {a:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            // History before the handler projection existed, then the build that adds it.
            for (n, text) in ["one", "two", "three", "four"].iter().enumerate() {
                world.memory().send(&ledger("a"), &note(&format!("h{n}"), text)).unwrap();
            }
            world.memory().settle().unwrap();
            world.rollout(model_with_copies(false));
            world.rolled_out();
            world.backfill("projection:Copies").unwrap();
            for (n, text) in ["five", "six"].iter().enumerate() {
                world.send(&ledger("a"), &note(&format!("l{n}"), text)).unwrap();
            }
        })
        .unwrap();
    println!("a sink backfill racing commands: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}

#[test]
fn a_rewrite_racing_sink_deliveries_leaves_the_store_rewritten_under_every_schedule() {
    let explored = Explorer::new(model_with_copies(false))
        .limits(limits())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 1, depth: 600 })
        .invariant(|memory| a_prefix(memory, &["a"]))
        .check(|memory| {
            let a = kept(memory, "a");
            if a != texts(&["*** 0", "plain 1", "*** 2", "plain 3"]) {
                return Err(format!("the store holds {a:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            for n in 0..4 {
                let text = if n % 2 == 0 { format!("secret {n}") } else { format!("plain {n}") };
                world.memory().send(&ledger("a"), &note(&n.to_string(), &text)).unwrap();
            }
            // The entries are still on their way when the rewrite starts.
            let started = world.rewrite(&ledger("a"), &redact("secret", "r1")).unwrap();
            assert!(
                matches!(started, RewriteResponse::Accepted { .. } | RewriteResponse::Done { .. }),
                "{started:?}"
            );
        })
        .unwrap();
    println!("a rewrite racing sink deliveries: {explored}");
    assert!(explored.schedules > 10, "{explored}");
}
