//! Compaction under every schedule within bounds (M22): racing the deliveries, the backfills and
//! the rewrites it must not get ahead of. Every consumer of the fixture adds up what it hears, so
//! one that hears an event and the roll-up that stands for it counts too much, and one that hears
//! neither counts too little.

mod jars;

use gesta_core::{Json, Model, ModelBuilder};
use gesta_host::{Limits, RewriteResponse};
use gesta_memory::{Bounds, Explorer, Memory};
use jars::{
    BringForward, Build, Jar, LateEach, LateShelf, MIGRATIONS, Put, counted, delete, held, jar,
    model, put, relabel, seal, stream, sum, table,
};
use serde_json::json;

/// One directory node, and pages of a row or two, so every job takes several steps. Discovery's
/// hold one event: a commit stages the first page itself, so only a consumer with a second to come
/// can be behind when a removal starts.
fn limits() -> Limits {
    Limits {
        directory: gesta_core::directory::Shape { depth: 0, leaf: 256 },
        compact_rows: 2,
        discover_rows: 1,
        ..Limits::default()
    }
}

/// One deviation from the default order, with one lost or failed delivery, or with one crash:
/// each search runs as the two, side by side.
#[derive(Debug, Clone, Copy)]
enum With {
    AFault,
    ACrash,
}

fn explorer(with: With) -> Explorer {
    explorer_of(model(Build::default()), with)
}

fn explorer_of(model: Model, with: With) -> Explorer {
    let (faults, crashes) = match with {
        With::AFault => (1, 0),
        With::ACrash => (0, 1),
    };
    Explorer::new(model).limits(limits()).bounds(Bounds {
        deviations: 1,
        faults,
        crashes,
        depth: 600,
    })
}

macro_rules! searches {
    ($($(#[$doc:meta])* $name:ident($with:ident) $body:block)+) => {$(
        $(#[$doc])*
        mod $name {
            use super::*;

            fn search($with: With) $body

            #[test]
            fn with_a_fault() {
                search(With::AFault);
            }

            #[test]
            fn with_a_crash() {
                search(With::ACrash);
            }
        }
    )+};
}

/// What a schedule may not decide: the jar's state, and what each consumer holds of it. (The
/// version moves with the roll-up, which the schedule may put before a command or after it.)
fn holds(memory: &Memory) -> Json {
    json!([held(memory, "a"), counted(memory, "a", false), sum(memory, "Shelf", "all").total])
}

fn check_counts(memory: &Memory, total: i64) -> Result<(), String> {
    if held(memory, "a").total != total {
        return Err(format!("the jar holds {:?}", held(memory, "a")));
    }
    let mut counts = counted(memory, "a", false);
    counts.push(("Shelf", sum(memory, "Shelf", "all").total));
    match counts.iter().find(|(_, counts)| *counts != total) {
        Some((consumer, counts)) => Err(format!("{consumer} counts {counts}, not {total}")),
        None => Ok(()),
    }
}

/// Every event before the roll-up went, to the keeper and out of the jar.
fn check_removed(memory: &Memory) -> Result<(), String> {
    let status = memory.compaction_status(&jar("a")).map_err(|e| e.to_string())?;
    if status.floor != status.base || status.removing || status.base == 0 {
        return Err(format!("not removed: {status:?}"));
    }
    let kept = memory.kept(&stream("a"));
    if !kept.iter().map(|event| event.seq).eq(1..=status.base) {
        return Err(format!(
            "the keeper holds {:?}",
            kept.iter().map(|e| e.seq).collect::<Vec<_>>()
        ));
    }
    Ok(())
}

/// Nothing anywhere holds `word`.
fn check_erased(memory: &Memory, word: &str) -> Result<(), String> {
    let mut found = memory.find(word).map_err(|e| e.to_string())?;
    let sunk = memory.sink("Copies");
    found.extend(
        sunk.iter()
            .filter(|e| e.event.to_string().contains(word))
            .map(|e| format!("sink {}", e.key)),
    );
    let kept = memory.kept(&stream("a"));
    found.extend(
        kept.iter()
            .filter(|e| e.payload.to_string().contains(word))
            .map(|e| format!("kept {}", e.seq)),
    );
    match found.is_empty() {
        true => Ok(()),
        false => Err(format!("{word} at {found:?}")),
    }
}

/// A jar compacted once and settled, with two puts since: what the searches of a recall start
/// from. `*` becomes `***`, so a copy rewritten twice shows.
/// The roll-up carries the label `carried`.
fn compacted(memory: &Memory, label: &str, carried: &str) {
    for n in 1..=2 {
        memory.send(&jar("a"), &put(&n.to_string(), n, label)).unwrap();
    }
    memory.send(&jar("a"), &put("3", 3, carried)).unwrap();
    memory.settle().unwrap();
    memory.compact(&jar("a")).unwrap();
    memory.settle().unwrap();
    for n in 4..=5 {
        memory.send(&jar("a"), &put(&n.to_string(), n, label)).unwrap();
    }
}

/// Jars with one consumer, or none: what a late view's searches run on, for fewer steps.
fn bare() -> ModelBuilder {
    Model::builder("Test")
        .aggregate::<Jar>(|a| a.handles::<Put>())
        .compaction::<BringForward>(|c| c)
}

/// `view` starts from the jar's history, from a roll-up of it, or from a later one, as the
/// schedule has it (the commit after the upgrade finds it behind), and in every schedule counts
/// each coin once.
fn late_view(
    with: With,
    view: &'static str,
    key: &'static str,
    add: fn(ModelBuilder) -> ModelBuilder,
) {
    let explored = explorer_of(bare().build().unwrap(), with)
        .fingerprint(move |memory| Ok(json!([held(memory, "a"), sum(memory, view, key).total])))
        .check(move |memory| {
            let counts = sum(memory, view, key);
            if (held(memory, "a").total, counts.total) != (15, 15) {
                return Err(format!("the jar holds {:?}, {view} {counts:?}", held(memory, "a")));
            }
            check_removed(memory)
        })
        .explore(|world| {
            let memory = world.memory();
            for n in 1..=3 {
                memory.send(&jar("a"), &put(&n.to_string(), n, "coin")).unwrap();
            }
            memory.settle().unwrap();
            world.compact(&jar("a")).unwrap();
            memory.upgrade(add(bare()).build().unwrap());
            world.send(&jar("a"), &put("4", 4, "coin")).unwrap();
            world.compact(&jar("a")).unwrap();
            world.send(&jar("a"), &put("5", 5, "coin")).unwrap();
        })
        .unwrap();
    println!("a compaction racing {view}'s backfill, {with:?}: {explored}");
    assert!(explored.schedules > 30, "{explored}");
}

searches! {
/// A compaction racing the deliveries of the events it stands for, and a command after it.
a_compaction_racing_deliveries_loses_and_repeats_nothing(with) {
    let explored = explorer(with)
        .fingerprint(|memory| Ok(holds(memory)))
        .check(|memory| {
            check_counts(memory, 1 + 2 + 3 + 4).and_then(|()| check_removed(memory))
        })
        .explore(|world| {
            world.memory().migrate("DB", MIGRATIONS).unwrap();
            for n in 1..=3 {
                world.send(&jar("a"), &put(&n.to_string(), n, "coin")).unwrap();
            }
            world.compact(&jar("a")).unwrap();
            world.send(&jar("a"), &put("4", 4, "coin")).unwrap();
        })
        .unwrap();
    println!("a compaction racing deliveries, {with:?}: {explored}");
    assert!(explored.schedules > 30, "{explored}");
}

/// A view that streams a jar's history to its own key, added while the jar is compacted twice.
a_compaction_racing_a_streaming_backfill_reaches_the_view_once(with) {
    late_view(with, "LateEach", "a", |model| {
        model.view::<LateEach>(|v| v.of::<Jar>().keyed_by_source())
    });
}

/// A view that merges every jar's history at one key, added while the jar is compacted twice.
a_compaction_racing_a_merging_backfill_reaches_the_view_once(with) {
    late_view(with, "LateShelf", "all", |model| model.view::<LateShelf>(|v| v.of::<Jar>()));
}

/// A rewrite sent while a second compaction removes what the first left: each copy, with a
/// consumer or with the keeper, is rewritten once, whether the jar had already removed its event,
/// had handed it to the keeper and not yet removed it, or still held it.
a_rewrite_racing_a_removal_rewrites_every_copy_once(with) {
    let explored = explorer(with)
        .fingerprint(|memory| Ok(holds(memory)))
        .check(|memory| {
            let labels = |rows: Vec<String>| match rows.iter().all(|label| label == "***") {
                true => Ok(()),
                false => Err(format!("labels {rows:?}")),
            };
            check_counts(memory, 15)?;
            check_removed(memory)?;
            labels(table(memory, "rows", "a").into_iter().map(|(_, _, label)| label).collect())?;
            let text = |json: &Json| json["label"].as_str().unwrap_or_default().to_string();
            labels(memory.sink("Copies").iter().map(|entry| text(&entry.event)).collect())?;
            labels(memory.kept(&stream("a")).iter().map(|event| text(&event.payload)).collect())?;
            let heard = sum(memory, "Shelf", "all").heard;
            match heard.iter().all(|line| line.ends_with(" ***")) {
                true => Ok(()),
                false => Err(format!("the shelf heard {heard:?}")),
            }
        })
        .explore(|world| {
            world.memory().migrate("DB", MIGRATIONS).unwrap();
            compacted(world.memory(), "*", "*");
            world.compact(&jar("a")).unwrap();
            let started = world.rewrite(&jar("a"), &relabel("*", "r1")).unwrap();
            assert!(matches!(started, RewriteResponse::Accepted { .. }), "{started:?}");
        })
        .unwrap();
    println!("a rewrite racing a removal, {with:?}: {explored}");
    assert!(explored.schedules > 30, "{explored}");
}

/// The same race, sealing: every copy ends sealed, and nothing holds the label in plain.
a_sealing_rewrite_racing_a_removal_leaves_no_plain_copy(with) {
    let explored = explorer(with)
        .fingerprint(|memory| Ok(holds(memory)))
        .check(|memory| check_erased(memory, "secret"))
        .explore(|world| {
            world.memory().migrate("DB", MIGRATIONS).unwrap();
            // The roll-ups' labels are plain: `SealLabel` seals puts alone.
            compacted(world.memory(), "secret", "plain");
            world.send(&jar("a"), &put("6", 6, "plain")).unwrap();
            world.compact(&jar("a")).unwrap();
            world.rewrite(&jar("a"), &seal("secret", None, "s1")).unwrap();
        })
        .unwrap();
    println!("a sealing rewrite racing a removal, {with:?}: {explored}");
    assert!(explored.schedules > 30, "{explored}");
}

/// A delete sent while a second compaction runs: nothing of the jar is left with anyone.
a_delete_racing_a_removal_leaves_nothing(with) {
    let explored = explorer(with)
        .fingerprint(|memory| Ok(holds(memory)))
        .check(|memory| {
            check_counts(memory, 0)?;
            check_erased(memory, "secret")?;
            match memory.kept(&stream("a")).len() + memory.sink("Copies").len() {
                0 => Ok(()),
                n => Err(format!("{n} copies in stores")),
            }
        })
        .explore(|world| {
            world.memory().migrate("DB", MIGRATIONS).unwrap();
            compacted(world.memory(), "secret", "secret");
            world.compact(&jar("a")).unwrap();
            world.rewrite(&jar("a"), &delete("d1")).unwrap();
        })
        .unwrap();
    println!("a delete racing a removal, {with:?}: {explored}");
    assert!(explored.schedules > 30, "{explored}");
}
}
