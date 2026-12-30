//! What each object stores: the tables its kind creates on first touch, and the groups it creates
//! before their first write. A new object pays only for what it uses; a read creates nothing; a
//! group made in a call that rolls back is gone; and a table found missing is healed.

mod coins;
mod notes;

use std::collections::{BTreeMap, BTreeSet};

use gesta_host::{CommandResponse, HostError, RewriteResponse};
use gesta_memory::Memory;
use serde_json::json;

const CORE: &[&str] = &["gesta_dead", "gesta_jobs", "gesta_lanes", "gesta_meta", "gesta_outbox"];

/// The tables a kind creates on first touch, by the kind's tag in object names.
fn eager(kind: &str) -> BTreeSet<&'static str> {
    let own: &[&str] = match kind {
        "agg" => &["gesta_events", "gesta_held", "gesta_listed", "gesta_receipts", "gesta_routed"],
        "view" => &["gesta_checkpoints", "gesta_inbox"],
        "policy" | "saga" => &["gesta_checkpoints"],
        "dir" => &[
            "gesta_barrier",
            "gesta_dir",
            "gesta_pass",
            "gesta_run_failed",
            "gesta_run_input",
            "gesta_waits",
        ],
        "run" => &[
            "gesta_hot",
            "gesta_late",
            "gesta_pass",
            "gesta_run",
            "gesta_run_failed",
            "gesta_waits",
        ],
        "key" => &["gesta_keys"],
        "proj" => &["gesta_outages", "gesta_status"],
        other => panic!("no kind {other}"),
    };
    CORE.iter().chain(own).copied().collect()
}

/// The groups created before their first write, and their tables.
const LAZY: &[(&str, &[&str])] = &[
    ("keys", &["gesta_keys"]),
    ("key_floor", &["gesta_key_floor"]),
    ("close", &["gesta_close", "gesta_close_waits"]),
    ("park", &["gesta_grouped", "gesta_parked", "gesta_skipped"]),
    ("archive", &["gesta_garbage", "gesta_segment_sources", "gesta_segments"]),
    ("refold", &["gesta_refold"]),
    ("decisions", &["gesta_decisions", "gesta_intents"]),
    ("rewrites", &["gesta_rewrite_changes", "gesta_rewrite_reached", "gesta_rewrites"]),
    ("backfill", &["gesta_fed", "gesta_pokes"]),
    ("compaction", &["gesta_compaction", "gesta_holders", "gesta_route_base"]),
    ("recalls", &["gesta_recall_segments", "gesta_recalls"]),
    (
        "merge",
        &[
            "gesta_feed_rewrites",
            "gesta_feeds",
            "gesta_gos",
            "gesta_merge",
            "gesta_merge_marks",
            "gesta_merging",
        ],
    ),
    (
        "heard",
        &[
            "gesta_rewrite_heard",
            "gesta_rewrite_pass",
            "gesta_rewrite_pending",
            "gesta_rewritten_at",
        ],
    ),
];

/// The lazy groups a kind may create.
fn lazy(kind: &str) -> &'static [&'static str] {
    match kind {
        "agg" => &[
            "keys",
            "key_floor",
            "archive",
            "refold",
            "decisions",
            "rewrites",
            "backfill",
            "compaction",
        ],
        "view" => &["park", "archive", "refold", "merge", "heard", "recalls"],
        "policy" | "saga" => &["park"],
        "dir" | "run" => &["close"],
        "key" => &["key_floor"],
        _ => &[],
    }
}

/// The kind's tag in an object's name, `{Model}.{tag}:{Name}/{key}`.
fn kind_of(object: &str) -> &str {
    let (_, rest) = object.split_once('.').expect("a model");
    rest.split_once(':').expect("a kind").0
}

/// Each written object's lazy groups, checking that it holds its kind's eager tables and, beyond
/// them, only whole groups its kind may create. An object only read holds no tables. A closed
/// run's fence at a leaf nothing else has written is one table alone, and is left out.
fn groups(memory: &Memory) -> BTreeMap<String, BTreeSet<&'static str>> {
    let mut held = BTreeMap::new();
    for (object, tables) in memory.tables().unwrap() {
        if tables.is_empty() || tables.iter().eq(["gesta_close"]) {
            continue;
        }
        let kind = kind_of(&object);
        let tables: BTreeSet<&str> = tables.iter().map(String::as_str).collect();
        let eager = eager(kind);
        let missing: Vec<_> = eager.difference(&tables).collect();
        assert!(missing.is_empty(), "{object} lacks {missing:?}");
        let mut rest: BTreeSet<&str> = tables.difference(&eager).copied().collect();
        let mut groups = BTreeSet::new();
        for (group, members) in LAZY {
            let present = members.iter().filter(|table| rest.contains(*table)).count();
            if present == 0 {
                continue;
            }
            assert_eq!(present, members.len(), "{object} holds part of {group}: {tables:?}");
            assert!(lazy(kind).contains(group), "{object} holds {group}, not its kind's");
            for table in *members {
                rest.remove(table);
            }
            groups.insert(*group);
        }
        assert!(rest.is_empty(), "{object} holds {rest:?}, in no group");
        held.insert(object, groups);
    }
    held
}

/// The objects that hold a lazy group, and which.
fn with_lazy(memory: &Memory) -> BTreeMap<String, BTreeSet<&'static str>> {
    groups(memory).into_iter().filter(|(_, groups)| !groups.is_empty()).collect()
}

fn set(groups: &[&'static str]) -> BTreeSet<&'static str> {
    groups.iter().copied().collect()
}

/// Commands, deliveries to views and a policy, and reads make objects of five kinds (a merged
/// view's first route plans a run), each with only its kind's eager tables but for the merge
/// every new key of a merged view runs. A decision a saga sends adds the decisions group to the
/// two pots it involves; the saga, the policy and the pot it never involved add nothing.
#[test]
fn a_new_object_holds_its_kinds_eager_tables_and_a_group_only_once_it_writes_one() {
    let memory = Memory::new(coins::reactive());
    coins::fill(&memory, "a", 5);
    memory.settle().unwrap();
    memory.read(&coins::total()).unwrap();
    memory.read(&coins::purse("a")).unwrap();
    let held = groups(&memory);
    let kinds: BTreeSet<&str> = held.keys().map(|object| kind_of(object)).collect();
    assert_eq!(kinds, BTreeSet::from(["agg", "dir", "policy", "run", "view"]));
    let merged = |memory: &Memory| -> BTreeMap<String, BTreeSet<&'static str>> {
        groups(memory)
            .into_iter()
            .filter(|(object, _)| kind_of(object) == "view")
            .map(|(object, _)| (object, set(&["merge"])))
            .collect()
    };
    assert_eq!(with_lazy(&memory), merged(&memory));

    coins::fill(&memory, "tray", 10);
    memory.settle().unwrap();
    let held = groups(&memory);
    for pot in ["Coins.agg:Pot/box", "Coins.agg:Pot/tray"] {
        assert!(held[pot].contains("decisions"), "{pot}: {:?}", held[pot]);
    }
    assert_eq!(held["Coins.agg:Pot/a"], set(&[]));
    let quiet: Vec<_> = held
        .iter()
        .filter(|(object, _)| matches!(kind_of(object), "saga" | "policy" | "dir" | "run"))
        .collect();
    assert!(quiet.iter().any(|(object, _)| kind_of(object) == "saga"), "{held:?}");
    assert!(quiet.iter().all(|(_, groups)| groups.is_empty()), "{quiet:?}");
}

/// A rewrite run makes a run object with only its kind's eager tables, and a key object that adds
/// the fence its first key checks. Closing the run adds the close group along its walk. The ledgers it reaches add the rewrites group, and the backfill group its pokes write; the
/// merged view the rewrites reach adds the heard group beside its merge.
#[test]
fn a_rewrite_run_makes_run_and_key_objects_and_adds_only_the_groups_it_writes() {
    let memory = Memory::new(notes::model());
    notes::take_notes(&memory, &["a", "b"], 2);
    memory.send(&notes::ledger("a"), &notes::note("s", "a secret")).unwrap();
    memory.settle().unwrap();
    memory.rewrite_run("SealText", "x1", &json!({ "word": "secret", "to": "ann" })).unwrap();
    memory.settle().unwrap();
    let status = memory.rewrite_run_status("SealText", "x1").unwrap();
    assert_eq!(status.state, gesta_host::RunState::Complete, "{status:?}");
    let held = groups(&memory);
    let kinds: BTreeSet<&str> = held.keys().map(|object| kind_of(object)).collect();
    assert!(kinds.is_superset(&BTreeSet::from(["agg", "dir", "key", "run", "view"])), "{kinds:?}");
    assert!(held["Test.agg:Ledger/a"].contains("rewrites"), "{held:?}");
    for (object, groups) in &held {
        match kind_of(object) {
            "agg" => {
                assert!(groups.is_subset(&set(&["rewrites", "backfill"])), "{object}: {groups:?}")
            }
            "view" => assert!(groups.is_subset(&set(&["heard", "merge"])), "{object}: {groups:?}"),
            "key" => assert_eq!(groups, &set(&["key_floor"]), "{object}"),
            _ => assert_eq!(groups, &set(&[]), "{object}"),
        }
    }

    memory.close_rewrite_run("SealText", "x1").unwrap();
    memory.settle().unwrap();
    let held = groups(&memory);
    for object in ["Test.run:rewrite/SealText.x1", "Test.dir:Ledger/"] {
        assert_eq!(held[object], set(&["close"]), "{object}");
    }
    assert!(!held["Test.agg:Ledger/a"].contains("close"));
}

/// A rewrite whose handler panics inside the request rolls back the rewrites group it created.
/// The object forgets it held the group: the next command reads no rewrite, and the next
/// rewrite creates the group again.
#[test]
fn a_group_made_in_a_call_that_rolls_back_is_gone_and_made_again() {
    let memory = Memory::new(notes::model());
    memory.send(&notes::ledger("a"), &notes::note("n1", "a secret")).unwrap();
    let error = memory.rewrite(&notes::ledger("a"), &notes::explode("secret", "r1")).unwrap_err();
    assert_eq!(error.status(), 500, "{error}");
    assert_eq!(with_lazy(&memory).get("Test.agg:Ledger/a"), None);

    let accepted = memory.send(&notes::ledger("a"), &notes::note("n2", "after")).unwrap();
    assert!(matches!(accepted, CommandResponse::Accepted { .. }), "{accepted:?}");
    let answer = memory.rewrite(&notes::ledger("a"), &notes::erase("secret", "r2")).unwrap();
    assert!(matches!(answer, RewriteResponse::Done { .. }), "{answer:?}");
    assert_eq!(with_lazy(&memory).get("Test.agg:Ledger/a"), Some(&set(&["rewrites"])));
}

#[test]
fn timing_a_commit_and_planning_heads_add_no_sql_or_wakes() {
    use gesta_host::{
        Object, Row, SqlConn, SqlError, SqlValue,
        observe::{Fact, Transaction},
    };
    use gesta_sqlite::SqliteConn;
    use std::{cell::Cell, sync::Arc, time::Duration};

    struct Counted {
        db: SqliteConn,
        queries: Cell<usize>,
        sizes: Cell<usize>,
    }
    impl SqlConn for Counted {
        fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<Row>, SqlError> {
            self.queries.set(self.queries.get() + 1);
            self.db.query(sql, params)
        }
        fn database_size(&self) -> Result<u64, SqlError> {
            self.sizes.set(self.sizes.get() + 1);
            self.db.database_size()
        }
    }

    let run = |enabled: bool| {
        let source = Object::new(Arc::new(coins::viewed()), coins::pot("a")).unwrap();
        let db = Counted {
            db: SqliteConn::open_in_memory().unwrap(),
            queries: Cell::new(0),
            sizes: Cell::new(0),
        };
        let mut facts = Vec::new();
        let mut wakes = Vec::new();
        for _ in 0..2 {
            let guard = enabled.then(|| Transaction::begin(&source));
            let before = db.db.total_changes();
            db.db.begin().unwrap();
            let result = source.handle(&db, &coins::filling("first", 3), 100).unwrap();
            db.db.commit().unwrap();
            wakes.push(result.alarm);
            if let Some(guard) = guard {
                guard.finish(db.db.total_changes() != before, None, Duration::ZERO, |fact| {
                    facts.push(fact)
                });
            }
        }
        let guard = enabled.then(|| Transaction::begin(&source));
        let before = db.db.total_changes();
        db.db.begin().unwrap();
        let plan = source.plan_drain(&db, 137).unwrap();
        db.db.commit().unwrap();
        wakes.push(plan.alarm);
        if let Some(guard) = guard {
            guard.finish(db.db.total_changes() != before, None, Duration::ZERO, |fact| {
                facts.push(fact)
            });
            let delays: Vec<_> = facts
                .iter()
                .filter_map(|fact| match fact {
                    Fact::OutboxLateness { delay, .. } => Some(delay.as_millis()),
                    _ => None,
                })
                .collect();
            assert!(!plan.value.is_empty());
            assert_eq!(delays, vec![37; plan.value.lanes.len()]);
            assert_eq!(
                facts
                    .iter()
                    .filter(|fact| matches!(fact, Fact::Commit { events: 1, bytes: Some(_), .. }))
                    .count(),
                1
            );
        }
        (db.queries.get(), db.sizes.get(), db.db.total_changes(), wakes, plan.value)
    };
    assert_eq!(run(false), run(true));
}

/// A table found missing (a write before its group was made: a bug) fails the call that finds
/// it. The next call creates every table and commits, and memory answers it with `Healed`; the
/// object then works through commands, deliveries and reads, holding every table, as an object
/// made before groups did, and creates nothing more.
#[test]
fn a_missing_table_is_healed_by_creating_every_table() {
    use gesta_host::observe::{Fact, Warning};

    let memory = Memory::new(coins::viewed()).with_observations();
    coins::fill(&memory, "a", 5);
    memory.settle().unwrap();
    memory.object_query(&coins::pot("a"), "DROP TABLE gesta_receipts").unwrap();

    let fill = |n: i64| {
        let request = gesta_host::CommandRequest {
            command: "Fill".into(),
            payload: json!({ "n": n }),
            meta: gesta_core::SendMeta { command_id: format!("fill-{n}"), ..Default::default() },
        };
        memory.send(&coins::pot("a"), &request)
    };
    memory.take_observations();
    let error = fill(6).unwrap_err();
    assert!(error.to_string().contains("no such table: gesta_receipts"), "{error}");
    assert!(
        !memory
            .take_observations()
            .iter()
            .any(|obs| matches!(obs.fact, Fact::Commit { .. } | Fact::Warning { .. }))
    );
    match fill(6) {
        Err(HostError::Healed { object, table }) => {
            assert_eq!((object.as_str(), table.as_str()), ("Coins.agg:Pot/a", "gesta_receipts"));
        }
        other => panic!("expected Healed, got {other:?}"),
    }
    let every = memory.tables().unwrap()["Coins.agg:Pot/a"].clone();
    assert!(every.len() > eager("agg").len() + 20, "{every:?}");

    assert!(matches!(fill(7), Ok(CommandResponse::Accepted { .. })));
    memory.settle().unwrap();
    assert_eq!(coins::balance(&memory, "a").0, json!(18));
    assert_eq!(coins::state(&memory, &coins::purse("a")), json!(18));
    assert_eq!(memory.tables().unwrap()["Coins.agg:Pot/a"], every);
    let observations = memory.take_observations();
    assert_eq!(
        observations
            .iter()
            .filter(|obs| matches!(
                obs.fact,
                Fact::Warning { kind: Warning::RepairedSchema, count: 1 }
            ))
            .count(),
        1
    );
    assert_eq!(
        observations
            .iter()
            .filter(|obs| matches!(obs.fact, Fact::Commit { events: 1, .. }))
            .count(),
        2
    );
}
