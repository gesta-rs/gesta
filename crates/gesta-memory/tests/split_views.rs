//! Split views (M22): a hot key folded by several partitions, and the root that combines them.
//! However reports are lost, repeated or late, the root ends at the combination of what every
//! partition holds, and nothing erased stays in any of them.

mod jars;
mod meters;

use std::collections::BTreeMap;
use std::sync::Arc;

use gesta_core::{Address, Combine, Envelope, Json, Keys, Model, View, ViewOf};
use gesta_host::follow::{Report, Standing};
use gesta_host::watch::{Frame, Mode, Point};
use gesta_host::{
    Applied, CommandResponse, Domain, HostError, Limits, Object, RewriteResponse, SqlConn,
    SqlValue, Token,
};
use gesta_memory::{Bounds, Crash, Explorer, Faults, Memory, SqliteConn};
use jars::{Build, Jar, Jarred, delete, jar, put, relabel};
use meters::{Ticked, all_ticks, limits, memory, meter, tick, ticking, ticks};
use serde_json::json;

fn part(n: u32) -> Address {
    Address::part("Ticks", n, "all")
}

fn ticked(memory: &Memory) -> Ticked {
    serde_json::from_value(memory.read(&all_ticks()).unwrap().state).unwrap()
}

fn token(answer: CommandResponse) -> Token {
    match answer {
        CommandResponse::Accepted { receipt } => Token::decode(&receipt.token).unwrap(),
        other => panic!("{other:?}"),
    }
}

fn merged(memory: &Memory, left: &Token, right: &Token) -> Token {
    pollster::block_on(memory.merge_tokens(left, right)).unwrap()
}

/// Twelve meters, each ticking three times.
fn tick_all(memory: &Memory) {
    for n in 0..3 {
        for id in 0..12 {
            ticks(memory, &format!("m{id}"), &[n * 100 + id]);
        }
    }
}

fn all() -> Ticked {
    (0..12).map(|id| (format!("m{id}"), (0..3).map(|n| n * 100 + id).collect())).collect()
}

#[test]
fn a_split_view_equals_the_same_view_unsplit() {
    let (split, whole) = (memory(ticking::<1>(Some(4), None)), memory(ticking::<1>(None, None)));
    for memory in [&split, &whole] {
        tick_all(memory);
        memory.settle().unwrap();
        assert_eq!(ticked(memory), all());
    }
    // Every partition holds some meters, no two the same one, and the root no event.
    let parts: Vec<Ticked> = (0..4)
        .map(|n| serde_json::from_value(split.read(&part(n)).unwrap().state).unwrap())
        .collect();
    assert!(parts.iter().all(|part| !part.is_empty()), "{parts:?}");
    assert_eq!(parts.iter().map(BTreeMap::len).sum::<usize>(), 12);
    assert_eq!(split.history(&all_ticks()).unwrap(), []);
    let tables = split.tables().unwrap();
    let root = &tables[&split.model().object_name(&all_ticks())];
    assert!(root.contains("gesta_parts"), "{root:?}");
}

#[test]
fn a_read_after_a_token_asks_the_partition_it_names() {
    let memory = memory(ticking::<1>(Some(4), None));
    ticks(&memory, "a", &[1]);
    let token = token(memory.send(&meter("b"), &tick("b-1", &[2])).unwrap());
    let read = memory.read_after(&all_ticks(), &token).unwrap();
    assert!(read.caught_up);
    let state: Ticked = serde_json::from_value(read.snapshot.state).unwrap();
    assert_eq!(state.get("b"), Some(&vec![2]));
}

/// A token may name sources of every partition. Each answers for its own: one that waited for the
/// others' would never catch up.
#[test]
fn a_read_after_a_token_of_many_sources_asks_each_of_their_partitions() {
    let memory = memory(ticking::<1>(Some(4), None));
    let mut joint = Token::new();
    for n in 0..12 {
        let sent = memory.send(&meter(&format!("m{n}")), &tick("t-1", &[n])).unwrap();
        joint = merged(&memory, &joint, &token(sent));
    }
    let read = memory.read_after(&all_ticks(), &joint).unwrap();
    assert!(read.caught_up);
    let state: Ticked = serde_json::from_value(read.snapshot.state).unwrap();
    assert_eq!(state.len(), 12, "{state:?}");
}

/// Each run ends with the root at the combination, whatever was lost on the way.
fn session(memory: &Memory, what: &str) {
    let mut watcher = None;
    for n in 1..=3 {
        for id in ["a", "b", "c"] {
            ticks(memory, id, &[n]);
        }
        memory.settle().unwrap();
        if watcher.is_none() {
            watcher = memory.watch(&all_ticks(), Mode::State, None, None).ok();
        }
    }
    memory.settle().unwrap();
    let expected: Ticked = ["a", "b", "c"].map(|id| (id.to_string(), vec![1, 2, 3])).into();
    assert_eq!(ticked(memory), expected, "{what}");
    let mut watcher = watcher.expect("a watch");
    let mut last = Json::Null;
    while let Some(Frame::State { state, .. }) = watcher.next_frame().unwrap() {
        last = state;
    }
    assert_eq!(last, json!(expected), "{what}: the watcher");
}

fn crashes(shard: usize) {
    let model = || ticking::<1>(Some(3), Some(1));
    let calm = memory(model());
    session(&calm, "calm");
    let steps = calm.steps();
    assert!(steps > 40, "{steps}");
    println!("{} crashed runs over {steps} steps, in 3 shards", 2 * steps);
    for step in (shard..steps).step_by(3) {
        for crash in [Crash::Before, Crash::After] {
            let memory = memory(model());
            memory.crash_at(step, crash);
            session(&memory, &format!("{crash:?} step {step}"));
        }
    }
}

mod a_crash_at_any_step_leaves_the_root_at_the_combination {
    #[test]
    fn shard_0() {
        super::crashes(0);
    }

    #[test]
    fn shard_1() {
        super::crashes(1);
    }

    #[test]
    fn shard_2() {
        super::crashes(2);
    }
}

#[test]
fn reports_converge_through_faults() {
    for seed in 0..40 {
        let memory = memory(ticking::<1>(Some(3), Some(2)));
        memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, overloaded: 0.2, seed });
        session(&memory, &format!("seed {seed}"));
    }
}

/// A root of `parts` partitions, called directly.
struct Root {
    db: SqliteConn,
    object: Object,
    /// The revision its partitions report.
    rev: u32,
}

impl Root {
    fn new(model: Model) -> Self {
        let object = Object::new(Arc::new(model), all_ticks()).unwrap().with_limits(limits());
        Self { db: SqliteConn::open_in_memory().unwrap(), object, rev: 1 }
    }

    /// The same root under another build.
    fn upgraded(self, model: Model, rev: u32) -> Self {
        Self { db: self.db, rev, ..Self::new(model) }
    }

    fn report(&self, part: u32, parts: u32, version: u64, state: Json) -> Result<(), HostError> {
        let point = Point { rev: self.rev, version, rewrites: 0 };
        let standing = Standing { point, state, merging: false, at: version };
        let report = Report { part, parts, standing };
        self.object.reported(&self.db, &report).map(|Applied { value, .. }| value)
    }

    /// The rows written so far.
    fn writes(&self) -> Vec<Vec<SqlValue>> {
        self.db.query("SELECT total_changes()", &[]).unwrap()
    }

    fn read(&self) -> (u64, Json) {
        let read = self.object.read(&self.db).unwrap();
        (read.version, read.state)
    }
}

#[test]
fn a_report_that_is_late_or_repeated_changes_nothing() {
    let root = Root::new(ticking::<1>(Some(2), None));
    root.report(0, 2, 2, json!({ "a": [1, 2] })).unwrap();
    root.report(1, 2, 1, json!({ "b": [9] })).unwrap();
    let held = (2, json!({ "a": [1, 2], "b": [9] }));
    assert_eq!(root.read(), held);
    let writes = root.writes();
    root.report(0, 2, 1, json!({ "a": [1] })).unwrap();
    root.report(0, 2, 2, json!({ "a": [1, 2] })).unwrap();
    root.report(1, 2, 1, json!({ "b": [9] })).unwrap();
    assert_eq!(root.read(), held);
    assert_eq!(root.writes(), writes);
}

/// A root asks a partition a token names, which may never have been written: a read creates no
/// storage at a key that was not either.
#[test]
fn an_empty_report_writes_nothing_at_a_key_never_written() {
    let root = Root::new(ticking::<1>(Some(2), None));
    root.report(1, 2, 0, json!({})).unwrap();
    assert_eq!(root.db.query("SELECT name FROM sqlite_master", &[]).unwrap(), [[]; 0]);
    assert_eq!(root.read(), (0, json!({})));
}

#[test]
fn the_number_of_partitions_is_fixed_at_the_first_write() {
    // At the root.
    let root = Root::new(ticking::<1>(Some(2), None));
    let refused = root.report(0, 3, 1, json!({})).unwrap_err();
    assert!(matches!(refused, HostError::SplitChanged { .. }), "{refused:?}");
    assert_eq!(refused.status(), 409);
    assert!(!refused.retryable());

    // At a partition, under a build that splits the view another way.
    let memory = memory(ticking::<1>(Some(2), None));
    tick_all(&memory);
    memory.settle().unwrap();
    let held = || {
        let sql = "SELECT part, parts, version, state FROM gesta_parts ORDER BY part";
        memory.object_query(&all_ticks(), sql).unwrap()
    };
    let before = held();
    memory.upgrade(ticking::<1>(Some(3), None));
    let refused = memory.read(&part(0)).and_then(|_| {
        ticks(&memory, "m0", &[7]);
        memory.settle().unwrap();
        memory.dead_letters(&meter("m0"))
    });
    match refused {
        Err(HostError::SplitChanged { recorded: 2, found: 3, .. }) => {}
        Ok(dead) => assert!(!dead.is_empty(), "applied under another split"),
        Err(other) => panic!("{other:?}"),
    }

    // The third partition never was: nothing there says how the key was split before. The root,
    // which holds the reports of two, takes none of its.
    for id in 0..12 {
        ticks(&memory, &format!("m{id}"), &[7]);
    }
    memory.settle().unwrap();
    assert!(memory.read(&part(2)).unwrap().version > 0, "no meter's events go to it");
    assert_eq!(held(), before);
    let refused = memory.read(&all_ticks()).unwrap_err();
    assert!(
        matches!(refused, HostError::SplitChanged { recorded: 2, found: 3, .. }),
        "{refused:?}"
    );
}

#[test]
fn a_view_is_split_from_its_first_deploy_for_good() {
    for (before, after) in [(None, Some(2)), (Some(2), None)] {
        let memory = memory(ticking::<1>(before, None));
        tick_all(&memory);
        memory.settle().unwrap();
        memory.upgrade(ticking::<1>(after, None));
        ticks(&memory, "m0", &[7]);
        memory.settle().unwrap();
        let dead = memory.dead_letters(&meter("m0")).unwrap();
        let root = memory.model().object_name(&all_ticks());
        let refused = memory.read(&all_ticks());
        let told = dead.iter().any(|dead| dead.error.contains("split"));
        assert!(
            told || matches!(refused, Err(HostError::NotSplit { .. })),
            "{before:?} to {after:?} at {root}: {dead:?}, {refused:?}"
        );
    }
}

/// Events staged for the key before its view was split are refused, one by one or in a batch: a
/// root that applied them would lose them at its partitions' first report.
#[test]
fn a_root_applies_no_event_staged_before_the_split() {
    for events in [1, 3] {
        let memory = memory(ticking::<1>(None, None));
        ticks(&memory, "m0", &(0..events).collect::<Vec<_>>());
        memory.upgrade(ticking::<1>(Some(2), None));
        memory.settle().unwrap();
        let dead = memory.dead_letters(&meter("m0")).unwrap();
        let refused = dead.iter().filter(|dead| dead.message["type"] == "event").count();
        assert_eq!(refused, events as usize, "{dead:?}");
        assert!(dead.iter().all(|dead| dead.error.contains("split")), "{dead:?}");
        assert_eq!(memory.history(&all_ticks()).unwrap(), []);
    }
}

/// Between the first partition's report of a new revision and the last's, the root holds states
/// that must not be combined: it says so, and shows neither.
#[test]
fn a_root_answers_nothing_while_its_partitions_are_of_two_revisions() {
    let root = Root::new(ticking::<1>(Some(3), None));
    root.report(0, 3, 1, json!({ "a": [1] })).unwrap();
    root.report(1, 3, 1, json!({ "b": [2] })).unwrap();
    let root = root.upgraded(ticking::<2>(Some(3), None), 2);
    let refused = |through: u64| {
        let error = root.object.read(&root.db).unwrap_err();
        let expected = HostError::Refolding { through, of: 2 };
        assert_eq!(error.to_string(), expected.to_string());
        assert!(error.retryable());
    };
    refused(0);
    root.report(0, 3, 1, json!({ "a": [2] })).unwrap();
    refused(1);
    let sql = "SELECT version, state FROM gesta_meta";
    let stored = root.db.query(sql, &[]).unwrap();
    assert_eq!(stored, [[2u32.into(), r#"{"a":[1],"b":[2]}"#.into()]], "combined too early");
    root.report(1, 3, 1, json!({ "b": [4] })).unwrap();
    assert_eq!(root.read(), (3, json!({ "a": [2], "b": [4] })));
}

#[test]
fn a_new_revision_is_shown_once_every_partition_has_it() {
    let memory = memory(ticking::<1>(Some(4), None));
    tick_all(&memory);
    memory.settle().unwrap();
    let mut watcher = memory.watch(&all_ticks(), Mode::State, None, None).unwrap();
    while watcher.next_frame().unwrap().is_some() {}
    memory.upgrade(ticking::<2>(Some(4), None));
    let doubled: Ticked =
        all().into_iter().map(|(id, ns)| (id, ns.iter().map(|n| n * 2).collect())).collect();
    assert_eq!(ticked(&memory), doubled);
    let mut last = None;
    while let Some(Frame::State { rev, state, .. }) = watcher.next_frame().unwrap() {
        last = Some((rev, state));
    }
    assert_eq!(last, Some((2, json!(doubled))));
}

// ---------------------------------------------------------------------------------------------
// Erasure.
// ---------------------------------------------------------------------------------------------

/// The label of every put, by jar.
struct Labels;

impl View for Labels {
    const NAME: &'static str = "Labels";
    type State = BTreeMap<String, Vec<String>>;

    fn initial(_: &str) -> Self::State {
        BTreeMap::new()
    }
}

impl ViewOf<Jar> for Labels {
    fn keys(_: &Envelope<Jarred>) -> Keys {
        Keys::one("all")
    }

    fn evolve(labels: &mut Self::State, e: &Envelope<Jarred>) {
        let label = match &e.event {
            Jarred::Put { label, .. } | Jarred::Carried { label, .. } => label.clone(),
            Jarred::Sealed { .. } => jars::SEALED_LABEL.to_string(),
        };
        labels.entry(e.stream.id.clone()).or_default().push(label);
    }
}

impl Combine for Labels {
    fn combine(_: &str, parts: &[Self::State]) -> Self::State {
        parts.iter().flatten().map(|(id, labels)| (id.clone(), labels.clone())).collect()
    }
}

fn labelled() -> Model {
    jars::builder::<1>(Build::default())
        .view::<Labels>(|v| v.of::<Jar>().unordered().split(3).relays(1))
        .build()
        .unwrap()
}

fn labels() -> Address {
    Address::view("Labels", "all")
}

fn erase(memory: &Memory) {
    let request = relabel("secret", "r-1");
    for _ in 0..50 {
        match memory.rewrite(&jar("a"), &request).unwrap() {
            RewriteResponse::Done { .. } => return,
            _ => memory.settle().map(|_| ()).unwrap(),
        }
    }
    panic!("the rewrite never ended");
}

#[test]
fn a_rewrite_and_a_delete_reach_the_partition_the_root_and_its_watchers() {
    let memory = jars::memory(labelled());
    for (id, label) in [("a", "secret one"), ("b", "plain"), ("c", "plain")] {
        memory.send(&jar(id), &put(&format!("{id}-1"), 1, label)).unwrap();
    }
    memory.settle().unwrap();
    let mut watcher = memory.watch(&labels(), Mode::State, None, None).unwrap();
    let first = watcher.next_frame().unwrap();
    assert!(format!("{first:?}").contains("secret one"), "{first:?}");

    erase(&memory);
    memory.settle().unwrap();
    assert_eq!(memory.find("secret").unwrap(), Vec::<String>::new());
    assert_eq!(memory.read(&labels()).unwrap().state["a"], json!(["*** one"]));
    let mut last = Json::Null;
    while let Some(Frame::State { state, .. }) = watcher.next_frame().unwrap() {
        last = state;
    }
    assert_eq!(last["a"], json!(["*** one"]), "a watcher is shown the rewritten state");

    memory.rewrite(&jar("a"), &delete("d-1")).unwrap();
    memory.settle().unwrap();
    assert_eq!(memory.find("*** one").unwrap(), Vec::<String>::new());
    assert_eq!(memory.read(&labels()).unwrap().state, json!({ "b": ["plain"], "c": ["plain"] }));
}

#[test]
fn a_read_after_rewrites_at_several_partitions_asks_each() {
    let memory = jars::memory(labelled());
    let ids = ["a", "b", "c", "d", "e", "f"];
    for id in ids {
        memory.send(&jar(id), &put(id, 1, "secret")).unwrap();
    }
    memory.settle().unwrap();
    let mut joint = Token::new();
    for id in ids {
        let RewriteResponse::Done { receipt } =
            memory.rewrite(&jar(id), &relabel("secret", "r-1")).unwrap()
        else {
            panic!("a history of one event is rewritten at once")
        };
        joint = merged(&memory, &joint, &Token::decode(&receipt.token).unwrap());
    }
    assert_eq!(joint.rewrites_for(&labels()).len(), ids.len());
    let read = memory.read_after(&labels(), &joint).unwrap();
    assert!(read.caught_up);
    let expected: BTreeMap<_, _> = ids.map(|id| (id, ["***"])).into();
    assert_eq!(read.snapshot.state, json!(expected));
}

#[test]
fn a_compacted_history_is_rewritten_at_its_partition() {
    let memory = jars::memory(labelled());
    for n in 1..=3 {
        memory.send(&jar("a"), &put(&n.to_string(), n, "secret")).unwrap();
    }
    memory.settle().unwrap();
    memory.compact(&jar("a")).unwrap();
    memory.settle().unwrap();
    assert!(memory.find("secret").unwrap().iter().any(|at| at.contains("part:Labels")));
    erase(&memory);
    memory.settle().unwrap();
    assert_eq!(memory.find("secret").unwrap(), Vec::<String>::new());
    assert_eq!(memory.read(&labels()).unwrap().state["a"], json!(["***", "***", "***"]));
}

#[test]
fn a_split_view_added_later_is_backfilled() {
    let meters = Model::builder("Test")
        .aggregate::<meters::Meter>(|a| a.handles::<meters::Tick>())
        .build()
        .unwrap();
    let memory = memory(meters);
    tick_all(&memory);
    memory.settle().unwrap();
    memory.upgrade(ticking::<1>(Some(4), None));
    ticks(&memory, "m0", &[999]);
    memory.backfill("view:Ticks").unwrap();
    memory.settle().unwrap();
    let mut expected = all();
    expected.get_mut("m0").unwrap().push(999);
    assert_eq!(ticked(&memory), expected);
}

// ---------------------------------------------------------------------------------------------
// Every schedule.
// ---------------------------------------------------------------------------------------------

/// A state of the split key holds, for each meter, a prefix of its ticks.
fn check_prefixes(state: &Json) -> Result<(), String> {
    let ticked: Ticked = serde_json::from_value(state.clone()).map_err(|e| e.to_string())?;
    let whole: Ticked =
        [("a".into(), vec![1, 2]), ("b".into(), vec![3]), ("c".into(), vec![4])].into();
    match ticked.iter().find(|(id, ns)| !whole.get(*id).is_some_and(|all| all.starts_with(ns))) {
        Some((id, ns)) => Err(format!("{id} shows {ns:?}")),
        None => Ok(()),
    }
}

/// Meters race their partitions' reports, a watcher and a read after a token. Under every
/// schedule each state shown holds a prefix of each meter's ticks, the read holds its command's
/// tick, and the last state holds every one.
#[test]
fn every_state_of_a_split_key_combines_a_prefix_of_each_source_under_every_schedule() {
    for (faults, crashes) in [(1, 0), (0, 1)] {
        let explored = Explorer::new(ticking::<1>(Some(2), Some(1)))
            .limits(Limits { max_attempts: 10, ..limits() })
            .bounds(Bounds { deviations: 1, faults, crashes, depth: 500 }.with_env())
            .invariant(|memory| {
                memory.watched(&all_ticks()).iter().try_for_each(|frame| match frame {
                    Frame::State { state, .. } => check_prefixes(state),
                    _ => Ok(()),
                })
            })
            .check(|memory| {
                let state = memory.read(&all_ticks()).map_err(|e| e.to_string())?.state;
                match state == json!({ "a": [1, 2], "b": [3], "c": [4] }) {
                    true => Ok(()),
                    false => Err(format!("the root ended at {state}")),
                }
            })
            // The root counts the reports it took, which the schedule decides.
            .fingerprint(|memory| Ok(json!(ticked(memory))))
            .explore(|world| {
                world.watch(&all_ticks(), Mode::State).expect("watch");
                world.send(&meter("a"), &tick("a-1", &[1])).expect("tick a");
                world.send(&meter("b"), &tick("b-1", &[3])).expect("tick b");
                world.send(&meter("c"), &tick("c-1", &[4])).expect("tick c");
                let sent = world.send(&meter("a"), &tick("a-2", &[2])).expect("tick a");
                let read = world.read_after(&all_ticks(), &token(sent)).expect("read");
                assert!(read.caught_up);
                check_prefixes(&read.snapshot.state).unwrap();
                assert_eq!(read.snapshot.state["a"], json!([1, 2]));
            })
            .unwrap();
        println!("split, {faults} faults and {crashes} crashes: {explored}");
        assert!(explored.schedules > 20, "{explored}");
    }
}
