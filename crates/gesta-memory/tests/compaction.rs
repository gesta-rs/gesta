//! Compacting an instance (M22): the roll-up, what folds and consumers start from after it, and
//! the removal of what it stands for.

mod jars;

use std::collections::BTreeSet;

use gesta_core::{Address, Json, KitError, Model, ModelBuilder};
use gesta_host::{
    CompactStep, Compacted, CompactionStatus, Cursor, HostError, ItemOutcome, LaneReport, Note,
    Object, RemovedPage, RewriteResponse, RunState, SealKeys,
    watch::{self, Frame, Mode},
};
use gesta_memory::{ArchiveFaults, Crash, Faults, Limits, Memory, SqliteConn, Watcher};
use jars::{
    BringForward, Build, Held, Jar, LateShelf, Put, Relabel, Shelf, assert_counted, builder,
    counted, delete, fill, held, jar, jars, memory, model, put, relabel, small, stream, sum, table,
};
use serde_json::json;

fn status(memory: &Memory, id: &str) -> CompactionStatus {
    memory.compaction_status(&jar(id)).unwrap()
}

/// The seqs memory's keeper holds of jar `id`.
fn kept(memory: &Memory, id: &str) -> Vec<u64> {
    memory.kept(&stream(id)).iter().map(|event| event.seq).collect()
}

/// The seqs jar `id` stores, locally or archived: its history, dropped events left out.
fn stored(memory: &Memory, id: &str) -> Vec<u64> {
    let events = memory.events(&stream(id)).unwrap();
    events.iter().filter(|event| !event.is_dropped()).map(|event| event.seq).collect()
}

/// The archive's keys that hold aggregates' events, those no instance refers to included.
fn archived(memory: &Memory) -> Vec<String> {
    memory.archive_keys().into_iter().filter(|key| key.contains("/events-")).collect()
}

fn count(memory: &Memory, target: &Address, table: &str) -> i64 {
    let rows = memory.object_query(target, &format!("SELECT COUNT(*) FROM {table}")).unwrap();
    match rows.first().and_then(|row| row.first()) {
        Some(gesta_host::SqlValue::Integer(n)) => *n,
        other => panic!("{other:?}"),
    }
}

// ---------------------------------------------------------------------------------------------
// The roll-up.
// ---------------------------------------------------------------------------------------------

/// A compaction leaves the state as it was, moves the version past its roll-up, and reaches no
/// consumer: each still counts what it counted, a policy sends nothing, and the events before the
/// roll-up are with the keeper alone.
#[test]
fn a_compaction_keeps_the_state_and_reaches_no_consumer() {
    let memory = jars();
    fill(&memory, "src", 30);
    memory.settle().unwrap();
    let (before, shelf) = (held(&memory, "src"), sum(&memory, "Shelf", "all"));

    let answer = memory.compact(&jar("src")).unwrap();
    assert_eq!(answer, Compacted { version: 31, rolled: 1, base: 30, floor: 0 });
    assert_eq!(held(&memory, "src"), before);
    memory.settle().unwrap();

    assert_eq!(held(&memory, "src"), before);
    assert_counted(&memory, "src", false, 465);
    assert_eq!(sum(&memory, "Shelf", "all"), shelf);
    assert_eq!(memory.read(&jar("echo")).unwrap().version, 30);
    assert_eq!(kept(&memory, "src"), (1..=30).collect::<Vec<_>>());
    assert_eq!(stored(&memory, "src"), [31]);
    let expected = CompactionStatus {
        version: 31,
        base: 30,
        floor: 30,
        removed: 30,
        // Shelf's key, Each's key, Rows and Copies: every consumer that keeps copies.
        holders: 4,
        ..CompactionStatus::default()
    };
    assert_eq!(status(&memory, "src"), expected);

    // Life goes on: the next events reach everyone.
    fill(&memory, "src", 2);
    memory.settle().unwrap();
    assert_eq!(held(&memory, "src"), Held { total: 465 + 32 + 33, label: "src33".into() });
    assert_counted(&memory, "src", false, 465 + 32 + 33);
}

/// A cursor holds across a compaction: an events watch resumes at positions since removed, without
/// a gap, each a dropped event; a state watch is shown the same state at the new version.
#[test]
fn watchers_resume_across_a_compaction_without_a_gap() {
    let memory = jars();
    fill(&memory, "src", 30);
    memory.settle().unwrap();
    // Every entry until the watch has caught up.
    let entries = |watch: &mut Watcher<'_>| {
        let mut entries = Vec::new();
        while let Some(frame) = watch.next_frame().unwrap() {
            if let Frame::Events { entries: page } = frame {
                entries.extend(page.into_iter().map(|e| (e.position, e.event.is_dropped())));
            }
        }
        entries
    };
    let expected = |range: std::ops::RangeInclusive<u64>, removed: u64| {
        range.map(|position| (position, position <= removed)).collect::<Vec<_>>()
    };
    let mut events = memory.watch(&jar("src"), Mode::Events, None, None).unwrap();
    assert_eq!(entries(&mut events), expected(1..=30, 0));
    let mut state = memory.watch(&jar("src"), Mode::State, None, None).unwrap();
    let Some(Frame::State { version: 30, state: before, .. }) = state.next_frame().unwrap() else {
        panic!("no state at 30")
    };

    memory.compact(&jar("src")).unwrap();
    memory.settle().unwrap();
    assert_eq!(status(&memory, "src").floor, 30);
    let Some(Frame::State { version: 31, state: after, .. }) = state.next_frame().unwrap() else {
        panic!("no state at 31")
    };
    assert_eq!(after, before);
    assert_eq!(entries(&mut events), expected(31..=31, 30));

    let from = |position| Some(watch::Cursor::Events(position));
    let mut resumed = memory.watch(&jar("src"), Mode::Events, from(12), None).unwrap();
    assert_eq!(entries(&mut resumed), expected(13..=31, 30));
}

/// Asked again with nothing appended since, a compaction writes nothing and answers the same.
/// Another event makes the next one a new roll-up, which stands for the last one too.
#[test]
fn a_repeated_compaction_writes_nothing() {
    let memory = jars();
    fill(&memory, "a", 5);
    memory.settle().unwrap();
    memory.compact(&jar("a")).unwrap();
    memory.settle().unwrap();
    let before = memory.fingerprint().unwrap();
    let answer = memory.compact(&jar("a")).unwrap();
    assert_eq!(answer, Compacted { version: 6, rolled: 1, base: 5, floor: 5 });
    assert_eq!(memory.fingerprint().unwrap(), before);

    fill(&memory, "a", 1);
    let answer = memory.compact(&jar("a")).unwrap();
    assert_eq!(answer, Compacted { version: 8, rolled: 1, base: 7, floor: 5 });
    memory.settle().unwrap();
    assert_eq!(stored(&memory, "a"), [8]);
    assert_eq!(kept(&memory, "a"), (1..=7).collect::<Vec<_>>());
    assert_counted(&memory, "a", false, 15 + 7);
}

/// An instance never written is not created by compacting it, or by asking how it stands.
#[test]
fn an_instance_never_written_stays_unwritten() {
    let memory = jars();
    assert_eq!(memory.compact(&jar("none")).unwrap(), Compacted::default());
    assert_eq!(status(&memory, "none"), CompactionStatus::default());
    assert_eq!(memory.tables().unwrap().values().map(BTreeSet::len).sum::<usize>(), 0);
}

/// A roll-up that does not rebuild the state is refused with 422, and one that panics with 500:
/// nothing is written either way.
#[test]
fn a_lossy_roll_up_is_refused_and_writes_nothing() {
    let memory = jars();
    memory.send(&jar("big"), &put("1", 1_000_001, "big")).unwrap();
    memory.send(&jar("bad"), &put("1", 1, "boom")).unwrap();
    memory.settle().unwrap();
    let before = memory.fingerprint().unwrap();
    let refused = memory.compact(&jar("big")).unwrap_err();
    assert!(matches!(&refused, HostError::Kit(KitError::CompactionLossy { .. })), "{refused}");
    assert_eq!(refused.status(), 422);
    let panicked = memory.compact(&jar("bad")).unwrap_err();
    assert!(matches!(&panicked, HostError::Panicked(_)), "{panicked}");
    assert_eq!(memory.fingerprint().unwrap(), before);
}

/// An aggregate the model declares no compaction for is refused with 400, and so is a view.
#[test]
fn only_a_declared_compaction_runs() {
    let memory = jars();
    let refused = memory.compact(&Address::view("Shelf", "all")).unwrap_err();
    assert_eq!(refused.status(), 400);
}

/// A jar emptied by a delete has nothing to roll up: its state is the initial one, and its
/// version says so already.
#[test]
fn a_deleted_instance_has_nothing_to_compact() {
    let memory = jars();
    fill(&memory, "a", 3);
    memory.settle().unwrap();
    memory.rewrite_waiting(&jar("a"), &delete("d1")).unwrap();
    memory.settle().unwrap();
    let answer = memory.compact(&jar("a")).unwrap();
    assert_eq!(answer, Compacted { version: 3, rolled: 0, base: 0, floor: 3 });
}

/// A roll-up of the initial state holds no events. The history it stands for goes all the same,
/// and a consumer added later starts caught up.
#[test]
fn a_roll_up_of_no_events_empties_the_instance() {
    let memory = jars();
    memory.send(&jar("a"), &put("1", 1, "")).unwrap();
    memory.send(&jar("a"), &put("2", -1, "")).unwrap();
    memory.settle().unwrap();
    let answer = memory.compact(&jar("a")).unwrap();
    assert_eq!(answer, Compacted { version: 2, rolled: 0, base: 2, floor: 0 });
    memory.settle().unwrap();
    assert_eq!(stored(&memory, "a"), [0; 0]);
    memory.upgrade(model(Build { late: true, ..Build::default() }));
    fill(&memory, "a", 1);
    memory.settle().unwrap();
    assert_counted(&memory, "a", false, 3);
    assert_eq!(sum(&memory, "LateEach", "a").total, 3);
    assert_eq!(table(&memory, "late_rows", "a"), [(3, 3, "a3".into())]);
}

// ---------------------------------------------------------------------------------------------
// Folds start at the base.
// ---------------------------------------------------------------------------------------------

/// A new state revision refolds a compacted jar from its roll-up, whether the events before it
/// are gone or still waiting to go, inline or a page at a time in the background.
#[test]
fn a_refold_starts_from_the_roll_up() {
    for (gone, segment_rows) in [(true, 1_000), (false, 1_000), (true, 3), (false, 3)] {
        let memory = jars();
        fill(&memory, "a", 20);
        memory.settle().unwrap();
        memory.compact(&jar("a")).unwrap();
        if gone {
            memory.settle().unwrap();
        }
        fill(&memory, "a", 9);
        let before = held(&memory, "a");
        let limits = Limits { segment_rows, archive_keep: 1_000, ..Limits::default() };
        memory.set_limits(limits).unwrap();
        memory.upgrade(builder::<2>(Build::default()).build().unwrap());
        // Refused while it refolds in the background.
        let _ = memory.read(&jar("a"));
        memory.settle().unwrap();
        assert_eq!(held(&memory, "a"), before, "gone {gone}, pages of {segment_rows}");
        assert_eq!(before.total, 210 + (22..=30).sum::<i64>());
    }
}

/// A refold a rollback left half done, staged below the new base, is dropped by the roll-up: a
/// later build would carry it on over the roll-up, and count what the roll-up carries twice.
#[test]
fn a_roll_up_drops_a_refold_left_half_done() {
    let memory = jars();
    memory.set_limits(Limits { segment_rows: 3, refold_pages: 1, ..Limits::default() }).unwrap();
    fill(&memory, "a", 20);
    memory.settle().unwrap();
    let total = held(&memory, "a").total;
    memory.upgrade(builder::<2>(Build::default()).build().unwrap());
    let _ = memory.read(&jar("a"));
    memory.alarm(&jar("a")).unwrap();
    assert_eq!(count(&memory, &jar("a"), "gesta_refold"), 1, "no page was staged");

    memory.upgrade(model(Build::default()));
    memory.compact(&jar("a")).unwrap();
    // More than a page: fewer would be folded at once, whatever was staged.
    fill(&memory, "a", 8);
    memory.upgrade(builder::<2>(Build::default()).build().unwrap());
    assert!(memory.read(&jar("a")).is_err(), "folded at once");
    memory.settle().unwrap();
    assert_eq!(held(&memory, "a").total, total + (22..=29).sum::<i64>());
}

// ---------------------------------------------------------------------------------------------
// Consumers added later.
// ---------------------------------------------------------------------------------------------

const LATE: [&str; 3] = ["view:LateShelf", "view:LateEach", "projection:LateRows"];

/// Run every late consumer's backfill to its end.
fn backfill(memory: &Memory) {
    for target in LATE {
        memory.backfill(target).unwrap();
    }
    memory.settle().unwrap();
    for target in LATE {
        assert!(memory.backfill_status(target).unwrap().state == RunState::Complete, "{target}");
    }
}

/// A consumer added after a compaction starts from the roll-up, by streaming and by merging,
/// whether the events before it are gone or still there. It hears no later roll-up either: that
/// one stands for the first, which it heard.
#[test]
fn a_consumer_added_later_starts_from_the_roll_up() {
    for gone in [true, false] {
        let memory = jars();
        for id in ["a", "b"] {
            fill(&memory, id, 10);
        }
        memory.settle().unwrap();
        memory.compact(&jar("a")).unwrap();
        if gone {
            memory.settle().unwrap();
        }
        fill(&memory, "a", 2);
        memory.upgrade(model(Build { late: true, ..Build::default() }));
        backfill(&memory);

        let total = 55 + 12 + 13;
        assert_counted(&memory, "a", true, total);
        assert_eq!(sum(&memory, "LateShelf", "all").total, total + 55, "gone {gone}");
        let heard = ["a: carried 55 a10", "a: 12 a12", "a: 13 a13"];
        assert_eq!(sum(&memory, "LateEach", "a").heard, heard, "gone {gone}");

        memory.compact(&jar("a")).unwrap();
        memory.settle().unwrap();
        fill(&memory, "a", 1);
        memory.settle().unwrap();
        assert_counted(&memory, "a", true, total + 15);
        assert_eq!(sum(&memory, "LateEach", "a").heard.len(), 4, "gone {gone}");
        assert_eq!(stored(&memory, "a"), [14, 15]);
    }
}

/// A consumer still catching up when its source is compacted finishes from the events themselves,
/// which wait for it, and never hears the roll-up that stands for them.
#[test]
fn a_consumer_catching_up_finishes_from_the_events() {
    let memory = jars();
    memory.set_limits(Limits { discover_rows: 2, ..small() }).unwrap();
    fill(&memory, "a", 30);
    memory.settle().unwrap();
    memory.upgrade(model(Build { late: true, ..Build::default() }));
    // The commit finds the new routes behind; discovery has yet to run.
    fill(&memory, "a", 1);
    let cursor = |target: &str| memory.cursors(&jar("a")).unwrap().get(target).copied();
    assert_eq!(cursor("view:LateEach"), Some(Cursor::Lagging { through: 0 }));
    let answer = memory.compact(&jar("a")).unwrap();
    assert_eq!(answer, Compacted { version: 32, rolled: 1, base: 31, floor: 0 });
    // The alphabet's first behind pins the rest.
    assert_eq!(status(&memory, "a").pinned.as_deref(), Some("projection:LateRows"));
    memory.settle().unwrap();
    backfill(&memory);
    assert_counted(&memory, "a", true, 496);
    let heard = sum(&memory, "LateEach", "a").heard;
    assert_eq!(heard.len(), 31);
    assert!(!heard.iter().any(|line| line.contains("carried")), "{heard:?}");
    assert_eq!(sum(&memory, "LateShelf", "all").total, 496);
    assert_eq!(stored(&memory, "a"), [32]);
    assert_eq!(cursor("view:LateEach"), Some(Cursor::Live { seq: 32 }));
}

// ---------------------------------------------------------------------------------------------
// The bound.
// ---------------------------------------------------------------------------------------------

/// A consumer the running build does not declare keeps every event: those it was not sent, which a
/// roll forward sends it, and those it was, whose copies only its own build can name. Retiring it
/// lets them go.
#[test]
fn an_undeclared_consumer_keeps_its_events_until_it_is_retired() {
    let late = Build { late: true, ..Build::default() };
    let rolled_back = || {
        let memory = memory(model(late));
        fill(&memory, "a", 6);
        memory.settle().unwrap();
        memory.upgrade(model(Build::default()));
        fill(&memory, "a", 4);
        memory.compact(&jar("a")).unwrap();
        memory.settle().unwrap();
        // Late* were sent the first six.
        assert_eq!(stored(&memory, "a"), (1..=11).collect::<Vec<_>>());
        assert_eq!(kept(&memory, "a"), [0; 0]);
        let status = status(&memory, "a");
        assert_eq!((status.floor, status.base, status.removing), (0, 10, false));
        assert_eq!(status.pinned.as_deref(), Some("projection:LateRows"));
        memory
    };

    let memory = rolled_back();
    memory.upgrade(model(late));
    fill(&memory, "a", 1);
    memory.settle().unwrap();
    assert_counted(&memory, "a", true, 55 + 12);
    assert_eq!(sum(&memory, "LateShelf", "all").total, 55 + 12);
    assert_eq!(stored(&memory, "a"), [11, 12]);
    assert_eq!(kept(&memory, "a"), (1..=10).collect::<Vec<_>>());

    let memory = rolled_back();
    let retired = LATE.iter().fold(builder::<1>(Build::default()), |b, target| b.retire(*target));
    memory.upgrade(retired.build().unwrap());
    fill(&memory, "a", 1);
    memory.settle().unwrap();
    assert_eq!(stored(&memory, "a"), [11, 12]);
    assert_eq!(kept(&memory, "a"), (1..=10).collect::<Vec<_>>());
    assert_counted(&memory, "a", false, 55 + 12);
}

/// An event still in the outbox stays stored: its database is down, and the bound waits for it.
#[test]
fn an_event_not_yet_delivered_is_not_removed() {
    let memory = jars();
    fill(&memory, "a", 3);
    memory.settle().unwrap();
    memory.take_down("DB");
    fill(&memory, "a", 3);
    memory.compact(&jar("a")).unwrap();
    memory.settle_for(60_000).unwrap();
    assert_eq!(stored(&memory, "a"), [4, 5, 6, 7]);
    assert_eq!(status(&memory, "a").pinned.as_deref(), Some("outbox"));
    memory.bring_up("DB");
    memory.settle().unwrap();
    assert_eq!(stored(&memory, "a"), [7]);
    assert_counted(&memory, "a", false, 21);
}

/// Jars with a rewrite and no consumer.
fn bare() -> ModelBuilder {
    Model::builder("Test")
        .aggregate::<Jar>(|a| a.handles::<Put>())
        .rewrite::<Relabel>()
        .compaction::<BringForward>(|c| c)
}

/// Run jar `id`'s alarms, and nobody else's.
fn alarms(memory: &Memory, id: &str, times: usize) {
    for _ in 0..times {
        memory.alarm(&jar(id)).unwrap();
    }
}

/// A new instance holds a merged view's events until the directory has listed it. They stay
/// stored meanwhile: a rewrite finds the copies it holds back from the events themselves.
#[test]
fn an_event_held_back_is_not_removed() {
    let memory = Memory::new(bare().view::<Shelf>(|v| v.of::<Jar>()).build().unwrap());
    fill(&memory, "a", 3);
    memory.compact(&jar("a")).unwrap();
    alarms(&memory, "a", 5);
    assert_eq!(count(&memory, &jar("a"), "gesta_held"), 3, "the directory has answered");
    let waiting = status(&memory, "a");
    assert_eq!((waiting.floor, waiting.pinned.as_deref()), (0, Some("held")));
    assert_eq!(stored(&memory, "a"), [1, 2, 3, 4]);

    memory.rewrite(&jar("a"), &relabel("a", "r1")).unwrap();
    memory.settle().unwrap();
    assert_eq!(sum(&memory, "Shelf", "all").heard, ["a: 1 ***1", "a: 2 ***2", "a: 3 ***3"]);
    assert_eq!(status(&memory, "a").floor, 3);
}

/// A key that merges an instance's history pulls it a page at a time. None of it goes until the
/// key has it all, though the instance has routed every event.
#[test]
fn history_a_merging_key_still_pulls_is_not_removed() {
    let memory = Memory::new(bare().build().unwrap());
    let limits = Limits { feed_page: 2, discover_rows: 2, ..Limits::default() };
    memory.set_limits(limits).unwrap();
    fill(&memory, "a", 12);
    memory.settle().unwrap();
    memory.upgrade(bare().view::<LateShelf>(|v| v.of::<Jar>()).build().unwrap());
    // The commit finds the view behind; the jar's alarms feed its key, whose own never run.
    fill(&memory, "a", 1);
    alarms(&memory, "a", 20);
    let cursor = memory.cursors(&jar("a")).unwrap()["view:LateShelf"];
    assert_eq!(cursor, Cursor::Holding { seq: 13 });
    memory.compact(&jar("a")).unwrap();
    alarms(&memory, "a", 5);
    let waiting = status(&memory, "a");
    assert_eq!((waiting.floor, waiting.pinned.as_deref()), (0, Some("view:LateShelf/all")));

    memory.backfill("view:LateShelf").unwrap();
    memory.settle().unwrap();
    assert_eq!(sum(&memory, "LateShelf", "all").total, (1..=13).sum::<i64>());
    assert_eq!(status(&memory, "a").floor, 13);
}

// ---------------------------------------------------------------------------------------------
// Beside rewrites: a page the keeper took from a jar rewritten since.
// ---------------------------------------------------------------------------------------------

/// A jar with three puts, compacted, driven a transaction at a time.
struct Driven {
    db: SqliteConn,
    jar: Object,
}

impl Driven {
    fn new() -> Self {
        let model = std::sync::Arc::new(bare().build().unwrap());
        let driven = Self {
            db: SqliteConn::open_in_memory().unwrap(),
            jar: Object::new(model, jar("a")).unwrap(),
        };
        for n in 1..=3 {
            let sent = put(&n.to_string(), n, "secret");
            driven.jar.handle(&driven.db, &sent, 1).unwrap();
        }
        driven.jar.compact(&driven.db, 1).unwrap();
        driven
    }

    /// The page the keeper is handed next.
    fn page(&self) -> RemovedPage {
        match self.jar.compact_step(&self.db, None, 1).unwrap().value {
            CompactStep::Keep(page) => page,
            other => panic!("{other:?}"),
        }
    }

    fn rewrite(&self) {
        let sent = relabel("secret", "r1");
        let answer = self.jar.rewrite(&self.db, &sent, &SealKeys::default(), 1).unwrap().value;
        assert!(matches!(answer, RewriteResponse::Accepted { .. }), "{answer:?}");
    }

    fn rewrite_step(&self) {
        self.jar.rewrite_step(&self.db, None, &SealKeys::default(), 1).unwrap();
    }

    fn rewriting(&self) -> bool {
        let sent = put("4", 4, "plain");
        let answer = self.jar.handle(&self.db, &sent, 1);
        matches!(answer, Err(HostError::Rewriting { .. }))
    }

    /// The keeper takes the recall that waits for it.
    fn keeper_hears(&self) {
        let lanes = self.jar.plan_drain(&self.db, 1).unwrap().value.lanes;
        let keeper = lanes.iter().find(|lane| lane.target.starts_with("keeper:")).unwrap();
        let taken = ItemOutcome::Delivered { note: Note::Applied };
        let report = LaneReport::from_outcomes(keeper, &[taken]);
        self.jar.complete_drain(&self.db, &[report], 1).unwrap();
    }

    /// The labels of `page`'s events.
    fn labels(page: &RemovedPage) -> Vec<&str> {
        page.events.iter().map(|event| event.payload["label"].as_str().unwrap()).collect()
    }
}

/// The keeper refused a page of a jar that is being rewritten, or has been since: its error can
/// quote what the rewrite erases, and is left out. One of a jar that stands still is kept.
#[test]
fn a_keepers_refusal_of_a_page_rewritten_since_quotes_nothing() {
    let error = |driven: &Driven, page: &RemovedPage| {
        driven.jar.compact_retry_later(&driven.db, "cannot keep secret", Some(page), 1).unwrap();
        driven.jar.compaction_status(&driven.db).unwrap().error.unwrap()
    };
    let calm = Driven::new();
    assert_eq!(error(&calm, &calm.page()), "cannot keep secret");

    let driven = Driven::new();
    let page = driven.page();
    driven.rewrite();
    let left_out = "left out: the history was rewritten since";
    let mut steps = 0;
    while driven.rewriting() {
        assert_eq!(error(&driven, &page), left_out, "after {steps} steps");
        driven.rewrite_step();
        steps += 1;
    }
    assert!(steps > 0);
    assert_eq!(error(&driven, &page), left_out, "once it has ended");
}

/// The keeper took a page, and the jar was rewritten before the page was removed: the keeper is
/// handed the page again, as the rewrite left it. It may have heard of the rewrite before the
/// page arrived, and would hold what was erased.
#[test]
fn a_page_rewritten_since_the_keeper_took_it_is_kept_again() {
    let driven = Driven::new();
    let page = driven.page();
    assert_eq!(Driven::labels(&page), ["secret"; 3]);
    driven.rewrite();
    while driven.rewriting() {
        driven.rewrite_step();
    }
    driven.keeper_hears();
    let removed = driven.jar.compact_removed(&driven.db, &page, 1).unwrap().value;
    assert_eq!(removed, CompactStep::More);
    assert_eq!(driven.jar.compaction_status(&driven.db).unwrap().floor, 0);
    let again = driven.page();
    assert_eq!(Driven::labels(&again), ["***"; 3]);
    let removed = driven.jar.compact_removed(&driven.db, &again, 1).unwrap().value;
    assert_eq!(removed, CompactStep::Done);
    assert_eq!(driven.jar.compaction_status(&driven.db).unwrap().floor, 3);
}

/// Nothing is removed while the jar rewrites its history: a consumer told of an event by itself
/// would be sent the recall of it too, and rewrite its copy twice.
#[test]
fn nothing_is_removed_while_a_rewrite_runs() {
    let driven = Driven::new();
    let page = driven.page();
    driven.rewrite();
    let mut steps = 0;
    while driven.rewriting() {
        let removed = driven.jar.compact_removed(&driven.db, &page, 1).unwrap().value;
        assert_eq!(removed, CompactStep::More);
        assert_eq!(driven.jar.compaction_status(&driven.db).unwrap().floor, 0);
        driven.rewrite_step();
        steps += 1;
    }
    assert!(steps > 1, "the rewrite ran in one step");
}

/// A jar that rewrites its history refuses to be compacted until it is done.
#[test]
fn a_jar_being_rewritten_is_not_rolled_up() {
    let driven = Driven::new();
    driven.rewrite();
    let error = driven.jar.compact(&driven.db, 1).unwrap_err();
    assert!(matches!(error, HostError::Rewriting { .. }), "{error}");
    assert_eq!((error.status(), error.retryable()), (503, true));
}

// ---------------------------------------------------------------------------------------------
// Removal: archived segments, faults, crashes.
// ---------------------------------------------------------------------------------------------

/// A segment that holds the last events before the base and the first after it is not removed:
/// it stays, whole, until a later roll-up passes its end.
#[test]
fn a_segment_that_straddles_the_base_stays_whole() {
    let memory = jars();
    memory.set_limits(small()).unwrap();
    fill(&memory, "a", 8);
    memory.settle().unwrap();
    memory.compact(&jar("a")).unwrap();
    // The roll-up is 9; events 1 to 10 are the first segment.
    fill(&memory, "a", 8);
    memory.settle().unwrap();
    let total = held(&memory, "a").total;
    let waiting = status(&memory, "a");
    assert_eq!((waiting.base, waiting.floor, waiting.removing), (8, 0, false));
    assert_eq!(archived(&memory).len(), 1);
    assert_eq!(stored(&memory, "a"), (1..=17).collect::<Vec<_>>());

    memory.compact(&jar("a")).unwrap();
    memory.settle().unwrap();
    assert_eq!((archived(&memory).len(), stored(&memory, "a")), (0, vec![18]));
    assert_eq!(kept(&memory, "a"), (1..=17).collect::<Vec<_>>());
    memory.upgrade(builder::<2>(Build::default()).build().unwrap());
    let _ = memory.read(&jar("a"));
    memory.settle().unwrap();
    assert_eq!(held(&memory, "a").total, total);
}

/// Archived history goes too: each segment whole, its key deleted from the archive, and one that
/// straddles the base stays until a later compaction passes it.
#[test]
fn archived_segments_are_removed_whole() {
    let memory = jars();
    memory.set_limits(small()).unwrap();
    fill(&memory, "a", 25);
    memory.settle().unwrap();
    assert_eq!(archived(&memory).len(), 2);
    memory.compact(&jar("a")).unwrap();
    memory.settle().unwrap();
    assert_eq!(archived(&memory), [""; 0]);
    assert_eq!(stored(&memory, "a"), [26]);
    assert_eq!(kept(&memory, "a"), (1..=25).collect::<Vec<_>>());

    // The next segment holds the roll-up, 26, and the events after it.
    fill(&memory, "a", 14);
    memory.settle().unwrap();
    assert_eq!(archived(&memory).len(), 1);
    fill(&memory, "a", 1);
    memory.compact(&jar("a")).unwrap();
    memory.settle().unwrap();
    assert_eq!((archived(&memory).len(), stored(&memory, "a")), (0, vec![42]));
    assert_eq!(held(&memory, "a").total, (1..=25).chain(27..=41).sum::<i64>());
    assert_counted(&memory, "a", false, held(&memory, "a").total);
}

/// Everything about jars `a` and `b` that a compaction must get right, whatever happened on the
/// way: the state, what each consumer counts, what is stored, kept and archived.
fn outcome(memory: &Memory) -> Json {
    let segments = |id: &str| memory.segments(&jar(id)).unwrap();
    let live: Vec<String> =
        ["a", "b"].iter().flat_map(|id| segments(id)).map(|segment| segment.key).collect();
    let leaked: Vec<String> =
        archived(memory).into_iter().filter(|key| !live.contains(key)).collect();
    let jars: Vec<Json> = ["a", "b"]
        .iter()
        .map(|id| {
            json!({
                "held": held(memory, id),
                "counted": counted(memory, id, true),
                "stored": stored(memory, id),
                "kept": kept(memory, id),
                "status": status(memory, id),
                "garbage": count(memory, &jar(id), "gesta_garbage"),
            })
        })
        .collect();
    json!({
        "jars": jars,
        "shelf": sum(memory, "Shelf", "all").total,
        "late": sum(memory, "LateShelf", "all").total,
        "live": live,
        "leaked": leaked,
    })
}

/// Two jars with archived history, `a` compacted while its late consumers catch up, a few of its
/// events still in the outbox. Nothing after the roll-up has run.
fn compacting() -> Memory {
    let memory = jars();
    let limits =
        Limits { archive_keep: 2, segment_rows: 4, compact_rows: 2, discover_rows: 3, ..small() };
    memory.set_limits(limits).unwrap();
    for id in ["a", "b"] {
        fill(&memory, id, 10);
    }
    memory.settle().unwrap();
    memory.upgrade(model(Build { late: true, ..Build::default() }));
    for id in ["a", "b"] {
        fill(&memory, id, 2);
    }
    for target in LATE {
        memory.backfill(target).unwrap();
    }
    memory.compact(&jar("a")).unwrap();
    memory
}

fn assert_compacted(outcome: &Json) {
    let total = (1..=12).sum::<i64>();
    assert_eq!(outcome["jars"][0]["held"]["total"], total);
    assert_eq!(outcome["jars"][0]["stored"], json!([13]));
    assert_eq!(outcome["jars"][0]["kept"], json!((1..=12).collect::<Vec<_>>()));
    assert_eq!(outcome["jars"][0]["garbage"], 0);
    assert_eq!((&outcome["shelf"], &outcome["late"]), (&json!(2 * total), &json!(2 * total)));
    for jar in outcome["jars"].as_array().unwrap() {
        for counted in jar["counted"].as_array().unwrap() {
            assert_eq!(counted[1], total, "{counted}");
        }
    }
    // Jar `b`'s segments, and none of `a`'s.
    assert_ne!(outcome["live"], json!([]));
    assert_eq!(outcome["leaked"], json!([]));
}

/// Crash before and after each step of [`compacting`] that `shard` takes of [`SHARDS`]: the
/// harness runs the shards side by side.
fn crash_every_step(shard: usize) {
    let calm = compacting();
    let start = calm.steps();
    calm.settle().unwrap();
    let (steps, expected) = (calm.steps() - start, outcome(&calm));
    assert_compacted(&expected);
    println!("{} crashed runs over {steps} steps, in {SHARDS} shards", 2 * steps);
    for step in (shard..steps).step_by(SHARDS) {
        for crash in [Crash::Before, Crash::After] {
            let memory = compacting();
            memory.crash_at(memory.steps() + step, crash);
            memory.settle().unwrap();
            assert_eq!(outcome(&memory), expected, "{crash:?} step {step}");
        }
    }
}

const SHARDS: usize = 4;

/// Crashing before and after every step of a compaction (planning a page, reading its segment,
/// the keeper's call, the removal, the garbage it leaves), with consumers still catching up,
/// converges to the uncrashed result.
mod a_crash_at_any_step_of_a_compaction_converges {
    #[test]
    fn shard_0() {
        super::crash_every_step(0);
    }

    #[test]
    fn shard_1() {
        super::crash_every_step(1);
    }

    #[test]
    fn shard_2() {
        super::crash_every_step(2);
    }

    #[test]
    fn shard_3() {
        super::crash_every_step(3);
    }
}

/// Failed and lost deliveries, keeper calls, and archive reads, writes and deletes only delay a
/// compaction.
#[test]
fn a_compaction_converges_through_faults() {
    let calm = compacting();
    calm.settle().unwrap();
    let expected = outcome(&calm);
    for seed in 1..=20 {
        let memory = compacting();
        memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() });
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
        let mut reached = outcome(&memory);
        // The last step to fail names itself until the next one succeeds.
        reached["jars"][0]["status"]["error"] = expected["jars"][0]["status"]["error"].clone();
        let mut expected = expected.clone();
        for outcome in [&mut reached, &mut expected] {
            outcome["jars"][0]["status"].as_object_mut().unwrap().remove("error");
        }
        assert_eq!(reached, expected, "seed {seed}");
    }
}

/// While its keeper fails nothing is removed, the status says why, and each try waits longer
/// than the last. Once it answers, the events go.
#[test]
fn nothing_is_removed_until_the_keeper_takes_it() {
    let memory = jars();
    fill(&memory, "a", 5);
    memory.settle().unwrap();
    memory.set_fault_targets(["keeper:"]);
    memory.set_faults(Faults { fail_delivery: 1.0, lose_ack: 0.0, seed: 1, ..Faults::default() });
    memory.compact(&jar("a")).unwrap();
    memory.settle_for(3_600_000).unwrap();
    let failing = status(&memory, "a");
    assert_eq!((failing.floor, failing.removing, failing.removed), (0, true, 0));
    assert_eq!(failing.error.as_deref(), Some("injected fault: the keeper failed"));
    let attempts = memory.object_query(&jar("a"), "SELECT attempts FROM gesta_compaction").unwrap();
    // 1, 2, 4 … s, then every max_backoff.
    let most = 3_600_000 / Limits::default().max_backoff + 12;
    let attempts = attempts[0][0].as_u64().unwrap();
    assert!((8..=most).contains(&attempts), "{attempts} attempts in an hour");
    assert_eq!(stored(&memory, "a"), (1..=6).collect::<Vec<_>>());

    memory.set_faults(Faults::default());
    memory.settle().unwrap();
    let done = status(&memory, "a");
    assert_eq!((done.floor, done.removing, done.removed), (5, false, 5));
    assert_eq!(kept(&memory, "a"), [1, 2, 3, 4, 5]);
}

// ---------------------------------------------------------------------------------------------
// By count.
// ---------------------------------------------------------------------------------------------

/// Declared with `after_events`, a jar compacts itself each time that many events follow its last
/// roll-up, and holds no more than that many and a page.
#[test]
fn an_instance_compacts_itself_by_count() {
    let memory = memory(model(Build { after: Some(10), ..Build::default() }));
    let mut most = 0;
    for _ in 0..60 {
        fill(&memory, "a", 1);
        memory.settle().unwrap();
        most = most.max(stored(&memory, "a").len());
    }
    let status = status(&memory, "a");
    assert!(most <= 11, "{most} events stored at once");
    assert!(status.removed >= 50, "{status:?}");
    let total = held(&memory, "a").total;
    assert_counted(&memory, "a", false, total);
}

/// A roll-up an instance starts itself and that is refused says so in its status, holds up no
/// command, and is not tried again until as many events have followed.
#[test]
fn a_refused_roll_up_by_count_waits_for_as_many_events_again() {
    let memory = memory(model(Build { after: Some(5), ..Build::default() }));
    memory.send(&jar("a"), &put("big", 1_000_001, "big")).unwrap();
    fill(&memory, "a", 4);
    memory.settle().unwrap();
    let refused = |version| {
        let status = status(&memory, "a");
        assert!(status.error.as_deref().is_some_and(|e| e.contains("BringForward")), "{status:?}");
        assert_eq!((status.base, status.removing), (0, false));
        let refused = memory.object_query(&jar("a"), "SELECT refused FROM gesta_compaction");
        assert_eq!(refused.unwrap()[0][0].as_u64(), Some(version));
    };
    refused(5);
    fill(&memory, "a", 4);
    memory.settle().unwrap();
    refused(5);
    fill(&memory, "a", 1);
    memory.settle().unwrap();
    refused(10);
    // Emptied enough to be rolled up whole: the next try goes through.
    memory.send(&jar("a"), &put("less", -1_000_000, "less")).unwrap();
    fill(&memory, "a", 4);
    memory.settle().unwrap();
    let status = status(&memory, "a");
    assert_eq!((status.base, status.floor, status.error), (15, 15, None));
}

/// A jar at its storage budget refuses commands, and may still be compacted: that makes the room.
#[test]
fn an_instance_at_its_storage_budget_can_be_compacted() {
    // No consumers and no archive: nothing else fills up, or makes room.
    let memory = Memory::new(
        gesta_core::Model::builder("Test")
            .aggregate::<jars::Jar>(|a| a.handles::<jars::Put>())
            .compaction::<jars::BringForward>(|c| c)
            .build()
            .unwrap(),
    );
    let budget = 300_000;
    memory.set_limits(Limits { storage_budget: budget, ..Limits::default() }).unwrap();
    let big = "x".repeat(20_000);
    let mut refused = None;
    for n in 1..=100 {
        if let Err(error) = memory.send(&jar("a"), &put(&n.to_string(), n, &big)) {
            refused = Some((n, error));
            break;
        }
        memory.settle().unwrap();
    }
    let (n, error) = refused.expect("the jar never filled up");
    assert_eq!(error.status(), 507, "{error}");
    memory.compact(&jar("a")).unwrap();
    memory.settle().unwrap();
    assert_eq!(stored(&memory, "a"), [n as u64]);
    memory.send(&jar("a"), &put(&n.to_string(), n, "small")).unwrap();
}

/// A consumer added while a removal waits starts from the roll-up: it was never sent the events
/// removed after it came, so it is no holder of theirs, and a rewrite sends it no recall of them.
#[test]
fn a_late_consumer_is_no_holder_of_what_it_was_never_sent() {
    let memory = jars();
    fill(&memory, "a", 3);
    memory.settle().unwrap();
    memory.compact(&jar("a")).unwrap();
    memory.upgrade(model(Build { late: true, ..Build::default() }));
    fill(&memory, "a", 1);
    memory.settle().unwrap();
    assert_counted(&memory, "a", true, 6 + 5);
    let status = memory.compaction_status(&jar("a")).unwrap();
    assert_eq!((status.floor, status.base), (3, 3), "{status:?}");
    assert_eq!(status.holders, 4, "Shelf, Each, Rows and Copies: {status:?}");
}
