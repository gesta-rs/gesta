//! A database that refuses what a rewrite, a delete or a recall sends it. It holds what is to be
//! erased until it takes the batch, so the batch is never dead-lettered: it waits at the head of
//! its lane, the lane's breaker open, for the database to be repaired, or for a build whose
//! handler makes statements the database takes.

mod jars;

use gesta_core::{
    Binding, Envelope, Model, Projection, ProjectionOf, RecallOf, Recalled, RewriteOf, Sql,
    StreamId, bindings::Sqlite,
};
use gesta_host::{
    Change, ItemOutcome, Lane, LaneReport, Note, Object, ProjectionStatus, RewriteRequest,
    RewriteResponse, SealKeys,
};
use gesta_memory::{Crash, Faults, JournalEntry, Limits, Memory, SqliteConn};
use jars::{Build, Jar, Jarred, builder, delete, jar, put, relabel};

const MINUTE: u64 = 60_000;
const DAY: u64 = 24 * 60 * MINUTE;

/// How the build at hand fixes the count of [`Secrets`].
const RIGHT: u8 = 0;
/// With a typo: no database takes it.
const TYPO: u8 = 1;
/// It panics.
const PANICS: u8 = 2;
/// With no statements at all.
const NOTHING: u8 = 3;

/// How many of a jar's labels are secret, in one row of D1 a jar: one taken out twice shows.
struct Secrets<const HOW: u8>;

impl<const HOW: u8> Projection for Secrets<HOW> {
    const NAME: &'static str = "Secrets";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = jars::DB;
}

fn is_secret(event: Option<&Envelope<Jarred>>) -> i64 {
    i64::from(
        event.is_some_and(
            |e| matches!(&e.event, Jarred::Put { label, .. } if label.contains("secret")),
        ),
    )
}

/// Add `n` to a jar's count, as build `how` does.
fn count(how: u8, jar: &str, n: i64, sql: &mut Sql) {
    match how {
        RIGHT => sql.exec(
            "UPDATE late_rows SET n = n + ?2 WHERE jar = ?1 AND seq = 0",
            [jar.into(), n.into()],
        ),
        TYPO => sql.exec("UPDTE late_rows SET n = n + ?2 WHERE jar = ?1", [jar.into(), n.into()]),
        PANICS => panic!("a bug"),
        _ => {}
    }
}

impl<const HOW: u8> ProjectionOf<Jar> for Secrets<HOW> {
    fn project(e: &Envelope<Jarred>, sql: &mut Sql) {
        sql.exec(
            "INSERT INTO late_rows (jar, seq, n, label) VALUES (?1, 0, ?2, '')
             ON CONFLICT (jar, seq) DO UPDATE SET n = n + excluded.n",
            [e.stream.id.as_str().into(), is_secret(Some(e)).into()],
        );
    }
}

impl<const HOW: u8> RewriteOf<Jar> for Secrets<HOW> {
    fn rewrite(old: &Envelope<Jarred>, new: Option<&Envelope<Jarred>>, sql: &mut Sql) {
        count(HOW, old.stream.id.as_str(), is_secret(new) - is_secret(Some(old)), sql);
    }
}

/// Every label of a jar in these tests is secret, and every rewrite erases them all.
impl<const HOW: u8> RecallOf<Jar> for Secrets<HOW> {
    fn recall(stream: &StreamId, through: u64, _: &Recalled<'_>, sql: &mut Sql) {
        count(HOW, stream.id.as_str(), -i64::try_from(through).unwrap(), sql);
    }
}

fn model<const HOW: u8>() -> Model {
    builder::<1>(Build::default())
        .projection::<Secrets<HOW>>(|p| p.of::<Jar>().rewrites::<Jar>().recalls::<Jar>())
        .build()
        .unwrap()
}

/// Jar `a`, `n` secret labels in it, all delivered; compacted, so that a rewrite sends its
/// projections a recall.
fn secrets_of(model: Model, n: u64, compacted: bool) -> Memory {
    let memory = jars::memory(model);
    for i in 0..n {
        memory.send(&jar("a"), &put(&i.to_string(), 1, "secret-a")).unwrap();
    }
    memory.settle().unwrap();
    if compacted {
        memory.compact(&jar("a")).unwrap();
        memory.settle().unwrap();
        assert_eq!(memory.compaction_status(&jar("a")).unwrap().floor, n);
    }
    memory
}

fn requests() -> [(RewriteRequest, bool); 4] {
    [
        (relabel("secret-a", "r1"), false),
        (delete("d1"), false),
        (relabel("secret-a", "r1"), true),
        (delete("d1"), true),
    ]
}

/// [`Secrets`]' count for jar `a`.
fn counted(memory: &Memory) -> i64 {
    let sql = "SELECT n FROM late_rows WHERE jar = 'a' AND seq = 0";
    memory.query("DB", sql, []).unwrap()[0]["n"].as_i64().unwrap()
}

/// The labels the database has for jar `a`.
fn labels(memory: &Memory) -> Vec<String> {
    jars::table(memory, "rows", "a").into_iter().map(|(_, _, label)| label).collect()
}

fn status(memory: &Memory) -> ProjectionStatus {
    memory.projection_status("Rows").unwrap()
}

/// Nothing was dead-lettered, the breaker is open, and the status says why without a quote.
#[track_caller]
fn assert_held(memory: &Memory, case: &str) {
    assert_eq!(memory.dead_letters(&jar("a")).unwrap(), [], "{case}");
    let dead = |entry: &JournalEntry| matches!(entry, JournalEntry::DeadLettered { .. });
    assert!(!memory.journal().iter().any(dead), "{case}");
    let status = status(memory);
    assert_eq!((status.open, status.lanes.len()), (1, 1), "{case}: {status:?}");
    let error = &status.lanes[0].error;
    assert!(error.contains("still holds what it erases"), "{case}: {error}");
    assert!(!error.contains("secret-a"), "{case}: {error}");
}

/// The database holds nothing of what was erased, each fix applied once, and the breaker closed.
#[track_caller]
fn assert_erased(memory: &Memory, case: &str) {
    assert_eq!(memory.find("secret-a").unwrap(), [""; 0], "{case}");
    assert_eq!(counted(memory), 0, "{case}");
    assert_eq!(status(memory).open, 0, "{case}");
    assert_eq!(memory.dead_letters(&jar("a")).unwrap(), [], "{case}");
}

fn refuse(memory: &Memory) {
    for op in ["UPDATE", "DELETE"] {
        let sql = format!(
            "CREATE TRIGGER no_{op} BEFORE {op} ON rows
             BEGIN SELECT RAISE(ABORT, 'no: secret-a'); END"
        );
        memory.query("DB", &sql, []).unwrap();
    }
}

fn repair(memory: &Memory) {
    for op in ["UPDATE", "DELETE"] {
        memory.query("DB", &format!("DROP TRIGGER no_{op}"), []).unwrap();
    }
}

/// The batch waits for a repaired database, which then holds nothing of what was erased. What the
/// instance records meanwhile waits behind it, and applies after it.
#[test]
fn a_refused_erasure_is_sent_until_the_database_takes_it() {
    for (request, compacted) in requests() {
        let case = format!("{} compacted {compacted}", request.rewrite);
        let memory = secrets_of(model::<RIGHT>(), 5, compacted);
        refuse(&memory);
        let answer = memory.rewrite_waiting(&jar("a"), &request).unwrap();
        assert!(matches!(answer, RewriteResponse::Done { .. }), "{case}: {answer:?}");
        memory.settle_for(DAY).unwrap();
        assert_held(&memory, &case);
        assert_eq!(labels(&memory), ["secret-a"; 5], "{case}");
        memory.send(&jar("a"), &put("later", 1, "plain")).unwrap();
        memory.settle_for(DAY).unwrap();
        assert_held(&memory, &case);
        assert!(!labels(&memory).contains(&"plain".to_string()), "{case}");

        repair(&memory);
        memory.settle_for(5 * MINUTE).unwrap();
        assert_erased(&memory, &case);
        assert_eq!(labels(&memory).last().unwrap(), "plain", "{case}");
    }
}

/// A handler whose SQL no database takes: the batch waits, whatever builds are tried, and applies
/// once a build has the handler right. Nothing else has to be done.
#[test]
fn a_build_with_a_fixed_handler_frees_the_erasures_an_older_one_made() {
    for (request, compacted) in requests() {
        let case = format!("{} compacted {compacted}", request.rewrite);
        let memory = secrets_of(model::<TYPO>(), 5, compacted);
        memory.rewrite_waiting(&jar("a"), &request).unwrap();
        memory.settle_for(DAY).unwrap();
        assert_held(&memory, &case);
        assert_eq!(counted(&memory), 5, "{case}");

        // A build whose handler panics changes nothing, and stops no other lane.
        memory.upgrade(model::<PANICS>());
        memory.send(&jar("a"), &put("later", 1, "plain")).unwrap();
        memory.settle_for(DAY).unwrap();
        assert_held(&memory, &case);
        assert!(jars::sum(&memory, "Shelf", "all").heard.contains(&"a: 1 plain".into()), "{case}");

        memory.upgrade(model::<RIGHT>());
        memory.settle_for(6 * MINUTE).unwrap();
        assert_erased(&memory, &case);
    }
}

/// A handler that no longer has anything to fix frees its batch too.
#[test]
fn a_handler_that_adds_nothing_any_more_frees_its_batch() {
    for (request, compacted) in requests() {
        let memory = secrets_of(model::<TYPO>(), 2, compacted);
        memory.rewrite_waiting(&jar("a"), &request).unwrap();
        memory.settle_for(DAY).unwrap();
        assert_held(&memory, &request.rewrite);
        memory.upgrade(model::<NOTHING>());
        memory.settle_for(6 * MINUTE).unwrap();
        assert_eq!((status(&memory).open, counted(&memory)), (0, 2));
        assert_eq!(memory.find("secret-a").unwrap(), [""; 0]);
    }
}

/// Many batches made by the wrong handler go in one delivery, not each after its own refusal.
#[test]
fn the_batches_behind_a_refused_one_are_made_again_with_it() {
    let memory = secrets_of(model::<TYPO>(), 60, false);
    memory.rewrite_waiting(&jar("a"), &delete("d1")).unwrap();
    memory.settle_for(DAY).unwrap();
    memory.upgrade(model::<RIGHT>());
    memory.advance(5 * MINUTE);
    memory.alarm(&jar("a")).unwrap();
    assert_eq!(counted(&memory), 0, "after one delivery");
    memory.settle().unwrap();
    assert_erased(&memory, "sixty");
}

/// A batch too large with what it is made from goes without: it still waits for the database.
#[test]
fn a_batch_near_the_message_cap_is_sent_without_what_it_is_made_from() {
    let long = format!("secret-a {}", "x".repeat(2_000));
    let memory = jars::memory(model::<RIGHT>());
    memory.set_limits(Limits { max_message_bytes: 5_500, ..Limits::default() }).unwrap();
    memory.send(&jar("a"), &put("1", 1, &long)).unwrap();
    memory.settle().unwrap();
    refuse(&memory);
    let answer = memory.rewrite_waiting(&jar("a"), &relabel("secret-a", "r1")).unwrap();
    assert!(matches!(answer, RewriteResponse::Done { .. }), "{answer:?}");
    let batches = "SELECT body FROM gesta_outbox WHERE body LIKE '%rewrite_project%'
                   AND body NOT LIKE '%made_from%'";
    assert!(!memory.object_query(&jar("a"), batches).unwrap().is_empty());
    memory.settle_for(DAY).unwrap();
    assert_held(&memory, "large");
    repair(&memory);
    memory.settle_for(5 * MINUTE).unwrap();
    assert_erased(&memory, "large");
}

/// The status object hears that an erasure is held, however long it was out of reach.
#[test]
fn a_held_erasure_is_reported_however_long_the_status_object_is_away() {
    let memory = secrets_of(model::<RIGHT>(), 1, false);
    refuse(&memory);
    memory.set_fault_targets(["Test.proj:"]);
    memory.set_faults(Faults { fail_delivery: 1.0, seed: 1, ..Faults::default() });
    memory.rewrite(&jar("a"), &delete("d1")).unwrap();
    memory.settle_for(DAY).unwrap();
    assert_eq!(status(&memory).open, 0);
    memory.set_faults(Faults::default());
    memory.settle_for(5 * MINUTE).unwrap();
    assert_held(&memory, "reported late");
}

/// What the drain tells the Worker to log of a refused erasure quotes nothing, and a refusal that
/// is final opens the breaker at once.
#[test]
fn a_refused_erasure_is_logged_without_what_the_database_quotes() {
    use gesta_host::observe::{EntryClass, Fact};
    let (db, now) = (SqliteConn::open_in_memory().unwrap(), 1);
    let source = Object::new(std::sync::Arc::new(model::<RIGHT>()), jar("a")).unwrap();
    source.handle(&db, &put("1", 1, "secret-a"), now).unwrap();
    let deliver = |refusal: Option<&str>| {
        let plan = source.plan_drain(&db, now).unwrap().value;
        let answer = |lane: &Lane| match refusal.filter(|_| lane.target == "d1:DB") {
            Some(error) => LaneReport::failed(lane, error, false),
            None => {
                let applied = ItemOutcome::Delivered { note: Note::Applied };
                LaneReport::from_outcomes(lane, &vec![applied; lane.items.len()])
            }
        };
        let reports: Vec<_> = plan.lanes.iter().map(answer).collect();
        source.complete_drain(&db, &reports, now).unwrap().value
    };
    while deliver(None).remaining > 0 {}
    let answer = source.rewrite(&db, &relabel("secret-a", "r1"), &SealKeys::default(), now);
    assert!(matches!(answer.unwrap().value, RewriteResponse::Done { .. }));
    let summary = deliver(Some("Rows event 1 of Jar/a: bad JSON path: 'secret-a'"));
    assert_eq!((summary.dead.len(), summary.held), (0, 1), "{summary:?}");
    assert!(summary.changes.iter().any(|c| c.change == Change::BreakerOpened), "{summary:?}");
    let [refused] = summary.not_erased.as_slice() else { panic!("{summary:?}") };
    assert_eq!((refused.projection.as_str(), refused.rewrite.as_str()), ("Rows", "r1"));
    assert!(!format!("{summary:?}").contains("secret-a"), "{summary:?}");
    let mut facts = Vec::new();
    Fact::drain(source.model(), &summary, |fact| facts.push(fact));
    assert!(!format!("{facts:?}").contains("secret-a"));
    assert_eq!(
        facts
            .iter()
            .filter_map(|fact| match fact {
                Fact::ErasureRefused { projection, delete } =>
                    Some((projection.unwrap().name(), *delete)),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [("Rows", false)]
    );
    assert!(facts.contains(&Fact::Entries { class: EntryClass::Held, count: 1 }));
}

#[test]
fn a_late_completion_does_not_recount_the_acknowledged_prefix() {
    use gesta_host::observe::{EntryClass, Fact};

    let db = SqliteConn::open_in_memory().unwrap();
    let source = Object::new(std::sync::Arc::new(model::<RIGHT>()), jar("a")).unwrap();
    source.handle(&db, &put("1", 1, "secret-a"), 1).unwrap();
    let plan = source.plan_drain(&db, 1).unwrap().value;
    let lane = plan.lanes.iter().find(|lane| lane.target == "d1:DB").unwrap();
    let applied = ItemOutcome::Delivered { note: Note::Applied };
    let report = LaneReport::from_outcomes(lane, &[applied]);
    let mut delivered = Vec::new();
    for now in [2, 3] {
        let summary = source.complete_drain(&db, std::slice::from_ref(&report), now).unwrap().value;
        Fact::drain(source.model(), &summary, |fact| {
            if let Fact::Entries { class: EntryClass::Delivered, count } = fact {
                delivered.push((now, count));
            }
        });
    }
    assert_eq!(delivered, [(2, 1)]);
}

/// An erasure refused until its breaker opened, its handler then fixed.
fn freed(request: &RewriteRequest, compacted: bool) -> Memory {
    let memory = secrets_of(model::<TYPO>(), 3, compacted);
    memory.set_limits(Limits { max_attempts: 3, ..Limits::default() }).unwrap();
    memory.rewrite_waiting(&jar("a"), request).unwrap();
    memory
}

/// A crash around any step of case `case` of [`requests`], while the batch is refused and once
/// its handler is fixed, loses no batch and applies none twice.
fn crash_every_step(case: usize) {
    let (request, compacted) = &requests()[case];
    let run = |crash: Option<(usize, Crash)>, fixed: bool| {
        let memory = freed(request, *compacted);
        if fixed {
            memory.settle_for(12 * MINUTE).unwrap();
            memory.upgrade(model::<RIGHT>());
        }
        let start = memory.steps();
        if let Some((step, crash)) = crash {
            memory.crash_at(start + step, crash);
        }
        memory.settle_for(12 * MINUTE).unwrap();
        let steps = memory.steps() - start;
        let case = format!("{} {crash:?} fixed {fixed}", request.rewrite);
        if !fixed {
            assert_held(&memory, &case);
            memory.upgrade(model::<RIGHT>());
            memory.settle_for(12 * MINUTE).unwrap();
        }
        assert_erased(&memory, &case);
        steps
    };
    for fixed in [false, true] {
        let steps = run(None, fixed);
        assert!(steps > 0);
        println!("{} crashed runs, fixed {fixed}", 2 * steps);
        for step in 0..steps {
            for crash in [Crash::Before, Crash::After] {
                run(Some((step, crash)), fixed);
            }
        }
    }
}

#[test]
fn a_held_rewrite_survives_a_crash_at_every_step() {
    crash_every_step(0);
}

#[test]
fn a_held_delete_survives_a_crash_at_every_step() {
    crash_every_step(1);
}

#[test]
fn a_held_recall_of_a_rewrite_survives_a_crash_at_every_step() {
    crash_every_step(2);
}

#[test]
fn a_held_recall_of_a_delete_survives_a_crash_at_every_step() {
    crash_every_step(3);
}

/// Failed deliveries and lost answers, all the way: each fix is applied once, also when the
/// statements the database took were made by one build and are sent again by another.
#[test]
fn a_held_erasure_is_applied_once_under_failed_deliveries_and_lost_answers() {
    for (request, compacted) in requests() {
        for seed in 1..=15 {
            let memory = freed(&request, compacted);
            memory.set_faults(Faults {
                fail_delivery: 0.3,
                lose_ack: 0.4,
                seed,
                ..Faults::default()
            });
            memory.settle_for(30 * MINUTE).unwrap();
            memory.upgrade(model::<RIGHT>());
            memory.settle_for(DAY).unwrap();
            memory.set_faults(Faults::default());
            memory.settle_for(DAY).unwrap();
            assert_eq!(labels(&memory).iter().filter(|l| l.contains("secret")).count(), 0);
            assert_eq!(counted(&memory), 0, "{} seed {seed}", request.rewrite);
        }
    }
}
