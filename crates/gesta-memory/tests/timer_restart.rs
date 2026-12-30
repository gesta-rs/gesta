//! A policy timer's deadline survives closing both the object and its SQLite connection.

mod meters;

use std::{cell::Cell, fs, path::PathBuf, sync::Arc, time::Duration};

use gesta_core::{Address, Effects, Envelope, Model, Policy, PolicyOf, When};
use gesta_host::{
    Applied, HostError, ItemOutcome, LaneReport, LocalStep, Note, Object, Row, SqlConn, SqlError,
    SqlValue,
    observe::{Fact, LocalKind, Metric, Outcome, Transaction, Value},
};
use gesta_sqlite::SqliteConn;
use meters::{Meter, Metered, Tick};
use rusqlite::Connection;

struct Reminder;

impl Policy for Reminder {
    const NAME: &'static str = "Reminder";
}

impl PolicyOf<Meter> for Reminder {
    fn react(_: &Envelope<Metered>, effects: &mut Effects) {
        effects.schedule::<Meter, Tick>(
            "remind",
            When::After(100),
            "receiver",
            Tick { by: vec![1] },
        );
    }
}

struct Directory(PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Copy)]
enum Case {
    Fresh,
    Deferred,
    Retry,
    Replaced,
    RolledBack,
}

fn complete_failure(
    object: &Object,
    db: &SqliteConn,
    lane: &str,
    case: Case,
    open: impl FnOnce() -> SqliteConn,
) -> u64 {
    let failure = if matches!(case, Case::Deferred) {
        HostError::Held { object: "busy".into() }
    } else {
        HostError::Sql(SqlError("storage".into()))
    };
    // A second reader in rollback-journal mode lets local_failed stage a retry,
    // but prevents SQLite from committing it.
    let reader = matches!(case, Case::RolledBack).then(|| {
        let mode: String =
            db.connection().query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0)).unwrap();
        assert_eq!(mode, "delete");
        db.connection().busy_timeout(Duration::ZERO).unwrap();
        let reader = open();
        reader.connection().execute_batch("BEGIN").unwrap();
        reader.connection().query_row("SELECT 1 FROM gesta_outbox", [], |_| Ok(())).unwrap();
        reader
    });
    let tx = Transaction::begin(object);
    db.begin().unwrap();
    let completion = object.local_failed(db, lane, &failure, 1_100).unwrap();
    let error = db.commit().err().map(HostError::Sql);
    assert_eq!(error.is_some(), reader.is_some());
    if error.is_some() {
        db.rollback().unwrap();
    }
    let mut steps = Vec::new();
    tx.finish(true, error.as_ref(), Duration::ZERO, |fact| {
        if let Fact::Local { kind, outcome } = fact {
            steps.push((kind, outcome));
        }
    });
    match case {
        Case::RolledBack => {
            assert!(steps.is_empty());
            return 1_100;
        }
        Case::Deferred => assert_eq!(steps, [(LocalKind::Timer, Outcome::Deferred)]),
        Case::Retry | Case::Replaced => assert_eq!(steps, [(LocalKind::Timer, Outcome::Retrying)]),
        Case::Fresh => unreachable!(),
    }
    let deadline = completion.alarm.unwrap();
    assert!(deadline > 1_100);
    deadline
}

fn model() -> Arc<Model> {
    Arc::new(
        Model::builder("Test")
            .aggregate::<Meter>(|a| a.handles::<Tick>())
            .policy::<Reminder>(|p| p.of::<Meter>().sends::<Meter, Tick>())
            .build()
            .unwrap(),
    )
}

struct Counted {
    db: SqliteConn,
    queries: Cell<usize>,
    rows: Cell<usize>,
    scans: Cell<i32>,
}

impl SqlConn for Counted {
    fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<Row>, SqlError> {
        let rows = self.db.query(sql, params)?;
        self.queries.set(self.queries.get() + 1);
        self.rows.set(self.rows.get() + rows.len());
        // Read the statement counter from the same cache entry without executing it.
        let statement = self.db.connection().prepare_cached(sql).unwrap();
        self.scans.set(
            self.scans.get() + statement.reset_status(rusqlite::StatementStatus::FullscanStep),
        );
        Ok(rows)
    }

    fn database_size(&self) -> Result<u64, SqlError> {
        self.queries.set(self.queries.get() + 1);
        self.db.database_size()
    }
}

#[test]
fn observed_timer_and_drain_do_not_add_sql_or_wakes() {
    let memory = meters::meters();
    meters::ticks(&memory, "source", &[1]);
    let events = meters::deliveries(&memory, "source");
    let run = |observe: bool| {
        let object = Object::new(model(), Address::policy("Reminder", "source")).unwrap();
        let db = Counted {
            db: SqliteConn::open_in_memory().unwrap(),
            queries: Cell::default(),
            rows: Cell::default(),
            scans: Cell::default(),
        };
        let mut alarms = Vec::new();
        let mut facts = Vec::new();
        let mut turn = |work: &mut dyn FnMut() -> Option<u64>| {
            let tx = observe.then(|| Transaction::begin(&object));
            db.db.begin().unwrap();
            let before = db.db.total_changes();
            let alarm = work();
            db.db.commit().unwrap();
            alarms.extend(alarm);
            if let Some(tx) = tx {
                tx.finish(before != db.db.total_changes(), None, Duration::ZERO, |fact| {
                    facts.push(fact)
                });
            }
        };
        turn(&mut || object.receive(&db, &events[0], 1_000).unwrap().alarm);
        let lane = object.due_local(&db, 1_100).unwrap().remove(0);
        turn(&mut || object.run_local(&db, &lane, 1_101).unwrap().alarm);
        let mut reports = Vec::new();
        turn(&mut || {
            let Applied { value, alarm } = object.plan_drain(&db, 1_102).unwrap();
            for lane in value.lanes {
                reports.push(LaneReport::from_outcomes(
                    &lane,
                    &[ItemOutcome::Delivered { note: Note::Duplicate }],
                ));
            }
            alarm
        });
        turn(&mut || {
            let applied = object.complete_drain(&db, &reports, 1_103).unwrap();
            assert_eq!(applied.value.delivered, 1);
            applied.alarm
        });
        assert_eq!(facts.iter().any(|f| matches!(f, Fact::OutboxLateness { .. })), observe);
        assert_eq!(facts.iter().any(|f| matches!(f, Fact::Dispatch { .. })), observe);
        assert!(!alarms.is_empty());
        (db.queries.get(), db.rows.get(), db.scans.get(), db.db.total_changes(), alarms)
    };
    let control = run(false);
    assert_eq!(run(true), control);
    println!(
        "queries and size checks={}, returned rows={}, full scan steps={}, writes={}, wake requests={}",
        control.0,
        control.1,
        control.2,
        control.3,
        control.4.len()
    );
}

#[test]
fn timer_lateness_uses_the_committed_deadline_after_reopening_sqlite() {
    use Case::*;

    let model = model();
    let policy = || Object::new(model.clone(), Address::policy("Reminder", "source")).unwrap();
    let memory = meters::meters();
    meters::ticks(&memory, "source", &[1, 2]);
    let events = meters::deliveries(&memory, "source");
    let dir = std::env::temp_dir().join(format!("gesta-timer-restart-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let dir = Directory(dir);

    for (index, case) in [Fresh, Deferred, Retry, Replaced, RolledBack].into_iter().enumerate() {
        let path = dir.0.join(format!("{index}.sqlite"));
        let open = || SqliteConn::from(Connection::open(&path).unwrap());
        let db = open();
        let object = policy();
        db.begin().unwrap();
        object.receive(&db, &events[0], 1_000).unwrap();
        db.commit().unwrap();
        let lane = object.due_local(&db, 1_100).unwrap().remove(0);
        let mut deadline = match case {
            Fresh => 1_100,
            _ => complete_failure(&object, &db, &lane, case, open),
        };
        if matches!(case, Replaced) {
            // Replace a marked row, not another fresh timer.
            db.begin().unwrap();
            object.receive(&db, &events[1], 1_101).unwrap();
            db.commit().unwrap();
            deadline = 1_201;
        }
        drop(object);
        drop(db);

        let db = open();
        let object = policy();
        let stored: (i64, i64) = db
            .connection()
            .query_row(
                "SELECT attempts, next_at FROM gesta_outbox WHERE lane = ?1",
                [&lane],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored, (i64::from(matches!(case, Retry)), i64::try_from(deadline).unwrap()));
        let tx = Transaction::begin(&object);
        db.begin().unwrap();
        let step = object.run_local(&db, &lane, deadline + 125).unwrap();
        db.commit().unwrap();
        assert!(matches!(step.value, LocalStep::Moved { .. }));
        let mut samples = Vec::new();
        tx.finish(true, None, Duration::ZERO, |fact| {
            fact.measurements(|metric, value| {
                if matches!(metric, Metric::LocalLateness | Metric::TimerLateness) {
                    samples.push((metric, value));
                }
            });
        });
        let original = matches!(case, Fresh | Replaced | RolledBack);
        assert_eq!(samples.len(), 1 + usize::from(original));
        assert!(samples.contains(&(Metric::LocalLateness, Value::Seconds(0.125))));
        assert_eq!(samples.contains(&(Metric::TimerLateness, Value::Seconds(0.125))), original);
    }
}
