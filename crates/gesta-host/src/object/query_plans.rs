use super::{DRAIN_SUMMARY, HISTORY_SEGMENT, INDEXES, STATEMENTS};
use rusqlite::{Connection, OptionalExtension, StatementStatus};

fn database() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    for (_, sql) in STATEMENTS.iter().chain(INDEXES) {
        db.execute_batch(sql).unwrap();
    }
    db
}

#[test]
fn scheduling_skips_the_backlog_behind_each_head() {
    let db = database();
    let summary = || {
        let mut stmt = db.prepare(DRAIN_SUMMARY).unwrap();
        let result: (Option<i64>, i64) =
            stmt.query_row([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        (result, stmt.get_status(StatementStatus::VmStep))
    };
    assert_eq!(summary().0, (None, 0));
    db.execute_batch(
        "INSERT INTO gesta_outbox (lane, target, body, next_at) VALUES
            ('retry', '', '', 90), ('stopped', '', '', 1), ('~timer:x', '', '', 50);
         INSERT INTO gesta_lanes (lane, stopped_id) VALUES ('stopped', 2);",
    )
    .unwrap();
    let (before, steps) = summary();
    assert_eq!(before, (Some(50), 3));
    db.execute_batch(
        "WITH RECURSIVE ids(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM ids WHERE i < 1000)
         INSERT INTO gesta_outbox (lane, target, body, next_at) SELECT 'retry', '', '', 0 FROM ids;",
    )
    .unwrap();
    let (after, loaded_steps) = summary();
    assert_eq!(after, (Some(50), 1003));
    assert!(loaded_steps < 2 * steps, "{steps} -> {loaded_steps}");
}

#[test]
fn history_checks_only_the_nearest_segment_even_on_a_miss() {
    let db = database();
    db.execute_batch(
        "WITH RECURSIVE starts(i) AS (VALUES(1) UNION ALL SELECT i+10 FROM starts WHERE i < 9991)
         INSERT INTO gesta_segments (log, first, last, count, key, sha256, bytes, sealed)
         SELECT 'events', i, i+8, 9, '', '', 0, i < 9991 FROM starts;",
    )
    .unwrap();
    let lookup = |position: i64| {
        let mut stmt = db.prepare(HISTORY_SEGMENT).unwrap();
        let first =
            stmt.query_row(("events", position), |r| r.get::<_, i64>(1)).optional().unwrap();
        (first, stmt.get_status(StatementStatus::VmStep))
    };
    let (first, steps) = lookup(1);
    assert_eq!(first, Some(1));
    assert_eq!(lookup(9989).0, Some(9981));
    assert_eq!(lookup(9990).0, None);
    assert_eq!(lookup(9991).0, None);
    let (missing, loaded_steps) = lookup(10001);
    assert_eq!(missing, None);
    assert!(loaded_steps < 2 * steps, "{steps} -> {loaded_steps}");
}
