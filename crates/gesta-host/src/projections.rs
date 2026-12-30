//! Applying projections' statements to their database: D1 (SQLite in memory), or Postgres
//! through Hyperdrive.
//!
//! An aggregate's outbox holds one row per event a projection turned into SQL; the lane
//! `d1:NAME` or `pg:NAME` is drained in order by that aggregate alone, so each
//! `(projection, stream)` has a single writer. A delivery runs, in one transaction: for each
//! event a **fence** and the event's statements.
//!
//! The fence advances the checkpoint for `(projection, stream)` to the event's seq, and fails
//! the transaction if the checkpoint is already there or past it. So when a delivery's answer
//! is lost and the drain sends it again, the database refuses it whole, and nothing is applied
//! twice, even if the first attempt is still in flight when the second arrives. When a batch
//! fails, the drain reads the checkpoints, marks what was already applied as duplicates, and
//! applies the rest one event at a time, so one bad statement holds back its own event (and the
//! ones after it, to keep order) but not those before it.
//!
//! Gesta's own tables, and each projection's [`gesta_core::Projection::SETUP`], are created
//! when a batch finds a table missing, in one transaction (on Postgres, under an advisory lock,
//! so two first deliveries never race each other's `CREATE TABLE`); then the batch runs again.
//!
//! A database that cannot be reached ([`DbErrorKind::Unreachable`]) is not the item's fault: the
//! lane fails [`ItemOutcome::Unavailable`], which counts no attempt.
//!
//! A rewrite of an event's history sends its projections' handler batches
//! ([`Message::RewriteProject`]), fenced by a row of `gesta_rewritten` per
//! `(projection, stream, seq, rewrite)`. A batch projected again from the new version while it
//! waited at the source writes the same rows, so exactly one of the two fixes what was projected
//! of the old version: whichever reaches the database first, the other refused whole.
//!
//! A delete that stops keeps its instance's events, and the next one sends their batches again.
//! An event drops once, so every delete's batches share one fence (`~delete`), and nothing is
//! done to an event's rows after it.

use std::{
    collections::BTreeMap,
    fmt,
    future::Future,
    pin::pin,
    task::{Context, Poll, Waker},
};

use gesta_core::{Dialect, Json, Mark, Message, Millis, SqlArg, Statement, StreamId};

use crate::{ItemOutcome, Lane, LaneReport, Note};

/// The checkpoint table.
const SETUP: &str = "CREATE TABLE IF NOT EXISTS gesta_projections (
    projection TEXT NOT NULL,
    stream TEXT NOT NULL,
    seq INTEGER NOT NULL,
    PRIMARY KEY (projection, stream)
)";

/// The rewrites' fence: one row per handler batch applied, or per batch projected again for a
/// rewrite. A second row is refused by the primary key, failing its transaction.
const REWRITTEN_SETUP: &str = "CREATE TABLE IF NOT EXISTS gesta_rewritten (
    projection TEXT NOT NULL,
    stream TEXT NOT NULL,
    seq INTEGER NOT NULL,
    rewrite TEXT NOT NULL,
    PRIMARY KEY (projection, stream, seq, rewrite)
)";

/// What a delete's batches are fenced by, in place of the delete's id. No rewrite has it: only the
/// framework makes ids that start with `~`.
pub(crate) const DROPPED: &str = "~delete";

/// Write the rewrite's fence row. For an event a delete has dropped here, that is the delete's
/// again, which the primary key refuses.
const REWRITTEN: &str = "INSERT INTO gesta_rewritten (projection, stream, seq, rewrite)
    VALUES (?1, ?2, ?3, COALESCE(
        (SELECT rewrite FROM gesta_rewritten
         WHERE projection = ?1 AND stream = ?2 AND seq = ?3 AND rewrite = '~delete'), ?4))";

/// Guards (one row each would fail the batch): `waiting` while a cause is not applied, `dead`
/// once a cause was dead-lettered.
const GUARD_SETUP: &str = "CREATE TABLE IF NOT EXISTS gesta_guard (
    waiting INTEGER NOT NULL,
    dead INTEGER NOT NULL
)";

/// Per projection, the events dead-lettered on their way here, and why. Applying one (a later
/// backfill round can) deletes its row.
const SKIPPED_SETUP: &str = "CREATE TABLE IF NOT EXISTS gesta_skipped (
    projection TEXT NOT NULL,
    stream TEXT NOT NULL,
    seq INTEGER NOT NULL,
    error TEXT NOT NULL,
    PRIMARY KEY (projection, stream, seq)
)";

/// Gesta's tables on Postgres, whose integers are 32 bits unless declared `BIGINT`.
const PG_SETUP: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS gesta_projections (
    projection TEXT NOT NULL,
    stream TEXT NOT NULL,
    seq BIGINT NOT NULL,
    PRIMARY KEY (projection, stream)
)",
    "CREATE TABLE IF NOT EXISTS gesta_guard (
    waiting INTEGER NOT NULL,
    dead INTEGER NOT NULL
)",
    "CREATE TABLE IF NOT EXISTS gesta_skipped (
    projection TEXT NOT NULL,
    stream TEXT NOT NULL,
    seq BIGINT NOT NULL,
    error TEXT NOT NULL,
    PRIMARY KEY (projection, stream, seq)
)",
    "CREATE TABLE IF NOT EXISTS gesta_rewritten (
    projection TEXT NOT NULL,
    stream TEXT NOT NULL,
    seq BIGINT NOT NULL,
    rewrite TEXT NOT NULL,
    PRIMARY KEY (projection, stream, seq, rewrite)
)",
];

/// Taken first by a setup transaction on Postgres: two deliveries setting up at once take turns.
const PG_SETUP_LOCK: &str = "SELECT pg_advisory_xact_lock(7378541045285221706)";

/// Fail for good if the cause (`?1` projection, `?2` stream, `?3` seq) was dead-lettered: that
/// event, not merely one before or after it.
const GUARD_DEAD: &str = "INSERT INTO gesta_guard (waiting, dead) SELECT 0, NULL
    WHERE EXISTS (SELECT 1 FROM gesta_skipped WHERE projection = ?1 AND stream = ?2 AND seq = ?3)";

/// Wait if the cause is not applied yet.
const GUARD_WAITING: &str = "INSERT INTO gesta_guard (waiting, dead) SELECT NULL, 0
    WHERE COALESCE((SELECT seq FROM gesta_projections WHERE projection = ?1 AND stream = ?2), 0) < ?3";

/// Record a skipped cause.
const SKIP: &str =
    "INSERT INTO gesta_skipped (projection, stream, seq, error) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT (projection, stream, seq) DO NOTHING";

/// An event applied is no longer skipped.
const UNSKIP: &str = "DELETE FROM gesta_skipped WHERE projection = ?1 AND stream = ?2 AND seq = ?3";

/// How long a projection item whose cause is not applied yet waits before its lane tries again.
/// It is no attempt.
pub const CAUSE_WAIT: Millis = 1_000;

/// Advance the checkpoint to `seq`, or (when it is already at or past it) set it to NULL, which
/// the NOT NULL constraint refuses, failing the whole transaction.
const FENCE: &str = "INSERT INTO gesta_projections (projection, stream, seq) VALUES (?1, ?2, ?3)
    ON CONFLICT (projection, stream) DO UPDATE
    SET seq = CASE WHEN excluded.seq > gesta_projections.seq THEN excluded.seq END";

/// What a failed batch means for the lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbErrorKind {
    /// The database did not answer: no connection, a lost one, a timeout. No attempt is counted.
    Unreachable,
    /// The fence refused an event already applied.
    Fence,
    /// The rewrites' fence refused a fix already applied.
    RewriteFence,
    /// A guard: a cause is not applied yet.
    Waiting,
    /// A guard: a cause was dead-lettered.
    DeadCause,
    /// A table does not exist: the setup runs, then the batch again.
    MissingTable,
    /// The database refused something in the batch. Counts an attempt.
    Refused,
}

/// Why a batch failed, classified ([`DbErrorKind`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbError {
    pub kind: DbErrorKind,
    pub message: String,
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl DbError {
    pub fn new(kind: DbErrorKind, message: impl Into<String>) -> Self {
        Self { kind, message: message.into() }
    }

    pub fn unreachable(message: impl Into<String>) -> Self {
        Self::new(DbErrorKind::Unreachable, message)
    }

    /// A D1 or SQLite error, classified by its text: SQLite names the table and column of a
    /// failed constraint (`NOT NULL constraint failed: gesta_projections.seq`).
    pub fn sqlite(message: impl Into<String>) -> Self {
        let message = message.into();
        let kind = if message.contains("gesta_projections.seq") {
            DbErrorKind::Fence
        } else if message.contains("gesta_rewritten.") {
            DbErrorKind::RewriteFence
        } else if message.contains("gesta_guard.waiting") {
            DbErrorKind::Waiting
        } else if message.contains("gesta_guard.dead") {
            DbErrorKind::DeadCause
        } else if message.contains("no such table") {
            DbErrorKind::MissingTable
        } else if ["Network connection lost", "overloaded"].iter().any(|t| message.contains(t)) {
            DbErrorKind::Unreachable
        } else {
            DbErrorKind::Refused
        };
        Self { kind, message }
    }

    /// A Postgres error, classified by its SQLSTATE (`code`) and the table and column the server
    /// names. No code: the error did not come from the server (the connection failed or was
    /// lost), so it is unreachable.
    pub fn postgres(
        code: Option<&str>,
        table: Option<&str>,
        column: Option<&str>,
        message: impl Into<String>,
    ) -> Self {
        let kind = match (code, table, column) {
            (None, _, _) => DbErrorKind::Unreachable,
            // Connection exceptions, the server shutting down, too many connections.
            (Some(code), _, _)
                if code.starts_with("08")
                    || matches!(code, "57P01" | "57P02" | "57P03" | "53300") =>
            {
                DbErrorKind::Unreachable
            }
            (Some("23502"), Some("gesta_projections"), Some("seq")) => DbErrorKind::Fence,
            (Some("23505"), Some("gesta_rewritten"), _) => DbErrorKind::RewriteFence,
            (Some("23502"), Some("gesta_guard"), Some("waiting")) => DbErrorKind::Waiting,
            (Some("23502"), Some("gesta_guard"), Some("dead")) => DbErrorKind::DeadCause,
            (Some("42P01"), _, _) => DbErrorKind::MissingTable,
            _ => DbErrorKind::Refused,
        };
        Self { kind, message: message.into() }
    }
}

/// A database that runs statements in one transaction.
pub trait Database {
    /// Run `statements` in order, all or nothing; return each statement's rows as JSON objects.
    fn batch(
        &self,
        statements: Vec<Statement>,
    ) -> impl Future<Output = Result<Vec<Vec<Json>>, DbError>>;
}

/// What a lane's database speaks, and what creates its tables.
#[derive(Debug, Clone, Copy)]
pub struct Schema<'a> {
    pub dialect: Dialect,
    /// The projections' [`gesta_core::Projection::SETUP`] statements for this database
    /// ([`gesta_core::Model::setup`]).
    pub setup: &'a [&'static str],
}

impl Schema<'_> {
    /// Gesta's own statement `sql`, written with `?N` placeholders, in this dialect.
    fn own(&self, sql: &str, params: impl IntoIterator<Item = SqlArg>) -> Statement {
        match self.dialect {
            Dialect::Sqlite => Statement::new(sql, params),
            Dialect::Postgres => Statement::new(sql.replace('?', "$"), params),
        }
    }

    /// The setup transaction: gesta's tables, then the projections'.
    fn setup_statements(&self) -> Vec<Statement> {
        let own: &[&str] = match self.dialect {
            Dialect::Sqlite => &[SETUP, GUARD_SETUP, SKIPPED_SETUP, REWRITTEN_SETUP],
            Dialect::Postgres => PG_SETUP,
        };
        let lock = (self.dialect == Dialect::Postgres).then_some(PG_SETUP_LOCK);
        lock.into_iter()
            .chain(own.iter().copied())
            .chain(self.setup.iter().copied())
            .map(|sql| Statement::new(sql, []))
            .collect()
    }
}

/// Run `statements` in one transaction; if a table is missing, set the database up (gesta's
/// tables, then the projections' [`Schema::setup`], in one transaction that Postgres runs under an
/// advisory lock) and run them again. A setup that fails is [`DbErrorKind::Refused`] (or
/// unreachable), and so is a table still missing after it.
pub async fn run<D: Database>(
    db: &D,
    schema: &Schema<'_>,
    statements: Vec<Statement>,
) -> Result<Vec<Vec<Json>>, DbError> {
    run_observed(db, schema, statements, || crate::observe::unobserved(0)).await
}

async fn run_observed<F: FnOnce(crate::observe::Outcome)>(
    db: &impl Database,
    schema: &Schema<'_>,
    statements: Vec<Statement>,
    mut begin: impl FnMut() -> Option<crate::observe::Scope<F>>,
) -> Result<Vec<Vec<Json>>, DbError> {
    match write_batch(db, statements.clone(), begin()).await {
        Err(error) if error.kind == DbErrorKind::MissingTable => {
            db.batch(schema.setup_statements()).await.map_err(|setup| match setup.kind {
                DbErrorKind::Unreachable => setup,
                _ => DbError::new(DbErrorKind::Refused, format!("{error}; setting up: {setup}")),
            })?;
            write_batch(db, statements, begin()).await.map_err(|again| match again.kind {
                DbErrorKind::MissingTable => DbError::new(DbErrorKind::Refused, again.message),
                _ => again,
            })
        }
        other => other,
    }
}

struct Item<'a> {
    projection: &'a str,
    source: &'a StreamId,
    seq: u64,
    kind: ItemKind<'a>,
}

enum ItemKind<'a> {
    /// A projection's statements, after its causes, writing the fence rows of the rewrites it
    /// was projected again for.
    Project { statements: &'a [Statement], marks: &'a [Mark], rewritten: &'a [String] },
    /// A projection's rewrite handler's statements, once per rewrite, or per event for a delete.
    Rewrite { rewrite: &'a str, statements: &'a [Statement] },
    /// A cause dead-lettered at its source: waiting guards fail for good.
    Skipped { error: &'a str },
}

impl Item<'_> {
    fn statements(&self, schema: &Schema<'_>) -> Vec<Statement> {
        match &self.kind {
            ItemKind::Project { statements, marks, rewritten } => {
                let target = Mark::projection_target(self.projection);
                let mut out = Vec::with_capacity(statements.len() + 2 + 2 * marks.len());
                for mark in marks.iter().filter(|mark| mark.target == target) {
                    for guard in [GUARD_DEAD, GUARD_WAITING] {
                        out.push(schema.own(
                            guard,
                            [
                                self.projection.into(),
                                mark.source.to_string().into(),
                                mark.seq.into(),
                            ],
                        ));
                    }
                }
                let at = [self.projection.into(), self.source.to_string().into(), self.seq.into()];
                out.push(schema.own(FENCE, at.clone()));
                out.push(schema.own(UNSKIP, at));
                for rewrite in *rewritten {
                    out.push(self.rewritten(schema, rewrite));
                }
                out.extend(statements.iter().cloned());
                out
            }
            ItemKind::Rewrite { rewrite, statements } => {
                let mut out = Vec::with_capacity(statements.len() + 1);
                out.push(self.rewritten(schema, rewrite));
                out.extend(statements.iter().cloned());
                out
            }
            ItemKind::Skipped { error } => vec![schema.own(
                SKIP,
                [
                    self.projection.into(),
                    self.source.to_string().into(),
                    self.seq.into(),
                    (*error).into(),
                ],
            )],
        }
    }
}

impl Item<'_> {
    fn rewritten(&self, schema: &Schema<'_>, rewrite: &str) -> Statement {
        schema.own(
            REWRITTEN,
            [
                self.projection.into(),
                self.source.to_string().into(),
                self.seq.into(),
                rewrite.into(),
            ],
        )
    }
}

fn transaction<'a>(
    schema: &Schema<'_>,
    items: impl IntoIterator<Item = &'a Item<'a>>,
) -> Vec<Statement> {
    items.into_iter().flat_map(|item| item.statements(schema)).collect()
}

/// How an item's error names it, before a colon and the database's words.
pub(crate) fn item(projection: &str, seq: u64, source: &StreamId) -> String {
    format!("{projection} event {seq} of {source}")
}

/// Apply a `d1:` or `pg:` lane's items to `db`, in order.
pub async fn apply_lane<D: Database>(db: &D, schema: &Schema<'_>, lane: &Lane) -> LaneReport {
    apply_lane_observed(db, schema, lane, crate::observe::unobserved).await
}

/// Count the initial batch and each fallback write, not setup or checkpoint reads.
#[doc(hidden)]
pub async fn apply_lane_observed<D: Database, F: FnOnce(crate::observe::Outcome)>(
    db: &D,
    schema: &Schema<'_>,
    lane: &Lane,
    mut begin: impl FnMut(usize) -> Option<crate::observe::Scope<F>>,
) -> LaneReport {
    let mut items = Vec::with_capacity(lane.items.len());
    for item in &lane.items {
        items.push(match &item.message {
            Message::Project { projection, source, seq, statements, marks, rewritten } => Item {
                projection,
                source,
                seq: *seq,
                kind: ItemKind::Project { statements, marks, rewritten },
            },
            Message::RewriteProject { projection, source, seq, rewrite, statements, .. } => Item {
                projection,
                source,
                seq: *seq,
                kind: ItemKind::Rewrite { rewrite, statements },
            },
            Message::Skipped { source, seq, error, projection: Some(projection) } => {
                Item { projection, source, seq: *seq, kind: ItemKind::Skipped { error } }
            }
            _ => {
                return LaneReport::failed(
                    lane,
                    "a database takes only projection statements",
                    false,
                );
            }
        });
    }
    let applied = |n: usize| (0..n).map(|_| ItemOutcome::Delivered { note: Note::Applied });
    if items.is_empty() {
        return LaneReport::from_outcomes(lane, &[]);
    }
    let first = match run_observed(db, schema, transaction(schema, &items), || begin(items.len()))
        .await
    {
        Ok(_) => return LaneReport::from_outcomes(lane, &applied(items.len()).collect::<Vec<_>>()),
        Err(error) if error.kind == DbErrorKind::Unreachable => {
            return LaneReport::unavailable(lane, error.message);
        }
        Err(error) => error,
    };

    // Something in the batch failed: find what was applied already, then go one event at a time.
    // A database that answered the batch but not this is unreachable after all.
    let checkpoints = match checkpoints(db, schema, &items).await {
        Ok(checkpoints) => checkpoints,
        Err(error) => {
            return LaneReport::unavailable(lane, format!("{first}; reading checkpoints: {error}"));
        }
    };
    let mut outcomes = Vec::with_capacity(items.len());
    for item in &items {
        let done = checkpoints.get(&(item.projection, item.source.to_string())).copied();
        if matches!(item.kind, ItemKind::Project { .. }) && done.is_some_and(|seq| item.seq <= seq)
        {
            outcomes.push(ItemOutcome::Delivered { note: Note::Duplicate });
            continue;
        }
        match run_observed(db, schema, transaction(schema, [item]), || begin(1)).await {
            Ok(_) => outcomes.push(ItemOutcome::Delivered { note: Note::Applied }),
            // Applied already: the event's batch, or the rewrite's (by its handler, or by the
            // event's batch projected again).
            Err(error) if matches!(error.kind, DbErrorKind::Fence | DbErrorKind::RewriteFence) => {
                outcomes.push(ItemOutcome::Delivered { note: Note::Duplicate });
            }
            Err(error) => {
                let what = self::item(item.projection, item.seq, item.source);
                outcomes.push(match error.kind {
                    DbErrorKind::Waiting => ItemOutcome::Failed {
                        error: format!("{what}: waiting for a cause"),
                        retryable: true,
                        defer: Some(CAUSE_WAIT),
                    },
                    DbErrorKind::DeadCause => {
                        ItemOutcome::failed(format!("{what}: a cause was dead-lettered"), false)
                    }
                    DbErrorKind::Unreachable => {
                        ItemOutcome::Unavailable { error: format!("{what}: {error}") }
                    }
                    _ => ItemOutcome::failed(format!("{what}: {error}"), true),
                });
                break;
            }
        }
    }
    LaneReport::from_outcomes(lane, &outcomes)
}

async fn write_batch(
    db: &impl Database,
    statements: Vec<Statement>,
    scope: Option<crate::observe::Scope<impl FnOnce(crate::observe::Outcome)>>,
) -> Result<Vec<Vec<Json>>, DbError> {
    use crate::observe::Outcome;
    let answer = db.batch(statements).await;
    if let Some(scope) = scope {
        scope.finish(match answer.as_ref().err().map(|e| e.kind) {
            None => Outcome::Succeeded,
            Some(DbErrorKind::Unreachable) => Outcome::Unavailable,
            Some(DbErrorKind::Waiting) => Outcome::Deferred,
            Some(DbErrorKind::MissingTable) => Outcome::Failed,
            Some(DbErrorKind::Fence | DbErrorKind::RewriteFence) => Outcome::Duplicate,
            Some(_) => Outcome::Rejected,
        });
    }
    answer
}

async fn checkpoints<'a, D: Database>(
    db: &D,
    schema: &Schema<'_>,
    items: &[Item<'a>],
) -> Result<BTreeMap<(&'a str, String), u64>, DbError> {
    let mut streams: Vec<String> = items.iter().map(|item| item.source.to_string()).collect();
    streams.sort();
    streams.dedup();
    let placeholders: Vec<String> = (1..=streams.len()).map(|n| format!("?{n}")).collect();
    let query = schema.own(
        &format!(
            "SELECT projection, stream, seq FROM gesta_projections WHERE stream IN ({})",
            placeholders.join(", ")
        ),
        streams.into_iter().map(SqlArg::Text),
    );
    let results = run(db, schema, vec![query]).await?;
    let malformed = |what: String| DbError::new(DbErrorKind::Refused, what);
    let rows =
        results.first().ok_or_else(|| malformed("no rows for the checkpoint query".into()))?;
    let mut checkpoints = BTreeMap::new();
    for row in rows {
        let (Some(projection), Some(stream), Some(seq)) = (
            row.get("projection").and_then(Json::as_str),
            row.get("stream").and_then(Json::as_str),
            row.get("seq").and_then(Json::as_u64),
        ) else {
            return Err(malformed(format!("malformed checkpoint row {row}")));
        };
        // Only projections this lane carries matter; borrow their names from the items.
        if let Some(item) = items.iter().find(|item| item.projection == projection) {
            checkpoints.insert((item.projection, stream.to_string()), seq);
        }
    }
    Ok(checkpoints)
}

/// Run a future that never waits (a synchronous [`Database`], such as the in-memory one) to
/// completion. Returns `None` if it would have waited.
pub fn ready<F: Future>(future: F) -> Option<F::Output> {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_errors_are_classified_by_the_table_and_column_they_name() {
        let kind = |text: &str| DbError::sqlite(text).kind;
        assert_eq!(kind("NOT NULL constraint failed: gesta_projections.seq"), DbErrorKind::Fence);
        assert_eq!(
            kind("UNIQUE constraint failed: gesta_rewritten.projection, gesta_rewritten.stream"),
            DbErrorKind::RewriteFence
        );
        assert_eq!(kind("NOT NULL constraint failed: gesta_guard.waiting"), DbErrorKind::Waiting);
        assert_eq!(kind("NOT NULL constraint failed: gesta_guard.dead"), DbErrorKind::DeadCause);
        assert_eq!(kind("no such table: ledger"), DbErrorKind::MissingTable);
        assert_eq!(kind("D1_ERROR: Network connection lost."), DbErrorKind::Unreachable);
        assert_eq!(kind("CHECK constraint failed: n >= 0"), DbErrorKind::Refused);
    }

    #[test]
    fn postgres_errors_are_classified_by_sqlstate_table_and_column() {
        let kind = |code, table, column| DbError::postgres(code, table, column, "x").kind;
        assert_eq!(kind(None, None, None), DbErrorKind::Unreachable);
        assert_eq!(kind(Some("08006"), None, None), DbErrorKind::Unreachable);
        assert_eq!(kind(Some("57P01"), None, None), DbErrorKind::Unreachable);
        assert_eq!(kind(Some("53300"), None, None), DbErrorKind::Unreachable);
        let fence = kind(Some("23502"), Some("gesta_projections"), Some("seq"));
        assert_eq!(fence, DbErrorKind::Fence);
        let rewritten = kind(Some("23505"), Some("gesta_rewritten"), None);
        assert_eq!(rewritten, DbErrorKind::RewriteFence);
        let waiting = kind(Some("23502"), Some("gesta_guard"), Some("waiting"));
        assert_eq!(waiting, DbErrorKind::Waiting);
        let dead = kind(Some("23502"), Some("gesta_guard"), Some("dead"));
        assert_eq!(dead, DbErrorKind::DeadCause);
        assert_eq!(kind(Some("42P01"), None, None), DbErrorKind::MissingTable);
        // An app's own NOT NULL or duplicate is the app's refusal, not a fence.
        let own = kind(Some("23502"), Some("ledger"), Some("seq"));
        assert_eq!(own, DbErrorKind::Refused);
        assert_eq!(kind(Some("23505"), Some("ledger"), None), DbErrorKind::Refused);
        assert_eq!(kind(Some("22003"), None, None), DbErrorKind::Refused);
    }

    #[test]
    fn gesta_speaks_postgres_with_numbered_dollars_and_bigint_positions() {
        let schema = Schema { dialect: Dialect::Postgres, setup: &["CREATE TABLE app (x INT)"] };
        let fence = schema.own(FENCE, []);
        assert!(fence.sql.contains("VALUES ($1, $2, $3)"), "{}", fence.sql);
        assert!(!fence.sql.contains('?'));
        let setup: Vec<String> = schema.setup_statements().into_iter().map(|s| s.sql).collect();
        assert_eq!(setup.first().map(String::as_str), Some(PG_SETUP_LOCK));
        assert_eq!(setup.last().map(String::as_str), Some("CREATE TABLE app (x INT)"));
        assert!(setup.iter().all(|sql| !sql.contains("seq INTEGER")));
        let sqlite = Schema { dialect: Dialect::Sqlite, setup: &[] };
        assert_eq!(sqlite.own(FENCE, []).sql, FENCE);
        assert!(sqlite.setup_statements().iter().all(|s| !s.sql.contains("advisory")));
    }
}
