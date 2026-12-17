//! Applying projections' statements to their database (D1 on Cloudflare, SQLite in memory).
//!
//! An aggregate's outbox holds one row per event a projection turned into SQL; the lane
//! `d1:NAME` is drained in order by that aggregate alone, so each `(projection, stream)` has a
//! single writer. A delivery runs, in one transaction (a D1 batch): the checkpoint table's
//! `CREATE TABLE IF NOT EXISTS`, then for each event a **fence** and the event's statements.
//!
//! The fence advances the checkpoint for `(projection, stream)` to the event's seq, and fails
//! the transaction if the checkpoint is already there or past it. So when a delivery's answer
//! is lost and the drain sends it again, the database refuses it whole, and nothing is applied
//! twice, even if the first attempt is still in flight when the second arrives. When a batch
//! fails, the drain reads the checkpoints, marks what was already applied as duplicates, and
//! applies the rest one event at a time, so one bad statement holds back its own event (and the
//! ones after it, to keep order) but not those before it.
//!
//! A rewrite of an event's history sends its projections' handler batches
//! ([`Message::RewriteProject`]), fenced by a row of `gesta_rewritten` per
//! `(projection, stream, seq, rewrite)`. A batch projected again from the new version while it
//! waited at the source writes the same rows, so exactly one of the two fixes what was projected
//! of the old version: whichever reaches the database first, the other refused whole.

use std::{
    collections::BTreeMap,
    future::Future,
    pin::pin,
    task::{Context, Poll, Waker},
};

use gesta_core::{Json, Mark, Message, Millis, SqlArg, Statement, StreamId};

use crate::{ItemOutcome, Lane, LaneReport, Note};

/// The checkpoint table, created by every delivery (it costs nothing once it exists).
pub const SETUP: &str = "CREATE TABLE IF NOT EXISTS gesta_projections (
    projection TEXT NOT NULL,
    stream TEXT NOT NULL,
    seq INTEGER NOT NULL,
    PRIMARY KEY (projection, stream)
)";

/// The rewrites' fence: one row per handler batch applied, or per batch projected again for a
/// rewrite. A second row is refused by the primary key, failing its transaction.
pub const REWRITTEN_SETUP: &str = "CREATE TABLE IF NOT EXISTS gesta_rewritten (
    projection TEXT NOT NULL,
    stream TEXT NOT NULL,
    seq INTEGER NOT NULL,
    rewrite TEXT NOT NULL,
    PRIMARY KEY (projection, stream, seq, rewrite)
)";

/// Write the rewrite's fence row.
const REWRITTEN: &str =
    "INSERT INTO gesta_rewritten (projection, stream, seq, rewrite) VALUES (?1, ?2, ?3, ?4)";

/// What the rewrites' fence's refusal says (SQLite: `UNIQUE constraint failed:
/// gesta_rewritten.projection, ...`).
fn is_rewritten_refusal(error: &str) -> bool {
    error.contains("gesta_rewritten.")
}

/// Guards (one row each would fail the batch): `waiting` while a cause is not applied, `dead`
/// once a cause was dead-lettered.
pub const GUARD_SETUP: &str = "CREATE TABLE IF NOT EXISTS gesta_guard (
    waiting INTEGER NOT NULL,
    dead INTEGER NOT NULL
)";

/// Per projection, the events dead-lettered on their way here, and why. Applying one (a later
/// backfill round can) deletes its row.
pub const SKIPPED_SETUP: &str = "CREATE TABLE IF NOT EXISTS gesta_skipped (
    projection TEXT NOT NULL,
    stream TEXT NOT NULL,
    seq INTEGER NOT NULL,
    error TEXT NOT NULL,
    PRIMARY KEY (projection, stream, seq)
)";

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

/// What a fence's refusal says (SQLite: `NOT NULL constraint failed: gesta_projections.seq`).
fn is_fence_refusal(error: &str) -> bool {
    error.contains("gesta_projections.seq")
}

/// A guard's refusal: a cause is not applied yet.
fn is_waiting(error: &str) -> bool {
    error.contains("gesta_guard.waiting")
}

/// A guard's refusal: a cause was dead-lettered.
fn is_dead_cause(error: &str) -> bool {
    error.contains("gesta_guard.dead")
}

fn setup() -> Vec<Statement> {
    [SETUP, GUARD_SETUP, SKIPPED_SETUP, REWRITTEN_SETUP]
        .into_iter()
        .map(|sql| Statement::new(sql, []))
        .collect()
}

/// A database that runs statements in one transaction.
pub trait Database {
    /// Run `statements` in order, all or nothing; return each statement's rows as JSON objects.
    fn batch(
        &self,
        statements: Vec<Statement>,
    ) -> impl Future<Output = Result<Vec<Vec<Json>>, String>>;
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
    /// A projection's rewrite handler's statements, once per rewrite.
    Rewrite { rewrite: &'a str, statements: &'a [Statement] },
    /// A cause dead-lettered at its source: waiting guards fail for good.
    Skipped { error: &'a str },
}

impl Item<'_> {
    fn statements(&self) -> Vec<Statement> {
        match &self.kind {
            ItemKind::Project { statements, marks, rewritten } => {
                let target = Mark::projection_target(self.projection);
                let mut out = Vec::with_capacity(statements.len() + 2 + 2 * marks.len());
                for mark in marks.iter().filter(|mark| mark.target == target) {
                    for guard in [GUARD_DEAD, GUARD_WAITING] {
                        out.push(Statement::new(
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
                out.push(Statement::new(FENCE, at.clone()));
                out.push(Statement::new(UNSKIP, at));
                for rewrite in *rewritten {
                    out.push(self.rewritten(rewrite));
                }
                out.extend(statements.iter().cloned());
                out
            }
            ItemKind::Rewrite { rewrite, statements } => {
                let mut out = Vec::with_capacity(statements.len() + 1);
                out.push(self.rewritten(rewrite));
                out.extend(statements.iter().cloned());
                out
            }
            ItemKind::Skipped { error } => vec![Statement::new(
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
    fn rewritten(&self, rewrite: &str) -> Statement {
        Statement::new(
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

fn transaction<'a>(items: impl IntoIterator<Item = &'a Item<'a>>) -> Vec<Statement> {
    let mut statements = setup();
    for item in items {
        statements.extend(item.statements());
    }
    statements
}

/// Apply a `d1:` lane's items to `db`, in order.
pub async fn apply_lane<D: Database>(db: &D, lane: &Lane) -> LaneReport {
    let mut items = Vec::with_capacity(lane.items.len());
    for item in &lane.items {
        items.push(match &item.message {
            Message::Project { projection, source, seq, statements, marks, rewritten } => Item {
                projection,
                source,
                seq: *seq,
                kind: ItemKind::Project { statements, marks, rewritten },
            },
            Message::RewriteProject { projection, source, seq, rewrite, statements } => Item {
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
    let first = match db.batch(transaction(&items)).await {
        Ok(_) => return LaneReport::from_outcomes(lane, &applied(items.len()).collect::<Vec<_>>()),
        Err(error) => error,
    };

    // Something in the batch failed: find what was applied already, then go one event at a time.
    let checkpoints = match checkpoints(db, &items).await {
        Ok(checkpoints) => checkpoints,
        Err(error) => {
            return LaneReport::failed(
                lane,
                format!("{first}; reading checkpoints: {error}"),
                true,
            );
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
        match db.batch(transaction([item])).await {
            Ok(_) => outcomes.push(ItemOutcome::Delivered { note: Note::Applied }),
            // Applied already: the event's batch, or the rewrite's (by its handler, or by the
            // event's batch projected again).
            Err(error) if is_fence_refusal(&error) || is_rewritten_refusal(&error) => {
                outcomes.push(ItemOutcome::Delivered { note: Note::Duplicate });
            }
            Err(error) => {
                let what = format!("{} event {} of {}", item.projection, item.seq, item.source);
                outcomes.push(if is_waiting(&error) {
                    ItemOutcome::Failed {
                        error: format!("{what}: waiting for a cause"),
                        retryable: true,
                        defer: Some(CAUSE_WAIT),
                    }
                } else if is_dead_cause(&error) {
                    ItemOutcome::failed(format!("{what}: a cause was dead-lettered"), false)
                } else {
                    ItemOutcome::failed(format!("{what}: {error}"), true)
                });
                break;
            }
        }
    }
    LaneReport::from_outcomes(lane, &outcomes)
}

async fn checkpoints<'a, D: Database>(
    db: &D,
    items: &[Item<'a>],
) -> Result<BTreeMap<(&'a str, String), u64>, String> {
    let mut streams: Vec<String> = items.iter().map(|item| item.source.to_string()).collect();
    streams.sort();
    streams.dedup();
    let placeholders: Vec<String> = (1..=streams.len()).map(|n| format!("?{n}")).collect();
    let query = Statement::new(
        format!(
            "SELECT projection, stream, seq FROM gesta_projections WHERE stream IN ({})",
            placeholders.join(", ")
        ),
        streams.into_iter().map(SqlArg::Text),
    );
    let mut statements = setup();
    let at = statements.len();
    statements.push(query);
    let results = db.batch(statements).await?;
    let rows = results.get(at).ok_or("no rows for the checkpoint query")?;
    let mut checkpoints = BTreeMap::new();
    for row in rows {
        let (Some(projection), Some(stream), Some(seq)) = (
            row.get("projection").and_then(Json::as_str),
            row.get("stream").and_then(Json::as_str),
            row.get("seq").and_then(Json::as_u64),
        ) else {
            return Err(format!("malformed checkpoint row {row}"));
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
