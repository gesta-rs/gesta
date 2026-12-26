use gesta_core::{Json, Message, Queued};
use gesta_host::{HostError, ItemOutcome, Lane, LaneReport, MAX_QUEUE_MESSAGE_BYTES, Note};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;

use super::{Consumer, Resources, Sqlite};
use crate::{Stage, barrier, failure, now};

const SCHEMA: &str = "CREATE TABLE spool (
    seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, envelope BLOB NOT NULL,
    due INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, error TEXT
);
CREATE INDEX due_messages ON spool(due,seq);";

pub(super) struct Spool {
    db: Connection,
    ledger: String,
    consumer: Consumer,
}

// The wire representation of Queued, borrowing the lane's JSON body.
#[derive(Serialize)]
struct Envelope<'a> {
    id: &'a str,
    body: &'a Json,
    correlation_id: &'a str,
}

impl Spool {
    pub(super) fn open(
        stage: &Stage,
        name: &str,
        ledger: String,
        consumer: Consumer,
    ) -> Result<Self, HostError> {
        let db = stage.store(&format!("queue:{name}"), SCHEMA)?;
        Ok(Self { db, ledger, consumer })
    }

    pub(super) fn accept(&self, lane: &Lane) -> LaneReport {
        match self.enqueue(lane, now()) {
            Ok(report) => {
                barrier("queue_accept");
                report
            }
            Err(error) => LaneReport::failed(lane, error.to_string(), true),
        }
    }

    fn enqueue(&self, lane: &Lane, due: u64) -> Result<LaneReport, HostError> {
        let tx = self.db.unchecked_transaction().map_err(failure)?;
        let mut outcomes = Vec::with_capacity(lane.items.len());
        for item in &lane.items {
            let Message::Enqueue { id, body, correlation_id } = &item.message else {
                outcomes.push(ItemOutcome::failed("a queue takes only enqueued messages", false));
                break;
            };
            let bytes =
                serde_json::to_vec(&Envelope { id, body, correlation_id }).map_err(failure)?;
            if bytes.len() > MAX_QUEUE_MESSAGE_BYTES {
                outcomes.push(ItemOutcome::failed(
                    format!("message too large for a queue (over {MAX_QUEUE_MESSAGE_BYTES} bytes)"),
                    false,
                ));
                break;
            }
            let inserted = tx
                .execute(
                    "INSERT INTO spool(id,envelope,due) VALUES (?,?,?) ON CONFLICT(id) DO NOTHING",
                    params![id, bytes, due],
                )
                .map_err(failure)?;
            if inserted == 0 {
                let same: bool = tx
                    .query_row("SELECT envelope=? FROM spool WHERE id=?", params![bytes, id], |r| {
                        r.get(0)
                    })
                    .map_err(failure)?;
                if !same {
                    outcomes.push(ItemOutcome::failed(
                        "queue id reused with a different envelope",
                        false,
                    ));
                    break;
                }
            }
            outcomes.push(ItemOutcome::Delivered { note: Note::Sent });
        }
        tx.commit().map_err(failure)?;
        Ok(LaneReport::from_outcomes(lane, &outcomes))
    }

    fn due(&self) -> Result<Option<u64>, HostError> {
        self.db.query_row("SELECT MIN(due) FROM spool", [], |r| r.get(0)).map_err(failure)
    }

    fn consume_one(&self, ledger: &Sqlite, at: u64) -> Result<(), HostError> {
        let row = self
            .db
            .query_row(
                "SELECT seq,envelope,attempts FROM spool WHERE due<=? ORDER BY due,seq LIMIT 1",
                [at],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?, r.get::<_, u32>(2)?)),
            )
            .optional()
            .map_err(failure)?;
        let Some((seq, bytes, attempts)) = row else { return Ok(()) };
        let message: Queued = serde_json::from_slice(&bytes).map_err(failure)?;
        match (self.consumer)(&message).and_then(|statements| ledger.transaction(&statements)) {
            Ok(_) => {
                // The consumer transaction is durable before the spool acknowledges it.
                barrier("ledger_insert");
                self.db.execute("DELETE FROM spool WHERE seq=?", [seq]).map_err(failure)?;
            }
            Err(error) => {
                let delay = (1000_u64 << attempts.min(6)).min(60_000);
                self.db
                    .execute(
                        "UPDATE spool SET due=?,attempts=attempts+1,error=? WHERE seq=?",
                        params![at.saturating_add(delay), error, seq],
                    )
                    .map_err(failure)?;
            }
        }
        Ok(())
    }
}

/// A consumer refusal, still due for retry. Never includes the queued body.
#[derive(Debug)]
pub struct QueueFailure {
    pub id: String,
    pub attempts: u64,
    pub due: u64,
    pub error: String,
}

impl Resources {
    /// The next failed messages due for retry, up to 100 per queue.
    pub fn queue_failures(&self, name: &str) -> Result<Vec<QueueFailure>, HostError> {
        let spool =
            self.0.queues.get(name).ok_or_else(|| failure(format!("unknown queue {name}")))?;
        let mut stmt = spool
            .db
            .prepare(
                "SELECT id,attempts,due,error FROM spool
            WHERE error IS NOT NULL ORDER BY due,seq LIMIT 100",
            )
            .map_err(failure)?;
        stmt.query_map([], |r| {
            Ok(QueueFailure {
                id: r.get(0)?,
                attempts: r.get(1)?,
                due: r.get(2)?,
                error: r.get(3)?,
            })
        })
        .map_err(failure)?
        .collect::<Result<_, _>>()
        .map_err(failure)
    }

    pub(crate) fn queue_due(&self) -> Result<Option<u64>, HostError> {
        let mut first: Option<u64> = None;
        for spool in self.0.queues.values() {
            if let Some(due) = spool.due()? {
                first = Some(first.map_or(due, |at| at.min(due)));
            }
        }
        Ok(first)
    }

    /// One row per queue per turn. No open transaction spans the two files.
    pub(crate) async fn consume(&self) -> Result<(), HostError> {
        for spool in self.0.queues.values() {
            spool.consume_one(self.sqlite(&spool.ledger)?, now())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gesta_core::Statement;
    use gesta_host::DeliverItem;
    use serde_json::json;

    #[test]
    fn oversized_envelope_stops_at_the_accepted_prefix() {
        let spool = Spool {
            db: Connection::open_in_memory().unwrap(),
            ledger: "ledger".into(),
            consumer: |_| unreachable!(),
        };
        spool.db.execute_batch(SCHEMA).unwrap();
        let item = |id: i64, body| DeliverItem {
            id,
            message: Message::Enqueue { id: format!("~{id}"), body, correlation_id: "c".into() },
        };
        let lane = Lane {
            target: "queue:q".into(),
            narrow: false,
            rewrites: 0,
            items: vec![
                item(1, json!(1)),
                item(2, Json::String("x".repeat(MAX_QUEUE_MESSAGE_BYTES))),
                item(3, json!(3)),
            ],
        };
        let report = spool.enqueue(&lane, 10).unwrap();
        assert_eq!(report.delivered, [1]);
        assert!(report.failure.is_some());
        assert_eq!(
            spool
                .db
                .query_row("SELECT group_concat(id) FROM spool", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "~1"
        );
    }

    #[test]
    fn lost_answer_preserves_backoff_across_reopen_and_ledger_redelivery_is_idempotent() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let open = || Spool {
            db: Connection::open(file.path()).unwrap(),
            ledger: "ledger".into(),
            consumer: |message| {
                Ok(vec![Statement::new(
                    "INSERT OR IGNORE INTO alerts VALUES (?1,?2)",
                    [message.id.clone().into(), message.correlation_id.clone().into()],
                )])
            },
        };
        let ledger = Sqlite::new(Connection::open_in_memory().unwrap()).unwrap();
        let spool = open();
        spool.db.execute_batch(SCHEMA).unwrap();
        let lane = Lane {
            target: "queue:q".into(),
            narrow: false,
            rewrites: 0,
            items: vec![DeliverItem {
                id: 1,
                message: Message::Enqueue {
                    id: "~1".into(),
                    body: json!(7),
                    correlation_id: "c".into(),
                },
            }],
        };
        assert!(spool.enqueue(&lane, 0).unwrap().failure.is_none());
        spool.consume_one(&ledger, 0).unwrap();
        drop(spool);
        let spool = open();
        spool.enqueue(&lane, 10).unwrap();
        assert_eq!(spool.due().unwrap(), Some(1000));
        ledger.query(&Statement::new("CREATE TABLE alerts(id PRIMARY KEY,c)", [])).unwrap();
        for _ in 0..2 {
            spool.consume_one(&ledger, 1000).unwrap();
            assert_eq!(spool.due().unwrap(), None);
            spool.enqueue(&lane, 1000).unwrap();
        }
        assert_eq!(
            ledger.query(&Statement::new("SELECT * FROM alerts", [])).unwrap(),
            [json!({"id":"~1","c":"c"})]
        );
    }
}
