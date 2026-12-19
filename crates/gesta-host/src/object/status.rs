//! A projection's status object (`{Model}.proj:{Name}/status`): what its sources reported of
//! their lanes to it. A source reports each change, a `sink:` lane stopped or resumed or a
//! `d1:`/`pg:` lane's breaker opened or closed, through its outbox ([`Message::Lane`]); the
//! status object keeps a row per (stream, lane) in trouble. These reports are rare.

use gesta_core::{Address, LaneEvent, Message, Millis, Outgoing, StreamId, Target};

use super::{Cols, Object, SINK};
use crate::{Applied, HostError, Note, SqlConn, SqlValue};

/// The most rows a status read lists; [`ProjectionStatus`] counts the rest.
pub const STATUS_ROWS: usize = 1_000;

/// What a projection's status object knows: the source lanes stopped behind an entry
/// (`sink:` lanes), and those whose breaker is open (`d1:` and `pg:` lanes).
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProjectionStatus {
    pub projection: String,
    /// How many lanes are stopped.
    pub stopped: u64,
    /// How many lanes' breakers are open.
    pub open: u64,
    /// The first [`STATUS_ROWS`] of them, oldest first.
    pub lanes: Vec<LaneStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LaneStatus {
    pub stream: StreamId,
    pub lane: String,
    /// `stopped` or `open`.
    pub state: String,
    /// A stop's entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    pub error: String,
    pub since: Millis,
}

impl Object {
    /// Stage a report of `event` on `lane` to the status object of every projection it concerns:
    /// the lane's own for a `sink:` lane, each projection on that database reading this
    /// aggregate for a `d1:` or `pg:` lane.
    pub(super) fn report_lane(
        &self,
        conn: &dyn SqlConn,
        lane: &str,
        event: LaneEvent,
        now: Millis,
    ) -> Result<(), HostError> {
        let Some(source) = self.address.stream() else { return Ok(()) };
        let projections: Vec<String> = match lane.strip_prefix(SINK) {
            Some(projection) => vec![projection.to_string()],
            None => self
                .aggregate_kit()?
                .lane_projections(lane)
                .into_iter()
                .map(str::to_string)
                .collect(),
        };
        let outgoing: Vec<Outgoing> = projections
            .into_iter()
            .map(|projection| Outgoing {
                target: Target::Object(Address::projection(projection.as_str())),
                message: Message::Lane {
                    projection,
                    source: source.clone(),
                    lane: lane.to_string(),
                    event: event.clone(),
                    at: now,
                },
            })
            .collect();
        self.enqueue(conn, &outgoing, now)?;
        Ok(())
    }

    /// At a status object: record what a source reported of its lane.
    pub(super) fn lane_reported(
        &self,
        conn: &dyn SqlConn,
        source: &StreamId,
        lane: &str,
        event: &LaneEvent,
        at: Millis,
    ) -> Result<Applied<Note>, HostError> {
        self.prepare(conn)?;
        let (stream, lane) = (source.to_string(), lane.to_string());
        let (state, seq, error) = match event {
            LaneEvent::Stopped { seq, error } => ("stopped", Some(*seq), error.as_str()),
            LaneEvent::BreakerOpened { error } => ("open", None, error.as_str()),
            LaneEvent::Resumed | LaneEvent::BreakerClosed => {
                conn.exec(
                    "DELETE FROM gesta_status WHERE stream = ?1 AND lane = ?2",
                    &[stream.into(), lane.into()],
                )?;
                return Ok(Applied::new(Note::Applied));
            }
        };
        conn.exec(
            "INSERT INTO gesta_status (stream, lane, state, seq, error, since)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT (stream, lane) DO UPDATE SET state = excluded.state, seq = excluded.seq,
               error = excluded.error, since = excluded.since",
            &[
                stream.into(),
                lane.into(),
                state.into(),
                seq.map_or(SqlValue::Null, SqlValue::int),
                error.into(),
                SqlValue::int(at),
            ],
        )?;
        Ok(Applied::new(Note::Applied))
    }

    /// A status object's rows: the lanes in trouble, the first [`STATUS_ROWS`] oldest first.
    pub fn projection_status(&self, conn: &dyn SqlConn) -> Result<ProjectionStatus, HostError> {
        self.guard(|| {
            let mut status =
                ProjectionStatus { projection: self.address.name.clone(), ..Default::default() };
            if !self.exists(conn)? {
                return Ok(status);
            }
            self.prepare(conn)?;
            for (state, count) in [("stopped", &mut status.stopped), ("open", &mut status.open)] {
                let rows = conn
                    .query("SELECT COUNT(*) FROM gesta_status WHERE state = ?1", &[state.into()])?;
                *count = rows
                    .first()
                    .map(|row| Cols::new(row, "status").u64(0))
                    .transpose()?
                    .unwrap_or(0);
            }
            let rows = conn.query(
                "SELECT stream, lane, state, seq, error, since FROM gesta_status
                 ORDER BY since, stream, lane LIMIT ?1",
                &[SqlValue::int(STATUS_ROWS as u64)],
            )?;
            for row in &rows {
                let cols = Cols::new(row, "status");
                let stream = StreamId::parse(cols.str(0)?)
                    .ok_or_else(|| HostError::corrupt("status stream"))?;
                status.lanes.push(LaneStatus {
                    stream,
                    lane: cols.str(1)?.to_string(),
                    state: cols.str(2)?.to_string(),
                    seq: match cols.get(3)? {
                        SqlValue::Null => None,
                        _ => Some(cols.u64(3)?),
                    },
                    error: cols.str(4)?.to_string(),
                    since: cols.u64(5)?,
                });
            }
            Ok(status)
        })
    }
}
