//! A projection's status object (`{Model}.proj:{Name}/status`): what its sources reported of
//! their lanes to it. Sources report stops, breaker changes and outages through their outboxes
//! ([`Message::Lane`]). An outage can coexist with a stop or an open breaker.

use gesta_core::{Address, LaneEvent, Message, Millis, Outgoing, StreamId, Target};

use super::reasons::LEFT_OUT;
use super::{Cols, Object, SINK};
use crate::{Applied, HostError, Note, SqlConn, SqlValue};

/// The most rows in each list of a [`ProjectionStatus`]. Counts include every row.
pub const STATUS_ROWS: usize = 1_000;

/// What sources last reported, not a health probe. An idle lane cannot detect an outage.
/// Outages have their own list so they never displace stops or open breakers.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProjectionStatus {
    pub projection: String,
    /// How many lanes are stopped.
    pub stopped: u64,
    /// How many lanes' breakers are open.
    pub open: u64,
    /// The first [`STATUS_ROWS`] of them, oldest first.
    pub lanes: Vec<LaneStatus>,
    /// Lanes that reported an outage and have not confirmed an application since.
    #[serde(default)]
    pub unavailable: u64,
    /// The first [`STATUS_ROWS`] outages, oldest first.
    #[serde(default)]
    pub outages: Vec<Outage>,
}

/// A source lane whose store stayed unavailable for [`crate::Limits::projection_outage`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Outage {
    pub stream: StreamId,
    pub lane: String,
    /// When the source first observed the outage, on its clock.
    pub since: Millis,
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
        self.report_lane_at(conn, lane, event, now, now)
    }

    /// [`Object::report_lane`], of what happened at `at`.
    pub(super) fn report_lane_at(
        &self,
        conn: &dyn SqlConn,
        lane: &str,
        event: LaneEvent,
        at: Millis,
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
                    at,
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
        let stream = source.to_string();
        let (state, seq, error) = match event {
            LaneEvent::Outage { since } => {
                conn.exec(
                    "INSERT INTO gesta_outages (stream, lane, since) VALUES (?1, ?2, ?3)
                     ON CONFLICT (stream, lane) DO NOTHING",
                    &[stream.into(), lane.into(), SqlValue::int(*since)],
                )?;
                return Ok(Applied::new(Note::Applied));
            }
            LaneEvent::Recovered => {
                conn.exec(
                    "DELETE FROM gesta_outages WHERE stream = ?1 AND lane = ?2",
                    &[stream.into(), lane.into()],
                )?;
                return Ok(Applied::new(Note::Applied));
            }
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
        // A rewrite left the error out. The report it replaced, sent before, may still come.
        conn.exec(
            "INSERT INTO gesta_status (stream, lane, state, seq, error, since)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT (stream, lane) DO UPDATE SET state = excluded.state, seq = excluded.seq,
               error = excluded.error, since = excluded.since
             WHERE since <> excluded.since OR error <> ?7",
            &[
                stream.into(),
                lane.into(),
                state.into(),
                seq.map_or(SqlValue::Null, SqlValue::int),
                error.into(),
                SqlValue::int(at),
                LEFT_OUT.into(),
            ],
        )?;
        Ok(Applied::new(Note::Applied))
    }

    /// Count all reports and list up to [`STATUS_ROWS`] lanes and as many outages, oldest first.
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
            let count = conn.query("SELECT COUNT(*) FROM gesta_outages", &[])?;
            status.unavailable =
                count.first().map(|row| Cols::new(row, "outages").u64(0)).transpose()?.unwrap_or(0);
            if status.unavailable > 0 {
                let rows = conn.query(
                    "SELECT stream, lane, since FROM gesta_outages
                     ORDER BY since, stream, lane LIMIT ?1",
                    &[SqlValue::int(STATUS_ROWS as u64)],
                )?;
                for row in &rows {
                    let cols = Cols::new(row, "outage");
                    let stream = StreamId::parse(cols.str(0)?)
                        .ok_or_else(|| HostError::corrupt("outage stream"))?;
                    status.outages.push(Outage {
                        stream,
                        lane: cols.str(1)?.to_string(),
                        since: cols.u64(2)?,
                    });
                }
            }
            Ok(status)
        })
    }
}
