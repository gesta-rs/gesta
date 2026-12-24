//! A view key's part with its followers ([`crate::follow`]), and a relay's part in watches.
//!
//! A key keeps a row for each relay that joined it, so that its next instance knows whom to
//! tell. A relay keeps nothing: the standing it holds is in its memory, and its sockets are the
//! platform's.

use gesta_core::{MAX_RELAYS, Millis, ObjectKind};

use super::watch::{closing_before, state_push};
use super::{Applied, Cols, Object};
use crate::follow::{Follower, HotStatus, PartStatus, Standing};
use crate::schema::TableGroup;
use crate::watch::{
    Cursor, Mode, Pass, Point, Push, REAUTHORIZE, REAUTHORIZE_REASON, SOCKET_VERSION, Socket,
};
use crate::{HostError, SqlConn};

impl Object {
    /// Whom this object tells of its changes, as its tables have it: a view key's relays, a
    /// partition's root.
    pub fn followers(&self, conn: &dyn SqlConn) -> Result<Vec<Follower>, HostError> {
        self.guard(|| match self.address.kind {
            ObjectKind::Part => Ok(vec![Follower::Root]),
            ObjectKind::View => Ok(self.relays(conn)?.into_iter().map(Follower::Relay).collect()),
            _ => Ok(Vec::new()),
        })
    }

    fn relays(&self, conn: &dyn SqlConn) -> Result<Vec<u32>, HostError> {
        let sql = "SELECT relay FROM gesta_relays ORDER BY relay";
        let rows = self.query_in(conn, TableGroup::Relays, sql, &[])?;
        rows.iter().map(|row| Cols::new(row, "relay").u32(0)).collect()
    }

    /// Where this view key or partition stands, for its followers. A stale state refolds, as in a
    /// read.
    pub fn standing(&self, conn: &dyn SqlConn, now: Millis) -> Result<Standing, HostError> {
        self.guard(|| self.stand(conn, now))
    }

    fn stand(&self, conn: &dyn SqlConn, now: Millis) -> Result<Standing, HostError> {
        if !self.address.kind.folds_view() {
            return Err(HostError::NotWatchable(self.name.clone()));
        }
        let snapshot = self.read(conn)?;
        let point = self.point(conn)?.0;
        Ok(Standing { point, state: snapshot.state, merging: snapshot.merging, at: now })
    }

    /// Answer a [`crate::follow::Follow`]: relay `relay` joins this view key, or a root asks.
    /// The standing is left out if the asker holds its point. A key never written keeps the
    /// relay's row and nothing else.
    pub fn follow(
        &self,
        conn: &dyn SqlConn,
        relay: Option<u32>,
        held: Option<Point>,
        now: Millis,
    ) -> Result<Applied<Option<Standing>>, HostError> {
        self.guard(|| {
            let standing = self.stand(conn, now)?;
            if let Some(relay) = relay {
                if self.address.kind != ObjectKind::View || relay >= MAX_RELAYS {
                    return Err(HostError::BadWatch(format!("{} has no relay {relay}", self.name)));
                }
                self.ensure(conn, TableGroup::Relays)?;
                conn.exec(
                    "INSERT INTO gesta_relays (relay) VALUES (?1) ON CONFLICT (relay) DO NOTHING",
                    &[relay.into()],
                )?;
            }
            Ok(Applied::new((held != Some(standing.point)).then_some(standing)))
        })
    }

    /// Relay `relay` holds no socket: tell it no more.
    pub fn unfollow(&self, conn: &dyn SqlConn, relay: u32) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            self.change_in(
                conn,
                TableGroup::Relays,
                "DELETE FROM gesta_relays WHERE relay = ?1",
                &[relay.into()],
            )?;
            Ok(Applied::new(()))
        })
    }

    /// This view key's relays, and the partitions that have reported to it.
    pub fn hot_status(&self, conn: &dyn SqlConn) -> Result<HotStatus, HostError> {
        self.guard(|| {
            if self.address.kind != ObjectKind::View {
                return Err(HostError::NotWatchable(self.name.clone()));
            }
            let part = |(part, held): (u32, Standing)| PartStatus {
                part,
                rev: held.point.rev,
                version: held.point.version,
                rewrites: held.point.rewrites,
                merging: held.merging,
                at: held.at,
            };
            let parts = self.parts(conn)?.into_iter().map(part).collect();
            Ok(HotStatus { relays: self.relays(conn)?, parts })
        })
    }

    /// Open a state watch at this relay, which holds `sockets` already: the new socket's
    /// attachment. The caller holds the key's standing, or has joined for it; `caught_up` is
    /// what the join answered for a token.
    pub fn relay_open(
        &self,
        cursor: Option<Cursor>,
        caught_up: Option<bool>,
        sockets: usize,
        now: Millis,
    ) -> Result<Socket, HostError> {
        self.watch_check(Mode::State, cursor, caught_up.is_some())?;
        if sockets >= self.limits.watch_max_sockets {
            let limit = self.limits.watch_max_sockets;
            return Err(HostError::TooManyWatchers { object: self.name.clone(), limit });
        }
        Ok(Socket {
            v: SOCKET_VERSION,
            mode: Mode::State,
            cursor,
            deadline: now.saturating_add(self.limits.watch_max_age),
            live: false,
            caught_up,
        })
    }

    /// What each of this relay's `sockets` is due now, as [`Object::watch_plan`] says for a
    /// key's. `held` is the key's standing, if the relay has it: a socket ahead of it waits for
    /// the next.
    pub fn relay_plan(&self, held: Option<&Standing>, sockets: &[Socket], now: Millis) -> Pass {
        let close_before = closing_before(sockets, self.limits.watch_max_age, now);
        let point = held.map_or(Point { rev: 0, version: 0, rewrites: 0 }, |held| held.point);
        let mut pass = Pass { point, pushes: Vec::new(), again: false, deadline: None };
        for socket in sockets {
            if socket.deadline <= close_before {
                let reason = REAUTHORIZE_REASON;
                pass.pushes.push(Push::Close { code: REAUTHORIZE, reason });
                continue;
            }
            pass.deadline = Some(pass.deadline.unwrap_or(Millis::MAX).min(socket.deadline));
            pass.pushes.push(match held {
                Some(held)
                    if socket.caught_up.is_some()
                        || !socket.cursor.is_some_and(|at| at.covers(&held.cursor())) =>
                {
                    state_push(socket, held.point, &held.state, held.merging)
                }
                _ => Push::Idle,
            });
        }
        pass
    }
}
