//! Split views ([`gesta_core::ViewBuilder::split`]): a key's partitions, and its root.
//!
//! A partition is a view key that folds the sources that hash to it. It reports its standing to
//! the root, the key's own object, which keeps one row a partition and the state they combine
//! into. The root holds no event: whatever changes a partition's history reaches the root as the
//! partition's next report.

use std::collections::BTreeMap;

use gesta_core::{Address, ConsumerKit, Json, ObjectKind, directory::partition_of};

use super::{Applied, Cols, Meta, Object};
use crate::follow::{Report, Standing};
use crate::schema::TableGroup;
use crate::watch::Point;
use crate::{HostError, SqlConn, SqlValue, Token};

impl Object {
    /// How many partitions this key has, if it is the root of a split view's key.
    pub fn root_of(&self) -> Option<u32> {
        (self.address.kind == ObjectKind::View)
            .then(|| self.model.split(&self.address.name))
            .flatten()
    }

    /// Which partition this is, of how many.
    pub fn part_of(&self) -> Option<(u32, u32)> {
        if self.address.kind != ObjectKind::Part {
            return None;
        }
        Some((self.address.serves()?.0, self.model.split(&self.address.name)?))
    }

    /// Whether this object may go on as the code has it: a partition of the number recorded at
    /// its first write (recorded now, if this is it), a root that holds reports only, and an
    /// unsplit key that holds none.
    pub(super) fn check_split(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        let changed = |recorded, found| {
            Err(HostError::SplitChanged { object: self.name.clone(), recorded, found })
        };
        if let Some((_, parts)) = self.part_of() {
            let rows = conn.query("SELECT parts FROM gesta_split WHERE id = 1", &[])?;
            return match rows.first().map(|row| Cols::new(row, "split").u32(0)).transpose()? {
                Some(recorded) if recorded != parts => changed(recorded, parts),
                Some(_) => Ok(()),
                None => {
                    let sql = "INSERT INTO gesta_split (id, parts) VALUES (1, ?1)";
                    conn.exec(sql, &[parts.into()])?;
                    Ok(())
                }
            };
        }
        if self.address.kind != ObjectKind::View {
            return Ok(());
        }
        let sql = "SELECT parts FROM gesta_parts LIMIT 1";
        let rows = self.query_in(conn, TableGroup::Parts, sql, &[])?;
        let recorded = rows.first().map(|row| Cols::new(row, "part").u32(0)).transpose()?;
        match (self.root_of(), recorded) {
            (Some(parts), Some(recorded)) if parts != recorded => changed(recorded, parts),
            (Some(_), Some(_)) | (None, None) => Ok(()),
            (None, Some(_)) => self.not_split("holds its partitions' reports"),
            (Some(_), None) => {
                match conn.query("SELECT 1 FROM gesta_checkpoints LIMIT 1", &[])?.is_empty() {
                    true => Ok(()),
                    false => self.not_split("holds events applied before it was split"),
                }
            }
        }
    }

    pub(super) fn not_split<T>(&self, problem: &'static str) -> Result<T, HostError> {
        Err(HostError::NotSplit { object: self.name.clone(), problem })
    }

    /// Partition `report.part` stands where `report` says. One the root holds already is
    /// acknowledged and writes nothing. Any other replaces the partition's row, and the root's
    /// state is combined anew, once no row is of another revision.
    pub fn reported(&self, conn: &dyn SqlConn, report: &Report) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            if self.address.kind != ObjectKind::View {
                let message = "a partition's report";
                return Err(HostError::WrongMessage { object: self.name.clone(), message });
            }
            let Some(parts) = self.root_of() else {
                return self.not_split("is not split, and was sent a partition's report");
            };
            if report.parts != parts || report.part >= parts {
                return Err(HostError::SplitChanged {
                    object: self.name.clone(),
                    recorded: report.parts,
                    found: parts,
                });
            }
            let new = &report.standing;
            // A partition that was never written has nothing to add.
            if !self.exists(conn)? && new.point.version == 0 && new.point.rewrites == 0 {
                return Ok(Applied::new(()));
            }
            self.prepare(conn)?;
            let mut held = self.parts(conn)?;
            if held.get(&report.part).is_some_and(|old| {
                let same = (old.point, old.merging) == (new.point, new.merging);
                same || !new.supersedes(old)
            }) {
                return Ok(Applied::new(()));
            }
            let state = self.encode("a partition's state", &new.state)?;
            self.ensure(conn, TableGroup::Parts)?;
            conn.exec(
                "INSERT INTO gesta_parts (part, parts, rev, version, rewrites, merging, state, at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT (part) DO UPDATE SET rev = excluded.rev, version = excluded.version,
                     rewrites = excluded.rewrites, merging = excluded.merging,
                     state = excluded.state, at = excluded.at",
                &[
                    report.part.into(),
                    parts.into(),
                    new.point.rev.into(),
                    SqlValue::int(new.point.version),
                    SqlValue::int(new.point.rewrites),
                    u32::from(new.merging).into(),
                    state.into(),
                    SqlValue::int(new.at),
                ],
            )?;
            held.insert(report.part, new.clone());
            let rev = self.consumer_kit()?.rev();
            if held.values().all(|part| part.point.rev == rev) {
                let states = held.into_iter().map(|(part, held)| (part, held.state)).collect();
                let state = self.combined(&states)?;
                conn.exec(
                    "UPDATE gesta_meta SET version = version + 1, state = ?1, state_rev = ?2
                     WHERE id = 1",
                    &[self.encode("state", &state)?.into(), rev.into()],
                )?;
            }
            Ok(Applied::new(()))
        })
    }

    /// Each partition's last report, by number: at a root.
    pub(super) fn parts(&self, conn: &dyn SqlConn) -> Result<BTreeMap<u32, Standing>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Parts,
            "SELECT part, rev, version, rewrites, merging, state, at FROM gesta_parts",
            &[],
        )?;
        let held = rows.iter().map(|row| {
            let cols = Cols::new(row, "part");
            let point = Point { rev: cols.u32(1)?, version: cols.u64(2)?, rewrites: cols.u64(3)? };
            let merging = cols.u64(4)? != 0;
            let standing = Standing { point, state: cols.json(5)?, merging, at: cols.u64(6)? };
            Ok((cols.u32(0)?, standing))
        });
        held.collect()
    }

    /// The key's state, from its partitions' `states`: the initial one for a partition that has
    /// not reported.
    pub(super) fn combined(&self, states: &BTreeMap<u32, Json>) -> Result<Json, HostError> {
        let kit = self.consumer_kit()?;
        let key = self.consumer_key();
        let initial = kit.initial(key)?;
        let parts: Vec<Json> = (0..self.root_of().unwrap_or(0))
            .map(|part| states.get(&part).unwrap_or(&initial).clone())
            .collect();
        Ok(kit.combine(key, &parts)?)
    }

    /// A root's state. It is refused with [`HostError::Refolding`] while the root holds a report
    /// of another revision: the platform asks those partitions first ([`Object::parts_to_ask`]).
    pub(super) fn load_root(
        &self,
        conn: &dyn SqlConn,
        kit: &dyn ConsumerKit,
        mut meta: Meta,
    ) -> Result<Meta, HostError> {
        let sql = "SELECT COUNT(*), COALESCE(SUM(rev = ?1), 0) FROM gesta_parts";
        let rows = self.query_in(conn, TableGroup::Parts, sql, &[kit.rev().into()])?;
        if let Some(row) = rows.first() {
            let cols = Cols::new(row, "parts");
            let (of, through) = (cols.u64(0)?, cols.u64(1)?);
            if through < of {
                return Err(HostError::Refolding { through, of });
            }
        }
        if meta.state_rev != kit.rev() {
            let held = self.parts(conn)?;
            let states = held.into_iter().map(|(part, held)| (part, held.state)).collect();
            meta.state = self.combined(&states)?;
            meta.state_rev = kit.rev();
            conn.exec(
                "UPDATE gesta_meta SET state = ?1, state_rev = ?2 WHERE id = 1",
                &[self.encode("state", &meta.state)?.into(), meta.state_rev.into()],
            )?;
        }
        Ok(meta)
    }

    /// The partitions a root asks where they stand ([`crate::follow::Follow`]) before it answers
    /// a read, each with the point the root holds: those `token` names, and those whose report
    /// is of another revision. Empty at any other object.
    pub fn parts_to_ask(
        &self,
        conn: &dyn SqlConn,
        token: Option<&Token>,
    ) -> Result<Vec<(Address, Option<Point>)>, HostError> {
        self.guard(|| {
            let Some(parts) = self.root_of() else { return Ok(Vec::new()) };
            let rev = self.consumer_kit()?.rev();
            let held = self.parts(conn)?;
            let stale = held.iter().filter(|(_, held)| held.point.rev != rev);
            let mut ask: Vec<u32> = stale.map(|(part, _)| *part).collect();
            if let Some(token) = token {
                let marks = token.marks_for(&self.address).into_iter().map(|(source, _)| source);
                let rewrites = token.rewrites_for(&self.address);
                let rewrites = rewrites.into_iter().map(|(source, _)| source);
                ask.extend(marks.chain(rewrites).map(|source| partition_of(&source, parts)));
            }
            ask.sort_unstable();
            ask.dedup();
            let view = self.address.name.as_str();
            let asked = ask.into_iter().map(|part| {
                let point = held.get(&part).map(|held| held.point);
                (Address::part(view, part, &self.address.key), point)
            });
            Ok(asked.collect())
        })
    }

    /// Whether any partition is merging a backfill's history: at a root.
    pub(super) fn parts_merging(&self, conn: &dyn SqlConn) -> Result<bool, HostError> {
        let sql = "SELECT 1 FROM gesta_parts WHERE merging != 0 LIMIT 1";
        Ok(!self.query_in(conn, TableGroup::Parts, sql, &[])?.is_empty())
    }

    /// The rewrites the partitions have folded, together: at a root.
    pub(super) fn parts_rewrites(&self, conn: &dyn SqlConn) -> Result<u64, HostError> {
        let sql = "SELECT COALESCE(SUM(rewrites), 0) FROM gesta_parts";
        let rows = self.query_in(conn, TableGroup::Parts, sql, &[])?;
        rows.first().map_or(Ok(0), |row| Cols::new(row, "parts").u64(0))
    }
}
