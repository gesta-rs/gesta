//! Garbage: archive keys nothing refers to any more, deleted by the `garbage` job. A rewritten
//! segment's old generation and a deleted instance's segments are garbage.
//!
//! A key is queued in `gesta_garbage` by the transaction that stops referring to it, so it is
//! never deleted while a reader may still fetch it, and never forgotten. Collecting takes three
//! steps per key, each safe to repeat:
//!
//! 1. a transaction names the next key due ([`Object::plan_garbage`]);
//! 2. the platform deletes it from the archive, where a key already gone is success;
//! 3. a transaction removes its row once the delete has succeeded ([`Object::collected`]), or
//!    backs it off if the delete failed ([`Object::garbage_failed`]).

use gesta_core::Millis;

use super::{ARCHIVE_RETRY, Applied, Cols, Object};
use crate::schema::TableGroup;
use crate::{HostError, SqlConn, SqlValue};

/// Job: delete queued keys from the archive.
pub(super) const GARBAGE_JOB: &str = "garbage";

impl Object {
    /// Collecting garbage, step 1 of 3, when the garbage job is due: the next key to delete from
    /// the archive, the longest due first. `None` once no key is due: the job then waits for
    /// the earliest key backed off, or goes once none is left.
    pub fn plan_garbage(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<Applied<Option<String>>, HostError> {
        self.guard(|| {
            if !self.exists(conn)? {
                return Ok(Applied::new(None));
            }
            self.prepare(conn)?;
            let job =
                conn.query("SELECT due_at FROM gesta_jobs WHERE name = ?1", &[GARBAGE_JOB.into()])?;
            match job.first() {
                Some(row) if Cols::new(row, "garbage job").u64(0)? <= now => {}
                _ => return Ok(Applied::new(None)),
            }
            let due = self.query_in(
                conn,
                TableGroup::Archive,
                "SELECT key FROM gesta_garbage WHERE at <= ?1 ORDER BY at, key LIMIT 1",
                &[SqlValue::int(now)],
            )?;
            if let Some(row) = due.first() {
                return Ok(Applied::new(Some(Cols::new(row, "garbage").str(0)?.to_string())));
            }
            Ok(Applied { value: None, alarm: self.reschedule_garbage(conn)? })
        })
    }

    /// Collecting garbage, step 3 of 3: `key` is gone from the archive. Remove its row.
    /// Repeating it does nothing.
    pub fn collected(&self, conn: &dyn SqlConn, key: &str) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            self.change_in(
                conn,
                TableGroup::Archive,
                "DELETE FROM gesta_garbage WHERE key = ?1",
                &[key.into()],
            )?;
            Ok(Applied { value: (), alarm: self.reschedule_garbage(conn)? })
        })
    }

    /// Collecting garbage, step 2 failed (the delete may or may not have happened): try `key`
    /// again later.
    pub fn garbage_failed(
        &self,
        conn: &dyn SqlConn,
        key: &str,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            self.change_in(
                conn,
                TableGroup::Archive,
                "UPDATE gesta_garbage SET attempts = attempts + 1, at = ?1 WHERE key = ?2",
                &[SqlValue::int(now.saturating_add(ARCHIVE_RETRY)), key.into()],
            )?;
            Ok(Applied { value: (), alarm: self.reschedule_garbage(conn)? })
        })
    }

    /// Queue `key` as garbage: nothing refers to it from this transaction on.
    pub(super) fn queue_garbage(
        &self,
        conn: &dyn SqlConn,
        key: &str,
        now: Millis,
    ) -> Result<(), HostError> {
        self.ensure(conn, TableGroup::Archive)?;
        conn.exec(
            "INSERT INTO gesta_garbage (key, at) VALUES (?1, ?2) ON CONFLICT (key) DO NOTHING",
            &[key.into(), SqlValue::int(now)],
        )?;
        self.reschedule_garbage(conn)?;
        Ok(())
    }

    /// Point the garbage job at the earliest queued key, or remove it once none is left.
    fn reschedule_garbage(&self, conn: &dyn SqlConn) -> Result<Option<Millis>, HostError> {
        let earliest =
            self.query_in(conn, TableGroup::Archive, "SELECT MIN(at) FROM gesta_garbage", &[])?;
        match earliest.first().map(|row| Cols::new(row, "garbage")) {
            Some(cols) if matches!(cols.get(0)?, SqlValue::Integer(_)) => conn.exec(
                "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
                 ON CONFLICT (name) DO UPDATE SET due_at = excluded.due_at",
                &[GARBAGE_JOB.into(), SqlValue::int(cols.u64(0)?)],
            )?,
            _ => conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[GARBAGE_JOB.into()])?,
        }
        self.next_alarm(conn)
    }
}
