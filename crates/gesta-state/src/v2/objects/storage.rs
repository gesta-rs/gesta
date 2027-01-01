use super::{Error, Objects, Result, digest, hex, limit};
use crate::sql::{Sql, SqlError, Value};

// Keep rows below Durable Object SQLite's 2 MiB row limit, including keys and headers.
const CHUNK: usize = 1024 * 1024;

pub(super) fn schema(sql: &impl Sql) -> Result<(), SqlError> {
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_object_paths(
        stage TEXT NOT NULL,kind TEXT NOT NULL,page TEXT NOT NULL,minimum TEXT NOT NULL,
        child TEXT,entry BLOB,PRIMARY KEY(stage,kind,page,minimum))",
        &[],
    )?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_reverse_branches ON v2_object_paths(stage,kind,child) WHERE child IS NOT NULL",
        &[],
    )?;
    sql.exec(
        "CREATE INDEX IF NOT EXISTS v2_reverse_versions ON v2_object_paths(stage,kind,json_extract(CAST(entry AS TEXT),'$.value.version')) WHERE kind='resources' AND child IS NULL",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_objects (
            stage TEXT NOT NULL, id TEXT NOT NULL, kind TEXT NOT NULL,
            size INTEGER NOT NULL, depth INTEGER NOT NULL,
            first_key TEXT NOT NULL, last_key TEXT NOT NULL,
            PRIMARY KEY(stage,id,kind)
        )",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_object_chunks (
            stage TEXT NOT NULL, id TEXT NOT NULL, kind TEXT NOT NULL,
            part INTEGER NOT NULL, data BLOB NOT NULL,
            PRIMARY KEY(stage,id,kind,part)
        )",
        &[],
    )?;
    Ok(())
}

// Derived only from admitted children. Parent writes need no recursive scans.
#[derive(Default)]
pub(super) struct Summary {
    pub depth: u64,
    pub first: String,
    pub last: String,
}

pub(super) struct Admission {
    pub length: usize,
    pub summary: Summary,
}

fn corrupt() -> Error {
    Error::Sql(SqlError("invalid immutable object".into()))
}

impl<S: Sql> Objects<'_, S> {
    fn key(&self, kind: &str, id: &str) -> [Value; 3] {
        [Value::text(self.stage), Value::text(id), Value::text(kind)]
    }

    pub(super) fn lookup(&self, kind: &str, id: &str) -> Result<Option<Admission>> {
        let Some(row) = self
            .sql
            .query(
                "SELECT size,depth,first_key,last_key FROM v2_objects
             WHERE stage=?1 AND id=?2 AND kind=?3",
                &self.key(kind, id),
            )?
            .pop()
        else {
            return Ok(None);
        };
        let [size, depth, Value::Text(first), Value::Text(last)] =
            <[Value; 4]>::try_from(row).map_err(|_| corrupt())?
        else {
            return Err(corrupt());
        };
        let max = limit(kind)?;
        let length = size
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| (1..=max).contains(n))
            .ok_or_else(corrupt)?;
        let depth = depth.as_u64().ok_or_else(corrupt)?;
        Ok(Some(Admission { length, summary: Summary { depth, first, last } }))
    }

    pub(super) fn required(&self, kind: &str, id: &str) -> Result<Admission> {
        hex(id, 64)?;
        limit(kind)?;
        self.lookup(kind, id)?.ok_or(Error::Missing)
    }

    // An inventory lists untyped ids. The verifier must still match each one to the
    // candidate's typed edges. Evidence and operation-only pages cannot satisfy it.
    pub(super) fn candidate_page(&self, id: &str) -> Result<()> {
        if self
            .sql
            .query(
                "SELECT 1 FROM v2_objects WHERE stage=?1 AND id=?2
             AND kind IN ('resources','ownership','availability','owner_delta') LIMIT 1",
                &[Value::text(self.stage), Value::text(id)],
            )?
            .is_empty()
        {
            return Err(Error::Missing);
        }
        Ok(())
    }

    pub(super) fn insert(
        &self,
        kind: &str,
        id: &str,
        bytes: Vec<u8>,
        summary: Summary,
    ) -> Result<()> {
        let length = bytes.len();
        let [stage, id, kind] = self.key(kind, id);
        let mut args = [stage, id, kind, Value::Null, Value::Null];
        let mut write = |part: usize, data: Vec<u8>| {
            let [_, _, _, index, blob] = &mut args;
            *index = Value::int(part as u64);
            *blob = Value::Blob(data);
            self.sql.exec(
                "INSERT INTO v2_object_chunks(stage,id,kind,part,data) VALUES(?1,?2,?3,?4,?5)",
                &args,
            )
        };
        if length <= CHUNK {
            write(0, bytes)?;
        } else {
            for (part, data) in bytes.chunks(CHUNK).enumerate() {
                write(part, data.to_vec())?;
            }
        }
        let [stage, id, kind, _, _] = args;
        self.sql.exec(
            "INSERT INTO v2_objects(stage,id,kind,size,depth,first_key,last_key)
             VALUES(?1,?2,?3,?4,?5,?6,?7)",
            &[
                stage,
                id,
                kind,
                Value::int(length as u64),
                Value::int(summary.depth),
                Value::Text(summary.first),
                Value::Text(summary.last),
            ],
        )?;
        Ok(())
    }

    pub(super) fn read(&self, kind: &str, id: &str, length: usize) -> Result<Vec<u8>> {
        let rows = self.sql.query(
            "SELECT part,data FROM v2_object_chunks WHERE stage=?1 AND id=?2 AND kind=?3
             ORDER BY part LIMIT 5",
            &self.key(kind, id),
        )?;
        if rows.len() != length.div_ceil(CHUNK) {
            return Err(corrupt());
        }
        let mut bytes = Vec::new();
        for (index, row) in rows.into_iter().enumerate() {
            let [part, Value::Blob(data)] = <[Value; 2]>::try_from(row).map_err(|_| corrupt())?
            else {
                return Err(corrupt());
            };
            if part.as_u64() != Some(index as u64) || data.len() != CHUNK.min(length - bytes.len())
            {
                return Err(corrupt());
            }
            if index == 0 {
                bytes = data;
                bytes.reserve_exact(length - bytes.len());
            } else {
                bytes.extend_from_slice(&data);
            }
        }
        if digest(&bytes) != id {
            return Err(corrupt());
        }
        Ok(bytes)
    }
}
