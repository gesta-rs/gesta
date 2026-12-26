use std::{cell::OnceCell, rc::Rc};

use gesta_core::{Compaction, StreamId};
use gesta_host::{
    Archive, ArchiveError, HostError,
    archive::sha256,
    compaction::{KeepError, Keeper, Recall, Removed},
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::{Stage, failure};

const SCHEMA: &str = "CREATE TABLE segments (
    key TEXT PRIMARY KEY NOT NULL, bytes BLOB NOT NULL, digest BLOB NOT NULL
);
CREATE TABLE pages (
    stream TEXT NOT NULL, first INTEGER NOT NULL, bytes BLOB NOT NULL, digest BLOB NOT NULL,
    PRIMARY KEY(stream,first)
);";

/// Segment keys are immutable. A compaction page with the same first position may
/// grow on retry, so it lives in a separate table and replaces its predecessor.
#[derive(Clone, Default)]
pub struct Blobs(Rc<OnceCell<Connection>>);

impl Blobs {
    pub(super) fn open(&self, stage: &Stage, name: &str) -> Result<(), HostError> {
        let conn = stage.store(&format!("archive:{name}"), SCHEMA)?;
        self.0.set(conn).map_err(|_| failure("archive already opened"))
    }

    fn db(&self) -> Result<&Connection, HostError> {
        self.0.get().ok_or_else(|| failure("archive not opened"))
    }

    pub fn pages(&self, stream: &StreamId) -> Result<Vec<Vec<u8>>, HostError> {
        let mut stmt = self
            .db()?
            .prepare("SELECT bytes,digest FROM pages WHERE stream=? ORDER BY first")
            .map_err(failure)?;
        let mut rows = stmt.query([stream.to_string()]).map_err(failure)?;
        let mut pages = Vec::new();
        while let Some(row) = rows.next().map_err(failure)? {
            let bytes: Vec<u8> = row.get(0).map_err(failure)?;
            if row.get::<_, Vec<u8>>(1).map_err(failure)? != sha256(&bytes) {
                return Err(failure(format!("corrupt compaction page for {stream}")));
            }
            pages.push(bytes);
        }
        Ok(pages)
    }

    pub fn keep(&self, stream: &StreamId, first: u64, bytes: &[u8]) -> Result<(), HostError> {
        self.db()?
            .execute(
                "INSERT INTO pages(stream,first,bytes,digest) VALUES (?,?,?,?)
            ON CONFLICT(stream,first) DO UPDATE SET bytes=excluded.bytes,digest=excluded.digest",
                params![stream.to_string(), first, bytes, sha256(bytes).as_slice()],
            )
            .map_err(failure)?;
        Ok(())
    }

    pub fn recall(&self, stream: &StreamId) -> Result<(), HostError> {
        self.db()?
            .execute("DELETE FROM pages WHERE stream=?", [stream.to_string()])
            .map_err(failure)?;
        Ok(())
    }
}

impl<C: Compaction> Keeper<C> for Blobs {
    async fn keep(&self, page: &Removed<'_, C::Of>) -> Result<(), KeepError> {
        let bytes = serde_json::to_vec(page.stored()).map_err(|e| e.to_string())?;
        self.keep(page.stream(), page.first(), &bytes).map_err(|e| KeepError(e.to_string()))
    }

    async fn recall(&self, recall: &Recall<'_>) -> Result<(), KeepError> {
        self.recall(recall.stream).map_err(|e| KeepError(e.to_string()))
    }
}

fn archive_error(e: impl std::fmt::Display) -> ArchiveError {
    ArchiveError(e.to_string())
}

impl Archive for Blobs {
    async fn put(&self, key: &str, bytes: Vec<u8>, digest: [u8; 32]) -> Result<(), ArchiveError> {
        if sha256(&bytes) != digest {
            return Err(archive_error(format!("digest mismatch for {key}")));
        }
        let db = self.db().map_err(archive_error)?;
        let inserted = db
            .execute(
                "INSERT INTO segments(key,bytes,digest) VALUES (?,?,?) ON CONFLICT(key) DO NOTHING",
                params![key, bytes, digest.as_slice()],
            )
            .map_err(archive_error)?;
        if inserted == 0 {
            let same: bool = db
                .query_row(
                    "SELECT bytes=? AND digest=? FROM segments WHERE key=?",
                    params![bytes, digest.as_slice(), key],
                    |r| r.get(0),
                )
                .map_err(archive_error)?;
            if !same {
                return Err(archive_error(format!("conflicting archive bytes for {key}")));
            }
        }
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ArchiveError> {
        let stored = self
            .db()
            .map_err(archive_error)?
            .query_row("SELECT bytes,digest FROM segments WHERE key=?", [key], |row| {
                Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?))
            })
            .optional()
            .map_err(archive_error)?;
        let Some((bytes, digest)) = stored else { return Ok(None) };
        if digest != sha256(&bytes) {
            return Err(archive_error(format!("corrupt segment {key}")));
        }
        Ok(Some(bytes))
    }

    async fn delete(&self, key: &str) -> Result<(), ArchiveError> {
        self.db()
            .map_err(archive_error)?
            .execute("DELETE FROM segments WHERE key=?", [key])
            .map_err(archive_error)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn retries_cannot_replace_a_segment_and_recall_never_matches_a_prefix() {
        let store = Blobs::default();
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        store.0.set(db).unwrap();
        let key = "A/x";
        let stream = StreamId::new("A", "x");
        let other = StreamId::new("A", "x/y");
        for _ in 0..2 {
            store.put(key, vec![1], sha256(&[1])).await.unwrap();
        }
        assert!(store.put(key, vec![2], sha256(&[2])).await.is_err());
        assert!(store.put("new", vec![2], sha256(&[1])).await.is_err());
        for id in [&stream, &other] {
            store.keep(id, 2, &[2]).unwrap();
            store.keep(id, 1, &[0]).unwrap();
            store.keep(id, 1, &[1]).unwrap();
        }
        store.recall(&stream).unwrap();
        assert!(store.pages(&stream).unwrap().is_empty());
        assert_eq!(store.pages(&other).unwrap(), [vec![1], vec![2]]);
        assert_eq!(store.get(key).await.unwrap(), Some(vec![1]));
        store.db().unwrap().execute("UPDATE segments SET bytes=x'00'", []).unwrap();
        assert!(store.get(key).await.is_err());
        store.delete(key).await.unwrap();
        store.delete(key).await.unwrap();
        assert_eq!(store.get(key).await.unwrap(), None);
    }
}
