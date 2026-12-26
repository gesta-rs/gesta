use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::time::Duration;

use gesta_host::SqlError;
use rusqlite::{Connection, OpenFlags, limits::Limit};

use crate::err;

fn private_file(path: &Path) -> Result<bool, SqlError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && meta.mode() & 0o7777 == 0o600 && meta.nlink() == 1 => {
            Ok(true)
        }
        Ok(_) => Err(SqlError(format!("not a private SQLite file: {}", path.display()))),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(SqlError(format!("{}: {e}", path.display()))),
    }
}

/// Open a persistent database inside a trusted, locked stage directory. `create` permits
/// a missing file only during allocation. The caller verifies the database identity.
pub fn open(path: &Path, create: bool) -> Result<Connection, SqlError> {
    if path.file_name().is_none()
        || path == Path::new(":memory:")
        || path.as_os_str().as_encoded_bytes().starts_with(b"file:")
    {
        return Err(SqlError("expected a database file path".into()));
    }
    let exists = private_file(path)?;
    if !exists && !create {
        return Err(SqlError(format!("missing SQLite file: {}", path.display())));
    }

    // SQLite may open these itself during recovery. Never remove or truncate a hot journal.
    let mut sidecar = std::ffi::OsString::with_capacity(path.as_os_str().len() + "-journal".len());
    for suffix in ["-journal", "-wal", "-shm"] {
        sidecar.clear();
        sidecar.push(path);
        sidecar.push(suffix);
        if private_file(Path::new(&sidecar))? && !exists {
            return Err(SqlError(format!(
                "orphan SQLite sidecar: {}",
                Path::new(&sidecar).display()
            )));
        }
    }
    if !exists {
        // NOFOLLOW protects SQLite's open, but not our earlier file creation.
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty())
            && fs::symlink_metadata(parent).map_err(|e| SqlError(e.to_string()))?.is_symlink()
        {
            return Err(SqlError(format!("symlinked SQLite directory: {}", parent.display())));
        }
        // SQLite's CREATE mode uses the process umask. Reserve privately instead and never
        // let SQLite silently replace a missing registered file.
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| SqlError(format!("{}: {e}", path.display())))?;
    }
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_NO_MUTEX
        | OpenFlags::SQLITE_OPEN_NOFOLLOW;
    let conn = Connection::open_with_flags(path, flags).map_err(err)?;
    if conn.is_readonly("main").map_err(err)? {
        return Err(SqlError(format!("read-only SQLite file: {}", path.display())));
    }
    conn.busy_timeout(Duration::from_millis(50)).map_err(err)?;
    conn.set_limit(Limit::SQLITE_LIMIT_ATTACHED, 0).map_err(err)?;
    let mode: String =
        conn.query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0)).map_err(err)?;
    if mode != "delete" {
        return Err(SqlError(format!("SQLite refused rollback journaling: {mode}")));
    }
    conn.execute_batch("PRAGMA synchronous=FULL").map_err(err)?;
    Ok(conn)
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::{PermissionsExt, symlink};

    use gesta_host::{SqlConn, SqlValue};

    use super::*;
    use crate::SqliteConn;

    #[test]
    fn reopen_never_recreates_a_missing_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("object.sqlite");
        let db = SqliteConn::open(&path, true).unwrap();
        assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
        db.query("CREATE TABLE state(data BLOB)", &[]).unwrap();
        db.begin().unwrap();
        let data = SqlValue::Blob(vec![0, 255]);
        db.query("INSERT INTO state VALUES (?)", std::slice::from_ref(&data)).unwrap();
        db.commit().unwrap();
        db.begin().unwrap();
        db.query("DELETE FROM state", &[]).unwrap();
        db.rollback().unwrap();
        assert_eq!(db.total_changes(), 2);
        drop(db);

        let db = SqliteConn::open(&path, false).unwrap();
        assert_eq!(db.query("SELECT data FROM state", &[]).unwrap(), vec![vec![data]]);
        assert_eq!(
            db.query("PRAGMA journal_mode", &[]).unwrap(),
            vec![vec![SqlValue::Text("delete".into())]]
        );
        assert_eq!(db.query("PRAGMA synchronous", &[]).unwrap(), vec![vec![SqlValue::Integer(2)]]);
        assert!(db.query("ATTACH ':memory:' AS second", &[]).is_err());
        drop(db);
        fs::remove_file(&path).unwrap();
        assert!(open(&path, false).is_err());
        assert!(!path.exists());
    }

    #[test]
    fn refuses_links_and_public_files_before_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let path = root.join("object.sqlite");
        let other = root.join("other.sqlite");
        drop(open(&other, true).unwrap());
        let alias = root.join("alias");
        symlink(&root, &alias).unwrap();
        assert!(open(&alias.join("object.sqlite"), true).is_err());
        assert!(!path.exists());
        symlink(&other, &path).unwrap();
        assert!(open(&path, true).is_err());
        fs::remove_file(&path).unwrap();
        fs::hard_link(&other, &path).unwrap();
        assert!(open(&path, false).is_err());
        fs::remove_file(&path).unwrap();
        let journal = root.join("object.sqlite-journal");
        symlink(&other, &journal).unwrap();
        assert!(open(&path, true).is_err());
        assert!(!path.exists());
        assert!(journal.is_symlink());
        fs::set_permissions(&other, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(open(&other, true).is_err());
    }
}
