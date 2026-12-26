use gesta_host::{Row, SqlConn, SqlError, SqlValue};

/// One object's database: an in-memory SQLite connection.
pub struct SqliteConn(gesta_sqlite::SqliteConn);

/// Open an in-memory SQLite connection, configuring SQLite first.
///
/// SQLite counts every allocation under one process-wide mutex (`SQLITE_CONFIG_MEMSTATUS`, on by
/// default). Nothing here reads the counts, and the lock serialises every thread that runs SQL:
/// explorer searches running in parallel spent most of their time waiting on it. It is turned off
/// once, before the first connection opens; SQLite refuses the setting after it has initialised.
pub(crate) fn open_in_memory() -> rusqlite::Result<rusqlite::Connection> {
    static CONFIGURE: std::sync::Once = std::sync::Once::new();
    CONFIGURE.call_once(|| {
        // SAFETY: `SQLITE_CONFIG_MEMSTATUS` takes one int. Every connection in this crate opens
        // after this call; if something else in the process already initialised SQLite, the call
        // returns SQLITE_MISUSE and changes nothing.
        unsafe {
            rusqlite::ffi::sqlite3_config(rusqlite::ffi::SQLITE_CONFIG_MEMSTATUS, 0);
        }
    });
    rusqlite::Connection::open_in_memory()
}

impl SqliteConn {
    pub fn open_in_memory() -> Result<Self, SqlError> {
        let conn = open_in_memory().map_err(|error| SqlError(error.to_string()))?;
        Ok(Self(conn.into()))
    }

    pub(crate) fn begin(&self) -> Result<(), SqlError> {
        self.0.begin()
    }

    pub(crate) fn commit(&self) -> Result<(), SqlError> {
        self.0.commit()
    }

    pub(crate) fn rollback(&self) -> Result<(), SqlError> {
        self.0.rollback()
    }

    pub(crate) fn total_changes(&self) -> u64 {
        self.0.total_changes()
    }
}

impl SqlConn for SqliteConn {
    fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<Row>, SqlError> {
        self.0.query(sql, params)
    }

    fn database_size(&self) -> Result<u64, SqlError> {
        self.0.database_size()
    }
}
