use std::{
    cell::Cell,
    fs::{self, File, OpenOptions},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    rc::Rc,
    sync::Arc,
};

use gesta_core::Model;
use gesta_host::HostError;
use gesta_sqlite::SqliteConn;
use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};

use crate::{Config, Inner, Native, barrier, failure, rotation::Rotation};

#[cfg(feature = "test-hooks")]
thread_local! {
    static OBJECT_OPEN: Cell<Option<fn()>> = const { Cell::new(None) };
}

const FORMAT: u32 = 1;
const HEADER: &str = "CREATE TABLE native_identity (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1), namespace TEXT NOT NULL,
    id TEXT NOT NULL, name TEXT NOT NULL, version INTEGER NOT NULL)";
const WAKE: &str = "CREATE TABLE native_wake (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    due_ms INTEGER CHECK (due_ms >= 0), running INTEGER NOT NULL CHECK (running IN (0,1)));
    INSERT INTO native_wake VALUES (1,NULL,0)";

/// An exclusive local deployment. Keep the lock inode in place, including between runs.
pub struct Stage {
    dir: PathBuf,
    db: Connection,
    namespace: String,
    model: String,
    fresh: Cell<bool>,
    pub(crate) activated: Cell<bool>,
    lock: Arc<File>,
}

fn directory(path: &Path, create: bool) -> Result<(), HostError> {
    if create && !path.try_exists().map_err(failure)? {
        fs::DirBuilder::new().mode(0o700).create(path).map_err(failure)?;
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            sync_dir(parent)?;
        }
    }
    let meta = path.symlink_metadata().map_err(failure)?;
    if !meta.is_dir() || meta.mode() & 0o077 != 0 {
        return Err(failure("native storage requires a private directory (0700)"));
    }
    Ok(())
}

fn sync_dir(path: &Path) -> Result<(), HostError> {
    File::open(path).and_then(|f| f.sync_all()).map_err(failure)
}

fn key(namespace: &str, kind: &str, name: &str) -> String {
    let mut hash = Sha256::new().chain_update(b"gesta-native-v1");
    for part in [namespace, kind, name] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    gesta_host::archive::hex(&hash.finalize())
}

/// A temporary database never contains application data. Only a complete database gets its
/// final name. A crash before the rename leaves the reservation and at most a scratch file.
fn initialize(
    path: &Path,
    init: impl FnOnce(&Connection) -> Result<(), HostError>,
) -> Result<(), HostError> {
    let scratch = path.with_extension("creating");
    for stale in [&scratch, &path.with_extension("creating-journal")] {
        match fs::remove_file(stale) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(failure(e)),
            _ => {}
        }
    }
    let db = gesta_sqlite::open(&scratch, true)?;
    let tx = db.unchecked_transaction().map_err(failure)?;
    init(&tx)?;
    tx.commit().map_err(failure)?;
    db.close().map_err(|(_, e)| failure(e))?;
    File::open(&scratch).and_then(|f| f.sync_all()).map_err(failure)?;
    fs::rename(scratch, path).map_err(failure)?;
    sync_dir(path.parent().ok_or_else(|| failure("missing database directory"))?)
}

impl Stage {
    /// Lock and validate a stage, creating a catalog only in a new or empty directory.
    pub fn lock(dir: &Path, model: &Model) -> Result<Self, HostError> {
        directory(dir, true)?;
        let dir = dir.canonicalize().map_err(failure)?;
        let lock_path = dir.join("stage.lock");
        if !lock_path.try_exists().map_err(failure)?
            && dir.read_dir().map_err(failure)?.next().is_some()
        {
            return Err(failure("expected an empty directory or an existing stage lock"));
        }
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(lock_path)
            .map_err(failure)?;
        let meta = lock.metadata().map_err(failure)?;
        if !meta.is_file() || meta.mode() & 0o077 != 0 || meta.nlink() != 1 {
            return Err(failure("invalid stage lock"));
        }
        lock.try_lock().map_err(|_| {
            failure("cannot lock native stage: another owner or unsupported filesystem")
        })?;
        let path = dir.join("stage.sqlite");
        let revision = model.manifest().wire_rev;
        if !path.try_exists().map_err(failure)? {
            for item in dir.read_dir().map_err(failure)? {
                let entry = item.map_err(failure)?;
                if !matches!(
                    entry.file_name().to_str(),
                    Some("stage.lock" | "stage.creating" | "stage.creating-journal")
                ) {
                    return Err(failure(
                        "will not initialize a nonempty directory without its catalog",
                    ));
                }
            }
            let mut nonce = [0; 16];
            getrandom::fill(&mut nonce).map_err(failure)?;
            let namespace = format!("{:032x}", u128::from_be_bytes(nonce));
            initialize(&path, |db| {
                db.execute_batch("CREATE TABLE native_stage(singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                    format INTEGER NOT NULL, namespace TEXT NOT NULL, model TEXT NOT NULL,
                    wire_rev INTEGER NOT NULL, active INTEGER NOT NULL CHECK(active IN (0,1)));
                    CREATE TABLE native_files(seq INTEGER PRIMARY KEY, kind TEXT NOT NULL,
                    name TEXT NOT NULL, id TEXT NOT NULL UNIQUE, ready INTEGER NOT NULL CHECK(ready IN (0,1)), UNIQUE(kind,name));
                    CREATE INDEX native_inventory ON native_files(kind,seq)").map_err(failure)?;
                db.execute(
                    "INSERT INTO native_stage VALUES(1,?1,?2,?3,?4,0)",
                    params![FORMAT, namespace, model.name(), revision],
                )
                .map_err(failure)?;
                Ok(())
            })?;
        }
        let db = gesta_sqlite::open(&path, false)?;
        let (format, namespace, owner, wire, active) = db
            .query_row(
                "SELECT format,namespace,model,wire_rev,active FROM native_stage WHERE singleton=1",
                [],
                |r| {
                    Ok((
                        r.get::<_, u32>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, u32>(3)?,
                        r.get::<_, bool>(4)?,
                    ))
                },
            )
            .map_err(failure)?;
        if format != FORMAT
            || owner != model.name()
            || wire != revision
            || namespace.len() != 32
            || !namespace.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(failure("native stage format, namespace, model or wire revision mismatch"));
        }
        Ok(Self {
            dir,
            db,
            namespace,
            model: owner,
            fresh: Cell::new(!active),
            activated: Cell::new(false),
            lock: Arc::new(lock),
        })
    }

    /// Private stage directory, resolved before the first SQLite open.
    pub fn dir(&self) -> &Path {
        &self.dir
    }
    /// Stable, random identity for this deployment.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }
    /// Storage for deployment evidence. Not an object or a scheduling index.
    pub fn catalog(&self) -> &Connection {
        &self.db
    }
    /// True until the first activation, including while resuming a failed first start.
    pub fn fresh(&self) -> bool {
        self.fresh.get()
    }

    fn file(&self, kind: &str, name: &str, init: Option<&str>) -> Result<Connection, HostError> {
        let id = key(&self.namespace, kind, name);
        let found = self
            .db
            .query_row(
                "SELECT id,ready FROM native_files WHERE kind=?1 AND name=?2",
                [kind, name],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)),
            )
            .optional()
            .map_err(failure)?;
        let ready = match found {
            Some((stored, ready)) if stored == id => ready,
            Some(_) => return Err(failure("native catalog identity mismatch")),
            None if init.is_none() => return Err(failure("unregistered native database")),
            None => {
                self.db
                    .execute(
                        "INSERT INTO native_files(kind,name,id,ready) VALUES(?1,?2,?3,0)",
                        [kind, name, &id],
                    )
                    .map_err(failure)?;
                if kind == "object" {
                    barrier("reserved");
                }
                false
            }
        };
        let folder = self.dir.join(kind);
        directory(&folder, !ready)?;
        let shard = folder.join(id.get(..2).ok_or_else(|| failure("invalid file id"))?);
        directory(&shard, !ready)?;
        let path = shard.join(format!("{id}.sqlite"));
        if !ready && !path.try_exists().map_err(failure)? {
            let schema = init.ok_or_else(|| failure("incomplete native database"))?;
            initialize(&path, |db| {
                db.execute_batch(HEADER).map_err(failure)?;
                db.execute(
                    "INSERT INTO native_identity VALUES(1,?1,?2,?3,?4)",
                    params![self.namespace, id, name, FORMAT],
                )
                .map_err(failure)?;
                db.execute_batch(schema).map_err(failure)
            })?;
            if kind == "object" {
                barrier("created");
            }
        }
        let db = gesta_sqlite::open(&path, false)?;
        db.query_row("SELECT 1 FROM native_identity WHERE singleton=1 AND namespace=?1 AND id=?2 AND name=?3 AND version=?4",params![self.namespace,id,name,FORMAT],|_|Ok(())).map_err(|_|failure("invalid native database identity"))?;
        if !ready {
            self.db
                .execute("UPDATE native_files SET ready=1 WHERE id=?1", [id])
                .map_err(failure)?;
            if kind == "object" {
                barrier("published");
            }
        }
        Ok(db)
    }

    /// Open a registered service database. Apply `schema` only on first provisioning.
    pub fn store(&self, name: &str, schema: &str) -> Result<Connection, HostError> {
        self.service(name, Some(schema))
    }
    /// Open only an existing service database, including its namespace check.
    pub fn existing_store(&self, name: &str) -> Result<Connection, HostError> {
        self.service(name, None)
    }
    fn service(&self, name: &str, schema: Option<&str>) -> Result<Connection, HostError> {
        let mut db = self.file("store", name, schema)?;
        let lease = self.lock.clone();
        db.update_hook(Some(move |_: rusqlite::hooks::Action, _: &str, _: &str, _: i64| {
            let _ = &lease;
        }))
        .map_err(failure)?;
        Ok(db)
    }
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn on_object_open(hook: Option<fn()>) {
        OBJECT_OPEN.set(hook);
    }
    pub(crate) fn object_db(&self, name: &str) -> Result<SqliteConn, HostError> {
        let db = self.file("object", name, Some(WAKE))?;
        #[cfg(feature = "test-hooks")]
        if let Some(opened) = OBJECT_OPEN.get() {
            opened();
        }
        Ok(SqliteConn::from(db))
    }
    pub(crate) fn allocated(&self, name: &str) -> Result<bool, HostError> {
        self.db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM native_files WHERE kind='object' AND name=?1)",
                [name],
                |r| r.get(0),
            )
            .map_err(failure)
    }
    /// Recover all registrations without dispatching. Activate and supervise [`Native::start`]
    /// before accepting traffic.
    pub fn open(self, config: Config) -> Result<Native, HostError> {
        self.open_inner(config, Default::default())
    }

    /// Use the supplied meter and the current tracing dispatch for this stage.
    /// The caller owns the subscriber, SDK, sampling policy and shutdown. Callbacks must
    /// be nonblocking, must not panic and must not call back into the host.
    #[cfg(feature = "telemetry")]
    pub fn open_with_meter(
        self,
        config: Config,
        meter: opentelemetry::metrics::Meter,
    ) -> Result<Native, HostError> {
        self.open_inner(config, crate::observe::Adapter::new(meter))
    }

    fn open_inner(
        self,
        mut config: Config,
        telemetry: crate::observe::Adapter,
    ) -> Result<Native, HostError> {
        if self.model != config.model.name() {
            return Err(failure("model changed after stage lock"));
        }
        config.limits.watch_max_age = config.watch_age;
        let rotation = Rotation::open(&self, &config.model, config.vault.as_deref())?;
        let host = Native(Rc::new(Inner {
            telemetry,
            model: config.model,
            tokens: config.tokens,
            vault: config.vault,
            limits: config.limits,
            read_wait: config.read_wait,
            handlers: config.handlers,
            resources: config.resources,
            rotation,
            namespace: self.namespace.clone(),
            stage: self,
            changed: Default::default(),
            watches: Default::default(),
            slots: Default::default(),
            schedule: Default::default(),
            fatal: Cell::new(false),
            started: Cell::new(false),
        }));
        host.recover()?;
        Ok(host)
    }
}

/// Catalog watermark followed by (sequence, opaque id, empty) entries.
pub type InventoryPage = (u64, Vec<(u64, String, bool)>);

impl Native {
    /// Record target evidence and activate together, or leave the pending plan untouched.
    pub fn activate_with(
        &self,
        extra: impl FnOnce(&Connection) -> Result<(), HostError>,
    ) -> Result<(), HostError> {
        let tx = self.catalog().unchecked_transaction().map_err(failure)?;
        extra(&tx)?;
        tx.execute("UPDATE native_stage SET active=1 WHERE singleton=1", []).map_err(failure)?;
        tx.commit().map_err(failure)?;
        self.stage.fresh.set(false);
        self.stage.activated.set(true);
        barrier("activated");
        Ok(())
    }
    /// Activate a directly embedded stage with no additional target evidence.
    pub fn activate(&self) -> Result<(), HostError> {
        self.activate_with(|_| Ok(()))
    }
    /// Native deployment metadata. Never expose this connection to requests.
    pub fn catalog(&self) -> &Connection {
        self.stage.catalog()
    }
    /// Derive an address's stable id without allocating a file.
    pub fn object_id(&self, name: &str) -> String {
        key(&self.namespace, "object", name)
    }
    /// The registered object behind an opaque id, including undeclared types.
    pub fn name_for_id(&self, id: &str) -> Result<Option<String>, HostError> {
        self.catalog()
            .query_row("SELECT name FROM native_files WHERE kind='object' AND id=?1", [id], |r| {
                r.get(0)
            })
            .optional()
            .map_err(failure)
    }
    /// All allocated ids and canonical names in allocation order.
    pub fn names(&self) -> Result<Vec<(String, String)>, HostError> {
        self.catalog()
            .prepare("SELECT id,name FROM native_files WHERE kind='object' ORDER BY seq")
            .map_err(failure)?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(failure)?
            .collect::<Result<_, _>>()
            .map_err(failure)
    }
    /// Continue a listing at the watermark returned by its first page. Inspection is by
    /// storage identity, even when this build cannot instantiate the logical type.
    pub fn inventory_page(
        &self,
        after: u64,
        through: Option<u64>,
    ) -> Result<InventoryPage, HostError> {
        let high = match through {
            Some(n) => n,
            None => self
                .catalog()
                .query_row(
                    "SELECT coalesce(max(seq),0) FROM native_files WHERE kind='object'",
                    [],
                    |r| r.get(0),
                )
                .map_err(failure)?,
        };
        let mut statement=self.catalog().prepare("SELECT seq,id,name FROM native_files WHERE kind='object' AND seq>?1 AND seq<=?2 ORDER BY seq LIMIT 100").map_err(failure)?;
        let mut rows = statement.query([after, high]).map_err(failure)?;
        let mut page = Vec::new();
        while let Some(row) = rows.next().map_err(failure)? {
            let name: String = row.get(2).map_err(failure)?;
            let db = self.stage.object_db(&name)?;
            let empty:bool=db.connection().query_row("SELECT NOT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name LIKE 'gesta_%')",[],|r|r.get(0)).map_err(failure)?;
            page.push((row.get(0).map_err(failure)?, row.get(1).map_err(failure)?, empty));
        }
        Ok((high, page))
    }
}
