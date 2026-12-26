//! Vault root rotation. Each function taking a [`SqlConn`] runs in one platform transaction.
//! The coordinator and each shard have separate databases. Only [`visit`] and [`probe`] run
//! against a holder's database. None of them load a domain model or initialise a snapshot.
//!
//! A first insertion without a registration rolls back. Register the opaque platform id on its
//! shard, then retry through [`crate::Object::with_registration`]. A rotation first advances all
//! shards, then visits the holders. A visit fences even an unused registration: the old insert
//! either committed before the visit or must ask the shard again.

use gesta_core::ObjectKind;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::object::Cols;
use crate::schema::{GROUPED_SINCE, KEY_FLOOR};
use crate::vault::{Roots, Unlocked, Wrapped};
use crate::{HostError, SCHEMA_VERSION, SqlConn, SqlValue};

/// Storage partitions in a model's holder index. Changing this would strand registrations.
pub const SHARDS: u8 = 64;
const PAGE_SIZE: usize = 32;
const MAX_EPOCH: u64 = (1 << 53) - 1;

/// The first six bits of SHA-256 of the platform's opaque, lowercase hex id.
pub fn shard(id: &str) -> u8 {
    let [high, ..]: [u8; 32] = Sha256::digest(id.as_bytes()).into();
    high >> 2
}

fn hex(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn unavailable() -> HostError {
    HostError::VaultUnavailable("the vault root does not match the holder index".into())
}

// Holder transactions -------------------------------------------------------------------------

/// An internal reply from [`register`]. Only the platform, never the client, supplies one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Registration {
    id: String,
    root: String,
    epoch: u64,
}

impl Registration {
    pub(crate) fn check(&self, id: &str, root: &str) -> Result<(), HostError> {
        if self.id != id || self.root != root {
            return Err(HostError::RegistrationRequired);
        }
        Ok(())
    }

    fn check_floor(&self, epoch: u64, root: &str) -> Result<(), HostError> {
        if self.epoch < epoch || (self.epoch == epoch && self.root != root) {
            return Err(HostError::RegistrationRequired);
        }
        Ok(())
    }

    pub(crate) fn admit(
        &self,
        conn: &dyn SqlConn,
        model: &str,
        root: &str,
    ) -> Result<(), HostError> {
        if self.root != root {
            return Err(HostError::RegistrationRequired);
        }
        if let Some((epoch, root)) = floor(conn, model)? {
            self.check_floor(epoch, &root)?;
        }
        Ok(())
    }
}

fn floor(conn: &dyn SqlConn, model: &str) -> Result<Option<(u64, String)>, HostError> {
    let rows = conn.query("SELECT model, epoch, root FROM gesta_key_floor WHERE id = 1", &[])?;
    let Some(row) = rows.first() else { return Ok(None) };
    let cols = Cols::new(row, "key floor");
    if cols.str(0)? != model {
        return Err(HostError::RotationConflict);
    }
    Ok(Some((cols.u64(1)?, cols.str(2)?.to_owned())))
}

fn subject(model: &str, kind: ObjectKind, name: &str, key: &str) -> Result<String, HostError> {
    match kind {
        ObjectKind::Key if name == "s" => Ok(format!("s:{key}")),
        ObjectKind::Aggregate => Ok(format!("o:{model}.{}:{name}/{key}", kind.tag())),
        _ => Err(HostError::corrupt("unexpected key holder")),
    }
}

/// Read identity directly, not through `Object::stored`: an old aggregate type may have left
/// the model. Refuse an orphaned wrap, an unknown schema or a row under the wrong subject.
fn live_key(conn: &dyn SqlConn, model: &str) -> Result<Option<(String, Wrapped)>, HostError> {
    let tables = conn.query(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('gesta_meta', 'gesta_keys')",
        &[],
    )?;
    if tables.is_empty() {
        return Ok(None);
    }
    let keys =
        tables.iter().any(|row| row.first().and_then(SqlValue::as_str) == Some("gesta_keys"));
    let meta =
        conn.query("SELECT schema, model, kind, name, key FROM gesta_meta WHERE id = 1", &[])?;
    let meta = meta.first().ok_or_else(|| HostError::corrupt("missing holder identity"))?;
    let identity = Cols::new(meta, "holder");
    let schema = u32::try_from(identity.u64(0)?).unwrap_or(u32::MAX);
    if schema > SCHEMA_VERSION {
        return Err(HostError::SchemaTooNew { found: schema, supported: SCHEMA_VERSION });
    }
    if identity.str(1)? != model {
        return Err(HostError::RotationConflict);
    }
    let kind = ObjectKind::from_tag(identity.str(2)?)
        .ok_or_else(|| HostError::corrupt("unknown holder kind"))?;
    if !keys {
        // A namespace inventory also visits views, policies and other non-holders.
        // Only key objects and pre-grouping aggregates require this table at first touch.
        let required =
            kind == ObjectKind::Key || (kind == ObjectKind::Aggregate && schema < GROUPED_SINCE);
        return if schema < 6 || !required {
            Ok(None)
        } else {
            Err(HostError::corrupt("missing holder keys"))
        };
    }
    let rows =
        conn.query("SELECT subject, root, wrapped, forgotten_at FROM gesta_keys LIMIT 2", &[])?;
    let Some(row) = rows.first() else { return Ok(None) };
    let key = Cols::new(row, "holder key");
    let to = subject(model, kind, identity.str(3)?, identity.str(4)?)?;
    if rows.len() != 1 || key.str(0)? != to {
        return Err(HostError::corrupt("wrong holder subject"));
    }
    if !key.get(3)?.is_null() {
        if !key.get(1)?.is_null() || !key.get(2)?.is_null() {
            return Err(HostError::corrupt("forgotten holder has a wrap"));
        }
        return Ok(None);
    }
    let wrapped = Wrapped { root: key.str(1)?.to_owned(), wrapped: key.str(2)?.to_owned() };
    Ok(Some((to, wrapped)))
}

/// Whether the stored identity holds a live key. A missing id creates no storage.
pub fn probe(conn: &dyn SqlConn, model: &str) -> Result<bool, HostError> {
    Ok(live_key(conn, model)?.is_some())
}

/// Advance the holder's epoch floor and authenticate its wrap. Only the root id and wrap may
/// change. A retried visit authenticates the new wrap without consuming entropy.
pub fn visit(
    conn: &dyn SqlConn,
    model: &str,
    vault: &Unlocked,
    epoch: u64,
    target: &str,
) -> Result<(), HostError> {
    if !(1..=MAX_EPOCH).contains(&epoch) {
        return Err(HostError::RotationConflict);
    }
    conn.exec(KEY_FLOOR, &[])?;
    let previous = floor(conn, model)?;
    if let Some((old, root)) = &previous {
        if *old > epoch {
            return Ok(());
        }
        if *old == epoch && root != target {
            return Err(HostError::RotationConflict);
        }
    }
    let roots = vault.roots();
    if roots.active_id() != target {
        return Err(unavailable());
    }
    let live = live_key(conn, model)?;
    if previous.is_none_or(|(old, _)| old < epoch) {
        conn.exec(
            "INSERT INTO gesta_key_floor (id, model, epoch, root) VALUES (1, ?1, ?2, ?3)
             ON CONFLICT (id) DO UPDATE SET epoch = excluded.epoch, root = excluded.root",
            &[model.into(), SqlValue::int(epoch), target.into()],
        )?;
    }
    if let Some((to, wrapped)) = live {
        let key = roots.unwrap(&wrapped, model, &to)?;
        if wrapped.root != target {
            let new = roots.wrap(&key, model, &to, vault.entropy())?;
            conn.exec(
                "UPDATE gesta_keys SET root = ?1, wrapped = ?2 WHERE subject = ?3",
                &[new.root.into(), new.wrapped.into(), to.into()],
            )?;
        }
    }
    Ok(())
}

// Shard transactions --------------------------------------------------------------------------

/// Every shard starts at the *same* origin, supplied by [`init`], even when a new writer is
/// the first to touch that shard. A later transition cannot initialise a missing shard.
fn shard_state(
    conn: &dyn SqlConn,
    part: u8,
    origin: Option<&str>,
) -> Result<(u64, String), HostError> {
    if part >= SHARDS {
        return Err(HostError::RotationConflict);
    }
    if let Some(root) = origin {
        if !hex(root, 16) {
            return Err(HostError::RotationConflict);
        }
        conn.exec(
            "CREATE TABLE IF NOT EXISTS gesta_shard (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                part INTEGER NOT NULL,
                epoch INTEGER NOT NULL,
                root TEXT NOT NULL
            )",
            &[],
        )?;
        conn.exec("CREATE TABLE IF NOT EXISTS gesta_holders (id TEXT PRIMARY KEY)", &[])?;
        conn.exec(
            "INSERT INTO gesta_shard (id, part, epoch, root) VALUES (1, ?1, 0, ?2)
             ON CONFLICT (id) DO NOTHING",
            &[u32::from(part).into(), root.into()],
        )?;
    }
    let rows = conn.query("SELECT part, epoch, root FROM gesta_shard WHERE id = 1", &[])?;
    let row = rows.first().ok_or_else(|| HostError::corrupt("missing vault shard"))?;
    let state = Cols::new(row, "vault shard");
    if state.u64(0)? != u64::from(part) {
        return Err(HostError::RotationConflict);
    }
    Ok((state.u64(1)?, state.str(2)?.to_owned()))
}

enum IndexRequest<'a> {
    Register(&'a str),
    Import(u64),
}

fn index(
    conn: &dyn SqlConn,
    origin: &str,
    id: &str,
    request: IndexRequest<'_>,
) -> Result<u64, HostError> {
    if !hex(id, 64) {
        return Err(HostError::RotationConflict);
    }
    let (epoch, root) = shard_state(conn, shard(id), Some(origin))?;
    match request {
        IndexRequest::Register(active) if root != active => return Err(unavailable()),
        IndexRequest::Import(expected) if epoch != expected => {
            return Err(HostError::RotationConflict);
        }
        _ => {}
    }
    conn.exec(
        "INSERT INTO gesta_holders (id) VALUES (?1) ON CONFLICT (id) DO NOTHING",
        &[id.into()],
    )?;
    Ok(epoch)
}

/// On [`shard`] of `id`, register before issuing a first-write permission. A mismatched
/// active root is a retryable refusal. A lost reply can be requested again.
pub fn register(
    conn: &dyn SqlConn,
    origin: &str,
    id: &str,
    root: &str,
) -> Result<Registration, HostError> {
    let epoch = index(conn, origin, id, IndexRequest::Register(root))?;
    Ok(Registration { id: id.into(), root: root.into(), epoch })
}

/// Add a probed legacy holder without issuing a permission. Call only after the coordinator
/// has committed [`invalidate_inventory`]. Its epoch prevents a delayed import from landing
/// behind a newer pass's cursor.
pub fn import_id(conn: &dyn SqlConn, origin: &str, id: &str, epoch: u64) -> Result<(), HostError> {
    index(conn, origin, id, IndexRequest::Import(epoch)).map(|_| ())
}

/// Advance one shard by compare-and-set. Repeating the same transition is harmless.
pub fn advance(conn: &dyn SqlConn, step: &Step) -> Result<(), HostError> {
    let Step::Advance { shard, epoch, source, target } = step else {
        return Err(HostError::RotationConflict);
    };
    if !(1..=MAX_EPOCH).contains(epoch) || !hex(target, 16) {
        return Err(HostError::RotationConflict);
    }
    let origin = (*epoch == 1).then_some(source.as_str());
    let (current, root) = shard_state(conn, *shard, origin)?;
    if current == *epoch && root == *target {
        return Ok(());
    }
    if current != epoch - 1 || root != *source {
        return Err(HostError::RotationConflict);
    }
    conn.exec(
        "UPDATE gesta_shard SET epoch = ?1, root = ?2 WHERE id = 1",
        &[SqlValue::int(*epoch), target.as_str().into()],
    )?;
    Ok(())
}

fn check_page(part: u8, after: &str, ids: &[String]) -> Result<(), HostError> {
    if ids.len() > PAGE_SIZE || (!after.is_empty() && (!hex(after, 64) || shard(after) != part)) {
        return Err(HostError::corrupt("invalid holder cursor"));
    }
    let mut last = after;
    for id in ids {
        if !hex(id, 64) || shard(id) != part || id.as_str() <= last {
            return Err(HostError::corrupt("invalid holder page"));
        }
        last = id;
    }
    Ok(())
}

/// Fetch the next page from the fenced shard. Only an empty page proves exhaustion.
pub fn page(conn: &dyn SqlConn, step: &Step) -> Result<Vec<String>, HostError> {
    let Step::Page { shard, epoch, target, after } = step else {
        return Err(HostError::RotationConflict);
    };
    let (current, root) = shard_state(conn, *shard, None)?;
    if current != *epoch || root != *target {
        return Err(HostError::RotationConflict);
    }
    let rows = conn.query(
        "SELECT id FROM gesta_holders WHERE id > ?1 ORDER BY id LIMIT ?2",
        &[after.as_str().into(), SqlValue::int(PAGE_SIZE as u64)],
    )?;
    let mut ids = Vec::with_capacity(rows.len());
    for mut row in rows {
        let Some(SqlValue::Text(id)) = row.pop() else {
            return Err(HostError::corrupt("invalid holder id"));
        };
        ids.push(id);
    }
    check_page(*shard, after, &ids)?;
    Ok(ids)
}

// Coordinator transactions --------------------------------------------------------------------

/// A run id pins the last completed epoch and the active root id the pass must reach.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Start {
    pub run: String,
    pub epoch: u64,
    pub target: String,
}

/// Progress and coverage for a single namespace. The cursor never leaves the internal protocol.
/// Completion alone does not certify a legacy inventory or permit retirement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub model: String,
    pub namespace: String,
    /// Empty until the first start.
    pub run: String,
    /// The last completed epoch, initially zero.
    pub epoch: u64,
    pub source: String,
    pub target: String,
    /// Shards refusing all registrations under the previous epoch.
    pub advanced: u8,
    /// Shards visited through exhaustion, out of [`SHARDS`].
    pub scanned: u8,
    pub complete: bool,
    /// No authoritative inventory, or the pass preceded the latest inventory.
    pub inventory_unverified: bool,
    /// The failed operation, never an object id, subject or underlying error.
    pub failure: Option<String>,
}

/// One idempotent operation on a shard. Its epoch is the new epoch, not the source epoch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Step {
    Advance { shard: u8, epoch: u64, source: String, target: String },
    Page { shard: u8, epoch: u64, target: String, after: String },
}

/// Establish the namespace's original root exactly once, before the first registration.
/// `verified` must come from provisioning evidence for a fresh namespace, never from finding
/// an empty database. On retries return the original root, not the caller's current binding.
/// A transfer supplies a new, unverified namespace generation. Keep the original root and
/// epochs, but require a new inventory and pass. Never accept a superseded generation again.
pub fn init(
    conn: &dyn SqlConn,
    model: &str,
    namespace: &str,
    root: &str,
    verified: bool,
) -> Result<String, HostError> {
    if model.is_empty() || namespace.is_empty() || !hex(root, 16) {
        return Err(HostError::RotationConflict);
    }
    conn.exec(
        "CREATE TABLE IF NOT EXISTS gesta_vault (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            model TEXT NOT NULL,
            namespace TEXT NOT NULL,
            origin TEXT NOT NULL,
            inventory TEXT NOT NULL
        )",
        &[],
    )?;
    conn.exec(
        "CREATE TABLE IF NOT EXISTS gesta_rotations (
            epoch INTEGER PRIMARY KEY,
            run TEXT NOT NULL UNIQUE,
            source TEXT NOT NULL,
            target TEXT NOT NULL,
            advanced INTEGER NOT NULL DEFAULT 0,
            scanned INTEGER NOT NULL DEFAULT 0,
            cursor TEXT NOT NULL DEFAULT '',
            verified INTEGER NOT NULL,
            failure TEXT
        )",
        &[],
    )?;
    let rows = conn.query("SELECT model, namespace, origin FROM gesta_vault WHERE id = 1", &[])?;
    if let Some(row) = rows.first() {
        let cols = Cols::new(row, "vault");
        if cols.str(0)? != model {
            return Err(HostError::RotationConflict);
        }
        let previous = cols.str(1)?;
        if previous != namespace {
            if verified {
                return Err(HostError::RotationConflict);
            }
            transfer(conn, previous, namespace)?;
        }
        return Ok(cols.str(2)?.into());
    }
    let inventory = if verified { "verified" } else { "unverified" };
    conn.exec(
        "INSERT INTO gesta_vault (id, model, namespace, origin, inventory)
         VALUES (1, ?1, ?2, ?3, ?4)",
        &[model.into(), namespace.into(), root.into(), inventory.into()],
    )?;
    Ok(root.into())
}

fn transfer(conn: &dyn SqlConn, previous: &str, namespace: &str) -> Result<(), HostError> {
    conn.exec("CREATE TABLE IF NOT EXISTS gesta_vault_previous (namespace TEXT PRIMARY KEY)", &[])?;
    let retired =
        conn.query("SELECT 1 FROM gesta_vault_previous WHERE namespace = ?1", &[namespace.into()])?;
    if !retired.is_empty() {
        return Err(HostError::RotationConflict);
    }
    conn.exec("INSERT INTO gesta_vault_previous (namespace) VALUES (?1)", &[previous.into()])?;
    conn.exec(
        "UPDATE gesta_vault SET namespace = ?1, inventory = 'unverified' WHERE id = 1",
        &[namespace.into()],
    )?;
    invalidate_pass(conn)
}

fn invalidate_pass(conn: &dyn SqlConn) -> Result<(), HostError> {
    conn.exec(
        "UPDATE gesta_rotations SET verified = 0
         WHERE epoch = (SELECT MAX(epoch) FROM gesta_rotations) AND verified = 1",
        &[],
    )?;
    Ok(())
}

struct Progress {
    status: Status,
    cursor: String,
    importing: bool,
    verified: bool,
}

impl Progress {
    fn running(&self) -> bool {
        !self.status.run.is_empty() && !self.status.complete
    }

    fn step(&self) -> Option<Step> {
        if !self.running() {
            return None;
        }
        let status = &self.status;
        let epoch = status.epoch + 1;
        let target = status.target.clone();
        if status.advanced < SHARDS {
            let source = status.source.clone();
            Some(Step::Advance { shard: status.advanced, epoch, source, target })
        } else {
            let after = self.cursor.clone();
            Some(Step::Page { shard: status.scanned, epoch, target, after })
        }
    }
}

fn progress(conn: &dyn SqlConn) -> Result<Progress, HostError> {
    let rows = conn.query(
        "SELECT model, namespace, inventory, COALESCE(run, ''), COALESCE(epoch, 0),
                COALESCE(source, origin), COALESCE(target, origin), COALESCE(advanced, 0),
                COALESCE(scanned, 0), COALESCE(cursor, ''), COALESCE(verified, 1), failure
         FROM gesta_vault LEFT JOIN gesta_rotations
         ON epoch = (SELECT MAX(epoch) FROM gesta_rotations) WHERE id = 1",
        &[],
    )?;
    let row = rows.first().ok_or_else(|| HostError::corrupt("missing vault coordinator"))?;
    let cols = Cols::new(row, "vault coordinator");
    let verified = cols.str(2)? == "verified";
    let importing = cols.str(2)? == "importing";
    let count = |column| {
        u8::try_from(cols.u64(column)?)
            .ok()
            .filter(|n| *n <= SHARDS)
            .ok_or_else(|| HostError::corrupt("vault shard count"))
    };
    let advanced = count(7)?;
    let scanned = count(8)?;
    let complete = scanned == SHARDS;
    let epoch = cols.u64(4)?;
    if epoch > MAX_EPOCH || (scanned != 0 && advanced != SHARDS) {
        return Err(HostError::corrupt("vault progress"));
    }
    let status = Status {
        model: cols.str(0)?.into(),
        namespace: cols.str(1)?.into(),
        run: cols.str(3)?.into(),
        epoch: if complete { epoch } else { epoch.saturating_sub(1) },
        source: cols.str(5)?.into(),
        target: cols.str(6)?.into(),
        advanced,
        scanned,
        complete,
        inventory_unverified: !verified || cols.u64(10)? != 1,
        failure: cols.get(11)?.as_str().map(str::to_owned),
    };
    Ok(Progress { status, cursor: cols.str(9)?.into(), importing, verified })
}

/// Read current progress without driving the pass.
pub fn status(conn: &dyn SqlConn) -> Result<Status, HostError> {
    Ok(progress(conn)?.status)
}

/// Record the next epoch before sending any shard requests. Retrying the same start resumes
/// its pass or returns its completed result. Neither a run id nor an epoch can be reused.
pub fn start(conn: &dyn SqlConn, req: &Start, roots: &Roots) -> Result<Status, HostError> {
    gesta_core::check_run(&req.run)?;
    let current = progress(conn)?;
    let state = &current.status;
    if current.importing || req.target != roots.active_id() {
        return Err(HostError::RotationConflict);
    }
    if state.run == req.run {
        let source_epoch = state.epoch - u64::from(state.complete);
        if req.epoch != source_epoch || req.target != state.target {
            return Err(HostError::RotationConflict);
        }
        return Ok(current.status);
    }
    if current.running() || req.epoch != state.epoch || req.epoch >= MAX_EPOCH {
        return Err(HostError::RotationConflict);
    }
    if state.target != req.target && !roots.older().iter().any(|key| key.id() == state.target) {
        return Err(HostError::VaultUnavailable(
            "the previous root must remain loaded during rotation".into(),
        ));
    }
    let inserted = conn.query(
        "INSERT INTO gesta_rotations (epoch, run, source, target, verified)
         VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT (run) DO NOTHING RETURNING epoch",
        &[
            SqlValue::int(req.epoch + 1),
            req.run.as_str().into(),
            state.target.as_str().into(),
            req.target.as_str().into(),
            SqlValue::int(u64::from(current.verified)),
        ],
    )?;
    if inserted.is_empty() {
        return Err(HostError::RotationConflict);
    }
    status(conn)
}

/// Work still due. Losing this reply or a shard's reply leaves the same operation due.
pub fn next(conn: &dyn SqlConn) -> Result<Option<Step>, HostError> {
    Ok(progress(conn)?.step())
}

/// Acknowledge an advance with `&[]` or a page with its exact ids **after** every visit has
/// committed. A delayed acknowledgement cannot move a newer cursor or run.
pub fn ack(conn: &dyn SqlConn, step: &Step, ids: &[String]) -> Result<Status, HostError> {
    let current = progress(conn)?;
    if current.step().as_ref() != Some(step) {
        return Ok(current.status);
    }
    let mut state = current.status;
    let cursor = match step {
        Step::Advance { .. } => {
            if !ids.is_empty() {
                return Err(HostError::RotationConflict);
            }
            state.advanced += 1;
            ""
        }
        Step::Page { shard, after, .. } => {
            check_page(*shard, after, ids)?;
            if let Some(last) = ids.last() {
                last.as_str()
            } else {
                state.scanned += 1;
                ""
            }
        }
    };
    state.failure = None;
    conn.exec(
        "UPDATE gesta_rotations SET advanced = ?1, scanned = ?2, cursor = ?3, failure = NULL
         WHERE epoch = ?4",
        &[
            u32::from(state.advanced).into(),
            u32::from(state.scanned).into(),
            cursor.into(),
            SqlValue::int(state.epoch + 1),
        ],
    )?;
    if state.scanned == SHARDS {
        state.complete = true;
        state.epoch += 1;
    }
    Ok(state)
}

/// Report which operation failed, without persisting the cause or moving its cursor.
pub fn fail(conn: &dyn SqlConn, step: &Step) -> Result<Status, HostError> {
    let current = progress(conn)?;
    if current.step().as_ref() != Some(step) {
        return Ok(current.status);
    }
    let mut state = current.status;
    let category = match step {
        Step::Advance { .. } => "shard_advance",
        Step::Page { .. } => "holder_page",
    };
    conn.exec(
        "UPDATE gesta_rotations SET failure = ?1 WHERE epoch = ?2",
        &[category.into(), SqlValue::int(state.epoch + 1)],
    )?;
    state.failure = Some(category.into());
    Ok(state)
}

/// Retire any prior coverage evidence *before* importing legacy ids. Interrupted imports may
/// restart. No new rotation may begin until the import finishes. Pass the returned epoch to
/// every [`import_id`] call.
pub fn invalidate_inventory(conn: &dyn SqlConn) -> Result<u64, HostError> {
    let current = progress(conn)?;
    if current.running() {
        return Err(HostError::RotationConflict);
    }
    conn.exec("UPDATE gesta_vault SET inventory = 'importing' WHERE id = 1", &[])?;
    invalidate_pass(conn)?;
    Ok(current.status.epoch)
}

/// End a successful import. A namespace listing cannot establish completeness by itself.
pub fn finish_inventory(conn: &dyn SqlConn) -> Result<(), HostError> {
    conn.exec(
        "UPDATE gesta_vault SET inventory = 'unverified' WHERE id = 1 AND inventory = 'importing'",
        &[],
    )?;
    Ok(())
}

/// Record the operator's authoritative inventory assertion. Never restores a prior pass's
/// evidence: a new pass over the imported ids is required.
pub fn verify_inventory(conn: &dyn SqlConn) -> Result<(), HostError> {
    let current = progress(conn)?;
    if current.running() || current.importing {
        return Err(HostError::RotationConflict);
    }
    conn.exec("UPDATE gesta_vault SET inventory = 'verified' WHERE id = 1", &[])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_registration_cannot_cross_holders_roots_or_an_empty_holders_fence() {
        let id = "a".repeat(64);
        let old = Registration { id: id.clone(), root: "a".repeat(16), epoch: 1 };
        assert!(old.check(&"b".repeat(64), &old.root).is_err());
        assert!(old.check(&id, &"b".repeat(16)).is_err());
        // Even rotating back to the original root cannot revive the old permission.
        assert_eq!(old.check_floor(3, &old.root), Err(HostError::RegistrationRequired));
        assert_eq!(old.check_floor(1, &"b".repeat(16)), Err(HostError::RegistrationRequired));
        assert_eq!(old.check_floor(1, &old.root), Ok(()));
    }

    #[test]
    fn malformed_pages_cannot_skip_a_holder_or_stall_the_walk() {
        let id = "a".repeat(64);
        let part = shard(&id);
        assert!(check_page(part, "", std::slice::from_ref(&id)).is_ok());
        assert!(check_page(part, &id, std::slice::from_ref(&id)).is_err());
        assert!(check_page(part, "", &[id.clone(), id.clone()]).is_err());
        assert!(check_page(part ^ 1, "", &[id]).is_err());
        assert!(check_page(part, "", &["not an object id".into()]).is_err());
    }

    #[test]
    fn a_removed_aggregate_still_names_its_own_subject_but_not_anothers() {
        assert_eq!(
            subject("Bank", ObjectKind::Aggregate, "Retired", "x/y").unwrap(),
            "o:Bank.agg:Retired/x/y"
        );
        assert_eq!(subject("Bank", ObjectKind::Key, "s", "x/y").unwrap(), "s:x/y");
        assert!(subject("Bank", ObjectKind::Key, "o", "x/y").is_err());
        assert!(subject("Bank", ObjectKind::View, "Retired", "x/y").is_err());
    }
}
