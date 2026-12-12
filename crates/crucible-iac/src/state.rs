//! What the engine remembers between runs: one row per resource, written ahead of every
//! provider call, and the stores that keep rows.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::names::StageId;

/// The row format this version writes. Rows from a newer format are refused, not misread.
pub const STATE_FORMAT: u32 = 1;

/// Where a resource is in its lifecycle. The `-ing` statuses are written *before* the provider
/// call they describe, so a row left in one after a crash says exactly what may be half done.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// About to be (or being) created; `attrs` is unknown.
    Creating,
    Created,
    /// About to be (or being) updated; `prior` holds what was applied before.
    Updating,
    Updated,
    /// A new copy is about to be (or being) created; `old` holds the copies it replaces.
    Replacing,
    /// The new copy exists; `old` copies are deleted once dependents have moved over.
    Replaced,
    /// About to be (or being) deleted.
    Deleting,
}

/// Props and attributes that were successfully applied.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Applied {
    pub props: Json,
    pub attrs: Json,
}

/// An older copy of a resource, left by a replace, still to be deleted.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Generation {
    pub instance_id: String,
    pub props: Json,
    /// `None` if the copy's creation was interrupted before its attributes were recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attrs: Option<Json>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upstream: Vec<String>,
}

/// The engine's record of one resource.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ResourceState {
    pub format: u32,
    pub fqn: String,
    pub resource_type: String,
    /// The current copy's instance id (see [`Cx::instance_id`](crate::Cx::instance_id)).
    pub instance_id: String,
    pub status: Status,
    /// Resolved props: applied, or being applied while the status is an `-ing` one.
    pub props: Json,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attrs: Option<Json>,
    /// The resources these props referenced, which must outlive this one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upstream: Vec<String>,
    /// While [`Status::Updating`]: what was applied before the update began. Captured once, so a
    /// retried update starts from the same baseline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior: Option<Applied>,
    /// Older copies still to be deleted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub old: Vec<Generation>,
    /// While [`Status::Replacing`]: delete the old copies before creating the new one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delete_first: bool,
    /// No plan may delete or replace it ([`Stack::protect`](crate::Stack::protect)).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub protected: bool,
}

impl ResourceState {
    /// Every resource this row's copies reference, current and old.
    pub(crate) fn all_upstream(&self) -> impl Iterator<Item = &String> {
        self.upstream.iter().chain(self.old.iter().flat_map(|g| g.upstream.iter()))
    }
}

/// A store failed. The engine stops at once: it cannot go on without recording progress.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    #[error("{stage} is locked by {holder} (at {at}); if that run is no longer running, unlock it")]
    Locked { stage: String, holder: String, at: String },
    #[error("state I/O failed at {at}: {message}")]
    Io { at: String, message: String },
    #[error("unreadable state at {at}: {message}")]
    Corrupt { at: String, message: String },
}

/// Releases a stage's lock when dropped.
#[must_use = "the lock is released as soon as this is dropped"]
pub struct Lock<'a> {
    release: Option<Box<dyn FnOnce() + 'a>>,
}

impl<'a> Lock<'a> {
    pub fn new(release: impl FnOnce() + 'a) -> Self {
        Self { release: Some(Box::new(release)) }
    }
}

impl Drop for Lock<'_> {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            release();
        }
    }
}

impl std::fmt::Debug for Lock<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Lock")
    }
}

/// Keeps resource rows per stage. Calls are synchronous: state is small and local (or a short
/// request away), and the engine must not race ahead of what it has recorded.
pub trait StateStore {
    /// Take the stage's lock, or fail with [`StoreError::Locked`] naming its holder.
    fn lock(&self, stage: &StageId, holder: &str) -> Result<Lock<'_>, StoreError>;
    fn list(&self, stage: &StageId) -> Result<Vec<ResourceState>, StoreError>;
    /// Write a row durably before returning.
    fn put(&self, stage: &StageId, row: &ResourceState) -> Result<(), StoreError>;
    /// Remove a row; removing a missing row succeeds.
    fn delete(&self, stage: &StageId, fqn: &str) -> Result<(), StoreError>;
    /// Remove a lock left by a run that is no longer running. Returns whether there was one.
    fn force_unlock(&self, stage: &StageId) -> Result<bool, StoreError>;
}

impl<S: StateStore + ?Sized> StateStore for &S {
    fn lock(&self, stage: &StageId, holder: &str) -> Result<Lock<'_>, StoreError> {
        (**self).lock(stage, holder)
    }
    fn list(&self, stage: &StageId) -> Result<Vec<ResourceState>, StoreError> {
        (**self).list(stage)
    }
    fn put(&self, stage: &StageId, row: &ResourceState) -> Result<(), StoreError> {
        (**self).put(stage, row)
    }
    fn delete(&self, stage: &StageId, fqn: &str) -> Result<(), StoreError> {
        (**self).delete(stage, fqn)
    }
    fn force_unlock(&self, stage: &StageId) -> Result<bool, StoreError> {
        (**self).force_unlock(stage)
    }
}

fn check_format(row: &ResourceState, at: &str) -> Result<(), StoreError> {
    if row.format > STATE_FORMAT {
        return Err(StoreError::Corrupt {
            at: at.to_owned(),
            message: format!(
                "written in state format {}, but this version reads up to {STATE_FORMAT}",
                row.format
            ),
        });
    }
    Ok(())
}

/// Rows in memory, for tests.
#[derive(Debug, Default)]
pub struct MemoryStore {
    rows: RefCell<BTreeMap<StageId, BTreeMap<String, ResourceState>>>,
    locks: RefCell<BTreeMap<StageId, String>>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl StateStore for MemoryStore {
    fn lock(&self, stage: &StageId, holder: &str) -> Result<Lock<'_>, StoreError> {
        if let Some(current) = self.locks.borrow().get(stage) {
            return Err(StoreError::Locked {
                stage: stage.to_string(),
                holder: current.clone(),
                at: "memory".into(),
            });
        }
        self.locks.borrow_mut().insert(stage.clone(), holder.to_owned());
        let stage = stage.clone();
        Ok(Lock::new(move || {
            self.locks.borrow_mut().remove(&stage);
        }))
    }

    fn list(&self, stage: &StageId) -> Result<Vec<ResourceState>, StoreError> {
        Ok(self
            .rows
            .borrow()
            .get(stage)
            .map(|rows| rows.values().cloned().collect())
            .unwrap_or_default())
    }

    fn put(&self, stage: &StageId, row: &ResourceState) -> Result<(), StoreError> {
        self.rows
            .borrow_mut()
            .entry(stage.clone())
            .or_default()
            .insert(row.fqn.clone(), row.clone());
        Ok(())
    }

    fn delete(&self, stage: &StageId, fqn: &str) -> Result<(), StoreError> {
        if let Some(rows) = self.rows.borrow_mut().get_mut(stage) {
            rows.remove(fqn);
        }
        Ok(())
    }

    fn force_unlock(&self, stage: &StageId) -> Result<bool, StoreError> {
        Ok(self.locks.borrow_mut().remove(stage).is_some())
    }
}

/// Rows as JSON files: `{root}/{stack}/{stage}/{fqn}.json`, with `/` in the fqn written as `.`
/// (ids cannot contain `.`). Writes go to a temporary file that is synced and then renamed over
/// the row, so a crash leaves the old row or the new one, never a torn one. On Unix, files are
/// readable only by their owner. The lock is a `.lock` file created exclusively.
#[derive(Clone, Debug)]
pub struct LocalFileStore {
    root: PathBuf,
}

const LOCK_FILE: &str = ".lock";

fn io_error(at: &Path, e: &io::Error) -> StoreError {
    StoreError::Io { at: at.display().to_string(), message: e.to_string() }
}

impl LocalFileStore {
    /// A store under `root`, conventionally `.crucible/state` in the project.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn stage_dir(&self, stage: &StageId) -> PathBuf {
        self.root.join(stage.stack()).join(stage.stage())
    }

    fn row_file(&self, stage: &StageId, fqn: &str) -> PathBuf {
        self.stage_dir(stage).join(format!("{}.json", fqn.replace('/', ".")))
    }

    fn ensure_dir(dir: &Path) -> Result<(), StoreError> {
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(dir).map_err(|e| io_error(dir, &e))
    }

    fn create_private(path: &Path) -> io::Result<fs::File> {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options.open(path)
    }
}

impl StateStore for LocalFileStore {
    fn lock(&self, stage: &StageId, holder: &str) -> Result<Lock<'_>, StoreError> {
        let dir = self.stage_dir(stage);
        Self::ensure_dir(&dir)?;
        let path = dir.join(LOCK_FILE);
        match Self::create_private(&path) {
            Ok(mut file) => {
                file.write_all(holder.as_bytes())
                    .and_then(|()| file.sync_all())
                    .map_err(|e| io_error(&path, &e))?;
                Ok(Lock::new(move || {
                    // Best effort: a lock that cannot be removed is reported by the next run.
                    let _ = fs::remove_file(&path);
                }))
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Err(StoreError::Locked {
                stage: stage.to_string(),
                holder: fs::read_to_string(&path).unwrap_or_else(|_| "an unknown holder".into()),
                at: path.display().to_string(),
            }),
            Err(e) => Err(io_error(&path, &e)),
        }
    }

    fn list(&self, stage: &StageId) -> Result<Vec<ResourceState>, StoreError> {
        let dir = self.stage_dir(stage);
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(io_error(&dir, &e)),
        };
        let mut rows = Vec::new();
        for entry in entries {
            let path = entry.map_err(|e| io_error(&dir, &e))?.path();
            let is_row = path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".json") && !n.starts_with('.'));
            if !is_row {
                continue;
            }
            let text = fs::read_to_string(&path).map_err(|e| io_error(&path, &e))?;
            let at = path.display().to_string();
            let row: ResourceState = serde_json::from_str(&text)
                .map_err(|e| StoreError::Corrupt { at: at.clone(), message: e.to_string() })?;
            check_format(&row, &at)?;
            rows.push(row);
        }
        rows.sort_by(|a, b| a.fqn.cmp(&b.fqn));
        Ok(rows)
    }

    fn put(&self, stage: &StageId, row: &ResourceState) -> Result<(), StoreError> {
        let dir = self.stage_dir(stage);
        Self::ensure_dir(&dir)?;
        let path = self.row_file(stage, &row.fqn);
        let tmp = path.with_extension("json.tmp");
        let text = serde_json::to_vec_pretty(row).map_err(|e| StoreError::Corrupt {
            at: path.display().to_string(),
            message: e.to_string(),
        })?;
        // A leftover temporary file from a crashed write is safe to replace.
        let _ = fs::remove_file(&tmp);
        let mut file = Self::create_private(&tmp).map_err(|e| io_error(&tmp, &e))?;
        file.write_all(&text).and_then(|()| file.sync_all()).map_err(|e| io_error(&tmp, &e))?;
        fs::rename(&tmp, &path).map_err(|e| io_error(&path, &e))
    }

    fn delete(&self, stage: &StageId, fqn: &str) -> Result<(), StoreError> {
        let path = self.row_file(stage, fqn);
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io_error(&path, &e)),
        }
    }

    fn force_unlock(&self, stage: &StageId) -> Result<bool, StoreError> {
        let path = self.stage_dir(stage).join(LOCK_FILE);
        match fs::remove_file(&path) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(io_error(&path, &e)),
        }
    }
}
