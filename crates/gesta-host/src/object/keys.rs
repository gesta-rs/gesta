//! Key objects (`{Model}.key:s/{subject}`): a named subject's data key, wrapped by a root key,
//! or its tombstone once the subject is forgotten. An aggregate keeps its own subject's key in a
//! row of the same table.

use std::{cell::Cell, rc::Rc};

use gesta_core::{Millis, ObjectKind};

use crate::reveal::{self, Answer};
use crate::rotation::Registration;

use super::{Applied, Cols, Object};
use crate::schema::TableGroup;
use crate::vault::{DataKey, Unlocked, Wrapped};
use crate::{HostError, KeyAnswer, SqlConn, SqlValue};

impl Object {
    /// Release an orphaned object's old root keys when the platform replaces its vault.
    pub fn unload_vault(&mut self) {
        self.vault = None;
    }

    /// The root to request from this holder's shard after [`HostError::RegistrationRequired`].
    pub fn active_root(&self) -> Result<&str, HostError> {
        self.vault.as_ref().map(|vault| vault.roots().active_id()).ok_or_else(|| {
            HostError::VaultUnavailable("the vault's root keys are not loaded".into())
        })
    }

    /// Retry one transaction with the shard's permission for this platform object id.
    /// The insertion consumes the permission. Discard it even on rollback, panic or if another
    /// request made the key while the platform was registering.
    pub fn with_registration<T>(
        &self,
        id: &str,
        permission: Registration,
        f: impl FnOnce() -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        struct Clear<'a>(&'a Cell<Option<Registration>>);
        impl Drop for Clear<'_> {
            fn drop(&mut self) {
                self.0.set(None);
            }
        }

        permission.check(id, self.active_root()?)?;
        self.registration.set(Some(permission));
        let _clear = Clear(&self.registration);
        f()
    }

    /// The subject this object holds the key of, as sealed values name it: `s:{subject}` for a key
    /// object, `o:{object}` for an aggregate.
    fn held_subject(&self, message: &'static str) -> Result<String, HostError> {
        match self.address.kind {
            ObjectKind::Key => Ok(format!("s:{}", self.address.key)),
            ObjectKind::Aggregate => Ok(format!("o:{}", self.name)),
            _ => Err(HostError::WrongMessage { object: self.name.clone(), message }),
        }
    }

    /// The subject this key object holds.
    fn key_subject(&self) -> Result<String, HostError> {
        match self.address.kind {
            ObjectKind::Key => self.held_subject("a key"),
            _ => Err(HostError::WrongMessage { object: self.name.clone(), message: "a key" }),
        }
    }

    /// The subject's wrapped key, made now if it has none: what a platform fetches before a
    /// command seals under the subject. A forgotten subject answers [`KeyAnswer::Forgotten`].
    ///
    /// An aggregate answers for its own subject, to a view key that seals a recall's replacement
    /// ([`gesta_core::Message::Recall`]). One never written has none: [`KeyAnswer::Absent`].
    pub fn key_get(
        &self,
        conn: &dyn SqlConn,
        _now: Millis,
    ) -> Result<Applied<KeyAnswer>, HostError> {
        let to = self.held_subject("a key")?;
        self.guard(|| {
            if self.address.kind == ObjectKind::Aggregate && !self.exists(conn)? {
                return Ok(Applied::new(KeyAnswer::Absent));
            }
            self.prepare(conn)?;
            if let Some(answer) = self.key_row(conn, &to)? {
                return Ok(Applied::new(answer));
            }
            let vault = self.unlocked()?;
            let key = DataKey::generate(self.model.name(), &to, vault.entropy())?;
            let wrapped = vault.roots().wrap(&key, self.model.name(), &to, vault.entropy())?;
            self.insert_key(conn, &to, &wrapped)?;
            Ok(Applied::new(KeyAnswer::Key(wrapped)))
        })
    }

    /// Open `boxes`, each sealed under the subject this object holds the key of: `s:{subject}`
    /// for a key object, `o:{object}` for an aggregate ([`crate::reveal`]). Answers each value,
    /// or that its subject was forgotten. Never makes a key, nor any storage.
    pub fn reveal(&self, conn: &dyn SqlConn, boxes: &[String]) -> Result<Vec<Answer>, HostError> {
        let to = self.held_subject("a reveal")?;
        self.guard(|| {
            let answer = if self.exists(conn)? {
                self.prepare(conn)?;
                self.key_row(conn, &to)?.unwrap_or(KeyAnswer::Absent)
            } else {
                KeyAnswer::Absent
            };
            let vault = self.unlocked()?;
            Ok(reveal::open(self.model.name(), &to, &answer, vault.roots(), boxes))
        })
    }

    /// Forget the subject: delete its key and keep a tombstone, for good. Idempotent: a second
    /// forget keeps the first one's time.
    pub fn key_forget(&self, conn: &dyn SqlConn, now: Millis) -> Result<Applied<()>, HostError> {
        let to = self.key_subject()?;
        self.guard(|| {
            self.prepare(conn)?;
            self.tombstone(conn, &to, now)?;
            Ok(Applied::new(()))
        })
    }

    /// A key row as it is: the wrapped key, the tombstone, or `None`.
    pub(super) fn key_row(
        &self,
        conn: &dyn SqlConn,
        to: &str,
    ) -> Result<Option<KeyAnswer>, HostError> {
        if !self.has(conn, TableGroup::Keys)? {
            return Ok(None);
        }
        let rows = conn.query(
            "SELECT root, wrapped, forgotten_at FROM gesta_keys WHERE subject = ?1",
            &[to.into()],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "key");
        if *cols.get(2)? != SqlValue::Null {
            return Ok(Some(KeyAnswer::Forgotten));
        }
        let wrapped = Wrapped { root: cols.str(0)?.to_owned(), wrapped: cols.str(1)?.to_owned() };
        Ok(Some(KeyAnswer::Key(wrapped)))
    }

    pub(super) fn insert_key(
        &self,
        conn: &dyn SqlConn,
        to: &str,
        wrapped: &Wrapped,
    ) -> Result<(), HostError> {
        let permission = self.registration.take().ok_or(HostError::RegistrationRequired)?;
        self.ensure(conn, TableGroup::Keys)?;
        // Before the floor is read: a rotation may have created it since this object looked.
        self.ensure(conn, TableGroup::KeyFloor)?;
        permission.admit(conn, self.model.name(), &wrapped.root)?;
        conn.exec(
            "INSERT INTO gesta_keys (subject, root, wrapped) VALUES (?1, ?2, ?3)",
            &[to.into(), wrapped.root.as_str().into(), wrapped.wrapped.as_str().into()],
        )?;
        Ok(())
    }

    /// Delete `to`'s key and keep `subject` and `forgotten_at`, and nothing else.
    pub(super) fn tombstone(
        &self,
        conn: &dyn SqlConn,
        to: &str,
        now: Millis,
    ) -> Result<(), HostError> {
        self.ensure(conn, TableGroup::Keys)?;
        conn.exec(
            "INSERT INTO gesta_keys (subject, forgotten_at) VALUES (?1, ?2)
             ON CONFLICT (subject) DO UPDATE SET root = NULL, wrapped = NULL,
               forgotten_at = COALESCE(gesta_keys.forgotten_at, excluded.forgotten_at)",
            &[to.into(), SqlValue::int(now)],
        )?;
        Ok(())
    }

    pub(super) fn unlocked(&self) -> Result<Rc<Unlocked>, HostError> {
        self.vault.clone().ok_or_else(|| {
            HostError::VaultUnavailable("the vault's root keys are not loaded".into())
        })
    }
}
