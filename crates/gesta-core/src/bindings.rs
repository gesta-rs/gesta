//! Typed binding names shared by a model, its runtime and its deployment:
//!
//! ```
//! use gesta_core::bindings::{Binding, Queue, Sqlite};
//!
//! # #[derive(serde::Serialize)] struct Alert;
//! pub const LEDGER: Binding<Sqlite> = Binding::new("LEDGER");
//! pub const ALERTS: Binding<Queue<Alert>> = Binding::new("ALERTS");
//! ```
//!
//! A model that projects into `LEDGER` or enqueues to `ALERTS` lists them in its
//! [`Manifest`](crate::Manifest), so a deployment that forgets one fails at plan time; the kind
//! parameter stops a queue from being bound where a database is expected.

use std::{convert::Infallible, fmt, marker::PhantomData};

use serde::{Deserialize, Serialize};

/// What the application needs from a binding, independent of the deployment target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "WireKind", into = "WireKind")]
pub enum BindingKind {
    Sql(Dialect),
    Queue,
    BlobStore,
    Secret,
}

// Manifests and serialized targets retain the original provider-shaped spellings.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireKind {
    D1,
    Queue,
    R2,
    StoreSecret,
    Hyperdrive,
}

impl From<BindingKind> for WireKind {
    fn from(kind: BindingKind) -> Self {
        match kind {
            BindingKind::Sql(Dialect::Sqlite) => Self::D1,
            BindingKind::Sql(Dialect::Postgres) => Self::Hyperdrive,
            BindingKind::Queue => Self::Queue,
            BindingKind::BlobStore => Self::R2,
            BindingKind::Secret => Self::StoreSecret,
        }
    }
}

impl From<WireKind> for BindingKind {
    fn from(kind: WireKind) -> Self {
        match kind {
            WireKind::D1 => Self::Sql(Dialect::Sqlite),
            WireKind::Hyperdrive => Self::Sql(Dialect::Postgres),
            WireKind::Queue => Self::Queue,
            WireKind::R2 => Self::BlobStore,
            WireKind::StoreSecret => Self::Secret,
        }
    }
}

impl BindingKind {
    /// The SQL dialect, if this binding names a database.
    pub fn dialect(self) -> Option<Dialect> {
        match self {
            Self::Sql(dialect) => Some(dialect),
            Self::Queue | Self::BlobStore | Self::Secret => None,
        }
    }

    // Persisted lane names differ from the manifest for Postgres.
    pub(crate) fn lane_tag(self) -> &'static str {
        match self {
            Self::Sql(Dialect::Sqlite) => "d1",
            Self::Sql(Dialect::Postgres) => "pg",
            Self::Queue => "queue",
            Self::BlobStore => "r2",
            Self::Secret => "store_secret",
        }
    }
}

impl fmt::Display for BindingKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Sql(Dialect::Sqlite) => "SQLite database",
            Self::Sql(Dialect::Postgres) => "Postgres database",
            Self::Queue => "queue",
            Self::BlobStore => "blob store",
            Self::Secret => "secret",
        })
    }
}

/// A binding kind: [`Sqlite`], [`Postgres`], [`Queue<M>`], [`BlobStore`] or [`Secret`].
pub trait Kind: 'static {
    const KIND: BindingKind;
}

/// A SQLite database.
pub enum Sqlite {}

impl Kind for Sqlite {
    const KIND: BindingKind = BindingKind::Sql(Self::DIALECT);
}

impl SqlDatabase for Sqlite {
    const DIALECT: Dialect = Dialect::Sqlite;
}

/// A Postgres database.
pub enum Postgres {}

impl Kind for Postgres {
    const KIND: BindingKind = BindingKind::Sql(Self::DIALECT);
}

impl SqlDatabase for Postgres {
    const DIALECT: Dialect = Dialect::Postgres;
}

/// A database a [`crate::Projection`] writes SQL to: [`Sqlite`] or [`Postgres`].
pub trait SqlDatabase: Kind {
    const DIALECT: Dialect;
}

/// The SQL a database speaks. A projection writes its database's own: gesta never rewrites it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Dialect {
    /// SQLite: `?N` placeholders.
    Sqlite,
    /// Postgres: `$N` placeholders.
    Postgres,
}

/// Storage for a model's history archive ([`crate::ModelBuilder::archive`]).
pub enum BlobStore {}

impl Kind for BlobStore {
    const KIND: BindingKind = BindingKind::BlobStore;
}

/// A secret supplied by the deployment target.
pub enum Secret {}

impl Kind for Secret {
    const KIND: BindingKind = BindingKind::Secret;
}

/// A queue whose messages are `M` (serialised as JSON).
pub struct Queue<M: 'static> {
    _never: Infallible,
    _message: PhantomData<fn() -> M>,
}

impl<M: 'static> Kind for Queue<M> {
    const KIND: BindingKind = BindingKind::Queue;
}

/// The name a resource of kind `K` is bound under in a Worker's `env`.
pub struct Binding<K> {
    name: &'static str,
    _kind: PhantomData<fn() -> K>,
}

impl<K: Kind> Binding<K> {
    /// `name` must be a JavaScript identifier (`[A-Za-z_][A-Za-z0-9_]*`); models check the ones
    /// they use.
    pub const fn new(name: &'static str) -> Self {
        Self { name, _kind: PhantomData }
    }

    pub const fn name(&self) -> &'static str {
        self.name
    }

    pub fn kind(&self) -> BindingKind {
        K::KIND
    }
}

impl<K> Clone for Binding<K> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K> Copy for Binding<K> {}

impl<K> PartialEq for Binding<K> {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl<K> Eq for Binding<K> {}

impl<K: Kind> fmt::Debug for Binding<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Binding<{:?}>({})", K::KIND, self.name)
    }
}

impl<K> fmt::Display for Binding<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name)
    }
}

/// Whether `name` can be a binding name: a JavaScript identifier.
pub fn check_binding_name(name: &str) -> Result<(), &'static str> {
    let mut chars = name.chars();
    match chars.next() {
        None => Err("is empty"),
        Some(c) if !(c.is_ascii_alphabetic() || c == '_') => {
            Err("must start with an ASCII letter or `_`")
        }
        _ if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') => {
            Err("may contain only ASCII letters, digits and `_`")
        }
        _ => Ok(()),
    }
}

/// A binding a model needs the Worker to have.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequiredBinding {
    pub name: String,
    pub kind: BindingKind,
    /// What uses it, e.g. `"projection Accounts"`.
    pub used_by: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Alert;

    const LEDGER: Binding<Sqlite> = Binding::new("LEDGER");
    const ALERTS: Binding<Queue<Alert>> = Binding::new("ALERTS");
    const PG: Binding<Postgres> = Binding::new("PG");

    #[test]
    fn database_bindings_declare_their_sql_dialect() {
        assert_eq!(PG.kind(), BindingKind::Sql(Dialect::Postgres));
        assert_eq!(PG.kind().dialect(), Some(Postgres::DIALECT));
        assert_eq!(LEDGER.kind().dialect(), Some(Sqlite::DIALECT));
        assert_eq!(ALERTS.kind().dialect(), None);
        assert!(serde_json::from_str::<BindingKind>(r#""unknown""#).is_err());
    }

    #[test]
    fn bindings_are_typed_names() {
        assert_eq!(LEDGER.name(), "LEDGER");
        assert_eq!(LEDGER.kind(), BindingKind::Sql(Dialect::Sqlite));
        assert_eq!(ALERTS.kind(), BindingKind::Queue);
        assert_eq!(format!("{ALERTS:?}"), "Binding<Queue>(ALERTS)");
        assert!(check_binding_name("LEDGER_2").is_ok());
        assert!(check_binding_name("_x").is_ok());
        assert!(check_binding_name("2X").is_err());
        assert!(check_binding_name("A-B").is_err());
        assert!(check_binding_name("").is_err());
    }
}
