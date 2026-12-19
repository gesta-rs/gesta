//! Typed names for a Worker's bindings, shared by the domain, the Worker and the infrastructure:
//!
//! ```
//! use gesta_core::bindings::{Binding, D1, Queue};
//!
//! # #[derive(serde::Serialize)] struct Alert;
//! pub const LEDGER: Binding<D1> = Binding::new("LEDGER");
//! pub const ALERTS: Binding<Queue<Alert>> = Binding::new("ALERTS");
//! ```
//!
//! A model that projects into `LEDGER` or enqueues to `ALERTS` lists them in its
//! [`Manifest`](crate::Manifest), so a deployment that forgets one fails at plan time; the kind
//! parameter stops a queue from being bound where a database is expected.

use std::{convert::Infallible, fmt, marker::PhantomData};

use serde::{Deserialize, Serialize};

/// What kind of resource a binding names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BindingKind {
    D1,
    Queue,
    R2,
    StoreSecret,
    /// A Hyperdrive config in front of a Postgres database ([`Postgres`]).
    Hyperdrive,
}

impl BindingKind {
    /// The SQL dialect a projection writes to a database of this kind in, if it is one.
    pub fn dialect(self) -> Option<Dialect> {
        match self {
            Self::D1 => Some(Dialect::Sqlite),
            Self::Hyperdrive => Some(Dialect::Postgres),
            Self::Queue | Self::R2 | Self::StoreSecret => None,
        }
    }
}

impl fmt::Display for BindingKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::D1 => "D1 database",
            Self::Queue => "queue",
            Self::R2 => "R2 bucket",
            Self::StoreSecret => "Secrets Store secret",
            Self::Hyperdrive => "Hyperdrive config",
        })
    }
}

/// A binding kind: [`D1`], [`Postgres`], [`Queue<M>`], [`R2`] or [`StoreSecret`]. Never
/// instantiated.
pub trait Kind: 'static {
    const KIND: BindingKind;
}

/// A D1 database.
pub enum D1 {}

impl Kind for D1 {
    const KIND: BindingKind = BindingKind::D1;
}

impl SqlDatabase for D1 {
    const DIALECT: Dialect = Dialect::Sqlite;
}

/// A Postgres database, reached through a Hyperdrive config bound to the Worker.
pub enum Postgres {}

impl Kind for Postgres {
    const KIND: BindingKind = BindingKind::Hyperdrive;
}

impl SqlDatabase for Postgres {
    const DIALECT: Dialect = Dialect::Postgres;
}

/// A database a [`crate::Projection`] writes SQL to: [`D1`] or [`Postgres`].
pub trait SqlDatabase: Kind {
    const DIALECT: Dialect;
}

/// The SQL a database speaks. A projection writes its database's own: gesta never rewrites it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Dialect {
    /// SQLite, as D1 runs it: `?N` placeholders.
    Sqlite,
    /// Postgres: `$N` placeholders.
    Postgres,
}

/// An R2 bucket (a model's history archive: [`crate::ModelBuilder::archive`]).
pub enum R2 {}

impl Kind for R2 {
    const KIND: BindingKind = BindingKind::R2;
}

/// A secret in the account's Cloudflare Secrets Store, read by the Worker with
/// `gesta_cloudflare::secret`.
pub enum StoreSecret {}

impl Kind for StoreSecret {
    const KIND: BindingKind = BindingKind::StoreSecret;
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

    const LEDGER: Binding<D1> = Binding::new("LEDGER");
    const ALERTS: Binding<Queue<Alert>> = Binding::new("ALERTS");
    const PG: Binding<Postgres> = Binding::new("PG");

    #[test]
    fn a_postgres_binding_is_a_hyperdrive_config_speaking_its_own_dialect() {
        assert_eq!(PG.kind(), BindingKind::Hyperdrive);
        assert_eq!(BindingKind::Hyperdrive.to_string(), "Hyperdrive config");
        assert_eq!(<Postgres as SqlDatabase>::DIALECT, Dialect::Postgres);
        assert_eq!(<D1 as SqlDatabase>::DIALECT, Dialect::Sqlite);
        assert_eq!(BindingKind::Hyperdrive.dialect(), Some(Dialect::Postgres));
        assert_eq!(BindingKind::D1.dialect(), Some(Dialect::Sqlite));
        assert_eq!(BindingKind::Queue.dialect(), None);
        assert_eq!(serde_json::to_string(&BindingKind::Hyperdrive).unwrap(), r#""hyperdrive""#);
    }

    #[test]
    fn bindings_are_typed_names() {
        assert_eq!(LEDGER.name(), "LEDGER");
        assert_eq!(LEDGER.kind(), BindingKind::D1);
        assert_eq!(ALERTS.kind(), BindingKind::Queue);
        assert_eq!(format!("{ALERTS:?}"), "Binding<Queue>(ALERTS)");
        assert!(check_binding_name("LEDGER_2").is_ok());
        assert!(check_binding_name("_x").is_ok());
        assert!(check_binding_name("2X").is_err());
        assert!(check_binding_name("A-B").is_err());
        assert!(check_binding_name("").is_err());
    }
}
