//! Binding names: the model's typed [`Binding`] constants, or plain strings.

use gesta_core::bindings::{Binding, D1, Postgres, Queue, R2, StoreSecret};

/// A queue of any message type: what [`WorkerScript::queue`](crate::WorkerScript::queue) binds.
pub enum AnyQueue {}

/// A name to bind a resource of family `F` under: a typed [`Binding`] (checked at compile time,
/// so a queue's binding cannot be used for a database) or a plain string.
pub trait BindingName<F> {
    fn into_name(self) -> String;
}

impl BindingName<D1> for Binding<D1> {
    fn into_name(self) -> String {
        self.name().to_owned()
    }
}

impl BindingName<Postgres> for Binding<Postgres> {
    fn into_name(self) -> String {
        self.name().to_owned()
    }
}

impl BindingName<R2> for Binding<R2> {
    fn into_name(self) -> String {
        self.name().to_owned()
    }
}

impl BindingName<StoreSecret> for Binding<StoreSecret> {
    fn into_name(self) -> String {
        self.name().to_owned()
    }
}

impl<M: 'static> BindingName<AnyQueue> for Binding<Queue<M>> {
    fn into_name(self) -> String {
        self.name().to_owned()
    }
}

impl<F> BindingName<F> for &str {
    fn into_name(self) -> String {
        self.to_owned()
    }
}

impl<F> BindingName<F> for String {
    fn into_name(self) -> String {
        self
    }
}
