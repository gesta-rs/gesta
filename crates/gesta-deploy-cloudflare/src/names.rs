//! Binding names: the model's typed [`Binding`] constants, or plain strings.

use gesta_core::bindings::{Binding, Kind, Queue};

/// A queue of any message type: what [`DomainWorker::queue`](crate::DomainWorker::queue) binds.
pub enum AnyQueue {}

/// A name to bind a resource of family `F` under: a typed [`Binding`] (checked at compile time,
/// so a queue's binding cannot be used for a database) or a plain string.
pub trait BindingName<F> {
    fn into_name(self) -> String;
}

impl<K: Kind> BindingName<K> for Binding<K> {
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

impl<F> BindingName<F> for &String {
    fn into_name(self) -> String {
        self.clone()
    }
}

impl<F> BindingName<F> for String {
    fn into_name(self) -> String {
        self
    }
}
