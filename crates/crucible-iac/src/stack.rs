//! The program's side: declaring resources and outputs.

use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::rc::Rc;

use serde::Serialize;
use serde_json::Value as Json;

use crate::input::{Input, Reference, references};
use crate::names::{StageId, check_id};
use crate::resource::Resource;
use crate::secret::{Secret, SecretError};
use crate::secrets::Secrets;

/// A resource as declared: its props as JSON, references included (as [`Input::Ref`] sentinels).
#[derive(Clone, Debug, PartialEq)]
pub struct Declared {
    pub fqn: String,
    pub resource_type: &'static str,
    pub props: Json,
    /// The resources its props reference, sorted.
    pub upstream: Vec<String>,
    /// See [`Stack::protect`].
    pub protected: bool,
}

/// The desired infrastructure of one stage, built by your program and handed to
/// [`Session::plan`](crate::Session::plan).
///
/// Resources reference each other through [`Handle::output`]. A handle only exists once its
/// resource has been added, so references always point backwards and the graph cannot have
/// cycles. Mistakes (bad or duplicate ids, unserializable props) are collected and reported
/// together when planning.
#[derive(Debug)]
pub struct Stack {
    stage: StageId,
    dev: bool,
    resources: Vec<Declared>,
    outputs: BTreeMap<String, Json>,
    errors: Vec<String>,
    secrets: Rc<Secrets>,
}

impl Stack {
    /// An empty stack for `stage`, whose secrets come from the process environment.
    pub fn new(stage: StageId) -> Self {
        Self {
            stage,
            dev: false,
            resources: Vec::new(),
            outputs: BTreeMap::new(),
            errors: Vec::new(),
            secrets: Rc::new(Secrets::env()),
        }
    }

    /// The stack with its secrets looked up in `secrets` (the run's sources) instead.
    pub fn with_secrets(mut self, secrets: Rc<Secrets>) -> Self {
        self.secrets = secrets;
        self
    }

    /// The secret `key` holds, from the first of the run's secret sources that has it. Pass a
    /// missing one to [`Stack::error`], or fall back to something else.
    pub fn secret(&self, key: &str) -> Result<Secret, SecretError> {
        self.secrets.secret(key)
    }

    /// A stack declared to run locally (e.g. under `wrangler dev`), never deployed.
    pub fn for_dev(stage: StageId) -> Self {
        Self { dev: true, ..Self::new(stage) }
    }

    /// Whether the stack is declared for local development: a program may then skip what only
    /// a deployment needs (an access key, say) or tune settings for a laptop.
    pub fn is_dev(&self) -> bool {
        self.dev
    }

    pub fn stage(&self) -> &StageId {
        &self.stage
    }

    /// Report a problem found while declaring the stack, such as a failed build or a missing
    /// secret. Planning refuses to go on, and lists it with every other problem.
    pub fn error(&mut self, message: impl Into<String>) {
        self.errors.push(message.into());
    }

    /// Declare a resource under `id` (unique in the stack; `/` separates namespaces).
    pub fn add<R: Resource>(&mut self, id: &str, props: R) -> Handle<R> {
        let handle = Handle { fqn: id.to_owned(), _resource: PhantomData };
        if let Err(e) = check_id(id) {
            self.errors.push(e.to_string());
            return handle;
        }
        if self.resources.iter().any(|r| r.fqn == id) {
            self.errors.push(format!("resource {id:?} is declared twice"));
            return handle;
        }
        let props = match serde_json::to_value(&props) {
            Ok(props) => props,
            Err(e) => {
                self.errors.push(format!("cannot encode the props of {id:?}: {e}"));
                return handle;
            }
        };
        let upstream = match self.upstream_of(id, &props) {
            Ok(upstream) => upstream,
            Err(e) => {
                self.errors.push(e);
                return handle;
            }
        };
        self.resources.push(Declared {
            fqn: id.to_owned(),
            resource_type: R::TYPE,
            props,
            upstream,
            protected: false,
        });
        handle
    }

    /// Protect a resource: no plan may delete it, or replace it (which deletes its current
    /// copy), `destroy` included. The flag is kept in its state, so dropping its declaration
    /// does not delete it either. To lift it, deploy without this call (with the resource still
    /// declared), or run the CLI's `unprotect` command.
    pub fn protect<R: Resource>(&mut self, handle: &Handle<R>) {
        match self.resources.iter_mut().find(|r| r.fqn == handle.fqn) {
            Some(resource) => resource.protected = true,
            None => {
                self.errors.push(format!("cannot protect {:?}: it is not declared", handle.fqn))
            }
        }
    }

    /// Publish a value after deploying, e.g. a URL. It may contain [`Handle::output`] references.
    pub fn output(&mut self, name: &str, value: impl Serialize) {
        match serde_json::to_value(value) {
            Ok(value) => match self.upstream_of(&format!("output {name:?}"), &value) {
                Ok(_) => {
                    self.outputs.insert(name.to_owned(), value);
                }
                Err(e) => self.errors.push(e),
            },
            Err(e) => self.errors.push(format!("cannot encode output {name:?}: {e}")),
        }
    }

    fn upstream_of(&self, who: &str, json: &Json) -> Result<Vec<String>, String> {
        let mut upstream = BTreeSet::new();
        for Reference { fqn, .. } in references(json) {
            if !self.resources.iter().any(|r| r.fqn == fqn) {
                return Err(format!("{who} references {fqn:?}, which is not declared before it"));
            }
            upstream.insert(fqn);
        }
        Ok(upstream.into_iter().collect())
    }

    /// The resources declared so far, in order.
    pub fn resources(&self) -> &[Declared] {
        &self.resources
    }

    pub(crate) fn outputs(&self) -> &BTreeMap<String, Json> {
        &self.outputs
    }

    /// Problems found while declaring (see [`Stack::error`]).
    pub fn errors(&self) -> &[String] {
        &self.errors
    }
}

/// A declared resource, for referencing its attributes from other resources' props.
#[derive(Debug)]
pub struct Handle<R> {
    fqn: String,
    _resource: PhantomData<fn() -> R>,
}

impl<R> Clone for Handle<R> {
    fn clone(&self) -> Self {
        Self { fqn: self.fqn.clone(), _resource: PhantomData }
    }
}

impl<R: Resource> Handle<R> {
    pub fn fqn(&self) -> &str {
        &self.fqn
    }

    /// A reference to the attribute at `path` (keys and array indices joined by `.`, such as
    /// `"id"` or `"routes.0.pattern"`), for use as an [`Input`] in another resource's props.
    pub fn output<T>(&self, path: &str) -> Input<T> {
        Input::Ref(Reference {
            fqn: self.fqn.clone(),
            path: path.split('.').map(str::to_owned).collect(),
        })
    }
}
