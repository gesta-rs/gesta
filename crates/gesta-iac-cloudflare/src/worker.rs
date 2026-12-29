//! Workers: their modules, bindings, Durable Object classes and workers.dev route, through the
//! Workers API (`/workers/workers`): a Worker holds its tags and settings, and each upload is a
//! version of it, deployed by the request that posts it.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use futures_util::future::LocalBoxFuture;
use gesta_iac::{
    Cx, Detail, Diff, Evidence, Handle, Input, Listed, Nuking, Observed, Owner, Prior, Provider,
    ProviderError, Resource, Scope, Secret,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};

use crate::api::{Api, ApiError, Request, set};
use crate::classes::{
    self, ALIAS_MODULE, ClassChange, ClassRecord, ClassUpload, EXPORTS_REFUSED, Peer,
};
use crate::d1::D1Database;
use crate::queue::Queue;
use crate::r2::R2Bucket;
use crate::secrets_store::StoreSecret;

mod signals;
pub use signals::{WorkerLogs, WorkerSettings, WorkerSignal, WorkerSignalAttrs, WorkerTraces};

/// The longest script name: it is also the first label of its workers.dev host name.
pub const MAX_SCRIPT_NAME: usize = 63;

/// The content type Cloudflare expects for a module, from its file name.
pub fn content_type(name: &str) -> &'static str {
    let extension = name.rsplit_once('.').map_or("", |(_, e)| e);
    match extension {
        "js" | "mjs" => "application/javascript+module",
        "cjs" => "application/javascript",
        "wasm" => "application/wasm",
        "txt" | "html" | "sql" => "text/plain",
        "map" => "application/source-map",
        _ => "application/octet-stream",
    }
}

/// The lowercase SHA-256 fingerprint used for Worker modules and provisioning ids.
pub fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

/// Where a module's code comes from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    /// A file, with the hash of the contents it had when declared: the upload reads the file and
    /// refuses to send it if it has changed since (rebuilt after the plan, say).
    File { path: PathBuf, sha256: String },
    /// Code given inline (small hand-written modules).
    Text(String),
}

/// One module of a script. `name` is what other modules import it as (`./index_bg.wasm`
/// is imported from the module named `index_bg.wasm`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Module {
    pub name: String,
    pub content_type: String,
    pub source: Source,
}

impl Module {
    /// The file at `path`, hashed now.
    pub fn file(name: impl Into<String>, path: impl Into<PathBuf>) -> Result<Self, String> {
        let name = name.into();
        let path = path.into();
        let bytes =
            std::fs::read(&path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        Ok(Self {
            content_type: content_type(&name).to_owned(),
            name,
            source: Source::File { path, sha256: sha256_hex(&bytes) },
        })
    }

    pub fn text(name: impl Into<String>, text: impl Into<String>) -> Self {
        let name = name.into();
        Self {
            content_type: content_type(&name).to_owned(),
            name,
            source: Source::Text(text.into()),
        }
    }

    #[must_use]
    pub fn with_content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = content_type.into();
        self
    }

    fn bytes(&self) -> Result<Vec<u8>, String> {
        match &self.source {
            Source::Text(text) => Ok(text.clone().into_bytes()),
            Source::File { path, sha256 } => {
                let bytes = std::fs::read(path)
                    .map_err(|e| format!("cannot read module {}: {e}", path.display()))?;
                if &sha256_hex(&bytes) != sha256 {
                    return Err(format!(
                        "module {} changed since it was planned (was it rebuilt?); plan again",
                        path.display()
                    ));
                }
                Ok(bytes)
            }
        }
    }
}

/// Something a script can reach through its `env`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Binding {
    /// A Durable Object class: defined by this script, or by the script `script_name` names.
    DurableObjectNamespace {
        name: String,
        class_name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        script_name: Option<Input<String>>,
    },
    D1 {
        name: String,
        database_id: Input<String>,
    },
    Queue {
        name: String,
        queue_name: Input<String>,
    },
    R2 {
        name: String,
        bucket_name: Input<String>,
    },
    PlainText {
        name: String,
        text: Input<String>,
    },
    SecretText {
        name: String,
        secret: Input<Secret>,
    },
    /// A secret in the account's Secrets Store ([`StoreSecret`](crate::StoreSecret)).
    StoreSecret {
        name: String,
        store_id: Input<String>,
        secret_name: Input<String>,
        /// The immutable identity, distinct from a name which can be reused.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        secret_id: Option<Input<String>>,
        /// Optional fingerprint of the value for deployment checks, never uploaded.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value_sha256: Option<Input<String>>,
    },
    /// A [`Hyperdrive`](crate::Hyperdrive) config, by id.
    Hyperdrive {
        name: String,
        id: Input<String>,
    },
    /// A [`KvNamespace`](crate::KvNamespace), by id.
    KvNamespace {
        name: String,
        namespace_id: Input<String>,
    },
}

impl Binding {
    pub fn name(&self) -> &str {
        match self {
            Self::DurableObjectNamespace { name, .. }
            | Self::D1 { name, .. }
            | Self::Queue { name, .. }
            | Self::R2 { name, .. }
            | Self::PlainText { name, .. }
            | Self::SecretText { name, .. }
            | Self::StoreSecret { name, .. }
            | Self::Hyperdrive { name, .. }
            | Self::KvNamespace { name, .. } => name,
        }
    }

    /// The binding as the upload's metadata spells it.
    fn to_api(&self) -> Result<Json, ProviderError> {
        Ok(match self {
            Self::DurableObjectNamespace { name, class_name, script_name } => {
                let mut json = json!({
                    "type": "durable_object_namespace",
                    "name": name,
                    "class_name": class_name,
                });
                if let Some(script) = script_name {
                    set(&mut json, "script_name", json!(script.get()?));
                }
                json
            }
            Self::D1 { name, database_id } => {
                json!({ "type": "d1", "name": name, "database_id": database_id.get()? })
            }
            Self::Queue { name, queue_name } => {
                json!({ "type": "queue", "name": name, "queue_name": queue_name.get()? })
            }
            Self::R2 { name, bucket_name } => {
                json!({ "type": "r2_bucket", "name": name, "bucket_name": bucket_name.get()? })
            }
            Self::PlainText { name, text } => {
                let text = text.get().map_err(|e| ProviderError::new(e.to_string()))?;
                json!({ "type": "plain_text", "name": name, "text": text })
            }
            Self::SecretText { name, secret } => json!({
                "type": "secret_text",
                "name": name,
                "text": secret
                    .get()
                    .map_err(|e| ProviderError::new(e.to_string()))?
                    .reveal()
                    .map_err(|e| ProviderError::new(e.to_string()))?,
            }),
            Self::StoreSecret { name, store_id, secret_name, .. } => json!({
                "type": "secrets_store_secret",
                "name": name,
                "store_id": store_id.get()?,
                "secret_name": secret_name.get()?,
            }),
            Self::Hyperdrive { name, id } => {
                json!({ "type": "hyperdrive", "name": name, "id": id.get()? })
            }
            Self::KvNamespace { name, namespace_id } => json!({
                "type": "kv_namespace",
                "name": name,
                "namespace_id": namespace_id.get()?,
            }),
        })
    }
}

/// A Worker script.
///
/// Its name is derived from the stack, stage and resource id (with an instance suffix) unless
/// [`WorkerScript::name`] fixes one. The name owns the script's Durable Objects: replacing the
/// script (which only a changed fixed name does) starts them empty, and deleting it deletes
/// their data.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkerScript {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub main_module: String,
    pub modules: Vec<Module>,
    pub compatibility_date: String,
    #[serde(default)]
    pub compatibility_flags: Vec<String>,
    #[serde(default)]
    pub bindings: Vec<Binding>,
    /// Durable Object classes the script defines, stored in SQLite. They are declared on every
    /// upload (the `exports` map), so adding one is an ordinary update. Removing one is refused
    /// at plan time, as it would delete the class's data, unless a [`ClassChange`] covers it.
    #[serde(default)]
    pub durable_object_classes: Vec<String>,
    /// Renames, deletes and transfers of its classes. Each is declared once; each deploy takes
    /// its next step ([`WorkerScript::rename_class`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub class_changes: Vec<ClassChange>,
    /// Serve the script at `https://{name}.{account subdomain}.workers.dev`.
    #[serde(default)]
    pub workers_dev: bool,
    #[serde(default)]
    pub observability: bool,
    /// `None` leaves the nested log settings alone, including any destinations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logs: Option<WorkerLogs>,
    /// `None` leaves the nested trace settings alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traces: Option<WorkerTraces>,
    /// Target-owned deployment requirements. These fields stay in state, never in the upload.
    #[serde(flatten)]
    pub policy: serde_json::Map<String, Json>,
}

impl Resource for WorkerScript {
    const TYPE: &'static str = "Cloudflare.WorkerScript";
    type Attrs = WorkerScriptAttrs;
}

/// A Worker script as the account reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerScriptAttrs {
    pub name: String,
    /// Deployment evidence recorded by the Worker guard.
    #[serde(flatten)]
    pub policy: serde_json::Map<String, Json>,
    /// The Worker's id: a Worker made again under the name has another. A row written before
    /// 0.3 has none until its next upload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// The version it serves: another after every upload of its code, gesta's or anyone's. A
    /// row written before 0.3 has none until its next upload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
    /// The scripts API's mark of an upload, which 0.2 and earlier recorded. No longer read or
    /// written: a row keeps the one it has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    /// The live classes its last upload declared. Cloudflare does not report them, so a read
    /// keeps the recorded ones ([`WorkerScripts`]' `UNOBSERVED`), as it does `class_records`
    /// and `aliases`.
    #[serde(default)]
    pub durable_object_classes: Vec<String>,
    /// Entries that are not live, by class: tombstones (sent on every upload until Cloudflare
    /// reports them removable) and transfers it expects.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub class_records: BTreeMap<String, ClassRecord>,
    /// Old class names its code exports as aliases of new ones (old → new), through
    /// [`ALIAS_MODULE`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub aliases: BTreeMap<String, String>,
    /// Names of its secrets, sorted. A version's bindings are the whole set: a secret an upload
    /// leaves out is gone with it.
    #[serde(default)]
    pub secrets: Vec<String>,
    /// The workers.dev URL, if enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default)]
    pub compatibility_date: String,
    /// Sorted.
    #[serde(default)]
    pub compatibility_flags: Vec<String>,
    /// By name.
    #[serde(default)]
    pub bindings: Vec<BindingAttrs>,
    /// Sorted: gesta's markers (`gesta`, `gesta:stack:…`, `gesta:stage:…`,
    /// `gesta:fqn:…`, `gesta:instance:…`) and any others.
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub observability: bool,
    /// Observed values of the managed Workers Logs fields, for drift comparison.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logs: Option<WorkerSignalAttrs>,
    /// Observed values of the managed Workers Traces fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traces: Option<WorkerSignalAttrs>,
    #[serde(default)]
    pub workers_dev: bool,
}

/// A binding as the account reports it: what it points at, but never a secret's value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindingAttrs {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    /// The class, database id, queue or bucket name, var text, or `store_id/secret_name`; none
    /// for a secret, or a kind of binding gesta does not make.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

impl BindingAttrs {
    /// The binding an upload or a version read describes. A read names a D1 database by `id`
    /// as well as by `database_id`, which is what uploads say.
    fn of(json: &Json) -> Option<Self> {
        let field = |key: &str| json.get(key).and_then(Json::as_str).map(str::to_owned);
        let kind = field("type")?;
        let target = match kind.as_str() {
            "durable_object_namespace" => match field("script_name") {
                Some(script) => field("class_name").map(|class| format!("{script}/{class}")),
                None => field("class_name"),
            },
            "d1" => field("id").or_else(|| field("database_id")),
            "queue" => field("queue_name"),
            "r2_bucket" => field("bucket_name"),
            "hyperdrive" => field("id"),
            "kv_namespace" => field("namespace_id"),
            "plain_text" => field("text"),
            "secrets_store_secret" => {
                field("store_id").zip(field("secret_name")).map(|(s, n)| format!("{s}/{n}"))
            }
            _ => None,
        };
        Some(Self { name: field("name")?, kind, target })
    }

    /// The bindings `json` lists, by name.
    fn all(json: &[Json]) -> Vec<Self> {
        let mut bindings: Vec<Self> = json.iter().filter_map(Self::of).collect();
        bindings.sort_by(|a, b| a.name.cmp(&b.name));
        bindings
    }
}

impl WorkerScript {
    /// A script whose main module is `main`.
    pub fn new(main: Module, compatibility_date: impl Into<String>) -> Self {
        Self {
            name: None,
            main_module: main.name.clone(),
            modules: vec![main],
            compatibility_date: compatibility_date.into(),
            compatibility_flags: Vec::new(),
            bindings: Vec::new(),
            durable_object_classes: Vec::new(),
            class_changes: Vec::new(),
            workers_dev: false,
            observability: true,
            logs: None,
            traces: None,
            policy: Default::default(),
        }
    }

    /// A fixed script name, instead of one derived from the stack, stage and id.
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    #[must_use]
    pub fn module(mut self, module: Module) -> Self {
        self.modules.push(module);
        self
    }

    #[must_use]
    pub fn compatibility_flag(mut self, flag: impl Into<String>) -> Self {
        self.compatibility_flags.push(flag.into());
        self
    }

    /// A Durable Object class this script defines, bound as `binding`.
    #[must_use]
    pub fn durable_object(
        mut self,
        binding: impl Into<String>,
        class_name: impl Into<String>,
    ) -> Self {
        let class_name = class_name.into();
        if !self.durable_object_classes.contains(&class_name) {
            self.durable_object_classes.push(class_name.clone());
        }
        self.bindings.push(Binding::DurableObjectNamespace {
            name: binding.into(),
            class_name,
            script_name: None,
        });
        self
    }

    /// Bind `class_name`, a Durable Object class the Worker `host` defines. `host` deploys
    /// first: the binding names it by its `name` attribute.
    #[must_use]
    pub fn durable_object_in(
        mut self,
        binding: impl Into<String>,
        class_name: impl Into<String>,
        host: &Handle<WorkerScript>,
    ) -> Self {
        self.bindings.push(Binding::DurableObjectNamespace {
            name: binding.into(),
            class_name: class_name.into(),
            script_name: Some(host.output("name")),
        });
        self
    }

    fn declare(&mut self, class: &str) {
        if !self.durable_object_classes.iter().any(|c| c == class) {
            self.durable_object_classes.push(class.to_owned());
        }
    }

    /// Rename the class `from` to `to` in one upload, keeping its objects. The code must define
    /// `to` and no longer `from`; bindings name `to`. Running code that still uses `from` fails
    /// until the new version is live: [`WorkerScript::rename_class_aliased`] avoids that.
    /// Declares `to` if it is not declared.
    #[must_use]
    pub fn rename_class(mut self, from: impl Into<String>, to: impl Into<String>) -> Self {
        let (from, to) = (from.into(), to.into());
        self.declare(&to);
        self.class_changes.push(ClassChange::Rename { from, to, alias: false });
        self
    }

    /// Rename the class `from` to `to`, keeping its objects, in three deploys of the same
    /// program: gesta exports `to` under the old name too ([`ALIAS_MODULE`]), then renames, then
    /// drops the alias. The main module must have a default export. Declares `to` if it is not
    /// declared.
    #[must_use]
    pub fn rename_class_aliased(mut self, from: impl Into<String>, to: impl Into<String>) -> Self {
        let (from, to) = (from.into(), to.into());
        self.declare(&to);
        self.class_changes.push(ClassChange::Rename { from, to, alias: true });
        self
    }

    /// Delete the class `class` and every object of it, for good. The code must no longer
    /// define it, and no other Worker may bind it. The plan marks the step as deleting data;
    /// a protected Worker refuses it.
    #[must_use]
    pub fn delete_class(mut self, class: impl Into<String>) -> Self {
        self.class_changes.push(ClassChange::Delete { class: class.into() });
        self
    }

    /// Give the class `class`, with its objects, to the Worker `target`, which declares
    /// [`WorkerScript::receive_class`] for it: `target` expects it, this Worker commits, then
    /// `target` binds it, a step per deploy. This Worker keeps the class declared until its code
    /// no longer defines it; its own bindings of the class follow it to `target`.
    #[must_use]
    pub fn transfer_class(
        mut self,
        class: impl Into<String>,
        target: &Handle<WorkerScript>,
    ) -> Self {
        self.class_changes
            .push(ClassChange::Transfer { class: class.into(), to: Peer::of(target) });
        self
    }

    /// Take the class `class`, with its objects, from the Worker `source`, which declares
    /// [`WorkerScript::transfer_class`] for it, and bind it as `binding` once it arrives. `source`
    /// may be declared later in the program ([`Stack::handle`](gesta_iac::Stack::handle)).
    #[must_use]
    pub fn receive_class(
        mut self,
        binding: impl Into<String>,
        class: impl Into<String>,
        source: &Handle<WorkerScript>,
    ) -> Self {
        let class = class.into();
        self = self.durable_object(binding, class.clone());
        self.class_changes.push(ClassChange::Receive { class, from: Peer::of(source) });
        self
    }

    /// The props with what peers recorded left out, for comparing.
    fn without_peers(&self) -> Self {
        let mut props = self.clone();
        for change in &mut props.class_changes {
            match change {
                ClassChange::Transfer { to: peer, .. }
                | ClassChange::Receive { from: peer, .. } => {
                    *peer = peer.blank();
                }
                ClassChange::Rename { .. } | ClassChange::Delete { .. } => {}
            }
        }
        props
    }

    #[must_use]
    pub fn d1(mut self, binding: impl Into<String>, database: &Handle<D1Database>) -> Self {
        self.bindings
            .push(Binding::D1 { name: binding.into(), database_id: database.output("id") });
        self
    }

    #[must_use]
    pub fn queue(mut self, binding: impl Into<String>, queue: &Handle<Queue>) -> Self {
        self.bindings
            .push(Binding::Queue { name: binding.into(), queue_name: queue.output("name") });
        self
    }

    #[must_use]
    pub fn r2(mut self, binding: impl Into<String>, bucket: &Handle<R2Bucket>) -> Self {
        self.bindings
            .push(Binding::R2 { name: binding.into(), bucket_name: bucket.output("name") });
        self
    }

    /// Bind a [`Hyperdrive`](crate::Hyperdrive) config by its stable id.
    #[must_use]
    pub fn hyperdrive(
        mut self,
        binding: impl Into<String>,
        config: &Handle<crate::Hyperdrive>,
    ) -> Self {
        self.bindings.push(Binding::Hyperdrive { name: binding.into(), id: config.output("id") });
        self
    }

    /// Bind a [`KvNamespace`](crate::KvNamespace). The binding names the namespace by id, which
    /// a rename keeps, so a new title leaves the Worker alone.
    #[must_use]
    pub fn kv(
        mut self,
        binding: impl Into<String>,
        namespace: &Handle<crate::KvNamespace>,
    ) -> Self {
        self.bindings.push(Binding::KvNamespace {
            name: binding.into(),
            namespace_id: namespace.output("id"),
        });
        self
    }

    /// Bind a secret from the account's Secrets Store.
    #[must_use]
    pub fn store_secret(
        mut self,
        binding: impl Into<String>,
        secret: &Handle<StoreSecret>,
    ) -> Self {
        self.bindings.push(Binding::StoreSecret {
            name: binding.into(),
            store_id: secret.output("store_id"),
            secret_name: secret.output("name"),
            secret_id: Some(secret.output("id")),
            value_sha256: None,
        });
        self
    }

    /// Bind a text: a value, or a reference such as another stage's output
    /// ([`Stack::reference`](gesta_iac::Stack::reference)).
    #[must_use]
    pub fn var(mut self, binding: impl Into<String>, text: impl Into<Input<String>>) -> Self {
        self.bindings.push(Binding::PlainText { name: binding.into(), text: text.into() });
        self
    }

    /// Bind a secret as a Worker secret: a value, or a reference such as another stage's
    /// secret output.
    #[must_use]
    pub fn secret(mut self, binding: impl Into<String>, secret: impl Into<Input<Secret>>) -> Self {
        self.bindings.push(Binding::SecretText { name: binding.into(), secret: secret.into() });
        self
    }

    #[must_use]
    pub fn workers_dev(mut self, enabled: bool) -> Self {
        self.workers_dev = enabled;
        self
    }

    /// Set the legacy Workers Logs switch (default `true`). Does not manage nested fields.
    #[must_use]
    pub fn observability(mut self, enabled: bool) -> Self {
        self.observability = enabled;
        self
    }

    /// Manage Workers Logs enablement and the specified fields only.
    #[must_use]
    pub fn logs(mut self, logs: WorkerLogs) -> Self {
        self.logs = Some(logs);
        self
    }

    /// Manage Workers Traces enablement and the specified fields only.
    #[must_use]
    pub fn traces(mut self, traces: WorkerTraces) -> Self {
        self.traces = Some(traces);
        self
    }
}

fn sorted(items: &[String]) -> Vec<String> {
    let mut items = items.to_vec();
    items.sort();
    items
}

/// A target can require checks before a deployment and record evidence in the same Worker row.
/// Called only for Workers carrying target fields. The provider owns all account writes.
pub trait WorkerGuard {
    /// Validate the desired inputs, deferring references only while planning.
    fn validate(&self, script: &WorkerScript, resolved: bool) -> Result<(), String>;

    /// Override the legacy logs default on a new empty Worker only. Never applied on adoption.
    fn initial_logs(&self) -> Option<bool> {
        None
    }

    /// Inspect live settings and the result of merging the declaration. On drift inspection
    /// and confirmation both arguments are the settings the account actually reported.
    fn check_settings(
        &self,
        _observed: &WorkerSettings,
        _effective: &WorkerSettings,
    ) -> Result<(), ProviderError> {
        Ok(())
    }

    /// Validate one stored copy and any transition from it. Only an update with a successful
    /// baseline will pass this copy to `prepare` for a live check.
    fn transition(
        &self,
        stored: &WorkerScript,
        attrs: Option<&WorkerScriptAttrs>,
        desired: Option<&WorkerScript>,
        resolved: bool,
        baseline: bool,
    ) -> Result<(), String>;

    /// Check the claimed Worker before uploading a version.
    fn prepare<'a>(
        &'a self,
        deployment: WorkerDeployment<'a>,
    ) -> LocalBoxFuture<'a, Result<WorkerApproval, ProviderError>>;

    /// Refresh the target's evidence from a serving version, on read and after upload.
    fn observe(
        &self,
        script: &WorkerScript,
        policy: &mut serde_json::Map<String, Json>,
        settings: &Json,
        live_classes: &[String],
    ) -> Result<(), ProviderError>;
}

/// The inputs, class plan and account observations a guard can inspect.
#[non_exhaustive]
pub struct WorkerDeployment<'a> {
    pub cx: &'a Cx,
    pub script: &'a WorkerScript,
    pub prior: Option<&'a Prior<'a, WorkerScript>>,
    pub settings: Option<&'a Json>,
    pub classes: &'a ClassUpload,
    pub name: &'a str,
    pub workers_dev: bool,
    provider: &'a WorkerScripts,
}

impl WorkerDeployment<'_> {
    /// Resolve the current endpoint from the account, not from user-supplied props.
    pub async fn url(&self) -> Result<String, ProviderError> {
        if !self.workers_dev {
            return Err(ProviderError::new("the Worker has no active workers.dev route"));
        }
        Ok(self.provider.url(self.name).await?)
    }

    /// Check a name against its immutable Secrets Store id without reading its value.
    pub async fn secret_matches(&self, store: &str, id: &str, name: &str) -> bool {
        let request = Request::get(format!("/secrets_store/stores/{store}/secrets/{id}"));
        self.provider.api.call(&request).await.is_ok_and(|resource| {
            resource.get("id").and_then(Json::as_str) == Some(id)
                && resource.get("name").and_then(Json::as_str) == Some(name)
        })
    }
}

/// Extra plain-text bindings and evidence for one approved upload.
#[derive(Default)]
pub struct WorkerApproval {
    pub bindings: Vec<(String, String)>,
    pub policy: serde_json::Map<String, Json>,
    /// Require a new approval rather than retrying this upload automatically.
    pub single_use: bool,
}

/// Creates, updates and deletes [`WorkerScript`]s.
#[derive(Clone, Debug)]
pub struct WorkerScripts {
    pub api: Api,
}

/// An upload binding a KV namespace Cloudflare does not know (yet).
const KV_NAMESPACE_UNKNOWN: u32 = 10041;
/// No Worker of this name or id.
const WORKER_UNKNOWN: u32 = 10007;
/// A create under a name a Worker already has.
const NAME_TAKEN: u32 = 10040;
/// A delete of a Worker a queue still names as its consumer.
const CONSUMES_A_QUEUE: u32 = 10064;

/// A Worker as the Workers API reports it, with the version it serves.
struct Seen {
    name: String,
    id: Option<String>,
    tags: Vec<String>,
    worker: Json,
    workers_dev: bool,
    /// Whether each version has a preview URL on workers.dev. Anything but `false` counts as on.
    previews: bool,
    /// The version its latest deployment serves: none for a Worker made and never uploaded to.
    version_id: Option<String>,
    /// That version, which holds its bindings and compatibility settings; `null` without one.
    version: Json,
    /// Whose its tags say it is.
    owner: Owner,
}

impl Seen {
    /// A Worker as a read, a create or a `PATCH` answers it, serving `version`.
    fn of(cx: &Cx, name: &str, worker: Json, version: Option<(String, Json)>) -> Self {
        let tags = strings(&worker, "tags");
        let (version_id, version) = match version {
            Some((id, version)) => (Some(id), version),
            None => (None, Json::Null),
        };
        Self {
            name: name.to_owned(),
            id: worker.get("id").and_then(Json::as_str).map(str::to_owned),
            owner: owner_of(cx.stack(), cx.stage(), cx.fqn(), &tags),
            tags,
            workers_dev: worker.pointer("/subdomain/enabled") == Some(&Json::Bool(true)),
            previews: previews(&worker),
            worker,
            version_id,
            version,
        }
    }

    /// The version it serves, for what reads a Worker's bindings: none before its first.
    fn serving(&self) -> Option<&Json> {
        self.version_id.as_ref().map(|_| &self.version)
    }
}

/// Whether a Worker has preview URLs. Only an explicit `false` says it has none: a Worker
/// that does not say is treated as having them, and they are turned off.
fn previews(worker: &Json) -> bool {
    worker.pointer("/subdomain/previews_enabled") != Some(&Json::Bool(false))
}

fn unknown(e: &ApiError) -> bool {
    e.is_not_found() || e.has_code(WORKER_UNKNOWN)
}

/// The version `id` of the Worker `name`: none if either is gone.
async fn version_of(api: &Api, name: &str, id: &str) -> Result<Option<Json>, ApiError> {
    match api.call(&Request::get(format!("/workers/workers/{name}/versions/{id}"))).await {
        Ok(version) => Ok(Some(version)),
        Err(e) if unknown(&e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The version the Worker `name` serves, by its latest deployment: its id and what it holds.
/// None for a Worker with no version, or no Worker. Of a deployment split between versions,
/// the one with the largest share.
pub async fn serving(api: &Api, name: &str) -> Result<Option<(String, Json)>, ApiError> {
    let request = Request::get(format!("/workers/scripts/{name}/deployments"));
    let deployments = match api.call(&request).await {
        Ok(deployments) => deployments,
        Err(e) if unknown(&e) => return Ok(None),
        Err(e) => return Err(e),
    };
    let Some(id) = served(&deployments) else { return Ok(None) };
    Ok(version_of(api, name, id).await?.map(|version| (id.to_owned(), version)))
}

/// The version a Worker's deployments say it serves: of the latest deployment, which is listed
/// first, the version with the largest share (the first of equals).
fn served(deployments: &Json) -> Option<&str> {
    let versions = deployments.pointer("/deployments/0/versions")?.as_array()?;
    let share = |v: &Json| v.get("percentage").and_then(Json::as_f64).unwrap_or(0.0);
    let mut most: Option<&Json> = None;
    for version in versions {
        if most.is_none_or(|m| share(version) > share(m)) {
            most = Some(version);
        }
    }
    most?.get("version_id")?.as_str()
}

/// A Worker whose ownership was checked before a destructive operation.
pub struct OwnedWorker<'a> {
    scripts: &'a WorkerScripts,
    name: &'a str,
    stack: &'a str,
    stage: &'a str,
    fqn: &'a str,
    id: String,
}

impl OwnedWorker<'_> {
    /// Check the tags and immutable id again before deleting the Worker and all its data.
    /// Do not run concurrent deployments or deletes. Cloudflare deletes by name.
    pub async fn delete(self) -> Result<(), ProviderError> {
        let Some(current) = self.scripts.owned(self.name, self.stack, self.stage, self.fqn).await?
        else {
            return Ok(());
        };
        if self.id != current.id {
            return Err(ProviderError::new("the Worker was replaced; refusing to delete it"));
        }
        self.scripts.api.send_once(&delete_request(self.name)).await?;
        Ok(())
    }
}

impl WorkerScripts {
    fn guard(
        &self,
        script: &WorkerScript,
        attrs: Option<&WorkerScriptAttrs>,
    ) -> Result<Option<&dyn WorkerGuard>, String> {
        if script.policy.is_empty() && attrs.is_none_or(|a| a.policy.is_empty()) {
            return Ok(None);
        }
        self.api.guard.as_deref().map(Some).ok_or_else(|| {
            "this Worker requires a deployment guard; install it before managing the Worker".into()
        })
    }

    fn check_copy(
        &self,
        stored: &WorkerScript,
        attrs: Option<&WorkerScriptAttrs>,
        desired: Option<&WorkerScript>,
        resolved: bool,
        baseline: bool,
    ) -> Result<(), String> {
        if let Some(guard) = self.guard(stored, attrs)? {
            if desired.is_some_and(|script| script.policy.is_empty()) {
                return Err("cannot remove a Worker's deployment guard".into());
            }
            guard.transition(stored, attrs, desired, resolved, baseline)?;
        }
        Ok(())
    }

    fn check_plan(&self, view: &gesta_iac::Preflight<'_, WorkerScript>) -> Result<(), String> {
        if let Some(script) = view.desired {
            script.validate_signals()?;
            if let Some(guard) = self.guard(script, None)? {
                guard.validate(script, view.resolved)?;
            }
        }
        let check = |props: &Json, attrs: Option<&Json>, baseline| {
            let props =
                WorkerScript::deserialize(props).map_err(|_| "invalid stored Worker props")?;
            let attrs = attrs
                .map(WorkerScriptAttrs::deserialize)
                .transpose()
                .map_err(|_| "invalid stored Worker attrs")?;
            self.check_copy(&props, attrs.as_ref(), view.desired, view.resolved, baseline)
        };
        if let Some(row) = view.row {
            let update = matches!(view.operation, gesta_iac::Action::Update);
            if let Some(prior) = &row.prior {
                check(&prior.props, Some(&prior.attrs), update)?;
            }
            check(&row.props, row.attrs.as_ref(), update && row.prior.is_none())?;
            for old in &row.old {
                check(&old.props, old.attrs.as_ref(), false)?;
            }
        }
        if let Some((props, attrs)) = view.listed {
            check(props, Some(attrs), false)?;
        }
        Ok(())
    }

    /// Find a Worker, refusing one with another resource's ownership markers. Workers deployed
    /// before resource tags were introduced must still match the stack and stage.
    pub async fn owned<'a>(
        &'a self,
        name: &'a str,
        stack: &'a str,
        stage: &'a str,
        fqn: &'a str,
    ) -> Result<Option<OwnedWorker<'a>>, ProviderError> {
        let worker = match self.api.call(&Request::get(format!("/workers/workers/{name}"))).await {
            Ok(worker) => worker,
            Err(e) if unknown(&e) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if !matches!(owner_of(stack, stage, fqn, &strings(&worker, "tags")), Owner::Ours) {
            return Err(ProviderError::new(format!(
                "the Worker {name} is not owned by {stack}/{stage} {fqn}"
            )));
        }
        let id = worker
            .get("id")
            .and_then(Json::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| ProviderError::new("Cloudflare did not report the Worker id"))?;
        Ok(Some(OwnedWorker { scripts: self, name, stack, stage, fqn, id: id.to_owned() }))
    }

    /// Post a version, retrying while a just-created D1 database, queue, R2 bucket or KV
    /// namespace it binds is not visible yet.
    async fn upload(&self, request: &Request, binds_resources: bool) -> Result<Json, ApiError> {
        let mut attempt = 0;
        loop {
            match self.api.call(request).await {
                Err(e)
                    if binds_resources
                        && !e.has_code(EXPORTS_REFUSED)
                        && attempt < 10
                        && (400..500).contains(&e.status)
                        && (e.mentions("not found")
                            || e.mentions("does not exist")
                            || e.has_code(KV_NAMESPACE_UNKNOWN)) =>
                {
                    attempt += 1;
                    self.api.pause(Duration::from_secs(2)).await;
                }
                other => return other,
            }
        }
    }

    /// The Worker `name` and the version it serves: none if there is no Worker `name`.
    async fn seen(&self, cx: &Cx, name: &str) -> Result<Option<Seen>, ApiError> {
        let worker = match self.api.call(&Request::get(format!("/workers/workers/{name}"))).await {
            Ok(worker) => worker,
            Err(e) if unknown(&e) => return Ok(None),
            Err(e) => return Err(e),
        };
        let version = serving(&self.api, name).await?;
        Ok(Some(Seen::of(cx, name, worker, version)))
    }

    /// The Worker under the name `props` (or `attrs`) gives it, and whose its tags say it is.
    async fn observe(
        &self,
        cx: &Cx,
        props: &WorkerScript,
        attrs: Option<&WorkerScriptAttrs>,
    ) -> Result<Option<Seen>, ApiError> {
        let derived = props.name.is_none();
        if attrs.is_none() && derived && cx.fresh() {
            return Ok(None);
        }
        let name = attrs
            .map(|a| a.name.clone())
            .or_else(|| props.name.clone())
            .unwrap_or_else(|| cx.physical_name(MAX_SCRIPT_NAME));
        self.seen(cx, &name).await
    }

    /// Make the Worker `name`, with the tags that mark it as this resource's. A name already
    /// taken is a create whose answer was lost, or a Worker made since the read: it is read,
    /// and claimed like any Worker found under the name.
    async fn create(
        &self,
        cx: &Cx,
        name: &str,
        news: &WorkerScript,
    ) -> Result<Seen, ProviderError> {
        let mut settings = json!({});
        let guard = self.guard(news, None).map_err(ProviderError::new)?;
        if let Some(enabled) = guard.and_then(WorkerGuard::initial_logs) {
            set(&mut settings, "logs", json!({ "enabled": enabled }));
        }
        news.settings(&mut settings)?;
        let body = json!({ "name": name, "tags": tags(cx), "observability": settings });
        match self.api.call(&Request::post("/workers/workers", body)).await {
            Ok(worker) => Ok(Seen::of(cx, name, worker, None)),
            Err(e) if e.has_code(NAME_TAKEN) => {
                let seen = self.seen(cx, name).await?.ok_or(e)?;
                cx.claim(&format!("Worker {name}"), &seen.owner)?;
                Ok(seen)
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn current(
        &self,
        base: &str,
        seen: &Seen,
        tags: &[String],
    ) -> Result<Json, ProviderError> {
        let worker = self.api.call(&Request::get(base)).await?;
        if seen.id.as_deref().is_none_or(str::is_empty)
            || worker.get("id").and_then(Json::as_str) != seen.id.as_deref()
            || sorted(&strings(&worker, "tags")) != sorted(tags)
        {
            return Err(ProviderError::new("Worker identity or tags changed; inspect and retry"));
        }
        Ok(worker)
    }

    /// Confirm an update from the Worker itself, not the PATCH response or version metadata.
    async fn confirm_settings(
        &self,
        base: &str,
        seen: &Seen,
        expected: &WorkerSettings,
        guard: Option<&dyn WorkerGuard>,
        tags: &[String],
    ) -> Result<(), ProviderError> {
        let actual = WorkerSettings::read(&self.current(base, seen, tags).await?)?;
        if let Some(guard) = guard {
            guard.check_settings(&actual, &actual)?;
        }
        if actual != *expected {
            return Err(ProviderError::new(
                "Worker observability settings changed; inspect and retry",
            ));
        }
        Ok(())
    }

    async fn url(&self, name: &str) -> Result<String, ApiError> {
        let subdomain = self.api.workers_subdomain().await?;
        Ok(format!("https://{name}.{subdomain}.workers.dev"))
    }
}

/// The strings in `json[field]`.
fn strings(json: &Json, field: &str) -> Vec<String> {
    let items = json.get(field).and_then(Json::as_array).into_iter().flatten();
    items.filter_map(Json::as_str).map(str::to_owned).collect()
}

/// The tags a Worker is made with: they mark it as this stack, stage, resource and copy's.
/// Tags cannot hold `,` or `&`, and stack, stage and fqn segments cannot either.
fn tags(cx: &Cx) -> Vec<String> {
    vec![
        "gesta".to_owned(),
        format!("gesta:stack:{}", cx.stack()),
        format!("gesta:stage:{}", cx.stage()),
        format!("gesta:fqn:{}", cx.fqn()),
        format!("gesta:instance:{}", cx.instance_id()),
    ]
}

/// The account's Workers whose `gesta:stack:` and `gesta:stage:` tags name `scope`, as the
/// Workers API lists them: each with its `name`, `id` and `tags`.
async fn tagged_scripts(api: &Api, scope: &Scope<'_>) -> Result<Vec<Json>, ApiError> {
    let stack = format!("gesta:stack:{}", scope.stack);
    let stage = format!("gesta:stage:{}", scope.stage);
    let scripts = api.list(&Request::get("/workers/workers")).await?;
    Ok(scripts
        .into_iter()
        .filter(|s| {
            let tags = strings(s, "tags");
            tags.contains(&stack) && tags.contains(&stage)
        })
        .collect())
}

/// The names of the stage's Workers, by their tags.
pub(crate) async fn tagged_names(api: &Api, scope: &Scope<'_>) -> Result<Vec<String>, ApiError> {
    let workers = tagged_scripts(api, scope).await?;
    Ok(workers.iter().filter_map(|w| Some(w.get("name")?.as_str()?.to_owned())).collect())
}

/// Whose a script is, by its tags: this resource's when they name its stack and stage, and its
/// fqn or none (scripts deployed before fqn tags); someone else's when they name another.
fn owner_of(
    expected_stack: &str,
    expected_stage: &str,
    expected_fqn: &str,
    tags: &[String],
) -> Owner {
    let tag = |prefix: &str| {
        let mut values = tags.iter().filter_map(|t| t.strip_prefix(prefix));
        let first = values.next()?;
        Some(if values.any(|v| v != first) { "?" } else { first })
    };
    let (stack, stage, fqn) = (tag("gesta:stack:"), tag("gesta:stage:"), tag("gesta:fqn:"));
    if stack.is_none() && stage.is_none() && fqn.is_none() {
        return Owner::Unmarked;
    }
    if stack == Some(expected_stack)
        && stage == Some(expected_stage)
        && fqn.is_none_or(|f| f == expected_fqn)
    {
        return Owner::Ours;
    }
    let stage = format!("{}/{}", stack.unwrap_or("?"), stage.unwrap_or("?"));
    Owner::Other(match fqn {
        Some(fqn) => format!("{stage} {fqn}"),
        None => stage,
    })
}

impl Provider<WorkerScript> for WorkerScripts {
    const STABLE_ATTRS: &'static [&'static str] = &["name"];
    const UNOBSERVED: &'static [&'static str] = &[
        "durable_object_classes",
        "class_records",
        "aliases",
        "vault_epoch",
        "vault_model",
        "etag",
    ];
    /// After the consumers that run it, before what it binds.
    const NUKE_RANK: Option<u8> = Some(1);

    fn preflight(&self, view: &gesta_iac::Preflight<'_, WorkerScript>) -> Option<String> {
        self.check_plan(view).err()
    }

    /// Workers whose tags name the stage: gesta has tagged every Worker it made.
    async fn list(&self, scope: &Scope<'_>) -> Result<Vec<Listed<WorkerScript>>, ProviderError> {
        let scripts = tagged_scripts(&self.api, scope).await?;
        Ok(scripts
            .iter()
            .filter_map(|s| {
                let name = s.get("name")?.as_str()?.to_owned();
                let props = WorkerScript {
                    name: Some(name.clone()),
                    main_module: String::new(),
                    modules: Vec::new(),
                    compatibility_date: String::new(),
                    compatibility_flags: Vec::new(),
                    bindings: Vec::new(),
                    durable_object_classes: Vec::new(),
                    class_changes: Vec::new(),
                    workers_dev: false,
                    observability: false,
                    logs: None,
                    traces: None,
                    policy: Default::default(),
                };
                let attrs = WorkerScriptAttrs {
                    id: s.get("id").and_then(Json::as_str).map(str::to_owned),
                    version_id: None,
                    etag: None,
                    policy: Default::default(),
                    durable_object_classes: Vec::new(),
                    class_records: BTreeMap::new(),
                    aliases: BTreeMap::new(),
                    secrets: Vec::new(),
                    url: None,
                    compatibility_date: String::new(),
                    compatibility_flags: Vec::new(),
                    bindings: Vec::new(),
                    tags: sorted(&strings(s, "tags")),
                    observability: false,
                    logs: None,
                    traces: None,
                    workers_dev: false,
                    name,
                };
                Some(Listed::new(props, attrs, Evidence::Tags))
            })
            .collect())
    }

    /// Deleting a Worker deletes its Durable Object namespaces and their data: the note names
    /// them.
    async fn nuking(
        &self,
        _scope: &Scope<'_>,
        props: WorkerScript,
        attrs: &WorkerScriptAttrs,
    ) -> Result<Nuking<WorkerScript>, ProviderError> {
        let namespaces =
            self.api.list(&Request::get("/workers/durable_objects/namespaces")).await?;
        let mut classes: Vec<&str> = namespaces
            .iter()
            .filter(|n| n.get("script").and_then(Json::as_str) == Some(attrs.name.as_str()))
            .filter_map(|n| n.get("class")?.as_str())
            .collect();
        classes.sort_unstable();
        Ok(match classes.as_slice() {
            [] => Nuking::delete(props),
            [class] => Nuking::delete(props)
                .note(format!("with Durable Object namespace {class} (its data)")),
            many => Nuking::delete(props)
                .note(format!("with Durable Object namespaces {} (their data)", many.join(", "))),
        })
    }

    /// The Worker by its recorded or declared name: its tags and settings, and the bindings
    /// and compatibility settings of the version it serves.
    async fn read(
        &self,
        cx: &Cx,
        props: &WorkerScript,
        attrs: Option<&WorkerScriptAttrs>,
    ) -> Result<Observed<WorkerScriptAttrs>, ProviderError> {
        self.check_copy(props, attrs, None, false, false).map_err(ProviderError::new)?;
        let Some(mut seen) = self.observe(cx, props, attrs).await? else {
            return Ok(Observed::Gone);
        };
        let bindings =
            seen.version.get("bindings").and_then(Json::as_array).cloned().unwrap_or_default();
        let secrets = bindings
            .iter()
            .filter(|b| b.get("type").and_then(Json::as_str) == Some("secret_text"))
            .filter_map(|b| b.get("name")?.as_str())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let mut observed = BindingAttrs::all(&bindings);
        // A binding to one of its own classes names no other script.
        let own = format!("{}/", seen.name);
        for binding in observed.iter_mut().filter(|b| b.kind == "durable_object_namespace") {
            if let Some(class) = binding.target.as_deref().and_then(|t| t.strip_prefix(&own)) {
                binding.target = Some(class.to_owned());
            }
        }
        let settings = WorkerSettings::read(&seen.worker)?;
        let (logs, traces) = settings.managed(props);
        let mut policy = attrs.map(|a| a.policy.clone()).unwrap_or_default();
        if let Some(guard) = self.guard(props, attrs).map_err(ProviderError::new)? {
            if attrs.is_some() {
                guard.check_settings(&settings, &settings)?;
            } else {
                // A create probe can adopt an unsafe Worker with an explicit disable.
                guard.check_settings(&settings, &props.effective(&mut seen.worker, &settings)?)?;
            }
            let live = attrs.map_or(&[][..], |a| a.durable_object_classes.as_slice());
            guard.observe(props, &mut policy, &seen.version, live)?;
        }
        let found = WorkerScriptAttrs {
            id: seen.id.clone(),
            version_id: seen.version_id.clone(),
            etag: attrs.and_then(|a| a.etag.clone()),
            policy,
            durable_object_classes: attrs
                .map(|a| a.durable_object_classes.clone())
                .unwrap_or_default(),
            class_records: attrs.map(|a| a.class_records.clone()).unwrap_or_default(),
            aliases: attrs.map(|a| a.aliases.clone()).unwrap_or_default(),
            secrets: sorted(&secrets),
            url: if seen.workers_dev { Some(self.url(&seen.name).await?) } else { None },
            compatibility_date: seen
                .version
                .get("compatibility_date")
                .and_then(Json::as_str)
                .unwrap_or_default()
                .to_owned(),
            compatibility_flags: sorted(&strings(&seen.version, "compatibility_flags")),
            bindings: observed,
            tags: sorted(&seen.tags),
            observability: settings.enabled,
            logs,
            traces,
            workers_dev: seen.workers_dev,
            name: seen.name,
        };
        Ok(Observed::Found { attrs: found, owner: seen.owner })
    }

    /// An update when the props changed (what peers recorded aside), or when a class change has
    /// a step due.
    fn diff(
        &self,
        news: &WorkerScript,
        olds: &WorkerScript,
        attrs: Option<&WorkerScriptAttrs>,
    ) -> Diff {
        if news.name != olds.name {
            return Diff::Replace { delete_first: false };
        }
        match Diff::of(&news.without_peers(), &olds.without_peers()) {
            Diff::Noop if classes::plan(news, attrs).due => Diff::Update,
            diff => diff,
        }
    }

    /// What its class changes do: each step, each wait, and each change that is done.
    fn details(
        &self,
        news: &WorkerScript,
        _olds: Option<&WorkerScript>,
        attrs: Option<&WorkerScriptAttrs>,
    ) -> Vec<Detail> {
        let mut details = classes::plan(news, attrs).details;
        news.signal_details(attrs, &mut details);
        details
    }

    fn refuse(
        &self,
        news: &WorkerScript,
        olds: &WorkerScript,
        attrs: Option<&WorkerScriptAttrs>,
    ) -> Option<String> {
        let refused = classes::plan(news, attrs).refused;
        if !refused.is_empty() {
            return Some(refused.join("; "));
        }
        self.check_copy(olds, attrs, Some(news), false, true).err()
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &WorkerScript,
        prior: Option<Prior<'_, WorkerScript>>,
    ) -> Result<WorkerScriptAttrs, ProviderError> {
        news.validate_signals().map_err(ProviderError::new)?;
        let guard = self.guard(news, None).map_err(ProviderError::new)?;
        if let Some(guard) = guard {
            guard.validate(news, true).map_err(ProviderError::new)?;
        }
        if let Some(prior) = &prior {
            self.check_copy(prior.props, Some(prior.attrs), Some(news), true, true)
                .map_err(ProviderError::new)?;
        }
        let name = news.name.clone().unwrap_or_else(|| cx.physical_name(MAX_SCRIPT_NAME));
        let base = format!("/workers/workers/{name}");

        let classes = classes::plan(news, prior.as_ref().map(|p| p.attrs));
        if !classes.refused.is_empty() {
            return Err(ProviderError::new(classes.refused.join("; ")));
        }

        // Observe what is under the name, and whose it is, before writing to it.
        let observed = self.observe(cx, news, prior.as_ref().map(|p| p.attrs)).await?;
        if let Some(seen) = &observed {
            cx.claim(&format!("Worker {name}"), &seen.owner)?;
        }

        // Ensure the Worker exists, marked as this resource's before it has any code.
        let mut seen = match observed {
            Some(seen) => seen,
            None => self.create(cx, &name, news).await?,
        };
        let approval = match guard {
            Some(guard) => {
                let observed = WorkerSettings::read(&seen.worker)?;
                guard.check_settings(&observed, &news.effective(&mut seen.worker, &observed)?)?;
                guard
                    .prepare(WorkerDeployment {
                        cx,
                        script: news,
                        prior: prior.as_ref(),
                        settings: seen.serving(),
                        classes: &classes,
                        name: &name,
                        workers_dev: seen.workers_dev,
                        provider: self,
                    })
                    .await?
            }
            None => WorkerApproval::default(),
        };
        // Approval can itself do I/O. Merge against a fresh copy after claim, never the plan
        // or the observation from before approval.
        let mut worker = self.current(&base, &seen, &seen.tags).await?;
        let observed = WorkerSettings::read(&worker)?;
        let effective = news.effective(&mut worker, &observed)?;
        if let Some(guard) = guard {
            guard.check_settings(&observed, &effective)?;
        }
        let desired_tags = tags(cx);
        let change_tags = sorted(&seen.tags) != sorted(&desired_tags);
        let change_settings = observed != effective;
        if change_tags || change_settings {
            let mut body = json!({});
            if change_tags {
                set(&mut body, "tags", json!(desired_tags));
            }
            if change_settings {
                let settings = worker
                    .get_mut("observability")
                    .map(Json::take)
                    .ok_or_else(|| ProviderError::new("missing Worker observability settings"))?;
                set(&mut body, "observability", settings);
            }
            // A retry with a stale nested object could erase someone else's settings.
            if let Err(error) = self.api.send_once(&Request::patch(base.clone(), body)).await
                && !error.may_have_taken_effect()
            {
                return Err(error.into());
            }
        }
        if change_tags || change_settings {
            self.confirm_settings(&base, &seen, &effective, guard, &desired_tags).await?;
        }

        let mut bindings = Vec::with_capacity(news.bindings.len() + approval.bindings.len());
        let mut secrets = Vec::new();
        for binding in &news.bindings {
            if let Some(json) = binding_json(binding, &classes)? {
                bindings.push(json);
            }
            if let Binding::SecretText { name, .. } = binding {
                secrets.push(name.clone());
            }
        }
        for (name, text) in approval.bindings {
            if news.bindings.iter().any(|binding| binding.name() == name) {
                return Err(ProviderError::new("a deployment binding is reserved"));
            }
            bindings.push(json!({"type": "plain_text", "name": name, "text": text}));
        }
        let main_module =
            if classes.aliases.is_empty() { news.main_module.as_str() } else { ALIAS_MODULE };
        let mut modules = Vec::new();
        for module in &news.modules {
            modules.push(module_json(
                &module.name,
                &module.content_type,
                &module.bytes().map_err(ProviderError::new)?,
            ));
        }
        if !classes.aliases.is_empty() {
            let alias = classes::alias_module(&news.main_module, &classes.aliases);
            modules.push(module_json(ALIAS_MODULE, content_type(ALIAS_MODULE), alias.as_bytes()));
        }
        let mut version = json!({
            "main_module": main_module,
            "compatibility_date": news.compatibility_date,
            "compatibility_flags": news.compatibility_flags,
            "bindings": bindings,
            "modules": modules,
        });
        if !classes.exports.is_empty() {
            let exports: serde_json::Map<String, Json> =
                classes.exports.clone().into_iter().collect();
            set(&mut version, "exports", Json::Object(exports));
        }
        let binds_resources = news.bindings.iter().any(|b| {
            matches!(
                b,
                Binding::D1 { .. }
                    | Binding::Queue { .. }
                    | Binding::R2 { .. }
                    | Binding::StoreSecret { .. }
                    | Binding::KvNamespace { .. }
            )
        });
        // One request uploads the version and deploys it: Cloudflare applies the `exports` map
        // at the deployment, and checks nothing of a version that is not deployed.
        let request = Request::post(format!("{base}/versions"), version).query("deploy", "true");
        // A lost guarded upload needs fresh evidence before another version can be sent.
        let uploaded = if guard.is_some() || approval.single_use {
            let mut body = self.api.send_once(&request).await?;
            body.get_mut("result").map(Json::take).unwrap_or(Json::Null)
        } else {
            self.upload(&request, binds_resources).await?
        };
        let version_id = uploaded.get("id").and_then(Json::as_str).map(str::to_owned);
        let mut policy = approval.policy;
        if let Some(guard) = guard
            && !policy.is_empty()
        {
            let (_, version) = serving(&self.api, &name)
                .await?
                .filter(|(id, _)| Some(id) == version_id.as_ref())
                .ok_or_else(|| ProviderError::new("the uploaded Worker version is not serving"))?;
            guard.observe(news, &mut policy, &version, &classes.live)?;
        }

        // The answer says which tombstones need not be sent again; a transfer is committed once
        // the account lists its namespace under the target.
        let mut records = classes.records.clone();
        classes::mark_removable(&mut records, &uploaded);
        if classes::uncommitted(&records) {
            let namespaces =
                self.api.list(&Request::get("/workers/durable_objects/namespaces")).await?;
            classes::mark_committed(&mut records, &namespaces);
        }

        // The workers.dev route, once there is a version to serve on it. Preview URLs are never
        // on: each would serve a version on workers.dev, whatever `workers_dev` says.
        if seen.workers_dev != news.workers_dev || seen.previews {
            let body = json!({
                "subdomain": { "enabled": news.workers_dev, "previews_enabled": false },
            });
            self.api.call(&Request::patch(base.clone(), body)).await?;
        }
        self.confirm_settings(&base, &seen, &effective, guard, &desired_tags).await?;
        let (logs, traces) = effective.managed(news);
        let url = if news.workers_dev { Some(self.url(&name).await?) } else { None };
        Ok(WorkerScriptAttrs {
            id: seen.id,
            version_id,
            etag: None,
            policy,
            durable_object_classes: classes.live,
            class_records: records,
            aliases: classes.aliases,
            secrets: sorted(&secrets),
            url,
            compatibility_date: news.compatibility_date.clone(),
            compatibility_flags: sorted(&news.compatibility_flags),
            bindings: BindingAttrs::all(&bindings),
            tags: sorted(&desired_tags),
            observability: effective.enabled,
            logs,
            traces,
            workers_dev: news.workers_dev,
            name,
        })
    }

    async fn delete(
        &self,
        cx: &Cx,
        props: &WorkerScript,
        attrs: Option<&WorkerScriptAttrs>,
    ) -> Result<(), ProviderError> {
        self.check_copy(props, attrs, None, true, false).map_err(ProviderError::new)?;
        let name = attrs
            .map(|a| a.name.clone())
            .or_else(|| props.name.clone())
            .unwrap_or_else(|| cx.physical_name(MAX_SCRIPT_NAME));
        Ok(delete_script(&self.api, &name).await?)
    }
}

/// A binding as the upload sends it, after the class plan: a binding of a class pointed at its
/// alias or its new host, and none for a class the script still expects.
fn binding_json(binding: &Binding, classes: &ClassUpload) -> Result<Option<Json>, ProviderError> {
    let Binding::DurableObjectNamespace { name, class_name, script_name: None } = binding else {
        return binding.to_api().map(Some);
    };
    if classes.unbound.contains(class_name) {
        return Ok(None);
    }
    let Some((class, host)) = classes.redirects.get(class_name) else {
        return binding.to_api().map(Some);
    };
    let mut json = json!({ "type": "durable_object_namespace", "name": name, "class_name": class });
    if let Some(host) = host {
        set(&mut json, "script_name", json!(host));
    }
    Ok(Some(json))
}

/// A module as a version carries it.
fn module_json(name: &str, content_type: &str, bytes: &[u8]) -> Json {
    use base64::Engine as _;
    json!({
        "name": name,
        "content_type": content_type,
        "content_base64": base64::engine::general_purpose::STANDARD.encode(bytes),
    })
}

fn delete_request(name: &str) -> Request {
    Request::delete(format!("/workers/workers/{name}")).query("force", "true")
}

/// Delete the Worker `name` with its versions and its Durable Objects' data; one already gone
/// is success.
async fn delete_script(api: &Api, name: &str) -> Result<(), ApiError> {
    let request = delete_request(name);
    let mut attempt = 0;
    loop {
        match api.call(&request).await {
            Ok(_) => return Ok(()),
            Err(e) if unknown(&e) => return Ok(()),
            // A queue consumer of this Worker is still being removed.
            Err(e) if e.has_code(CONSUMES_A_QUEUE) && attempt < 10 => {
                attempt += 1;
                api.pause(Duration::from_secs(2)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_explicit_false_says_a_worker_has_no_preview_urls() {
        let with = |subdomain: Json| json!({ "name": "w", "subdomain": subdomain });
        assert!(!previews(&with(json!({ "enabled": true, "previews_enabled": false }))));
        assert!(previews(&with(json!({ "enabled": false, "previews_enabled": true }))));
        assert!(previews(&with(json!({ "enabled": false }))));
        assert!(previews(&json!({ "name": "w" })));
    }

    #[test]
    fn the_served_version_is_the_latest_deployments_largest_share() {
        let deployments = |versions: Json| {
            json!({ "deployments": [{ "versions": versions }, {
            "versions": [{ "version_id": "older", "percentage": 100 }],
        }] })
        };
        let whole = deployments(json!([{ "version_id": "a", "percentage": 100 }]));
        assert_eq!(served(&whole), Some("a"));
        let split = deployments(json!([
            { "version_id": "a", "percentage": 10 },
            { "version_id": "b", "percentage": 90 },
        ]));
        assert_eq!(served(&split), Some("b"));
        let even = deployments(json!([
            { "version_id": "a", "percentage": 50 },
            { "version_id": "b", "percentage": 50 },
        ]));
        assert_eq!(served(&even), Some("a"));
        assert_eq!(served(&json!({ "deployments": [] })), None);
        assert_eq!(served(&Json::Null), None);
    }

    #[test]
    fn a_module_goes_into_a_version_as_base64() {
        let module = module_json("index.js", content_type("index.js"), b"export default {}");
        assert_eq!(
            module,
            json!({
                "name": "index.js",
                "content_type": "application/javascript+module",
                "content_base64": "ZXhwb3J0IGRlZmF1bHQge30=",
            })
        );
    }

    #[test]
    fn content_types_follow_the_extension() {
        assert_eq!(content_type("index.js"), "application/javascript+module");
        assert_eq!(content_type("index_bg.wasm"), "application/wasm");
        assert_eq!(content_type("legacy.cjs"), "application/javascript");
        assert_eq!(content_type("README"), "application/octet-stream");
    }

    #[test]
    fn bindings_serialize_as_cloudflare_spells_them() {
        let mut script =
            WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
                .durable_object("DOMAIN", "BankDomain")
                .var("MODE", "test");
        script
            .bindings
            .push(Binding::R2 { name: "ARCHIVE".into(), bucket_name: "bank-archive".into() });
        let api: Vec<Json> = script.bindings.iter().map(|b| b.to_api().unwrap()).collect();
        assert_eq!(
            api,
            [
                json!({ "type": "durable_object_namespace", "name": "DOMAIN", "class_name": "BankDomain" }),
                json!({ "type": "plain_text", "name": "MODE", "text": "test" }),
                json!({ "type": "r2_bucket", "name": "ARCHIVE", "bucket_name": "bank-archive" }),
            ]
        );
        assert_eq!(script.durable_object_classes, ["BankDomain"]);
        // Props round-trip through JSON, as state does.
        let back: WorkerScript =
            serde_json::from_value(serde_json::to_value(&script).unwrap()).unwrap();
        assert_eq!(back, script);
    }
}
