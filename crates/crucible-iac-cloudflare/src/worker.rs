//! Worker scripts: their modules, bindings, Durable Object classes and workers.dev route.

use std::path::PathBuf;
use std::time::Duration;

use crucible_core::VaultManifest;
use crucible_core::bindings::{D1, R2, StoreSecret as StoreSecretKind};
use crucible_iac::{
    Cx, Diff, Evidence, Handle, Input, Listed, Nuking, Observed, Owner, Prior, Provider,
    ProviderError, Resource, Scope, Secret,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};

use crate::api::{Api, ApiError, Method, Part, Request, set};
use crate::d1::D1Database;
use crate::names::{AnyQueue, BindingName};
use crate::queue::Queue;
use crate::r2::R2Bucket;
use crate::secrets_store::StoreSecret;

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

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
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

/// What a vault root binding holds, as far as props know it: a Worker secret's value hash, or which
/// Secrets Store secret it names. `None` while a reference is unresolved, or if `name` is unbound.
fn root_value(script: &WorkerScript, name: &str) -> Option<String> {
    match script.bindings.iter().find(|binding| binding.name() == name)? {
        Binding::SecretText { secret: Input::Value(secret), .. } => {
            Some(format!("secret {}", secret.sha256()))
        }
        Binding::StoreSecret {
            store_id: Input::Value(store),
            secret_name: Input::Value(secret),
            ..
        } => Some(format!("store {store}/{secret}")),
        _ => None,
    }
}

/// Something a script can reach through its `env`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Binding {
    /// A Durable Object class defined by this script.
    DurableObjectNamespace {
        name: String,
        class_name: String,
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
            | Self::StoreSecret { name, .. } => name,
        }
    }

    /// The binding as the upload's metadata spells it.
    fn to_api(&self) -> Result<Json, ProviderError> {
        Ok(match self {
            Self::DurableObjectNamespace { name, class_name } => {
                json!({ "type": "durable_object_namespace", "name": name, "class_name": class_name })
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
            Self::StoreSecret { name, store_id, secret_name } => json!({
                "type": "secrets_store_secret",
                "name": name,
                "store_id": store_id.get()?,
                "secret_name": secret_name.get()?,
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
    /// upload (the `exports` map), so adding one is an ordinary update; removing one is refused,
    /// as it would delete the class's data.
    #[serde(default)]
    pub durable_object_classes: Vec<String>,
    /// Serve the script at `https://{name}.{account subdomain}.workers.dev`.
    #[serde(default)]
    pub workers_dev: bool,
    #[serde(default)]
    pub observability: bool,
    /// The bindings of a model's vault ([`crate::DomainWorker`] sets them from its manifest). A
    /// deploy that binds a new value to the root is refused unless the old value stays bound to
    /// one of the older roots: keys wrapped by the old root would never unwrap again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vault: Option<VaultManifest>,
}

impl Resource for WorkerScript {
    const TYPE: &'static str = "Cloudflare.WorkerScript";
    type Attrs = WorkerScriptAttrs;
}

/// A Worker script as the account reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerScriptAttrs {
    pub name: String,
    /// Changes with every upload of its code, crucible's or anyone's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    /// The classes its uploads declared. Cloudflare does not report them, so a read keeps the
    /// recorded ones ([`WorkerScripts`]' `UNOBSERVED`).
    #[serde(default)]
    pub durable_object_classes: Vec<String>,
    /// Names of its secrets, sorted. Cloudflare keeps a secret an upload leaves out, so the next
    /// upload deletes the ones no longer declared.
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
    /// Sorted: crucible's markers (`crucible`, `crucible:stack:…`, `crucible:stage:…`,
    /// `crucible:fqn:…`, `crucible:instance:…`) and any others.
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub observability: bool,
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
    /// for a secret, or a kind of binding crucible does not make.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

impl BindingAttrs {
    /// The binding an upload's metadata or a script's settings describe. Settings name a D1
    /// database by `id` where uploads say `database_id`.
    fn of(json: &Json) -> Option<Self> {
        let field = |key: &str| json.get(key).and_then(Json::as_str).map(str::to_owned);
        let kind = field("type")?;
        let target = match kind.as_str() {
            "durable_object_namespace" => field("class_name"),
            "d1" => field("id").or_else(|| field("database_id")),
            "queue" => field("queue_name"),
            "r2_bucket" => field("bucket_name"),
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
            workers_dev: false,
            observability: true,
            vault: None,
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
        self.bindings.push(Binding::DurableObjectNamespace { name: binding.into(), class_name });
        self
    }

    #[must_use]
    pub fn d1(mut self, binding: impl BindingName<D1>, database: &Handle<D1Database>) -> Self {
        self.bindings
            .push(Binding::D1 { name: binding.into_name(), database_id: database.output("id") });
        self
    }

    #[must_use]
    pub fn queue(mut self, binding: impl BindingName<AnyQueue>, queue: &Handle<Queue>) -> Self {
        self.bindings
            .push(Binding::Queue { name: binding.into_name(), queue_name: queue.output("name") });
        self
    }

    #[must_use]
    pub fn r2(mut self, binding: impl BindingName<R2>, bucket: &Handle<R2Bucket>) -> Self {
        self.bindings
            .push(Binding::R2 { name: binding.into_name(), bucket_name: bucket.output("name") });
        self
    }

    /// Bind a secret from the account's Secrets Store. The Worker reads it with
    /// `crucible_cloudflare::secret(&env, BINDING).await`.
    #[must_use]
    pub fn store_secret(
        mut self,
        binding: impl BindingName<StoreSecretKind>,
        secret: &Handle<StoreSecret>,
    ) -> Self {
        self.bindings.push(Binding::StoreSecret {
            name: binding.into_name(),
            store_id: secret.output("store_id"),
            secret_name: secret.output("name"),
        });
        self
    }

    /// Bind a text: a value, or a reference such as another stage's output
    /// ([`Stack::reference`](crucible_iac::Stack::reference)).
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

    #[must_use]
    pub fn observability(mut self, enabled: bool) -> Self {
        self.observability = enabled;
        self
    }
}

fn sorted(items: &[String]) -> Vec<String> {
    let mut items = items.to_vec();
    items.sort();
    items
}

fn sorted_unique(classes: &[String]) -> Vec<String> {
    let mut classes = classes.to_vec();
    classes.sort();
    classes.dedup();
    classes
}

/// The upload's `exports` map: every Durable Object class the script has, stored in SQLite.
/// Cloudflare keeps the classes an upload declares, so sending the same map again (a retry after
/// a crash) changes nothing, and a new class in the map is created.
pub fn durable_object_exports(classes: &[String]) -> Json {
    let map: serde_json::Map<String, Json> = sorted_unique(classes)
        .into_iter()
        .map(|class| (class, json!({ "type": "durable-object", "storage": "sqlite" })))
        .collect();
    Json::Object(map)
}

/// Refuse to drop Durable Object classes the script was recorded with: that deletes their data.
pub(crate) fn check_classes(
    script: &str,
    recorded: &[String],
    declared: &[String],
) -> Result<(), String> {
    let removed: Vec<&String> = recorded.iter().filter(|c| !declared.contains(c)).collect();
    if removed.is_empty() {
        return Ok(());
    }
    Err(format!(
        "removing Durable Object classes {removed:?} from script {script} would delete their data; \
         crucible does not do that (yet). Keep them declared, or destroy the script"
    ))
}

/// Creates, updates and deletes [`WorkerScript`]s.
#[derive(Clone, Debug)]
pub struct WorkerScripts {
    pub api: Api,
}

impl WorkerScripts {
    /// Upload, retrying while a just-created D1 database, queue or R2 bucket it binds is not
    /// visible yet.
    async fn upload(&self, request: &Request, binds_resources: bool) -> Result<Json, ApiError> {
        let mut attempt = 0;
        loop {
            match self.api.call(request).await {
                Err(e)
                    if binds_resources
                        && attempt < 10
                        && (400..500).contains(&e.status)
                        && (e.mentions("not found") || e.mentions("does not exist")) =>
                {
                    attempt += 1;
                    self.api.pause(Duration::from_secs(2)).await;
                }
                other => return other,
            }
        }
    }

    /// The script's settings: none if there is no script `name`.
    async fn settings(&self, name: &str) -> Result<Option<Json>, ApiError> {
        match self.api.call(&Request::get(format!("/workers/scripts/{name}/settings"))).await {
            Ok(settings) => Ok(Some(settings)),
            Err(e) if e.is_not_found() || e.has_code(10007) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The script under the name `props` (or `attrs`) gives it, as its settings report it, and
    /// whose its tags say it is.
    async fn observe(
        &self,
        cx: &Cx,
        props: &WorkerScript,
        attrs: Option<&WorkerScriptAttrs>,
    ) -> Result<Option<(String, Json, Owner)>, ApiError> {
        let derived = props.name.is_none();
        if attrs.is_none() && derived && cx.fresh() {
            return Ok(None);
        }
        let name = attrs
            .map(|a| a.name.clone())
            .or_else(|| props.name.clone())
            .unwrap_or_else(|| cx.physical_name(MAX_SCRIPT_NAME));
        let Some(settings) = self.settings(&name).await? else { return Ok(None) };
        let owner = owner_of(cx, &strings(&settings, "tags"));
        Ok(Some((name, settings, owner)))
    }

    /// The script's etag, from the account's script list.
    async fn etag(&self, name: &str) -> Result<Option<String>, ApiError> {
        let scripts = self.api.list(&Request::get("/workers/scripts")).await?;
        Ok(scripts
            .iter()
            .find(|s| s.get("id").and_then(Json::as_str) == Some(name))
            .and_then(|s| s.get("etag")?.as_str())
            .map(str::to_owned))
    }

    /// Whether the script is served on workers.dev.
    async fn on_workers_dev(&self, name: &str) -> Result<bool, ApiError> {
        let request = Request::get(format!("/workers/scripts/{name}/subdomain"));
        let subdomain = self.api.call(&request).await?;
        Ok(subdomain.get("enabled").and_then(Json::as_bool).unwrap_or(false))
    }

    async fn url(&self, name: &str) -> Result<String, ApiError> {
        let subdomain = self.api.workers_subdomain().await?;
        Ok(format!("https://{name}.{subdomain}.workers.dev"))
    }

    /// Set the script's workers.dev route to `enabled`, returning its URL if enabled.
    async fn workers_dev(&self, name: &str, enabled: bool) -> Result<Option<String>, ApiError> {
        let request = Request::post(
            format!("/workers/scripts/{name}/subdomain"),
            json!({ "enabled": enabled, "previews_enabled": false }),
        );
        let mut attempt = 0u32;
        loop {
            match self.api.call(&request).await {
                // A script just uploaded can take a moment to be visible here.
                Err(e) if e.has_code(10007) && attempt < 10 => {
                    self.api.pause(Duration::from_millis(200 << attempt.min(4))).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
                Ok(_) => break,
            }
        }
        if !enabled {
            return Ok(None);
        }
        Ok(Some(self.url(name).await?))
    }
}

/// The strings in `json[field]`.
fn strings(json: &Json, field: &str) -> Vec<String> {
    let items = json.get(field).and_then(Json::as_array).into_iter().flatten();
    items.filter_map(Json::as_str).map(str::to_owned).collect()
}

/// The tags every upload sends: they mark the script as this stack, stage, resource and copy's.
/// Tags cannot hold `,` or `&`, and stack, stage and fqn segments cannot either.
fn tags(cx: &Cx) -> Vec<String> {
    vec![
        "crucible".to_owned(),
        format!("crucible:stack:{}", cx.stack()),
        format!("crucible:stage:{}", cx.stage()),
        format!("crucible:fqn:{}", cx.fqn()),
        format!("crucible:instance:{}", cx.instance_id()),
    ]
}

/// The account's scripts whose `crucible:stack:` and `crucible:stage:` tags name `scope`, as
/// the script list describes them.
pub(crate) async fn tagged_scripts(api: &Api, scope: &Scope<'_>) -> Result<Vec<Json>, ApiError> {
    let stack = format!("crucible:stack:{}", scope.stack);
    let stage = format!("crucible:stage:{}", scope.stage);
    let scripts = api.list(&Request::get("/workers/scripts")).await?;
    Ok(scripts
        .into_iter()
        .filter(|s| {
            let tags = strings(s, "tags");
            tags.contains(&stack) && tags.contains(&stage)
        })
        .collect())
}

/// Whose a script is, by its tags: this resource's when they name its stack and stage, and its
/// fqn or none (scripts deployed before fqn tags); someone else's when they name another.
fn owner_of(cx: &Cx, tags: &[String]) -> Owner {
    let tag = |prefix: &str| tags.iter().find_map(|t| t.strip_prefix(prefix));
    let (stack, stage, fqn) =
        (tag("crucible:stack:"), tag("crucible:stage:"), tag("crucible:fqn:"));
    if stack.is_none() && stage.is_none() && fqn.is_none() {
        return Owner::Unmarked;
    }
    if stack == Some(cx.stack()) && stage == Some(cx.stage()) && fqn.is_none_or(|f| f == cx.fqn()) {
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
    const UNOBSERVED: &'static [&'static str] = &["durable_object_classes"];
    /// After the consumers that run it, before what it binds.
    const NUKE_RANK: Option<u8> = Some(1);

    /// Scripts whose tags name the stage: every upload since crucible's first tags them.
    async fn list(&self, scope: &Scope<'_>) -> Result<Vec<Listed<WorkerScript>>, ProviderError> {
        let scripts = tagged_scripts(&self.api, scope).await?;
        Ok(scripts
            .iter()
            .filter_map(|s| {
                let name = s.get("id")?.as_str()?.to_owned();
                let props = WorkerScript {
                    name: Some(name.clone()),
                    main_module: String::new(),
                    modules: Vec::new(),
                    compatibility_date: String::new(),
                    compatibility_flags: Vec::new(),
                    bindings: Vec::new(),
                    durable_object_classes: Vec::new(),
                    workers_dev: false,
                    observability: false,
                    vault: None,
                };
                let attrs = WorkerScriptAttrs {
                    etag: s.get("etag").and_then(Json::as_str).map(str::to_owned),
                    durable_object_classes: Vec::new(),
                    secrets: Vec::new(),
                    url: None,
                    compatibility_date: String::new(),
                    compatibility_flags: Vec::new(),
                    bindings: Vec::new(),
                    tags: sorted(&strings(s, "tags")),
                    observability: false,
                    workers_dev: false,
                    name,
                };
                Some(Listed::new(props, attrs, Evidence::Tags))
            })
            .collect())
    }

    /// Deleting a script deletes its Durable Object namespaces and their data: the note names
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

    /// The script by its recorded or declared name: its settings, workers.dev route and etag.
    async fn read(
        &self,
        cx: &Cx,
        props: &WorkerScript,
        attrs: Option<&WorkerScriptAttrs>,
    ) -> Result<Observed<WorkerScriptAttrs>, ProviderError> {
        let Some((name, settings, owner)) = self.observe(cx, props, attrs).await? else {
            return Ok(Observed::Gone);
        };
        let bindings =
            settings.get("bindings").and_then(Json::as_array).cloned().unwrap_or_default();
        let secrets = bindings
            .iter()
            .filter(|b| b.get("type").and_then(Json::as_str) == Some("secret_text"))
            .filter_map(|b| b.get("name")?.as_str())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let workers_dev = self.on_workers_dev(&name).await?;
        let attrs = WorkerScriptAttrs {
            etag: self.etag(&name).await?,
            durable_object_classes: attrs
                .map(|a| a.durable_object_classes.clone())
                .unwrap_or_default(),
            secrets: sorted(&secrets),
            url: if workers_dev { Some(self.url(&name).await?) } else { None },
            compatibility_date: settings
                .get("compatibility_date")
                .and_then(Json::as_str)
                .unwrap_or_default()
                .to_owned(),
            compatibility_flags: sorted(&strings(&settings, "compatibility_flags")),
            bindings: BindingAttrs::all(&bindings),
            tags: sorted(&strings(&settings, "tags")),
            observability: settings
                .pointer("/observability/enabled")
                .and_then(Json::as_bool)
                .unwrap_or(false),
            workers_dev,
            name,
        };
        Ok(Observed::Found { attrs, owner })
    }

    fn diff(
        &self,
        news: &WorkerScript,
        olds: &WorkerScript,
        _attrs: Option<&WorkerScriptAttrs>,
    ) -> Diff {
        if news.name != olds.name {
            Diff::Replace { delete_first: false }
        } else {
            Diff::of(news, olds)
        }
    }

    fn refuse(&self, news: &WorkerScript, olds: &WorkerScript) -> Option<String> {
        let (Some(vault), Some(was)) = (&news.vault, &olds.vault) else { return None };
        let old = root_value(olds, &was.root)?;
        let new = root_value(news, &vault.root)?;
        if old == new
            || vault.older.iter().any(|older| root_value(news, older).as_ref() == Some(&old))
        {
            return None;
        }
        Some(format!(
            "the vault's root {} changed, so every data key the old root wrapped would stop \
             unwrapping; bind its old value as an older root ({}) in the same deploy",
            vault.root,
            if vault.older.is_empty() {
                "declare one with Vault::older".to_string()
            } else {
                vault.older.join(", ")
            }
        ))
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &WorkerScript,
        prior: Option<Prior<'_, WorkerScript>>,
    ) -> Result<WorkerScriptAttrs, ProviderError> {
        let name = news.name.clone().unwrap_or_else(|| cx.physical_name(MAX_SCRIPT_NAME));
        let base = format!("/workers/scripts/{name}");

        let classes = sorted_unique(&news.durable_object_classes);
        if let Some(prior) = &prior {
            check_classes(&name, &prior.attrs.durable_object_classes, &classes)
                .map_err(ProviderError::new)?;
        }

        // Observe what is under the name, and whose it is, before uploading over it.
        let mut kept = Vec::new();
        if let Some((_, settings, owner)) =
            self.observe(cx, news, prior.as_ref().map(|p| p.attrs)).await?
        {
            cx.claim(&format!("Worker {name}"), &owner)?;
            let bindings = settings.get("bindings").and_then(Json::as_array).into_iter().flatten();
            kept = bindings
                .filter(|b| b.get("type").and_then(Json::as_str) == Some("secret_text"))
                .filter_map(|b| b.get("name")?.as_str())
                .map(str::to_owned)
                .collect();
        }

        let mut bindings = Vec::new();
        let mut secrets = Vec::new();
        for binding in &news.bindings {
            bindings.push(binding.to_api()?);
            if let Binding::SecretText { name, .. } = binding {
                secrets.push(name.clone());
            }
        }
        let mut metadata = json!({
            "main_module": news.main_module,
            "compatibility_date": news.compatibility_date,
            "compatibility_flags": news.compatibility_flags,
            "bindings": bindings,
            "tags": tags(cx),
            "observability": { "enabled": news.observability },
        });
        if !classes.is_empty() {
            set(&mut metadata, "exports", durable_object_exports(&classes));
        }
        let mut parts = vec![Part {
            name: "metadata".into(),
            file_name: None,
            content_type: "application/json".into(),
            bytes: metadata.to_string().into_bytes(),
        }];
        for module in &news.modules {
            parts.push(Part {
                name: module.name.clone(),
                file_name: Some(module.name.clone()),
                content_type: module.content_type.clone(),
                bytes: module.bytes().map_err(ProviderError::new)?,
            });
        }
        let binds_resources = news.bindings.iter().any(|b| {
            matches!(
                b,
                Binding::D1 { .. }
                    | Binding::Queue { .. }
                    | Binding::R2 { .. }
                    | Binding::StoreSecret { .. }
            )
        });
        let uploaded = self
            .upload(&Request::multipart(Method::Put, base.clone(), parts), binds_resources)
            .await?;

        // Secrets the upload leaves out are kept until deleted: those dropped since the last
        // upload, and any a script taken over had.
        for old in kept.iter().filter(|s| !secrets.contains(s)) {
            match self.api.call(&Request::delete(format!("{base}/secrets/{old}"))).await {
                Ok(_) => {}
                Err(e) if e.is_not_found() => {}
                Err(e) => return Err(e.into()),
            }
        }

        let url = self.workers_dev(&name, news.workers_dev).await?;
        Ok(WorkerScriptAttrs {
            etag: uploaded.get("etag").and_then(Json::as_str).map(str::to_owned),
            durable_object_classes: classes,
            secrets: sorted(&secrets),
            url,
            compatibility_date: news.compatibility_date.clone(),
            compatibility_flags: sorted(&news.compatibility_flags),
            bindings: BindingAttrs::all(&bindings),
            tags: sorted(&tags(cx)),
            observability: news.observability,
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
        let name = attrs
            .map(|a| a.name.clone())
            .or_else(|| props.name.clone())
            .unwrap_or_else(|| cx.physical_name(MAX_SCRIPT_NAME));
        Ok(delete_script(&self.api, &name).await?)
    }
}

/// Delete the script `name` and its Durable Objects' data; one already gone is success.
pub(crate) async fn delete_script(api: &Api, name: &str) -> Result<(), ApiError> {
    let request = Request::delete(format!("/workers/scripts/{name}")).query("force", "true");
    let mut attempt = 0;
    loop {
        match api.call(&request).await {
            Ok(_) => return Ok(()),
            Err(e) if e.is_not_found() || e.has_code(10007) => return Ok(()),
            // A queue consumer of this script is still being removed.
            Err(e) if e.has_code(10064) && attempt < 10 => {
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

    fn classes(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn durable_object_classes_are_declared_on_every_upload_and_never_dropped() {
        assert_eq!(
            durable_object_exports(&classes(&["B", "A", "B"])),
            json!({
                "A": { "type": "durable-object", "storage": "sqlite" },
                "B": { "type": "durable-object", "storage": "sqlite" },
            })
        );
        assert!(check_classes("s", &classes(&["A"]), &classes(&["A", "B"])).is_ok());
        let error = check_classes("s", &classes(&["A", "B"]), &classes(&["A"])).unwrap_err();
        assert!(error.contains("[\"B\"]") && error.contains("delete their data"), "{error}");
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
