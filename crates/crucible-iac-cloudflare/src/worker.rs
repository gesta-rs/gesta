//! Worker scripts: their modules, bindings, Durable Object classes and workers.dev route.

use std::path::PathBuf;
use std::time::Duration;

use crucible_core::bindings::{D1, R2, StoreSecret as StoreSecretKind};
use crucible_iac::{Cx, Diff, Handle, Input, Prior, Provider, ProviderError, Resource, Secret};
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
}

impl Resource for WorkerScript {
    const TYPE: &'static str = "Cloudflare.WorkerScript";
    type Attrs = WorkerScriptAttrs;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerScriptAttrs {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    #[serde(default)]
    pub durable_object_classes: Vec<String>,
    /// Names of the secrets uploaded: Cloudflare keeps a secret an upload leaves out, so the
    /// next upload deletes the ones no longer declared.
    #[serde(default)]
    pub secrets: Vec<String>,
    /// The workers.dev URL, if enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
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
        let subdomain = self.api.workers_subdomain().await?;
        Ok(Some(format!("https://{name}.{subdomain}.workers.dev")))
    }
}

fn tags(cx: &Cx) -> Json {
    json!([
        "crucible",
        format!("crucible:stack:{}", cx.stack()),
        format!("crucible:stage:{}", cx.stage()),
    ])
}

impl Provider<WorkerScript> for WorkerScripts {
    const STABLE_ATTRS: &'static [&'static str] = &["name"];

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

        // Secrets dropped since the last upload are still there until deleted.
        if let Some(prior) = &prior {
            for old in prior.attrs.secrets.iter().filter(|s| !secrets.contains(s)) {
                match self.api.call(&Request::delete(format!("{base}/secrets/{old}"))).await {
                    Ok(_) => {}
                    Err(e) if e.is_not_found() => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }

        let url = self.workers_dev(&name, news.workers_dev).await?;
        Ok(WorkerScriptAttrs {
            etag: uploaded.get("etag").and_then(Json::as_str).map(str::to_owned),
            durable_object_classes: classes,
            secrets,
            url,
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
