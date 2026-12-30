//! Deployment guard for a model's vault. A plan names a run, never its answer.
//! Reconciliation asks the running Worker again before each destructive step.

use std::cell::RefCell;
use std::rc::Rc;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures_util::future::LocalBoxFuture;
use gesta_core::VaultManifest;
use gesta_deploy::admin::{root_id, rotation_status};
use gesta_iac::{Input, Prior, ProviderError, Secret};
use gesta_iac_cloudflare::{
    Binding, ClassChange, WorkerApproval, WorkerDeployment, WorkerGuard, WorkerScript,
    WorkerScriptAttrs, WorkerSettings,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};

type Fields = serde_json::Map<String, Json>;

const NAMESPACE: &str = "GESTA_VAULT_NAMESPACE";
const FRESH: &str = "GESTA_VAULT_FRESH";

/// The completed run a deploy must verify before dropping older roots.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retirement {
    pub run: String,
    /// The completed epoch, not the epoch supplied to `vault rotate start`.
    pub epoch: u64,
    /// The active root's id, never its value.
    pub target: String,
}

/// Application requirements in the flat Worker props used by existing stages.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerPolicy {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub signed_tokens: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vault: Option<VaultManifest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vault_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vault_retirement: Option<Retirement>,
}

/// Evidence recorded only after a successful upload.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerPolicyAttrs {
    pub vault_model: Option<String>,
    pub vault_namespace: Option<String>,
    pub vault_epoch: u64,
}

fn decode<T: serde::de::DeserializeOwned>(fields: &Fields) -> Result<T, String> {
    if fields.values().any(Json::is_null) {
        return Err("invalid Worker deployment policy".into());
    }
    let pairs = fields.iter().map(|(key, value)| (key.as_str(), value));
    T::deserialize(serde::de::value::MapDeserializer::<_, serde_json::Error>::new(pairs))
        .map_err(|_| "invalid or unknown Worker deployment policy".into())
}

impl WorkerPolicy {
    /// Missing signing and model fields are possible on legacy vault deployments.
    pub fn read(script: &WorkerScript) -> Result<Self, String> {
        let policy: Self = decode(&script.policy)?;
        if script.policy.get("signed_tokens") == Some(&Json::Bool(false))
            || policy.vault_model.as_deref().is_some_and(str::is_empty)
            || (policy.vault.is_none() && policy.vault_model.is_some())
            || (policy.vault_model.is_none() && policy.vault_retirement.is_some())
        {
            return Err("contradictory Worker deployment policy".into());
        }
        if let Some(vault) = &policy.vault {
            // The manifest decoder accepts new fields on the wire. Deployment state must not.
            if script.policy.get("vault").and_then(Json::as_object).is_some_and(|object| {
                object.keys().any(|key| !matches!(key.as_str(), "root" | "older"))
            }) {
                return Err("unknown Worker vault policy".into());
            }
            let mut names = std::collections::BTreeSet::new();
            for name in std::iter::once(&vault.root).chain(&vault.older) {
                if name.is_empty()
                    || matches!(
                        name.as_str(),
                        "GESTA_TOKEN_KEY" | "GESTA_TOKEN_OLDER" | NAMESPACE | FRESH
                    )
                    || !names.insert(name)
                {
                    return Err("invalid or duplicate vault root binding".into());
                }
            }
        }
        if let Some(pin) = &policy.vault_retirement
            && (gesta_core::check_run(&pin.run).is_err()
                || !root_id(&pin.target)
                || !(1..(1 << 53)).contains(&pin.epoch))
        {
            return Err("invalid vault rotation: pin the completed run, epoch and target id".into());
        }
        Ok(policy)
    }

    /// Write only declared fields, keeping the pre-guard spelling and omission rules.
    pub fn write(&self, script: &mut WorkerScript) {
        if let Json::Object(fields) = json!(self) {
            script.policy = fields;
        }
    }
}

impl WorkerPolicyAttrs {
    pub fn read(attrs: &WorkerScriptAttrs) -> Result<Self, String> {
        let policy: Self = decode(&attrs.policy)?;
        if policy.vault_model.as_deref().is_some_and(str::is_empty)
            || policy.vault_namespace.as_deref().is_some_and(str::is_empty)
            || policy.vault_epoch >= 1 << 53
            || (policy.vault_epoch != 0 && policy.vault_model.is_none())
        {
            return Err("invalid Worker vault evidence".into());
        }
        Ok(policy)
    }
}

/// An authenticated request to the application, separate from account API credentials.
pub trait RotationReader {
    fn vault_status<'a>(
        &'a self,
        url: &'a str,
        key: &'a Secret,
    ) -> LocalBoxFuture<'a, Result<Json, String>>;
}

struct LiveRotation;

impl RotationReader for LiveRotation {
    fn vault_status<'a>(
        &'a self,
        url: &'a str,
        key: &'a Secret,
    ) -> LocalBoxFuture<'a, Result<Json, String>> {
        Box::pin(
            async move { rotation_status(url, key.reveal().map_err(|e| e.to_string())?).await },
        )
    }
}

/// Checks signing keys and protects the roots needed to open existing sealed data.
#[derive(Clone)]
pub struct DomainGuard {
    key: Rc<RefCell<Option<Secret>>>,
    reader: Rc<dyn RotationReader>,
}

impl DomainGuard {
    pub fn new(key: Option<Secret>) -> Self {
        Self { key: Rc::new(RefCell::new(key)), reader: Rc::new(LiveRotation) }
    }

    /// Supply a stage credential after the runner has opened the secret sources.
    pub fn set_admin_key(&self, key: Secret) {
        self.key.replace(Some(key));
    }

    #[must_use]
    pub fn with_reader(mut self, reader: impl RotationReader + 'static) -> Self {
        self.reader = Rc::new(reader);
        self
    }

    async fn status(&self, url: &str) -> Result<Json, ProviderError> {
        let key = self.key.borrow().clone().ok_or_else(|| {
            ProviderError::new("retiring vault roots requires the Worker's admin key")
        })?;
        self.reader
            .vault_status(url, &key)
            .await
            .map_err(|_| ProviderError::new("cannot verify vault rotation with the running Worker"))
    }
}

fn check_capture(logs: bool, traces: bool) -> Result<(), String> {
    if traces {
        return Err("Worker traces can capture URLs and object ids; disable traces explicitly with WorkerTraces::new(false)".into());
    }
    if logs {
        return Err("Worker logs can capture object ids and exceptions; disable logs explicitly with WorkerLogs::new(false)".into());
    }
    Ok(())
}

impl WorkerGuard for DomainGuard {
    fn initial_logs(&self) -> Option<bool> {
        Some(false)
    }

    fn check_settings(
        &self,
        _observed: &WorkerSettings,
        effective: &WorkerSettings,
    ) -> Result<(), ProviderError> {
        check_capture(effective.logs.enabled, effective.traces.enabled)
            .map_err(ProviderError::new)?;
        if effective.logpush != Some(false)
            || effective.tail_consumers != Some(false)
            || effective.issues
        {
            return Err(ProviderError::new(
                "cannot establish safe Worker logs; verify Logpush, tail consumers and Issues are off",
            ));
        }
        Ok(())
    }

    fn validate(&self, script: &WorkerScript, resolved: bool) -> Result<(), String> {
        check_capture(
            script.logs.as_ref().is_some_and(|s| s.enabled),
            script.traces.as_ref().is_some_and(|s| s.enabled),
        )?;
        let policy = WorkerPolicy::read(script)?;
        if !policy.signed_tokens || policy.vault.is_some() != policy.vault_model.is_some() {
            return Err("a model Worker requires signed tokens and a model for its vault".into());
        }
        if script.bindings.iter().any(|b| matches!(b.name(), NAMESPACE | FRESH)) {
            return Err("vault provisioning bindings are reserved".into());
        }
        if let Some(vault) = &policy.vault {
            check_roots(script, vault, resolved)?;
        }
        if resolved {
            crate::domain::check_token_keys(script, None)
        } else {
            crate::domain::check_planned_keys(script)
        }
    }

    fn transition(
        &self,
        stored: &WorkerScript,
        attrs: Option<&WorkerScriptAttrs>,
        desired: Option<&WorkerScript>,
        resolved: bool,
        baseline: bool,
    ) -> Result<(), String> {
        let old = WorkerPolicy::read(stored)?;
        let evidence = attrs.map(WorkerPolicyAttrs::read).transpose()?.unwrap_or_default();
        if (old.vault.is_none() && attrs.is_some_and(|a| !a.policy.is_empty()))
            || evidence
                .vault_model
                .as_ref()
                .is_some_and(|model| Some(model) != old.vault_model.as_ref())
        {
            return Err("stored Worker vault evidence disagrees with its policy".into());
        }
        let Some(news) = desired else { return Ok(()) };
        if !WorkerPolicy::read(news)?.signed_tokens {
            return Err("cannot disable signed tokens on a model Worker".into());
        }
        if change(news, stored, &evidence, resolved)?.is_some()
            && (!baseline || evidence.vault_namespace.is_none() || evidence.vault_model.is_none())
        {
            return Err(
                "retiring vault roots requires a successful deployment in the same namespace"
                    .into(),
            );
        }
        Ok(())
    }

    fn prepare<'a>(
        &'a self,
        deploy: WorkerDeployment<'a>,
    ) -> LocalBoxFuture<'a, Result<WorkerApproval, ProviderError>> {
        Box::pin(async move {
            let mut approval = WorkerApproval::default();
            let policy = WorkerPolicy::read(deploy.script).map_err(ProviderError::new)?;
            let Some(model) = policy.vault_model else { return Ok(approval) };
            let mut attrs = WorkerPolicyAttrs::default();
            if let Some(prior) = deploy.prior {
                attrs = WorkerPolicyAttrs::read(prior.attrs).map_err(ProviderError::new)?;
                if let Some(pin) =
                    change(deploy.script, prior.props, &attrs, true).map_err(ProviderError::new)?
                {
                    verify(self, &deploy, prior, &attrs, &pin).await?;
                    approval.single_use = true;
                    attrs.vault_epoch = pin.epoch;
                }
            }
            provision(&deploy, &model, &attrs, &mut approval.bindings);
            approval.policy.insert("vault_model".into(), Json::String(model));
            if attrs.vault_epoch != 0 {
                approval.policy.insert("vault_epoch".into(), attrs.vault_epoch.into());
            }
            Ok(approval)
        })
    }

    fn observe(
        &self,
        script: &WorkerScript,
        policy: &mut Fields,
        settings: &Json,
        live_classes: &[String],
    ) -> Result<(), ProviderError> {
        let props = WorkerPolicy::read(script).map_err(ProviderError::new)?;
        if props.vault.is_none() {
            return Ok(());
        }
        match namespace(settings, script) {
            Some(id) => {
                policy.insert("vault_namespace".into(), Json::String(id));
            }
            None if live_classes.is_empty() && !policy.contains_key("vault_namespace") => {
                // A create probe may see an empty Worker, and a transfer may still be unbound.
            }
            None => {
                return Err(ProviderError::new(
                    "Cloudflare did not report the model's vault namespace",
                ));
            }
        }
        Ok(())
    }
}

fn check_roots(script: &WorkerScript, vault: &VaultManifest, resolved: bool) -> Result<(), String> {
    for name in std::iter::once(&vault.root).chain(&vault.older) {
        let mut bindings = script.bindings.iter().filter(|binding| binding.name() == name);
        let present = |input: &Input<String>| match input {
            Input::Value(value) => !value.is_empty(),
            Input::Ref(_) => !resolved,
        };
        let valid = match bindings.next() {
            Some(Binding::SecretText { secret: Input::Value(secret), .. }) => {
                !resolved || secret.reveal().is_ok()
            }
            Some(Binding::SecretText { secret: Input::Ref(_), .. }) => !resolved,
            Some(Binding::StoreSecret {
                store_id,
                secret_name,
                secret_id: Some(id),
                value_sha256: Some(hash),
                ..
            }) => {
                present(store_id)
                    && present(secret_name)
                    && present(id)
                    && match hash {
                        Input::Value(hash) => {
                            hash.len() == 64
                                && hash
                                    .bytes()
                                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                        }
                        Input::Ref(_) => !resolved,
                    }
            }
            _ => false,
        };
        if !valid || bindings.next().is_some() {
            return Err(format!("vault root {name} needs one secret with an immutable identity"));
        }
    }
    Ok(())
}

#[derive(PartialEq)]
enum Identity<'a> {
    Worker(&'a str),
    Store(&'a str, &'a str),
}

fn identity<'a>(script: &'a WorkerScript, name: &str) -> Option<Identity<'a>> {
    match script.bindings.iter().find(|binding| binding.name() == name)? {
        Binding::SecretText { secret: Input::Value(secret), .. } => {
            Some(Identity::Worker(secret.sha256()))
        }
        Binding::StoreSecret {
            store_id: Input::Value(store),
            secret_id: Some(Input::Value(id)),
            ..
        } => Some(Identity::Store(store, id)),
        _ => None,
    }
}

/// Older props only knew a store secret's name. Pin its existing id on an upgrade
/// without permitting a simultaneous rename, removal or change of active root.
fn upgrading_store(olds: &WorkerScript, news: &WorkerScript, name: &str) -> bool {
    let binding = |b: &&Binding| b.name() == name;
    matches!((olds.bindings.iter().find(binding), news.bindings.iter().find(binding)),
        (Some(Binding::StoreSecret { store_id: old_store, secret_name: old_name, secret_id: None, .. }),
         Some(Binding::StoreSecret { store_id, secret_name, secret_id: Some(_), .. }))
            if old_store == store_id && old_name == secret_name)
}

/// Returns the retirement to verify, if any. A plan can still contain references;
/// reconciliation checks again with every reference resolved.
fn change(
    news: &WorkerScript,
    olds: &WorkerScript,
    attrs: &WorkerPolicyAttrs,
    resolved: bool,
) -> Result<Option<Retirement>, String> {
    let old = WorkerPolicy::read(olds)?;
    let Some(was) = &old.vault else { return Ok(None) };
    let new = WorkerPolicy::read(news)?;
    let vault = new.vault.as_ref().ok_or("removing the vault would lose its roots")?;
    let names = || std::iter::once(&vault.root).chain(&vault.older);
    if names().any(|name| identity(news, name).is_none()) {
        return if resolved {
            Err("a vault root has no immutable identity".into())
        } else {
            Ok(None)
        };
    }
    for name in std::iter::once(&was.root).chain(&was.older) {
        if identity(olds, name).is_none()
            && !(names().any(|n| n == name) && upgrading_store(olds, news, name))
        {
            return Err("a legacy vault root must first pin the same store and secret name".into());
        }
    }
    let retained = |name: &str| match identity(olds, name) {
        Some(old) => names().any(|n| identity(news, n).as_ref() == Some(&old)),
        None => names().any(|n| n == name) && upgrading_store(olds, news, name),
    };
    if !retained(&was.root) {
        return Err(format!(
            "the vault's root {} changed; bind its old value as an older root in the same deploy",
            vault.root
        ));
    }
    if was.older.iter().all(|older| retained(older)) {
        return Ok(None);
    }
    if vault.root != was.root
        || identity(news, &vault.root) != identity(olds, &was.root)
        || new.vault_model.is_none()
        || new.vault_model != old.vault_model
        || news.name != olds.name
        || news.durable_object_classes != olds.durable_object_classes
        || news.class_changes != olds.class_changes
        || !news.workers_dev
        || !olds.workers_dev
    {
        return Err("retire vault roots separately, with the same active root, model, namespace and workers.dev route".into());
    }
    let pin = new.vault_retirement.ok_or(
        "dropping an older vault root needs a completed rotation: use DomainWorker::retire_roots",
    )?;
    if pin.epoch <= attrs.vault_epoch {
        return Err(
            "invalid or stale vault rotation: pin the completed run, epoch and target id".into()
        );
    }
    Ok(Some(pin))
}

/// The namespace bound to the model, as reported by Cloudflare, never a CLI-supplied id.
pub(crate) fn namespace(settings: &Json, script: &WorkerScript) -> Option<String> {
    let class = script.durable_object_classes.first()?;
    let name = script.bindings.iter().find_map(|b| match b {
        Binding::DurableObjectNamespace { name, class_name, script_name: None }
            if class_name == class =>
        {
            Some(name)
        }
        _ => None,
    })?;
    settings
        .get("bindings")?
        .as_array()?
        .iter()
        .find(|b| {
            let live = b.get("class_name").and_then(Json::as_str);
            b.get("type").and_then(Json::as_str) == Some("durable_object_namespace")
                && b.get("name").and_then(Json::as_str) == Some(name)
                && (live == Some(class)
                    || script.class_changes.iter().any(|change| {
                        matches!(change, ClassChange::Rename { from, to, alias: true }
                        if to == class && live == Some(from))
                    }))
        })?
        .get("namespace_id")?
        .as_str()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

fn text<'a>(settings: &'a Json, name: &str) -> Option<&'a str> {
    settings
        .get("bindings")?
        .as_array()?
        .iter()
        .find(|b| {
            b.get("type").and_then(Json::as_str) == Some("plain_text")
                && b.get("name").and_then(Json::as_str) == Some(name)
        })?
        .get("text")?
        .as_str()
}

/// Only a newly provisioned script without incoming transfers establishes fresh coverage.
/// The provisioning id is available before the first upload; state also pins the real
/// namespace id Cloudflare assigns during that upload.
fn provision(
    deploy: &WorkerDeployment<'_>,
    model: &str,
    attrs: &WorkerPolicyAttrs,
    bindings: &mut Vec<(String, String)>,
) {
    let (cx, script, prior, settings) = (deploy.cx, deploy.script, deploy.prior, deploy.settings);
    use gesta_iac_cloudflare::sha256_hex;
    let original = || {
        sha256_hex(
            format!("{}\0{}\0{}\0{}\0{model}", cx.stack(), cx.stage(), cx.fqn(), cx.instance_id())
                .as_bytes(),
        )
    };
    let mut id = None;
    if let (Some(prior), Some(settings)) = (prior, settings)
        && attrs.vault_model.as_deref() == Some(model)
        && let Some(previous) = prior
            .attrs
            .bindings
            .iter()
            .find(|b| b.name == NAMESPACE)
            .and_then(|b| b.target.as_deref())
    {
        let live = namespace(settings, prior.props);
        id = if live.is_some() && live == attrs.vault_namespace {
            Some(previous.to_owned())
        } else {
            // Rebinding a restored namespace must invalidate even a restored coordinator's
            // old completion record. Derive the next generation deterministically on resume.
            Some(sha256_hex(
                format!("{previous}\0{}", live.as_deref().unwrap_or_default()).as_bytes(),
            ))
        };
    }
    let id = id.unwrap_or_else(original);
    let transfer = script.class_changes.iter().any(|c| matches!(c, ClassChange::Receive { .. }));
    let fresh = !transfer
        && match (prior, settings) {
            (None, None) => !cx.adopting(),
            (None, Some(settings)) => {
                !cx.adopting()
                    && text(settings, NAMESPACE) == Some(&id)
                    && text(settings, FRESH) == Some("1")
            }
            (Some(prior), Some(settings)) => {
                attrs.vault_namespace.is_some()
                    && attrs.vault_namespace == namespace(settings, prior.props)
                    && attrs.vault_model.as_deref() == Some(model)
                    && text(settings, NAMESPACE) == Some(&id)
                    && text(settings, FRESH) == Some("1")
            }
            _ => false,
        };
    bindings.push((NAMESPACE.into(), id));
    if fresh {
        bindings.push((FRESH.into(), "1".into()));
    }
}

/// A live, authenticated answer is required on every retry. Check the namespace in
/// Cloudflare settings independently of the Worker's report, including after an upload
/// whose acknowledgement was lost.
async fn verify(
    guard: &DomainGuard,
    deploy: &WorkerDeployment<'_>,
    prior: &Prior<'_, WorkerScript>,
    attrs: &WorkerPolicyAttrs,
    pin: &Retirement,
) -> Result<(), ProviderError> {
    let mismatch = || {
        ProviderError::new(
            "vault rotation does not cover this namespace, model, epoch and active root, or inventory is unverified",
        )
    };
    let settings = deploy.settings.ok_or_else(mismatch)?;
    let namespace_id = namespace(settings, prior.props).ok_or_else(mismatch)?;
    let policy = WorkerPolicy::read(deploy.script).map_err(ProviderError::new)?;
    let model = policy.vault_model.as_deref().ok_or_else(mismatch)?;
    let vault = policy.vault.as_ref().ok_or_else(mismatch)?;
    let provisioned = prior
        .attrs
        .bindings
        .iter()
        .find(|b| b.name == NAMESPACE)
        .and_then(|b| b.target.as_deref())
        .ok_or_else(mismatch)?;
    let url = deploy.url().await?;
    if attrs.vault_namespace.as_deref() != Some(&namespace_id)
        || attrs.vault_model.as_deref() != Some(model)
        || prior.attrs.name != deploy.name
        || prior.attrs.url.as_deref() != Some(&url)
        || prior.attrs.durable_object_classes != deploy.classes.live
        || prior.attrs.aliases != deploy.classes.aliases
        || deploy.classes.due
        || text(settings, NAMESPACE) != Some(provisioned)
    {
        return Err(mismatch());
    }
    match deploy.script.bindings.iter().find(|b| b.name() == vault.root) {
        Some(Binding::SecretText { secret: Input::Value(secret), .. }) => {
            // The Worker may have drifted since the last deploy. Check the key this upload
            // will actually install, not just the binding name reported by the live Worker.
            let key = secret.reveal().map_err(|_| mismatch())?;
            let mut bytes = [0; 32];
            if URL_SAFE_NO_PAD.decode_slice(key.trim().trim_end_matches('='), &mut bytes) != Ok(32)
            {
                return Err(mismatch());
            }
            let digest = Sha256::new()
                .chain_update(b"gesta-root-id")
                .chain_update([0])
                .chain_update(bytes)
                .finalize();
            let id: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
            if id != pin.target {
                return Err(mismatch());
            }
        }
        Some(Binding::StoreSecret {
            store_id: Input::Value(store),
            secret_name: Input::Value(name),
            secret_id: Some(Input::Value(id)),
            ..
        }) => {
            let bound = settings.get("bindings").and_then(Json::as_array).is_some_and(|bindings| {
                bindings.iter().any(|b| {
                    b.get("name").and_then(Json::as_str) == Some(&vault.root)
                        && b.get("store_id").and_then(Json::as_str) == Some(store)
                        && b.get("secret_name").and_then(Json::as_str) == Some(name)
                })
            });
            if !bound || !deploy.secret_matches(store, id, name).await {
                return Err(mismatch());
            }
        }
        _ => return Err(mismatch()),
    }
    let status = guard.status(&url).await?;
    let string = |name: &str| status.get(name).and_then(Json::as_str);
    let number = |name: &str| status.get(name).and_then(Json::as_u64);
    let active =
        status.get("roots").and_then(|roots| roots.get(&vault.root)).and_then(Json::as_str);
    if string("namespace") != Some(provisioned)
        || string("model") != Some(model)
        || string("run") != Some(&pin.run)
        || number("epoch") != Some(pin.epoch)
        || string("target") != Some(&pin.target)
        || string("active") != Some(&pin.target)
        || active != Some(&pin.target)
        || !string("source").is_some_and(root_id)
        || number("advanced") != Some(64)
        || number("scanned") != Some(64)
        || status.get("complete") != Some(&Json::Bool(true))
        || status.get("inventory_unverified") != Some(&Json::Bool(false))
        || status.get("failure").is_some_and(|failure| !failure.is_null())
    {
        return Err(mismatch());
    }
    Ok(())
}
