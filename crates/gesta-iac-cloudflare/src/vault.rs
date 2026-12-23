//! Deployment guard for a model's vault. A plan names a run, never its answer.
//! Reconciliation asks the running Worker again before each destructive step.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use gesta_iac::{Cx, Input, Prior, ProviderError};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};

use crate::worker::{Binding, WorkerScript, WorkerScriptAttrs, sha256_hex};
use crate::{Api, ClassChange};

const NAMESPACE: &str = "GESTA_VAULT_NAMESPACE";
const FRESH: &str = "GESTA_VAULT_FRESH";

/// The completed run a deploy must verify before dropping older roots.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Retirement {
    pub run: String,
    /// The completed epoch, not the epoch supplied to `vault rotate start`.
    pub epoch: u64,
    /// The active root's id, never its value.
    pub target: String,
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
pub(crate) fn change<'a>(
    news: &'a WorkerScript,
    olds: &WorkerScript,
    attrs: Option<&WorkerScriptAttrs>,
    resolved: bool,
) -> Result<Option<&'a Retirement>, String> {
    let Some(was) = &olds.vault else { return Ok(None) };
    let vault = news.vault.as_ref().ok_or("removing the vault would lose its roots")?;
    let names = || std::iter::once(&vault.root).chain(&vault.older);
    if names().any(|name| identity(news, name).is_none()) {
        return if resolved {
            Err("a vault root has no immutable identity".into())
        } else {
            Ok(None)
        };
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
        || news.vault_model.is_none()
        || news.vault_model != olds.vault_model
        || news.name != olds.name
        || news.durable_object_classes != olds.durable_object_classes
        || news.class_changes != olds.class_changes
        || !news.workers_dev
        || !olds.workers_dev
    {
        return Err("retire vault roots separately, with the same active root, model, namespace and workers.dev route".into());
    }
    let pin = news.vault_retirement.as_ref().ok_or(
        "dropping an older vault root needs a completed rotation: use DomainWorker::retire_roots",
    )?;
    if gesta_core::check_run(&pin.run).is_err()
        || !crate::admin::root_id(&pin.target)
        || pin.epoch <= attrs.map_or(0, |attrs| attrs.vault_epoch)
        || pin.epoch >= (1 << 53)
    {
        return Err(
            "invalid or stale vault rotation: pin the completed run, epoch and target id".into()
        );
    }
    Ok(Some(pin))
}

/// The namespace bound to the model, as reported by Cloudflare, never a CLI-supplied id.
pub(crate) fn namespace(settings: &Json, script: &WorkerScript) -> Option<String> {
    let class = script.durable_object_classes.first()?;
    settings
        .get("bindings")?
        .as_array()?
        .iter()
        .find(|b| {
            b.get("type").and_then(Json::as_str) == Some("durable_object_namespace")
                && b.get("class_name").and_then(Json::as_str) == Some(class)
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
pub(crate) fn provision(
    cx: &Cx,
    script: &WorkerScript,
    prior: Option<&Prior<'_, WorkerScript>>,
    settings: Option<&Json>,
    bindings: &mut Vec<Json>,
) -> Result<(), ProviderError> {
    let Some(model) = &script.vault_model else { return Ok(()) };
    if script.bindings.iter().any(|b| matches!(b.name(), NAMESPACE | FRESH)) {
        return Err(ProviderError::new("vault provisioning bindings are reserved"));
    }
    let original = || {
        sha256_hex(
            format!("{}\0{}\0{}\0{}\0{model}", cx.stack(), cx.stage(), cx.fqn(), cx.instance_id())
                .as_bytes(),
        )
    };
    let mut id = None;
    if let (Some(prior), Some(settings)) = (prior, settings)
        && prior.attrs.vault_model.as_ref() == Some(model)
        && let Some(previous) = prior
            .attrs
            .bindings
            .iter()
            .find(|b| b.name == NAMESPACE)
            .and_then(|b| b.target.as_deref())
    {
        let live = namespace(settings, prior.props);
        id = if live == prior.attrs.vault_namespace {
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
                prior.attrs.vault_namespace.is_some()
                    && prior.attrs.vault_namespace == namespace(settings, prior.props)
                    && prior.attrs.vault_model.as_ref() == Some(model)
                    && text(settings, NAMESPACE) == Some(&id)
                    && text(settings, FRESH) == Some("1")
            }
            _ => false,
        };
    bindings.push(json!({"type": "plain_text", "name": NAMESPACE, "text": id}));
    if fresh {
        bindings.push(json!({"type": "plain_text", "name": FRESH, "text": "1"}));
    }
    Ok(())
}

/// A live, authenticated answer is required on every retry. Check the namespace in
/// Cloudflare settings independently of the Worker's report, including after an upload
/// whose acknowledgement was lost.
pub(crate) async fn verify(
    api: &Api,
    url: &str,
    prior: &Prior<'_, WorkerScript>,
    settings: &Json,
    pin: &Retirement,
) -> Result<(), ProviderError> {
    let mismatch = || {
        ProviderError::new(
            "vault rotation does not cover this namespace, model, epoch and active root, or inventory is unverified",
        )
    };
    let namespace_id = namespace(settings, prior.props).ok_or_else(mismatch)?;
    let model = prior.props.vault_model.as_deref().ok_or_else(mismatch)?;
    let vault = prior.props.vault.as_ref().ok_or_else(mismatch)?;
    let provisioned = prior
        .attrs
        .bindings
        .iter()
        .find(|b| b.name == NAMESPACE)
        .and_then(|b| b.target.as_deref())
        .ok_or_else(mismatch)?;
    if prior.attrs.vault_namespace.as_deref() != Some(&namespace_id)
        || prior.attrs.vault_model.as_deref() != Some(model)
        || text(settings, NAMESPACE) != Some(provisioned)
    {
        return Err(mismatch());
    }
    match prior.props.bindings.iter().find(|b| b.name() == vault.root) {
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
            let resource = api
                .call(&crate::Request::get(format!("/secrets_store/stores/{store}/secrets/{id}")))
                .await
                .map_err(|_| mismatch())?;
            let bound = settings.get("bindings").and_then(Json::as_array).is_some_and(|bindings| {
                bindings.iter().any(|b| {
                    b.get("name").and_then(Json::as_str) == Some(&vault.root)
                        && b.get("store_id").and_then(Json::as_str) == Some(store)
                        && b.get("secret_name").and_then(Json::as_str) == Some(name)
                })
            });
            if !bound
                || resource.get("id").and_then(Json::as_str) != Some(id)
                || resource.get("name").and_then(Json::as_str) != Some(name)
            {
                return Err(mismatch());
            }
        }
        _ => return Err(mismatch()),
    }
    let status = api.vault_status(url).await?;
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
        || !string("source").is_some_and(crate::admin::root_id)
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
