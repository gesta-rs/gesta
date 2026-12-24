//! A Gesta model's Worker, declared from the model's manifest.

use std::path::PathBuf;

use gesta_core::{
    BindingKind, Manifest,
    bindings::{D1, Postgres, R2, StoreSecret as StoreSecretKind},
};
use gesta_iac::{Handle, Input, Secret, Stack};

use crate::bundle::{BuildOptions, Bundle};
use crate::d1::D1Database;
use crate::hyperdrive::Hyperdrive;
use crate::names::{AnyQueue, BindingName};
use crate::queue::Queue;
use crate::r2::R2Bucket;
use crate::secrets_store::StoreSecret;
use crate::worker::{Binding, Module, WorkerScript};

/// The compatibility date gesta's runtime is tested with.
pub const COMPATIBILITY_DATE: &str = "2026-11-01";

pub(crate) const TOKEN_KEY: &str = "GESTA_TOKEN_KEY";
const TOKEN_OLDER: &str = "GESTA_TOKEN_OLDER";

/// Check known secrets at declaration, then check again after resolving references, before upload.
/// A Secrets Store root is compared by its declared hash. Its value never needs to be read back.
pub(crate) fn check_token_keys(script: &WorkerScript, stack: Option<&Stack>) -> Result<(), String> {
    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    if !script.signed_tokens {
        return Ok(());
    }
    let mut seen = std::collections::BTreeSet::new();
    for name in [TOKEN_KEY, TOKEN_OLDER] {
        let mut bindings = script.bindings.iter().filter(|b| b.name() == name);
        let Some(binding) = bindings.next() else {
            if name == TOKEN_KEY && !stack.is_some_and(Stack::is_dev) {
                return Err(format!("bind {name} with .secret(..) to sign consistency tokens"));
            }
            continue;
        };
        let Binding::SecretText { secret, .. } = binding else {
            return Err(format!("{name} must be a Worker secret bound with .secret(..)"));
        };
        if bindings.next().is_some() {
            return Err(format!("bind {name} only once"));
        }
        let secret = match secret {
            Input::Value(secret) => secret,
            Input::Ref(_) if stack.is_some() => continue,
            Input::Ref(_) => return Err(format!("unresolved Worker secret {name}")),
        };
        let value = secret.reveal().map_err(|e| e.to_string())?;
        for key in value.split(',') {
            if (name == TOKEN_KEY && value != key)
                || URL_SAFE_NO_PAD.decode_slice(key, &mut [0; 32]) != Ok(32)
            {
                return Err(format!("{name} needs 32 bytes of unpadded base64url per key"));
            }
            let hash = if value == key {
                secret.sha256().to_owned()
            } else {
                Secret::new(name, key).sha256().to_owned()
            };
            if !seen.insert(hash) {
                return Err(format!("duplicate consistency token key in {name}"));
            }
        }
    }
    if let Some(vault) = &script.vault {
        for binding in &script.bindings {
            let name = binding.name();
            if name != vault.root && !vault.older.iter().any(|older| older == name) {
                continue;
            }
            let hash = match binding {
                Binding::SecretText { secret: Input::Value(secret), .. } => Some(secret.sha256()),
                Binding::StoreSecret { value_sha256: Some(Input::Value(hash)), .. } => {
                    Some(hash.as_str())
                }
                Binding::StoreSecret { secret_name: Input::Ref(target), .. } => stack
                    .and_then(|s| s.resources().iter().find(|r| r.fqn == target.fqn))
                    .and_then(|r| r.props.get("value")?.get("sha256")?.as_str()),
                _ => None,
            };
            if hash.is_some_and(|hash| seen.contains(hash)) {
                return Err(format!(
                    "{TOKEN_KEY} and {TOKEN_OLDER} must not reuse vault root {name}"
                ));
            }
        }
    }
    Ok(())
}

enum Origin {
    Build { crate_dir: PathBuf, options: BuildOptions },
    Bundle(Bundle),
}

/// The Worker of a Gesta model (a crate calling `gesta_cloudflare::export_model!`): a
/// [`WorkerScript`] whose Durable Object class and binding come from the model's
/// [`Manifest`], so the two cannot drift apart.
///
/// Bind a separate `GESTA_TOKEN_KEY` Worker secret per deployment, even without a vault.
/// Use 32 random bytes in unpadded base64url. `GESTA_TOKEN_OLDER` accepts a comma-separated
/// list of verification keys in the same format. The synchronous client needs both as Worker
/// secrets, not Secrets Store bindings. `dev` keeps a local key when none is bound.
///
/// ```ignore
/// let api = DomainWorker::build(bank_domain::model().manifest(), "examples/bank/bank-worker")
///     .secret("GESTA_TOKEN_KEY", signing_key)
///     .secret("BANK_ACCESS_KEY", key)
///     .workers_dev(true)
///     .add(stack, "api");
/// stack.output("url", api.output::<String>("url"));
/// ```
pub struct DomainWorker {
    manifest: Manifest,
    origin: Origin,
    compatibility_date: String,
    compatibility_flags: Vec<String>,
    bindings: Vec<Binding>,
    workers_dev: bool,
    renamed_from: Option<String>,
    received_from: Option<Handle<WorkerScript>>,
    retirement: Option<crate::Retirement>,
}

impl DomainWorker {
    /// Build the Worker crate in `crate_dir` with worker-build when the stack is declared.
    pub fn build(manifest: Manifest, crate_dir: impl Into<PathBuf>) -> Self {
        Self::with_origin(
            manifest,
            Origin::Build { crate_dir: crate_dir.into(), options: BuildOptions::default() },
        )
    }

    /// Use a bundle built some other way.
    pub fn from_bundle(manifest: Manifest, bundle: Bundle) -> Self {
        Self::with_origin(manifest, Origin::Bundle(bundle))
    }

    fn with_origin(manifest: Manifest, origin: Origin) -> Self {
        Self {
            manifest,
            origin,
            compatibility_date: COMPATIBILITY_DATE.into(),
            compatibility_flags: Vec::new(),
            bindings: Vec::new(),
            workers_dev: false,
            renamed_from: None,
            received_from: None,
            retirement: None,
        }
    }

    #[must_use]
    pub fn build_options(mut self, options: BuildOptions) -> Self {
        if let Origin::Build { options: o, .. } = &mut self.origin {
            *o = options;
        }
        self
    }

    #[must_use]
    pub fn compatibility_date(mut self, date: impl Into<String>) -> Self {
        self.compatibility_date = date.into();
        self
    }

    /// Turn on a compatibility flag, such as `global_fetch_strictly_public` for a Worker whose
    /// handlers post to another Worker on the same workers.dev subdomain.
    #[must_use]
    pub fn compatibility_flag(mut self, flag: impl Into<String>) -> Self {
        self.compatibility_flags.push(flag.into());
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

    /// Bind an R2 bucket: the model's history archive
    /// ([`gesta_core::ModelBuilder::archive`]), say.
    #[must_use]
    pub fn r2(mut self, binding: impl BindingName<R2>, bucket: &Handle<R2Bucket>) -> Self {
        self.bindings
            .push(Binding::R2 { name: binding.into_name(), bucket_name: bucket.output("name") });
        self
    }

    /// Bind a [`Hyperdrive`] config, for the model's projections on this `Binding<Postgres>`.
    #[must_use]
    pub fn hyperdrive(
        mut self,
        binding: impl BindingName<Postgres>,
        config: &Handle<Hyperdrive>,
    ) -> Self {
        self.bindings
            .push(Binding::Hyperdrive { name: binding.into_name(), id: config.output("id") });
        self
    }

    /// Bind a [`KvNamespace`](crate::KvNamespace), for the Worker's own code: a model reads
    /// and writes none.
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

    /// Bind a secret from the account's Secrets Store
    /// ([`WorkerScript::store_secret`]).
    #[must_use]
    pub fn store_secret(
        mut self,
        binding: impl BindingName<StoreSecretKind>,
        secret: &Handle<StoreSecret>,
    ) -> Self {
        let name = binding.into_name();
        let root =
            self.manifest.vault.as_ref().is_some_and(|v| v.root == name || v.older.contains(&name));
        self.bindings.push(Binding::StoreSecret {
            name,
            store_id: secret.output("store_id"),
            secret_name: secret.output("name"),
            secret_id: Some(secret.output("id")),
            value_sha256: root.then(|| secret.output("value_sha256")),
        });
        self
    }

    #[must_use]
    pub fn workers_dev(mut self, enabled: bool) -> Self {
        self.workers_dev = enabled;
        self
    }

    /// Pin the completed `vault rotate` run that permits dropping older roots. `epoch` is
    /// the completed epoch and `target` the active root id, both from `vault rotate status`.
    /// Deploy checks the running Worker's status again, including on resume. Keep the
    /// workers.dev route and admin key available until the deploy finishes.
    #[must_use]
    pub fn retire_roots(
        mut self,
        run: impl Into<String>,
        epoch: u64,
        target: impl Into<String>,
    ) -> Self {
        self.retirement = Some(crate::Retirement { run: run.into(), epoch, target: target.into() });
        self
    }

    /// The model's class was named `old` (`export_model!`'s `class` was `old`): rename it,
    /// keeping its objects, in three deploys of the same program
    /// ([`WorkerScript::rename_class_aliased`]).
    #[must_use]
    pub fn renamed_from(mut self, old: impl Into<String>) -> Self {
        self.renamed_from = Some(old.into());
        self
    }

    /// The model's class, with its objects, comes from the Worker `source`, which declares
    /// [`WorkerScript::transfer_class`] for it ([`WorkerScript::receive_class`]). The model's
    /// binding is added once the class has arrived.
    #[must_use]
    pub fn received_from(mut self, source: &Handle<WorkerScript>) -> Self {
        self.received_from = Some(source.clone());
        self
    }

    /// Build (if asked to) and declare the script as `id`. A failed build, or a bundle that
    /// does not export the model's class, is reported as a stack error.
    pub fn add(self, stack: &mut Stack, id: &str) -> Handle<WorkerScript> {
        let bundle = match self.origin {
            Origin::Build { crate_dir, options } => Bundle::build(&crate_dir, options),
            Origin::Bundle(bundle) => Ok(bundle),
        };
        let class = &self.manifest.class_name;
        let mut script = match bundle {
            Ok(bundle) => {
                if !bundle.exports.contains(class) {
                    stack.error(format!(
                        "{id}: the Worker does not export the model's Durable Object class {class} \
                         (export_model! must use `class = {class}`)"
                    ));
                }
                let mut modules = bundle.modules.into_iter();
                let mut script = match modules.next() {
                    Some(main) => WorkerScript::new(main, self.compatibility_date),
                    None => {
                        WorkerScript::new(Module::text("index.js", ""), self.compatibility_date)
                    }
                };
                script.modules.extend(modules);
                script
            }
            Err(e) => {
                stack.error(format!("{id}: {e}"));
                WorkerScript::new(Module::text("index.js", ""), self.compatibility_date)
            }
        };
        let binding = self.manifest.binding.clone();
        script = match &self.received_from {
            Some(source) => script.receive_class(binding, class.clone(), source),
            None => script.durable_object(binding, class.clone()),
        };
        if let Some(old) = &self.renamed_from {
            script = script.rename_class_aliased(old.clone(), class.clone());
        }
        let root = self.manifest.vault.as_ref().map(|vault| vault.root.as_str());
        for required in &self.manifest.bindings {
            // Signing needs a direct Worker secret. Check it even for an older manifest below.
            if required.name == TOKEN_KEY {
                continue;
            }
            let bound = self.bindings.iter().find(|b| b.name() == required.name);
            // `dev` binds a local root the program leaves unbound (`DevConfig::local_root`).
            if bound.is_none() && stack.is_dev() && root == Some(required.name.as_str()) {
                continue;
            }
            let kind = bound.and_then(|b| match b {
                Binding::D1 { .. } => Some(BindingKind::D1),
                Binding::Queue { .. } => Some(BindingKind::Queue),
                Binding::R2 { .. } => Some(BindingKind::R2),
                Binding::Hyperdrive { .. } => Some(BindingKind::Hyperdrive),
                // A vault root is read as either kind (`gesta_cloudflare::secret`).
                Binding::StoreSecret { .. } | Binding::SecretText { .. } => {
                    Some(BindingKind::StoreSecret)
                }
                _ => None,
            });
            if kind != Some(required.kind) {
                let (name, used_by) = (&required.name, required.used_by.join(", "));
                let how = match required.kind {
                    BindingKind::D1 => ".d1(..)",
                    BindingKind::Queue => ".queue(..)",
                    BindingKind::R2 => ".r2(..)",
                    BindingKind::StoreSecret => ".secret(..) or .store_secret(..)",
                    BindingKind::Hyperdrive => ".hyperdrive(..)",
                };
                stack.error(match bound {
                    None => format!(
                        "{id}: the model needs {} binding {name} ({used_by}); bind it with {how}",
                        required.kind
                    ),
                    Some(_) => {
                        format!("{id}: binding {name} must be a {} ({used_by})", required.kind)
                    }
                });
            }
        }
        script.bindings.extend(self.bindings);
        script.vault = self.manifest.vault.clone();
        if let Some(vault) = &script.vault {
            script.vault_model = Some(self.manifest.model.clone());
            script.vault_retirement = self.retirement;
            for binding in &script.bindings {
                if matches!(binding.name(), "GESTA_VAULT_NAMESPACE" | "GESTA_VAULT_FRESH") {
                    stack.error(format!(
                        "{id}: {} is reserved for vault provisioning",
                        binding.name()
                    ));
                }
            }
            for root in std::iter::once(&vault.root).chain(&vault.older) {
                if let Some(Binding::StoreSecret { secret_id, .. }) =
                    script.bindings.iter().find(|b| b.name() == root)
                {
                    let immutable = secret_id
                        .as_ref()
                        .and_then(Input::reference)
                        .and_then(|r| stack.resources().iter().find(|d| d.fqn == r.fqn))
                        .and_then(|d| d.props.get("immutable"))
                        .and_then(serde_json::Value::as_bool);
                    if immutable != Some(true) {
                        stack.error(format!(
                            "{id}: vault root {root} needs StoreSecret::immutable()"
                        ));
                    }
                }
            }
        }
        script.signed_tokens = true;
        if let Err(error) = check_token_keys(&script, Some(stack)) {
            stack.error(format!("{id}: {error}"));
            // A mistaken `.var(..)` must not put a key into the declared props.
            script.bindings.retain(|b| !matches!(b.name(), TOKEN_KEY | TOKEN_OLDER));
        }
        script.workers_dev = self.workers_dev;
        for flag in self.compatibility_flags {
            script = script.compatibility_flag(flag);
        }
        stack.add(id, script)
    }
}
