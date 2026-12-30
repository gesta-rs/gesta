//! A Gesta model's Worker, declared from the model's manifest.

use std::path::PathBuf;

use gesta_core::{
    BindingKind, Dialect, Manifest,
    bindings::{BlobStore, Postgres, Secret as SecretKind, Sqlite, check_binding_name},
};
pub(crate) use gesta_deploy::requirements::TOKEN_KEY;
use gesta_deploy::requirements::{self, Capability, Issue, Problem, TOKEN_OLDER};
use gesta_iac::{Handle, Input, Secret, Stack};
use gesta_iac_cloudflare::{
    Binding, BuildOptions, Bundle, D1Database, Hyperdrive, KvNamespace, Module, Queue, R2Bucket,
    StoreSecret, WorkerLogs, WorkerScript, WorkerTraces,
};

use crate::WorkerPolicy;
use crate::names::{AnyQueue, BindingName};

/// The compatibility date gesta's runtime is tested with.
pub const COMPATIBILITY_DATE: &str = "2026-11-01";

/// Check known secrets at declaration, then check again after resolving references, before upload.
/// A Secrets Store root is compared by its declared hash. Its value never needs to be read back.
pub(crate) fn check_token_keys(script: &WorkerScript, stack: Option<&Stack>) -> Result<(), String> {
    check_keys(script, stack, stack.is_none())
}

pub(crate) fn check_planned_keys(script: &WorkerScript) -> Result<(), String> {
    check_keys(script, None, false)
}

fn check_keys(script: &WorkerScript, stack: Option<&Stack>, resolved: bool) -> Result<(), String> {
    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    let policy = WorkerPolicy::read(script)?;
    if !policy.signed_tokens {
        return Ok(());
    }
    let stored_root = policy.vault.as_ref().is_some_and(|vault| {
        script.bindings.iter().any(|b| {
            matches!(b, Binding::StoreSecret { name, .. }
                if name == &vault.root || vault.older.contains(name))
        })
    });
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
            Input::Ref(_) if !resolved => continue,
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
            // A store reports only a fingerprint. A 32-byte vault root can also have one
            // padding character, even though a signer must use the unpadded spelling.
            if stored_root {
                seen.insert(Secret::new(name, format!("{key}=")).sha256().to_owned());
            }
        }
    }
    if let Some(vault) = &policy.vault {
        for binding in &script.bindings {
            let name = binding.name();
            if name != vault.root && !vault.older.iter().any(|older| older == name) {
                continue;
            }
            let normalized;
            let hash = match binding {
                Binding::SecretText { secret: Input::Value(secret), .. } => {
                    let text = secret.reveal().map_err(|e| e.to_string())?;
                    let root = text.trim().trim_end_matches('=');
                    if root == text {
                        Some(secret.sha256())
                    } else {
                        normalized = Secret::new(name, root);
                        Some(normalized.sha256())
                    }
                }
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
    Bundle { bundle: Bundle, postgres: bool },
}

impl Origin {
    fn postgres_remedy(&self) -> Option<&'static str> {
        match self {
            Self::Build { options, .. } => {
                let enabled = options.features.iter().any(|features| {
                    features.split([',', ' ']).any(|feature| feature == "postgres")
                });
                (!enabled).then_some("enable the `postgres` Worker feature in BuildOptions")
            }
            Self::Bundle { postgres, .. } => (!postgres)
                .then_some("declare support on the prebuilt bundle with .postgres_support()"),
        }
    }
}

fn capability(binding: &Binding) -> (&str, Capability) {
    let kind = match binding {
        Binding::D1 { .. } => BindingKind::Sql(Dialect::Sqlite),
        Binding::Hyperdrive { .. } => BindingKind::Sql(Dialect::Postgres),
        Binding::Queue { .. } => BindingKind::Queue,
        Binding::R2 { .. } => BindingKind::BlobStore,
        Binding::SecretText { .. } => BindingKind::Secret,
        Binding::StoreSecret { .. } => return (binding.name(), Capability::StoredSecret),
        _ => return (binding.name(), Capability::Other),
    };
    (binding.name(), Capability::Direct(kind))
}

fn diagnostic(issue: Issue<'_>) -> String {
    let name = issue.name;
    let users = if issue.used_by.is_empty() {
        String::new()
    } else {
        format!(" ({})", issue.used_by.join(", "))
    };
    match issue.problem {
        Problem::Duplicate => return format!("duplicate binding {name}{users}; bind it only once"),
        Problem::Reserved => return format!("binding {name} is reserved{users}"),
        Problem::NeedsDirectSecret => {
            return format!("{name} must be a Worker secret bound with .secret(..){users}");
        }
        Problem::Missing if name == TOKEN_KEY => {
            return format!("bind {name} with .secret(..) to sign consistency tokens{users}");
        }
        _ => {}
    }
    let (kind, method) = match issue.expected {
        Some(BindingKind::Sql(Dialect::Sqlite)) => ("D1 database", ".d1(..)"),
        Some(BindingKind::Sql(Dialect::Postgres)) => ("Hyperdrive config", ".hyperdrive(..)"),
        Some(BindingKind::Queue) => ("queue", ".queue(..)"),
        Some(BindingKind::BlobStore) => ("R2 bucket", ".r2(..)"),
        Some(BindingKind::Secret) => ("secret", ".secret(..) or .store_secret(..)"),
        None => return format!("unexpected binding {name}"),
    };
    if issue.problem == Problem::Missing {
        format!("the model needs {kind} binding {name}{users}; bind it with {method}")
    } else {
        let reason =
            if issue.problem == Problem::WrongDialect { " (wrong SQL dialect)" } else { "" };
        format!("binding {name} must be a {kind}{users}{reason}; bind it with {method}")
    }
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
    observability: bool,
    logs: Option<WorkerLogs>,
    traces: Option<WorkerTraces>,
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
        Self::with_origin(manifest, Origin::Bundle { bundle, postgres: false })
    }

    /// Declare that a prebuilt bundle includes Postgres projection support. For a source
    /// build, enable `postgres` in [`BuildOptions::features`] instead.
    #[must_use]
    pub fn postgres_support(mut self) -> Self {
        if let Origin::Bundle { postgres, .. } = &mut self.origin {
            *postgres = true;
        }
        self
    }

    fn with_origin(manifest: Manifest, origin: Origin) -> Self {
        Self {
            manifest,
            origin,
            compatibility_date: COMPATIBILITY_DATE.into(),
            compatibility_flags: Vec::new(),
            bindings: Vec::new(),
            workers_dev: false,
            observability: true,
            logs: None,
            traces: None,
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

    /// Set the legacy observability switch. An inherited active signal still blocks deployment.
    #[must_use]
    pub fn observability(mut self, enabled: bool) -> Self {
        self.observability = enabled;
        self
    }

    /// Manage Workers Logs. Use `WorkerLogs::new(false)` to disable inherited capture.
    #[must_use]
    pub fn logs(mut self, logs: WorkerLogs) -> Self {
        self.logs = Some(logs);
        self
    }

    /// Manage Workers Traces. The guard refuses enabled traces, even at zero sampling.
    #[must_use]
    pub fn traces(mut self, traces: WorkerTraces) -> Self {
        self.traces = Some(traces);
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
    pub fn secret(
        mut self,
        binding: impl BindingName<SecretKind>,
        secret: impl Into<Input<Secret>>,
    ) -> Self {
        self.bindings
            .push(Binding::SecretText { name: binding.into_name(), secret: secret.into() });
        self
    }

    #[must_use]
    pub fn d1(mut self, binding: impl BindingName<Sqlite>, database: &Handle<D1Database>) -> Self {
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
    pub fn r2(mut self, binding: impl BindingName<BlobStore>, bucket: &Handle<R2Bucket>) -> Self {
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

    /// Bind a [`KvNamespace`], for the Worker's own code: a model reads
    /// and writes none.
    #[must_use]
    pub fn kv(mut self, binding: impl Into<String>, namespace: &Handle<KvNamespace>) -> Self {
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
        binding: impl BindingName<SecretKind>,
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
        let class = &self.manifest.class_name;
        let binding = &self.manifest.binding;
        let root = self.manifest.vault.as_ref().map(|v| v.root.as_str());
        // Local development supplies only the missing signer and active root.
        let dev = stack.is_dev();
        let local = [Some(TOKEN_KEY), root].into_iter().flatten().filter_map(|name| {
            (dev && !self.bindings.iter().any(|b| b.name() == name))
                .then_some((name, Capability::Direct(BindingKind::Secret)))
        });
        let supplied = self.bindings.iter().map(capability).chain(local);
        let provisioning = ["GESTA_VAULT_NAMESPACE", "GESTA_VAULT_FRESH"];
        if provisioning.contains(&binding.as_str()) || binding == TOKEN_OLDER {
            stack.error(format!("{id}: binding {binding} is reserved"));
        }
        let reserved = provisioning.into_iter().chain([binding.as_str()]);
        for issue in requirements::validate(&self.manifest, supplied, reserved) {
            stack.error(format!("{id}: {}", diagnostic(issue)));
        }
        if let Some(remedy) = self.origin.postgres_remedy() {
            for required in &self.manifest.bindings {
                if required.kind == BindingKind::Sql(Dialect::Postgres) {
                    stack.error(format!(
                        "{id}: binding {} ({}) needs Postgres support; {remedy}",
                        required.name,
                        required.used_by.join(", ")
                    ));
                }
            }
        }
        for name in [class, binding].into_iter().chain(&self.renamed_from) {
            if let Err(reason) = check_binding_name(name) {
                stack.error(format!("{id}: class or binding name {name:?} {reason}"));
            }
        }
        if self.renamed_from.as_ref() == Some(class)
            || (self.renamed_from.is_some() && self.received_from.is_some())
        {
            stack.error(format!(
                "{id}: rename {class} from a different class, separately from transfer"
            ));
        }
        let bundle = match self.origin {
            Origin::Build { crate_dir, options } => Bundle::build(&crate_dir, options),
            Origin::Bundle { bundle, .. } => Ok(bundle),
        };
        let mut script = match bundle {
            Ok(bundle) => {
                if !bundle.exports.contains(class) {
                    stack.error(format!(
                        "{id}: the Worker does not export the model's Durable Object class {class} \
                         (export_model! must use `class = {class}`)"
                    ));
                }
                if bundle.modules.first().is_none_or(|m| m.name != bundle.main_module) {
                    stack.error(format!("{id}: the bundle must start with its main module"));
                }
                if let Some(old) = &self.renamed_from
                    && bundle.exports.contains(old)
                {
                    stack.error(format!("{id}: remove the old class export {old} before renaming"));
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
        let binding = self.manifest.binding;
        script = match &self.received_from {
            Some(source) => script.receive_class(binding, class.clone(), source),
            None => script.durable_object(binding, class.clone()),
        };
        if let Some(old) = &self.renamed_from {
            script = script.rename_class_aliased(old.clone(), class.clone());
        }
        // The stack still records props on failure. Never serialize a mistaken secret variable.
        script.bindings.extend(self.bindings.into_iter().filter(|b| {
            !matches!(b, Binding::PlainText { name, .. } if matches!(name.as_str(), TOKEN_KEY | TOKEN_OLDER)
                || self.manifest.vault.as_ref().is_some_and(|v| v.root == *name || v.older.contains(name))
                || self.manifest.bindings.iter().any(|r| r.name == *name && r.kind == BindingKind::Secret))
        }));
        let mut policy = WorkerPolicy {
            signed_tokens: true,
            vault: self.manifest.vault,
            ..WorkerPolicy::default()
        };
        if let Some(vault) = &policy.vault {
            policy.vault_model = Some(self.manifest.model);
            policy.vault_retirement = self.retirement;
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
        } else if self.retirement.is_some() {
            stack.error(format!("{id}: cannot retire roots without a vault"));
        }
        policy.write(&mut script);
        if let Err(error) = check_token_keys(&script, Some(stack)) {
            stack.error(format!("{id}: {error}"));
        }
        script.workers_dev = self.workers_dev;
        script.observability = self.observability;
        script.logs = self.logs;
        script.traces = self.traces;
        for flag in self.compatibility_flags {
            script = script.compatibility_flag(flag);
        }
        stack.add(id, script)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_requires_the_worker_feature_not_a_similarly_named_feature() {
        let build = |features: &str| Origin::Build {
            crate_dir: PathBuf::new(),
            options: BuildOptions { features: vec![features.into()], ..BuildOptions::default() },
        };
        assert!(build("postgres-tools").postgres_remedy().is_some());
        assert!(build("admin,postgres").postgres_remedy().is_none());
    }
}
