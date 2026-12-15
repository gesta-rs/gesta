//! A Crucible model's Worker, declared from the model's manifest.

use std::path::PathBuf;

use crucible_core::{
    BindingKind, Manifest,
    bindings::{D1, R2, StoreSecret as StoreSecretKind},
};
use crucible_iac::{Handle, Input, Secret, Stack};

use crate::bundle::{BuildOptions, Bundle};
use crate::d1::D1Database;
use crate::names::{AnyQueue, BindingName};
use crate::queue::Queue;
use crate::r2::R2Bucket;
use crate::secrets_store::StoreSecret;
use crate::worker::{Binding, Module, WorkerScript};

/// The compatibility date crucible's runtime is tested with.
pub const COMPATIBILITY_DATE: &str = "2026-11-01";

enum Origin {
    Build { crate_dir: PathBuf, options: BuildOptions },
    Bundle(Bundle),
}

/// The Worker of a Crucible model (a crate calling `crucible_cloudflare::export_model!`): a
/// [`WorkerScript`] whose Durable Object class and binding come from the model's
/// [`Manifest`], so the two cannot drift apart.
///
/// ```ignore
/// let api = DomainWorker::build(bank_domain::model().manifest(), "examples/bank/bank-worker")
///     .secret("BANK_ACCESS_KEY", key)
///     .workers_dev(true)
///     .add(stack, "api");
/// stack.output("url", api.output::<String>("url"));
/// ```
pub struct DomainWorker {
    manifest: Manifest,
    origin: Origin,
    compatibility_date: String,
    bindings: Vec<Binding>,
    workers_dev: bool,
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
            bindings: Vec::new(),
            workers_dev: false,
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
    /// ([`crucible_core::ModelBuilder::archive`]), say.
    #[must_use]
    pub fn r2(mut self, binding: impl BindingName<R2>, bucket: &Handle<R2Bucket>) -> Self {
        self.bindings
            .push(Binding::R2 { name: binding.into_name(), bucket_name: bucket.output("name") });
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
        self.bindings.push(Binding::StoreSecret {
            name: binding.into_name(),
            store_id: secret.output("store_id"),
            secret_name: secret.output("name"),
        });
        self
    }

    #[must_use]
    pub fn workers_dev(mut self, enabled: bool) -> Self {
        self.workers_dev = enabled;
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
        script = script.durable_object(self.manifest.binding.clone(), class.clone());
        let root = self.manifest.vault.as_ref().map(|vault| vault.root.as_str());
        for required in &self.manifest.bindings {
            let bound = self.bindings.iter().find(|b| b.name() == required.name);
            // `dev` binds a local root the program leaves unbound (`DevConfig::local_root`).
            if bound.is_none() && stack.is_dev() && root == Some(required.name.as_str()) {
                continue;
            }
            let kind = bound.and_then(|b| match b {
                Binding::D1 { .. } => Some(BindingKind::D1),
                Binding::Queue { .. } => Some(BindingKind::Queue),
                Binding::R2 { .. } => Some(BindingKind::R2),
                // A vault root is read as either kind (`crucible_cloudflare::secret`).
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
        script.workers_dev = self.workers_dev;
        stack.add(id, script)
    }
}
