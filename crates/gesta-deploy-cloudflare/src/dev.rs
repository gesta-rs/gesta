//! Application commands and local model bindings for the Cloudflare runner.

use std::io::Write as _;
use std::path::Path;
use std::process::ExitCode;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use gesta_iac::seal::KeyWrapper;
use gesta_iac::secrets::SecretSource;
use gesta_iac::{Secret, Stack, StageAddress, StoreBackend, StoreChoice};
use gesta_iac_cloudflare::{Api, Runner as Cloudflare, WorkerScript};

use crate::domain::{TOKEN_KEY, check_token_keys};
use crate::{DomainGuard, WorkerPolicy, admin};

/// The Cloudflare CLI with application administration, deployment checks and model `dev` keys.
pub struct Runner {
    cloudflare: Cloudflare,
    admin_key: Option<String>,
}

impl Runner {
    /// Use the process environment as the initial secret source.
    pub fn new(stack: impl Into<String>) -> Self {
        Self { cloudflare: Cloudflare::new(stack), admin_key: None }
    }

    /// Select the project for deployment, administration and local development.
    /// See [`gesta_iac_cloudflare::Runner::project`] for legacy store limits.
    pub fn project(mut self, project: impl Into<String>) -> Self {
        self.cloudflare = self.cloudflare.project(project);
        self
    }

    /// The default Worker for `dev` and administration. `--worker` overrides it.
    pub fn worker(mut self, fqn: impl Into<String>) -> Self {
        self.cloudflare = self.cloudflare.worker(fqn);
        self
    }

    /// Where state lives when neither `--state` nor `GESTA_STATE` selects a store.
    pub fn state(mut self, choice: StoreChoice) -> Self {
        self.cloudflare = self.cloudflare.state(choice);
        self
    }

    /// Register a state backend and its commands.
    pub fn backend(mut self, backend: impl StoreBackend + 'static) -> Self {
        self.cloudflare = self.cloudflare.backend(backend);
        self
    }

    /// Resolve additional secret sources for each stage.
    pub fn secrets(
        mut self,
        sources: impl Fn(&StageAddress) -> Vec<Box<dyn SecretSource>> + 'static,
    ) -> Self {
        self.cloudflare = self.cloudflare.secrets(sources);
        self
    }

    /// Keys that open the stage's sealed state, including for `dev` and admin commands.
    pub fn key_wrappers(
        mut self,
        keys: impl Fn(&StageAddress) -> Vec<Box<dyn KeyWrapper>> + 'static,
    ) -> Self {
        self.cloudflare = self.cloudflare.key_wrappers(keys);
        self
    }

    /// Leave the process environment out of the secret sources.
    pub fn without_env(mut self) -> Self {
        self.cloudflare = self.cloudflare.without_env();
        self
    }

    /// The bearer secret for application commands. Without it, commands send no key and
    /// deployment refuses to retire older vault roots.
    pub fn admin_key(mut self, secret: impl Into<String>) -> Self {
        self.admin_key = Some(secret.into());
        self
    }

    /// Run the command named by the process's arguments.
    pub async fn run(self, program: impl Fn(&mut Stack)) -> ExitCode {
        let args = match self.cloudflare.arguments() {
            Ok(args) => args,
            Err(code) => return code,
        };
        if args.first().is_some_and(|command| admin::handles(command)) {
            return admin::run(&self.cloudflare, &args, self.admin_key.as_deref()).await;
        }
        let guard = DomainGuard::new(None);
        let declare = |stack: &mut Stack| {
            program(stack);
            if !stack.is_dev()
                && let Some(name) = &self.admin_key
                && stack.resources().iter().any(|r| r.props.get("vault_retirement").is_some())
                && stack.check_legacy_layout().is_ok()
                && let Ok(key) = stack.secret(name)
            {
                guard.set_admin_key(key);
            }
        };
        let api = || Api::from_env().with_guard(guard.clone());
        self.cloudflare.run_with(&args, declare, api, bindings).await
    }
}

fn bindings(
    stack: &Stack,
    local: &str,
    mut script: WorkerScript,
    dir: &Path,
) -> Result<WorkerScript, String> {
    let policy = WorkerPolicy::read(&script)?;
    if !policy.signed_tokens && policy.vault.is_none() {
        return Ok(script);
    }
    std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let state = dir.join("state").try_exists().map_err(|e| e.to_string())?;
    if let Some(vault) = &policy.vault
        && !script.bindings.iter().any(|binding| binding.name() == vault.root)
    {
        let root = local_key(dir, "vault-root", state)?;
        script = script.secret(vault.root.clone(), Secret::new(&vault.root, root));
    }
    if policy.signed_tokens && !script.bindings.iter().any(|binding| binding.name() == TOKEN_KEY) {
        let key = local_key(dir, "token-key", state)?;
        script = script.secret(TOKEN_KEY, Secret::new(TOKEN_KEY, key));
    }
    check_token_keys(&script, Some(stack))?;
    if let Some(model) = policy.vault_model {
        script = script.var("GESTA_VAULT_NAMESPACE", format!("{local}-{model}"));
        // A directory predating the inventory index cannot prove coverage.
        let marker = dir.join("vault-indexed");
        if !state {
            std::fs::write(&marker, "1").map_err(|e| format!("{}: {e}", marker.display()))?;
        }
        if marker.is_file() {
            script = script.var("GESTA_VAULT_FRESH", "1");
        }
    }
    Ok(script)
}

/// Never replace a lost key for a directory that already contains local data.
fn local_key(dir: &Path, file: &str, state: bool) -> Result<String, String> {
    let path = dir.join(file);
    let io = |e: std::io::Error| format!("{}: {e}", path.display());
    let read = || {
        let text = std::fs::read_to_string(&path).map_err(io)?;
        let key = text.trim();
        if URL_SAFE_NO_PAD.decode_slice(key, &mut [0; 32]) != Ok(32) {
            return Err(format!("{}: expected 32 bytes of unpadded base64url", path.display()));
        }
        Ok(key.to_owned())
    };
    if state || path.try_exists().map_err(io)? {
        return read();
    }
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| format!("cannot make local {file}: {e}"))?;
    let key = URL_SAFE_NO_PAD.encode(bytes);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    match options.open(&path) {
        Ok(mut file) => {
            writeln!(file, "{key}").map_err(io)?;
            Ok(key)
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => read(),
        Err(e) => Err(io(e)),
    }
}

#[cfg(test)]
mod tests {
    use gesta_core::{BindingKind, Manifest, RequiredBinding, VaultManifest};
    use gesta_iac_cloudflare::{Bundle, Module, render_dev_with, write_dev};

    use super::*;
    use crate::DomainWorker;

    #[test]
    fn administration_resolves_the_selected_project_before_loading_secrets() {
        let runner = Runner::new("backend").project("bank").without_env().secrets(|stage| {
            assert_eq!(stage.project(), "bank");
            Vec::new()
        });
        let (stage, _) = pollster::block_on(runner.cloudflare.stage(Some("prod"))).unwrap();
        assert_eq!(stage.to_string(), "bank/backend/prod");
    }

    fn sealing_manifest() -> Manifest {
        Manifest {
            model: "App".into(),
            class_name: "AppDomain".into(),
            binding: "DOMAIN".into(),
            wire_rev: 1,
            aggregates: Vec::new(),
            views: Vec::new(),
            policies: Vec::new(),
            projections: Vec::new(),
            bindings: vec![
                RequiredBinding {
                    name: "VAULT_ROOT".into(),
                    kind: BindingKind::Secret,
                    used_by: vec!["the vault".into()],
                },
                RequiredBinding {
                    name: TOKEN_KEY.into(),
                    kind: BindingKind::Secret,
                    used_by: vec!["tokens".into()],
                },
            ],
            vault: Some(VaultManifest { root: "VAULT_ROOT".into(), older: Vec::new() }),
        }
    }

    fn sealing_worker(root: Option<&str>, signer: Option<&str>) -> Stack {
        let mut stack = Stack::for_dev(StageAddress::in_default("app", "dev").unwrap());
        let bundle = Bundle {
            main_module: "index.js".into(),
            modules: vec![Module::text("index.js", "export class AppDomain {}")],
            exports: vec!["AppDomain".into()],
        };
        let mut worker = DomainWorker::from_bundle(sealing_manifest(), bundle);
        if let Some(value) = root {
            worker = worker.secret("VAULT_ROOT", Secret::new("VAULT_ROOT", value));
        }
        if let Some(value) = signer {
            worker = worker.secret(TOKEN_KEY, Secret::new("SIGNER", value));
        }
        worker.add(&mut stack, "api");
        assert_eq!(stack.errors(), [] as [String; 0]);
        stack
    }

    #[test]
    fn a_worker_cannot_build_over_another_resource_type() {
        let mut stack = Stack::for_dev(StageAddress::in_default("app", "dev").unwrap());
        stack.add("api", gesta_iac_cloudflare::Queue::default());
        DomainWorker::build(sealing_manifest(), "missing-crate").add(&mut stack, "api");
        assert!(stack.errors().iter().any(|error| error.contains("requires typed state")));
    }

    #[test]
    fn nested_workers_cannot_create_local_keys_for_a_root_sibling() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("dev");
        let mut stack = sealing_worker(None, None);
        let parent = stack.add("jobs", gesta_iac_cloudflare::Queue::default());
        stack.children(&parent, |scope| {
            scope.add("api", WorkerScript::new(Module::text("index.js", ""), "2026-11-01"));
        });
        let error = render_dev_with(&stack, Some("api"), &dir, bindings).unwrap_err();
        assert!(error.contains("requires typed state"), "{error}");
        assert!(!dir.exists());
    }

    #[test]
    fn local_keys_and_the_vault_index_survive_restart() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let stack = sealing_worker(None, None);
        let render = || render_dev_with(&stack, None, dir, bindings).unwrap();
        let first = render();
        write_dev(&first, stack.stage(), dir).unwrap();
        assert_eq!(first.config["vars"]["GESTA_VAULT_NAMESPACE"], "app-dev-api-App");
        assert_eq!(first.config["vars"]["GESTA_VAULT_FRESH"], "1");
        let read = |file: &str| std::fs::read_to_string(dir.join(file)).unwrap();
        let root = read("vault-root");
        let key = read("token-key");
        assert_eq!(root.trim().len(), 43);
        assert_ne!(root, key);
        let vars = read(".dev.vars");
        assert!(vars.contains(&format!("VAULT_ROOT=\"{}\"", root.trim())));
        assert!(vars.contains(&format!("GESTA_TOKEN_KEY=\"{}\"", key.trim())));
        assert!(!read("wrangler.jsonc").contains(key.trim()));
        std::fs::create_dir(dir.join("state")).unwrap();
        let second = render();
        write_dev(&second, stack.stage(), dir).unwrap();
        assert_eq!(read(".dev.vars"), vars);
        assert_eq!(second.config["vars"]["GESTA_VAULT_FRESH"], "1");
        #[cfg(unix)]
        for file in ["vault-root", "token-key", ".dev.vars"] {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(dir.join(file)).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        std::fs::remove_file(dir.join("vault-indexed")).unwrap();
        assert!(render().config["vars"].get("GESTA_VAULT_FRESH").is_none());
        assert!(!dir.join("vault-indexed").exists());
        std::fs::remove_file(dir.join("vault-root")).unwrap();
        let error = render_dev_with(&stack, None, dir, bindings).unwrap_err();
        assert!(error.contains("vault-root"), "{error}");
        assert!(!dir.join("vault-root").exists());
    }

    #[test]
    fn explicit_secrets_win_without_leaking_into_debug_or_config() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let root = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let signer = "avmCGh1uVCoP4zswYCnaCZGK2SWyyo_3XiL8_cCR76Y";
        let stack = sealing_worker(Some(root), Some(signer));
        let rendered = render_dev_with(&stack, None, dir, bindings).unwrap();
        assert!(!dir.join("vault-root").exists() && !dir.join("token-key").exists());
        assert!(rendered.dev_vars.iter().any(|(n, v)| n == "VAULT_ROOT" && v == root));
        assert!(rendered.dev_vars.iter().any(|(n, v)| n == TOKEN_KEY && v == signer));
        let shown = format!("{rendered:?} {}", rendered.config);
        assert!(!shown.contains(signer) && !shown.contains(root));
    }
}
