//! `dev`: run a stack's Worker locally under `wrangler dev`, with the bindings the stack declares.
//!
//! The stack program runs as for a deploy (so a [`DomainWorker`](crate::DomainWorker) is built),
//! on a stack that says [`Stack::is_dev`]. From what it declares, `dev` renders
//! `wrangler.jsonc` into the Worker's directory ([`dev_dir`]: `.gesta/dev/{stage}/` for the
//! default Worker, `.gesta/dev/{stage}/workers/{fqn}/` for another): the Worker's main module, its Durable Object classes,
//! D1 databases (with their migrations written out as a `migrations_dir`), queue producers, the
//! stack's consumers of those queues, R2 buckets, KV namespaces, Secrets Store secrets, Hyperdrive
//! bindings and vars; Worker secrets that have a value go to `.dev.vars`. A Hyperdrive config's local
//! connection string ([`Hyperdrive::local`](crate::Hyperdrive::local)) goes to wrangler in its
//! environment, never to a file. For a model, `dev` makes and keeps any unbound signing key in
//! `token-key` and vault root in `vault-root`. It then applies the migrations to the local databases,
//! puts each Secrets Store secret's value in the local store (`wrangler secrets-store secret
//! create`, the value on stdin) and runs `wrangler dev`, with `GESTA_ROW_LOG` on. It relays
//! wrangler's output unchanged and keeps the rows lines' totals in `rows.json` ([`crate::rows`]).
//! Local state lives in the Worker's directory, under `state`. Nothing in the account is touched.

use std::{
    io::{IsTerminal, Write as _},
    path::{Path, PathBuf},
    process::{Command, ExitCode},
    rc::Rc,
};

use gesta_iac::seal::{KeyWrapper, KeysFn, state_keys};
use gesta_iac::secrets::{Env, SecretSource, Secrets, SourcesFn};
use gesta_iac::style::{self, ColorChoice, Role, Styles};
use gesta_iac::{
    Declared, Input, Resource, STATE_DIR, Secret, SelectedStore, Stack, StageId, StoreBackend,
    StoreChoice,
};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value as Json, json};

use crate::{
    Api, Binding, D1Database, Hyperdrive, KvNamespace, MigrationFile, Queue, QueueConsumer,
    R2Bucket, SecretsStore, Source, StoreSecret, WorkerScript,
    api::set,
    providers,
    rows::{ROW_LOG_VAR, ROWS_FILE},
};

/// Where `dev` writes, relative to the working directory.
pub const DEV_DIR: &str = ".gesta/dev";

/// The wrangler `dev` runs, through npx.
pub const WRANGLER: &str = "wrangler@4";

/// What `dev` writes for one stage.
#[derive(Clone, PartialEq)]
pub struct DevConfig {
    /// `wrangler.jsonc`.
    pub config: Json,
    /// `.dev.vars`: secrets that have a value in this process.
    pub dev_vars: Vec<(String, String)>,
    /// Per D1 binding with migrations: the binding, its directory (under the stage's directory)
    /// and the files to write there.
    pub migrations: Vec<(String, String, Vec<MigrationFile>)>,
    /// Inline modules to write (under `worker/`), when the main module is not a file.
    pub modules: Vec<(String, String)>,
    /// Secrets Store secrets to put in the local store before `wrangler dev` starts.
    pub store_secrets: Vec<LocalStoreSecret>,
    /// The vault's root binding, when the program binds none: [`write()`] binds a local root,
    /// made once into `vault-root` under the stage's directory and kept, so local sealed data
    /// survives restarts.
    pub local_root: Option<String>,
    /// [`write()`] makes and keeps a local `GESTA_TOKEN_KEY` in `token-key` when the model's
    /// Worker has no explicit signer.
    pub local_token_key: bool,
    /// Per Hyperdrive binding, its local connection string: `wrangler dev` gets it in its
    /// environment ([`local_connection_env`]), so it never touches disk.
    pub hyperdrive: Vec<(String, Secret)>,
}

impl std::fmt::Debug for DevConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `dev_vars` contains the actual Worker secrets.
        f.debug_struct("DevConfig")
            .field("config", &self.config)
            .field("local_root", &self.local_root)
            .field("local_token_key", &self.local_token_key)
            .finish_non_exhaustive()
    }
}

/// The variable `wrangler dev` reads a Hyperdrive binding's local connection string from.
pub fn local_connection_env(binding: &str) -> String {
    format!("CLOUDFLARE_HYPERDRIVE_LOCAL_CONNECTION_STRING_{binding}")
}

/// A Secrets Store secret for the local store.
#[derive(Clone, Debug, PartialEq)]
pub struct LocalStoreSecret {
    /// The local store's id.
    pub store: String,
    pub name: String,
    pub scopes: Vec<String>,
    pub value: Secret,
}

fn props<R: Resource + DeserializeOwned>(declared: &Declared) -> Result<R, String> {
    serde_json::from_value(declared.props.clone())
        .map_err(|e| format!("cannot read {} ({}): {e}", declared.fqn, declared.resource_type))
}

/// A name for a resource that exists only locally.
fn local_name(stage: &StageId, fqn: &str) -> String {
    format!("{}-{}-{}", stage.stack(), stage.stage(), fqn.replace('/', "-"))
}

/// The value bound as `binding`. Another stage's outputs were read before rendering; a value
/// from a resource of this stack is known only to a deploy.
fn known<'a, T>(binding: &str, input: &'a Input<T>) -> Result<&'a T, String> {
    input.get().map_err(|e| format!("{binding} is bound to {}, which only a deploy knows", e.0))
}

/// The resource of type `R` that `input` references, if it is a reference.
fn referenced<'a, R: Resource>(
    stack: &'a Stack,
    input: &Input<String>,
) -> Result<Option<&'a Declared>, String> {
    let Some(reference) = input.reference() else { return Ok(None) };
    let declared = stack
        .resources()
        .iter()
        .find(|d| d.fqn == reference.fqn)
        .ok_or_else(|| format!("{reference} is not declared"))?;
    if declared.resource_type != R::TYPE {
        return Err(format!("{reference} is a {}, not a {}", declared.resource_type, R::TYPE));
    }
    Ok(Some(declared))
}

/// The local name of the queue `input` names: a declared [`Queue`]'s fixed name or a local one,
/// or the literal name.
fn queue_name(stack: &Stack, input: &Input<String>) -> Result<String, String> {
    match referenced::<Queue>(stack, input)? {
        Some(declared) => {
            let queue: Queue = props(declared)?;
            Ok(queue.name.unwrap_or_else(|| local_name(stack.stage(), &declared.fqn)))
        }
        None => input.get().cloned().map_err(|e| e.to_string()),
    }
}

/// The local name of the R2 bucket `input` names: a declared [`R2Bucket`]'s fixed name or a
/// local one, or the literal name.
fn bucket_name(stack: &Stack, input: &Input<String>) -> Result<String, String> {
    match referenced::<R2Bucket>(stack, input)? {
        Some(declared) => {
            let bucket: R2Bucket = props(declared)?;
            Ok(bucket.name.unwrap_or_else(|| local_name(stack.stage(), &declared.fqn)))
        }
        None => input.get().cloned().map_err(|e| e.to_string()),
    }
}

/// The local id of the KV namespace `input` names: a declared [`KvNamespace`]'s fixed title or a
/// local name, or the literal id. Wrangler keeps a local namespace per id it is given.
fn namespace_id(stack: &Stack, input: &Input<String>) -> Result<String, String> {
    match referenced::<KvNamespace>(stack, input)? {
        Some(declared) => {
            let namespace: KvNamespace = props(declared)?;
            Ok(namespace.title.unwrap_or_else(|| local_name(stack.stage(), &declared.fqn)))
        }
        None => input.get().cloned().map_err(|e| e.to_string()),
    }
}

/// The local id of the Secrets Store `input` names: a declared [`SecretsStore`]'s fixed name or a
/// local one, or the literal id.
fn store_id(stack: &Stack, input: &Input<String>) -> Result<String, String> {
    match referenced::<SecretsStore>(stack, input)? {
        Some(declared) => {
            let store: SecretsStore = props(declared)?;
            Ok(store.name.unwrap_or_else(|| local_name(stack.stage(), &declared.fqn)))
        }
        None => input.get().cloned().map_err(|e| e.to_string()),
    }
}

/// Render the local configuration for Worker `worker` (or the stack's only Worker), with paths
/// under `dir` (absolute, so wrangler can run from anywhere).
pub fn render(stack: &Stack, worker: Option<&str>, dir: &Path) -> Result<DevConfig, String> {
    let scripts: Vec<&Declared> =
        stack.resources().iter().filter(|d| d.resource_type == WorkerScript::TYPE).collect();
    let declared = match (worker, scripts.as_slice()) {
        (Some(fqn), _) => scripts
            .iter()
            .find(|d| d.fqn == fqn)
            .ok_or_else(|| format!("the stack declares no Worker {fqn:?}"))?,
        (None, [only]) => only,
        (None, []) => return Err("the stack declares no Worker".into()),
        (None, several) => {
            let names: Vec<&str> = several.iter().map(|d| d.fqn.as_str()).collect();
            return Err(format!(
                "the stack declares several Workers ({}); pick one with --worker",
                names.join(", ")
            ));
        }
    };
    let script: WorkerScript = props(declared)?;
    crate::domain::check_token_keys(&script, Some(stack))?;
    let stage = stack.stage();

    let mut modules = Vec::new();
    let all_files = script.modules.iter().all(|m| matches!(m.source, Source::File { .. }));
    let main = match script.modules.iter().find(|m| m.name == script.main_module) {
        Some(module) => match &module.source {
            Source::File { path, .. } if all_files => path.clone(),
            _ => {
                for module in &script.modules {
                    let text = match &module.source {
                        Source::Text(text) => text.clone(),
                        Source::File { path, .. } => std::fs::read_to_string(path)
                            .map_err(|e| format!("cannot read module {}: {e}", path.display()))?,
                    };
                    modules.push((module.name.clone(), text));
                }
                dir.join("worker").join(&script.main_module)
            }
        },
        None => return Err(format!("{}: no module named {}", declared.fqn, script.main_module)),
    };

    let (mut objects, mut databases, mut producers) = (Vec::new(), Vec::new(), Vec::new());
    let (mut buckets, mut store_bindings, mut store_secrets) = (Vec::new(), Vec::new(), Vec::new());
    let (mut vars, mut dev_vars, mut migrations) = (Map::new(), Vec::new(), Vec::new());
    let (mut hyperdrives, mut hyperdrive) = (Vec::new(), Vec::new());
    let mut namespaces = Vec::new();
    for binding in &script.bindings {
        match binding {
            Binding::DurableObjectNamespace { name, class_name, script_name } => {
                let mut entry = json!({ "name": name, "class_name": class_name });
                if let Some(host) = script_name {
                    let host = match referenced::<WorkerScript>(stack, host)? {
                        Some(target) => {
                            let worker: WorkerScript = props(target)?;
                            worker.name.unwrap_or_else(|| local_name(stage, &target.fqn))
                        }
                        None => host.get().map_err(|e| e.to_string())?.clone(),
                    };
                    set(&mut entry, "script_name", json!(host));
                }
                objects.push(entry);
            }
            Binding::D1 { name, database_id } => {
                let mut entry = json!({ "binding": name });
                match referenced::<D1Database>(stack, database_id)? {
                    Some(target) => {
                        let db: D1Database = props(target)?;
                        let local =
                            db.name.clone().unwrap_or_else(|| local_name(stage, &target.fqn));
                        set(&mut entry, "database_name", json!(local));
                        set(&mut entry, "database_id", json!(local));
                        if !db.migrations.is_empty() {
                            let subdir = format!("migrations/{}", target.fqn.replace('/', "-"));
                            set(&mut entry, "migrations_dir", json!(dir.join(&subdir)));
                            migrations.push((name.clone(), subdir, db.migrations));
                        }
                    }
                    None => {
                        let id = database_id.get().map_err(|e| e.to_string())?;
                        set(&mut entry, "database_name", json!(id));
                        set(&mut entry, "database_id", json!(id));
                    }
                }
                databases.push(entry);
            }
            Binding::Queue { name, queue_name: queue } => {
                producers.push(json!({ "binding": name, "queue": queue_name(stack, queue)? }));
            }
            Binding::R2 { name, bucket_name: bucket } => {
                buckets
                    .push(json!({ "binding": name, "bucket_name": bucket_name(stack, bucket)? }));
            }
            Binding::KvNamespace { name, namespace_id: namespace } => {
                namespaces.push(json!({ "binding": name, "id": namespace_id(stack, namespace)? }));
            }
            // Wrangler wants an id, which only a deploy knows; locally it connects to the
            // string in its environment instead.
            Binding::Hyperdrive { name, id } => {
                let Some(target) = referenced::<Hyperdrive>(stack, id)? else {
                    return Err(format!(
                        "{name} is bound to a Hyperdrive config by id; dev needs a declared \
                         Hyperdrive with a local connection string"
                    ));
                };
                let config: Hyperdrive = props(target)?;
                let local = config.local.ok_or_else(|| {
                    format!(
                        "{} has no local connection string for dev: pass one to \
                         Hyperdrive::local, from a secret source",
                        target.fqn
                    )
                })?;
                let id = config.name.unwrap_or_else(|| local_name(stage, &target.fqn));
                hyperdrives.push(json!({ "binding": name, "id": id }));
                hyperdrive.push((name.clone(), local));
            }
            Binding::PlainText { name, text } => {
                vars.insert(name.clone(), json!(known(name, text)?));
            }
            Binding::SecretText { name, secret } => {
                if let Ok(value) = known(name, secret)?.reveal() {
                    dev_vars.push((name.clone(), value));
                }
            }
            // Bound from the local store, which `dev` fills before wrangler starts. A secret with
            // no value in this process is left out, as a Worker secret is.
            Binding::StoreSecret { name, store_id: store, secret_name, .. } => {
                match referenced::<StoreSecret>(stack, secret_name)? {
                    Some(target) => {
                        let secret: StoreSecret = props(target)?;
                        if secret.value.reveal().is_err() {
                            continue;
                        }
                        let local = LocalStoreSecret {
                            store: store_id(stack, &secret.store)?,
                            name: secret.name.unwrap_or_else(|| local_name(stage, &target.fqn)),
                            scopes: secret.scopes,
                            value: secret.value,
                        };
                        store_bindings.push(json!({
                            "binding": name,
                            "store_id": local.store,
                            "secret_name": local.name,
                        }));
                        store_secrets.push(local);
                    }
                    // Named literally: bound as it is, and its value is the user's to set.
                    None => store_bindings.push(json!({
                        "binding": name,
                        "store_id": store_id(stack, store)?,
                        "secret_name": secret_name.get().map_err(|e| e.to_string())?,
                    })),
                }
            }
        }
    }

    if let Some(model) = &script.vault_model {
        let namespace = format!("{}-{model}", local_name(stage, &declared.fqn));
        vars.insert("GESTA_VAULT_NAMESPACE".into(), json!(namespace));
        // Never certify a pre-existing wrangler directory on first use after an upgrade.
        if !dir.join("state").exists() || dir.join("vault-indexed").is_file() {
            vars.insert("GESTA_VAULT_FRESH".into(), json!("1"));
        }
    }

    let mut consumers = Vec::new();
    for declared_consumer in
        stack.resources().iter().filter(|d| d.resource_type == QueueConsumer::TYPE)
    {
        let consumer: QueueConsumer = props(declared_consumer)?;
        let by_this_worker = consumer.script.reference().is_some_and(|r| r.fqn == declared.fqn);
        if !by_this_worker {
            continue;
        }
        let mut entry = json!({ "queue": queue_name(stack, &consumer.queue)? });
        let settings = &consumer.settings;
        let mut put = |key: &str, value: Option<u32>| {
            if let Some(value) = value {
                set(&mut entry, key, json!(value));
            }
        };
        put("max_batch_size", settings.batch_size);
        put("max_batch_timeout", settings.max_wait_time_ms.map(|ms| ms.div_ceil(1000)));
        put("max_retries", settings.max_retries);
        put("max_concurrency", settings.max_concurrency);
        put("retry_delay", settings.retry_delay);
        if let Some(dead) = &consumer.dead_letter_queue {
            set(&mut entry, "dead_letter_queue", json!(queue_name(stack, dead)?));
        }
        consumers.push(entry);
    }

    let mut config = json!({
        "name": script.name.clone().unwrap_or_else(|| local_name(stage, &declared.fqn)),
        "main": main,
        "compatibility_date": script.compatibility_date,
    });
    if !script.compatibility_flags.is_empty() {
        set(&mut config, "compatibility_flags", json!(script.compatibility_flags));
    }
    if !objects.is_empty() {
        set(&mut config, "durable_objects", json!({ "bindings": objects }));
    }
    if !script.durable_object_classes.is_empty() {
        let classes = &script.durable_object_classes;
        set(&mut config, "migrations", json!([{ "tag": "v1", "new_sqlite_classes": classes }]));
    }
    if !databases.is_empty() {
        set(&mut config, "d1_databases", json!(databases));
    }
    if !producers.is_empty() || !consumers.is_empty() {
        set(&mut config, "queues", json!({ "producers": producers, "consumers": consumers }));
    }
    if !buckets.is_empty() {
        set(&mut config, "r2_buckets", json!(buckets));
    }
    if !namespaces.is_empty() {
        set(&mut config, "kv_namespaces", json!(namespaces));
    }
    if !hyperdrives.is_empty() {
        set(&mut config, "hyperdrive", json!(hyperdrives));
    }
    if !store_bindings.is_empty() {
        set(&mut config, "secrets_store_secrets", json!(store_bindings));
    }
    if !vars.is_empty() {
        set(&mut config, "vars", Json::Object(vars));
    }
    let local_root = script
        .vault
        .as_ref()
        .map(|vault| vault.root.clone())
        .filter(|root| !script.bindings.iter().any(|binding| binding.name() == root));
    let local_token_key = script.signed_tokens
        && !script.bindings.iter().any(|binding| binding.name() == crate::domain::TOKEN_KEY);
    Ok(DevConfig {
        config,
        dev_vars,
        migrations,
        modules,
        store_secrets,
        local_root,
        local_token_key,
        hyperdrive,
    })
}

/// A local secret for this Worker, made once and kept (32 random bytes in base64url, mode 0600).
/// Losing `token-key` invalidates outstanding tokens. Losing `vault-root` loses sealed data.
fn local_key(dir: &Path, file: &str) -> Result<String, String> {
    use base64::Engine as _;
    let path = dir.join(file);
    let read = |path: &Path| {
        std::fs::read_to_string(path)
            .map(|text| text.trim().to_owned())
            .map_err(|e| format!("{}: {e}", path.display()))
    };
    if path.exists() {
        return read(&path);
    }
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| format!("cannot make local {file}: {e}"))?;
    let key = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    match options.open(&path) {
        Ok(mut file) => {
            writeln!(file, "{key}").map_err(|e| format!("{}: {e}", path.display()))?;
            Ok(key)
        }
        // Another `dev` made it first: use theirs.
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => read(&path),
        Err(e) => Err(format!("{}: {e}", path.display())),
    }
}

/// A `.dev.vars` value: double-quoted, with backslashes, quotes and newlines escaped.
fn dotenv_quote(value: &str) -> String {
    let escaped = value.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
    format!("\"{escaped}\"")
}

/// Where `dev` renders `worker` and keeps its local state, under `cwd`: `.gesta/dev/{stage}/`
/// for the default Worker (`default`, the program's [`Runner::worker`], or the stack's only
/// Worker), and `.gesta/dev/{stage}/workers/{fqn}/` (`/` written `.`) for any other, so two
/// `dev` processes of one stage never share a config, vars or local state.
pub fn dev_dir(cwd: &Path, stack: &Stack, worker: Option<&str>, default: Option<&str>) -> PathBuf {
    let stage = cwd.join(DEV_DIR).join(stack.stage().stage());
    let only = || {
        let mut scripts =
            stack.resources().iter().filter(|d| d.resource_type == WorkerScript::TYPE);
        match (scripts.next(), scripts.next()) {
            (Some(only), None) => Some(only.fqn.clone()),
            _ => None,
        }
    };
    let default = default.map(str::to_string).or_else(only);
    match worker {
        Some(fqn) if default.as_deref() != Some(fqn) => {
            stage.join("workers").join(fqn.replace('/', "."))
        }
        _ => stage,
    }
}

/// Write `rendered` under `dir`; returns the path of `wrangler.jsonc`.
pub fn write(rendered: &DevConfig, stage: &StageId, dir: &Path) -> Result<PathBuf, String> {
    let io = |what: &Path, e: std::io::Error| format!("{}: {e}", what.display());
    std::fs::create_dir_all(dir).map_err(|e| io(dir, e))?;
    if rendered.config.pointer("/vars/GESTA_VAULT_FRESH").and_then(Json::as_str) == Some("1") {
        let marker = dir.join("vault-indexed");
        std::fs::write(&marker, "1").map_err(|e| io(&marker, e))?;
    }
    let config_path = dir.join("wrangler.jsonc");
    let text = serde_json::to_string_pretty(&rendered.config).map_err(|e| e.to_string())?;
    let header = format!(
        "// Generated by gesta from stack {}, stage {}. Changes are overwritten.\n",
        stage.stack(),
        stage.stage()
    );
    std::fs::write(&config_path, header + &text + "\n").map_err(|e| io(&config_path, e))?;

    let vars_path = dir.join(".dev.vars");
    let root = rendered.local_root.as_ref().map(|_| local_key(dir, "vault-root")).transpose()?;
    let signer = rendered.local_token_key.then(|| local_key(dir, "token-key")).transpose()?;
    if rendered.dev_vars.is_empty() && root.is_none() && signer.is_none() {
        match std::fs::remove_file(&vars_path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(io(&vars_path, e)),
            _ => {}
        }
    } else {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(&vars_path).map_err(|e| io(&vars_path, e))?;
        let mut bind = |name: &str, value: &str| {
            writeln!(file, "{name}={}", dotenv_quote(value)).map_err(|e| io(&vars_path, e))
        };
        for (name, value) in &rendered.dev_vars {
            bind(name, value)?;
        }
        if let (Some(name), Some(key)) = (&rendered.local_root, root) {
            bind(name, &key)?;
        }
        if let Some(key) = signer {
            bind(crate::domain::TOKEN_KEY, &key)?;
        }
    }

    for (_, subdir, files) in &rendered.migrations {
        let path = dir.join(subdir);
        match std::fs::remove_dir_all(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(io(&path, e)),
            _ => {}
        }
        std::fs::create_dir_all(&path).map_err(|e| io(&path, e))?;
        for file in files {
            gesta_core::check_migration_name(&file.name)?;
            let target = path.join(&file.name);
            std::fs::write(&target, &file.sql).map_err(|e| io(&target, e))?;
        }
    }
    for (name, text) in &rendered.modules {
        let target = dir.join("worker").join(name);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|e| io(parent, e))?;
        }
        std::fs::write(&target, text).map_err(|e| io(&target, e))?;
    }
    Ok(config_path)
}

const USAGE: &str = "\
usage: <program> dev [--stage STAGE] [--worker FQN] [--port PORT] [--render-only] [--state STORE]
                     [--color WHEN] [-- WRANGLER ARGS]

Run the stack's Worker locally under wrangler dev, with the D1 databases (migrated), queues, R2
buckets, Secrets Store secrets (put in the local store) and vars the stack declares. Writes
.gesta/dev/STAGE/ (another Worker than the default: .gesta/dev/STAGE/workers/FQN/) and touches
nothing in the account. A stack that references other stages
reads their outputs from the store --state or GESTA_STATE names, as deploy does.
wrangler runs with GESTA_ROW_LOG on: each Durable Object call that writes rows logs a line, and
dev keeps their totals in rows.json beside the rendered config, by object type and entry point,
written each second while lines arrive. Ctrl-C stops wrangler, then dev prints the totals and
exits with wrangler's status.
--color (auto, always or never) works as for the other commands, and wrangler follows it.";

#[derive(Debug)]
struct DevArgs {
    stage: Option<String>,
    store: Option<String>,
    worker: Option<String>,
    port: String,
    render_only: bool,
    color: ColorChoice,
    wrangler: Vec<String>,
}

fn parse(args: &[String]) -> Result<DevArgs, String> {
    let mut parsed = DevArgs {
        stage: None,
        store: None,
        worker: None,
        port: "8787".into(),
        render_only: false,
        color: ColorChoice::Auto,
        wrangler: Vec::new(),
    };
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let mut value = |name: &str| iter.next().cloned().ok_or(format!("{name} needs a value"));
        match arg.as_str() {
            "--stage" => parsed.stage = Some(value("--stage")?),
            "--state" => parsed.store = Some(value("--state")?),
            other if other.starts_with("--state=") => {
                parsed.store = other.strip_prefix("--state=").map(str::to_owned);
            }
            "--worker" => parsed.worker = Some(value("--worker")?),
            "--port" => parsed.port = value("--port")?,
            "--render-only" => parsed.render_only = true,
            "--color" => parsed.color = value("--color")?.parse()?,
            other if other.starts_with("--color=") => {
                parsed.color = other.trim_start_matches("--color=").parse()?;
            }
            "--" => {
                parsed.wrangler = iter.cloned().collect();
                break;
            }
            other => return Err(format!("unexpected argument {other}")),
        }
    }
    Ok(parsed)
}

/// A [`Runner`] with no secret sources but the environment: `Runner::new(stack).run(program)`.
pub async fn run(stack: &str, program: impl Fn(&mut Stack)) -> ExitCode {
    Runner::new(stack).run(program).await
}

/// The command line for a Cloudflare stack: [`gesta_iac::Runner`]'s commands with this
/// crate's providers, plus `dev`, which looks secrets up through the same sources, and
/// `directory seed`, `vault inventory`, `vault rotate`, `backfill start|status`,
/// `rewrite start|status|close` and `projection status|replay|skip`, which reach a deployed
/// model's admin routes, and `usage`, which reads the account's day against the free plan's
/// limits.
///
/// ```ignore
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() -> std::process::ExitCode {
///     gesta_iac_cloudflare::Runner::new("bank")
///         .secrets(|_stage| vec![DotEnv::file(".env").optional().into()])
///         .run(|stack| { /* stack.add(...) */ })
///         .await
/// }
/// ```
pub struct Runner {
    stack: String,
    sources: Option<Box<SourcesFn>>,
    keys: Option<Box<KeysFn>>,
    env_source: bool,
    admin_key: Option<String>,
    state: SelectedStore,
    worker: Option<String>,
}

impl Runner {
    pub fn new(stack: impl Into<String>) -> Self {
        Self {
            stack: stack.into(),
            sources: None,
            keys: None,
            env_source: true,
            admin_key: None,
            state: SelectedStore::new(STATE_DIR),
            worker: None,
        }
    }

    /// The Worker `dev` runs and the admin commands address when `--worker` does not name one:
    /// for a stack that declares a model Worker beside others (a recorder, a front end).
    pub fn worker(mut self, fqn: impl Into<String>) -> Self {
        self.worker = Some(fqn.into());
        self
    }

    /// Where state lives when neither `--state` nor `GESTA_STATE` says: `local` unless set.
    /// See [`gesta_iac::Runner::state`].
    pub fn state(mut self, choice: StoreChoice) -> Self {
        self.state = self.state.default(choice);
        self
    }

    /// Register a remote state selector and its commands. Local files need no registration.
    /// `gesta_state_client::UrlStore` opens URLs. `gesta_state_cloudflare::Opener` opens
    /// `cloudflare[:NAME]` and manages the state Worker.
    pub fn backend(mut self, backend: impl StoreBackend + 'static) -> Self {
        self.state = self.state.backend(backend);
        self
    }

    /// See [`gesta_iac::Runner::secrets`].
    pub fn secrets(
        mut self,
        sources: impl Fn(&StageId) -> Vec<Box<dyn SecretSource>> + 'static,
    ) -> Self {
        self.sources = Some(Box::new(sources));
        self
    }

    /// Keys that open the stage's sealed state for every command, `dev` and the admin commands
    /// included. See [`gesta_iac::Runner::key_wrappers`].
    pub fn key_wrappers(
        mut self,
        keys: impl Fn(&StageId) -> Vec<Box<dyn KeyWrapper>> + 'static,
    ) -> Self {
        self.keys = Some(Box::new(keys));
        self
    }

    /// Leave the process environment out of the secret sources.
    pub fn without_env(mut self) -> Self {
        self.env_source = false;
        self
    }

    /// The secret the admin commands send as `Authorization: Bearer`. When no source holds
    /// it, the commands send no key and deploy refuses to retire older vault roots.
    pub fn admin_key(mut self, secret: impl Into<String>) -> Self {
        self.admin_key = Some(secret.into());
        self
    }

    /// Run the command the process's arguments name, and return its exit code.
    pub async fn run(self, program: impl Fn(&mut Stack)) -> ExitCode {
        let args: Vec<String> = std::env::args().skip(1).collect();
        if let Err(error) = self.state.check() {
            eprintln!("error: {error}");
            return ExitCode::from(2);
        }
        if args.first().is_some_and(|command| crate::usage::handles(command)) {
            let env = self.env_source.then(Env::process);
            let sources = self.sources.as_deref();
            let keys = self.keys.as_deref();
            return crate::usage::run(&self.stack, &args, env, sources, keys, &self.state).await;
        }
        if args.first().is_some_and(|command| crate::admin::handles(command)) {
            let env = self.env_source.then(Env::process);
            let (sources, key) = (self.sources.as_deref(), self.admin_key.as_deref());
            let (keys, worker) = (self.keys.as_deref(), self.worker.as_deref());
            let state = &self.state;
            return crate::admin::run(&self.stack, &args, env, sources, keys, key, state, worker)
                .await;
        }
        if args.first().map(String::as_str) != Some("dev") {
            let api = Api::from_env();
            let mut runner =
                gesta_iac::Runner::new(self.stack, providers(&api)).selector(self.state);
            if let Some(sources) = self.sources {
                runner = runner.secrets(sources);
            }
            if let Some(keys) = self.keys {
                runner = runner.key_wrappers(keys);
            }
            if !self.env_source {
                runner = runner.without_env();
            }
            return runner
                .run(|stack| {
                    program(stack);
                    if let Some(name) = &self.admin_key
                        && stack
                            .resources()
                            .iter()
                            .any(|r| r.props.get("vault_retirement").is_some())
                        && let Ok(key) = stack.secret(name)
                    {
                        api.set_admin_key(key);
                    }
                })
                .await;
        }
        let mut args = match parse(args.get(1..).unwrap_or_default()) {
            Ok(args) => args,
            Err(e) => {
                eprintln!("{e}\n\n{USAGE}");
                return ExitCode::from(2);
            }
        };
        // `--worker` wins over the program's default.
        if args.worker.is_none() {
            args.worker = self.worker.clone();
        }
        let default_worker = self.worker.as_deref();
        style::set_children(args.color);
        let env = |name: &str| std::env::var(name).ok();
        let stderr = Styles::new(args.color.enabled(&env, std::io::stderr().is_terminal()));
        let env = self.env_source.then(Env::process);
        let (sources, keys) = (self.sources.as_deref(), self.keys.as_deref());
        let state = &self.state;
        match dev(&self.stack, args, default_worker, &program, env, sources, keys, state).await {
            Ok(code) => code,
            Err(error) => {
                eprintln!("{} {error}", stderr.paint(Role::Error, "error:"));
                ExitCode::FAILURE
            }
        }
    }
}

pub(crate) async fn select_store(
    store: &SelectedStore,
    flag: Option<&str>,
    secrets: &Secrets,
) -> Result<(), String> {
    let choice = store.resolve(flag, |key| secrets.get(key)).map_err(|e| e.to_string())?;
    store.select(choice, secrets).await.map_err(|e| e.to_string())
}

#[allow(clippy::too_many_arguments)]
async fn dev(
    stack_name: &str,
    args: DevArgs,
    default_worker: Option<&str>,
    program: &dyn Fn(&mut Stack),
    env: Option<Env>,
    sources: Option<&SourcesFn>,
    keys: Option<&KeysFn>,
    store: &SelectedStore,
) -> Result<ExitCode, String> {
    let stage = args
        .stage
        .or_else(|| std::env::var("GESTA_STAGE").ok())
        .or_else(|| std::env::var("USER").ok())
        .ok_or("no stage: pass --stage, or set GESTA_STAGE")?;
    let stage = StageId::new(stack_name, stage).map_err(|e| e.to_string())?;
    let secrets =
        Rc::new(Secrets::for_stage(&stage, env, sources).await.map_err(|e| e.to_string())?);
    let choice =
        store.resolve(args.store.as_deref(), |key| secrets.get(key)).map_err(|e| e.to_string())?;
    let mut stack = Stack::for_dev(stage.clone()).with_secrets(secrets.clone());
    program(&mut stack);
    if !stack.errors().is_empty() {
        return Err(format!("the stack has problems:\n  - {}", stack.errors().join("\n  - ")));
    }
    if stack.references_other_stages() {
        let keys = state_keys(&secrets, &stage, keys).map_err(|e| e.to_string())?;
        let keys: Vec<&dyn KeyWrapper> = keys.iter().map(AsRef::as_ref).collect();
        store.select(choice, &secrets).await.map_err(|e| e.to_string())?;
        let reads = stack.read_references(store, &keys).await.map_err(|errors| {
            format!("cannot read other stages' outputs:\n  - {}", errors.join("\n  - "))
        })?;
        for read in reads {
            let names: Vec<&str> = read.outputs.iter().map(|(name, _)| name.as_str()).collect();
            println!("Read {} from {}", names.join(", "), read.stage);
        }
    }
    let cwd = std::env::current_dir().map_err(|e| e.to_string())?;
    let dir = dev_dir(&cwd, &stack, args.worker.as_deref(), default_worker);
    let rendered = render(&stack, args.worker.as_deref(), &dir)?;
    let config = write(&rendered, &stage, &dir)?;
    println!("Rendered {}", config.display());
    if args.render_only {
        return Ok(ExitCode::SUCCESS);
    }
    let persist = dir.join("state");
    let wrangler = |args: &[&str]| {
        let mut command = Command::new("npx");
        command
            .arg("--yes")
            .arg(WRANGLER)
            .args(args)
            .envs(style::children().child_env().iter().copied());
        command.arg("--config").arg(&config).arg("--persist-to").arg(&persist);
        command
    };
    for (binding, _, _) in &rendered.migrations {
        let status = wrangler(&["d1", "migrations", "apply", binding, "--local"])
            .status()
            .map_err(|e| format!("cannot run npx: {e}"))?;
        if !status.success() {
            return Err(format!("applying the migrations of {binding} failed ({status})"));
        }
    }
    for secret in &rendered.store_secrets {
        seed(wrangler(&[]), secret)?;
    }
    let mut connections = Vec::new();
    for (binding, url) in &rendered.hyperdrive {
        let url = url.reveal().map_err(|e| format!("{binding}'s local connection string: {e}"))?;
        connections.push((local_connection_env(binding), url));
    }
    let mut command = wrangler(&["dev", "--port", &args.port]);
    command.args(wrangler_dev_args(&args.wrangler)).envs(connections);
    // Piped, wrangler sees no terminal: tell it whether to colour, as we would.
    let lookup = |name: &str| std::env::var(name).ok();
    let colour = args.color.enabled(&lookup, std::io::stdout().is_terminal());
    let choice = if colour { ColorChoice::Always } else { ColorChoice::Never };
    command.envs(choice.child_env().iter().copied());
    // Ctrl-C reaches wrangler as well as this process: wrangler stops, and dev reports after it.
    // Without a signal driver, Ctrl-C ends dev at once; rows.json is then at most a second old.
    #[cfg(unix)]
    let _interrupts =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).ok();
    #[cfg(windows)]
    let _interrupts = tokio::signal::windows::ctrl_c().ok();
    let (status, tally) = crate::rows::pipe(command, &dir, std::io::stdout(), std::io::stderr())
        .map_err(|e| format!("cannot run npx: {e}"))?;
    if tally.calls > 0 {
        println!("\n{}\nTotals in {}", tally.table(), dir.join(ROWS_FILE).display());
    }
    Ok(status
        .code()
        .and_then(|code| u8::try_from(code).ok())
        .map_or(ExitCode::FAILURE, ExitCode::from))
}

/// What `dev` adds to `wrangler dev`'s arguments: the row log on, then the user's own, which win.
fn wrangler_dev_args(user: &[String]) -> Vec<String> {
    let mut args = vec!["--var".to_owned(), format!("{ROW_LOG_VAR}:1")];
    args.extend(user.iter().cloned());
    args
}

/// Put `secret` in the local store with `command` (wrangler, with the stage's config and state),
/// replacing any value it held. The value goes on stdin, never on the command line, and wrangler's
/// output (which never shows it) is printed only if it fails.
fn seed(mut command: Command, secret: &LocalStoreSecret) -> Result<(), String> {
    let failed = |e: &dyn std::fmt::Display| format!("setting local secret {}: {e}", secret.name);
    let value = secret.value.reveal().map_err(|e| failed(&e))?;
    command
        .args(["secrets-store", "secret", "create", &secret.store, "--name", &secret.name])
        .args(["--scopes", &secret.scopes.join(",")])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = command.spawn().map_err(|e| failed(&format!("cannot run npx: {e}")))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(value.as_bytes()).map_err(|e| failed(&e))?;
    }
    let output = child.wait_with_output().map_err(|e| failed(&e))?;
    if !output.status.success() {
        let said =
            String::from_utf8_lossy(&output.stdout) + String::from_utf8_lossy(&output.stderr);
        return Err(failed(&format!("{}\n{}", output.status, said.trim())));
    }
    println!("Set local Secrets Store secret {} in {}", secret.name, secret.store);
    Ok(())
}

#[cfg(test)]
mod tests {
    use gesta_core::Migration;

    use super::*;
    use crate::{ConsumerSettings, Module};

    /// A key service whose one key "encrypts" by flipping bits.
    struct Flip;

    impl gesta_iac::kms::KeyService for Flip {
        fn service(&self) -> &'static str {
            "flip"
        }

        fn describe(&self) -> String {
            "the test's key".into()
        }

        fn encrypt<'a>(
            &'a self,
            plaintext: &'a [u8],
            _: &'a gesta_iac::seal::Context<'a>,
        ) -> gesta_iac::secrets::LocalBoxFuture<
            'a,
            Result<gesta_iac::kms::Encrypted, gesta_iac::kms::ServiceError>,
        > {
            let ciphertext: Vec<u8> = plaintext.iter().map(|b| !b).collect();
            Box::pin(async { Ok(gesta_iac::kms::Encrypted::new("flip", ciphertext)) })
        }

        fn decrypt<'a>(
            &'a self,
            encrypted: &'a gesta_iac::kms::Encrypted,
            _: &'a gesta_iac::seal::Context<'a>,
        ) -> gesta_iac::secrets::LocalBoxFuture<
            'a,
            Result<Option<gesta_iac::kms::Zeroizing<Vec<u8>>>, gesta_iac::kms::ServiceError>,
        > {
            let plaintext = encrypted.ciphertext.iter().map(|b| !b).collect();
            Box::pin(async { Ok(Some(gesta_iac::kms::Zeroizing::new(plaintext))) })
        }
    }

    /// A state Worker's protocol on localhost.
    fn state_worker(token: &str) -> fake_http::Server {
        use gesta_state::http::{Method, Request};
        let store = gesta_state::server::Server::new(token);
        fake_http::Server::start(move |seen| {
            let method = match seen.method.as_str() {
                "GET" => Method::Get,
                "POST" => Method::Post,
                "PUT" => Method::Put,
                "DELETE" => Method::Delete,
                _ => Method::Other,
            };
            let mut request = Request::new(method, seen.path.clone());
            request.query = seen.query.clone().into_iter().collect();
            request.headers = seen.headers.clone().into_iter().collect();
            request.body = seen.body.clone().into_bytes();
            let answer = store.serve(&request);
            let body = String::from_utf8(answer.body).unwrap();
            fake_http::Reply::text(answer.status, &answer.content_type, body)
        })
    }

    #[tokio::test]
    async fn dev_and_the_admin_commands_open_a_stage_a_key_service_sealed() {
        let token = "a-state-token-0123456789";
        let server = state_worker(token);
        let env = || {
            Env::from_fn(move |key| {
                (key == gesta_state_client::STATE_TOKEN).then(|| token.to_owned())
            })
        };
        let keys: Box<KeysFn> = Box::new(|_| vec![Flip.into()]);
        let url = Some(server.url());
        let local = tempfile::tempdir().unwrap();
        let selector = || SelectedStore::new(local.path()).backend(gesta_state_client::UrlStore);

        let sealed = StageId::new("bank", "prod").unwrap();
        let secrets = Secrets::prepare(vec![env().into()]).await.unwrap();
        let store = selector();
        select_store(&store, url, &secrets).await.unwrap();
        let api = Api::from_env();
        let engine = gesta_iac::Engine::new(&store, providers(&api));
        let key = state_keys(&secrets, &sealed, Some(&*keys)).unwrap();
        let session = engine.seal_with(&sealed, &[key[0].as_ref()]).await.unwrap();
        let mut stack = session.stack().await;
        stack.output("url", "https://bank.example.com");
        let plan = session.plan(&stack).await.unwrap();
        session.apply(&plan).await.unwrap();
        session.close().await.unwrap();

        let read = async |keys| {
            crate::admin::read_state(&sealed, &secrets, keys, &api, url, &selector()).await
        };
        assert_eq!(read(Some(&*keys)).await.unwrap().len(), 0);
        let error = read(None).await.unwrap_err();
        assert!(error.contains("the state of bank/prod is sealed"), "{error}");

        // `dev` reads the outputs its program references, and then finds no Worker to run.
        let program = |stack: &mut Stack| {
            let url = stack.reference("bank", "prod").output::<String>("url");
            stack.output("bank", url);
        };
        let dev = async |keys| {
            let words = ["--stage", "nick", "--state", server.url(), "--render-only"];
            let args = parse(&words.map(str::to_owned)).unwrap();
            dev("shop", args, None, &program, Some(env()), None, keys, &selector())
                .await
                .unwrap_err()
        };
        assert_eq!(dev(Some(&*keys)).await, "the stack declares no Worker");
        let error = dev(None).await;
        assert!(error.contains("cannot read other stages' outputs"), "{error}");
        assert!(error.contains("no key opens bank/prod"), "{error}");
    }

    #[tokio::test]
    async fn dev_without_references_needs_no_state_token() {
        let words = ["--stage", "dev", "--state", "http://localhost:1", "--render-only"];
        let args = parse(&words.map(str::to_owned)).unwrap();
        let selector = SelectedStore::new(STATE_DIR).backend(gesta_state_client::UrlStore);
        let error =
            dev("shop", args, None, &|_| {}, None, None, None, &selector).await.unwrap_err();
        assert_eq!(error, "the stack declares no Worker");
        assert!(selector.chosen().is_none());
    }

    #[test]
    fn a_stack_renders_as_wrangler_config() {
        let stage = StageId::new("app", "dev").unwrap();
        let mut stack = Stack::for_dev(stage.clone());
        let ledger = Migration { name: "0001_ledger.sql", sql: "CREATE TABLE t (id TEXT);" };
        let db = stack.add("ledger", D1Database::default().migrations(&[ledger]));
        let jobs = stack.add("jobs", Queue::default());
        let named = stack.add("named", Queue::named("fixed-name"));
        let archive = stack.add("archive", R2Bucket::default());
        let store = stack.add("store", SecretsStore::default());
        let stored =
            stack.add("stored", StoreSecret::new(&store, Secret::new("STORED", "from-the-store")));
        let script = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
            .durable_object("DOMAIN", "AppDomain")
            .d1("LEDGER", &db)
            .queue("JOBS", &jobs)
            .queue("OUT", &named)
            .r2("ARCHIVE", &archive)
            .var("MODE", "local")
            .secret("KEY", Secret::new("KEY", "s3cr\"et"))
            .secret("UNSET", Secret::new("UNSET_ELSEWHERE", "x"))
            .store_secret("STORED", &stored);
        let script = stack.add("api", script);
        let settings = ConsumerSettings {
            batch_size: Some(10),
            max_wait_time_ms: Some(1500),
            ..ConsumerSettings::default()
        };
        stack.add("consumer", QueueConsumer::new(&jobs, &script).settings(settings));

        let dir = Path::new("/tmp/dev");
        let rendered = render(&stack, None, dir).unwrap();
        assert_eq!(
            rendered.config,
            json!({
                "name": "app-dev-api",
                "main": "/tmp/dev/worker/index.js",
                "compatibility_date": "2026-11-01",
                "durable_objects": { "bindings": [{ "name": "DOMAIN", "class_name": "AppDomain" }] },
                "migrations": [{ "tag": "v1", "new_sqlite_classes": ["AppDomain"] }],
                "d1_databases": [{
                    "binding": "LEDGER",
                    "database_name": "app-dev-ledger",
                    "database_id": "app-dev-ledger",
                    "migrations_dir": "/tmp/dev/migrations/ledger",
                }],
                "queues": {
                    "producers": [
                        { "binding": "JOBS", "queue": "app-dev-jobs" },
                        { "binding": "OUT", "queue": "fixed-name" },
                    ],
                    "consumers": [{ "queue": "app-dev-jobs", "max_batch_size": 10, "max_batch_timeout": 2 }],
                },
                "r2_buckets": [{ "binding": "ARCHIVE", "bucket_name": "app-dev-archive" }],
                "secrets_store_secrets": [{
                    "binding": "STORED",
                    "store_id": "app-dev-store",
                    "secret_name": "app-dev-stored",
                }],
                "vars": { "MODE": "local" },
            })
        );
        let mut dev_vars = rendered.dev_vars.clone();
        dev_vars.sort();
        assert_eq!(
            dev_vars,
            [("KEY".to_owned(), "s3cr\"et".to_owned()), ("UNSET".to_owned(), "x".to_owned())]
        );
        // A Secrets Store secret is bound for real, from the local store, which `dev` fills.
        let [seed] = rendered.store_secrets.as_slice() else {
            panic!("one store secret to seed: {:?}", rendered.store_secrets)
        };
        assert_eq!((seed.store.as_str(), seed.name.as_str()), ("app-dev-store", "app-dev-stored"));
        assert_eq!(
            (seed.scopes.clone(), seed.value.reveal().unwrap()),
            (vec!["workers".to_owned()], "from-the-store".to_owned())
        );
        assert!(!format!("{rendered:?}").contains("from-the-store"), "Debug shows no store value");
        assert_eq!(dotenv_quote("s3cr\"et\n"), "\"s3cr\\\"et\\n\"");
        assert_eq!(rendered.migrations[0].1, "migrations/ledger");
        assert_eq!(rendered.modules, [("index.js".to_owned(), "export default {}".to_owned())]);
    }

    /// A Hyperdrive binding renders with a placeholder id, and its local connection string goes
    /// to wrangler in its environment: never into the config, `.dev.vars` or `Debug`.
    #[test]
    fn a_hyperdrive_binding_takes_its_local_connection_string_from_the_environment() {
        let stage = StageId::new("app", "dev").unwrap();
        let mut stack = Stack::for_dev(stage);
        let origin = crate::Origin::from_url(&Secret::new(
            "PG_URL",
            "postgres://u:cloud-pw@db.example.com/l",
        ))
        .unwrap();
        let local = Secret::new("PG_LOCAL", "postgres://u:local-pw@127.0.0.1:5432/l");
        let pg = stack.add("pg", crate::Hyperdrive::new(origin).local(local.clone()));
        let script = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
            .hyperdrive("PG", &pg);
        stack.add("api", script);
        let rendered = render(&stack, None, Path::new("/tmp/dev")).unwrap();
        assert_eq!(rendered.config["hyperdrive"], json!([{ "binding": "PG", "id": "app-dev-pg" }]));
        assert_eq!(rendered.hyperdrive, [("PG".to_owned(), local)]);
        assert!(rendered.dev_vars.is_empty());
        let shown = format!("{rendered:?}");
        assert!(!shown.contains("local-pw") && !shown.contains("cloud-pw"), "{shown}");
        assert_eq!(local_connection_env("PG"), "CLOUDFLARE_HYPERDRIVE_LOCAL_CONNECTION_STRING_PG");
    }

    /// Wrangler simulates a KV namespace per id: the fixed title, or the local name.
    #[test]
    fn a_kv_binding_renders_under_a_local_id() {
        let mut stack = Stack::for_dev(StageId::new("app", "dev").unwrap());
        let cache = stack.add("cache", crate::KvNamespace::new());
        let flags = stack.add("flags", crate::KvNamespace::named("bank-flags"));
        let script = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
            .kv("CACHE", &cache)
            .kv("FLAGS", &flags);
        let api = stack.add("api", script);
        // A route and a custom domain render nothing: wrangler serves the Worker on localhost.
        stack.add("route", crate::Route::new("api.example.com/*", &api));
        stack.add("domain", crate::CustomDomain::new("www.example.com", &api));
        let rendered = render(&stack, None, Path::new("/tmp/dev")).unwrap();
        for key in ["routes", "route", "custom_domain", "workers_dev"] {
            assert!(rendered.config.get(key).is_none(), "{key}: {}", rendered.config);
        }
        assert_eq!(
            rendered.config["kv_namespaces"],
            json!([
                { "binding": "CACHE", "id": "app-dev-cache" },
                { "binding": "FLAGS", "id": "bank-flags" },
            ])
        );
    }

    #[test]
    fn a_hyperdrive_config_without_a_local_connection_string_is_a_dev_error() {
        let mut stack = Stack::for_dev(StageId::new("app", "dev").unwrap());
        let origin =
            crate::Origin::from_url(&Secret::new("PG_URL", "postgres://u:pw@db.example.com/l"))
                .unwrap();
        let pg = stack.add("pg", crate::Hyperdrive::new(origin));
        let script = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
            .hyperdrive("PG", &pg);
        stack.add("api", script);
        let error = render(&stack, None, Path::new("/tmp/dev")).unwrap_err();
        assert!(error.contains("pg") && error.contains("Hyperdrive::local"), "{error}");
    }

    /// A model that seals under `VAULT_ROOT`, as a Worker built for `dev`.
    fn sealing_worker(stack: &mut Stack, root: Option<&str>, signer: Option<&str>) {
        let manifest = gesta_core::Manifest {
            model: "App".into(),
            class_name: "AppDomain".into(),
            binding: "DOMAIN".into(),
            wire_rev: 1,
            aggregates: Vec::new(),
            views: Vec::new(),
            policies: Vec::new(),
            projections: Vec::new(),
            bindings: vec![gesta_core::RequiredBinding {
                name: "VAULT_ROOT".into(),
                kind: gesta_core::BindingKind::StoreSecret,
                used_by: vec!["the vault".into()],
            }],
            vault: Some(gesta_core::VaultManifest { root: "VAULT_ROOT".into(), older: Vec::new() }),
        };
        let bundle = crate::Bundle {
            main_module: "index.js".into(),
            modules: vec![Module::text("index.js", "export class AppDomain {}")],
            exports: vec!["AppDomain".into()],
        };
        let mut worker = crate::DomainWorker::from_bundle(manifest, bundle);
        if let Some(value) = root {
            worker = worker.secret("VAULT_ROOT", Secret::new("VAULT_ROOT", value));
        }
        if let Some(value) = signer {
            worker = worker.secret("GESTA_TOKEN_KEY", Secret::new("SIGNER", value));
        }
        worker.add(stack, "api");
    }

    #[test]
    fn a_vault_root_the_program_leaves_unbound_is_made_once_and_kept() {
        let stage = StageId::new("app", "dev").unwrap();
        let mut stack = Stack::for_dev(stage.clone());
        sealing_worker(&mut stack, None, None);
        assert_eq!(stack.errors(), [] as [String; 0]);
        let rendered = render(&stack, None, Path::new("/tmp/dev")).unwrap();
        assert_eq!(rendered.local_root.as_deref(), Some("VAULT_ROOT"));

        let dir = std::env::temp_dir().join(format!("gesta-dev-root-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let read = |dir: &Path| {
            let vars = std::fs::read_to_string(dir.join(".dev.vars")).unwrap();
            let line = vars.lines().find(|l| l.starts_with("VAULT_ROOT=")).unwrap().to_owned();
            line.trim_start_matches("VAULT_ROOT=").trim_matches('"').to_owned()
        };
        write(&rendered, &stage, &dir).unwrap();
        let first = read(&dir);
        assert_eq!(first.len(), 43, "32 bytes of unpadded base64url");
        let signing_key = std::fs::read_to_string(dir.join("token-key")).unwrap();
        let signing_key = signing_key.trim();
        assert_ne!(first, signing_key);
        let vars = std::fs::read_to_string(dir.join(".dev.vars")).unwrap();
        assert!(vars.contains(&format!("GESTA_TOKEN_KEY=\"{signing_key}\"")));
        assert!(
            !std::fs::read_to_string(dir.join("wrangler.jsonc")).unwrap().contains(signing_key)
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(dir.join("vault-root")).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        write(&rendered, &stage, &dir).unwrap();
        assert_eq!(read(&dir), first, "local data must survive a restart");
        assert_eq!(std::fs::read_to_string(dir.join(".dev.vars")).unwrap(), vars);
        std::fs::remove_dir_all(&dir).unwrap();

        // Explicit Worker secrets take precedence without leaking into `Debug` or the config.
        let mut stack = Stack::for_dev(stage);
        let root = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let signer = "avmCGh1uVCoP4zswYCnaCZGK2SWyyo_3XiL8_cCR76Y";
        sealing_worker(&mut stack, Some(root), Some(signer));
        let rendered = render(&stack, None, Path::new("/tmp/dev")).unwrap();
        assert_eq!(rendered.local_root, None);
        assert!(!rendered.local_token_key);
        assert!(rendered.dev_vars.iter().any(|(name, _)| name == "VAULT_ROOT"));
        assert!(rendered.dev_vars.iter().any(|(n, v)| n == "GESTA_TOKEN_KEY" && v == signer));
        let shown = format!("{rendered:?} {}", rendered.config);
        assert!(!shown.contains(signer) && !shown.contains(root));
    }

    #[test]
    fn wrangler_gets_the_row_log_before_the_users_own_args() {
        let user = vec!["--var".to_string(), "GESTA_FAULT_DELIVER:0.3".to_string()];
        assert_eq!(
            wrangler_dev_args(&user),
            ["--var", "GESTA_ROW_LOG:1", "--var", "GESTA_FAULT_DELIVER:0.3"]
        );
    }

    #[test]
    fn dev_takes_a_colour_choice() {
        let args = |text: &str| text.split_whitespace().map(str::to_owned).collect::<Vec<_>>();
        assert_eq!(parse(&args("--stage s")).unwrap().color, ColorChoice::Auto);
        assert_eq!(parse(&args("--color never")).unwrap().color, ColorChoice::Never);
        assert_eq!(parse(&args("--color=always")).unwrap().color, ColorChoice::Always);
        // After `--`, it is wrangler's.
        let passed = parse(&args("-- --color never")).unwrap();
        assert_eq!((passed.color, passed.wrangler), (ColorChoice::Auto, args("--color never")));
        assert!(parse(&args("--color sometimes")).unwrap_err().contains("--color"));
        assert!(parse(&args("--color")).unwrap_err().contains("--color"));
    }

    #[test]
    fn another_workers_class_and_a_received_class_render_locally() {
        let stage = StageId::new("app", "dev").unwrap();
        let mut stack = Stack::for_dev(stage);
        let code = "export class Widget {}\nexport default {}";
        let shop = stack.handle::<WorkerScript>("shop");
        let api = WorkerScript::new(Module::text("index.js", code), "2026-11-01")
            .durable_object("WIDGET", "Widget")
            .transfer_class("Widget", &shop);
        let api = stack.add("api", api);
        let shop = WorkerScript::new(Module::text("index.js", code), "2026-11-01")
            .receive_class("WIDGET", "Widget", &api);
        let shop = stack.add("shop", shop);
        let web = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
            .durable_object_in("WIDGET", "Widget", &shop);
        stack.add("web", web);
        let dir = Path::new("/tmp/dev");

        let web = render(&stack, Some("web"), dir).unwrap().config;
        assert_eq!(
            web["durable_objects"],
            json!({ "bindings": [{ "name": "WIDGET", "class_name": "Widget", "script_name": "app-dev-shop" }] })
        );
        assert_eq!(web.get("migrations"), None);
        // Class changes are not replayed: a received class is local, and bound, from the start.
        let shop = render(&stack, Some("shop"), dir).unwrap().config;
        assert_eq!(
            shop["durable_objects"],
            json!({ "bindings": [{ "name": "WIDGET", "class_name": "Widget" }] })
        );
        assert_eq!(shop["migrations"], json!([{ "tag": "v1", "new_sqlite_classes": ["Widget"] }]));
    }

    #[test]
    fn the_worker_to_run_must_be_clear() {
        let mut stack = Stack::for_dev(StageId::new("app", "dev").unwrap());
        let dir = Path::new("/tmp/dev");
        assert_eq!(render(&stack, None, dir).unwrap_err(), "the stack declares no Worker");
        for id in ["a", "b"] {
            stack.add(id, WorkerScript::new(Module::text("index.js", ""), "2026-11-01"));
        }
        assert!(render(&stack, None, dir).unwrap_err().contains("several Workers (a, b)"));
        assert_eq!(render(&stack, Some("b"), dir).unwrap().config["name"], "app-dev-b");
    }

    #[test]
    fn each_worker_but_the_default_renders_and_keeps_its_state_in_a_directory_of_its_own() {
        let mut stack = Stack::for_dev(StageId::new("app", "dev").unwrap());
        let cwd = Path::new("/work");
        let stage = cwd.join(".gesta/dev/dev");
        stack.add("api", WorkerScript::new(Module::text("index.js", ""), "2026-11-01"));
        // A stack's only Worker is its default, named or not.
        assert_eq!(dev_dir(cwd, &stack, None, None), stage);
        assert_eq!(dev_dir(cwd, &stack, Some("api"), None), stage);
        stack.add("recorder", WorkerScript::new(Module::text("index.js", ""), "2026-11-01"));
        // The program's default keeps the stage's directory; any other Worker gets its own, so
        // two `dev` processes of one stage share no config, vars or state.
        assert_eq!(dev_dir(cwd, &stack, Some("api"), Some("api")), stage);
        assert_eq!(
            dev_dir(cwd, &stack, Some("recorder"), Some("api")),
            stage.join("workers").join("recorder")
        );
        assert_eq!(dev_dir(cwd, &stack, Some("recorder"), None), stage.join("workers/recorder"));
        assert_eq!(dev_dir(cwd, &stack, Some("a/b"), None), stage.join("workers/a.b"));
    }

    #[test]
    fn another_stages_outputs_render_once_read() {
        use gesta_iac::{MemoryStore, StateStore};
        use pollster::FutureExt as _;

        let store = MemoryStore::new();
        let bank = StageId::new("bank", "prod").unwrap();
        let record = br#"{"format":1,"deployed_at":0,"outputs":{"url":"https://bank.example"}}"#;
        store.put_outputs(&bank, record).block_on().unwrap();
        let mut stack = Stack::for_dev(StageId::new("ops", "dev").unwrap());
        let reference = stack.reference("bank", "prod");
        let script = WorkerScript::new(Module::text("index.js", ""), "2026-11-01")
            .var("BANK_URL", reference.output("url"));
        stack.add("ops", script);
        assert!(stack.references_other_stages());
        let dir = Path::new("/tmp/dev");
        assert_eq!(
            render(&stack, None, dir).unwrap_err(),
            "BANK_URL is bound to @bank/prod.url, which only a deploy knows"
        );
        let reads = stack.read_references(&store, &[]).block_on().unwrap();
        assert_eq!(reads[0].stage, "bank/prod");
        let rendered = render(&stack, None, dir).unwrap();
        assert_eq!(rendered.config["vars"]["BANK_URL"], "https://bank.example");
    }
}
