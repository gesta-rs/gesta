//! `directory seed`, `vault inventory`, `vault rotate`, `backfill start|status`, `rewrite start|status|close` and
//! `projection status|replay|skip`: commands that reach a deployed model's admin routes
//! (`/_gesta/touch`, `/_gesta/backfill/...`, `/_gesta/rewrite/...` and
//! `/_gesta/projection/...`, which `GESTA_ADMIN` turns on).
//!
//! The Worker is found in the stage's state: the one script with Durable Object classes, or the
//! one `--worker` names. `--url` reaches another, such as one under `wrangler dev`. The
//! workers.dev URL names the account's subdomain, so nothing here prints it, and errors from the
//! HTTP client are stripped of it.

use std::collections::BTreeSet;
use std::time::Duration;

use futures_util::{StreamExt as _, stream};
use gesta_iac::seal::{Key, Passphrase, STATE_KEY, STATE_PASSPHRASE, StateKey};
use gesta_iac::secrets::{Env, Secrets, SourcesFn};
use gesta_iac::style::{ColorChoice, Role, Styles};
use gesta_iac::{Engine, Resource, ResourceState, StageId, StoreChoice};
use serde_json::{Value as Json, json};

use crate::{Api, Request, WorkerScript, WorkerScriptAttrs, providers};

const USAGE: &str = "\
usage: <program> directory seed [--stage STAGE] [--worker FQN] [--state STORE] [--color WHEN]
       <program> vault inventory [--authoritative FILE] [--stage STAGE] [--worker FQN]
                 [--state STORE] [--color WHEN]
       <program> vault rotate start --run ID --epoch N --target ROOT_ID [--stage STAGE]
                 [--worker FQN] [--url URL] [--state STORE] [--wait] [--color WHEN]
       <program> vault rotate status [--stage STAGE] [--worker FQN] [--url URL]
                 [--state STORE] [--wait] [--color WHEN]
       <program> backfill start|status view/NAME|projection/NAME [--stage STAGE] [--worker FQN]
                 [--url URL] [--state STORE] [--wait] [--color WHEN]
       <program> rewrite start NAME [--run ID] [--input JSON|@FILE] [--stage STAGE]
                 [--worker FQN] [--url URL] [--state STORE] [--wait] [--color WHEN]
       <program> rewrite status NAME [--run ID] [--stage STAGE] [--worker FQN] [--url URL]
                 [--state STORE] [--wait] [--color WHEN]
       <program> rewrite close NAME --run ID [--stage STAGE] [--worker FQN] [--url URL]
                 [--state STORE] [--wait] [--color WHEN]
       <program> projection status NAME [--stage STAGE] [--worker FQN] [--url URL]
                 [--state STORE] [--color WHEN]
       <program> projection replay|skip NAME --stream AGGREGATE/ID|--all [--stage STAGE]
                 [--worker FQN] [--url URL] [--state STORE] [--color WHEN]

directory seed wakes every object of the stage's model Worker. It lists the Durable Objects of the
Worker's classes through the Cloudflare API and posts their ids to /_gesta/touch, 100 at a
time: an aggregate written before the directory existed lists itself and catches up the
consumers it feeds. Run it after deploying the first version with backfill. Cloudflare's listing
trails new objects by minutes, so a seed soon after writes may miss some: run it again later, as
often as needed. Objects touched again later need no seed.

vault inventory registers the holders Cloudflare lists. Drain pre-index writers first. A listing
can miss objects and cannot certify coverage. --authoritative FILE also imports a complete JSON
inventory of pre-index holders (model, namespace from status, and ids, an array of object ids).
Only supply it from an independent source. Run a new rotation after importing holders.

vault rotate start pins a run to the current epoch and the active root id shown by status.
Repeat with the same arguments to resume. --wait polls until completion or a failure. A complete
run with inventory_unverified still needs the older roots. No command removes a root.

backfill start begins a run for a view or projection and prints its status; a run already under
way or complete is left as it is. backfill status prints where the run stands. --wait polls until
the run is complete, printing each change of state.

rewrite start begins run ID (1 to 64 of a-z, 0-9 and -; default \"default\") of the model's
rewrite NAME, which rewrites the history of every instance of its aggregate type that the
directory lists, and prints its status. Its input is --input, JSON or @FILE to read it from a
file, and null without one; every instance gets the same. Begun again with the same input, a run
changes nothing; other input under the same run is refused, so a new input needs a new --run.
The directory's nodes keep the input for instances listed late, and the status never shows it:
put no personal data in it.
rewrite status prints where the run stands. For start and status, --wait polls until the run
is complete or closed.
rewrite close removes a completed run's input from the directory. Pass --run even for the
default run. It takes no input and is safe to repeat. --wait polls until the run is closed.
Close only when you accept that instances listed later will miss the run. Already queued
rewrites can still arrive. To run the rewrite again, use a new run id.
A finished rewrite pass with failed instances exits 1, even during or after close.

projection status prints projection NAME's stopped lanes and open breakers: how many, and the
first 1,000 in lanes, oldest first, each with its stream, lane, entry, error and since when.
The unavailable count covers all reported outages. The separate outages list shows the first
1,000, oldest first, with stream, lane and start time. Reports arrive asynchronously. An idle
lane cannot detect an outage.
projection replay gives the entry a stream's lane to handler projection NAME stopped behind
fresh attempts, and drops its dead letter: refused again, it is dead-lettered again.
projection skip drops the entry, keeps its dead letter, and the lane carries on. --stream names
one stream (Account/a-1); --all walks the status until no stopped lane is left that it has not
resumed. A lane that is no longer stopped is passed over.

The Worker is the stage's model Worker (a script with Durable Object classes) in the state, read
from the store --state or GESTA_STATE names, as deploy does; --worker picks one of several by
its id. --url reaches another, such as one under wrangler dev.
The Worker's admin routes must be on (GESTA_ADMIN). If the program names an admin key
(Runner::admin_key) and the secret sources hold it, it is sent as Authorization: Bearer.";

/// How many object ids one `/_gesta/touch` carries (the route's cap).
const TOUCH_BATCH: usize = 100;
/// How many touch requests are in flight at once.
const TOUCH_CONCURRENCY: usize = 8;
/// The page size asked of the Durable Object listing (the API's largest).
const LIST_LIMIT: u32 = 10_000;
/// How often `--wait` reads the status.
const WAIT_EVERY: Duration = Duration::from_secs(2);
/// Terminal states for `--wait`. Only `closed` ends a close waiter.
const COMPLETE: &str = "complete";
const CLOSED: &str = "closed";
pub(crate) const ROTATION_STATUS: &str = "/_gesta/vault/rotate/status";
/// Attempts at one admin call before giving up (network errors and 5xx answers are retried).
const ATTEMPTS: u32 = 5;

/// The run `rewrite start` and `rewrite status` name without `--run`.
const DEFAULT_RUN: &str = "default";

#[derive(Debug, Clone, PartialEq, Eq)]
enum Command {
    Seed,
    Inventory {
        authoritative: Option<String>,
    },
    Rotate {
        run: String,
        epoch: u64,
        target: String,
    },
    RotationStatus,
    Start(String),
    Status(String),
    Rewrite {
        rewrite: String,
        run: String,
        action: RewriteAction,
    },
    ProjectionStatus(String),
    /// `projection replay|skip`: `action` is `replay` or `skip`.
    ProjectionResume {
        projection: String,
        action: &'static str,
        streams: Streams,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RewriteAction {
    /// `--input` as given: inline JSON, or `@FILE`.
    Start(Option<String>),
    Status,
    Close,
}

/// The streams `projection replay|skip` resumes.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Streams {
    /// `--stream AGGREGATE/ID`.
    One(String),
    /// `--all`: every stopped lane the status lists.
    All,
}

#[derive(Debug)]
struct Args {
    command: Command,
    stage: Option<String>,
    store: Option<String>,
    worker: Option<String>,
    url: Option<String>,
    wait: bool,
    color: ColorChoice,
}

/// Whether `command` reaches a model's admin routes.
pub(crate) fn handles(command: &str) -> bool {
    matches!(command, "directory" | "vault" | "backfill" | "rewrite" | "projection")
}

/// A projection or aggregate name in a projection command.
fn is_name(name: &str) -> bool {
    !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn parse(args: &[String]) -> Result<Args, String> {
    let mut words = Vec::new();
    let (mut stage, mut worker, mut url, mut wait) = (None, None, None, false);
    let (mut store, mut run, mut input) = (None, None, None);
    let (mut stream, mut all) = (None, false);
    let (mut epoch, mut target, mut authoritative) = (None, None, None);
    let mut color = ColorChoice::Auto;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let mut value = |name: &str| iter.next().cloned().ok_or(format!("{name} needs a value"));
        match arg.as_str() {
            "--stage" => stage = Some(value("--stage")?),
            "--state" => store = Some(value("--state")?),
            "--worker" => worker = Some(value("--worker")?),
            "--url" => url = Some(value("--url")?),
            "--wait" => wait = true,
            "--run" => run = Some(value("--run")?),
            "--epoch" => epoch = Some(value("--epoch")?),
            "--target" => target = Some(value("--target")?),
            "--authoritative" => authoritative = Some(value("--authoritative")?),
            "--input" => input = Some(value("--input")?),
            "--stream" => stream = Some(value("--stream")?),
            "--all" => all = true,
            "--color" => color = value("--color")?.parse()?,
            other if other.starts_with("--color=") => {
                color = other.trim_start_matches("--color=").parse()?;
            }
            other if other.starts_with("--") => return Err(format!("unknown option {other}")),
            word => words.push(word.to_owned()),
        }
    }
    let command = match words.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["directory", "seed"] => Command::Seed,
        ["vault", "inventory"] => {
            if wait || url.is_some() {
                return Err(
                    "vault inventory needs the stage's state and takes no --url or --wait".into()
                );
            }
            Command::Inventory { authoritative: authoritative.take() }
        }
        ["vault", "rotate", "status"] => Command::RotationStatus,
        ["vault", "rotate", "start"] => {
            let run = run.take().ok_or("vault rotate start needs --run ID")?;
            gesta_core::check_run(&run).map_err(|e| e.to_string())?;
            let epoch = epoch
                .take()
                .and_then(|n| n.parse::<u64>().ok())
                .filter(|n| *n < (1 << 53))
                .ok_or("vault rotate start needs --epoch N")?;
            let target = target
                .take()
                .filter(|s| root_id(s))
                .ok_or("vault rotate start needs --target ROOT_ID (16 lowercase hex digits)")?;
            Command::Rotate { run, epoch, target }
        }
        ["backfill", "start", target] => Command::Start(target_path(target)?),
        ["backfill", "status", target] => Command::Status(target_path(target)?),
        ["backfill", "start" | "status"] => {
            return Err("backfill needs a target: view/NAME or projection/NAME".into());
        }
        ["rewrite", verb @ ("start" | "status" | "close"), rewrite] => {
            gesta_core::check_name(rewrite).map_err(|e| format!("rewrite name {e}"))?;
            let run = match run.take() {
                Some(run) => run,
                None if *verb == "close" => return Err("rewrite close needs --run ID".into()),
                None => DEFAULT_RUN.to_owned(),
            };
            gesta_core::check_run(&run).map_err(|e| e.to_string())?;
            let action = match *verb {
                "start" => RewriteAction::Start(input.take()),
                "close" => RewriteAction::Close,
                _ => RewriteAction::Status,
            };
            Command::Rewrite { rewrite: (*rewrite).to_owned(), run, action }
        }
        ["rewrite", "start" | "status" | "close"] => {
            return Err("rewrite needs a rewrite's name".into());
        }
        ["projection", "status", name] if is_name(name) => {
            Command::ProjectionStatus((*name).to_owned())
        }
        ["projection", action @ ("replay" | "skip"), name] if is_name(name) => {
            let streams = match (stream.take(), all) {
                (Some(stream), false) => {
                    let valid = stream
                        .split_once('/')
                        .is_some_and(|(aggregate, id)| is_name(aggregate) && !id.is_empty());
                    if !valid {
                        return Err(format!("{stream} is not a stream: AGGREGATE/ID"));
                    }
                    Streams::One(stream)
                }
                (None, true) => Streams::All,
                _ => return Err(format!("projection {action} needs --stream or --all")),
            };
            all = false;
            let action = if *action == "replay" { "replay" } else { "skip" };
            Command::ProjectionResume { projection: (*name).to_owned(), action, streams }
        }
        ["projection", "status" | "replay" | "skip", name] => {
            return Err(format!("{name} is not a projection's name"));
        }
        ["projection", ..] => {
            return Err("projection status|replay|skip needs a projection's name".into());
        }
        _ => return Err(format!("unknown command: {}", words.join(" "))),
    };
    if command == Command::Seed && (url.is_some() || wait) {
        return Err("directory seed takes neither --url nor --wait".into());
    }
    if run.is_some() {
        return Err("only rewrite start|status|close and vault rotate start take --run".into());
    }
    if epoch.is_some() || target.is_some() {
        return Err("only vault rotate start takes --epoch and --target".into());
    }
    if authoritative.is_some() {
        return Err("only vault inventory takes --authoritative".into());
    }
    if input.is_some() {
        return Err("only rewrite start takes --input".into());
    }
    if stream.is_some() || all {
        return Err("only projection replay and skip take --stream or --all".into());
    }
    if wait && matches!(command, Command::ProjectionStatus(_) | Command::ProjectionResume { .. }) {
        return Err("projection commands take no --wait".into());
    }
    Ok(Args { command, stage, store, worker, url, wait, color })
}

/// A rewrite run's input as `--input` gives it: inline JSON, `@FILE`, or null without one.
fn input(raw: Option<&str>) -> Result<Json, String> {
    let Some(raw) = raw else { return Ok(Json::Null) };
    let text = match raw.strip_prefix('@') {
        Some(path) => std::fs::read_to_string(path).map_err(|e| format!("--input @{path}: {e}"))?,
        None => raw.to_owned(),
    };
    serde_json::from_str(&text).map_err(|e| format!("--input is not JSON: {e}"))
}

/// A rewrite run's status, judged: an error once it is complete with failed instances.
fn finished(status: &Json, label: &str) -> Result<(), String> {
    let Some(state @ (COMPLETE | "closing" | CLOSED)) = state_of(status) else {
        return Ok(());
    };
    let failed: u64 = status
        .get("passes")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|pass| pass.pointer("/counts/failed").and_then(Json::as_u64))
        .sum();
    if failed > 0 {
        return Err(format!("rewrite run {label} is {state}: {failed} instances failed"));
    }
    Ok(())
}

/// `view/NAME` or `projection/NAME`, checked: the path under `/_gesta/backfill/`.
fn target_path(target: &str) -> Result<String, String> {
    let well_formed = match target.split_once('/') {
        Some(("view" | "projection", name)) => {
            !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        }
        _ => false,
    };
    if well_formed {
        Ok(target.to_owned())
    } else {
        Err(format!("{target} is not view/NAME or projection/NAME"))
    }
}

/// Run `directory`, `backfill` or `rewrite` with `args` (the process's arguments after the
/// program).
pub(crate) async fn run(
    stack_name: &str,
    args: &[String],
    env: Option<Env>,
    sources: Option<&SourcesFn>,
    admin_key: Option<&str>,
    default: &StoreChoice,
    worker: Option<&str>,
) -> std::process::ExitCode {
    let args = match parse(args) {
        Ok(mut args) => {
            // `--worker` wins over the program's default.
            if args.worker.is_none() {
                args.worker = worker.map(str::to_owned);
            }
            args
        }
        Err(e) => {
            eprintln!("{e}\n\n{USAGE}");
            return std::process::ExitCode::from(2);
        }
    };
    let lookup = |name: &str| std::env::var(name).ok();
    let stderr = Styles::new(
        args.color.enabled(&lookup, std::io::IsTerminal::is_terminal(&std::io::stderr())),
    );
    match command(stack_name, args, env, sources, admin_key, default).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{} {error}", stderr.paint(Role::Error, "error:"));
            std::process::ExitCode::FAILURE
        }
    }
}

async fn command(
    stack_name: &str,
    args: Args,
    env: Option<Env>,
    sources: Option<&SourcesFn>,
    admin_key: Option<&str>,
    default: &StoreChoice,
) -> Result<(), String> {
    let stage = args
        .stage
        .clone()
        .or_else(|| std::env::var("GESTA_STAGE").ok())
        .or_else(|| std::env::var("USER").ok())
        .ok_or("no stage: pass --stage, or set GESTA_STAGE")?;
    let stage = StageId::new(stack_name, stage).map_err(|e| e.to_string())?;
    let secrets = Secrets::for_stage(&stage, env, sources).await.map_err(|e| e.to_string())?;
    let key = match admin_key {
        Some(name) => secrets.get(name).map_err(|e| e.to_string())?,
        None => None,
    };
    let api = Api::from_env();
    // directory seed refuses --url: it always needs the state, for the script's name.
    let worker = match &args.url {
        Some(_) => None,
        None => Some(worker(
            &read_state(&stage, &secrets, &api, args.store.as_deref(), default).await?,
            args.worker.as_deref(),
            &stage,
        )?),
    };
    let url = match (&args.url, &worker) {
        (Some(url), _) => url.trim_end_matches('/').to_owned(),
        (None, Some(attrs)) => attrs
            .url
            .clone()
            .ok_or_else(|| format!("the Worker of {stage} has no workers.dev URL: pass --url"))?,
        (None, None) => return Err("no Worker to reach".into()),
    };
    let admin = Admin::new(url, key);
    match (&args.command, &worker) {
        (Command::Seed, Some(attrs)) => {
            let touched = seed(&api, attrs, |ids| admin.touch(ids)).await?;
            println!(
                "Touched {} objects of {stage}. {} ids had no object behind them, and {} listed \
                 objects had stored nothing.",
                touched.touched, touched.missing, touched.empty
            );
            Ok(())
        }
        (Command::Seed, None) => Err("directory seed needs the stage's state".into()),
        (Command::Inventory { authoritative }, Some(attrs)) => {
            inventory(&api, &admin, attrs, authoritative.as_deref()).await
        }
        (Command::Inventory { .. }, None) => Err("vault inventory needs the stage's state".into()),
        (Command::Rotate { run, epoch, target }, _) => {
            let body = json!({ "run": run, "epoch": epoch, "target": target });
            let status =
                admin.call(reqwest::Method::POST, "/_gesta/vault/rotate/start", Some(body)).await?;
            follow_rotation(&admin, status, args.wait).await
        }
        (Command::RotationStatus, _) => {
            let status = admin.call(reqwest::Method::GET, ROTATION_STATUS, None).await?;
            follow_rotation(&admin, status, args.wait).await
        }
        (Command::Start(target), _) => {
            let path = backfill(target);
            let status = admin.call(reqwest::Method::POST, &path, None).await?;
            follow(&admin, target, &path, status, args.wait, COMPLETE).await.map(drop)
        }
        (Command::Status(target), _) => {
            let path = backfill(target);
            let status = admin.call(reqwest::Method::GET, &path, None).await?;
            follow(&admin, target, &path, status, args.wait, COMPLETE).await.map(drop)
        }
        (Command::Rewrite { rewrite, run, action }, _) => {
            let path = rewrite_path(rewrite, run);
            let label = format!("{rewrite}.{run}");
            let (status, until) = match action {
                RewriteAction::Start(raw) => {
                    let body = input(raw.as_deref())?;
                    (admin.call(reqwest::Method::POST, &path, Some(body)).await?, COMPLETE)
                }
                RewriteAction::Status => {
                    (admin.call(reqwest::Method::GET, &path, None).await?, COMPLETE)
                }
                RewriteAction::Close => {
                    let close = format!("/_gesta/rewrite/{rewrite}/close?run={run}");
                    (admin.call(reqwest::Method::POST, &close, None).await?, CLOSED)
                }
            };
            let status = follow(&admin, &label, &path, status, args.wait, until).await?;
            finished(&status, &label)
        }
        (Command::ProjectionStatus(projection), _) => {
            let status = admin.call(reqwest::Method::GET, &status_path(projection), None).await?;
            println!("{}", serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?);
            Ok(())
        }
        (Command::ProjectionResume { projection, action, streams: Streams::One(stream) }, _) => {
            let path = resume_path(projection, stream, action);
            let answer = admin.call(reqwest::Method::POST, &path, None).await?;
            println!("{}", serde_json::to_string_pretty(&answer).map_err(|e| e.to_string())?);
            Ok(())
        }
        (Command::ProjectionResume { projection, action, streams: Streams::All }, _) => {
            resume_all(&admin, projection, action).await
        }
    }
}

pub(crate) fn root_id(id: &str) -> bool {
    id.len() == 16 && id.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

async fn follow_rotation(admin: &Admin, mut status: Json, wait: bool) -> Result<(), String> {
    let run = status.get("run").and_then(Json::as_str).ok_or("missing vault run")?.to_owned();
    let mut last = None;
    loop {
        if status.get("run").and_then(Json::as_str) != Some(&run) {
            return Err("another vault rotation started".into());
        }
        let complete =
            status.get("complete").and_then(Json::as_bool).ok_or("missing vault rotation state")?;
        let failed = status.get("failure").is_some_and(|value| !value.is_null());
        if !wait || run.is_empty() || complete || failed {
            println!("{}", serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?);
            if failed {
                return Err("vault rotation blocked; fix the cause and repeat start".into());
            }
            return Ok(());
        }
        let count = |key: &str| status.get(key).and_then(Json::as_u64).unwrap_or(0);
        let progress = (count("advanced"), count("scanned"));
        if last != Some(progress) {
            eprintln!("{run}: {} shards advanced, {} scanned", progress.0, progress.1);
            last = Some(progress);
        }
        tokio::time::sleep(WAIT_EVERY).await;
        status = admin.call(reqwest::Method::GET, ROTATION_STATUS, None).await?;
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Inventory {
    model: String,
    namespace: String,
    ids: Vec<String>,
}

fn object_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|c| c.is_ascii_hexdigit())
}

async fn inventory(
    api: &Api,
    admin: &Admin,
    worker: &WorkerScriptAttrs,
    authoritative: Option<&str>,
) -> Result<(), String> {
    let status = admin.call(reqwest::Method::GET, ROTATION_STATUS, None).await?;
    let namespace = worker.vault_namespace.as_deref().ok_or("no vault namespace in state")?;
    let model = worker.vault_model.as_deref().ok_or("no vault model in state")?;
    let binding = worker
        .bindings
        .iter()
        .find(|b| b.name == "GESTA_VAULT_NAMESPACE")
        .and_then(|b| b.target.as_deref())
        .ok_or("no vault provisioning id in state")?;
    if status.get("model").and_then(Json::as_str) != Some(model)
        || status.get("namespace").and_then(Json::as_str) != Some(binding)
    {
        return Err("vault status does not match the deployed namespace and model".into());
    }
    let manifest = authoritative
        .map(|path| {
            let file = std::fs::File::open(path).map_err(|e| e.to_string())?;
            let manifest: Inventory = serde_json::from_reader(std::io::BufReader::new(file))
                .map_err(|_| "invalid authoritative inventory")?;
            if manifest.namespace != binding
                || manifest.model != model
                || !manifest.ids.iter().all(|id| object_id(id))
            {
                return Err("inventory needs the deployed model, namespace and opaque holder ids"
                    .to_owned());
            }
            Ok(manifest)
        })
        .transpose()?;
    let settings = api
        .call(&Request::get(format!("/workers/scripts/{}/settings", worker.name)))
        .await
        .map_err(|_| "cannot verify the deployed vault namespace")?;
    let matches = settings.get("bindings").and_then(Json::as_array).is_some_and(|bindings| {
        bindings.iter().any(|b| {
            b.get("namespace_id").and_then(Json::as_str) == Some(namespace)
                && b.get("class_name")
                    .and_then(Json::as_str)
                    .is_some_and(|class| worker.durable_object_classes.iter().any(|c| c == class))
        })
    });
    if !matches {
        return Err("the deployed vault namespace changed; re-establish coverage".into());
    }
    let count = import(api, namespace, model, binding, manifest, |body| {
        admin.call(reqwest::Method::POST, "/_gesta/vault/bootstrap", Some(body))
    })
    .await?;
    println!("Registered {count} listed holders. Run vault rotate status to check coverage.");
    Ok(())
}

async fn import<F, Fut>(
    api: &Api,
    namespace: &str,
    model: &str,
    binding: &str,
    manifest: Option<Inventory>,
    mut post: F,
) -> Result<u64, String>
where
    F: FnMut(Json) -> Fut,
    Fut: Future<Output = Result<Json, String>>,
{
    let mut bootstrap = |ids: &[String], authoritative: bool, verify: bool| {
        let response = post(json!({ "model": model, "namespace": binding, "ids": ids,
            "authoritative": authoritative, "verify": verify }));
        let sent = ids.len() as u64;
        async move {
            response
                .await?
                .get("registered")
                .and_then(Json::as_u64)
                .filter(|n| *n <= sent && (!authoritative || *n == sent))
                .ok_or_else(|| "invalid inventory acknowledgement".to_owned())
        }
    };
    let mut pages = Pages::default();
    let mut count = 0;
    while let Some((ids, _)) = pages.next(api, namespace).await? {
        for batch in ids.chunks(TOUCH_BATCH) {
            count += bootstrap(batch, false, false).await?;
        }
    }
    if let Some(manifest) = manifest {
        for batch in manifest.ids.chunks(TOUCH_BATCH) {
            bootstrap(batch, true, false).await?;
        }
        bootstrap(&[], false, true).await?;
    }
    Ok(count)
}

fn status_path(projection: &str) -> String {
    format!("/_gesta/projection/{projection}")
}

/// The route that resumes `stream`'s stopped lane to `projection` (`replay` or `skip`).
fn resume_path(projection: &str, stream: &str, action: &str) -> String {
    format!("/_gesta/projection/{projection}/stopped?stream={}&action={action}", escape(stream))
}

/// `text` for a query value: everything but unreserved characters percent-encoded, as UTF-8.
fn escape(text: &str) -> String {
    text.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// The streams whose lanes a projection's status lists as stopped, oldest first.
fn stopped_streams(status: &Json) -> Vec<String> {
    status
        .get("lanes")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter(|lane| lane.get("state").and_then(Json::as_str) == Some("stopped"))
        .filter_map(|lane| lane.get("stream").and_then(Json::as_str).map(str::to_owned))
        .collect()
}

/// `--all`: resume every stopped lane the status lists, reading it again until it lists none
/// this has not tried (it lists 1,000 at most). A lane no longer stopped (`409`) is passed
/// over; any other failure is reported, and fails the command once the rest are done.
async fn resume_all(admin: &Admin, projection: &str, action: &str) -> Result<(), String> {
    let mut tried = std::collections::BTreeSet::new();
    let (mut resumed, mut passed, mut failed) = (0u64, 0u64, Vec::new());
    loop {
        let status = admin.call(reqwest::Method::GET, &status_path(projection), None).await?;
        let fresh: Vec<String> =
            stopped_streams(&status).into_iter().filter(|s| !tried.contains(s)).collect();
        if fresh.is_empty() {
            break;
        }
        for stream in fresh {
            let path = resume_path(projection, &stream, action);
            match admin.call(reqwest::Method::POST, &path, None).await {
                Ok(_) => resumed += 1,
                Err(e) if e.contains("answered 409") => passed += 1,
                Err(e) => {
                    eprintln!("{stream}: {e}");
                    failed.push(stream.clone());
                }
            }
            tried.insert(stream);
        }
    }
    let verb = if action == "replay" { "Replayed" } else { "Skipped" };
    println!(
        "{verb} the stopped entries of {resumed} lanes of {projection}; {passed} were no longer \
         stopped."
    );
    match failed.len() {
        0 => Ok(()),
        n => Err(format!("{n} lanes of {projection} could not be resumed")),
    }
}

fn backfill(target: &str) -> String {
    format!("/_gesta/backfill/{target}")
}

/// A rewrite run's route: the name and run are checked, so neither needs escaping.
fn rewrite_path(rewrite: &str, run: &str) -> String {
    format!("/_gesta/rewrite/{rewrite}?run={run}")
}

/// With `wait`, poll the status route until the requested state or closure. Print state
/// changes and the last status.
async fn follow(
    admin: &Admin,
    label: &str,
    path: &str,
    mut status: Json,
    wait: bool,
    until: &str,
) -> Result<Json, String> {
    let mut shown = None;
    loop {
        let state = state_of(&status).ok_or_else(|| format!("{label}: missing run state"))?;
        if !wait || state == until || state == CLOSED {
            break;
        }
        if shown.as_deref() != Some(state) {
            eprintln!("{label}: {state}");
            shown = Some(state.to_owned());
        }
        tokio::time::sleep(WAIT_EVERY).await;
        status = admin.call(reqwest::Method::GET, path, None).await?;
    }
    println!("{}", serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?);
    Ok(status)
}

/// A run's state as the wire has it (`gesta_host::RunState`, snake case: the IaC crates do
/// not depend on the runtime).
fn state_of(status: &Json) -> Option<&str> {
    status.get("state").and_then(Json::as_str)
}

/// The stage's rows, opened with `GESTA_STATE_KEY` or `GESTA_STATE_PASSPHRASE` when the
/// secret sources hold one. Nothing is locked or written.
pub(crate) async fn read_state(
    stage: &StageId,
    secrets: &Secrets,
    api: &Api,
    flag: Option<&str>,
    default: &StoreChoice,
) -> Result<Vec<ResourceState>, String> {
    let store = crate::remote::selected_store(flag, secrets, default).await?;
    let mut engine = Engine::new(&store, providers(api));
    if let Some(text) = secrets.get(STATE_KEY).map_err(|e| e.to_string())? {
        let key = Key::parse(&text).map_err(|e| format!("{STATE_KEY} is not a key: {e}"))?;
        engine = engine.with_state_key(StateKey::new(key));
    }
    if let Some(text) = secrets.get(STATE_PASSPHRASE).map_err(|e| e.to_string())? {
        engine = engine.with_state_key(Passphrase::new(text));
    }
    engine.read(stage).await.map_err(|e| e.to_string())
}

/// The model Worker among `rows`: a script with Durable Object classes, the one `fqn` names if
/// given.
fn worker(
    rows: &[ResourceState],
    fqn: Option<&str>,
    stage: &StageId,
) -> Result<WorkerScriptAttrs, String> {
    let models: Vec<(&str, WorkerScriptAttrs)> = rows
        .iter()
        .filter(|row| row.resource_type == WorkerScript::TYPE)
        .filter_map(|row| {
            let attrs = serde_json::from_value::<WorkerScriptAttrs>(row.attrs.clone()?).ok()?;
            (!attrs.durable_object_classes.is_empty()).then_some((row.fqn.as_str(), attrs))
        })
        .collect();
    let chosen = match fqn {
        Some(fqn) => models.into_iter().find(|(id, _)| *id == fqn),
        None if models.len() > 1 => {
            let ids = models.iter().map(|(id, _)| *id).collect::<Vec<_>>().join(", ");
            return Err(format!("{stage} has several model Workers ({ids}): pass --worker"));
        }
        None => models.into_iter().next(),
    };
    chosen.map(|(_, attrs)| attrs).ok_or_else(|| match fqn {
        Some(fqn) => format!("{stage} has no deployed model Worker {fqn}"),
        None => format!("{stage} has no deployed model Worker in its state"),
    })
}

/// What touching ids found, summed over the batches, and how many listed objects were left out
/// because they had stored nothing.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Touched {
    pub touched: u64,
    pub missing: u64,
    pub empty: u64,
}

/// A truncated or looping listing must never look like a successful inventory.
#[derive(Default)]
struct Pages {
    cursor: Option<String>,
    seen: BTreeSet<String>,
    done: bool,
}

impl Pages {
    async fn next(
        &mut self,
        api: &Api,
        namespace: &str,
    ) -> Result<Option<(Vec<String>, u64)>, String> {
        if self.done {
            return Ok(None);
        }
        let mut request =
            Request::get(format!("/workers/durable_objects/namespaces/{namespace}/objects"))
                .query("limit", LIST_LIMIT);
        if let Some(cursor) = &self.cursor {
            request = request.query("cursor", cursor);
        }
        let body = api.send(&request).await.map_err(|_| "could not list the namespace")?;
        let malformed = "malformed Durable Object listing";
        let listed = body.get("result").and_then(Json::as_array).ok_or(malformed)?;
        let info = body.get("result_info").and_then(Json::as_object).ok_or(malformed)?;
        if info.get("count").is_some_and(|n| n.as_u64() != Some(listed.len() as u64)) {
            return Err(malformed.into());
        }
        let mut ids = Vec::new();
        let mut empty = 0;
        for object in listed {
            let id = object.get("id").and_then(Json::as_str).ok_or(malformed)?;
            match object.get("hasStoredData").and_then(Json::as_bool) {
                Some(false) => empty += 1,
                Some(true) if object_id(id) => ids.push(id.to_owned()),
                _ => return Err(malformed.into()),
            }
        }
        match info.get("cursor") {
            Some(Json::String(next)) if !next.is_empty() => {
                if listed.is_empty() || !self.seen.insert(next.clone()) {
                    return Err("empty page or repeated Durable Object cursor".into());
                }
                self.cursor = Some(next.clone());
            }
            Some(Json::Null | Json::String(_)) => self.done = true,
            _ => return Err(malformed.into()),
        }
        Ok(Some((ids, empty)))
    }
}

/// Touch every stored object of `worker`'s classes: list each namespace's objects a page at a
/// time, and hand their ids to `touch` in batches of [`TOUCH_BATCH`], a few at once.
async fn seed<F, Fut>(api: &Api, worker: &WorkerScriptAttrs, touch: F) -> Result<Touched, String>
where
    F: Fn(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = Result<Touched, String>>,
{
    let namespaces = api
        .list(&Request::get("/workers/durable_objects/namespaces"))
        .await
        .map_err(|e| e.to_string())?;
    let ours: Vec<String> = namespaces
        .iter()
        .filter(|ns| ns.get("script").and_then(Json::as_str) == Some(worker.name.as_str()))
        .filter(|ns| {
            ns.get("class")
                .and_then(Json::as_str)
                .is_some_and(|class| worker.durable_object_classes.iter().any(|c| c == class))
        })
        .filter_map(|ns| ns.get("id").and_then(Json::as_str).map(str::to_owned))
        .collect();
    if ours.is_empty() {
        return Err(format!("the account has no Durable Object namespace of {}", worker.name));
    }
    let mut sum = Touched::default();
    for namespace in ours {
        let mut pages = Pages::default();
        while let Some((ids, empty)) = pages.next(api, &namespace).await? {
            sum.empty += empty;
            let batches: Vec<Vec<String>> = ids.chunks(TOUCH_BATCH).map(<[_]>::to_vec).collect();
            let mut answers =
                stream::iter(batches.into_iter().map(&touch)).buffer_unordered(TOUCH_CONCURRENCY);
            while let Some(answer) = answers.next().await {
                let answer = answer?;
                sum.touched += answer.touched;
                sum.missing += answer.missing;
            }
        }
    }
    Ok(sum)
}

/// Fetch directly from the running Worker on every retirement attempt, including resumes.
pub(crate) async fn rotation_status(url: &str, key: String) -> Result<Json, String> {
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).map_err(|_| "cannot request fresh vault status")?;
    let path = format!("{ROTATION_STATUS}?nonce={:032x}", u128::from_be_bytes(nonce));
    Admin::new(url.to_owned(), Some(key)).call(reqwest::Method::GET, &path, None).await
}

/// A model Worker's admin routes over HTTPS, with the admin key as a bearer token.
struct Admin {
    http: reqwest::Client,
    url: String,
    key: Option<String>,
}

impl Admin {
    fn new(url: String, key: Option<String>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .user_agent(concat!("gesta-iac-cloudflare/", env!("CARGO_PKG_VERSION")))
            .build()
            .unwrap_or_default();
        Self { http, url, key }
    }

    async fn touch(&self, ids: Vec<String>) -> Result<Touched, String> {
        let answer =
            self.call(reqwest::Method::POST, "/_gesta/touch", Some(json!({ "ids": ids }))).await?;
        let count = |name: &str| answer.get(name).and_then(Json::as_u64).unwrap_or(0);
        Ok(Touched { touched: count("touched"), missing: count("missing"), empty: 0 })
    }

    /// One call, retried with backoff on network errors and 5xx answers. Errors never carry
    /// the URL.
    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Json>,
    ) -> Result<Json, String> {
        let mut delay = Duration::from_millis(500);
        let mut attempt = 1;
        loop {
            let mut request = self.http.request(method.clone(), format!("{}{path}", self.url));
            if let Some(key) = &self.key {
                request = request.bearer_auth(key);
            }
            if let Some(body) = &body {
                request = request
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(body.to_string());
            }
            let failure = match request.send().await {
                Ok(response) => {
                    let status = response.status();
                    let text = response.text().await.map_err(|e| self.scrub(&chain(e)))?;
                    if status.is_success() {
                        return serde_json::from_str(&text)
                            .map_err(|e| format!("{path} answered {status} with no JSON: {e}"));
                    }
                    // Gesta's own refusals carry `error`; anything else is the platform's.
                    let refusal = serde_json::from_str::<Json>(&text).ok().and_then(|body| {
                        body.get("error").and_then(Json::as_str).map(str::to_owned)
                    });
                    let failure = match &refusal {
                        Some(message) => format!("{path} answered {status}: {message}"),
                        None => format!("{path} answered {status}: {}", self.scrub(&clip(&text))),
                    };
                    if !status.is_server_error() {
                        return Err(match (status.as_u16(), refusal) {
                            (401 | 403, _) => format!("{failure} (is the admin key set?)"),
                            (404, None) => {
                                format!("{failure} (are the admin routes on: GESTA_ADMIN?)")
                            }
                            _ => failure,
                        });
                    }
                    failure
                }
                Err(e) => self.scrub(&chain(e)),
            };
            if attempt >= ATTEMPTS {
                return Err(failure);
            }
            tokio::time::sleep(delay).await;
            delay = delay.saturating_mul(2);
            attempt += 1;
        }
    }

    /// `text` with the Worker's host replaced: a workers.dev host names the account.
    fn scrub(&self, text: &str) -> String {
        let host =
            reqwest::Url::parse(&self.url).ok().and_then(|u| u.host_str().map(str::to_owned));
        match host {
            Some(host) if !host.is_empty() => text.replace(&host, "<worker>"),
            _ => text.to_owned(),
        }
    }
}

/// An HTTP client error and its causes ("error sending request: … connection refused"), without
/// the URL.
fn chain(error: reqwest::Error) -> String {
    let error = error.without_url();
    let mut text = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

/// At most 300 characters of an error body.
fn clip(text: &str) -> String {
    let text = text.trim();
    match text.char_indices().nth(300) {
        Some((at, _)) => format!("{}…", text.get(..at).unwrap_or_default()),
        None => text.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use futures_util::future::LocalBoxFuture;

    use super::*;
    use crate::{Response, Transport};

    fn args(words: &str) -> Vec<String> {
        words.split_whitespace().map(str::to_owned).collect()
    }

    #[test]
    fn parses_the_commands() {
        let seed = parse(&args("directory seed --stage m8")).unwrap();
        assert_eq!((seed.command, seed.stage.as_deref()), (Command::Seed, Some("m8")));
        let start = parse(&args("backfill start view/OwnerActivity --wait")).unwrap();
        assert_eq!(start.command, Command::Start("view/OwnerActivity".into()));
        assert!(start.wait);
        let status = parse(&args("backfill status projection/movements --url http://x")).unwrap();
        assert_eq!(status.command, Command::Status("projection/movements".into()));
        assert_eq!(status.url.as_deref(), Some("http://x"));
        for bad in [
            "backfill start",
            "backfill start agg/Account",
            "backfill start view/",
            "backfill start view/a/b",
            "backfill stop view/A",
            "directory seed --url http://x",
            "directory seed --wait",
            "directory list",
            "backfill status view/A --force",
        ] {
            assert!(parse(&args(bad)).is_err(), "{bad} parsed");
        }
    }

    #[test]
    fn a_rotation_needs_both_fences_and_inventory_needs_state() {
        let start =
            parse(&args("vault rotate start --run v2 --epoch 0 --target abcdef0123456789 --wait"))
                .unwrap();
        assert!(start.wait);
        assert_eq!(
            start.command,
            Command::Rotate { run: "v2".into(), epoch: 0, target: "abcdef0123456789".into() }
        );
        for bad in [
            "vault rotate start --run v2 --epoch 0",
            "vault rotate start --run v2 --target abcdef0123456789",
            "vault rotate start --run v2 --epoch 0 --target not-a-root",
            "vault rotate start --run v2 --epoch 9007199254740992 --target abcdef0123456789",
            "vault rotate status --run v2",
            "vault inventory --url http://x",
            "vault rotate start --run v2 --epoch 0 --target abcdef0123456789 --authoritative x",
        ] {
            assert!(parse(&args(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn parses_the_rewrite_commands() {
        let start =
            parse(&args(r#"rewrite start SealNotes --run seal-1 --input {"tag":1} --wait"#))
                .unwrap();
        let expected = Command::Rewrite {
            rewrite: "SealNotes".into(),
            run: "seal-1".into(),
            action: RewriteAction::Start(Some(r#"{"tag":1}"#.into())),
        };
        assert_eq!(start.command, expected);
        assert!(start.wait);
        let plain = parse(&args("rewrite start SealNotes")).unwrap();
        let expected = Command::Rewrite {
            rewrite: "SealNotes".into(),
            run: "default".into(),
            action: RewriteAction::Start(None),
        };
        assert_eq!(plain.command, expected);
        let status = parse(&args("rewrite status SealNotes --run seal-1 --url http://x")).unwrap();
        let expected = Command::Rewrite {
            rewrite: "SealNotes".into(),
            run: "seal-1".into(),
            action: RewriteAction::Status,
        };
        assert_eq!(status.command, expected);
        let close =
            parse(&args("rewrite close Seal-Notes --run seal-1 --worker api --wait")).unwrap();
        assert_eq!(
            close.command,
            Command::Rewrite {
                rewrite: "Seal-Notes".into(),
                run: "seal-1".into(),
                action: RewriteAction::Close,
            }
        );
        assert_eq!(close.worker.as_deref(), Some("api"));
        assert!(close.wait);
        for bad in [
            "rewrite start",
            "rewrite start Seal.Notes",
            "rewrite start Seal/Notes",
            "rewrite start SealNotes --run Seal",
            "rewrite start SealNotes --run a.b",
            "rewrite status SealNotes --input {}",
            "rewrite close SealNotes",
            "rewrite close SealNotes --run",
            "rewrite close SealNotes --run Seal",
            "rewrite close Seal.Notes --run r1",
            "rewrite close SealNotes --run r1 --input null",
            "rewrite stop SealNotes",
            "backfill start view/A --run r1",
            "backfill start view/A --input {}",
            "directory seed --run r1",
        ] {
            assert!(parse(&args(bad)).is_err(), "{bad} parsed");
        }
    }

    #[test]
    fn parses_the_projection_commands() {
        let status = parse(&args("projection status Recorder --stage m15")).unwrap();
        assert_eq!(status.command, Command::ProjectionStatus("Recorder".into()));
        let one = parse(&args("projection replay Recorder --stream Account/a-1")).unwrap();
        let expected = Command::ProjectionResume {
            projection: "Recorder".into(),
            action: "replay",
            streams: Streams::One("Account/a-1".into()),
        };
        assert_eq!(one.command, expected);
        let all = parse(&args("projection skip Recorder --all --url http://x")).unwrap();
        let expected = Command::ProjectionResume {
            projection: "Recorder".into(),
            action: "skip",
            streams: Streams::All,
        };
        assert_eq!(all.command, expected);
        for bad in [
            "projection status",
            "projection status Re.corder",
            "projection replay Recorder",
            "projection replay Recorder --stream Account/a --all",
            "projection replay Recorder --stream nobody",
            "projection replay Recorder --stream /a",
            "projection skip Recorder --stream Account/",
            "projection stop Recorder --all",
            "projection status Recorder --all",
            "projection status Recorder --wait",
            "projection replay Recorder --all --wait",
            "backfill start view/A --stream Account/a",
            "rewrite start SealNotes --all",
        ] {
            assert!(parse(&args(bad)).is_err(), "{bad} parsed");
        }
    }

    #[test]
    fn the_stopped_streams_come_from_the_status_and_are_escaped_for_the_query() {
        let status = json!({
            "projection": "Recorder", "stopped": 2, "open": 1,
            "lanes": [
                { "stream": "Account/a 1", "lane": "sink:Recorder", "state": "stopped", "seq": 4, "error": "", "since": 1 },
                { "stream": "Account/b", "lane": "pg:PG", "state": "open", "error": "", "since": 2 },
                { "stream": "Account/c&d", "lane": "sink:Recorder", "state": "stopped", "seq": 1, "error": "", "since": 3 },
            ],
        });
        assert_eq!(stopped_streams(&status), ["Account/a 1", "Account/c&d"]);
        assert_eq!(
            resume_path("Recorder", "Account/c&d=é", "skip"),
            "/_gesta/projection/Recorder/stopped?stream=Account%2Fc%26d%3D%C3%A9&action=skip"
        );
    }

    #[test]
    fn reads_the_input_inline_or_from_a_file() {
        assert_eq!(input(None).unwrap(), Json::Null);
        assert_eq!(input(Some(r#"{"tag":"x"}"#)).unwrap(), json!({ "tag": "x" }));
        let path = std::env::temp_dir().join(format!("gesta-input-{}.json", std::process::id()));
        std::fs::write(&path, r#"{"tag":"y"}"#).unwrap();
        let from_file = input(Some(&format!("@{}", path.display())));
        std::fs::remove_file(&path).unwrap();
        assert_eq!(from_file.unwrap(), json!({ "tag": "y" }));
        assert!(input(Some("{")).unwrap_err().contains("--input"));
        assert!(input(Some("@/no/such/gesta-file")).unwrap_err().contains("/no/such/gesta-file"));
    }

    #[test]
    fn a_complete_rewrite_run_with_failures_fails_the_command() {
        let status = |state: &str, failed: u64| json!({ "state": state, "passes": [{ "counts": { "sources": 3, "failed": failed } }] });
        assert_eq!(finished(&status("complete", 0), "SealNotes.r1"), Ok(()));
        assert_eq!(finished(&status("rewriting", 2), "SealNotes.r1"), Ok(()));
        for state in ["complete", "closing", "closed"] {
            let failed = finished(&status(state, 2), "SealNotes.r1").unwrap_err();
            assert_eq!(failed, format!("rewrite run SealNotes.r1 is {state}: 2 instances failed"));
        }
    }

    #[tokio::test]
    async fn close_waits_on_status_and_reports_failures_even_on_retry() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let closed = r#"{"state":"closed","passes":[{"counts":{"failed":2}}]}"#;
            let mut requests = Vec::new();
            for (code, body) in [
                (409, r#"{"error":"run not complete"}"#),
                (202, r#"{"state":"closing"}"#),
                (200, closed),
                (200, closed),
                (200, closed),
            ] {
                let (mut socket, _) = listener.accept().unwrap();
                let mut lines = BufReader::new(&socket).lines();
                requests.push(lines.next().unwrap().unwrap());
                for header in lines {
                    let header = header.unwrap().to_ascii_lowercase();
                    if header.is_empty() {
                        break;
                    }
                    if let Some(length) = header.strip_prefix("content-length:") {
                        assert_eq!(length.trim(), "0");
                    }
                }
                write!(
                    socket,
                    "HTTP/1.1 {code} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
            requests
        });
        let store = StoreChoice::Local;
        let invoke = |verb: &str| {
            let words = format!("rewrite {verb} SealNotes --run r1 --stage dev --url {url} --wait");
            let args = parse(&args(&words)).unwrap();
            command("bank", args, None, None, None, &store)
        };
        let error = invoke("close").await.unwrap_err();
        assert!(error.contains("409") && error.contains("run not complete"), "{error}");
        for verb in ["close", "close", "status"] {
            let error = invoke(verb).await.unwrap_err();
            assert_eq!(error, "rewrite run SealNotes.r1 is closed: 2 instances failed");
        }
        let close = "POST /_gesta/rewrite/SealNotes/close?run=r1 HTTP/1.1";
        let read = "GET /_gesta/rewrite/SealNotes?run=r1 HTTP/1.1";
        assert_eq!(server.join().unwrap(), [close, close, read, close, read]);
    }

    fn row(fqn: &str, resource_type: &str, attrs: Json) -> ResourceState {
        serde_json::from_value(json!({
            "format": 1, "fqn": fqn, "resource_type": resource_type, "instance_id": "i",
            "status": "created", "props": {}, "attrs": attrs,
        }))
        .unwrap()
    }

    #[test]
    fn finds_the_model_worker_in_the_state() {
        let stage = StageId::new("bank", "m8").unwrap();
        let api = json!({ "name": "bank-m8-api-i", "durable_object_classes": ["BankDomain"],
            "url": "https://u" });
        let plain = json!({ "name": "bank-m8-web-i", "durable_object_classes": [] });
        let ledger = json!({ "name": "bank-m8-ledger-i" });
        let mut rows = vec![
            row("api", WorkerScript::TYPE, api),
            row("web", WorkerScript::TYPE, plain),
            row("ledger", "Cloudflare.D1Database", ledger),
        ];
        assert_eq!(worker(&rows, None, &stage).unwrap().name, "bank-m8-api-i");
        assert_eq!(worker(&rows, Some("api"), &stage).unwrap().url.as_deref(), Some("https://u"));
        assert!(worker(&rows, Some("web"), &stage).is_err(), "a script with no classes");
        let other = json!({ "name": "bank-m8-two-i", "durable_object_classes": ["Other"] });
        rows.push(row("two", WorkerScript::TYPE, other));
        let several = worker(&rows, None, &stage).unwrap_err();
        assert!(several.contains("api, two") && several.contains("--worker"), "{several}");
        assert!(worker(&[], None, &stage).is_err());
    }

    /// The account's listing: one namespace of ours with 250 stored objects over two pages, an
    /// object that stored nothing, and a namespace of another script.
    struct Listing {
        seen: Rc<RefCell<Vec<Request>>>,
    }

    impl Transport for Listing {
        fn send<'a>(&'a self, r: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
            self.seen.borrow_mut().push(r.clone());
            let cursor = r.query.iter().find(|(k, _)| k == "cursor").map(|(_, v)| v.as_str());
            let objects = |from: u32, to: u32| {
                (from..to).map(|i| json!({ "id": format!("{i:064x}"), "hasStoredData": true }))
            };
            let body = match (r.path.as_str(), cursor) {
                ("/workers/durable_objects/namespaces", _) => json!({
                    "success": true,
                    "result": [
                        { "id": "ns-other", "script": "someone-else", "class": "BankDomain" },
                        { "id": "ns-ours", "script": "bank-m8-api-i", "class": "BankDomain" },
                    ],
                    "result_info": { "page": 1, "total_pages": 1 },
                }),
                ("/workers/durable_objects/namespaces/ns-ours/objects", None) => json!({
                    "success": true,
                    "result": objects(0, 150).chain([json!({ "id": "e", "hasStoredData": false })])
                        .collect::<Vec<_>>(),
                    "result_info": { "count": 151, "cursor": "c1" },
                }),
                ("/workers/durable_objects/namespaces/ns-ours/objects", Some("c1")) => json!({
                    "success": true,
                    "result": objects(150, 250).collect::<Vec<_>>(),
                    "result_info": { "count": 100, "cursor": "" },
                }),
                (path, _) => panic!("unexpected request to {path}"),
            };
            Box::pin(async move { Ok(Response { status: 200, body, retry_after: None }) })
        }
        fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    #[test]
    fn seed_touches_every_stored_object_of_the_workers_namespaces_in_batches() {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let api = Api::new(Listing { seen: seen.clone() });
        let attrs: WorkerScriptAttrs = serde_json::from_value(
            json!({ "name": "bank-m8-api-i", "durable_object_classes": ["BankDomain"] }),
        )
        .unwrap();
        let batches = RefCell::new(Vec::new());
        let touched = pollster::block_on(seed(&api, &attrs, |ids| {
            batches.borrow_mut().push(ids.clone());
            async move { Ok(Touched { touched: ids.len() as u64 - 1, missing: 1, empty: 0 }) }
        }))
        .unwrap();
        let batches = batches.into_inner();
        // 150 ids on the first page (the empty object left out), 100 on the second.
        let sizes: Vec<usize> = batches.iter().map(Vec::len).collect();
        assert_eq!(sizes, [100, 50, 100]);
        let all: std::collections::BTreeSet<String> = batches.into_iter().flatten().collect();
        assert_eq!(all.len(), 250, "every stored object once");
        assert!(!all.contains("e"));
        assert_eq!(touched, Touched { touched: 247, missing: 3, empty: 1 });
        let paths: Vec<String> = seen.borrow().iter().map(|r| r.path.clone()).collect();
        assert!(!paths.iter().any(|p| p.contains("ns-other")), "another script's namespace");
    }

    #[test]
    fn only_a_fully_acknowledged_manifest_covers_a_holder_hidden_from_the_listing() {
        let api = Api::new(Listing { seen: Rc::default() });
        let hidden = format!("{:064x}", 900);
        for (supply, accept) in [(false, false), (true, false), (true, true)] {
            let manifest = supply.then(|| Inventory {
                model: "Bank".into(),
                namespace: "bank".into(),
                ids: vec![hidden.clone()],
            });
            let mut imported = false;
            let mut certified = false;
            let result =
                pollster::block_on(import(&api, "ns-ours", "Bank", "bank", manifest, |body| {
                    let ids = body["ids"].as_array().unwrap();
                    let mut registered = ids.len();
                    if body["authoritative"] == true {
                        assert_eq!(ids.as_slice(), [json!(hidden)]);
                        imported = true;
                        if !accept {
                            registered = 0;
                        }
                    } else if body["verify"] == true {
                        assert!(imported);
                        certified = true;
                    } else {
                        assert!(!ids.contains(&json!(hidden)));
                    }
                    async move { Ok(json!({"registered": registered})) }
                }));
            assert_eq!(result.is_ok(), !supply || accept);
            assert_eq!(certified, supply && accept);
        }
    }

    #[test]
    fn an_omitted_page_or_repeated_cursor_blocks_inventory() {
        struct Broken(Json);
        impl Transport for Broken {
            fn send<'a>(
                &'a self,
                request: &'a Request,
            ) -> LocalBoxFuture<'a, Result<Response, String>> {
                let page = json!({
                    "result": [{"id": "a".repeat(64), "hasStoredData": true}],
                    "result_info": {"cursor": "again", "count": 1},
                });
                let later = request.query.iter().any(|(name, _)| name == "cursor");
                let body = if later && !self.0.is_null() { self.0.clone() } else { page };
                Box::pin(async move { Ok(Response { status: 200, body, retry_after: None }) })
            }

            fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
                Box::pin(async {})
            }
        }
        for second in [
            Json::Null,
            json!({"result_info":{"cursor":""}}),
            json!({"result":[],"result_info":{"cursor":"","count":1}}),
            json!({"result":[{"id":"unknown"}],"result_info":{"cursor":""}}),
        ] {
            let mut pages = Pages::default();
            let api = Api::new(Broken(second));
            pollster::block_on(async {
                assert!(pages.next(&api, "ns").await.unwrap().is_some());
                assert!(pages.next(&api, "ns").await.is_err());
            });
        }
    }

    #[test]
    fn seed_refuses_a_worker_with_no_namespace() {
        let api = Api::new(Listing { seen: Rc::default() });
        let attrs: WorkerScriptAttrs = serde_json::from_value(
            json!({ "name": "bank-m8-gone-i", "durable_object_classes": ["BankDomain"] }),
        )
        .unwrap();
        let result = pollster::block_on(seed(&api, &attrs, |_| async { Ok(Touched::default()) }));
        assert!(result.unwrap_err().contains("no Durable Object namespace"));
    }

    #[test]
    fn errors_never_name_the_workers_host() {
        let admin = Admin::new("https://bank-m8-api-x.sub.workers.dev".into(), None);
        let text = admin.scrub("dns error: bank-m8-api-x.sub.workers.dev: no such host");
        assert_eq!(text, "dns error: <worker>: no such host");
    }

    #[test]
    fn clips_long_bodies() {
        assert_eq!(clip(" short "), "short");
        assert_eq!(clip(&"é".repeat(400)).chars().count(), 301);
    }
}
