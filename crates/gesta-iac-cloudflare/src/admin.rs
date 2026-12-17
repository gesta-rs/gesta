//! `directory seed`, `backfill start|status` and `rewrite start|status`: commands that reach a
//! deployed model's admin routes (`/_gesta/touch`, `/_gesta/backfill/...` and
//! `/_gesta/rewrite/...`, which `GESTA_ADMIN` turns on).
//!
//! The Worker is found in the stage's state: the one script with Durable Object classes, or the
//! one `--worker` names. `--url` reaches another, such as one under `wrangler dev`. The
//! workers.dev URL names the account's subdomain, so nothing here prints it, and errors from the
//! HTTP client are stripped of it.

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
       <program> backfill start|status view/NAME|projection/NAME [--stage STAGE] [--worker FQN]
                 [--url URL] [--state STORE] [--wait] [--color WHEN]
       <program> rewrite start NAME [--run ID] [--input JSON|@FILE] [--stage STAGE]
                 [--worker FQN] [--url URL] [--state STORE] [--wait] [--color WHEN]
       <program> rewrite status NAME [--run ID] [--stage STAGE] [--worker FQN] [--url URL]
                 [--state STORE] [--wait] [--color WHEN]

directory seed wakes every object of the stage's model Worker. It lists the Durable Objects of the
Worker's classes through the Cloudflare API and posts their ids to /_gesta/touch, 100 at a
time: an aggregate written before the directory existed lists itself and catches up the
consumers it feeds. Run it after deploying the first version with backfill. Cloudflare's listing
trails new objects by minutes, so a seed soon after writes may miss some: run it again later, as
often as needed. Objects touched again later need no seed.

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
rewrite status prints where the run stands. --wait polls until it is complete. A complete run
that lists failed instances exits 1.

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
/// The state of a finished run.
const COMPLETE: &str = "complete";
/// Attempts at one admin call before giving up (network errors and 5xx answers are retried).
const ATTEMPTS: u32 = 5;

/// The run `rewrite start` and `rewrite status` name without `--run`.
const DEFAULT_RUN: &str = "default";

#[derive(Debug, Clone, PartialEq, Eq)]
enum Command {
    Seed,
    Start(String),
    Status(String),
    /// `input` as given: inline JSON, or `@FILE`.
    RewriteStart {
        rewrite: String,
        run: String,
        input: Option<String>,
    },
    RewriteStatus {
        rewrite: String,
        run: String,
    },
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

/// Whether `command` is one of this module's: `directory`, `backfill` or `rewrite`.
pub(crate) fn handles(command: &str) -> bool {
    matches!(command, "directory" | "backfill" | "rewrite")
}

fn parse(args: &[String]) -> Result<Args, String> {
    let mut words = Vec::new();
    let (mut stage, mut worker, mut url, mut wait) = (None, None, None, false);
    let (mut store, mut run, mut input) = (None, None, None);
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
            "--input" => input = Some(value("--input")?),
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
        ["backfill", "start", target] => Command::Start(target_path(target)?),
        ["backfill", "status", target] => Command::Status(target_path(target)?),
        ["backfill", "start" | "status"] => {
            return Err("backfill needs a target: view/NAME or projection/NAME".into());
        }
        ["rewrite", verb @ ("start" | "status"), rewrite] => {
            if rewrite.is_empty() || !rewrite.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                return Err(format!("{rewrite} is not a rewrite's name"));
            }
            let run = run.take().unwrap_or_else(|| DEFAULT_RUN.to_owned());
            gesta_core::check_run(&run).map_err(|e| e.to_string())?;
            let rewrite = (*rewrite).to_owned();
            match *verb {
                "start" => Command::RewriteStart { rewrite, run, input: input.take() },
                _ => Command::RewriteStatus { rewrite, run },
            }
        }
        ["rewrite", "start" | "status"] => return Err("rewrite needs a rewrite's name".into()),
        _ => return Err(format!("unknown command: {}", words.join(" "))),
    };
    if command == Command::Seed && (url.is_some() || wait) {
        return Err("directory seed takes neither --url nor --wait".into());
    }
    if run.is_some() {
        return Err("only rewrite start and rewrite status take --run".into());
    }
    if input.is_some() {
        return Err("only rewrite start takes --input".into());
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
    let failed: u64 = status
        .get("passes")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|pass| pass.pointer("/counts/failed").and_then(Json::as_u64))
        .sum();
    match state_of(status) == Some(COMPLETE) && failed > 0 {
        true => Err(format!("rewrite run {label} is complete: {failed} instances failed")),
        false => Ok(()),
    }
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
) -> std::process::ExitCode {
    let args = match parse(args) {
        Ok(args) => args,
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
        (Command::Start(target), _) => {
            let path = backfill(target);
            let status = admin.call(reqwest::Method::POST, &path, None).await?;
            follow(&admin, target, &path, status, args.wait).await.map(drop)
        }
        (Command::Status(target), _) => {
            let path = backfill(target);
            let status = admin.call(reqwest::Method::GET, &path, None).await?;
            follow(&admin, target, &path, status, args.wait).await.map(drop)
        }
        (Command::RewriteStart { rewrite, run, input: raw }, _) => {
            let (path, label) = (rewrite_path(rewrite, run), format!("{rewrite}.{run}"));
            let body = input(raw.as_deref())?;
            let status = admin.call(reqwest::Method::POST, &path, Some(body)).await?;
            finished(&follow(&admin, &label, &path, status, args.wait).await?, &label)
        }
        (Command::RewriteStatus { rewrite, run }, _) => {
            let (path, label) = (rewrite_path(rewrite, run), format!("{rewrite}.{run}"));
            let status = admin.call(reqwest::Method::GET, &path, None).await?;
            finished(&follow(&admin, &label, &path, status, args.wait).await?, &label)
        }
    }
}

fn backfill(target: &str) -> String {
    format!("/_gesta/backfill/{target}")
}

/// A rewrite run's route: the name and run are checked, so neither needs escaping.
fn rewrite_path(rewrite: &str, run: &str) -> String {
    format!("/_gesta/rewrite/{rewrite}?run={run}")
}

/// Print `status`; with `wait`, poll `path` until the run is complete, printing each change of
/// state. Returns the last status.
async fn follow(
    admin: &Admin,
    label: &str,
    path: &str,
    mut status: Json,
    wait: bool,
) -> Result<Json, String> {
    let mut shown: Option<String> = None;
    while wait && state_of(&status) != Some(COMPLETE) {
        let state = state_of(&status).map(str::to_owned);
        if state != shown {
            eprintln!("{label}: {}", state.as_deref().unwrap_or("no state"));
            shown = state;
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
async fn read_state(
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
        let mut cursor: Option<String> = None;
        loop {
            let mut request =
                Request::get(format!("/workers/durable_objects/namespaces/{namespace}/objects"))
                    .query("limit", LIST_LIMIT);
            if let Some(cursor) = &cursor {
                request = request.query("cursor", cursor);
            }
            let body = api.send(&request).await.map_err(|e| e.to_string())?;
            let listed = body.get("result").and_then(Json::as_array).cloned().unwrap_or_default();
            // An object that never stored anything holds no gesta object.
            let (ids, empty): (Vec<&Json>, Vec<&Json>) = listed
                .iter()
                .partition(|o| o.get("hasStoredData").and_then(Json::as_bool) != Some(false));
            sum.empty += empty.len() as u64;
            let ids: Vec<String> = ids
                .into_iter()
                .filter_map(|o| o.get("id").and_then(Json::as_str).map(str::to_owned))
                .collect();
            let batches: Vec<Vec<String>> = ids.chunks(TOUCH_BATCH).map(<[_]>::to_vec).collect();
            let mut answers =
                stream::iter(batches.into_iter().map(&touch)).buffer_unordered(TOUCH_CONCURRENCY);
            while let Some(answer) = answers.next().await {
                let answer = answer?;
                sum.touched += answer.touched;
                sum.missing += answer.missing;
            }
            let next = body
                .get("result_info")
                .and_then(|i| i.get("cursor"))
                .and_then(Json::as_str)
                .filter(|c| !c.is_empty())
                .map(str::to_owned);
            if next.is_none() || next == cursor {
                break;
            }
            cursor = next;
        }
    }
    Ok(sum)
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
    fn parses_the_rewrite_commands() {
        let start =
            parse(&args(r#"rewrite start SealNotes --run seal-1 --input {"tag":1} --wait"#))
                .unwrap();
        let expected = Command::RewriteStart {
            rewrite: "SealNotes".into(),
            run: "seal-1".into(),
            input: Some(r#"{"tag":1}"#.into()),
        };
        assert_eq!(start.command, expected);
        assert!(start.wait);
        let plain = parse(&args("rewrite start SealNotes")).unwrap();
        let expected = Command::RewriteStart {
            rewrite: "SealNotes".into(),
            run: "default".into(),
            input: None,
        };
        assert_eq!(plain.command, expected);
        let status = parse(&args("rewrite status SealNotes --run seal-1 --url http://x")).unwrap();
        let expected = Command::RewriteStatus { rewrite: "SealNotes".into(), run: "seal-1".into() };
        assert_eq!(status.command, expected);
        for bad in [
            "rewrite start",
            "rewrite start Seal.Notes",
            "rewrite start Seal/Notes",
            "rewrite start SealNotes --run Seal",
            "rewrite start SealNotes --run a.b",
            "rewrite status SealNotes --input {}",
            "rewrite stop SealNotes",
            "backfill start view/A --run r1",
            "backfill start view/A --input {}",
            "directory seed --run r1",
        ] {
            assert!(parse(&args(bad)).is_err(), "{bad} parsed");
        }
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
        let failed = finished(&status("complete", 2), "SealNotes.r1").unwrap_err();
        assert_eq!(failed, "rewrite run SealNotes.r1 is complete: 2 instances failed");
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
