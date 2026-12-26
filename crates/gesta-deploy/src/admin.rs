//! Application administration over HTTP. Use [`run`] with `--url`, or [`run_with`]
//! to discover an endpoint and enumerate stored objects through a deployment target.

use std::io::IsTerminal as _;
use std::process::ExitCode;
use std::time::Duration;

use futures_util::stream::{self, LocalBoxStream, StreamExt as _};
use serde_json::{Value as Json, json};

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

directory seed asks the target for stored objects and posts their ids to /_gesta/touch,
100 at a time. This lets older aggregates list themselves and catch up their consumers.
If the listing trails new objects, repeat the command later.

vault inventory registers the holders the target lists. Drain pre-index writers first. A listing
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

Pass --url to contact an explicit endpoint. Otherwise the deployment target selects the
application. The admin routes must be on (GESTA_ADMIN). When available the admin key is
sent as Authorization: Bearer.";

/// How many object ids one `/_gesta/touch` carries (the route's cap).
const TOUCH_BATCH: usize = 100;
/// How many touch requests are in flight at once.
const TOUCH_CONCURRENCY: usize = 8;
/// How often `--wait` reads the status.
const WAIT_EVERY: Duration = Duration::from_secs(2);
/// Terminal states for `--wait`. Only `closed` ends a close waiter.
const COMPLETE: &str = "complete";
const CLOSED: &str = "closed";
/// Authenticated rotation status route.
pub const ROTATION_STATUS: &str = "/_gesta/vault/rotate/status";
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
    color: bool,
}

/// Whether `command` reaches a model's admin routes.
pub fn handles(command: &str) -> bool {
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
    let mut color = "auto".to_owned();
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
            "--color" => color = value("--color")?,
            other if other.starts_with("--color=") => {
                color = other.trim_start_matches("--color=").to_owned();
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
                        return Err("expected a stream: AGGREGATE/ID".into());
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
    let color = match color.as_str() {
        "always" => true,
        "never" => false,
        "auto" => {
            let forced = |name| std::env::var(name).is_ok_and(|v| !v.is_empty() && v != "0");
            !std::env::var("NO_COLOR").is_ok_and(|v| !v.is_empty())
                && (forced("CLICOLOR_FORCE")
                    || forced("FORCE_COLOR")
                    || (std::io::stderr().is_terminal()
                        && std::env::var("TERM").as_deref() != Ok("dumb")))
        }
        _ => return Err("--color takes auto, always or never".into()),
    };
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

/// Object enumeration required before an application command can run.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Enumeration {
    Directory,
    Vault,
}

/// Target options from the command line. An explicit URL bypasses discovery,
/// but does not bypass lookup of the stage's bearer credential.
pub struct Selection {
    pub stage: Option<String>,
    pub store: Option<String>,
    pub worker: Option<String>,
    pub url: Option<String>,
    pub enumeration: Option<Enumeration>,
}

/// One page of stored objects, excluding and counting objects with no data.
pub struct Page {
    pub ids: Vec<String>,
    pub empty: u64,
}

/// Targets must yield an error rather than end the stream on an incomplete listing.
pub type Pages = LocalBoxStream<'static, Result<Page, String>>;

/// A target's listing, bound to the application it resolved. Vault identities are
/// the logical values the admin route must report, not physical resource names.
pub enum Listing {
    Directory(Pages),
    Vault { model: String, namespace: String, pages: Pages },
}

/// An application endpoint with optional bearer authentication and inventory support.
pub struct Endpoint {
    pub url: String,
    pub key: Option<String>,
    pub listing: Option<Listing>,
}

/// Run a command against an explicit `--url`. Omit the program name from `args`.
pub async fn run(args: &[String], key: Option<String>) -> ExitCode {
    run_with(args, |selection| async move {
        if selection.enumeration.is_some() {
            return Err("object enumeration requires a deployment target".into());
        }
        let url = selection.url.ok_or("pass --url to reach the application")?;
        Ok(Endpoint { url, key, listing: None })
    })
    .await
}

/// Parse a command, resolve its endpoint once, then execute it. Usage errors exit 2,
/// failed commands exit 1, successful commands exit 0.
pub async fn run_with<F, Fut>(args: &[String], resolve: F) -> ExitCode
where
    F: FnOnce(Selection) -> Fut,
    Fut: Future<Output = Result<Endpoint, String>>,
{
    let Args { command, stage, store, worker, url, wait, color } = match parse(args) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("{e}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let enumeration = match &command {
        Command::Seed => Some(Enumeration::Directory),
        Command::Inventory { .. } => Some(Enumeration::Vault),
        _ => None,
    };
    let selection = Selection { stage, store, worker, url, enumeration };
    let result = match resolve(selection).await {
        Ok(endpoint) => execute(command, wait, endpoint).await,
        Err(e) => Err(e),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let prefix = if color { "\x1b[31merror:\x1b[0m" } else { "error:" };
            eprintln!("{prefix} {error}");
            ExitCode::FAILURE
        }
    }
}

async fn execute(command: Command, wait: bool, endpoint: Endpoint) -> Result<(), String> {
    let admin = Admin::new(endpoint.url, endpoint.key)?;
    match (&command, endpoint.listing) {
        (Command::Seed, Some(Listing::Directory(pages))) => {
            let touched = seed(pages, |ids| admin.touch(ids)).await?;
            println!(
                "Touched {} objects. {} ids had no object behind them, and {} listed \
                 objects had stored nothing.",
                touched.touched, touched.missing, touched.empty
            );
            Ok(())
        }
        (Command::Seed, _) => Err("target does not support directory enumeration".into()),
        (
            Command::Inventory { authoritative },
            Some(Listing::Vault { model, namespace, pages }),
        ) => inventory(pages, &admin, &model, &namespace, authoritative.as_deref()).await,
        (Command::Inventory { .. }, _) => Err("target does not support vault inventory".into()),
        (Command::Rotate { run, epoch, target }, _) => {
            let body = json!({ "run": run, "epoch": epoch, "target": target });
            let status =
                admin.call(reqwest::Method::POST, "/_gesta/vault/rotate/start", Some(body)).await?;
            follow_rotation(&admin, status, wait).await
        }
        (Command::RotationStatus, _) => {
            let status = admin.call(reqwest::Method::GET, ROTATION_STATUS, None).await?;
            follow_rotation(&admin, status, wait).await
        }
        (Command::Start(target), _) => {
            let path = backfill(target);
            let status = admin.call(reqwest::Method::POST, &path, None).await?;
            follow(&admin, target, &path, status, wait, COMPLETE).await.map(drop)
        }
        (Command::Status(target), _) => {
            let path = backfill(target);
            let status = admin.call(reqwest::Method::GET, &path, None).await?;
            follow(&admin, target, &path, status, wait, COMPLETE).await.map(drop)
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
            let status = follow(&admin, &label, &path, status, wait, until).await?;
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

/// Whether a value can identify a rotation target.
pub fn root_id(id: &str) -> bool {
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
    pages: Pages,
    admin: &Admin,
    model: &str,
    binding: &str,
    authoritative: Option<&str>,
) -> Result<(), String> {
    let status = admin.call(reqwest::Method::GET, ROTATION_STATUS, None).await?;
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
    let count = import(pages, model, binding, manifest, |body| {
        admin.call(reqwest::Method::POST, "/_gesta/vault/bootstrap", Some(body))
    })
    .await?;
    println!("Registered {count} listed holders. Run vault rotate status to check coverage.");
    Ok(())
}

async fn import<F, Fut>(
    mut pages: Pages,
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
    let mut count = 0;
    while let Some(page) = pages.next().await {
        for batch in page?.ids.chunks(TOUCH_BATCH) {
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
    let (mut resumed, mut passed, mut failed) = (0u64, 0u64, 0u64);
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
                    eprintln!("{e}");
                    failed += 1;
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
    match failed {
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
        if state == "failed" {
            return Err(format!("{label}: run failed"));
        }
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

/// A run's state as the wire has it (snake case).
fn state_of(status: &Json) -> Option<&str> {
    status.get("state").and_then(Json::as_str)
}

/// What touching ids found, summed over the batches, and how many listed objects were left out
/// because they had stored nothing.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Touched {
    pub touched: u64,
    pub missing: u64,
    pub empty: u64,
}

/// Finish each page before fetching the next. Bound the number of requests in flight.
async fn seed<F, Fut>(mut pages: Pages, touch: F) -> Result<Touched, String>
where
    F: Fn(Vec<String>) -> Fut,
    Fut: Future<Output = Result<Touched, String>>,
{
    let mut sum = Touched::default();
    while let Some(page) = pages.next().await {
        let Page { ids, empty } = page?;
        sum.empty += empty;
        let mut ids = ids.into_iter();
        let batches = std::iter::from_fn(|| {
            (ids.len() != 0).then(|| ids.by_ref().take(TOUCH_BATCH).collect())
        });
        let mut answers = stream::iter(batches.map(&touch)).buffer_unordered(TOUCH_CONCURRENCY);
        while let Some(answer) = answers.next().await {
            let answer = answer?;
            sum.touched += answer.touched;
            sum.missing += answer.missing;
        }
    }
    Ok(sum)
}

/// Fetch directly from the running application on every retirement attempt, including resumes.
pub async fn rotation_status(url: &str, key: String) -> Result<Json, String> {
    if key.trim().is_empty() {
        return Err("retirement requires an admin key".into());
    }
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).map_err(|_| "cannot request fresh vault status")?;
    let path = format!("{ROTATION_STATUS}?nonce={:032x}", u128::from_be_bytes(nonce));
    Admin::new(url.to_owned(), Some(key))?.call(reqwest::Method::GET, &path, None).await
}

/// Application admin routes, with the admin key as a bearer token.
struct Admin {
    http: reqwest::Client,
    url: String,
    key: Option<String>,
}

impl Admin {
    fn new(url: String, key: Option<String>) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .user_agent(concat!("gesta-deploy/", env!("CARGO_PKG_VERSION")))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| "cannot initialize admin HTTP client")?;
        let mut url = url;
        url.truncate(url.trim_end_matches('/').len());
        Ok(Self { http, url, key })
    }

    async fn touch(&self, ids: Vec<String>) -> Result<Touched, String> {
        let sent = ids.len() as u64;
        let answer =
            self.call(reqwest::Method::POST, "/_gesta/touch", Some(json!({ "ids": ids }))).await?;
        let invalid = "invalid touch acknowledgement";
        let count = |name: &str| answer.get(name).and_then(Json::as_u64).ok_or(invalid);
        let touched = count("touched")?;
        let missing = count("missing")?;
        if touched.checked_add(missing) != Some(sent) {
            return Err(invalid.into());
        }
        Ok(Touched { touched, missing, empty: 0 })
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
                    // Neither an error body nor a request URL is safe to echo. They may
                    // include a bearer credential, a service host or a holder identifier.
                    if status.is_success() {
                        let bytes =
                            response.bytes().await.map_err(|_| "cannot read admin response")?;
                        return serde_json::from_slice(&bytes)
                            .map_err(|_| format!("admin answered {status} with no JSON"));
                    }
                    let failure = format!("admin answered {status}");
                    if !status.is_server_error() {
                        return Err(match status.as_u16() {
                            401 | 403 => format!("{failure} (is the admin key set?)"),
                            404 => format!("{failure} (are the admin routes on: GESTA_ADMIN?)"),
                            _ => failure,
                        });
                    }
                    failure
                }
                Err(e) if e.is_builder() => {
                    return Err("invalid admin endpoint or credential".into());
                }
                Err(e) if e.is_timeout() => "admin request timed out".to_owned(),
                Err(_) => "could not reach the admin endpoint".to_owned(),
            };
            if attempt >= ATTEMPTS {
                return Err(failure);
            }
            tokio::time::sleep(delay).await;
            delay = delay.saturating_mul(2);
            attempt += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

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
        let invoke = |verb: &str| {
            let words = format!("rewrite {verb} SealNotes --run r1 --stage dev --url {url} --wait");
            let args = parse(&args(&words)).unwrap();
            execute(
                args.command,
                args.wait,
                Endpoint { url: args.url.unwrap(), key: None, listing: None },
            )
        };
        let error = invoke("close").await.unwrap_err();
        assert!(error.contains("409"), "{error}");
        for verb in ["close", "close", "status"] {
            let error = invoke(verb).await.unwrap_err();
            assert_eq!(error, "rewrite run SealNotes.r1 is closed: 2 instances failed");
        }
        let close = "POST /_gesta/rewrite/SealNotes/close?run=r1 HTTP/1.1";
        let read = "GET /_gesta/rewrite/SealNotes?run=r1 HTTP/1.1";
        assert_eq!(server.join().unwrap(), [close, close, read, close, read]);
    }

    #[tokio::test]
    async fn explicit_endpoint_sends_the_key_but_never_follows_a_redirect_or_echoes_errors() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut socket, address) = listener.accept().unwrap();
            let mut lines = BufReader::new(&socket).lines().map(Result::unwrap);
            assert_eq!(lines.next().unwrap(), "GET /_gesta/projection/Books HTTP/1.1");
            let headers: Vec<_> = lines.take_while(|line| !line.is_empty()).collect();
            assert!(
                headers.iter().any(|h| h.eq_ignore_ascii_case("authorization: Bearer sensitive"))
            );
            let body = format!(r#"{{"error":"sensitive {address} holder-id"}}"#);
            write!(socket, "HTTP/1.1 302 Found\r\nLocation: /redirected\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        });
        let endpoint = Endpoint { url, key: Some("sensitive".into()), listing: None };
        let error =
            execute(Command::ProjectionStatus("Books".into()), false, endpoint).await.unwrap_err();
        server.join().unwrap();
        assert!(error.contains("302"));
        for leaked in ["sensitive", "127.0.0.1", "holder-id"] {
            assert!(!error.contains(leaked));
        }
    }

    #[tokio::test]
    async fn unsupported_inventory_does_not_submit_an_admin_request() {
        let endpoint =
            Endpoint { url: "not an endpoint".into(), key: Some("private".into()), listing: None };
        let error =
            execute(Command::Inventory { authoritative: None }, false, endpoint).await.unwrap_err();
        assert_eq!(error, "target does not support vault inventory");
    }

    fn listed() -> Pages {
        stream::iter([(0, 150, 1), (150, 250, 0)].map(|(from, to, empty)| {
            let ids = (from..to).map(|id| format!("{id:064x}")).collect();
            Ok(Page { ids, empty })
        }))
        .boxed_local()
    }

    #[tokio::test]
    async fn seed_touches_every_stored_object_in_batches() {
        let batches = RefCell::new(Vec::new());
        let touched = seed(listed(), |ids| {
            let touched = ids.len() as u64 - 1;
            batches.borrow_mut().push(ids);
            async move { Ok(Touched { touched, missing: 1, empty: 0 }) }
        })
        .await
        .unwrap();
        let batches = batches.into_inner();
        // 150 ids on the first page (the empty object left out), 100 on the second.
        let sizes: Vec<usize> = batches.iter().map(Vec::len).collect();
        assert_eq!(sizes, [100, 50, 100]);
        let all: std::collections::BTreeSet<String> = batches.into_iter().flatten().collect();
        assert_eq!(all.len(), 250, "every stored object once");
        assert_eq!(touched, Touched { touched: 247, missing: 3, empty: 1 });
    }

    #[tokio::test]
    async fn only_a_fully_acknowledged_manifest_covers_a_holder_hidden_from_the_listing() {
        let hidden = format!("{:064x}", 900);
        for (supply, accept) in [(false, false), (true, false), (true, true)] {
            let manifest = supply.then(|| Inventory {
                model: "Bank".into(),
                namespace: "bank".into(),
                ids: vec![hidden.clone()],
            });
            let mut imported = false;
            let mut certified = false;
            let result = import(listed(), "Bank", "bank", manifest, |body| {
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
            })
            .await;
            assert_eq!(result.is_ok(), !supply || accept);
            assert_eq!(certified, supply && accept);
        }
    }
}
