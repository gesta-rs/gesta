//! The account's state Worker (`gesta-state-worker`): [`Opener`] finds it for
//! `GESTA_STATE=cloudflare[:NAME]`, and `state init|list|destroy` deploy, read and
//! delete it.
//!
//! The Worker is `gesta-state` or `gesta-state-NAME` on the account `CLOUDFLARE_ACCOUNT_ID`
//! names, reached at its workers.dev URL. That URL names the account's subdomain, so nothing
//! here prints it.

#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use gesta_iac::secrets::{Secrets, append_to_dotenv};
use gesta_iac::style::Styles;
use gesta_iac::{
    BoxFuture, DynStore, Engine, Error, MemoryStore, Secret, StageAddress, StoreBackend,
    StoreChoice, StoreOpener,
};
use gesta_iac_cloudflare::{
    Api, Bundle, Http, OwnedWorker, WorkerScript, WorkerScripts, providers,
};
use gesta_state::stage::Config;
use gesta_state::wire::Summary;
use gesta_state_client::registry::{Error as RegistryError, RegistryClient};
use gesta_state_client::{
    DurableStateStore, HttpTransport, STATE_TOKEN, StateTransport, UrlStore, list, open_url, probe,
    stage_summaries,
};

mod build;
pub use build::{StateWorkerBuild, build_state_worker};

const STACK: &str = "gesta";
const STAGE: &str = "state";
const RESOURCE: &str = "worker";
const SCHEME: &str = "cloudflare";
const MAX_NAME: usize = 48;
/// The state Worker's script name, before `-NAME`.
pub const STATE_SCRIPT: &str = "gesta-state";
/// How many days of history a state Worker keeps unless `--history-days` says otherwise.
pub const DEFAULT_HISTORY_DAYS: u32 = 30;
/// The classes the state Worker exports, and their bindings.
const CLASSES: [(&str, &str); 2] = [("STATE_STAGE", "StateStage"), ("STATE_INDEX", "StateIndex")];
const HISTORY_DAYS_VAR: &str = "GESTA_STATE_HISTORY_DAYS";
/// The state Worker's compatibility date.
const COMPATIBILITY_DATE: &str = "2026-11-01";
/// How long `state init` waits for a new Worker's workers.dev route to answer.
const ANSWER_WITHIN: Duration = Duration::from_secs(90);

/// The script name of the store `cloudflare[:NAME]`.
pub fn state_script_name(name: Option<&str>) -> String {
    match name {
        Some(name) => format!("{STATE_SCRIPT}-{name}"),
        None => STATE_SCRIPT.to_owned(),
    }
}

/// The URL of the store `cloudflare[:NAME]`: its script on the account's workers.dev subdomain.
/// Never print it.
pub async fn state_url(api: &Api, name: Option<&str>) -> Result<String, String> {
    let subdomain = api.workers_subdomain().await.map_err(|e| e.to_string())?;
    Ok(format!("https://{}.{subdomain}.workers.dev", state_script_name(name)))
}

/// Register with a runner to open `cloudflare[:NAME]` and run `state init`, `list` and
/// `destroy`. By default, the selected stage's secret sources supply account credentials.
#[derive(Default)]
#[non_exhaustive]
pub struct Opener {
    api: Option<Api>,
}

impl Opener {
    /// Use a configured account instead of looking up credentials in the stage's sources.
    pub fn new(api: Api) -> Self {
        Self { api: Some(api) }
    }

    /// Open only protocol 2. The account identifies a candidate Worker, not a store id.
    pub async fn open_registry(
        &self,
        choice: &StoreChoice,
        secrets: &Secrets,
        expected: Option<gesta_iac::identity::StoreId>,
    ) -> Result<RegistryClient, RegistryError> {
        self.open_registry_with(choice, secrets, expected, HttpTransport::new).await
    }

    /// Check ownership before constructing a transport or disclosing the stage token.
    pub async fn open_registry_with<T: StateTransport + 'static>(
        &self,
        choice: &StoreChoice,
        secrets: &Secrets,
        expected: Option<gesta_iac::identity::StoreId>,
        connect: impl FnOnce(&str) -> T,
    ) -> Result<RegistryClient, RegistryError> {
        let name = store_name(choice).map_err(|_| RegistryError::Endpoint)?;
        let api = self.account(secrets).map_err(|_| RegistryError::Credentials)?;
        let scripts = WorkerScripts { api };
        let script = state_script_name(name);
        let _worker = scripts
            .owned(&script, STACK, STAGE, RESOURCE)
            .await
            .map_err(|_| RegistryError::Endpoint)?
            .ok_or(RegistryError::Endpoint)?;
        let url = state_url(&scripts.api, name).await.map_err(|_| RegistryError::Endpoint)?;
        UrlStore.open_registry_with(&StoreChoice::Url(url), secrets, expected, connect).await
    }

    fn account(&self, secrets: &Secrets) -> Result<Api, Error> {
        if let Some(api) = &self.api {
            return Ok(api.clone());
        }
        Ok(Api::new(Http::new(
            secrets.get("CLOUDFLARE_API_TOKEN")?,
            secrets.get("CLOUDFLARE_ACCOUNT_ID")?,
        )))
    }
}

fn store_name(choice: &StoreChoice) -> Result<Option<&str>, String> {
    if let StoreChoice::Named { scheme, name, .. } = choice
        && scheme == SCHEME
    {
        validate_name(name.as_deref())?;
        return Ok(name.as_deref());
    }
    Err("choose cloudflare or cloudflare:NAME".into())
}

fn validate_name(name: Option<&str>) -> Result<(), String> {
    if let Some(name) = name
        && (!(1..=MAX_NAME).contains(&name.len())
            || !name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            || name.starts_with('-')
            || name.ends_with('-'))
    {
        return Err(format!(
            "cloudflare:NAME takes a name of up to {MAX_NAME} lowercase letters, digits and '-', neither first nor last"
        ));
    }
    Ok(())
}

/// Check ownership before sending a token to the endpoint. Hold the same Worker identity
/// through inventory and confirmation so that destroy cannot act on a replacement.
async fn access<'a>(
    scripts: &'a WorkerScripts,
    script: &'a str,
    name: Option<&str>,
    choice: &StoreChoice,
    secrets: &Secrets,
) -> Result<(OwnedWorker<'a>, DurableStateStore), Error> {
    let missing = || {
        Error::Choice(format!(
            "the state Worker {script} does not answer: deploy it with state init --state {}",
            choice.describe()
        ))
    };
    let worker = scripts
        .owned(script, STACK, STAGE, RESOURCE)
        .await
        .map_err(|e| Error::Choice(e.to_string()))?
        .ok_or_else(missing)?;
    let url = state_url(&scripts.api, name).await.map_err(Error::Choice)?;
    let store = open_url(&url, secrets, choice).await.map_err(|error| match error {
        Error::Choice(_) => missing(),
        other => other,
    })?;
    Ok((worker, store))
}

impl StoreOpener for Opener {
    fn open<'a>(
        &'a self,
        choice: &'a StoreChoice,
        secrets: &'a Secrets,
    ) -> BoxFuture<'a, Result<Box<dyn DynStore>, Error>> {
        Box::pin(async move {
            let name = store_name(choice).map_err(Error::Choice)?;
            let scripts = WorkerScripts { api: self.account(secrets)? };
            let script = state_script_name(name);
            let (_, store) = access(&scripts, &script, name, choice, secrets).await?;
            Ok(Box::new(store) as Box<dyn DynStore>)
        })
    }
}

impl StoreBackend for Opener {
    fn scheme(&self) -> &'static str {
        SCHEME
    }

    fn validate(&self, choice: &StoreChoice) -> Result<(), String> {
        store_name(choice).map(|_| ())
    }

    fn commands(&self) -> &'static [&'static str] {
        &["init", "list", "destroy"]
    }

    fn command<'a>(
        &'a self,
        choice: &'a StoreChoice,
        secrets: &'a Secrets,
        args: &'a [String],
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let name = store_name(choice)?;
            let args = parse(args).map_err(|e| format!("{e}\n\n{USAGE}"))?;
            let api = self.account(secrets).map_err(|e| e.to_string())?;
            if let Command::Init { write, history_days } = args.command {
                return init(&api, secrets, choice, name, write, history_days, args.yes).await;
            }
            let scripts = WorkerScripts { api };
            let script = state_script_name(name);
            let (worker, store) = access(&scripts, &script, name, choice, secrets)
                .await
                .map_err(|e| e.to_string())?;
            if args.command == Command::Destroy {
                destroy(worker, &store, &script, args.yes).await
            } else {
                list(&store).await
            }
        })
    }
}

/// The state Worker `state init` deploys: `bundle` (from [`build_state_worker`]) named
/// for `cloudflare[:NAME]`, holding `token` as its secret and keeping `history_days` of
/// history, on workers.dev.
pub fn state_worker(
    bundle: Bundle,
    name: Option<&str>,
    token: &Secret,
    history_days: u32,
) -> Result<WorkerScript, String> {
    validate_name(name)?;
    if Config::with_history_days(history_days).is_none() {
        return Err(format!("--history-days is 1 to 3650; got {history_days}"));
    }
    if let Some((_, class)) = CLASSES.iter().find(|(_, c)| !bundle.exports.iter().any(|e| e == c)) {
        return Err(format!("the state Worker's build does not export {class}"));
    }
    let mut modules = bundle.modules.into_iter();
    let main = modules.next().ok_or("the state Worker's build has no main module")?;
    let mut script = WorkerScript::new(main, COMPATIBILITY_DATE)
        .name(state_script_name(name))
        .secret(STATE_TOKEN, token.clone())
        .var(HISTORY_DAYS_VAR, history_days.to_string())
        .workers_dev(true);
    script.modules.extend(modules);
    for (binding, class) in CLASSES {
        script = script.durable_object(binding, class);
    }
    Ok(script)
}

/// Deploy `script` with an engine that keeps no state: the script's name is fixed, so any
/// machine can init or upgrade the Worker, and nothing has to be kept between inits. Its tags
/// mark it as stage `gesta/state`'s, which is how a later init knows it may upload over it;
/// a script under the name without them is refused.
pub async fn deploy_state_worker(api: &Api, script: WorkerScript) -> Result<(), String> {
    let name = script.name.clone().unwrap_or_default();
    let engine = Engine::new(MemoryStore::new(), providers(api));
    let stage = StageAddress::in_default(STACK, STAGE).map_err(|e| e.to_string())?;
    let session = engine.open(&stage).await.map_err(|e| e.to_string())?;
    let mut stack = session.stack().await;
    stack.add(RESOURCE, script);
    let plan = match session.plan(&stack).await {
        Ok(plan) => plan,
        Err(Error::Invalid(errors)) => return Err(not_a_state_worker(&name, errors)),
        Err(e) => return Err(e.to_string()),
    };
    let report = session.apply(&plan).await.map_err(|e| e.to_string())?;
    if !report.succeeded() {
        return Err(report.render(Styles::new(false)));
    }
    session.close().await.map_err(|e| e.to_string())
}

/// The plan's refusal to upload over a script it did not deploy, said for `state init`: it takes
/// nothing over, so the way out is another name.
fn not_a_state_worker(name: &str, errors: Vec<String>) -> String {
    let whose = errors.iter().find_map(|e| {
        let (_, rest) = e.split_once("is not this stage's: ")?;
        Some(rest.split_once("; ").map_or(rest, |(whose, _)| whose))
    });
    match whose {
        Some(whose) => format!(
            "the Worker {name} was not deployed by state init ({whose}); leave it alone and name \
             another store: --state cloudflare:NAME"
        ),
        None => Error::Invalid(errors).to_string(),
    }
}

/// Why `state destroy` must not delete the store, if it must not: a stage still holds rows.
pub fn destroy_refusal(summaries: &[(StageAddress, Summary)]) -> Option<String> {
    let holding: Vec<String> = summaries
        .iter()
        .filter(|(_, summary)| summary.rows > 0)
        .map(|(stage, summary)| format!("{stage} ({})", rows(summary.rows)))
        .collect();
    if holding.is_empty() {
        return None;
    }
    let (n, them) = match holding.len() {
        1 => ("1 stage still holds".to_owned(), "its"),
        n => (format!("{n} stages still hold"), "their"),
    };
    let shown = holding.iter().take(10).cloned().collect::<Vec<_>>().join(", ");
    let more = holding.len().saturating_sub(10);
    let more = if more > 0 { format!(" and {more} more") } else { String::new() };
    Some(format!(
        "{n} state: {shown}{more}. Destroy {them} resources or migrate {} first; state destroy \
         deletes every stage's state and log",
        if holding.len() == 1 { "it" } else { "them" }
    ))
}

fn rows(n: u64) -> String {
    match n {
        1 => "1 row".to_owned(),
        n => format!("{n} rows"),
    }
}

const USAGE: &str = "\
usage: <program> state init [--state STORE] [--write FILE] [--history-days N] [--yes]
       <program> state list [--state STORE]
       <program> state destroy [--state STORE] [--yes]
       (each also takes --stage STAGE, whose secret sources it reads, and --color WHEN)

state init deploys the state Worker for STORE, cloudflare or cloudflare:NAME (--state, else
GESTA_STATE, else the program's default): the script gesta-state[-NAME] on the account
CLOUDFLARE_ACCOUNT_ID names, keeping N days of history (default 30). Cargo resolves
gesta-state-worker at the exact version of gesta-state-cloudflare. For local development, set
GESTA_STATE_WORKER_DIR to the Worker crate directory instead. Both use worker-build.
The Worker's token is GESTA_STATE_TOKEN from the environment or a secret source; --write FILE
makes a new one and appends it to that dotenv file after a successful build, before upload.
Running init again upgrades the Worker in place; every stage's state stays.

state list prints every stage the store has seen: its rows, its live lease, and where it moved.

state destroy deletes the state Worker and every stage's state and log. It is refused while any
stage holds rows: destroy those stages' resources, or migrate them, first. Stop all concurrent
runs before destruction. Listing stages does not lock the store.";

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Init { write: Option<PathBuf>, history_days: u32 },
    List,
    Destroy,
}

#[derive(Debug)]
struct Args {
    command: Command,
    yes: bool,
}

fn parse(args: &[String]) -> Result<Args, String> {
    let mut iter = args.iter();
    let command = iter.next().map(String::as_str);
    let (mut write, mut days, mut yes) = (None, None, false);
    while let Some(arg) = iter.next() {
        let mut value = |name: &str| iter.next().ok_or_else(|| format!("{name} needs a value"));
        match arg.as_str() {
            "--write" => write = Some(PathBuf::from(value("--write")?)),
            "--history-days" => {
                let text = value("--history-days")?;
                days = Some(text.parse::<u32>().map_err(|_| "--history-days is a number")?);
            }
            "--yes" | "-y" => yes = true,
            _ => return Err("unexpected state command argument".into()),
        }
    }
    let command = match command {
        Some("init") => Command::Init {
            write: write.take(),
            history_days: days.unwrap_or(DEFAULT_HISTORY_DAYS),
        },
        Some("list") => Command::List,
        Some("destroy") => Command::Destroy,
        _ => return Err("unknown state command".into()),
    };
    if !matches!(command, Command::Init { .. }) && (days.is_some() || write.is_some()) {
        return Err("--write and --history-days are options of state init".into());
    }
    Ok(Args { command, yes })
}

fn init_token(secrets: &Secrets, write: Option<&Path>) -> Result<String, String> {
    let held = secrets.get(STATE_TOKEN).map_err(|e| e.to_string())?;
    match (held, write) {
        (Some(_), Some(path)) => Err(format!(
            "the secret sources already hold {STATE_TOKEN}; --write {} would make another",
            path.display()
        )),
        (Some(token), None) => Ok(token),
        (None, Some(_)) => new_token(),
        (None, None) => Err(format!(
            "no {STATE_TOKEN}: set one in the environment or a secret source, or pass --write \
             FILE to make one and keep it there"
        )),
    }
}

async fn init(
    api: &Api,
    secrets: &Secrets,
    choice: &StoreChoice,
    name: Option<&str>,
    write: Option<PathBuf>,
    history_days: u32,
    yes: bool,
) -> Result<(), String> {
    let script = state_script_name(name);
    let token = init_token(secrets, write.as_deref())?;
    let question = format!(
        "Deploy the state Worker {script} to the account, keeping {history_days} days of history?"
    );
    if !yes && !confirm(&question) {
        return Err("Cancelled; nothing changed.".into());
    }
    let build = build_state_worker()?;
    install(api, build.bundle, name, &token, write.as_deref(), history_days).await?;
    let store = DurableStateStore::http(&state_url(api, name).await?, token);
    wait_until_ready(&store, choice).await?;
    println!(
        "Deployed {script}: it answers, and takes the token. Runs choose it with \
         GESTA_STATE={}.",
        choice.describe()
    );
    Ok(())
}

async fn wait_until_ready(store: &DurableStateStore, choice: &StoreChoice) -> Result<(), String> {
    let mut last = None;
    let ready = async {
        loop {
            // The public route can answer before the authenticated inventory reaches the Worker.
            last = match probe(store, choice).await {
                Ok(()) => {
                    if store.inventory_ready().await.map_err(|e| e.to_string())? {
                        return Ok(());
                    }
                    Some("GET /v1/stages returned HTTP 404".to_owned())
                }
                Err(error) => Some(error.to_string()),
            };
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    };
    tokio::time::timeout(ANSWER_WITHIN, ready).await.unwrap_or_else(|_| {
        Err(format!(
            "state Worker not ready after {} seconds: {}",
            ANSWER_WITHIN.as_secs(),
            last.as_deref().unwrap_or("no answer")
        ))
    })
}

async fn install(
    api: &Api,
    bundle: Bundle,
    name: Option<&str>,
    token: &str,
    write: Option<&Path>,
    history_days: u32,
) -> Result<(), String> {
    let worker = state_worker(bundle, name, &Secret::new(STATE_TOKEN, token), history_days)?;
    // Persist before the first upload: losing its response must never lose the token.
    if let Some(path) = write {
        append_to_dotenv(path, STATE_TOKEN, token)?;
        println!("Wrote a new {STATE_TOKEN} to {}. Keep a copy.", path.display());
    }
    deploy_state_worker(api, worker).await
}

async fn destroy(
    worker: OwnedWorker<'_>,
    store: &DurableStateStore,
    script: &str,
    yes: bool,
) -> Result<(), String> {
    eprintln!("Stop all concurrent runs before deletion. This inventory does not lock the store.");
    let summaries = stage_summaries(store).await.map_err(|e| e.to_string())?;
    if let Some(refusal) = destroy_refusal(&summaries) {
        return Err(refusal);
    }
    eprintln!("Deleting {script} permanently removes the history of {} stage(s).", summaries.len());
    if !yes && !confirm(&format!("Delete the state Worker {script} and its history?")) {
        return Err("Cancelled; nothing changed.".into());
    }
    worker.delete().await.map_err(|e| e.to_string())?;
    println!("Deleted {script}.");
    Ok(())
}

/// 32 random bytes, hex.
fn new_token() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| format!("cannot make a token: {e}"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

fn confirm(question: &str) -> bool {
    use std::io::Write as _;
    print!("{question} [y/N] ");
    let _ = std::io::stdout().flush();
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer).is_ok()
        && matches!(answer.trim(), "y" | "Y" | "yes" | "Yes")
}

#[cfg(test)]
#[path = "../../gesta-iac-cloudflare/tests/support/mod.rs"]
mod support;

#[cfg(test)]
mod lifecycle_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn words(text: &str) -> Vec<String> {
        text.split_whitespace().map(str::to_owned).collect()
    }

    #[test]
    fn the_commands_parse() {
        let init = parse(&words("init --history-days 90 --write .env -y")).unwrap();
        assert_eq!(
            init.command,
            Command::Init { write: Some(PathBuf::from(".env")), history_days: 90 }
        );
        assert!(init.yes);
        assert_eq!(parse(&words("list")).unwrap().command, Command::List);
        assert_eq!(
            parse(&words("destroy --write x")).unwrap_err(),
            "--write and --history-days are options of state init"
        );
        assert_eq!(
            parse(&words("init --history-days x")).unwrap_err(),
            "--history-days is a number"
        );
    }
}
