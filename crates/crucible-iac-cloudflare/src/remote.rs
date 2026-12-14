//! The account's state Worker (`crucible-state-worker`): [`Opener`] finds it for
//! `CRUCIBLE_STATE=cloudflare[:NAME]` or a URL, and `state init|list|destroy` deploy, read and
//! delete it.
//!
//! The Worker is `crucible-state` or `crucible-state-NAME` on the account `CLOUDFLARE_ACCOUNT_ID`
//! names, reached at its workers.dev URL. That URL names the account's subdomain, so nothing
//! here prints it.

use std::path::PathBuf;
use std::time::Duration;

use crucible_iac::secrets::{Env, Secrets, SourcesFn, append_to_dotenv};
use crucible_iac::style::{ColorChoice, Role, Styles};
use crucible_iac::{
    BoxFuture, DynStore, Engine, Error, MemoryStore, STATE_DIR, Secret, SelectedStore, StageId,
    StoreChoice, StoreError, StoreOpener,
};
use crucible_state::PROTOCOL;
use crucible_state::stage::Config;
use crucible_state::wire::Summary;

use crate::{Api, BuildOptions, Bundle, DurableStateStore, Module, WorkerScript, providers};

/// The secret every store request carries, and the state Worker compares in constant time.
pub const STATE_TOKEN: &str = "CRUCIBLE_STATE_TOKEN";
/// The state Worker's script name, before `-NAME`.
pub const STATE_SCRIPT: &str = "crucible-state";
/// How many days of history a state Worker keeps unless `--history-days` says otherwise.
pub const DEFAULT_HISTORY_DAYS: u32 = 30;
/// The classes the state Worker exports, and their bindings.
const CLASSES: [(&str, &str); 2] = [("STATE_STAGE", "StateStage"), ("STATE_INDEX", "StateIndex")];
const HISTORY_DAYS_VAR: &str = "CRUCIBLE_STATE_HISTORY_DAYS";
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

/// Opens `cloudflare[:NAME]` (the account's state Worker) and state Worker URLs, with
/// [`STATE_TOKEN`] from the secret sources. Opening checks that a state Worker answers and
/// speaks this crate's protocol.
pub struct Opener {
    api: Api,
}

impl Opener {
    pub fn new(api: Api) -> Self {
        Self { api }
    }
}

impl StoreOpener for Opener {
    fn open<'a>(
        &'a self,
        choice: &'a StoreChoice,
        secrets: &'a Secrets,
    ) -> BoxFuture<'a, Result<Box<dyn DynStore>, Error>> {
        Box::pin(async move {
            let url = match choice {
                StoreChoice::Url(url) => url.clone(),
                StoreChoice::Cloudflare(name) => {
                    let script = state_script_name(name.as_deref());
                    state_url(&self.api, name.as_deref())
                        .await
                        .map_err(|e| Error::Choice(format!("cannot find {script}: {e}")))?
                }
                StoreChoice::Local => {
                    return Err(Error::Choice("local state needs no opener".into()));
                }
            };
            let token = secrets.secret(STATE_TOKEN)?.reveal()?;
            let store = DurableStateStore::http(&url, token);
            probe(&store, choice).await?;
            Ok(Box::new(store) as Box<dyn DynStore>)
        })
    }
}

/// Check that a state Worker answers `store` and speaks this crate's protocol; when none
/// answers, say how to deploy one.
pub async fn probe(store: &DurableStateStore, choice: &StoreChoice) -> Result<(), Error> {
    match store.version().await? {
        Some(PROTOCOL) => Ok(()),
        Some(theirs) => Err(StoreError::Protocol { ours: PROTOCOL, theirs: Some(theirs) }.into()),
        None => Err(Error::Choice(match choice {
            StoreChoice::Cloudflare(name) => format!(
                "the state Worker {} does not answer: deploy it with state init --state {}",
                state_script_name(name.as_deref()),
                choice.describe()
            ),
            _ => "no state Worker answers at the URL CRUCIBLE_STATE names".to_owned(),
        })),
    }
}

/// The state Worker `state init` deploys: `bundle` (a build of `crucible-state-worker`) named
/// for `cloudflare[:NAME]`, holding `token` as its secret and keeping `history_days` of
/// history, on workers.dev.
pub fn state_worker(
    bundle: Bundle,
    name: Option<&str>,
    token: &Secret,
    history_days: u32,
) -> Result<WorkerScript, String> {
    if Config::with_history_days(history_days).is_none() {
        return Err(format!("--history-days is 1 to 3650; got {history_days}"));
    }
    if let Some((_, class)) = CLASSES.iter().find(|(_, c)| !bundle.exports.iter().any(|e| e == c)) {
        return Err(format!("the state Worker's build does not export {class}"));
    }
    let mut modules = bundle.modules.into_iter();
    let main = modules.next().unwrap_or_else(|| Module::text("index.js", ""));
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
/// mark it as stage `crucible/state`'s, which is how a later init knows it may upload over it;
/// a script under the name without them is refused.
pub async fn deploy_state_worker(api: &Api, script: WorkerScript) -> Result<(), String> {
    let name = script.name.clone().unwrap_or_default();
    let engine = Engine::new(MemoryStore::new(), providers(api));
    let stage = StageId::new("crucible", "state").map_err(|e| e.to_string())?;
    let session = engine.open(&stage).await.map_err(|e| e.to_string())?;
    let mut stack = session.stack().await;
    stack.add("worker", script);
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

/// Every stage the store has seen, in name order, with what each holds.
pub async fn stage_summaries(
    store: &DurableStateStore,
) -> Result<Vec<(StageId, Summary)>, StoreError> {
    let mut summaries = Vec::new();
    let mut after = None;
    loop {
        let (stages, next) = store.stages(after.as_deref(), 1_000).await?;
        for stage in stages {
            let summary = store.summary(&stage).await?;
            summaries.push((stage, summary));
        }
        match next {
            Some(next) => after = Some(next),
            None => return Ok(summaries),
        }
    }
}

/// Why `state destroy` must not delete the store, if it must not: a stage still holds rows.
pub fn destroy_refusal(summaries: &[(StageId, Summary)]) -> Option<String> {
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

// ---- choosing a store outside crucible_iac's command line --------------------------------

/// The store a command of this crate reads (`dev`, `directory seed`, `backfill`): `flag`
/// (`--state`), else `CRUCIBLE_STATE` from the secret sources, else `default`.
pub(crate) async fn selected_store(
    flag: Option<&str>,
    secrets: &Secrets,
    default: &StoreChoice,
) -> Result<SelectedStore, String> {
    let selected =
        SelectedStore::new(STATE_DIR).default(default.clone()).opener(Opener::new(Api::from_env()));
    let choice = selected.resolve(flag, |key| secrets.get(key)).map_err(|e| e.to_string())?;
    selected.select(choice, secrets).await.map_err(|e| e.to_string())?;
    Ok(selected)
}

// ---- state init | list | destroy ----------------------------------------------------------

const USAGE: &str = "\
usage: <program> state init [--state STORE] [--write FILE] [--history-days N] [--yes]
       <program> state list [--state STORE]
       <program> state destroy [--state STORE] [--yes]
       (each also takes --stage STAGE, whose secret sources it reads, and --color WHEN)

state init deploys the state Worker for STORE, cloudflare or cloudflare:NAME (--state, else
CRUCIBLE_STATE, else the program's default): the script crucible-state[-NAME] on the account
CLOUDFLARE_ACCOUNT_ID names, keeping N days of history (default 30). It builds
crucible-state-worker with worker-build. The Worker's token is CRUCIBLE_STATE_TOKEN from the
environment or a secret source; --write FILE makes a new one and appends it to that dotenv file.
Running init again upgrades the Worker in place; every stage's state stays.

state list prints every stage the store has seen: its rows, its live lease, and where it moved.

state destroy deletes the state Worker and every stage's state and log. It is refused while any
stage holds rows: destroy those stages' resources, or migrate them, first.";

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Init { write: Option<PathBuf>, history_days: u32 },
    List,
    Destroy,
}

#[derive(Debug)]
struct Args {
    command: Command,
    stage: Option<String>,
    store: Option<String>,
    yes: bool,
    color: ColorChoice,
}

/// Whether the arguments are one of this module's commands: `state init|list|destroy`.
pub(crate) fn handles(args: &[String]) -> bool {
    args.first().map(String::as_str) == Some("state")
        && matches!(args.get(1).map(String::as_str), Some("init" | "list" | "destroy"))
}

fn parse(args: &[String]) -> Result<Args, String> {
    let mut words = Vec::new();
    let (mut stage, mut store, mut write, mut days, mut yes) = (None, None, None, None, false);
    let mut color = ColorChoice::Auto;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let mut value = |name: &str| iter.next().cloned().ok_or(format!("{name} needs a value"));
        match arg.as_str() {
            "--stage" => stage = Some(value("--stage")?),
            "--state" => store = Some(value("--state")?),
            other if other.starts_with("--state=") => {
                store = other.strip_prefix("--state=").map(str::to_owned);
            }
            "--write" => write = Some(PathBuf::from(value("--write")?)),
            "--history-days" => {
                let text = value("--history-days")?;
                days = Some(text.parse::<u32>().map_err(|_| "--history-days is a number")?);
            }
            "--yes" | "-y" => yes = true,
            "--color" => color = value("--color")?.parse()?,
            other if other.starts_with("--color=") => {
                color = other.trim_start_matches("--color=").parse()?;
            }
            other if other.starts_with('-') => return Err(format!("unknown option {other}")),
            word => words.push(word.to_owned()),
        }
    }
    let command = match words.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["state", "init"] => Command::Init {
            write: write.take(),
            history_days: days.unwrap_or(DEFAULT_HISTORY_DAYS),
        },
        ["state", "list"] => Command::List,
        ["state", "destroy"] => Command::Destroy,
        _ => return Err(format!("unknown command: {}", words.join(" "))),
    };
    if !matches!(command, Command::Init { .. }) && (days.is_some() || write.is_some()) {
        return Err("--write and --history-days are options of state init".into());
    }
    Ok(Args { command, stage, store, yes, color })
}

/// Run `state init|list|destroy` with `args` (the process's arguments after the program).
pub(crate) async fn run(
    stack_name: &str,
    args: &[String],
    env: Option<Env>,
    sources: Option<&SourcesFn>,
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
    let terminal = std::io::IsTerminal::is_terminal(&std::io::stderr());
    let stderr = Styles::new(args.color.enabled(&lookup, terminal));
    match command(stack_name, args, env, sources, default).await {
        Ok(code) => code,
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
    default: &StoreChoice,
) -> Result<std::process::ExitCode, String> {
    // The store serves every stage; the secret sources are a stage's, as for any command.
    let stage = args
        .stage
        .clone()
        .or_else(|| std::env::var("CRUCIBLE_STAGE").ok())
        .or_else(|| std::env::var("USER").ok())
        .ok_or("no stage: pass --stage, or set CRUCIBLE_STAGE")?;
    let stage = StageId::new(stack_name, stage).map_err(|e| e.to_string())?;
    let secrets = Secrets::for_stage(&stage, env, sources).await.map_err(|e| e.to_string())?;
    let choice = SelectedStore::new(STATE_DIR)
        .default(default.clone())
        .resolve(args.store.as_deref(), |key| secrets.get(key))
        .map_err(|e| e.to_string())?;
    let api = Api::from_env();
    match args.command {
        Command::Init { write, history_days } => {
            let StoreChoice::Cloudflare(name) = &choice else {
                return Err(format!(
                    "state init deploys a state Worker to the Cloudflare account: choose \
                     cloudflare or cloudflare:NAME, not {}",
                    choice.describe()
                ));
            };
            init(&api, &secrets, name.as_deref(), write, history_days, args.yes).await
        }
        Command::List => {
            let store = open(&api, &secrets, &choice).await?;
            list(&store).await
        }
        Command::Destroy => {
            let StoreChoice::Cloudflare(name) = &choice else {
                return Err(format!(
                    "state destroy deletes a state Worker crucible deployed: choose cloudflare or \
                     cloudflare:NAME, not {}",
                    choice.describe()
                ));
            };
            let store = open(&api, &secrets, &choice).await?;
            destroy(&api, &store, name.as_deref(), args.yes).await
        }
    }
}

/// The durable store `choice` names, probed.
async fn open(
    api: &Api,
    secrets: &Secrets,
    choice: &StoreChoice,
) -> Result<DurableStateStore, String> {
    let url = match choice {
        StoreChoice::Url(url) => url.clone(),
        StoreChoice::Cloudflare(name) => state_url(api, name.as_deref()).await?,
        StoreChoice::Local => {
            return Err("local state has no store to list: choose cloudflare[:NAME]".into());
        }
    };
    let token = secrets.get(STATE_TOKEN).map_err(|e| e.to_string())?;
    let token = token.ok_or_else(|| format!("no secret source holds {STATE_TOKEN}"))?;
    let store = DurableStateStore::http(&url, token);
    probe(&store, choice).await.map_err(|e| e.to_string())?;
    Ok(store)
}

async fn init(
    api: &Api,
    secrets: &Secrets,
    name: Option<&str>,
    write: Option<PathBuf>,
    history_days: u32,
    yes: bool,
) -> Result<std::process::ExitCode, String> {
    let script = state_script_name(name);
    let held = secrets.get(STATE_TOKEN).map_err(|e| e.to_string())?;
    let token = match (held, &write) {
        (Some(_), Some(path)) => {
            return Err(format!(
                "the secret sources already hold {STATE_TOKEN}; --write {} would make another",
                path.display()
            ));
        }
        (Some(token), None) => token,
        (None, Some(_)) => new_token()?,
        (None, None) => {
            return Err(format!(
                "no {STATE_TOKEN}: set one in the environment or a secret source, or pass --write \
                 FILE to make one and keep it there"
            ));
        }
    };
    let question = format!(
        "Deploy the state Worker {script} to the account, keeping {history_days} days of history?"
    );
    if !yes && !confirm(&question) {
        println!("Cancelled; nothing changed.");
        return Ok(std::process::ExitCode::FAILURE);
    }
    let crate_dir = state_worker_dir();
    let options = BuildOptions { panic_unwind: false, ..BuildOptions::default() };
    let bundle = Bundle::build(&crate_dir, options)?;
    let worker =
        state_worker(bundle, name, &Secret::new(STATE_TOKEN, token.clone()), history_days)?;
    // Written before the deploy: a token the Worker holds is never lost.
    if let Some(path) = &write {
        append_to_dotenv(path, STATE_TOKEN, &token)?;
        println!("Wrote a new {STATE_TOKEN} to {}. Keep a copy.", path.display());
    }
    deploy_state_worker(api, worker).await?;
    let store = DurableStateStore::http(&state_url(api, name).await?, token);
    let choice = StoreChoice::Cloudflare(name.map(str::to_owned));
    let started = std::time::Instant::now();
    // A new workers.dev route can answer 404 for a few seconds.
    while probe(&store, &choice).await.is_err() && started.elapsed() < ANSWER_WITHIN {
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    probe(&store, &choice).await.map_err(|e| e.to_string())?;
    store.stages(None, 1).await.map_err(|e| e.to_string())?;
    println!(
        "Deployed {script}: it answers, and takes the token. Runs choose it with \
         CRUCIBLE_STATE={}.",
        choice.describe()
    );
    Ok(std::process::ExitCode::SUCCESS)
}

async fn list(store: &DurableStateStore) -> Result<std::process::ExitCode, String> {
    let summaries = stage_summaries(store).await.map_err(|e| e.to_string())?;
    if summaries.is_empty() {
        println!("No stage has used this store.");
    }
    for (stage, summary) in &summaries {
        let mut line = format!("{stage}: {}", rows(summary.rows));
        if let Some(holder) = &summary.holder {
            line.push_str(&format!(", locked by {holder}"));
        }
        if let Some(to) = &summary.moved {
            line.push_str(&format!(", moved to {to}"));
        }
        println!("{line}");
    }
    Ok(std::process::ExitCode::SUCCESS)
}

async fn destroy(
    api: &Api,
    store: &DurableStateStore,
    name: Option<&str>,
    yes: bool,
) -> Result<std::process::ExitCode, String> {
    let summaries = stage_summaries(store).await.map_err(|e| e.to_string())?;
    if let Some(refusal) = destroy_refusal(&summaries) {
        return Err(refusal);
    }
    let script = state_script_name(name);
    let question = format!(
        "Delete the state Worker {script}, and the logs of its {} stage(s)?",
        summaries.len()
    );
    if !yes && !confirm(&question) {
        println!("Cancelled; nothing changed.");
        return Ok(std::process::ExitCode::FAILURE);
    }
    crate::worker::delete_script(api, &script).await.map_err(|e| e.to_string())?;
    println!("Deleted {script}.");
    Ok(std::process::ExitCode::SUCCESS)
}

/// The state Worker's crate, beside this one.
fn state_worker_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../crucible-state-worker")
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
mod tests {
    use super::*;

    fn words(text: &str) -> Vec<String> {
        text.split_whitespace().map(str::to_owned).collect()
    }

    #[test]
    fn the_commands_parse() {
        assert!(handles(&words("state init")) && handles(&words("state list --state cloudflare")));
        assert!(!handles(&words("state migrate --to local")) && !handles(&words("plan")));
        let init = parse(&words("state init --history-days 90 --write .env -y")).unwrap();
        assert_eq!(
            init.command,
            Command::Init { write: Some(PathBuf::from(".env")), history_days: 90 }
        );
        assert!(init.yes);
        let list = parse(&words("state list --state=cloudflare:team")).unwrap();
        assert_eq!((list.command, list.store.as_deref()), (Command::List, Some("cloudflare:team")));
        assert_eq!(
            parse(&words("state destroy --write x")).unwrap_err(),
            "--write and --history-days are options of state init"
        );
        assert_eq!(
            parse(&words("state init --history-days x")).unwrap_err(),
            "--history-days is a number"
        );
    }
}
