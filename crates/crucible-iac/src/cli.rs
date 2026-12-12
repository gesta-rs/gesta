//! The command line every infra program shares: `plan`, `deploy`, `destroy`, `outputs`,
//! `unprotect`, `unlock`.

use std::io::{BufRead, IsTerminal, Write};
use std::process::ExitCode;
use std::rc::Rc;

use crate::apply::Report;
use crate::engine::{Engine, Error};
use crate::names::StageId;
use crate::plan::{Action, Plan};
use crate::resource::Providers;
use crate::secrets::{Env, Lookup, SecretSource, Secrets, SourcesFn};
use crate::stack::Stack;
use crate::state::{LocalFileStore, StateStore};
use crate::style::{self, ColorChoice, Role, Styles};

/// Where [`run`] keeps state, relative to the working directory.
pub const STATE_DIR: &str = ".crucible/state";

const USAGE: &str = "\
usage: <program> <command> [--stage STAGE] [--yes] [--color WHEN]

commands:
  plan           show what a deploy would change
  deploy         apply the program's resources (asks first unless --yes)
  destroy        delete everything this stage deployed (asks first unless --yes)
  outputs        print the stack's outputs from the current state
  unprotect ID   let plans delete or replace a protected resource (asks first unless --yes)
  unlock         remove the stage's lock after a run that died

The stage is --stage, else $CRUCIBLE_STAGE, else $USER.

--color is auto (the default), always or never. Under auto, output is coloured when it goes to a
terminal whose TERM is not dumb; a non-empty NO_COLOR turns colour off, and CLICOLOR_FORCE or
FORCE_COLOR (non-empty, not 0) turns it on.";

/// A [`Runner`] with no secret sources but the environment: `Runner::new(stack,
/// providers).run(program)`.
pub async fn run(stack: &str, providers: Providers, program: impl Fn(&mut Stack)) -> ExitCode {
    Runner::new(stack, providers).run(program).await
}

/// The command line of an infra binary, with state under [`STATE_DIR`]. It reads the process's
/// arguments, environment and terminal. Build one in `main`:
///
/// ```ignore
/// #[tokio::main]
/// async fn main() -> std::process::ExitCode {
///     crucible_iac::Runner::new("bank", providers())
///         .secrets(|_stage| vec![DotEnv::file(".env").optional().into()])
///         .run(|stack| { /* stack.add(...) */ })
///         .await
/// }
/// ```
///
/// Interrupting a deploy is safe: the next run resumes from the state written ahead of each
/// provider call (after `unlock`, since the interrupted run could not release its lock).
pub struct Runner {
    stack: String,
    providers: Providers,
    sources: Option<Box<SourcesFn>>,
    env_source: bool,
}

impl Runner {
    pub fn new(stack: impl Into<String>, providers: Providers) -> Self {
        Self { stack: stack.into(), providers, sources: None, env_source: true }
    }

    /// Where [`Stack::secret`] looks after the environment: `sources` builds a stage's list, in
    /// order. A source may read its own credentials from the ones before it.
    pub fn secrets(
        mut self,
        sources: impl Fn(&StageId) -> Vec<Box<dyn SecretSource>> + 'static,
    ) -> Self {
        self.sources = Some(Box::new(sources));
        self
    }

    /// Leave the process environment out of the secret sources.
    pub fn without_env(mut self) -> Self {
        self.env_source = false;
        self
    }

    /// Run the command the process's arguments name, and return its exit code.
    pub async fn run(self, program: impl Fn(&mut Stack)) -> ExitCode {
        let engine = Engine::new(LocalFileStore::new(STATE_DIR), self.providers);
        let args: Vec<String> = std::env::args().skip(1).collect();
        let mut cli =
            Cli::new(&self.stack, &engine, &program).terminal(std::io::stdout().is_terminal());
        if let Some(sources) = &self.sources {
            cli = cli.secrets(sources.as_ref());
        }
        if !self.env_source {
            cli = cli.without_env();
        }
        let code = cli
            .run(
                &args,
                |name| std::env::var(name).ok(),
                &mut std::io::stdin().lock(),
                &mut std::io::stdout(),
            )
            .await;
        ExitCode::from(code)
    }
}

/// The command line over any engine, with its inputs and outputs injected (for tests, or for
/// embedding in a larger tool).
pub struct Cli<'a, S> {
    stack: &'a str,
    engine: &'a Engine<S>,
    program: &'a dyn Fn(&mut Stack),
    terminal: bool,
    sources: Option<&'a SourcesFn>,
    env_source: bool,
}

impl<'a, S> Cli<'a, S> {
    /// The command line for stack `stack`, deploying `program` with `engine`.
    pub fn new(stack: &'a str, engine: &'a Engine<S>, program: &'a dyn Fn(&mut Stack)) -> Self {
        Self { stack, engine, program, terminal: false, sources: None, env_source: true }
    }

    /// Where [`Stack::secret`] looks after the environment: `sources` builds a stage's list, in
    /// order. Every command but `unlock` prepares them before it reads state.
    pub fn secrets(mut self, sources: &'a SourcesFn) -> Self {
        self.sources = Some(sources);
        self
    }

    /// Leave the environment out of the secret sources.
    pub fn without_env(mut self) -> Self {
        self.env_source = false;
        self
    }

    /// Whether the output [`Cli::run`] writes to is a terminal, which `--color auto` colours.
    /// Default: not a terminal.
    pub fn terminal(mut self, terminal: bool) -> Self {
        self.terminal = terminal;
        self
    }
}

struct Args {
    command: String,
    /// The resource `unprotect` names.
    target: Option<String>,
    stage: Option<String>,
    yes: bool,
    color: ColorChoice,
}

fn parse(args: &[String]) -> Result<Args, String> {
    let (mut command, mut target, mut stage, mut yes) = (None, None, None, false);
    let mut color = ColorChoice::Auto;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--yes" | "-y" => yes = true,
            "--stage" => {
                stage = Some(iter.next().ok_or("--stage needs a value")?.clone());
            }
            other if other.starts_with("--stage=") => {
                stage = other.strip_prefix("--stage=").map(str::to_owned);
            }
            "--color" => color = iter.next().ok_or("--color needs a value")?.parse()?,
            other if other.starts_with("--color=") => {
                color = other.trim_start_matches("--color=").parse()?;
            }
            other if other.starts_with('-') => return Err(format!("unknown option {other}")),
            other if command.is_none() => command = Some(other.to_owned()),
            other if command.as_deref() == Some("unprotect") && target.is_none() => {
                target = Some(other.to_owned());
            }
            other => return Err(format!("unexpected argument {other}")),
        }
    }
    let command: String = command.ok_or("no command given")?;
    if command == "unprotect" && target.is_none() {
        return Err("unprotect needs the id of a resource".into());
    }
    Ok(Args { command, target, stage, yes, color })
}

fn print_report(out: &mut dyn Write, report: &Report, styles: Styles) {
    let _ = write!(out, "{}", report.render(styles));
    print_outputs(out, &report.outputs, styles);
}

fn print_outputs(
    out: &mut dyn Write,
    outputs: &std::collections::BTreeMap<String, serde_json::Value>,
    styles: Styles,
) {
    if outputs.is_empty() {
        return;
    }
    let _ = writeln!(out, "{}", styles.paint(Role::Heading, "Outputs:"));
    for (name, value) in outputs {
        let _ = writeln!(out, "  {name} = {value}");
    }
}

fn confirm(input: &mut dyn BufRead, out: &mut dyn Write, question: &str) -> bool {
    let _ = write!(out, "{question} [y/N] ");
    let _ = out.flush();
    let mut answer = String::new();
    input.read_line(&mut answer).is_ok() && matches!(answer.trim(), "y" | "Y" | "yes")
}

impl<S: StateStore> Cli<'_, S> {
    /// Run one command; returns the exit code: 0 success, 1 failure or cancelled, 2 bad usage.
    /// `env` is the environment: it picks the stage and colour, and is the first secret source.
    pub async fn run(
        &self,
        args: &[String],
        env: impl Fn(&str) -> Option<String> + 'static,
        input: &mut dyn BufRead,
        out: &mut dyn Write,
    ) -> u8 {
        let env: Rc<Lookup> = Rc::new(env);
        let args = match parse(args) {
            Ok(args) => args,
            Err(e) => {
                let _ = writeln!(out, "{e}\n\n{USAGE}");
                return 2;
            }
        };
        let Some(stage) =
            args.stage.clone().or_else(|| env("CRUCIBLE_STAGE")).or_else(|| env("USER"))
        else {
            let _ = writeln!(out, "no stage: pass --stage, or set CRUCIBLE_STAGE\n\n{USAGE}");
            return 2;
        };
        let stage = match StageId::new(self.stack, stage) {
            Ok(stage) => stage,
            Err(e) => {
                let _ = writeln!(out, "{e}");
                return 2;
            }
        };
        style::set_children(args.color);
        let styles = Styles::new(args.color.enabled(&*env, self.terminal));
        match self.command(&args, &stage, &env, input, out, styles).await {
            Ok(code) => code,
            Err(e) => {
                let _ = writeln!(out, "{} {e}", styles.paint(Role::Error, "error:"));
                1
            }
        }
    }

    async fn command(
        &self,
        args: &Args,
        stage: &StageId,
        env: &Rc<Lookup>,
        input: &mut dyn BufRead,
        out: &mut dyn Write,
        styles: Styles,
    ) -> Result<u8, Error> {
        if args.command == "unlock" {
            let removed = self.engine.store().force_unlock(stage)?;
            let _ = writeln!(
                out,
                "{}",
                if removed {
                    format!("Unlocked {stage}.")
                } else {
                    format!("{stage} was not locked.")
                }
            );
            return Ok(0);
        }
        let env = self.env_source.then(|| {
            let env = env.clone();
            Env::from_fn(move |key| env(key))
        });
        let secrets = Rc::new(Secrets::for_stage(stage, env, self.sources).await?);
        let session = self.engine.open(stage)?;
        if let Some(fqn) = args.target.as_deref().filter(|_| args.command == "unprotect") {
            let question = format!("Let plans delete or replace {fqn} in {stage}?");
            if !args.yes && !confirm(input, out, &question) {
                let _ = writeln!(out, "Cancelled; nothing changed.");
                return Ok(1);
            }
            let done = session.unprotect(fqn)?;
            let _ = writeln!(
                out,
                "{}",
                if done {
                    format!("Unprotected {fqn} in {stage}. A deploy that protects it again will.")
                } else {
                    format!("{fqn} is not a protected resource of {stage}; nothing changed.")
                }
            );
            return Ok(if done { 0 } else { 1 });
        }
        let mut stack = session.stack().with_secrets(secrets);
        (self.program)(&mut stack);
        let plan: Plan = match args.command.as_str() {
            "plan" | "deploy" => session.plan(&stack)?,
            "destroy" => session.plan_destroy()?,
            "outputs" => {
                print_outputs(out, &session.outputs(&stack)?, styles);
                return Ok(0);
            }
            other => {
                let _ = writeln!(out, "unknown command {other}\n\n{USAGE}");
                return Ok(2);
            }
        };
        let _ = write!(out, "{}", plan.render(styles));
        if args.command == "plan" || !plan.has_changes() {
            return Ok(0);
        }
        let verb = if plan.is_destroy() { "Destroy" } else { "Deploy" };
        let deletes = plan.steps().iter().filter(|s| s.action == Action::Delete).count();
        let question = if deletes > 0 {
            format!("{verb} {stage}? This deletes {deletes} resource(s).")
        } else {
            format!("{verb} {stage}?")
        };
        if !args.yes && !confirm(input, out, &question) {
            let _ = writeln!(out, "Cancelled; nothing changed.");
            return Ok(1);
        }
        let report = session.apply(&plan).await?;
        print_report(out, &report, styles);
        Ok(if report.succeeded() { 0 } else { 1 })
    }
}
