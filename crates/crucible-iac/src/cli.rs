//! The command line every infra program shares: `plan`, `deploy`, `destroy`, `outputs`,
//! `unprotect`, `unlock`.

use std::io::{BufRead, Write};
use std::process::ExitCode;

use crate::apply::{Report, StepResult};
use crate::engine::{Engine, Error};
use crate::names::StageId;
use crate::plan::{Action, Plan};
use crate::resource::Providers;
use crate::stack::Stack;
use crate::state::{LocalFileStore, StateStore};

/// Where [`run`] keeps state, relative to the working directory.
pub const STATE_DIR: &str = ".crucible/state";

const USAGE: &str = "\
usage: <program> <command> [--stage STAGE] [--yes]

commands:
  plan           show what a deploy would change
  deploy         apply the program's resources (asks first unless --yes)
  destroy        delete everything this stage deployed (asks first unless --yes)
  outputs        print the stack's outputs from the current state
  unprotect ID   let plans delete or replace a protected resource (asks first unless --yes)
  unlock         remove the stage's lock after a run that died

The stage is --stage, else $CRUCIBLE_STAGE, else $USER.";

/// Run the command line for `program` with state under [`STATE_DIR`], reading the process's
/// arguments, environment and terminal. Call it from your infra binary's `main`:
///
/// ```ignore
/// #[tokio::main]
/// async fn main() -> std::process::ExitCode {
///     crucible_iac::run("bank", providers(), |stack| { /* stack.add(...) */ }).await
/// }
/// ```
///
/// Interrupting a deploy is safe: the next run resumes from the state written ahead of each
/// provider call (after `unlock`, since the interrupted run could not release its lock).
pub async fn run(stack: &str, providers: Providers, program: impl Fn(&mut Stack)) -> ExitCode {
    let engine = Engine::new(LocalFileStore::new(STATE_DIR), providers);
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cli = Cli { stack, engine: &engine, program: &program };
    let code = cli
        .run(
            &args,
            &|name| std::env::var(name).ok(),
            &mut std::io::stdin().lock(),
            &mut std::io::stdout(),
        )
        .await;
    ExitCode::from(code)
}

/// The command line over any engine, with its inputs and outputs injected (for tests, or for
/// embedding in a larger tool).
pub struct Cli<'a, S> {
    pub stack: &'a str,
    pub engine: &'a Engine<S>,
    pub program: &'a dyn Fn(&mut Stack),
}

struct Args {
    command: String,
    /// The resource `unprotect` names.
    target: Option<String>,
    stage: Option<String>,
    yes: bool,
}

fn parse(args: &[String]) -> Result<Args, String> {
    let (mut command, mut target, mut stage, mut yes) = (None, None, None, false);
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
    Ok(Args { command, target, stage, yes })
}

fn print_report(out: &mut dyn Write, report: &Report) {
    let width = report.steps.iter().map(|s| s.fqn.len()).max().unwrap_or(0);
    for step in report.changes() {
        let result = match &step.result {
            StepResult::Done => "done".to_owned(),
            StepResult::Failed(e) => format!("FAILED: {e}"),
            StepResult::Blocked { by } => format!("blocked by {by}"),
            StepResult::Deferred => "deferred (an earlier step failed)".to_owned(),
            StepResult::ExceedsPlan { needs } => format!(
                "NOT DONE: it would {}, which the plan did not show; plan again to review it",
                needs.to_string().trim_start_matches(|c: char| !c.is_alphabetic())
            ),
        };
        let _ = writeln!(out, "  {:<28} {:<width$}  {result}", step.action.to_string(), step.fqn);
    }
    let count = |f: &dyn Fn(&StepResult) -> bool| report.changes().filter(|s| f(&s.result)).count();
    let _ = write!(
        out,
        "{} done, {} failed, {} blocked, {} deferred",
        count(&|r| *r == StepResult::Done),
        count(&|r| matches!(r, StepResult::Failed(_))),
        count(&|r| matches!(r, StepResult::Blocked { .. })),
        count(&|r| *r == StepResult::Deferred),
    );
    let replan = count(&|r| matches!(r, StepResult::ExceedsPlan { .. }));
    if replan > 0 {
        let _ = write!(out, ", {replan} need a new plan");
    }
    let _ = writeln!(out, ".");
    print_outputs(out, &report.outputs);
}

fn print_outputs(
    out: &mut dyn Write,
    outputs: &std::collections::BTreeMap<String, serde_json::Value>,
) {
    if outputs.is_empty() {
        return;
    }
    let _ = writeln!(out, "Outputs:");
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
    pub async fn run(
        &self,
        args: &[String],
        env: &dyn Fn(&str) -> Option<String>,
        input: &mut dyn BufRead,
        out: &mut dyn Write,
    ) -> u8 {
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
        match self.command(&args, &stage, input, out).await {
            Ok(code) => code,
            Err(e) => {
                let _ = writeln!(out, "error: {e}");
                1
            }
        }
    }

    async fn command(
        &self,
        args: &Args,
        stage: &StageId,
        input: &mut dyn BufRead,
        out: &mut dyn Write,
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
        let mut stack = session.stack();
        (self.program)(&mut stack);
        let plan: Plan = match args.command.as_str() {
            "plan" | "deploy" => session.plan(&stack)?,
            "destroy" => session.plan_destroy()?,
            "outputs" => {
                print_outputs(out, &session.outputs(&stack)?);
                return Ok(0);
            }
            other => {
                let _ = writeln!(out, "unknown command {other}\n\n{USAGE}");
                return Ok(2);
            }
        };
        let _ = write!(out, "{plan}");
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
        print_report(out, &report);
        Ok(if report.succeeded() { 0 } else { 1 })
    }
}
