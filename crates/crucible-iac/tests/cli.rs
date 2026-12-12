//! The shared command line, driven through injected arguments, environment and terminal.

mod support;

use std::cell::RefCell;
use std::path::PathBuf;

use crucible_iac::secrets::{DotEnv, Env, SecretSource};
use crucible_iac::{Cli, Stack, StageId};
use support::*;

fn program(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("eu"));
    stack.add("thumbs", Function { bucket: photos.output("id"), memory: 128 });
    stack.add("logs", Bucket::new("us"));
    stack.output("photos_url", photos.output::<String>("url"));
}

/// Run `args` with `answer` typed at any prompt and `USER=test` in the environment.
fn cli(world: &World, args: &str, answer: &str) -> (u8, String) {
    cli_with(world, &program, args, answer)
}

fn cli_with(world: &World, program: &dyn Fn(&mut Stack), args: &str, answer: &str) -> (u8, String) {
    run_cli(world, program, args, Opts { answer, ..Opts::default() })
}

/// Run `args` with `env` (plus `USER=test`) as the whole environment, writing to a terminal or not.
fn cli_styled(world: &World, args: &str, env: &[(&str, &str)], terminal: bool) -> (u8, String) {
    run_cli(world, &program, args, Opts { env, terminal, ..Opts::default() })
}

type Sources = dyn Fn(&StageId) -> Vec<Box<dyn SecretSource>>;

/// How a test runs the command line.
#[derive(Default)]
struct Opts<'a> {
    /// Typed at any prompt.
    answer: &'a str,
    /// The whole environment, plus `USER=test`.
    env: &'a [(&'a str, &'a str)],
    terminal: bool,
    sources: Option<&'a Sources>,
    without_env: bool,
}

fn run_cli(world: &World, program: &dyn Fn(&mut Stack), args: &str, opts: Opts) -> (u8, String) {
    let engine = world.engine();
    let mut cli = Cli::new("app", &engine, program).terminal(opts.terminal);
    if let Some(sources) = opts.sources {
        cli = cli.secrets(sources);
    }
    if opts.without_env {
        cli = cli.without_env();
    }
    let args: Vec<String> = args.split_whitespace().map(str::to_owned).collect();
    let env: Vec<(String, String)> =
        opts.env.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
    let env = move |name: &str| {
        let found = env.iter().find(|(key, _)| key == name).map(|(_, value)| value.clone());
        found.or_else(|| (name == "USER").then(|| "test".to_owned()))
    };
    let mut input = std::io::Cursor::new(opts.answer.as_bytes().to_vec());
    let mut out = Vec::new();
    let code = pollster::block_on(cli.run(&args, env, &mut input, &mut out));
    (code, String::from_utf8(out).unwrap())
}

/// A fresh directory for one test's files.
fn scratch(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("crucible-cli-{}-{test}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

const TOKEN: &str = "CRUCIBLE_TEST_TOKEN";

/// Run `args` with a program that only looks up [`TOKEN`]; returns the exit code, the output, and
/// what the lookup gave the program (its value, or its error), if the program ran.
fn token(world: &World, args: &str, opts: Opts) -> (u8, String, Option<Result<String, String>>) {
    let seen = RefCell::new(None);
    let program = |stack: &mut Stack| {
        let found = stack.secret(TOKEN).map(|s| s.reveal().unwrap()).map_err(|e| e.to_string());
        *seen.borrow_mut() = Some(found);
    };
    let (code, out) = run_cli(world, &program, args, opts);
    (code, out, seen.into_inner())
}

#[test]
fn the_environment_comes_first_then_the_sources_in_order() {
    let world = World::default();
    let file = scratch("order").join(".env");
    std::fs::write(&file, format!("{TOKEN}=from-file\n")).unwrap();
    let sources = move |_: &StageId| -> Vec<Box<dyn SecretSource>> {
        let other = Env::from_fn(|key| (key == TOKEN).then(|| "from-other".to_owned()));
        vec![DotEnv::file(&file).into(), other.into()]
    };
    let env = &[(TOKEN, "from-env")];
    let opts = || Opts { env, sources: Some(&sources), ..Opts::default() };

    let (code, out, seen) = token(&world, "plan --stage test", opts());
    assert_eq!((code, seen), (0, Some(Ok("from-env".into()))), "{out}");
    let (_, _, seen) = token(&world, "plan --stage test", Opts { without_env: true, ..opts() });
    assert_eq!(seen, Some(Ok("from-file".into())));
}

#[test]
fn each_stage_builds_its_own_sources() {
    let world = World::default();
    let sources = |stage: &StageId| -> Vec<Box<dyn SecretSource>> {
        let value = format!("for-{}", stage.stage());
        vec![Env::from_fn(move |key| (key == TOKEN).then(|| value.clone())).into()]
    };
    for stage in ["a", "b"] {
        let opts = Opts { sources: Some(&sources), ..Opts::default() };
        let (_, out, seen) = token(&world, &format!("plan --stage {stage}"), opts);
        assert_eq!(seen, Some(Ok(format!("for-{stage}"))), "{out}");
    }
}

#[test]
fn a_secret_no_source_holds_names_every_source_tried() {
    let world = World::default();
    let (_, _, seen) = token(&world, "plan --stage test", Opts::default());
    let error = seen.unwrap().unwrap_err();
    assert_eq!(error, format!("no secret source holds {TOKEN} (tried: env)"));
}

#[test]
fn a_source_that_fails_to_load_stops_the_run_before_the_program() {
    let world = World::default();
    let file = scratch("broken").join(".env");
    std::fs::write(&file, "OK=1\nnot a line with hunter2\n").unwrap();
    let sources =
        move |_: &StageId| -> Vec<Box<dyn SecretSource>> { vec![DotEnv::file(&file).into()] };
    let opts = || Opts { sources: Some(&sources), ..Opts::default() };

    let (code, out, seen) = token(&world, "plan --stage test", opts());
    assert_eq!((code, seen), (1, None), "{out}");
    assert!(out.starts_with("error: dotenv ") && out.contains(".env: line 2: "), "{out}");
    assert!(!out.contains("hunter2"), "{out}");
    // Unlocking needs no secrets.
    let (code, out, _) = token(&world, "unlock --stage test", opts());
    assert_eq!(code, 0, "{out}");
}

/// `text` without its ANSI colour sequences.
fn strip_ansi(text: &str) -> String {
    let mut plain = String::new();
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            chars.by_ref().find(|c| *c == 'm');
        } else {
            plain.push(c);
        }
    }
    plain
}

#[test]
fn colour_follows_the_flag_then_the_environment_then_the_terminal() {
    let world = World::default();
    let coloured = |args: &str, env: &[(&str, &str)], terminal: bool| {
        let (code, out) = cli_styled(&world, args, env, terminal);
        assert_eq!(code, 0, "{args} {env:?}: {out}");
        out.contains('\u{1b}')
    };
    let plan = "plan --stage test";
    assert!(!coloured(plan, &[], false), "auto, not a terminal");
    assert!(coloured(plan, &[], true), "auto, a terminal");
    assert!(!coloured(plan, &[("TERM", "dumb")], true), "a dumb terminal");
    assert!(!coloured(plan, &[("NO_COLOR", "1")], true), "NO_COLOR");
    assert!(coloured(plan, &[("NO_COLOR", "")], true), "an empty NO_COLOR is unset");
    assert!(coloured(plan, &[("FORCE_COLOR", "1")], false), "FORCE_COLOR");
    assert!(coloured(plan, &[("CLICOLOR_FORCE", "1")], false), "CLICOLOR_FORCE");
    assert!(!coloured(plan, &[("FORCE_COLOR", "0")], false), "FORCE_COLOR=0 forces nothing");
    assert!(!coloured(plan, &[("NO_COLOR", "1"), ("FORCE_COLOR", "1")], true), "NO_COLOR wins");
    assert!(
        coloured("plan --stage test --color always", &[("NO_COLOR", "1")], false),
        "the flag wins"
    );
    assert!(!coloured("plan --stage test --color never", &[("FORCE_COLOR", "1")], true));
    assert!(coloured("plan --stage test --color=always", &[], false));
    assert!(coloured("plan --stage test --color auto", &[], true));
}

#[test]
fn a_coloured_plan_is_the_plain_plan_with_escapes() {
    let world = World::default();
    let (_, plain) = cli_styled(&world, "plan --stage test", &[], false);
    let (_, coloured) = cli_styled(&world, "plan --stage test --color always", &[], false);
    assert_eq!(strip_ansi(&coloured), plain);
    assert!(coloured.contains("\u{1b}[32m+ create"), "creates are green: {coloured:?}");
}

#[test]
fn a_coloured_report_is_the_plain_report_with_escapes() {
    let deploy = |args: &str| {
        let world = World::default();
        world.cloud.fail(Op::Reconcile, "logs", When::Before);
        cli_styled(&world, args, &[], false)
    };
    let (code, plain) = deploy("deploy --stage test --yes");
    assert_eq!(code, 1, "{plain}");
    let (_, coloured) = deploy("deploy --stage test --yes --color always");
    assert_eq!(strip_ansi(&coloured), plain);
    assert!(coloured.contains("\u{1b}[31mFAILED"), "failures are red: {coloured:?}");
}

#[test]
fn an_unknown_colour_is_bad_usage() {
    for args in ["plan --stage test --color sometimes", "plan --stage test --color"] {
        let (code, out) = cli_styled(&World::default(), args, &[], false);
        assert_eq!(code, 2, "{args}: {out}");
        assert!(out.contains("--color"), "{args}: {out}");
    }
}

#[test]
fn plan_shows_the_changes_and_makes_none() {
    let world = World::default();
    let (code, out) = cli(&world, "plan --stage test", "");
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("+ create") && out.contains("3 to create"), "{out}");
    assert!(world.cloud.shape().is_empty());
}

#[test]
fn deploy_asks_first_and_reports_what_it_did() {
    let world = World::default();
    let (code, out) = cli(&world, "deploy --stage test", "n\n");
    assert_eq!(code, 1, "{out}");
    assert!(out.contains("Deploy app/test? [y/N]") && out.contains("Cancelled"), "{out}");
    assert!(world.cloud.shape().is_empty());

    // No --stage: the stage comes from $USER.
    let (code, out) = cli(&world, "deploy", "y\n");
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("3 done, 0 failed, 0 blocked, 0 deferred."), "{out}");
    assert!(out.contains("photos_url = \"https://app-test-photos-"), "{out}");
    assert_eq!(world.cloud.shape().len(), 3);

    // Nothing to do: no question asked.
    let (code, out) = cli(&world, "deploy --stage=test", "");
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("No changes") && !out.contains("[y/N]"), "{out}");
}

#[test]
fn yes_skips_the_question_and_a_failed_step_exits_1() {
    let world = World::default();
    world.cloud.fail(Op::Reconcile, "logs", When::Before);
    let (code, out) = cli(&world, "deploy --stage test --yes", "");
    assert_eq!(code, 1, "{out}");
    assert!(!out.contains("[y/N]"), "{out}");
    assert!(out.contains("FAILED: injected Reconcile fault (Before) on logs"), "{out}");
    assert!(out.contains("2 done, 1 failed"), "{out}");
}

#[test]
fn destroy_says_how_many_resources_it_deletes() {
    let world = World::default();
    cli(&world, "deploy --stage test -y", "");
    let (code, out) = cli(&world, "destroy --stage test", "y\n");
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("Destroy app/test? This deletes 3 resource(s). [y/N]"), "{out}");
    assert!(world.cloud.shape().is_empty());
    assert!(world.rows().is_empty());
}

#[test]
fn outputs_come_from_state_and_unlock_frees_a_stuck_stage() {
    let world = World::default();
    cli(&world, "deploy --stage test -y", "");
    let (code, out) = cli(&world, "outputs --stage test", "");
    assert_eq!(code, 0, "{out}");
    assert!(out.starts_with("Outputs:\n  photos_url = \"https://"), "{out}");

    // A run that died without releasing its lock.
    let engine = world.engine();
    std::mem::forget(engine.open(&stage()).unwrap());
    let (code, out) = cli(&world, "plan --stage test", "");
    assert_eq!(code, 1, "{out}");
    assert!(out.contains("is locked by process"), "{out}");
    let (code, out) = cli(&world, "unlock --stage test", "");
    assert_eq!((code, out.as_str()), (0, "Unlocked app/test.\n"));
    assert_eq!(cli(&world, "plan --stage test", "").0, 0);
    assert_eq!(cli(&world, "unlock --stage test", "").1, "app/test was not locked.\n");
}

#[test]
fn bad_usage_exits_2_with_help() {
    let world = World::default();
    for args in [
        "",
        "deploy --stage",
        "deploy --bogus",
        "deploy extra",
        "launch --stage test",
        "plan --stage a/b",
    ] {
        let (code, out) = cli(&world, args, "");
        assert_eq!(code, 2, "{args:?}: {out}");
    }
    assert!(cli(&world, "", "").1.contains("usage: <program> <command>"));
}

fn trigger_on(region: &'static str) -> impl Fn(&mut Stack) {
    move |stack: &mut Stack| {
        let photos = stack.add("photos", Bucket::new(region));
        stack.add("on_upload", Trigger { bucket: photos.output("id"), event: "put".into() });
    }
}

#[test]
fn a_step_that_would_exceed_its_plan_is_not_done_and_exits_1() {
    let world = World::default();
    let (_, out) = cli_with(&world, &trigger_on("eu"), "deploy --stage test -y", "");
    // A create cannot turn into anything else, so what it cannot know yet is not called out.
    assert!(!out.contains("known after apply"), "{out}");

    let (code, out) = cli_with(&world, &trigger_on("us"), "deploy --stage test", "y\n");
    assert_eq!(code, 1, "{out}");
    assert!(out.contains("on_upload  Fake.Trigger  (known after apply: photos.id)"), "{out}");
    assert!(out.contains("NOT DONE: it would replace, which the plan did not show"), "{out}");
    assert!(out.contains("1 done, 0 failed, 0 blocked, 1 deferred, 1 need a new plan."), "{out}");

    let (code, out) = cli_with(&world, &trigger_on("us"), "plan --stage test", "");
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("± replace                    on_upload"), "{out}");
}

fn protected(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("eu"));
    stack.protect(&photos);
    stack.add("logs", Bucket::new("us"));
}

#[test]
fn a_protected_resource_is_never_deleted_or_replaced_until_unprotected() {
    let world = World::default();
    let (code, out) = cli_with(&world, &protected, "deploy --stage test -y", "");
    assert_eq!(code, 0, "{out}");
    assert!(world.row("photos").protected && !world.row("logs").protected);

    // Destroy refuses, naming it, and deletes nothing (not even what is unprotected).
    let (code, out) = cli_with(&world, &protected, "destroy --stage test -y", "");
    assert_eq!(code, 1, "{out}");
    assert!(out.contains("\"photos\" is protected, and would be destroyed"), "{out}");
    assert_eq!(world.cloud.shape().len(), 2);
    // Dropping its declaration does not delete it either, nor does a change needing a replace.
    let only_logs = |stack: &mut Stack| {
        stack.add("logs", Bucket::new("us"));
    };
    let (code, out) = cli_with(&world, &only_logs, "deploy --stage test -y", "");
    assert_eq!(code, 1, "{out}");
    assert!(out.contains("\"photos\" is protected, and is no longer declared"), "{out}");
    let moved = |stack: &mut Stack| {
        let photos = stack.add("photos", Bucket::new("us"));
        stack.protect(&photos);
        stack.add("logs", Bucket::new("us"));
    };
    let (code, out) = cli_with(&world, &moved, "plan --stage test", "");
    assert_eq!(code, 1, "{out}");
    assert!(out.contains("needs a replace"), "{out}");
    assert_eq!(world.cloud.shape().len(), 2);

    // Deploying it without `protect` lifts the protection, calling no provider.
    world.take_log();
    let unprotected = |stack: &mut Stack| {
        stack.add("photos", Bucket::new("eu"));
        stack.add("logs", Bucket::new("us"));
    };
    let (code, out) = cli_with(&world, &unprotected, "deploy --stage test -y", "");
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("  unprotect") && out.contains("photos"), "{out}");
    assert!(world.take_log().is_empty());
    assert!(!world.row("photos").protected);
    assert!(cli_with(&world, &unprotected, "plan --stage test", "").1.contains("No changes"));

    // Protected again; then `unprotect` lifts it in state, and destroy goes ahead.
    cli_with(&world, &protected, "deploy --stage test -y", "");
    assert!(world.row("photos").protected);
    let (code, out) = cli_with(&world, &protected, "unprotect logs --stage test -y", "");
    assert_eq!(
        (code, out.as_str()),
        (1, "logs is not a protected resource of app/test; nothing changed.\n")
    );
    let (code, out) = cli_with(&world, &protected, "unprotect photos --stage test", "y\n");
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("Unprotected photos in app/test."), "{out}");
    let (code, out) = cli_with(&world, &protected, "destroy --stage test -y", "");
    assert_eq!(code, 0, "{out}");
    assert!(world.cloud.shape().is_empty());
    assert_eq!(cli_with(&world, &protected, "unprotect --stage test", "").0, 2);
}
