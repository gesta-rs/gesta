//! The shared command line, driven through injected arguments, environment and terminal.

mod support;

use crucible_iac::{Cli, Stack};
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
    let engine = world.engine();
    let cli = Cli { stack: "app", engine: &engine, program };
    let args: Vec<String> = args.split_whitespace().map(str::to_owned).collect();
    let env = |name: &str| (name == "USER").then(|| "test".to_owned());
    let mut input = std::io::Cursor::new(answer.as_bytes().to_vec());
    let mut out = Vec::new();
    let code = pollster::block_on(cli.run(&args, &env, &mut input, &mut out));
    (code, String::from_utf8(out).unwrap())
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
