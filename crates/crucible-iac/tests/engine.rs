//! The engine against a fake cloud: plans, ordering, failures, crashes, locking and state files.

mod support;

use std::collections::BTreeSet;

use crucible_iac::{
    Action, Error, LocalFileStore, MemoryStore, Providers, Resource, Stack, StageId, StateStore,
    Status, StepResult, StoreError,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use support::*;

// ---- programs -----------------------------------------------------------------------------

fn v1(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("eu"));
    stack.add("thumbs", Function { bucket: photos.output("id"), memory: 128 });
    stack.add("logs", Bucket::new("us"));
    stack.output("photos_url", photos.output::<String>("url"));
}

/// photos moves region (create-first replace), thumbs grows (update), logs goes (orphan delete),
/// archive appears (create, with a fixed name).
fn v2(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("us"));
    stack.add("thumbs", Function { bucket: photos.output("id"), memory: 256 });
    stack.add("archive", Bucket { name: Some("archive".into()), ..Bucket::new("eu") });
}

/// archive moves region: a fixed name cannot exist twice, so it is replaced delete-first.
fn v3(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("us"));
    stack.add("thumbs", Function { bucket: photos.output("id"), memory: 256 });
    stack.add("archive", Bucket { name: Some("archive".into()), ..Bucket::new("us") });
}

type Program = Option<fn(&mut Stack)>;

/// Deploy v1, v2, v3, then destroy.
const SCRIPT: [Program; 4] = [Some(v1), Some(v2), Some(v3), None];

fn program(p: &Program) -> Option<&dyn Fn(&mut Stack)> {
    p.as_ref().map(|f| f as &dyn Fn(&mut Stack))
}

fn steps(plan: &crucible_iac::Plan) -> Vec<(&str, Action)> {
    plan.steps().iter().map(|s| (s.fqn.as_str(), s.action)).collect()
}

fn results(report: &crucible_iac::Report) -> Vec<(&str, Action, StepResult)> {
    report.steps.iter().map(|s| (s.fqn.as_str(), s.action, s.result.clone())).collect()
}

/// The cloud's shape after each step of [`SCRIPT`], without crashes or faults.
fn reference_shapes() -> Vec<Vec<String>> {
    let world = World::default();
    SCRIPT
        .iter()
        .map(|p| {
            let (_, report) = run(&world.engine(), program(p)).unwrap();
            assert!(report.succeeded(), "{report:#?}");
            world.cloud.shape()
        })
        .collect()
}

// ---- plans and ordering -------------------------------------------------------------------

#[test]
fn deploying_creates_everything_and_a_second_deploy_changes_nothing() {
    let world = World::default();
    let (plan, report) = deploy(&world, &v1);
    assert_eq!(
        steps(&plan),
        [("photos", Action::Create), ("thumbs", Action::Create), ("logs", Action::Create)]
    );
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(world.cloud.buckets.borrow().len(), 2);
    let thumbs = world.cloud.functions.borrow().values().next().unwrap().clone();
    let photos = world.row("photos").attrs.unwrap();
    assert_eq!(json!(thumbs.bucket), photos["id"]);
    assert_eq!(report.outputs["photos_url"], photos["url"]);

    world.take_log();
    let (plan, report) = deploy(&world, &v1);
    assert!(!plan.has_changes(), "{plan}");
    assert!(plan.to_string().contains("No changes (3 unchanged)"), "{plan}");
    assert_eq!(report.changes().count(), 0);
    assert!(world.log().is_empty(), "{:?}", world.log());
    assert_settled(&world, Some(&v1));
}

#[test]
fn an_update_touches_only_that_resource() {
    let world = World::default();
    deploy(&world, &v1);
    world.take_log();

    // photos' id is a stable attribute, so thumbs is known not to change.
    let tagged = |stack: &mut Stack| {
        let photos = stack.add("photos", Bucket { tags: vec!["x".into()], ..Bucket::new("eu") });
        stack.add("thumbs", Function { bucket: photos.output("id"), memory: 128 });
        stack.add("logs", Bucket::new("us"));
    };
    let (plan, report) = deploy(&world, &tagged);
    assert_eq!(
        steps(&plan),
        [("photos", Action::Update), ("thumbs", Action::Noop), ("logs", Action::Noop)]
    );
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(world.take_log(), ["update bucket photos"]);
    assert_eq!(world.row("photos").status, Status::Updated);
    assert_eq!(world.row("photos").props["tags"], json!(["x"]));
    assert_settled(&world, Some(&tagged));
}

#[test]
fn a_replace_creates_first_moves_dependents_then_deletes_the_old_copy() {
    let world = World::default();
    deploy(&world, &v1);
    let before = world.row("photos");
    world.take_log();

    let moved = |stack: &mut Stack| {
        let photos = stack.add("photos", Bucket::new("us"));
        stack.add("thumbs", Function { bucket: photos.output("id"), memory: 128 });
        stack.add("logs", Bucket::new("us"));
    };
    let (plan, report) = deploy(&world, &moved);
    assert_eq!(
        steps(&plan),
        [
            ("photos", Action::Replace { delete_first: false }),
            ("thumbs", Action::Update),
            ("logs", Action::Noop)
        ]
    );
    assert!(report.succeeded(), "{report:#?}");
    // The fake refuses to delete a bucket in use, so this order is also enforced, not just seen.
    assert_eq!(
        world.take_log(),
        ["create bucket photos", "update function thumbs", "delete bucket photos"]
    );
    assert_eq!(
        results(&report),
        [
            ("photos", Action::Replace { delete_first: false }, StepResult::Done),
            ("thumbs", Action::Update, StepResult::Done),
            ("logs", Action::Noop, StepResult::Done),
            ("photos", Action::Cleanup { copies: 1 }, StepResult::Done),
        ]
    );
    let after = world.row("photos");
    assert_ne!(after.instance_id, before.instance_id);
    assert_eq!(after.status, Status::Created);
    assert_eq!(
        world.cloud.shape(),
        ["bucket us []", "bucket us []", "function 128 -> bucket in us"]
    );
    assert_settled(&world, Some(&moved));
}

#[test]
fn a_delete_first_replace_deletes_before_creating() {
    let world = World::default();
    let fixed = |region: &'static str| {
        move |stack: &mut Stack| {
            stack.add("archive", Bucket { name: Some("archive".into()), ..Bucket::new(region) });
        }
    };
    deploy(&world, &fixed("eu"));
    world.take_log();
    let (plan, report) = deploy(&world, &fixed("us"));
    assert_eq!(steps(&plan), [("archive", Action::Replace { delete_first: true })]);
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(world.take_log(), ["delete bucket archive", "create bucket archive"]);
    assert_eq!(world.cloud.shape(), ["bucket us []"]);
    assert_settled(&world, Some(&fixed("us")));
}

#[test]
fn a_resource_no_longer_declared_is_deleted_after_its_dependents_move() {
    let world = World::default();
    deploy(&world, &v1);
    world.take_log();
    // thumbs moves to logs; photos goes.
    let without_photos = |stack: &mut Stack| {
        let logs = stack.add("logs", Bucket::new("us"));
        stack.add("thumbs", Function { bucket: logs.output("id"), memory: 128 });
    };
    let (plan, report) = deploy(&world, &without_photos);
    assert_eq!(
        steps(&plan),
        [("logs", Action::Noop), ("thumbs", Action::Update), ("photos", Action::Delete)]
    );
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(world.take_log(), ["update function thumbs", "delete bucket photos"]);
    assert_settled(&world, Some(&without_photos));
}

#[test]
fn destroy_works_from_state_alone_and_deletes_dependents_first() {
    let world = World::default();
    deploy(&world, &v1);
    world.take_log();
    // A fresh engine: no program, only the state and the providers.
    let (plan, report) = run(&world.engine(), None).unwrap();
    assert!(plan.is_destroy());
    assert_eq!(plan.steps().iter().map(|s| s.action).collect::<Vec<_>>(), [Action::Delete; 3]);
    assert!(report.succeeded(), "{report:#?}");
    let log = world.take_log();
    let at = |entry: &str| log.iter().position(|l| l == entry).unwrap();
    assert!(at("delete function thumbs") < at("delete bucket photos"), "{log:?}");
    assert!(log.contains(&"delete bucket logs".to_owned()));
    assert!(world.cloud.shape().is_empty());
    assert!(world.rows().is_empty());
}

#[test]
fn a_failure_blocks_its_dependents_and_defers_deletes() {
    let world = World::default();
    deploy(&world, &v1);
    world.take_log();
    let next = |stack: &mut Stack| {
        let photos = stack.add("photos", Bucket { tags: vec!["x".into()], ..Bucket::new("eu") });
        stack.add("thumbs", Function { bucket: photos.output("id"), memory: 256 });
        stack.add("extra", Bucket::new("eu"));
    };
    world.cloud.fail(Op::Reconcile, "photos", When::Before);
    let (_, report) = deploy(&world, &next);
    assert!(!report.succeeded());
    assert_eq!(
        results(&report),
        [
            (
                "photos",
                Action::Update,
                StepResult::Failed("injected Reconcile fault (Before) on photos".into())
            ),
            ("thumbs", Action::Update, StepResult::Blocked { by: "photos".into() }),
            ("extra", Action::Create, StepResult::Done),
            ("logs", Action::Delete, StepResult::Deferred),
        ]
    );
    assert_eq!(world.take_log(), ["create bucket extra"]);
    // The failed update is left in `updating`, with what it was updating from.
    let photos = world.row("photos");
    assert_eq!(photos.status, Status::Updating);
    assert_eq!(photos.prior.unwrap().props["tags"], json!([]));

    let (plan, report) = deploy(&world, &next);
    assert_eq!(plan.steps()[0].resuming, Some(Status::Updating));
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(
        world.take_log(),
        ["update bucket photos", "update function thumbs", "delete bucket logs"]
    );
    assert_settled(&world, Some(&next));
}

#[test]
fn independent_steps_run_concurrently_up_to_the_limit() {
    let six = |stack: &mut Stack| {
        for i in 0..6 {
            stack.add(&format!("b{i}"), Bucket::new("eu"));
        }
    };
    let world = World::default();
    let (_, report) = run(&world.engine().with_concurrency(2), Some(&six)).unwrap();
    assert!(report.succeeded());
    assert_eq!(world.cloud.max_in_flight.get(), 2);

    let world = World::default();
    let (_, report) = run(&world.engine(), Some(&six)).unwrap();
    assert!(report.succeeded());
    assert_eq!(world.cloud.max_in_flight.get(), 6);
}

#[test]
fn outputs_resolve_after_apply_and_from_state() {
    let world = World::default();
    let (_, report) = deploy(&world, &v1);
    let engine = world.engine();
    let session = engine.open(&stage()).unwrap();
    let mut stack = session.stack();
    v1(&mut stack);
    let outputs = session.outputs(&stack).unwrap();
    assert_eq!(outputs, report.outputs);
    assert!(outputs["photos_url"].as_str().unwrap().starts_with("https://app-test-photos-"));
}

// ---- crashes and faults -------------------------------------------------------------------

#[test]
fn a_crash_after_the_provider_created_something_does_not_duplicate_it() {
    let world = World::default();
    let program = |stack: &mut Stack| {
        stack.add("photos", Bucket::new("eu"));
    };
    // One write succeeds (the `creating` row), the provider creates the bucket, then the write
    // recording `created` fails: the process "dies" with the bucket made but not recorded.
    let crashed = run(&world.engine_on(Crashing::after(&world.store, 1)), Some(&program));
    assert!(matches!(crashed, Err(Error::Store(_))), "{crashed:?}");
    let row = world.row("photos");
    assert_eq!((row.status, row.attrs.clone()), (Status::Creating, None));
    assert_eq!(world.cloud.buckets.borrow().len(), 1);

    let (plan, report) = deploy(&world, &program);
    assert_eq!(plan.steps()[0].resuming, Some(Status::Creating));
    assert!(report.succeeded(), "{report:#?}");
    // Same instance id, so the same name: the provider found the bucket instead of making another.
    assert_eq!(world.row("photos").instance_id, row.instance_id);
    assert_eq!(world.cloud.buckets.borrow().len(), 1);
    assert_eq!(world.log(), ["create bucket photos", "update bucket photos"]);
    assert_settled(&world, Some(&program));
}

/// Crash the store at every write of every step of the script, restart, and finish the script.
/// Every recovery must converge to exactly what an uncrashed run builds: nothing duplicated,
/// nothing leaked, and nothing left to do.
#[test]
fn every_crash_point_recovers() {
    every_crash_point_recovers_in(World::default);
}

/// The same over a sealed store: the first write of the script also seals the stage.
#[test]
fn every_crash_point_recovers_sealed() {
    every_crash_point_recovers_in(World::sealed);
}

fn every_crash_point_recovers_in(new_world: fn() -> World) {
    let shapes = reference_shapes();
    let sealed = new_world().key.is_some();
    let mut crashes = 0;
    for (i, step) in SCRIPT.iter().enumerate() {
        for writes in 0.. {
            let world = new_world();
            for earlier in &SCRIPT[..i] {
                run(&world.engine(), program(earlier)).unwrap();
            }
            let crashed =
                run(&world.engine_on(Crashing::after(&world.store, writes)), program(step));
            match crashed {
                Ok((_, report)) => {
                    assert!(report.succeeded(), "{report:#?}");
                    break; // the step needs fewer writes than allowed: every point is covered
                }
                Err(Error::Store(StoreError::Io { .. })) => crashes += 1,
                Err(e) => panic!("step {i}, crash after {writes} writes: {e}"),
            }
            let (_, report) = run(&world.engine(), program(step)).unwrap();
            let at = format!("step {i}, crash after {writes} writes");
            assert!(report.succeeded(), "{at}: {report:#?}");
            assert_eq!(world.cloud.shape(), shapes[i], "{at}");
            assert_settled(&world, program(step));
            for later in &SCRIPT[i + 1..] {
                let (_, report) = run(&world.engine(), program(later)).unwrap();
                assert!(report.succeeded(), "{at}, later step: {report:#?}");
            }
            assert!(world.cloud.shape().is_empty(), "{at}: leaked {:?}", world.cloud.shape());
        }
    }
    // Every write of the script: v1 creates 3 resources (2 writes each: `creating`, `created`);
    // v2 replaces (2), updates (2), creates (2), cleans up the old copy (1) and deletes an orphan
    // (`deleting`, then the row's removal: 2); v3's delete-first replace writes `replacing`, the
    // old copy's removal and `created` (3); destroy deletes 3 resources (2 each). Sealed, v1's
    // first write is the keyring of the stage it seals.
    assert_eq!(crashes, 6 + 9 + 3 + 6 + usize::from(sealed));
}

/// Fail every provider call of every step, before it takes effect and after (the answer lost),
/// then rerun: each must converge like an unfaulted run.
#[test]
fn every_provider_failure_recovers_on_the_next_run() {
    every_provider_failure_recovers_in(World::default);
}

#[test]
fn every_provider_failure_recovers_on_the_next_run_sealed() {
    every_provider_failure_recovers_in(World::sealed);
}

fn every_provider_failure_recovers_in(new_world: fn() -> World) {
    let shapes = reference_shapes();
    let mut faults = 0;
    for (i, step) in SCRIPT.iter().enumerate() {
        let calls: BTreeSet<(String, bool)> = {
            let world = new_world();
            for earlier in &SCRIPT[..i] {
                run(&world.engine(), program(earlier)).unwrap();
            }
            world.cloud.calls.borrow_mut().clear();
            run(&world.engine(), program(step)).unwrap();
            let calls = world.cloud.calls.borrow();
            calls.iter().map(|(op, fqn)| (fqn.clone(), *op == Op::Delete)).collect()
        };
        for (fqn, is_delete) in &calls {
            let op = if *is_delete { Op::Delete } else { Op::Reconcile };
            for when in [When::Before, When::After] {
                let at = format!("step {i}, {op:?} {fqn} failing {when:?}");
                let world = new_world();
                for earlier in &SCRIPT[..i] {
                    run(&world.engine(), program(earlier)).unwrap();
                }
                world.cloud.fail(op, fqn, when);
                let (_, report) = run(&world.engine(), program(step)).unwrap();
                assert!(!report.succeeded(), "{at}: the fault did not strike");
                faults += 1;
                let (_, report) = run(&world.engine(), program(step)).unwrap();
                assert!(report.succeeded(), "{at}: {report:#?}");
                assert_eq!(world.cloud.shape(), shapes[i], "{at}");
                assert_settled(&world, program(step));
                for later in &SCRIPT[i + 1..] {
                    run(&world.engine(), program(later)).unwrap();
                }
                assert!(world.cloud.shape().is_empty(), "{at}: leaked");
            }
        }
    }
    // Distinct provider calls: v1 reconciles 3; v2 reconciles 3 and deletes 2 (the old photos
    // copy, logs); v3 reconciles and deletes archive; destroy deletes 3. Each fails two ways.
    assert_eq!(faults, 2 * (3 + 5 + 2 + 3));
}

// ---- validation, locking and state --------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Unregistered {}

impl Resource for Unregistered {
    const TYPE: &'static str = "Fake.Unregistered";
    type Attrs = ();
}

#[test]
fn invalid_stacks_are_refused_with_every_problem_at_once() {
    let world = World::default();
    let mut elsewhere = Stack::new(stage());
    let foreign = elsewhere.add("elsewhere", Bucket::new("eu"));
    let bad = |stack: &mut Stack| {
        stack.add("a b", Bucket::new("eu"));
        stack.add("dup", Bucket::new("eu"));
        stack.add("dup", Bucket::new("eu"));
        stack.add("stray", Function { bucket: foreign.output("id"), memory: 1 });
        stack.add("odd", Unregistered {});
    };
    let Err(Error::Invalid(errors)) = run(&world.engine(), Some(&bad)) else {
        panic!("expected an invalid stack");
    };
    let expected = [
        "invalid resource id \"a b\"",
        "\"dup\" is declared twice",
        "references \"elsewhere\", which is not declared before it",
        "no provider is registered for Fake.Unregistered",
    ];
    assert_eq!(errors.len(), expected.len(), "{errors:#?}");
    for (error, expected) in errors.iter().zip(expected) {
        assert!(error.contains(expected), "{error:?} lacks {expected:?}");
    }

    // A resource cannot change type under the same id.
    deploy(&world, &|stack: &mut Stack| {
        stack.add("thing", Bucket::new("eu"));
    });
    let retyped = |stack: &mut Stack| {
        let other = stack.add("other", Bucket::new("eu"));
        stack.add("thing", Function { bucket: other.output("id"), memory: 1 });
    };
    let Err(Error::Invalid(errors)) = run(&world.engine(), Some(&retyped)) else {
        panic!("expected an invalid stack");
    };
    assert!(errors[0].contains("is a Fake.Bucket in state but is declared as a Fake.Function"));

    // Deleting needs the provider of the type in state.
    let bare = crucible_iac::Engine::new(&world.store, Providers::new());
    let Err(Error::Invalid(errors)) = run(&bare, None) else {
        panic!("expected a refusal");
    };
    assert!(errors[0].contains("it is needed to delete it"), "{errors:?}");
}

#[test]
fn stale_plans_and_plans_for_other_stages_are_refused() {
    let world = World::default();
    deploy(&world, &v1);
    let engine = world.engine();
    let session = engine.open(&stage()).unwrap();
    let mut stack = session.stack();
    v2(&mut stack);
    let plan = session.plan(&stack).unwrap();
    // Someone changes the state behind the plan's back.
    let mut row = world.row("logs");
    row.props["tags"] = json!(["changed"]);
    world.put_row(&row);
    let stale = pollster::block_on(session.apply(&plan));
    assert!(matches!(stale, Err(Error::StalePlan)), "{stale:?}");

    let other = Stack::new(StageId::new("app", "other").unwrap());
    assert!(matches!(session.plan(&other), Err(Error::WrongStage { .. })));
}

#[test]
fn a_stage_is_locked_while_a_session_is_open() {
    let world = World::default();
    let engine = world.engine();
    let first = engine.open(&stage()).unwrap();
    match engine.open(&stage()) {
        Err(StoreError::Locked { holder, .. }) => assert!(holder.starts_with("process ")),
        other => panic!("expected the stage to be locked, got {other:?}"),
    }
    // Other stages are independent.
    let other = StageId::new("app", "other").unwrap();
    drop(engine.open(&other).unwrap());
    drop(first);
    assert!(engine.open(&stage()).is_ok());
}

#[test]
fn local_state_files_round_trip_and_lock_across_stores() {
    let dir = TempDir::new("local");
    let world = World::default();
    let nested = |stack: &mut Stack| {
        let photos = stack.add("media/photos", Bucket::new("eu"));
        stack.add("media/thumbs", Function { bucket: photos.output("id"), memory: 128 });
    };
    let (_, report) = run(&world.engine_on(LocalFileStore::new(&*dir)), Some(&nested)).unwrap();
    assert!(report.succeeded(), "{report:#?}");

    let stage_dir = dir.join("app").join("test");
    let mut files: Vec<String> = std::fs::read_dir(&stage_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    assert_eq!(files, ["media.photos.json", "media.thumbs.json"]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode =
            std::fs::metadata(stage_dir.join("media.photos.json")).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    // A second store on the same directory sees the same state, and the same lock.
    let (store_a, store_b) = (LocalFileStore::new(&*dir), LocalFileStore::new(&*dir));
    let rows = world.engine_on(&store_b).read(&stage()).unwrap();
    assert_eq!(
        rows.iter().map(|r| r.fqn.as_str()).collect::<Vec<_>>(),
        ["media/photos", "media/thumbs"]
    );
    assert_eq!(
        store_b.list(&stage()).unwrap().keys().collect::<Vec<_>>(),
        ["media/photos", "media/thumbs"]
    );
    let lock = store_a.lock(&stage(), "first").unwrap();
    assert!(stage_dir.join(".lock").exists());
    match store_b.lock(&stage(), "second") {
        Err(StoreError::Locked { holder, .. }) => assert_eq!(holder, "first"),
        other => panic!("expected a lock conflict, got {other:?}"),
    }
    drop(lock);
    assert!(!stage_dir.join(".lock").exists());

    // A lock left by a run that died can be removed.
    std::mem::forget(store_a.lock(&stage(), "crashed run").unwrap());
    assert!(store_b.lock(&stage(), "next").is_err());
    assert!(store_b.force_unlock(&stage()).unwrap());
    drop(store_b.lock(&stage(), "next").unwrap());

    let engine = world.engine_on(LocalFileStore::new(&*dir));
    let (plan, _) = run(&engine, Some(&nested)).unwrap();
    assert!(!plan.has_changes(), "{plan}");
    let (_, report) = run(&engine, None).unwrap();
    assert!(report.succeeded());
    assert!(LocalFileStore::new(&*dir).list(&stage()).unwrap().is_empty());
}

#[test]
fn rows_from_a_newer_format_are_refused() {
    let dir = TempDir::new("format");
    let store = LocalFileStore::new(&*dir);
    let world = World::default();
    run(
        &world.engine_on(&store),
        Some(&|stack: &mut Stack| {
            stack.add("photos", Bucket::new("eu"));
        }),
    )
    .unwrap();
    let path = dir.join("app/test/photos.json");
    let mut row: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    row["format"] = json!(crucible_iac::STATE_FORMAT + 1);
    std::fs::write(&path, row.to_string()).unwrap();
    let refused = world.engine_on(&store).read(&stage());
    assert!(matches!(refused, Err(StoreError::Corrupt { .. })), "{refused:?}");
}

#[test]
fn plans_print_what_will_happen() {
    let world = World::default();
    deploy(&world, &v1);
    let engine = world.engine();
    let session = engine.open(&stage()).unwrap();
    let mut stack = session.stack();
    v2(&mut stack);
    let text = session.plan(&stack).unwrap().to_string();
    for line in [
        "Plan for app/test:",
        "± replace",
        "~ update                     thumbs   Fake.Function  (known after apply: photos.id)",
        "+ create",
        "- delete",
        "1 to create, 1 to update, 1 to replace, 1 to delete, 0 unchanged.",
    ] {
        assert!(text.contains(line), "{line:?} missing from:\n{text}");
    }
    // Memory stores are per-stage too.
    assert!(MemoryStore::new().list(&stage()).unwrap().is_empty());
}

// ---- the plan is a ceiling ----------------------------------------------------------------

fn trigger_on(region: &'static str) -> impl Fn(&mut Stack) {
    move |stack: &mut Stack| {
        let photos = stack.add("photos", Bucket::new(region));
        stack.add("on_upload", Trigger { bucket: photos.output("id"), event: "put".into() });
    }
}

#[test]
fn an_update_that_turns_out_to_be_a_replace_is_refused_until_planned() {
    // The trigger provider gives up on a bucket id it cannot see yet, so the plan says update.
    let world = World::default();
    deploy(&world, &trigger_on("eu"));
    let trigger_before = world.row("on_upload");
    world.take_log();

    // photos moves region: a replace, so its new id is only known once it is made.
    let (plan, report) = deploy(&world, &trigger_on("us"));
    assert_eq!(
        steps(&plan),
        [("photos", Action::Replace { delete_first: false }), ("on_upload", Action::Update)]
    );
    let unknown: Vec<String> = plan.steps()[1].unknown.iter().map(ToString::to_string).collect();
    assert_eq!(unknown, ["photos.id"]);
    assert_eq!(
        results(&report),
        [
            ("photos", Action::Replace { delete_first: false }, StepResult::Done),
            (
                "on_upload",
                Action::Update,
                StepResult::ExceedsPlan { needs: Action::Replace { delete_first: false } }
            ),
            ("photos", Action::Cleanup { copies: 1 }, StepResult::Deferred),
        ]
    );
    // The trigger was not touched, and the old bucket it still uses is kept.
    assert_eq!(world.take_log(), ["create bucket photos"]);
    assert_eq!(world.row("on_upload"), trigger_before);
    assert_eq!(
        world.cloud.shape(),
        ["bucket eu []", "bucket us []", "trigger put -> bucket in eu"]
    );

    // The next plan knows the new id and shows the replace.
    let (plan, report) = deploy(&world, &trigger_on("us"));
    assert_eq!(
        steps(&plan),
        [
            ("photos", Action::Noop),
            ("on_upload", Action::Replace { delete_first: false }),
            ("photos", Action::Cleanup { copies: 1 }),
        ]
    );
    assert!(plan.steps()[1].unknown.is_empty());
    assert!(report.succeeded(), "{report:#?}");
    // The fake refuses to delete a bucket a trigger is on, so this order is enforced.
    assert_eq!(
        world.take_log(),
        ["create trigger on_upload", "delete trigger on_upload", "delete bucket photos"]
    );
    assert_eq!(world.cloud.shape(), ["bucket us []", "trigger put -> bucket in us"]);
    assert_settled(&world, Some(&trigger_on("us")));
}

#[test]
fn a_provider_can_plan_a_replace_for_a_value_it_cannot_see_yet() {
    // The trigger provider assumes an id it cannot see yet is a different bucket.
    let world = World::default();
    world.unknowns.set(Unknowns::Replace);
    deploy(&world, &trigger_on("eu"));
    world.take_log();

    let (plan, report) = deploy(&world, &trigger_on("us"));
    assert_eq!(
        steps(&plan),
        [
            ("photos", Action::Replace { delete_first: false }),
            ("on_upload", Action::Replace { delete_first: true }),
        ]
    );
    assert!(report.succeeded(), "{report:#?}");
    // With the id known, the replace no longer needs to delete first: less than planned is fine.
    assert_eq!(
        results(&report)[1],
        ("on_upload", Action::Replace { delete_first: false }, StepResult::Done)
    );
    assert_eq!(
        world.take_log(),
        [
            "create bucket photos",
            "create trigger on_upload",
            "delete trigger on_upload",
            "delete bucket photos"
        ]
    );
    assert_settled(&world, Some(&trigger_on("us")));
}

/// A trigger on the bucket a function writes to. A function's `bucket` attribute is not stable,
/// so while the function is updated the plan cannot know it.
fn chained(memory: u32) -> impl Fn(&mut Stack) {
    move |stack: &mut Stack| {
        let photos = stack.add("photos", Bucket::new("eu"));
        let thumbs = stack.add("thumbs", Function { bucket: photos.output("id"), memory });
        stack.add("on_upload", Trigger { bucket: thumbs.output("bucket"), event: "put".into() });
    }
}

#[test]
fn a_step_can_turn_out_to_need_less_than_planned() {
    let world = World::default();
    world.unknowns.set(Unknowns::Replace);
    deploy(&world, &chained(128));
    world.take_log();

    let (plan, report) = deploy(&world, &chained(256));
    assert_eq!(
        steps(&plan),
        [
            ("photos", Action::Noop),
            ("thumbs", Action::Update),
            ("on_upload", Action::Replace { delete_first: true }),
        ]
    );
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(results(&report)[2], ("on_upload", Action::Noop, StepResult::Done));
    assert_eq!(world.take_log(), ["update function thumbs"]);
    assert_settled(&world, Some(&chained(256)));
}
