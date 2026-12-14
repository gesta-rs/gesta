//! Reading the account: a provider's `read` right after a deploy equals its stored attributes,
//! changes made outside crucible are found by `drift` and repaired by `deploy --refresh`, and what
//! is found under a declared name is taken over only when its markers name this stage or the plan
//! adopts it.

mod support;

use std::time::Duration;

use crucible_iac::{Action, Error, Finding, Owner, PlanOptions, Secret, Stack, Verdict};
use crucible_iac_cloudflare::{
    Api, D1Database, Module, Queue, R2Bucket, Retry, SecretsStore, StoreSecret, WorkerScript,
};
use serde_json::json;
use support::*;

const REFRESH: PlanOptions = PlanOptions { refresh: true, adopt: false };
const ADOPT: PlanOptions = PlanOptions { refresh: false, adopt: true };

/// Each row's fqn and verdict, then each unchecked path as `fqn path`.
fn verdicts(drift: &crucible_iac::Drift) -> (Vec<(String, Verdict)>, Vec<String>) {
    let verdicts = drift.rows.iter().map(|r| (r.fqn.clone(), r.verdict.clone())).collect();
    let unchecked = drift
        .rows
        .iter()
        .flat_map(|r| r.unchecked.iter().map(move |path| format!("{} {path}", r.fqn)))
        .collect();
    (verdicts, unchecked)
}

/// What only the providers cannot observe: a store secret's value and a Worker's exported
/// Durable Object classes.
const UNOBSERVABLE: [&str; 2] = ["key value_sha256", "worker durable_object_classes"];

#[test]
fn a_read_after_each_deploy_equals_the_stored_attributes() {
    let world = World::default();
    for p in &SCRIPT[..3] {
        assert!(run(&world.engine(), program(p)).unwrap().1.succeeded());
        let before = world.cloud.request_count();
        let drift = world.drift();
        let (verdicts, unchecked) = verdicts(&drift);
        assert_eq!(verdicts.len(), 7, "{drift}");
        assert!(verdicts.iter().all(|(_, v)| *v == Verdict::InSync), "{drift}");
        assert_eq!(unchecked, UNOBSERVABLE, "{drift}");
        assert_eq!(drift.exit_code(), 0);
        // Reading changes nothing: it only gets, and asks D1 which migrations it recorded.
        let requests = world.cloud.requests.borrow()[before..].to_vec();
        assert!(
            requests.iter().all(|r| r.starts_with("GET ") || r.ends_with("/query")),
            "{requests:#?}"
        );
    }
    // The Worker is tagged with its stack, stage, fqn and instance.
    let name = world.cloud.script_named("app-test-worker");
    let instance = name.rsplit_once('-').unwrap().1;
    let tags = world.cloud.scripts.borrow()[&name].tags.clone();
    assert_eq!(
        tags,
        [
            "crucible".to_owned(),
            "crucible:stack:app".into(),
            "crucible:stage:test".into(),
            "crucible:fqn:worker".into(),
            format!("crucible:instance:{instance}"),
        ]
    );
}

/// A change made outside crucible after v1, and the paths `drift` reports for it (none for a
/// resource deleted).
struct Change {
    what: &'static str,
    fqn: &'static str,
    paths: &'static [&'static str],
    make: fn(&Cloudflare),
}

fn edit_script(cloud: &Cloudflare, edit: impl FnOnce(&mut Script)) {
    let name = cloud.script_named("app-test-worker");
    edit(cloud.scripts.borrow_mut().get_mut(&name).unwrap());
}

const CHANGES: &[Change] = &[
    Change {
        what: "a queue's delivery delay",
        fqn: "jobs",
        paths: &["settings.delivery_delay"],
        make: |cloud| {
            let id = cloud.queue_named("app-test-jobs");
            cloud.queues.borrow_mut().get_mut(&id).unwrap().settings["delivery_delay"] = json!(60);
        },
    },
    Change {
        what: "a consumer's batch size",
        fqn: "consumer",
        paths: &["settings.batch_size"],
        make: |cloud| {
            let mut consumers = cloud.consumers.borrow_mut();
            consumers.values_mut().next().unwrap().settings["batch_size"] = json!(50);
        },
    },
    Change {
        what: "a Worker var",
        fqn: "worker",
        // Bindings by name: ACCESS, ARCHIVE, COUNTER, DB, GREETING, ...
        paths: &["bindings[4].target"],
        make: |cloud| {
            edit_script(cloud, |script| {
                let greeting = script.bindings.iter_mut().find(|b| b["name"] == "GREETING");
                greeting.unwrap()["text"] = json!("bonjour");
            });
        },
    },
    Change {
        what: "a Worker's compatibility date",
        fqn: "worker",
        paths: &["compatibility_date"],
        make: |cloud| edit_script(cloud, |script| script.compatibility_date = "2025-01-01".into()),
    },
    Change {
        what: "a tag added to a Worker",
        fqn: "worker",
        paths: &["tags"],
        make: |cloud| edit_script(cloud, |script| script.tags.push("team:payments".into())),
    },
    Change {
        what: "code uploaded outside crucible",
        fqn: "worker",
        paths: &["etag"],
        make: |cloud| {
            edit_script(cloud, |script| {
                script.modules.insert(script.main.clone(), "export default { hotfix: 1 }".into());
                script.etag = "etag-outside".into();
            });
        },
    },
    Change {
        what: "workers.dev turned off",
        fqn: "worker",
        paths: &["url", "workers_dev"],
        make: |cloud| edit_script(cloud, |script| script.workers_dev = false),
    },
    Change {
        what: "a store secret's scopes",
        fqn: "key",
        paths: &["scopes"],
        make: |cloud| {
            let id = cloud.secret_named("app-test-key");
            let mut secrets = cloud.store_secrets.borrow_mut();
            secrets.get_mut(&id).unwrap().scopes = vec!["ai_gateway".into(), "workers".into()];
        },
    },
    Change {
        what: "a deleted database",
        fqn: "db",
        paths: &[],
        make: |cloud| {
            let id = cloud.database_named("app-test-db");
            cloud.databases.borrow_mut().remove(&id);
        },
    },
    Change {
        what: "a deleted bucket",
        fqn: "archive",
        paths: &[],
        make: |cloud| {
            let name = cloud.bucket_named("app-test-archive");
            cloud.buckets.borrow_mut().remove(&name);
        },
    },
    Change {
        what: "a deleted Worker",
        fqn: "worker",
        paths: &[],
        make: |cloud| {
            let name = cloud.script_named("app-test-worker");
            cloud.scripts.borrow_mut().remove(&name);
        },
    },
];

#[test]
fn every_change_made_outside_crucible_is_found_and_repaired_by_a_refreshed_deploy() {
    let (_, shapes) = reference();
    for change in CHANGES {
        let world = World::default();
        assert!(run(&world.engine(), Some(&v1)).unwrap().1.succeeded());
        (change.make)(&world.cloud);

        let drift = world.drift();
        let (verdicts, _) = verdicts(&drift);
        let found: Vec<_> = verdicts.iter().filter(|(_, v)| *v != Verdict::InSync).collect();
        assert_eq!(found.len(), 1, "{}: {drift}", change.what);
        let (fqn, verdict) = found[0];
        assert_eq!(fqn, change.fqn, "{}: {drift}", change.what);
        match verdict {
            Verdict::Drifted(differences) => {
                let paths: Vec<&str> = differences.iter().map(|d| d.path.as_str()).collect();
                assert_eq!(paths, change.paths, "{}: {drift}", change.what);
            }
            Verdict::Missing => assert!(change.paths.is_empty(), "{}: {drift}", change.what),
            other => panic!("{}: {other:?}", change.what),
        }
        assert_eq!(drift.exit_code(), 2, "{}", change.what);

        // A deploy without --refresh trusts state and sees nothing to do.
        let (plan, _) = run(&world.engine(), Some(&v1)).unwrap();
        assert!(!plan.has_changes(), "{}: {plan}", change.what);

        let (plan, report) = run_with(&world.engine(), Some(&v1), REFRESH).unwrap();
        assert!(report.succeeded(), "{}: {report:#?}", change.what);
        let step = plan.steps().iter().find(|s| s.fqn == change.fqn).unwrap();
        let expected = if change.paths.is_empty() { Action::Create } else { Action::Update };
        assert_eq!(step.action, expected, "{}: {plan}", change.what);
        let drift = world.drift();
        assert_eq!(drift.exit_code(), 0, "{} after the repair: {drift}", change.what);
        assert_eq!(world.cloud.shape(), shapes[0], "{} after the repair", change.what);
    }
}

/// v1, then every change of [`CHANGES`] made at once but deleting the Worker.
fn drifted_everywhere() -> World {
    let world = World::default();
    assert!(run(&world.engine(), Some(&v1)).unwrap().1.succeeded());
    for change in CHANGES.iter().filter(|c| c.what != "a deleted Worker") {
        (change.make)(&world.cloud);
    }
    world
}

/// Whether a request only reads: it gets, or asks D1 which migrations it recorded.
fn reads(request: &str) -> bool {
    request.starts_with("GET ") || request.ends_with("/query")
}

#[test]
fn every_request_of_a_refreshed_deploy_fails_before_and_after_and_the_next_run_repairs() {
    let (_, shapes) = reference();
    let reference = drifted_everywhere();
    let before = reference.cloud.request_count();
    let (_, report) = run_with(&reference.engine(), Some(&v1), REFRESH).unwrap();
    let count = reference.cloud.request_count() - before;
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(reference.cloud.shape(), shapes[0]);
    assert_eq!(reference.drift().exit_code(), 0);

    let mut runs = 0;
    for at in 0..count {
        for when in [When::Before, When::After] {
            let world = drifted_everywhere();
            let index = world.cloud.request_count() + at;
            world.cloud.fail(index, when);
            let outcome = run_with(&world.engine(), Some(&v1), REFRESH);
            world.cloud.calm();
            let request = world.cloud.requests.borrow()[index].clone();
            if let Err(e) = outcome {
                // A refreshed plan reads before it changes anything: only a read can fail it.
                assert!(reads(&request), "{request} failed the plan: {e:?}");
                let after = world.cloud.requests.borrow()[index..].to_vec();
                assert!(after.iter().all(|r| reads(r)), "{after:#?}");
            }
            let (_, report) = run_with(&world.engine(), Some(&v1), REFRESH).unwrap();
            assert!(report.succeeded(), "after {request} failed ({when:?}): {report:#?}");
            assert_eq!(world.cloud.shape(), shapes[0], "after {request} failed ({when:?})");
            let drift = world.drift();
            assert_eq!(drift.exit_code(), 0, "after {request} failed ({when:?}): {drift}");
            runs += 1;
        }
    }
    assert_eq!(runs, 2 * count);
    assert!(count > 20, "{count}");
    println!("{runs} faulted runs of a refreshed deploy ({count} requests)");
}

/// Resources with fixed names, as a stack taking over what an account already holds would
/// declare them.
fn fixed(stack: &mut Stack) {
    let photos = stack.add("photos", R2Bucket::named("photos"));
    let ledger = stack.add("ledger", D1Database::named("ledger"));
    let jobs = stack.add("jobs", Queue::named("jobs"));
    let store = stack.add("store", SecretsStore::default());
    let key =
        stack.add("key", StoreSecret::new(&store, Secret::new("SHARED", "ours")).name("shared"));
    stack.add(
        "site",
        WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
            .name("site")
            .r2("PHOTOS", &photos)
            .d1("LEDGER", &ledger)
            .queue("JOBS", &jobs)
            .store_secret("SHARED", &key),
    );
}

/// The fqns named by plan errors, and the errors.
fn refused(result: Result<(crucible_iac::Plan, crucible_iac::Report), Error>) -> Vec<String> {
    match result {
        Err(Error::Invalid(errors)) => errors,
        Err(other) => panic!("expected plan errors, got {other}"),
        Ok((plan, _)) => panic!("expected plan errors, got a plan:\n{plan}"),
    }
}

fn refused_fqns(errors: &[String]) -> Vec<&str> {
    let mut fqns: Vec<&str> = errors.iter().map(|e| e.split('"').nth(1).unwrap()).collect();
    fqns.sort_unstable();
    fqns
}

/// What `fixed` declares, made outside crucible: unmarked, with Cloudflare's defaults.
fn account_holding_fixed_names(world: &World) {
    world.cloud.add_bucket("photos");
    world.cloud.add_database("ledger");
    world.cloud.add_queue("jobs");
    let store = world.cloud.add_store("their-store");
    world.cloud.add_secret(&store, "shared", "");
    world.cloud.scripts.borrow_mut().insert("site".into(), Script::outside(&[]));
}

#[test]
fn what_an_account_holds_under_fixed_names_is_refused_then_adopted_with_adopt() {
    let world = World::default();
    account_holding_fixed_names(&world);
    let before = world.cloud.shape();

    let errors = refused(run(&world.engine(), Some(&fixed)));
    // The account's one Secrets Store is adopted by design.
    assert_eq!(refused_fqns(&errors), ["jobs", "key", "ledger", "photos", "site"], "{errors:#?}");
    assert!(errors.iter().all(|e| e.contains("it has no crucible markers")), "{errors:#?}");
    assert_eq!(world.cloud.shape(), before);

    let (plan, report) = run_with(&world.engine(), Some(&fixed), ADOPT).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(plan.steps().iter().all(|s| s.action == Action::Adopt), "{plan}");
    // Taken over: the Worker is uploaded with this stage's tags, and the secret takes this
    // stage's value and comment.
    let site = world.cloud.scripts.borrow()["site"].clone();
    assert!(site.tags.contains(&"crucible:fqn:site".to_owned()), "{:?}", site.tags);
    let secret = world.cloud.store_secrets.borrow()[&world.cloud.secret_named("shared")].clone();
    assert_eq!((secret.value.as_str(), secret.comment.as_str()), ("ours", "crucible app/test key"));
    assert_eq!(world.drift().exit_code(), 0, "{}", world.drift());
    let (plan, _) = run(&world.engine(), Some(&fixed)).unwrap();
    assert!(!plan.has_changes(), "{plan}");
}

#[test]
fn after_losing_state_what_is_marked_for_this_stage_is_adopted_without_a_flag() {
    let world = World::default();
    assert!(run(&world.engine(), Some(&fixed)).unwrap().1.succeeded());
    // The same account, the stage's state lost.
    let lost = World::on(world.cloud.clone());

    // A bucket, database and queue carry no marker: only their recorded ids made them ours.
    let errors = refused(run(&lost.engine(), Some(&fixed)));
    assert_eq!(refused_fqns(&errors), ["jobs", "ledger", "photos"], "{errors:#?}");

    let (plan, report) = run_with(&lost.engine(), Some(&fixed), ADOPT).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    for fqn in ["store", "key", "site"] {
        let step = plan.steps().iter().find(|s| s.fqn == fqn).unwrap();
        assert_eq!(step.finding, Some(Finding::Adopted(Owner::Ours)), "{fqn}: {plan}");
    }
    assert_eq!(lost.drift().exit_code(), 0, "{}", lost.drift());
}

#[test]
fn a_worker_whose_tags_name_another_stage_is_refused_and_says_whose_it_is() {
    let world = World::default();
    account_holding_fixed_names(&world);
    let tags = ["crucible", "crucible:stack:web", "crucible:stage:prod", "crucible:fqn:site"];
    world.cloud.scripts.borrow_mut().insert("site".into(), Script::outside(&tags));
    let errors = refused(run(&world.engine(), Some(&fixed)));
    let site = errors.iter().find(|e| e.starts_with("\"site\"")).unwrap();
    assert!(site.contains("its markers name web/prod site"), "{site}");
}

#[test]
fn a_worker_that_appears_between_plan_and_apply_is_not_overwritten() {
    let world = World::default();
    let engine = world.engine();
    let site = |stack: &mut Stack| {
        stack.add(
            "site",
            WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
                .name("site"),
        );
    };
    let report = pollster::block_on(async {
        let session = engine.open(&stage()).await.unwrap();
        let mut stack = session.stack().await;
        site(&mut stack);
        let plan = session.plan(&stack).await.unwrap();
        assert_eq!(plan.steps()[0].action, Action::Create);
        world.cloud.scripts.borrow_mut().insert("site".into(), Script::outside(&[]));
        session.apply(&plan).await.unwrap()
    });
    assert!(!report.succeeded());
    let crucible_iac::StepResult::Failed(error) = &report.steps[0].result else {
        panic!("{report:#?}")
    };
    assert!(error.contains("not this stage's: it has no crucible markers"), "{error}");
    assert!(error.contains("it appeared after the plan"), "{error}");
    assert_eq!(world.cloud.scripts.borrow()["site"].etag, "etag-outside");
}

/// Fixed-name resources that carry no marker.
fn unmarked(stack: &mut Stack) {
    stack.add("photos", R2Bucket::named("photos"));
    stack.add("ledger", D1Database::named("ledger"));
    stack.add("jobs", Queue::named("jobs"));
}

#[test]
fn a_create_whose_answer_was_lost_and_retried_takes_what_it_made() {
    // Where each create is in a calm run.
    let calm = World::default();
    assert!(run(&calm.engine(), Some(&unmarked)).unwrap().1.succeeded());
    let creates: Vec<usize> = calm
        .cloud
        .requests
        .borrow()
        .iter()
        .enumerate()
        .filter(|(_, r)| {
            ["POST /r2/buckets", "POST /d1/database", "POST /queues"].contains(&r.as_str())
        })
        .map(|(i, _)| i)
        .collect();
    assert_eq!(creates.len(), 3);
    let retry =
        Retry { retries: 1, base: Duration::ZERO, cap: Duration::ZERO, hint_cap: Duration::ZERO };
    for index in creates {
        let world = World::default();
        world.cloud.fail(index, When::After);
        let api = Api::with_retry(Fake(world.cloud.clone()), retry);
        let (_, report) = run(&world.engine_on(&world.store, &api), Some(&unmarked)).unwrap();
        // The retry is told the name is taken: by this create, whose answer was lost.
        let request = world.cloud.requests.borrow()[index].clone();
        assert!(report.succeeded(), "{request}: {report:#?}");
        assert_eq!(world.cloud.shape(), calm.cloud.shape(), "{request}");
    }
}
