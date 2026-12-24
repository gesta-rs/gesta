//! `WorkerScript` on the Workers API: a Worker is made once with its tags, and every upload is a
//! version of it, deployed by the request that posts it. Nothing goes to the scripts API that
//! Cloudflare deprecated, and a Worker gesta 0.3 uploaded there moves at its next changed deploy.

mod support;

use std::time::Duration;

use gesta_iac::{Action, PlanOptions, Secret, Stack, StateStore, StepResult, Verdict};
use gesta_iac_cloudflare::{Api, Module, Queue, QueueConsumer, Retry, WorkerScript};
use serde_json::{Value as Json, json};
use support::*;

const REFRESH: PlanOptions = PlanOptions { refresh: true, adopt: false };

/// A request to the scripts API that Cloudflare deprecated: anything under `/workers/scripts`
/// but a Worker's deployments.
fn deprecated(request: &str) -> bool {
    request.split_once(' ').is_some_and(|(_, path)| {
        path.starts_with("/workers/scripts") && !path.ends_with("/deployments")
    })
}

fn none_deprecated(world: &World, what: &str) {
    let requests = world.cloud.requests.borrow();
    let sent: Vec<&String> = requests.iter().filter(|r| deprecated(r)).collect();
    assert!(sent.is_empty(), "{what}: {sent:#?}");
}

#[test]
fn nothing_is_sent_to_the_deprecated_scripts_api() {
    for script in [&SCRIPT[..], &TRANSFER[..], &EDGE[..]] {
        let world = World::default();
        for (step, p) in script.iter().enumerate() {
            let (_, report) = run(&world.engine(), program(p)).unwrap();
            assert!(report.succeeded(), "step {step}: {report:#?}");
            world.drift();
            // A refreshed deploy reads everything again.
            let (_, report) = run_with(&world.engine(), program(p), REFRESH).unwrap();
            assert!(report.succeeded(), "step {step}, refreshed: {report:#?}");
        }
        assert!(world.cloud.scripts.borrow().is_empty());
        none_deprecated(&world, "deploys, drift and a destroy");
        let uploads =
            world.cloud.requests.borrow().iter().filter(|r| r.ends_with("/versions")).count();
        assert!(uploads > 0);
    }

    // A nuke finds the stage's Workers in the Workers API's listing, and deletes them there.
    let world = World::default();
    assert!(run(&world.engine(), Some(&v1)).unwrap().1.succeeded());
    let lost = World::on(world.cloud.clone());
    pollster::block_on(async {
        let engine = lost.engine();
        let session = engine.open(&stage()).await.unwrap();
        let nuke = session.plan_nuke(gesta_iac::NukeOptions::default()).await.unwrap();
        session.nuke(&nuke).await.unwrap();
    });
    assert!(world.cloud.scripts.borrow().is_empty());
    none_deprecated(&world, "a nuke");
}

fn site(code: &'static str) -> impl Fn(&mut Stack) {
    move |stack: &mut Stack| {
        let worker = WorkerScript::new(Module::text("index.js", code), "2026-11-01")
            .secret("ACCESS", Secret::new("ACCESS", "s3cret"))
            .workers_dev(true);
        stack.add("site", worker);
    }
}

/// The Worker's stored attrs.
fn stored(world: &World) -> Json {
    let rows = pollster::block_on(world.store.list(&stage())).unwrap();
    let row: Json = serde_json::from_slice(&rows["site"]).unwrap();
    row["attrs"].clone()
}

#[test]
fn a_worker_0_3_uploaded_is_left_alone_until_it_changes_and_then_gets_a_version() {
    let world = World::default();
    assert!(run(&world.engine(), Some(&site("export default {}"))).unwrap().1.succeeded());
    let name = world.cloud.script_named("app-test-site");
    let worker_id = world.cloud.scripts.borrow()[&name].id.clone();

    // The row as 0.3 wrote it: the scripts API's etag, and no id of the Worker or its version.
    let rows = pollster::block_on(world.store.list(&stage())).unwrap();
    let mut row: Json = serde_json::from_slice(&rows["site"]).unwrap();
    let attrs = row["attrs"].as_object_mut().unwrap();
    assert!(attrs.remove("id").is_some() && attrs.remove("version_id").is_some());
    attrs.insert("etag".into(), json!("etag-0.3"));
    let bytes = serde_json::to_vec(&row).unwrap();
    pollster::block_on(world.store.put(&stage(), "site", &bytes)).unwrap();

    // Nothing drifted: what the row never recorded is not compared.
    let drift = world.drift();
    assert_eq!(drift.rows[0].verdict, Verdict::InSync, "{drift}");
    assert_eq!(
        drift.rows[0].unchecked,
        ["durable_object_classes", "etag", "id", "version_id"],
        "{drift}"
    );
    let before = world.cloud.request_count();
    for options in [PlanOptions::default(), REFRESH] {
        let (plan, report) =
            run_with(&world.engine(), Some(&site("export default {}")), options).unwrap();
        assert_eq!(plan.steps()[0].action, Action::Noop, "{plan}");
        assert!(report.succeeded());
    }
    let requests = world.cloud.requests.borrow()[before..].to_vec();
    assert!(requests.iter().all(|r| r.starts_with("GET ")), "{requests:#?}");
    assert_eq!(stored(&world)["etag"], "etag-0.3");

    // Changed, it is found by name, claimed by its tags and given a version. It is not made
    // again: its Durable Objects would be gone with it.
    let before = world.cloud.request_count();
    let (plan, report) = run(&world.engine(), Some(&site("export default { v: 2 }"))).unwrap();
    assert_eq!(plan.steps()[0].action, Action::Update, "{plan}");
    assert!(report.succeeded(), "{report:#?}");
    let requests = world.cloud.requests.borrow()[before..].to_vec();
    let writes: Vec<&String> = requests.iter().filter(|r| !r.starts_with("GET ")).collect();
    assert_eq!(writes, [&format!("POST /workers/workers/{name}/versions")], "{requests:#?}");
    let deployed = world.cloud.scripts.borrow()[&name].clone();
    assert_eq!(deployed.id, worker_id);
    let attrs = stored(&world);
    assert_eq!(attrs["id"], worker_id.as_str());
    assert_eq!(attrs["version_id"], deployed.version.as_deref().unwrap());
    assert!(attrs.get("etag").is_none(), "{attrs}");
    let drift = world.drift();
    assert_eq!(drift.rows[0].verdict, Verdict::InSync, "{drift}");
    assert_eq!(drift.rows[0].unchecked, ["durable_object_classes"], "{drift}");
}

fn fixed(stack: &mut Stack) {
    let worker =
        WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01").name("site");
    stack.add("site", worker);
}

#[test]
fn a_worker_made_between_the_read_and_the_create_is_not_uploaded_over() {
    let world = World::default();
    world.cloud.before("POST /workers/workers", |cloud| {
        cloud.scripts.borrow_mut().insert("site".into(), Script::outside(&[]));
    });
    let (_, report) = run(&world.engine(), Some(&fixed)).unwrap();
    let StepResult::Failed(error) = &report.steps[0].result else { panic!("{report:#?}") };
    assert!(error.contains("not this stage's: it has no gesta markers"), "{error}");
    let theirs = world.cloud.scripts.borrow()["site"].clone();
    assert_eq!(theirs, Script::outside(&[]));
    let requests = world.cloud.requests.borrow();
    assert!(!requests.iter().any(|r| r.ends_with("/versions") || r.starts_with("PATCH ")));
}

#[test]
fn a_create_whose_answer_was_lost_and_retried_finds_its_own_worker() {
    let calm = World::default();
    assert!(run(&calm.engine(), Some(&site("export default {}"))).unwrap().1.succeeded());

    let world = World::default();
    world.cloud.fail_on("POST /workers/workers", When::After);
    let retry =
        Retry { retries: 1, base: Duration::ZERO, cap: Duration::ZERO, hint_cap: Duration::ZERO };
    let api = Api::with_retry(Fake(world.cloud.clone()), retry);
    let engine = world.engine_on(&world.store, &api);
    let (_, report) = run(&engine, Some(&site("export default {}"))).unwrap();
    // The retry is told the name is taken: by this create, whose tags say so.
    assert!(report.succeeded(), "{report:#?}");
    let creates =
        world.cloud.requests.borrow().iter().filter(|r| *r == "POST /workers/workers").count();
    assert_eq!(creates, 2);
    assert_eq!(world.cloud.shape(), calm.cloud.shape());
    let name = world.cloud.script_named("app-test-site");
    assert_eq!(stored(&world)["id"], world.cloud.scripts.borrow()[&name].id.as_str());
}

#[test]
fn a_worker_left_with_no_version_is_found_and_uploaded_to() {
    let world = World::default();
    world.cloud.fail_on("POST /workers/workers/", When::Before);
    let (_, report) = run(&world.engine(), Some(&site("export default {}"))).unwrap();
    assert!(!report.succeeded());
    world.cloud.calm();
    // The Worker is there, marked as the stage's, with no code and no version.
    let name = world.cloud.script_named("app-test-site");
    let made = world.cloud.scripts.borrow()[&name].clone();
    assert_eq!(made.version, None);
    assert!(made.tags.contains(&"gesta:fqn:site".to_owned()), "{:?}", made.tags);

    let before = world.cloud.request_count();
    let (_, report) = run(&world.engine(), Some(&site("export default {}"))).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let requests = world.cloud.requests.borrow()[before..].to_vec();
    assert!(!requests.contains(&"POST /workers/workers".to_owned()), "{requests:#?}");
    let deployed = world.cloud.scripts.borrow()[&name].clone();
    assert_eq!(deployed.id, made.id);
    assert!(deployed.version.is_some() && deployed.workers_dev);
    assert_eq!(deployed.secrets.iter().collect::<Vec<_>>(), ["ACCESS"]);
    assert_eq!(world.drift().rows[0].verdict, Verdict::InSync);
}

#[test]
fn a_secret_the_program_drops_goes_with_the_version_and_needs_no_delete() {
    let two = |stack: &mut Stack| {
        let worker = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
            .secret("ACCESS", Secret::new("ACCESS", "s3cret"))
            .secret("EXTRA", Secret::new("EXTRA", "more"))
            .workers_dev(true);
        stack.add("site", worker);
    };
    let world = World::default();
    assert!(run(&world.engine(), Some(&two)).unwrap().1.succeeded());
    let name = world.cloud.script_named("app-test-site");
    assert_eq!(world.cloud.scripts.borrow()[&name].secrets.len(), 2);
    let before = world.cloud.request_count();
    assert!(run(&world.engine(), Some(&site("export default {}"))).unwrap().1.succeeded());
    let secrets: Vec<String> =
        world.cloud.scripts.borrow()[&name].secrets.iter().cloned().collect();
    assert_eq!(secrets, ["ACCESS"]);
    assert_eq!(stored(&world)["secrets"], json!(["ACCESS"]));
    let requests = world.cloud.requests.borrow()[before..].to_vec();
    assert!(!requests.iter().any(|r| r.starts_with("DELETE ")), "{requests:#?}");
    assert_eq!(world.drift().rows[0].verdict, Verdict::InSync);
}

#[test]
fn a_delete_waits_for_a_queue_consumer_that_is_still_detaching() {
    let consumed = |stack: &mut Stack| {
        let jobs = stack.add("jobs", Queue::default());
        let worker = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01");
        let worker = stack.add("site", worker);
        stack.add("consumer", QueueConsumer::new(&jobs, &worker));
    };
    let world = World::default();
    assert!(run(&world.engine(), Some(&consumed)).unwrap().1.succeeded());
    world.cloud.detaching.set(3);
    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(world.cloud.scripts.borrow().is_empty());
    let pauses =
        world.cloud.slept.borrow().iter().filter(|d| **d == Duration::from_secs(2)).count();
    assert_eq!(pauses, 3, "{:?}", world.cloud.slept.borrow());
    let deletes = world
        .cloud
        .requests
        .borrow()
        .iter()
        .filter(|r| r.starts_with("DELETE /workers/workers/"))
        .count();
    assert_eq!(deletes, 4);
}

#[test]
fn preview_urls_turned_on_outside_gesta_are_turned_off_by_the_next_upload() {
    let patches = |world: &World, from: usize| {
        let requests = world.cloud.requests.borrow();
        requests[from..].iter().filter(|r| r.starts_with("PATCH /workers/workers/")).count()
    };
    let world = World::default();
    assert!(run(&world.engine(), Some(&site("export default {}"))).unwrap().1.succeeded());
    let name = world.cloud.script_named("app-test-site");

    // With the route as declared and no preview URLs, an upload sends no `PATCH`.
    let before = world.cloud.request_count();
    assert!(run(&world.engine(), Some(&site("export default { a: 1 }"))).unwrap().1.succeeded());
    assert_eq!(patches(&world, before), 0);

    world.cloud.scripts.borrow_mut().get_mut(&name).unwrap().previews = true;
    let before = world.cloud.request_count();
    assert!(run(&world.engine(), Some(&site("export default { a: 2 }"))).unwrap().1.succeeded());
    assert_eq!(patches(&world, before), 1);
    let deployed = world.cloud.scripts.borrow()[&name].clone();
    assert!(!deployed.previews && deployed.workers_dev);
}
