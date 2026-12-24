//! Hyperdrive configs: made and bound, updated in place with the Worker left alone, renamed by a
//! replace the binding follows, and deleted after the Worker. The origin's password reaches the
//! config and never state; an origin that refuses the test connection makes nothing; drift in
//! the origin or caching is found and repaired; nuke finds configs by their name's shape.

mod support;

use std::time::Duration;

use gesta_iac::{Action, NukeOptions, PlanOptions, Secret, Stack, StateStore, Verdict};
use gesta_iac_cloudflare::{Api, Caching, Hyperdrive, Module, Origin, Retry, WorkerScript};
use serde_json::json;
use support::*;

const REFRESH: PlanOptions = PlanOptions { refresh: true, adopt: false };

fn steps(plan: &gesta_iac::Plan) -> Vec<(&str, Action)> {
    plan.steps().iter().map(|s| (s.fqn.as_str(), s.action)).collect()
}

/// Every state row of the stage, as text.
fn state_text(world: &World) -> String {
    let rows = pollster::block_on(world.store.list(&stage())).unwrap();
    rows.values().map(|row| String::from_utf8_lossy(row).into_owned()).collect()
}

fn origin_of(world: &World, base_name: &str) -> serde_json::Value {
    let id = world.cloud.hyperdrive_named(base_name);
    world.cloud.hyperdrives.borrow()[&id].origin.clone()
}

#[test]
fn a_config_is_bound_updated_in_place_renamed_and_deleted_and_its_password_never_reaches_state() {
    let world = World::default();
    let (plan, report) = run(&world.engine(), program(&POSTGRES[0])).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(steps(&plan), [("pg", Action::Create), ("api", Action::Create)]);
    assert_eq!(
        origin_of(&world, "app-test-pg"),
        json!({
            "scheme": "postgres", "host": "db.example.com", "port": 6543, "database": "ledger",
            "user": "app", "password": "first-password-0123",
        })
    );
    let shape = world.cloud.shape();
    assert!(shape.iter().any(|s| s.contains("\"PG->hyperdrive app-test-pg\"")), "{shape:#?}");
    // Caching is off unless asked for.
    assert!(shape.iter().any(|s| s.ends_with("caching={\"disabled\":true}")), "{shape:#?}");
    assert!(!state_text(&world).contains("first-password-0123"));

    let (plan, _) = run(&world.engine(), program(&POSTGRES[0])).unwrap();
    assert!(steps(&plan).iter().all(|(_, a)| *a == Action::Noop), "{:?}", steps(&plan));

    // A new password: the config alone, in place.
    let api = world.cloud.script_named("app-test-api");
    let etag = world.cloud.scripts.borrow()[&api].etag.clone();
    let (plan, report) = run(&world.engine(), program(&POSTGRES[1])).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(steps(&plan), [("pg", Action::Update), ("api", Action::Noop)]);
    assert_eq!(origin_of(&world, "app-test-pg")["password"], "second-password-4567");
    assert_eq!(world.cloud.scripts.borrow()[&api].etag, etag, "the Worker was uploaded again");
    assert!(!state_text(&world).contains("second-password-4567"));

    let (plan, report) = run(&world.engine(), program(&POSTGRES[2])).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(steps(&plan), [("pg", Action::Update), ("api", Action::Noop)]);
    let shape = world.cloud.shape();
    assert!(
        shape.iter().any(|s| s.ends_with(
            "caching={\"disabled\":false,\"max_age\":30,\"stale_while_revalidate\":15}"
        )),
        "{shape:#?}"
    );

    // A fixed name: a new config first, the Worker moved to it, then the old one deleted.
    let (plan, report) = run(&world.engine(), program(&POSTGRES[3])).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(
        steps(&plan),
        [("pg", Action::Replace { delete_first: false }), ("api", Action::Update)]
    );
    let shape = world.cloud.shape();
    assert!(shape.iter().any(|s| s.contains("\"PG->hyperdrive ledger-pg\"")), "{shape:#?}");
    assert_eq!(shape.iter().filter(|s| s.starts_with("hyperdrive ")).count(), 1, "{shape:#?}");

    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(world.cloud.shape().is_empty(), "{:#?}", world.cloud.shape());
}

/// Hyperdrive connects to the origin when it makes a config: wrong credentials fail the step,
/// with the code that says why, and nothing is made.
#[test]
fn an_origin_that_refuses_the_test_connection_makes_nothing() {
    let world = World::default();
    world.cloud.add_pg_origin("db.example.com", "app", "the-right-one", "ledger");
    let (_, report) = run(&world.engine(), program(&POSTGRES[0])).unwrap();
    assert!(!report.succeeded());
    let failure = format!("{report:?}");
    assert!(failure.contains("2013"), "{failure}");
    assert!(failure.contains("user and password"), "{failure}");
    assert!(!failure.contains("first-password-0123"), "{failure}");
    assert!(world.cloud.hyperdrives.borrow().is_empty());
    assert!(world.cloud.scripts.borrow().is_empty(), "the Worker was made without its config");

    let right = |stack: &mut Stack| {
        let url = PG_URL.replace("first-password-0123", "the-right-one");
        let origin = Origin::from_url(&Secret::new("LEDGER_URL", url)).unwrap();
        let pg = stack.add("pg", Hyperdrive::new(origin));
        let api = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
            .hyperdrive("PG", &pg);
        stack.add("api", api);
    };
    let (_, report) = run(&world.engine(), Some(&right)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(world.cloud.hyperdrives.borrow().len(), 1);
}

#[test]
fn drift_in_the_origin_or_caching_is_found_and_a_refreshed_deploy_repairs_it() {
    let world = World::default();
    assert!(run(&world.engine(), program(&POSTGRES[0])).unwrap().1.succeeded());
    let drift = world.drift();
    let pg = drift.rows.iter().find(|r| r.fqn == "pg").unwrap();
    assert_eq!(pg.verdict, Verdict::InSync, "{drift}");
    // The password is never read back.
    assert_eq!(pg.unchecked, ["password_sha256"], "{drift}");

    let id = world.cloud.hyperdrive_named("app-test-pg");
    {
        let mut configs = world.cloud.hyperdrives.borrow_mut();
        let config = configs.get_mut(&id).unwrap();
        config.caching = json!({ "disabled": false, "max_age": 600, "stale_while_revalidate": 15 });
        config.origin["port"] = json!(5432);
    }
    let drift = world.drift();
    let pg = drift.rows.iter().find(|r| r.fqn == "pg").unwrap();
    let Verdict::Drifted(changes) = &pg.verdict else { panic!("{drift}") };
    let mut paths: Vec<&str> = changes.iter().map(|c| c.path.as_str()).collect();
    paths.sort_unstable();
    // Caching that is off is stored as `disabled` alone, so turning it on shows there.
    assert_eq!(paths, ["caching.disabled", "origin.port"]);
    assert_eq!(drift.exit_code(), 2);

    let (plan, report) = run_with(&world.engine(), program(&POSTGRES[0]), REFRESH).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(steps(&plan)[0], ("pg", Action::Update));
    assert_eq!(world.drift().exit_code(), 0, "{}", world.drift());
    assert_eq!(world.cloud.hyperdrives.borrow()[&id].caching, json!({ "disabled": true }));
    assert_eq!(origin_of(&world, "app-test-pg")["port"], 6543);
}

/// With no state, nuke finds a config by its name's shape and deletes it after the Worker that
/// binds it.
#[test]
fn nuke_finds_configs_by_name_and_deletes_them_after_the_workers_that_bind_them() {
    let world = World::default();
    assert!(run(&world.engine(), program(&POSTGRES[0])).unwrap().1.succeeded());
    // Someone else's config, under a name of another shape.
    world.cloud.hyperdrives.borrow_mut().insert(
        "theirs".into(),
        HyperdriveConfig {
            name: "billing-pg".into(),
            origin: json!({ "host": "db.example.com" }),
            caching: json!({ "disabled": true }),
        },
    );
    let lost = World::on(world.cloud.clone());
    let before = world.cloud.request_count();
    let engine = lost.engine();
    let report = pollster::block_on(async {
        let session = engine.open(&stage()).await.unwrap();
        let nuke = session.plan_nuke(NukeOptions { empty_buckets: false }).await.unwrap();
        let report = session.nuke(&nuke).await.unwrap();
        session.close().await.unwrap();
        report
    });
    assert!(report.succeeded(), "{report:#?}");
    let deletes: Vec<String> = world.cloud.requests.borrow()[before..]
        .iter()
        .filter(|r| r.starts_with("DELETE "))
        .cloned()
        .collect();
    assert_eq!(deletes.len(), 2, "{deletes:#?}");
    assert!(deletes[0].starts_with("DELETE /workers/workers/"), "{deletes:#?}");
    assert!(deletes[1].starts_with("DELETE /hyperdrive/configs/"), "{deletes:#?}");
    let names: Vec<String> =
        world.cloud.hyperdrives.borrow().values().map(|c| c.name.clone()).collect();
    assert_eq!(names, ["billing-pg"]);
}

#[test]
fn caching_on_takes_cloudflares_defaults_where_it_leaves_them_out() {
    assert_eq!(Caching::default(), Caching::off());
    assert!(Caching::off().disabled);
    let on = Caching::on();
    assert!(!on.disabled);
    assert_eq!((on.max_age, on.stale_while_revalidate), (None, None));
}

/// A create whose answer was lost is retried, and the retry is told the name is taken: by that
/// create. The config is found by name and taken within the run, and there is one.
#[test]
fn a_create_whose_answer_was_lost_and_retried_takes_the_config_it_made() {
    let calm = World::default();
    assert!(run(&calm.engine(), program(&POSTGRES[0])).unwrap().1.succeeded());
    let requests = calm.cloud.requests.borrow().clone();
    let create = requests.iter().position(|r| r == "POST /hyperdrive/configs").unwrap();

    let world = World::default();
    world.cloud.fail(create, When::After);
    let retry =
        Retry { retries: 1, base: Duration::ZERO, cap: Duration::ZERO, hint_cap: Duration::ZERO };
    let api = Api::with_retry(Fake(world.cloud.clone()), retry);
    let (_, report) = run(&world.engine_on(&world.store, &api), program(&POSTGRES[0])).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(world.cloud.shape(), calm.cloud.shape());
    assert_eq!(world.cloud.hyperdrives.borrow().len(), 1);
}
