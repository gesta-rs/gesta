//! `nuke` on the fake account: a stage's Workers found by their tags, store secrets by their
//! comment, D1 databases, queues and buckets by the shape of their names, consumers through their
//! queues and scripts, KV namespaces by the shape of their titles, routes and custom domains
//! through the tagged Workers they point at, and everything the stage's state holds. Beside it
//! are a stage whose names share its text (`app/testing`) and resources gesta never made, which
//! nuke must not touch.

mod support;

use std::collections::BTreeSet;

use gesta_iac::{Engine, Nuke, NukeOptions, NukeReport, Stack, StageAddress, StateStore, Verdict};
use gesta_iac_cloudflare::{CustomDomain, KvNamespace, Module, Route, WorkerScript};
use serde_json::json;
use support::*;

const EMPTY: NukeOptions = NukeOptions { empty_buckets: true };

fn testing() -> StageAddress {
    StageAddress::in_default("app", "testing").unwrap()
}

/// Plan and apply `program` on `stage`.
fn deploy_on(world: &World, stage: &StageAddress, program: fn(&mut Stack)) {
    let engine = world.engine();
    let report = pollster::block_on(async {
        let session = engine.open(stage).await.unwrap();
        let mut stack = session.stack().await;
        program(&mut stack);
        let plan = session.plan(&stack).await.unwrap();
        let report = session.apply(&plan).await.unwrap();
        session.close().await.unwrap();
        report
    });
    assert!(report.succeeded(), "{report:#?}");
}

/// Plan a nuke of app/test, and delete if `yes`.
fn nuke_with<S: StateStore>(
    engine: &Engine<S>,
    options: NukeOptions,
    yes: bool,
) -> Result<(Nuke, Option<NukeReport>), gesta_iac::Error> {
    pollster::block_on(async {
        let session = engine.open(&stage()).await?;
        let planned = session.plan_nuke(options).await;
        let outcome = match planned {
            Ok(nuke) if yes => session.nuke(&nuke).await.map(|report| (nuke, Some(report))),
            Ok(nuke) => Ok((nuke, None)),
            Err(e) => Err(e),
        };
        session.close().await?;
        outcome
    })
}

fn nuke(world: &World, options: NukeOptions, yes: bool) -> (Nuke, Option<NukeReport>) {
    nuke_with(&world.engine(), options, yes).unwrap()
}

/// Resources gesta never made: a script without tags, and a database, a queue, a bucket and
/// a store secret under plain names.
fn outsiders(cloud: &Cloudflare) {
    cloud.scripts.borrow_mut().insert("outside-script".into(), Script::outside(&[]));
    cloud.databases.borrow_mut().insert("db-outside".into(), ("ledger".into(), None));
    cloud
        .queues
        .borrow_mut()
        .insert("q-outside".into(), support::Queue { name: "events".into(), settings: json!({}) });
    cloud.buckets.borrow_mut().insert("assets".into(), BTreeSet::from(["logo.png".into()]));
    let store = cloud.stores.borrow().keys().next().cloned().unwrap();
    cloud.store_secrets.borrow_mut().insert(
        "secret-outside".into(),
        support::StoreSecret {
            store,
            name: "SHARED".into(),
            value: "outside".into(),
            scopes: vec!["workers".into()],
            status: "active",
            comment: String::new(),
        },
    );
}

/// The names [`outsiders`] gives.
const OUTSIDERS: [&str; 5] = ["SHARED", "assets", "events", "ledger", "outside-script"];

/// The outsiders the account still holds.
fn outside_shape(cloud: &Cloudflare) -> Vec<String> {
    let mut held = Vec::new();
    held.extend(cloud.scripts.borrow().keys().cloned());
    held.extend(cloud.databases.borrow().values().map(|(n, _)| n.clone()));
    held.extend(cloud.queues.borrow().values().map(|q| q.name.clone()));
    held.extend(cloud.buckets.borrow().keys().cloned());
    held.extend(cloud.store_secrets.borrow().values().map(|s| s.name.clone()));
    held.retain(|n| OUTSIDERS.contains(&n.as_str()));
    held.sort();
    held
}

/// app/test at v1 beside app/testing at v1 and the outsiders.
fn neighbours() -> World {
    let world = World::default();
    deploy_on(&world, &stage(), v1);
    deploy_on(&world, &testing(), v1);
    outsiders(&world.cloud);
    assert_eq!(outside_shape(&world.cloud), OUTSIDERS);
    world
}

/// Each entry as `type name what`, names without their instance suffix. A consumer found only
/// by listing is named by its id: here, by its script instead.
fn found(cloud: &Cloudflare, nuke: &Nuke) -> Vec<String> {
    nuke.entries()
        .iter()
        .map(|e| {
            let consumers = cloud.consumers.borrow();
            let name = match consumers.get(&e.name) {
                Some(consumer) => format!("consumer of {}", base(&consumer.script)),
                None => base(&e.name),
            };
            let what = match &e.keep {
                None => {
                    let evidence: Vec<String> = e.evidence.iter().map(|v| v.to_string()).collect();
                    format!("delete: {}", evidence.join(", "))
                }
                Some(why) => format!("keep: {why}"),
            };
            let note = e.note.as_deref().map(|n| format!(" ({n})")).unwrap_or_default();
            format!("{} {name} {what}{note}", e.resource_type)
        })
        .collect()
}

/// Whether a request only reads.
fn reads(request: &str) -> bool {
    request.starts_with("GET ") || request.ends_with("/query")
}

/// The fqns of app/test's rows.
fn rows(world: &World) -> Vec<String> {
    let rows = pollster::block_on(world.engine().read(&stage())).unwrap();
    rows.into_iter().map(|r| r.fqn).collect()
}

/// The request lines of every `DELETE` since request `from`.
fn deletes_since(cloud: &Cloudflare, from: usize) -> Vec<String> {
    let requests = cloud.requests.borrow();
    requests[from..].iter().filter(|r| r.starts_with("DELETE ")).cloned().collect()
}

#[test]
fn a_dry_run_finds_the_stage_by_tags_names_and_state_and_nothing_else() {
    let world = neighbours();
    let before = world.cloud.request_count();
    let (nuke, _) = nuke(&world, NukeOptions::default(), false);
    assert_eq!(
        found(&world.cloud, &nuke),
        [
            "Cloudflare.QueueConsumer consumer delete: tags, state",
            "Cloudflare.WorkerScript app-test-worker delete: tags, state \
             (with Durable Object namespace Counter (its data))",
            "Cloudflare.StoreSecret app-test-key delete: tags, state",
            "Cloudflare.D1Database app-test-db delete: name, state",
            "Cloudflare.Queue app-test-jobs delete: name, state",
            "Cloudflare.R2Bucket app-test-archive keep: not empty; --empty-buckets deletes its \
             objects",
            "Cloudflare.SecretsStore app-test-store keep: nuke never deletes a \
             Cloudflare.SecretsStore",
        ]
    );
    let rendered = nuke.to_string();
    assert!(rendered.starts_with("Nuke for default/app/test (state: 7 rows):\n"), "{rendered}");
    assert!(rendered.ends_with("Run again with --yes to delete 5 resources.\n"), "{rendered}");
    // Nothing that is not the stage's is printed.
    for name in ["app-testing", "outside-script", "ledger", "events", "assets", "SHARED"] {
        assert!(!rendered.contains(name), "{name} in {rendered}");
    }
    // A dry run only reads: it gets, and asks D1 which migrations it recorded.
    let requests = world.cloud.requests.borrow()[before..].to_vec();
    assert!(requests.iter().all(|r| reads(r)), "{requests:#?}");
}

#[test]
fn nuke_deletes_what_uses_a_resource_before_it_and_leaves_its_neighbours_alone() {
    let world = neighbours();
    let outside = outside_shape(&world.cloud);
    let before = world.cloud.request_count();

    let (_, report) = nuke(&world, NukeOptions::default(), true);
    let report = report.unwrap();
    assert!(report.succeeded(), "{report}");
    assert_eq!(report.to_string(), "Deleted 5 resources and removed 6 rows.\n");
    let kinds: Vec<String> = deletes_since(&world.cloud, before)
        .iter()
        .map(|r| r.trim_start_matches("DELETE /").split('/').next().unwrap().to_owned())
        .collect();
    assert_eq!(kinds, ["queues", "workers", "secrets_store", "d1", "queues"], "{kinds:?}");
    // The archive holds objects, so it and its row stay; the store is forgotten, not deleted.
    assert_eq!(rows(&world), ["archive"]);
    assert_eq!(world.cloud.stores.borrow().len(), 1);

    let (nuke_again, report) = nuke(&world, EMPTY, true);
    assert_eq!(
        found(&world.cloud, &nuke_again),
        ["Cloudflare.R2Bucket app-test-archive delete: name, state (with its objects)"]
    );
    assert_eq!(report.unwrap().to_string(), "Deleted 1 resource and removed 1 row.\n");
    assert!(rows(&world).is_empty());

    // The neighbouring stage is whole and in sync, and what gesta never made is untouched.
    let drift = pollster::block_on(world.engine().drift(&testing(), &[])).unwrap();
    assert_eq!(drift.rows.len(), 7, "{drift}");
    assert!(drift.rows.iter().all(|r| r.verdict == Verdict::InSync), "{drift}");
    assert_eq!(outside_shape(&world.cloud), outside);
    let (nothing, _) = nuke(&world, NukeOptions::default(), false);
    assert_eq!(nothing.to_string(), "Nothing found for default/app/test.\n");
}

#[test]
fn without_state_the_markers_and_name_shapes_find_what_the_stage_made() {
    let world = World::default();
    for p in &SCRIPT[..3] {
        assert!(run(&world.engine(), program(p)).unwrap().1.succeeded());
    }
    deploy_on(&world, &testing(), v1);
    outsiders(&world.cloud);
    let outside = outside_shape(&world.cloud);
    // The state is lost: a world on the same account with none.
    let lost = World::on(world.cloud.clone());

    let (listed, _) = nuke(&lost, NukeOptions::default(), false);
    assert_eq!(
        found(&world.cloud, &listed),
        [
            "Cloudflare.QueueConsumer consumer of app-test-worker delete: tags",
            "Cloudflare.WorkerScript app-test-worker delete: tags \
             (with Durable Object namespaces Counter, Second (their data))",
            "Cloudflare.StoreSecret shared-key delete: tags",
            "Cloudflare.D1Database app-test-db delete: name",
            "Cloudflare.R2Bucket app-test-archive keep: not empty; --empty-buckets deletes its \
             objects",
        ]
    );
    assert!(listed.to_string().starts_with("Nuke for default/app/test (no state):\n"));

    let (_, report) = nuke(&lost, EMPTY, true);
    assert_eq!(report.unwrap().to_string(), "Deleted 5 resources and removed 0 rows.\n");
    // Only state knew the queue's fixed name: it stays, beside the store, app/testing and the
    // outsiders.
    let queues: BTreeSet<String> =
        world.cloud.queues.borrow().values().map(|q| base(&q.name)).collect();
    assert_eq!(queues, BTreeSet::from(["app-testing-jobs".into(), "events".into(), "jobs".into()]));
    assert!(world.cloud.scripts.borrow().keys().all(|n| !n.starts_with("app-test-")));
    assert_eq!(outside_shape(&world.cloud), outside);
    let drift = pollster::block_on(world.engine().drift(&testing(), &[])).unwrap();
    assert!(drift.rows.iter().all(|r| r.verdict == Verdict::InSync), "{drift}");
}

#[test]
fn a_stage_whose_names_extend_the_prefix_is_found_by_name_and_says_so() {
    // app/test-b's names start `app-test-`: without state, their shape alone cannot tell them
    // from app/test's. Its Worker and store secret carry markers, and are told apart.
    let world = World::default();
    deploy_on(&world, &StageAddress::in_default("app", "test-b").unwrap(), v1);
    // Buckets whose names contain the prefix but have no instance suffix. They sort first, so
    // the stage's bucket is on the listing's second page.
    for name in ["app-test-aaa", "app-test-abc"] {
        world.cloud.buckets.borrow_mut().insert(name.into(), BTreeSet::new());
    }
    let lost = World::on(world.cloud.clone());
    let (nuke, _) = nuke(&lost, NukeOptions::default(), false);
    assert_eq!(
        found(&world.cloud, &nuke),
        [
            "Cloudflare.QueueConsumer consumer of app-test-b-worker delete: name",
            "Cloudflare.D1Database app-test-b-db delete: name",
            "Cloudflare.Queue app-test-b-jobs delete: name",
            "Cloudflare.R2Bucket app-test-b-archive keep: not empty; --empty-buckets deletes its \
             objects",
        ]
    );
}

/// app/testing's namespace, Worker, route and custom domain: as [`edge_v1`], on other hosts.
fn edge_testing(stack: &mut Stack) {
    let cache = stack.add("cache", KvNamespace::new());
    let api = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
        .kv("CACHE", &cache);
    let api = stack.add("api", api);
    stack.add("route", Route::new("testing.example.org/*", &api));
    stack.add("domain", CustomDomain::new("testing.example.org", &api));
}

/// app/test at [`edge_v1`] beside app/testing and what gesta never made: a namespace, and a
/// Worker with a route in the same zone and a custom domain.
fn edge_neighbours() -> World {
    let world = World::default();
    deploy_on(&world, &stage(), edge_v1);
    deploy_on(&world, &testing(), edge_testing);
    world.cloud.scripts.borrow_mut().insert("outside-script".into(), Script::outside(&[]));
    world.cloud.add_kv("sessions");
    world.cloud.add_route("example.com", "shop.example.com/*", Some("outside-script"));
    world.cloud.add_domain("shop.example.com", "outside-script");
    world
}

/// What [`edge_neighbours`] holds that is not app/test's.
const EDGE_NEIGHBOURS: [&str; 10] = [
    "dns shop.example.com (custom domain)",
    "dns testing.example.org (custom domain)",
    "domain shop.example.com in example.com -> outside-script",
    "domain testing.example.org in example.org -> app-testing-api",
    "kv app-testing-cache keys=2",
    "kv sessions keys=1",
    "route shop.example.com/* in example.com -> outside-script",
    "route testing.example.org/* in example.org -> app-testing-api",
    "script app-testing-api main=17b classes={} bindings=[\"CACHE->kv app-testing-cache\"] \
     secrets={} workers_dev=false tags=[\"gesta\", \"gesta:stack:app\", \"gesta:stage:testing\", \
     \"gesta:fqn:api\"]",
    "script outside-script main=17b classes={} bindings=[] secrets={} workers_dev=false tags=[]",
];

#[test]
fn a_namespace_a_route_and_a_custom_domain_are_found_with_state_and_without() {
    let world = edge_neighbours();
    let before = world.cloud.request_count();
    let (listed, _) = nuke(&world, NukeOptions::default(), false);
    // A line is named by its row; the note says what it is in the account.
    let title = world.cloud.kv.borrow()[&world.cloud.kv_named("app-test-cache")].title.clone();
    let keys = format!("(titled {title}, with its keys)");
    assert_eq!(
        found(&world.cloud, &listed),
        [
            "Cloudflare.CustomDomain domain delete: tags, state (www.example.com)",
            "Cloudflare.Route route delete: tags, state (api.example.com/* in example.com)",
            "Cloudflare.WorkerScript app-test-api delete: tags, state",
            &format!("Cloudflare.KvNamespace cache delete: name, state {keys}"),
        ]
    );
    // Nothing that is not the stage's is printed, nor any zone's id.
    let rendered = listed.to_string();
    for name in ["testing", "outside-script", "sessions", "shop.example.com", "zone-"] {
        assert!(!rendered.contains(name), "{name} in {rendered}");
    }
    let requests = world.cloud.requests.borrow()[before..].to_vec();
    assert!(requests.iter().all(|r| reads(r)), "{requests:#?}");

    // The state is lost: the Worker's tags still lead to its route and its hostname, and the
    // namespace's title has the stage's shape. A line is named by its id now.
    let (domain, route) = (
        world.cloud.domain_at("www.example.com").unwrap(),
        world.cloud.route_at("api.example.com/*").unwrap(),
    );
    let namespace = world.cloud.kv_named("app-test-cache");
    let lost = World::on(world.cloud.clone());
    let (listed, report) = nuke(&lost, NukeOptions::default(), true);
    assert_eq!(
        found(&world.cloud, &listed),
        [
            format!("Cloudflare.CustomDomain {domain} delete: tags (www.example.com)"),
            format!("Cloudflare.Route {route} delete: tags (api.example.com/* in example.com)"),
            "Cloudflare.WorkerScript app-test-api delete: tags".to_owned(),
            format!("Cloudflare.KvNamespace {namespace} delete: name {keys}"),
        ]
    );
    assert_eq!(report.unwrap().to_string(), "Deleted 4 resources and removed 0 rows.\n");
    assert_eq!(world.cloud.shape(), EDGE_NEIGHBOURS);
    let drift = pollster::block_on(world.engine().drift(&testing(), &[])).unwrap();
    assert!(drift.rows.iter().all(|r| r.verdict == Verdict::InSync), "{drift}");
}

#[test]
fn a_token_that_cannot_read_zones_still_nukes_what_needs_none() {
    let world = World::default();
    deploy_on(&world, &stage(), edge_v1);
    let lost = World::on(world.cloud.clone());
    // Zone Read is missing: every zone is the fake's other account's.
    for zone in world.cloud.zones.borrow_mut().0.values_mut() {
        zone.account = "another";
    }
    let (listed, _) = nuke(&lost, NukeOptions::default(), false);
    let types: Vec<&str> = listed.entries().iter().map(|e| e.resource_type.as_str()).collect();
    assert_eq!(
        types,
        ["Cloudflare.CustomDomain", "Cloudflare.WorkerScript", "Cloudflare.KvNamespace"]
    );
}

#[test]
fn every_request_of_nuke_fails_before_and_after_and_the_next_run_converges() {
    let count = nuke_converges_after_every_failed_request(neighbours);
    assert!(count > 20, "{count}");
}

#[test]
fn every_request_of_a_nuke_of_a_namespace_a_route_and_a_custom_domain_fails_and_converges() {
    let count = nuke_converges_after_every_failed_request(edge_neighbours);
    assert!(count > 15, "{count}");
}

/// Each request of a nuke of app/test in `new_world` failing, before and after it takes
/// effect, then a nuke that ends as an unfaulted one does. The requests of an unfaulted nuke.
fn nuke_converges_after_every_failed_request(new_world: fn() -> World) -> usize {
    let neighbours = new_world;
    let reference = neighbours();
    let before = reference.cloud.request_count();
    let (_, report) = nuke(&reference, EMPTY, true);
    assert!(report.unwrap().succeeded());
    let count = reference.cloud.request_count() - before;
    let shape = reference.cloud.shape();

    let mut runs = 0;
    for at in 0..count {
        for when in [When::Before, When::After] {
            let world = neighbours();
            let index = world.cloud.request_count() + at;
            world.cloud.fail(index, when);
            let outcome = nuke_with(&world.engine(), EMPTY, true);
            world.cloud.calm();
            let request = world.cloud.requests.borrow()[index].clone();
            if let Err(e) = outcome {
                // Only a read fails the plan, and nothing but reads follows it: the plan reads on
                // to report every problem at once.
                assert!(reads(&request), "{request} failed the plan: {e:?}");
                let after = world.cloud.requests.borrow()[index..].to_vec();
                assert!(after.iter().all(|r| reads(r)), "{after:#?}");
            }
            let (_, report) = nuke(&world, EMPTY, true);
            let report = report.unwrap();
            assert!(report.succeeded(), "after {request} failed ({when:?}): {report}");
            assert_eq!(world.cloud.shape(), shape, "after {request} failed ({when:?})");
            assert!(rows(&world).is_empty(), "after {request} failed ({when:?})");
            runs += 1;
        }
    }
    assert_eq!(runs, 2 * count);
    println!("{runs} faulted runs of nuke ({count} requests)");
    count
}
