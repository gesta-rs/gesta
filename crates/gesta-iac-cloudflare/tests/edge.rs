//! KV namespaces, routes and custom domains on the fake account: whose a resource found under a
//! title, a pattern or a hostname is; what a deploy does when someone gets in between its read
//! and its write; the waits for Cloudflare to catch up; zones; and drift.

mod support;

use std::time::Duration;

use gesta_iac::{Action, Error, Finding, Owner, PlanOptions, Stack, StepResult, Verdict};
use gesta_iac_cloudflare::{CustomDomain, KvNamespace, Module, Route, WorkerScript};
use support::*;

const REFRESH: PlanOptions = PlanOptions { refresh: true, adopt: false };
const ADOPT: PlanOptions = PlanOptions { refresh: false, adopt: true };

/// The plan errors of a run that was refused.
fn refused(result: Result<(gesta_iac::Plan, gesta_iac::Report), Error>) -> Vec<String> {
    match result {
        Err(Error::Invalid(errors)) => errors,
        Err(other) => panic!("expected plan errors, got {other}"),
        Ok((plan, _)) => panic!("expected plan errors, got a plan:\n{plan}"),
    }
}

/// The error of the step `fqn`, which failed.
fn failure(report: &gesta_iac::Report, fqn: &str) -> String {
    let step = report.steps.iter().find(|s| s.fqn == fqn).unwrap();
    match &step.result {
        StepResult::Failed(error) => error.clone(),
        other => panic!("{fqn} did not fail: {other:?}"),
    }
}

/// A Worker someone else runs.
fn their_worker(cloud: &Cloudflare) {
    cloud.scripts.borrow_mut().insert("theirs".into(), Script::outside(&[]));
}

/// The stack's namespace and Worker alone: once deployed, the Worker's name is known to a plan.
fn worker_only(stack: &mut Stack) {
    let cache = stack.add("cache", KvNamespace::new());
    let api = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
        .kv("CACHE", &cache);
    stack.add("api", api);
}

/// A world where [`worker_only`] is deployed, and the Worker's name.
fn with_worker() -> (World, String) {
    let world = World::default();
    assert!(run(&world.engine(), Some(&worker_only)).unwrap().1.succeeded());
    let name = world.cloud.script_named("app-test-api");
    (world, name)
}

fn step<'a>(plan: &'a gesta_iac::Plan, fqn: &str) -> &'a gesta_iac::Step {
    plan.steps().iter().find(|s| s.fqn == fqn).unwrap()
}

fn two_seconds(cloud: &Cloudflare) -> usize {
    cloud.slept.borrow().iter().filter(|d| **d == Duration::from_secs(2)).count()
}

// ---- KV namespaces

fn flags(stack: &mut Stack) {
    stack.add("flags", KvNamespace::named("flags"));
}

#[test]
fn a_namespace_someone_made_under_a_fixed_title_is_refused_then_adopted_with_adopt() {
    let world = World::default();
    let theirs = world.cloud.add_kv("flags");
    let before = world.cloud.request_count();

    let errors = refused(run(&world.engine(), Some(&flags)));
    assert_eq!(errors.len(), 1, "{errors:#?}");
    assert!(errors[0].starts_with("\"flags\": a Cloudflare.KvNamespace already exists"));
    assert!(errors[0].contains("it has no gesta markers"), "{errors:#?}");
    // It only looked.
    let requests = world.cloud.requests.borrow()[before..].to_vec();
    assert!(requests.iter().all(|r| r == "GET /storage/kv/namespaces"), "{requests:#?}");

    let (plan, report) = run_with(&world.engine(), Some(&flags), ADOPT).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(step(&plan, "flags").finding, Some(Finding::Adopted(Owner::Unmarked)));
    // Taken over as it is: the same namespace, with the key it held.
    assert_eq!(world.cloud.kv.borrow().len(), 1);
    assert_eq!(world.cloud.kv.borrow()[&theirs].keys.len(), 1);
    assert_eq!(world.drift().exit_code(), 0, "{}", world.drift());
    let (plan, _) = run(&world.engine(), Some(&flags)).unwrap();
    assert!(!plan.has_changes(), "{plan}");
}

#[test]
fn a_rename_onto_a_title_someone_holds_fails_and_changes_nothing() {
    let world = World::default();
    assert!(run(&world.engine(), Some(&worker_only)).unwrap().1.succeeded());
    world.cloud.add_kv("edge-cache");
    let renamed = |stack: &mut Stack| {
        stack.add("cache", KvNamespace::named("edge-cache"));
    };
    let (plan, report) = run(&world.engine(), Some(&renamed)).unwrap();
    assert_eq!(step(&plan, "cache").action, Action::Update);
    let error = failure(&report, "cache");
    assert!(error.contains("another KV namespace already has the title edge-cache"), "{error}");
    // Ours kept its title, and theirs its key.
    let titles: Vec<String> = world.cloud.kv.borrow().values().map(|n| base(&n.title)).collect();
    assert_eq!(titles, ["app-test-cache", "edge-cache"]);
}

#[test]
fn an_upload_waits_for_a_namespace_just_made_to_be_visible() {
    let world = World::default();
    world.cloud.kv_lag.set(3);
    let (_, report) = run(&world.engine(), Some(&worker_only)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(two_seconds(&world.cloud), 3, "{:?}", world.cloud.slept.borrow());
    let uploads =
        world.cloud.requests.borrow().iter().filter(|r| r.starts_with("PUT /workers/")).count();
    assert_eq!(uploads, 4);
}

#[test]
fn a_namespace_deleted_outside_is_already_gone_for_a_destroy() {
    let world = World::default();
    assert!(run(&world.engine(), Some(&flags)).unwrap().1.succeeded());
    world.cloud.kv.borrow_mut().clear();
    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
}

// ---- Whose a route or a custom domain is

#[test]
fn a_route_and_a_hostname_another_worker_holds_are_refused_then_taken_with_adopt() {
    let (world, api) = with_worker();
    their_worker(&world.cloud);
    let route = world.cloud.add_route("example.com", "api.example.com/*", Some("theirs"));
    world.cloud.add_domain("www.example.com", "theirs");
    let before = world.cloud.shape();

    let errors = refused(run(&world.engine(), Some(&edge_v1)));
    assert_eq!(errors.len(), 2, "{errors:#?}");
    assert!(errors[0].starts_with("\"route\": a Cloudflare.Route already exists"), "{errors:#?}");
    assert!(errors[1].starts_with("\"domain\": a Cloudflare.CustomDomain already exists"));
    assert!(errors.iter().all(|e| e.contains("its markers name Worker theirs")), "{errors:#?}");
    assert_eq!(world.cloud.shape(), before);

    let (plan, report) = run_with(&world.engine(), Some(&edge_v1), ADOPT).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let taken = Some(Finding::Adopted(Owner::Other("Worker theirs".into())));
    assert_eq!(step(&plan, "route").finding, taken);
    assert_eq!(step(&plan, "domain").finding, taken);
    // The route is the same one, pointed at this stage's Worker; the hostname moved.
    assert_eq!(world.cloud.routes.borrow()[&route].script.as_deref(), Some(api.as_str()));
    let domains: Vec<Domain> = world.cloud.domains.borrow().values().cloned().collect();
    assert_eq!(domains.len(), 1);
    assert_eq!(domains[0].service, api);
    assert_eq!(world.drift().exit_code(), 0, "{}", world.drift());
}

#[test]
fn a_route_and_a_hostname_that_already_point_at_the_stages_worker_are_adopted_without_a_flag() {
    let (world, api) = with_worker();
    let route = world.cloud.add_route("example.com", "api.example.com/*", Some(&api));
    let domain = world.cloud.add_domain("www.example.com", &api);
    let before = world.cloud.request_count();

    let (plan, report) = run(&world.engine(), Some(&edge_v1)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    for fqn in ["route", "domain"] {
        assert_eq!(step(&plan, fqn).action, Action::Adopt, "{plan}");
        assert_eq!(step(&plan, fqn).finding, Some(Finding::Adopted(Owner::Ours)), "{plan}");
    }
    // Nothing needed writing: they were already as declared.
    let requests = world.cloud.requests.borrow()[before..].to_vec();
    assert!(requests.iter().all(|r| r.starts_with("GET ")), "{requests:#?}");
    assert_eq!(world.cloud.route_at("api.example.com/*"), Some(route));
    assert_eq!(world.cloud.domain_at("www.example.com"), Some(domain));
}

#[test]
fn a_route_that_serves_no_worker_carries_no_marker() {
    let (world, api) = with_worker();
    let route = world.cloud.add_route("example.com", "api.example.com/*", None);
    let only_route = |stack: &mut Stack| {
        worker_only(stack);
        let api = stack.handle::<WorkerScript>("api");
        stack.add("route", Route::new("api.example.com/*", &api));
    };
    let errors = refused(run(&world.engine(), Some(&only_route)));
    assert!(errors[0].contains("it has no gesta markers"), "{errors:#?}");
    let (_, report) = run_with(&world.engine(), Some(&only_route), ADOPT).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(world.cloud.routes.borrow()[&route].script.as_deref(), Some(api.as_str()));
}

/// Plan `program`, let `meanwhile` change the account, then apply the plan.
fn interrupted(
    world: &World,
    program: fn(&mut Stack),
    meanwhile: impl FnOnce(&Cloudflare),
) -> gesta_iac::Report {
    let engine = world.engine();
    pollster::block_on(async {
        let session = engine.open(&stage()).await.unwrap();
        let mut stack = session.stack().await;
        program(&mut stack);
        let plan = session.plan(&stack).await.unwrap();
        assert_eq!(step(&plan, "route").action, Action::Create, "{plan}");
        assert_eq!(step(&plan, "domain").action, Action::Create, "{plan}");
        meanwhile(&world.cloud);
        session.apply(&plan).await.unwrap()
    })
}

#[test]
fn a_route_and_a_hostname_that_appear_between_plan_and_apply_are_not_overwritten() {
    let (world, _) = with_worker();
    their_worker(&world.cloud);
    let report = interrupted(&world, edge_v1, |cloud| {
        cloud.add_route("example.com", "api.example.com/*", Some("theirs"));
        cloud.add_domain("www.example.com", "theirs");
    });
    for fqn in ["route", "domain"] {
        let error = failure(&report, fqn);
        assert!(error.contains("not this stage's: its markers name Worker theirs"), "{error}");
        assert!(error.contains("it appeared after the plan"), "{error}");
    }
    let shape = world.cloud.shape();
    assert!(shape.contains(&"route api.example.com/* in example.com -> theirs".to_owned()));
    assert!(shape.contains(&"domain www.example.com in example.com -> theirs".to_owned()));
}

#[test]
fn a_route_made_between_the_read_and_the_create_is_claimed_before_it_is_touched() {
    let (world, _) = with_worker();
    their_worker(&world.cloud);
    world.cloud.before("POST /zones/zone-com/workers/routes", |cloud| {
        cloud.add_route("example.com", "api.example.com/*", Some("theirs"));
    });
    let (_, report) = run(&world.engine(), Some(&edge_v1)).unwrap();
    let error = failure(&report, "route");
    assert!(error.contains("not this stage's: its markers name Worker theirs"), "{error}");
    let shape = world.cloud.shape();
    assert!(shape.contains(&"route api.example.com/* in example.com -> theirs".to_owned()));
}

#[test]
fn a_hostname_taken_between_the_read_and_the_attach_is_not_overridden() {
    let (world, _) = with_worker();
    their_worker(&world.cloud);
    world.cloud.before("PUT /workers/domains", |cloud| {
        cloud.add_domain("www.example.com", "theirs");
    });
    let (_, report) = run(&world.engine(), Some(&edge_v1)).unwrap();
    let error = failure(&report, "domain");
    assert!(error.contains("not this stage's: its markers name Worker theirs"), "{error}");
    let shape = world.cloud.shape();
    assert!(shape.contains(&"domain www.example.com in example.com -> theirs".to_owned()));
    // It waited, in case the hostname was only settling after a detach, and never overrode.
    assert_eq!(two_seconds(&world.cloud), 8);
}

#[test]
fn a_custom_domain_that_follows_its_worker_overrides_only_its_own_attachment() {
    // v2 replaces the Worker: the hostname moves from the stage's old Worker to its new one.
    let world = World::default();
    assert!(run(&world.engine(), Some(&edge_v1)).unwrap().1.succeeded());
    let old = world.cloud.domain_at("www.example.com").unwrap();
    let (_, report) = run(&world.engine(), Some(&edge_v2)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let moved = world.cloud.domain_at("www.example.com").unwrap();
    assert_eq!(moved, old, "a move keeps the attachment's id, as the account does");
    assert_eq!(world.cloud.domains.borrow()[&moved].service, "edge-api");
    // The stored attributes follow the move: a read finds it, and a destroy detaches it.
    assert_eq!(world.drift().exit_code(), 0, "{}", world.drift());
    assert!(run(&world.engine(), None).unwrap().1.succeeded());
    assert!(world.cloud.domains.borrow().is_empty() && world.cloud.dns.borrow().is_empty());
}

#[test]
fn a_hostname_attached_again_under_a_new_id_is_still_the_stages() {
    // Detached and attached again by hand, to the same Worker: the recorded id is gone.
    let world = World::default();
    assert!(run(&world.engine(), Some(&edge_v1)).unwrap().1.succeeded());
    let service = world.cloud.script_named("app-test-api");
    world.cloud.domains.borrow_mut().clear();
    world.cloud.dns.borrow_mut().clear();
    world.cloud.add_domain("www.example.com", &service);

    let drift = world.drift();
    let row = drift.rows.iter().find(|r| r.fqn == "domain").unwrap();
    assert!(matches!(row.verdict, Verdict::Drifted(_)), "{drift}");
    assert!(run(&world.engine(), None).unwrap().1.succeeded());
    assert!(world.cloud.domains.borrow().is_empty() && world.cloud.dns.borrow().is_empty());
}

// ---- Waiting for Cloudflare

#[test]
fn a_route_and_a_custom_domain_wait_for_a_worker_just_uploaded_to_be_visible() {
    let world = World::default();
    world.cloud.script_lag.set(5);
    let (_, report) = run(&world.engine(), Some(&edge_v1)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(two_seconds(&world.cloud), 5, "{:?}", world.cloud.slept.borrow());
}

#[test]
fn an_attach_waits_for_a_hostname_just_detached_to_be_free() {
    let world = World::default();
    world.cloud.detach_lag.set(3);
    let (_, report) = run(&world.engine(), Some(&edge_v1)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(two_seconds(&world.cloud), 3, "{:?}", world.cloud.slept.borrow());
}

#[test]
fn a_hostname_with_dns_records_of_its_own_is_refused_with_advice() {
    let world = World::default();
    world.cloud.dns.borrow_mut().insert("www.example.com".into(), "someone".into());
    let (_, report) = run(&world.engine(), Some(&edge_v1)).unwrap();
    let error = failure(&report, "domain");
    assert!(error.contains("has DNS records of its own"), "{error}");
    assert!(error.contains("delete them first") && error.contains("Route"), "{error}");
    assert!(world.cloud.domains.borrow().is_empty());
    assert_eq!(world.cloud.dns.borrow()["www.example.com"], "someone");
}

// ---- Zones

fn route_at(pattern: &'static str, zone: Option<&'static str>) -> impl Fn(&mut Stack) {
    move |stack: &mut Stack| {
        worker_only(stack);
        let api = stack.handle::<WorkerScript>("api");
        let route = Route::new(pattern, &api);
        stack.add(
            "route",
            match zone {
                Some(zone) => route.zone(zone),
                None => route,
            },
        );
    }
}

#[test]
fn a_route_or_a_hostname_outside_the_accounts_zones_fails_the_plan_and_names_no_zone() {
    let world = World::default();
    // `elsewhere.net` is a zone, of another account.
    let errors = refused(run(&world.engine(), Some(&route_at("api.elsewhere.net/*", None))));
    assert!(errors[0].contains("no zone on this account holds api.elsewhere.net"), "{errors:#?}");
    let errors = refused(run(&world.engine(), Some(&route_at("x.example.com/*", Some("b.net")))));
    assert!(errors[0].contains("no zone b.net on this account"), "{errors:#?}");
    let elsewhere = |stack: &mut Stack| {
        worker_only(stack);
        let api = stack.handle::<WorkerScript>("api");
        stack.add("domain", CustomDomain::new("www.elsewhere.net", &api));
    };
    let errors = refused(run(&world.engine(), Some(&elsewhere)));
    assert!(errors[0].contains("no zone on this account holds www.elsewhere.net"), "{errors:#?}");
    // No error names a zone the program did not, or any zone's id.
    let all = world.cloud.requests.borrow().join("\n");
    assert!(!all.contains("zone-net"), "nothing reached the other account's zone: {all}");
    assert!(world.cloud.shape().is_empty());
}

#[test]
fn a_pattern_or_a_hostname_cloudflare_would_refuse_fails_the_plan_before_any_request() {
    let world = World::default();
    let errors = refused(run(&world.engine(), Some(&route_at("api.*.example.com/*", None))));
    assert!(errors[0].contains("a wildcard only starts a host"), "{errors:#?}");
    let wildcard = |stack: &mut Stack| {
        worker_only(stack);
        let api = stack.handle::<WorkerScript>("api");
        stack.add("domain", CustomDomain::new("*.example.com", &api));
    };
    let errors = refused(run(&world.engine(), Some(&wildcard)));
    assert!(errors[0].contains("has a wildcard"), "{errors:#?}");
    assert_eq!(world.cloud.request_count(), 0);
}

#[test]
fn a_route_whose_host_falls_in_a_zone_under_its_own_is_refused_until_the_zone_is_named() {
    let world = World::default();
    assert!(
        run(&world.engine(), Some(&route_at("api.example.com/*", None))).unwrap().1.succeeded()
    );
    // `api.eu.example.com` is under `example.com`, where the route is, and in `eu.example.com`.
    let (plan, report) =
        run(&world.engine(), Some(&route_at("api.eu.example.com/*", None))).unwrap();
    assert_eq!(step(&plan, "route").action, Action::Update);
    let error = failure(&report, "route");
    assert!(error.contains("a route cannot move between zones"), "{error}");
    assert!(error.contains(".zone(\"eu.example.com\")"), "{error}");
    let shape = world.cloud.shape();
    assert!(shape.iter().any(|s| s.starts_with("route api.example.com/* in example.com")));

    let named = route_at("api.eu.example.com/*", Some("eu.example.com"));
    let (plan, report) = run(&world.engine(), Some(&named)).unwrap();
    assert_eq!(step(&plan, "route").action, Action::Replace { delete_first: false });
    assert!(report.succeeded(), "{report:#?}");
    let routes: Vec<String> =
        world.cloud.shape().into_iter().filter(|s| s.starts_with("route ")).collect();
    assert_eq!(routes, ["route api.eu.example.com/* in eu.example.com -> app-test-api"]);
}

// ---- Drift

fn verdicts(drift: &gesta_iac::Drift) -> Vec<(String, Verdict)> {
    drift.rows.iter().map(|r| (r.fqn.clone(), r.verdict.clone())).collect()
}

#[test]
fn a_read_after_each_deploy_equals_the_stored_attributes() {
    let world = World::default();
    for p in &EDGE[..3] {
        assert!(run(&world.engine(), program(p)).unwrap().1.succeeded());
        let before = world.cloud.request_count();
        let drift = world.drift();
        let verdicts = verdicts(&drift);
        assert_eq!(verdicts.len(), 4, "{drift}");
        assert!(verdicts.iter().all(|(_, v)| *v == Verdict::InSync), "{drift}");
        assert_eq!(drift.exit_code(), 0);
        let requests = world.cloud.requests.borrow()[before..].to_vec();
        assert!(requests.iter().all(|r| r.starts_with("GET ")), "{requests:#?}");
    }
}

/// A change made outside gesta after v1: where `drift` reports it, the paths it reports (none
/// for a resource that is gone), and the steps a refreshed deploy repairs it with.
struct Change {
    what: &'static str,
    fqn: &'static str,
    paths: &'static [&'static str],
    repair: &'static [(&'static str, Action)],
    make: fn(&Cloudflare),
}

const CHANGES: &[Change] = &[
    Change {
        what: "a renamed namespace",
        fqn: "cache",
        paths: &["title"],
        repair: &[("cache", Action::Update)],
        make: |cloud| {
            let id = cloud.kv_named("app-test-cache");
            cloud.kv.borrow_mut().get_mut(&id).unwrap().title = "renamed-by-hand".into();
        },
    },
    Change {
        what: "a deleted namespace",
        fqn: "cache",
        paths: &[],
        // The new namespace has a new id, which the Worker's binding follows.
        repair: &[("cache", Action::Create), ("api", Action::Update)],
        make: |cloud| cloud.kv.borrow_mut().clear(),
    },
    Change {
        // It takes nothing from anyone, so it is still the stage's to point back.
        what: "a route pointed at no Worker",
        fqn: "route",
        paths: &["script"],
        repair: &[("route", Action::Update)],
        make: |cloud| {
            let id = cloud.route_at("api.example.com/*").unwrap();
            cloud.routes.borrow_mut().get_mut(&id).unwrap().script = None;
        },
    },
    Change {
        what: "a route with another pattern",
        fqn: "route",
        paths: &["pattern"],
        repair: &[("route", Action::Update)],
        make: |cloud| {
            let id = cloud.route_at("api.example.com/*").unwrap();
            cloud.routes.borrow_mut().get_mut(&id).unwrap().pattern = "api.example.com/x/*".into();
        },
    },
    Change {
        what: "a deleted route",
        fqn: "route",
        paths: &[],
        repair: &[("route", Action::Create)],
        make: |cloud| cloud.routes.borrow_mut().clear(),
    },
    Change {
        what: "a detached hostname",
        fqn: "domain",
        paths: &[],
        repair: &[("domain", Action::Create)],
        make: |cloud| {
            cloud.domains.borrow_mut().clear();
            cloud.dns.borrow_mut().clear();
        },
    },
];

#[test]
fn every_change_made_outside_gesta_is_found_and_repaired_by_a_refreshed_deploy() {
    let (_, shapes) = reference_of(&EDGE);
    for change in CHANGES {
        let world = World::default();
        assert!(run(&world.engine(), Some(&edge_v1)).unwrap().1.succeeded());
        (change.make)(&world.cloud);

        let drift = world.drift();
        let verdicts = verdicts(&drift);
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

        // A deploy without --refresh trusts state and sees nothing to do.
        let (plan, _) = run(&world.engine(), Some(&edge_v1)).unwrap();
        assert!(!plan.has_changes(), "{}: {plan}", change.what);

        let (plan, report) = run_with(&world.engine(), Some(&edge_v1), REFRESH).unwrap();
        assert!(report.succeeded(), "{}: {report:#?}", change.what);
        let changed: Vec<(&str, Action)> = plan
            .steps()
            .iter()
            .filter(|s| s.action != Action::Noop)
            .map(|s| (s.fqn.as_str(), s.action))
            .collect();
        assert_eq!(changed, change.repair, "{}: {plan}", change.what);
        assert_eq!(world.drift().exit_code(), 0, "{} after the repair", change.what);
        let mut shape = world.cloud.shape();
        shape.retain(|s| !s.starts_with("script theirs"));
        assert_eq!(shape, shapes[0], "{} after the repair", change.what);
    }
}

/// Cloudflare deletes a Worker's routes and detaches its hostnames with it.
#[test]
fn a_worker_deleted_outside_gesta_takes_its_route_and_its_hostname_and_all_three_come_back() {
    let world = World::default();
    assert!(run(&world.engine(), Some(&edge_v1)).unwrap().1.succeeded());
    let before = world.cloud.shape();
    world.cloud.delete_script(&world.cloud.script_named("app-test-api"));
    assert!(world.cloud.routes.borrow().is_empty() && world.cloud.domains.borrow().is_empty());
    assert!(world.cloud.dns.borrow().is_empty(), "the hostname's DNS record goes too");

    let missing: Vec<String> = verdicts(&world.drift())
        .into_iter()
        .filter(|(_, verdict)| *verdict == Verdict::Missing)
        .map(|(fqn, _)| fqn)
        .collect();
    assert_eq!(missing, ["api", "domain", "route"]);

    let (plan, report) = run_with(&world.engine(), Some(&edge_v1), REFRESH).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    for fqn in ["api", "domain", "route"] {
        assert_eq!(step(&plan, fqn).action, Action::Create, "{plan}");
    }
    assert_eq!(world.cloud.shape(), before);
    assert_eq!(world.drift().exit_code(), 0);

    // Deleted again, then destroyed from a state that still names all three.
    world.cloud.delete_script(&world.cloud.script_named("app-test-api"));
    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(world.cloud.shape().is_empty(), "{:#?}", world.cloud.shape());
}

/// Point the stage's route and hostname at `theirs`, as someone with the dashboard would.
/// Cloudflare keeps both ids.
fn point_at_theirs(cloud: &Cloudflare) {
    let id = cloud.route_at("api.example.com/*").unwrap();
    cloud.routes.borrow_mut().get_mut(&id).unwrap().script = Some("theirs".into());
    let id = cloud.domain_at("www.example.com").unwrap();
    cloud.domains.borrow_mut().get_mut(&id).unwrap().service = "theirs".into();
}

const THEIRS: [&str; 2] = [
    "domain www.example.com in example.com -> theirs",
    "route api.example.com/* in example.com -> theirs",
];

fn pointing_at_theirs(cloud: &Cloudflare) -> Vec<String> {
    cloud.shape().into_iter().filter(|line| THEIRS.contains(&line.as_str())).collect()
}

#[test]
fn a_route_and_a_hostname_someone_pointed_at_another_worker_are_no_longer_the_stages() {
    let world = World::default();
    assert!(run(&world.engine(), Some(&edge_v1)).unwrap().1.succeeded());
    their_worker(&world.cloud);
    point_at_theirs(&world.cloud);

    let drift = world.drift();
    for fqn in ["domain", "route"] {
        let row = drift.rows.iter().find(|r| r.fqn == fqn).unwrap();
        assert_eq!(row.verdict, Verdict::NotOurs(Owner::Other("Worker theirs".into())), "{drift}");
    }
    let errors = refused(run_with(&world.engine(), Some(&edge_v1), REFRESH));
    assert_eq!(errors.len(), 2, "{errors:#?}");
    for error in &errors {
        assert!(error.contains("is no longer this stage's"), "{errors:#?}");
        assert!(error.contains("--adopt to take it back"), "{errors:#?}");
    }
    assert_eq!(pointing_at_theirs(&world.cloud), THEIRS, "a refused plan changes nothing");

    let both = PlanOptions { refresh: true, adopt: true };
    let (_, report) = run_with(&world.engine(), Some(&edge_v1), both).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(pointing_at_theirs(&world.cloud).is_empty(), "{:#?}", world.cloud.shape());
    assert_eq!(world.drift().exit_code(), 0);
}

#[test]
fn a_destroy_leaves_a_route_and_a_hostname_someone_pointed_at_another_worker() {
    let world = World::default();
    assert!(run(&world.engine(), Some(&edge_v1)).unwrap().1.succeeded());
    their_worker(&world.cloud);
    point_at_theirs(&world.cloud);

    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(pointing_at_theirs(&world.cloud), THEIRS);
    assert!(world.cloud.dns.borrow().contains_key("www.example.com"), "their DNS record stays");
}

/// What someone does to the account between two requests.
type Meddling = fn(&Cloudflare);

/// A delete reads before it deletes. What vanishes in between is already gone.
#[test]
fn a_route_or_a_hostname_that_vanishes_between_a_destroys_read_and_its_delete_is_gone() {
    let vanishing: [(&str, Meddling); 2] = [
        ("DELETE /zones/zone-com/workers/routes/", |cloud| cloud.routes.borrow_mut().clear()),
        ("DELETE /workers/domains/", |cloud| {
            cloud.domains.borrow_mut().clear();
            cloud.dns.borrow_mut().clear();
        }),
    ];
    for (request, vanish) in vanishing {
        let world = World::default();
        assert!(run(&world.engine(), Some(&edge_v1)).unwrap().1.succeeded());
        world.cloud.before(request, vanish);
        let (_, report) = run(&world.engine(), None).unwrap();
        assert!(report.succeeded(), "{request}: {report:#?}");
        assert!(world.cloud.shape().is_empty(), "{request}: {:#?}", world.cloud.shape());
    }
}

#[test]
fn a_destroy_after_an_interrupted_create_leaves_what_someone_else_put_under_the_name() {
    let (world, _) = with_worker();
    their_worker(&world.cloud);
    // The Worker never becomes visible: both creates give up, their rows left `creating`.
    world.cloud.script_lag.set(100);
    let (_, report) = run(&world.engine(), Some(&edge_v1)).unwrap();
    assert!(failure(&report, "route").contains("10019"), "{report:#?}");
    assert!(failure(&report, "domain").contains("10007"), "{report:#?}");
    world.cloud.script_lag.set(0);
    world.cloud.add_route("example.com", "api.example.com/*", Some("theirs"));
    world.cloud.add_domain("www.example.com", "theirs");

    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(
        world.cloud.shape()[..3],
        [
            "dns www.example.com (custom domain)",
            "domain www.example.com in example.com -> theirs",
            "route api.example.com/* in example.com -> theirs",
        ]
    );
}
