//! Worker settings belong to the Worker, not to a serving version.

mod support;

use gesta_iac::{Action, Plan, PlanOptions, Stack, StateStore, Verdict};
use gesta_iac_cloudflare::{Module, WorkerLogs, WorkerScript, WorkerTraces};
use pollster::FutureExt as _;
use serde_json::{Value as Json, json};
use support::*;

const REFRESH: PlanOptions = PlanOptions { refresh: true, adopt: false };
const ADOPT: PlanOptions = PlanOptions { refresh: false, adopt: true };

fn site() -> WorkerScript {
    WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01").name("site")
}

fn declare(worker: &WorkerScript) -> impl Fn(&mut Stack) + '_ {
    move |stack| {
        stack.add("site", worker.clone());
    }
}

fn deploy(world: &World, worker: &WorkerScript, options: PlanOptions) -> Plan {
    let (plan, report) = run_with(&world.engine(), Some(&declare(worker)), options).unwrap();
    assert!(report.succeeded());
    plan
}

fn settled(world: &World, worker: &WorkerScript) {
    let start = world.cloud.request_count();
    assert_eq!(world.drift().rows[0].verdict, Verdict::InSync);
    for options in [PlanOptions::default(), REFRESH] {
        assert!(!deploy(world, worker, options).has_changes());
    }
    assert!(world.cloud.requests.borrow()[start..].iter().all(|r| r.starts_with("GET ")));
}

fn remote(world: &World) -> Json {
    world.cloud.scripts.borrow()["site"].observability_fields.clone()
}

fn edit(world: &World, change: impl FnOnce(&mut Json)) {
    change(&mut world.cloud.scripts.borrow_mut().get_mut("site").unwrap().observability_fields);
}

#[test]
fn invalid_signal_declarations_fail_before_writes() {
    let world = World::default();
    for worker in [
        site().observability(false).logs(WorkerLogs::new(true)),
        site().observability(false).traces(WorkerTraces::new(true)),
        site().logs(WorkerLogs::new(true).sampling_rate(-0.01)),
        site().traces(WorkerTraces::new(true).sampling_rate(1.01)),
        site().traces(WorkerTraces::new(true).sampling_rate(f64::NAN)),
        site().logs(WorkerLogs::new(true).sampling_rate(f64::INFINITY)),
        site().logs(WorkerLogs::new(true).destinations(["https://example.invalid/"])),
    ] {
        assert!(run(&world.engine(), Some(&declare(&worker))).is_err());
    }
    assert!(world.cloud.requests.borrow().iter().all(|r| r.starts_with("GET ")));
}

#[test]
fn create_manages_declared_fields_and_compares_destinations_as_a_set() {
    let world = World::default();
    let worker = site()
        .logs(
            WorkerLogs::new(true)
                .sampling_rate(0.0)
                .persist(false)
                .invocation_logs(false)
                .destinations(["alpha", "beta"]),
        )
        .traces(WorkerTraces::new(true).sampling_rate(1.0).persist(true).destinations(["gamma"]));
    deploy(&world, &worker, PlanOptions::default());
    assert!(world.cloud.scripts.borrow()["site"].observability);
    let fields = remote(&world);
    assert_eq!(fields["logs"]["enabled"], true);
    assert_eq!(fields["logs"]["invocation_logs"], false);
    assert_eq!(fields["logs"]["persist"], false);
    assert_eq!(fields["logs"]["head_sampling_rate"].as_f64(), Some(0.0));
    assert_eq!(fields["logs"]["destinations"], json!(["alpha", "beta"]));
    assert_eq!(fields["traces"]["enabled"], true);
    assert_eq!(fields["traces"]["head_sampling_rate"].as_f64(), Some(1.0));
    assert_eq!(fields["traces"]["persist"], true);
    assert_eq!(fields["traces"]["destinations"], json!(["gamma"]));
    edit(&world, |f| f["logs"]["destinations"] = json!(["beta", "alpha"]));
    settled(&world, &worker);
}

#[test]
fn adoption_tag_repair_and_new_versions_leave_inherited_settings_alone() {
    let world = World::default();
    let outside = Script::exporting();
    let inherited = outside.observability_fields.clone();
    world.cloud.scripts.borrow_mut().insert("site".into(), outside);
    let worker = site();
    assert_eq!(deploy(&world, &worker, ADOPT).steps()[0].action, Action::Adopt);
    assert_eq!(remote(&world), inherited);
    settled(&world, &worker);

    world.cloud.scripts.borrow_mut().get_mut("site").unwrap().tags.push("manual".into());
    deploy(&world, &worker, REFRESH);
    assert!(!world.cloud.scripts.borrow()["site"].tags.iter().any(|t| t == "manual"));
    let before = world.cloud.scripts.borrow()["site"].number;
    let changed = worker.compatibility_flag("nodejs_compat");
    deploy(&world, &changed, PlanOptions::default());
    assert!(world.cloud.scripts.borrow()["site"].number > before);
    assert_eq!(world.cloud.observability_patches.get(), 0);
    assert_eq!(remote(&world), inherited);
    settled(&world, &changed);
}

#[test]
fn refresh_repairs_only_managed_drift_and_merges_the_latest_siblings() {
    let world = World::default();
    let worker = site().logs(WorkerLogs::new(true).sampling_rate(0.5));
    deploy(&world, &worker, PlanOptions::default());
    edit(&world, |f| {
        f["head_sampling_rate"] = json!(0.75);
        f["logs"]["invocation_logs"] = json!(false);
        f["logs"]["destinations"] = json!(["manual"]);
        f["traces"] = json!({"enabled": false, "persist": true, "destinations": ["archive"]});
    });
    settled(&world, &worker);
    let expected = remote(&world);
    edit(&world, |f| f["logs"]["head_sampling_rate"] = json!(0.125));
    let drift = world.drift();
    let Verdict::Drifted(changes) = &drift.rows[0].verdict else { panic!("missing managed drift") };
    assert_eq!(changes.len(), 1);
    assert!(changes[0].path.contains("logs"));
    assert!(!deploy(&world, &worker, PlanOptions::default()).has_changes());
    assert_eq!(deploy(&world, &worker, REFRESH).steps()[0].action, Action::Update);
    assert_eq!(remote(&world), expected);
    settled(&world, &worker);
}

#[test]
fn list_changes_are_visible_and_relinquishing_neither_clears_nor_disables() {
    let world = World::default();
    let initial = site().logs(WorkerLogs::new(true).destinations(["retired", "kept"]));
    deploy(&world, &initial, PlanOptions::default());
    let replaced = site().logs(WorkerLogs::new(true).destinations(["added", "kept"]));
    let plan = deploy(&world, &replaced, PlanOptions::default());
    let detail = details(&plan, "site").join("\n");
    assert!(
        detail.lines().any(|line| line.contains("logs")
            && line.contains("remove")
            && line.contains("retired"))
    );
    assert!(
        detail
            .lines()
            .any(|line| line.contains("logs") && line.contains("add") && line.contains("added"))
    );
    assert!(!detail.lines().any(|line| line.contains("remove") && line.contains("kept")));
    assert_eq!(remote(&world)["logs"]["destinations"], json!(["added", "kept"]));
    settled(&world, &replaced);

    let unmanaged = site();
    let before = world.cloud.observability_patches.get();
    deploy(&world, &unmanaged, PlanOptions::default());
    assert_eq!(world.cloud.observability_patches.get(), before);
    assert_eq!(remote(&world)["logs"]["enabled"], true);
    assert_eq!(remote(&world)["logs"]["destinations"], json!(["added", "kept"]));
    edit(&world, |f| f["logs"]["destinations"] = json!(["dashboard"]));
    settled(&world, &unmanaged);

    let cleared = site().logs(WorkerLogs::new(true).destinations([] as [&str; 0]));
    deploy(&world, &cleared, REFRESH);
    assert_eq!(remote(&world)["logs"]["destinations"], json!([]));
    assert_eq!(remote(&world)["logs"]["enabled"], true);
    settled(&world, &cleared);
}

#[test]
fn a_disable_recovers_from_both_sides_of_a_patch_without_losing_unmanaged_fields() {
    for when in [When::Before, When::After] {
        let world = World::default();
        let worker = site().traces(
            WorkerTraces::new(true).persist(false).sampling_rate(0.25).destinations(["kept"]),
        );
        deploy(&world, &worker, PlanOptions::default());
        let disabled = site().traces(WorkerTraces::new(false));
        world.cloud.fail_on("PATCH /workers/workers/", when);
        let (_, report) = run(&world.engine(), Some(&declare(&disabled))).unwrap();
        assert_eq!(remote(&world)["traces"]["enabled"], when == When::Before);
        if when == When::Before {
            assert!(!report.succeeded());
        }
        world.cloud.calm();
        edit(&world, |f| f["logs"] = json!({"enabled": true, "invocation_logs": false}));
        deploy(&world, &disabled, PlanOptions::default());
        let fields = remote(&world);
        assert_eq!(fields["logs"]["invocation_logs"], false);
        assert_eq!(fields["traces"]["enabled"], false);
        assert_eq!(fields["traces"]["destinations"], json!(["kept"]));
        assert_eq!(fields["traces"]["persist"], false);
        assert_eq!(fields["traces"]["head_sampling_rate"], 0.25);
        assert_eq!(world.cloud.observability_patches.get(), 1);
        settled(&world, &disabled);
    }
}

#[test]
fn enabling_either_switch_cannot_activate_an_unmanaged_destination() {
    for parent_off in [true, false] {
        let world = World::default();
        let mut outside = Script::exporting();
        if parent_off {
            outside.observability = false;
            outside.observability_fields = json!({"logs": {"destinations": ["outside-sink"]}});
        } else {
            outside.observability_fields["traces"]["enabled"] = json!(false);
        }
        let before = outside.observability_fields.clone();
        world.cloud.scripts.borrow_mut().insert("site".into(), outside);
        let worker = if parent_off { site() } else { site().traces(WorkerTraces::new(true)) };
        let result = run_with(&world.engine(), Some(&declare(&worker)), ADOPT);
        assert!(!result.is_ok_and(|(_, report)| report.succeeded()));
        assert!(world.cloud.requests.borrow().iter().all(|r| r.starts_with("GET ")));
        assert_eq!(remote(&world), before);
    }
}

#[test]
fn legacy_state_owns_only_the_parent_and_an_unreadable_object_cannot_be_replaced() {
    let world = World::default();
    let worker = site().logs(WorkerLogs::new(true).destinations(["inherited"]));
    deploy(&world, &worker, PlanOptions::default());
    let rows = world.store.list(&stage()).block_on().unwrap();
    let mut row: Json = serde_json::from_slice(&rows["site"]).unwrap();
    for key in ["props", "attrs"] {
        let object = row[key].as_object_mut().unwrap();
        object.remove("logs");
        object.remove("traces");
    }
    world.store.put(&stage(), "site", &serde_json::to_vec(&row).unwrap()).block_on().unwrap();
    edit(&world, |f| f["logs"]["destinations"] = json!(["new-sink"]));
    settled(&world, &site());
    let disabled = site().observability(false);
    let start = world.cloud.request_count();
    world.cloud.omit_observability.set(true);
    let result = run(&world.engine(), Some(&declare(&disabled)));
    assert!(!result.is_ok_and(|(_, report)| report.succeeded()));
    assert!(world.cloud.requests.borrow()[start..].iter().all(|r| r.starts_with("GET ")));
    world.cloud.omit_observability.set(false);
    deploy(&world, &disabled, PlanOptions::default());
    assert!(!world.cloud.scripts.borrow()["site"].observability);
    assert_eq!(remote(&world)["logs"]["destinations"], json!(["new-sink"]));
    settled(&world, &disabled);
}
