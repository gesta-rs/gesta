//! Durable Object class lifecycle against the fake account: renames, deletes and transfers, a
//! step a deploy, shown in the plan before anything is sent.

mod support;

use gesta_core::{Manifest, RequiredBinding};
use gesta_iac::{Action, Error, Plan, PlanOptions, Stack};
use gesta_iac_cloudflare::{
    ALIAS_MODULE, Bundle, ClassRecord, DomainWorker, Module, WorkerScript, WorkerScriptAttrs,
};
use serde_json::{Value as Json, json};
use support::*;

/// Plans `program` without applying it.
fn plan_only(world: &World, program: &dyn Fn(&mut Stack)) -> Result<Plan, Error> {
    pollster::block_on(async {
        let engine = world.engine();
        let session = engine.open(&stage()).await?;
        let mut stack = session.stack().await;
        program(&mut stack);
        session.plan_with_options(&stack, &[], PlanOptions::default()).await
    })
}

/// The detail lines of the step for `fqn`.
fn details<'a>(plan: &'a Plan, fqn: &str) -> Vec<&'a str> {
    let step = plan.steps().iter().find(|s| s.fqn == fqn).unwrap();
    step.details.iter().map(|d| d.text.as_str()).collect()
}

fn action(plan: &Plan, fqn: &str) -> Action {
    plan.steps().iter().find(|s| s.fqn == fqn).unwrap().action
}

fn attrs(world: &World, fqn: &str) -> WorkerScriptAttrs {
    let rows = pollster::block_on(world.engine().read(&stage())).unwrap();
    let row = rows.into_iter().find(|r| r.fqn == fqn).unwrap();
    serde_json::from_value(row.attrs.unwrap()).unwrap()
}

fn script(world: &World, base_name: &str) -> Script {
    let name = world.cloud.script_named(base_name);
    world.cloud.scripts.borrow()[&name].clone()
}

fn writes_since(world: &World, sent: usize) -> Vec<String> {
    let requests = world.cloud.requests.borrow();
    requests[sent..].iter().filter(|r| !r.starts_with("GET ")).cloned().collect()
}

fn deploy(world: &World, program: &dyn Fn(&mut Stack)) -> Plan {
    let (plan, report) = run(&world.engine(), Some(program)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    plan
}

#[test]
fn an_aliased_rename_keeps_the_namespace_through_three_deploys_of_one_program() {
    let world = World::default();
    for p in &SCRIPT[..3] {
        run(&world.engine(), program(p)).unwrap();
    }
    let worker = world.cloud.script_named("app-test-worker");
    let second = world.cloud.namespace_of(&worker, "Second").unwrap();

    // The plan shows each step before anything is sent.
    let sent = world.cloud.request_count();
    let plan = plan_only(&world, &v4).unwrap();
    assert_eq!(
        details(&plan, "worker"),
        ["class Second → SecondV2: rename, step 1 of 3 (alias)", "class Third: new"]
    );
    assert!(writes_since(&world, sent).is_empty());
    let rendered = plan.to_string();
    assert!(
        rendered.contains("\n      class Second → SecondV2: rename, step 1 of 3 (alias)\n"),
        "{rendered}"
    );

    // 1: the code exports SecondV2 as Second too, and the binding names the old class.
    deploy(&world, &v4);
    let uploaded = script(&world, "app-test-worker");
    assert_eq!(uploaded.main, ALIAS_MODULE);
    assert!(
        uploaded.modules[ALIAS_MODULE]
            .contains("export { SecondV2 as Second } from \"./index.js\";")
    );
    assert!(uploaded.bindings.iter().any(|b| b["name"] == "SECOND" && b["class_name"] == "Second"));
    assert_eq!(world.cloud.namespace_of(&worker, "Second"), Some(second.clone()));

    // 2: renamed; the alias stays while the tombstone takes effect.
    let plan = deploy(&world, &v4);
    assert_eq!(details(&plan, "worker"), ["class Second → SecondV2: rename, step 2 of 3"]);
    let uploaded = script(&world, "app-test-worker");
    assert_eq!(uploaded.main, ALIAS_MODULE);
    assert_eq!(
        uploaded.exports["Second"],
        json!({ "type": "durable-object", "state": "renamed", "renamed_to": "SecondV2" })
    );
    assert!(
        uploaded.bindings.iter().any(|b| b["name"] == "SECOND" && b["class_name"] == "SecondV2")
    );
    assert_eq!(world.cloud.namespace_of(&worker, "SecondV2"), Some(second.clone()));

    // 3: the alias goes; Cloudflare reports the stale tombstone removable.
    let plan = deploy(&world, &v4);
    assert_eq!(
        details(&plan, "worker"),
        ["class Second → SecondV2: rename, step 3 of 3 (drop the alias)"]
    );
    let uploaded = script(&world, "app-test-worker");
    assert_eq!(uploaded.main, "index.js");
    assert!(!uploaded.modules.contains_key(ALIAS_MODULE));
    let recorded = attrs(&world, "worker");
    assert_eq!(
        recorded.class_records["Second"],
        ClassRecord::Renamed { to: "SecondV2".into(), removable: true }
    );
    assert!(recorded.aliases.is_empty());

    // Done: nothing to send, and the plan says the declaration can go.
    let sent = world.cloud.request_count();
    let plan = deploy(&world, &v4);
    assert_eq!(action(&plan, "worker"), Action::Noop);
    assert_eq!(
        details(&plan, "worker"),
        ["class Second → SecondV2: done; Cloudflare reports its tombstone removable, so its \
          declaration can go"]
    );
    assert!(writes_since(&world, sent).is_empty(), "{:?}", writes_since(&world, sent));
    assert_eq!(world.cloud.namespace_of(&worker, "SecondV2"), Some(second));
}

#[test]
fn a_class_delete_is_shown_as_deleting_data_and_a_protected_worker_refuses_it() {
    let world = World::default();
    for p in &SCRIPT[..6] {
        run(&world.engine(), program(p)).unwrap();
    }
    let worker = world.cloud.script_named("app-test-worker");
    assert!(world.cloud.namespace_of(&worker, "Third").is_some());

    let protected = |stack: &mut Stack| {
        v5(stack);
        let worker = stack.handle::<WorkerScript>("worker");
        stack.protect(&worker);
    };
    let sent = world.cloud.request_count();
    let errors = match plan_only(&world, &protected) {
        Err(Error::Invalid(errors)) => errors,
        other => panic!("expected a plan error, got {other:?}"),
    };
    assert!(
        errors.iter().any(|e| e.contains(
            "\"worker\" is protected, and its change deletes data \
                                          (class Third: delete, with its data)"
        )),
        "{errors:?}"
    );
    assert!(writes_since(&world, sent).is_empty());

    let plan = plan_only(&world, &v5).unwrap();
    let step = plan.steps().iter().find(|s| s.fqn == "worker").unwrap();
    assert!(
        step.details.iter().any(|d| d.destroys && d.text == "class Third: delete, with its data")
    );
    deploy(&world, &v5);
    assert_eq!(world.cloud.namespace_of(&worker, "Third"), None);
    assert_eq!(
        attrs(&world, "worker").class_records["Third"],
        ClassRecord::Deleted { removable: false }
    );
}

/// How far the Worker with class `A` (bound as `A`) is through renaming it to `B`.
#[derive(Clone, Copy)]
enum Renaming {
    /// `A`, before the rename.
    Before,
    /// `B`, with `rename_class("A", "B")` declared.
    Declared,
    /// `B`, the rename's declaration gone.
    Dropped,
}

fn renaming(phase: Renaming, var: &str) -> impl Fn(&mut Stack) {
    let var = var.to_owned();
    move |stack: &mut Stack| {
        let class = if matches!(phase, Renaming::Before) { "A" } else { "B" };
        let code = format!("export class {class} {{}}\nexport default {{}}\n");
        let script = WorkerScript::new(Module::text("index.js", code), "2026-11-01")
            .var("V", var.as_str())
            .durable_object(class, class);
        let script = match phase {
            Renaming::Declared => script.rename_class("A", "B"),
            Renaming::Before | Renaming::Dropped => script,
        };
        stack.add("w", script);
    }
}

#[test]
fn a_tombstone_is_sent_while_another_worker_binds_its_class_and_dropped_once_removable() {
    let world = World::default();
    deploy(&world, &renaming(Renaming::Before, "1"));
    let name = world.cloud.script_named("app-test-w");
    let mut other = Script::outside(&[]);
    other.bindings.push(json!({ "type": "durable_object_namespace", "name": "X", "class_name": "A", "script_name": name }));
    world.cloud.scripts.borrow_mut().insert("theirs".into(), other);

    let plan = deploy(&world, &renaming(Renaming::Declared, "1"));
    assert_eq!(details(&plan, "w"), ["class A → B: rename"]);
    assert_eq!(
        attrs(&world, "w").class_records["A"],
        ClassRecord::Renamed { to: "B".into(), removable: false }
    );

    // Still bound elsewhere: the next upload sends the tombstone again, and it stays, declared
    // or not.
    deploy(&world, &renaming(Renaming::Declared, "2"));
    assert!(script(&world, "app-test-w").exports.get("A").is_some());
    deploy(&world, &renaming(Renaming::Dropped, "3"));
    assert!(script(&world, "app-test-w").exports.get("A").is_some());
    assert!(!attrs(&world, "w").class_records["A"].removable());

    // Unbound: removable, and the upload after that leaves it out and forgets it.
    world.cloud.scripts.borrow_mut().remove("theirs");
    deploy(&world, &renaming(Renaming::Dropped, "4"));
    assert!(attrs(&world, "w").class_records["A"].removable());
    deploy(&world, &renaming(Renaming::Dropped, "5"));
    assert!(script(&world, "app-test-w").exports.get("A").is_none());
    assert!(attrs(&world, "w").class_records.is_empty());
}

/// `shop` expects `Widget` from `api`; with `receive` false it stops expecting it.
fn shop_expecting(receive: bool) -> impl Fn(&mut Stack) {
    move |stack: &mut Stack| {
        widget_at_api(stack);
        let api = stack.handle::<WorkerScript>("api");
        let shop = WorkerScript::new(
            Module::text("index.js", "export class Widget {}\nexport default {}\n"),
            "2026-11-01",
        );
        let shop =
            if receive { shop.receive_class("WIDGET", "Widget", &api) } else { shop.var("V", "x") };
        stack.add("shop", shop);
    }
}

#[test]
fn a_transfer_the_target_stops_expecting_is_cancelled() {
    let world = World::default();
    deploy(&world, &widget_at_api);
    let plan = deploy(&world, &shop_expecting(true));
    assert_eq!(details(&plan, "shop"), ["class Widget ← api: transfer, step 1 of 3 (expect it)"]);
    assert_eq!(world.cloud.namespaces.borrow().pending.len(), 1);
    assert!(script(&world, "app-test-shop").bindings.is_empty());

    let api = world.cloud.script_named("app-test-api");
    let plan = deploy(&world, &shop_expecting(false));
    assert_eq!(details(&plan, "shop"), [format!("class Widget: cancel the transfer from {api}")]);
    assert!(world.cloud.namespaces.borrow().pending.is_empty());
    assert!(attrs(&world, "shop").class_records.is_empty());
}

#[test]
fn a_transfer_waits_for_a_deployed_target_to_expect_it() {
    let world = World::default();
    // shop exists, but has never expected Widget.
    deploy(&world, &shop_expecting(false));
    let api = world.cloud.script_named("app-test-api");
    let widget = world.cloud.namespace_of(&api, "Widget").unwrap();

    let plan = deploy(&world, &widget_to_shop);
    assert_eq!(
        details(&plan, "api"),
        ["class Widget → shop: transfer waits for shop to expect it"]
    );
    assert_eq!(world.cloud.namespace_of(&api, "Widget"), Some(widget.clone()));
    assert_eq!(world.cloud.namespaces.borrow().pending.len(), 1);

    let plan = deploy(&world, &widget_to_shop);
    assert_eq!(details(&plan, "api"), ["class Widget → shop: transfer, step 2 of 3 (commit)"]);
    let shop = world.cloud.script_named("app-test-shop");
    assert_eq!(world.cloud.namespace_of(&shop, "Widget"), Some(widget));
}

#[test]
fn a_transfer_runs_a_step_a_deploy_and_a_repeated_commit_is_stale() {
    let world = World::default();
    deploy(&world, &widget_at_api);
    let api = world.cloud.script_named("app-test-api");
    let widget = world.cloud.namespace_of(&api, "Widget").unwrap();

    let plan = deploy(&world, &widget_to_shop);
    assert_eq!(
        details(&plan, "api"),
        ["class Widget → shop: transfer waits for shop to expect it"]
    );
    assert_eq!(details(&plan, "shop"), ["class Widget ← api: transfer, step 1 of 3 (expect it)"]);

    let plan = deploy(&world, &widget_to_shop);
    assert_eq!(
        plan.to_string(),
        "\
Plan for app/test:
  ~ update                     api   Cloudflare.WorkerScript
      class Widget → shop: transfer, step 2 of 3 (commit)
    no change                  shop  Cloudflare.WorkerScript
      class Widget ← api: transfer waits for api to commit
0 to create, 1 to update, 0 to replace, 0 to delete, 1 unchanged.
"
    );
    assert_eq!(details(&plan, "api"), ["class Widget → shop: transfer, step 2 of 3 (commit)"]);
    assert_eq!(details(&plan, "shop"), ["class Widget ← api: transfer waits for api to commit"]);
    assert_eq!(action(&plan, "shop"), Action::Noop);
    let shop = world.cloud.script_named("app-test-shop");
    assert_eq!(world.cloud.namespace_of(&shop, "Widget"), Some(widget.clone()));
    // api's own binding follows the class.
    let bound = script(&world, "app-test-api").bindings;
    assert_eq!(
        bound,
        [
            json!({ "type": "durable_object_namespace", "name": "WIDGET", "class_name": "Widget", "script_name": shop })
        ]
    );
    assert!(matches!(
        attrs(&world, "api").class_records["Widget"],
        ClassRecord::Transferred { committed: true, .. }
    ));

    let plan = deploy(&world, &widget_to_shop);
    assert_eq!(details(&plan, "shop"), ["class Widget ← api: transfer, step 3 of 3 (bind it)"]);
    assert!(script(&world, "app-test-shop").bindings.iter().any(|b| b["class_name"] == "Widget"));

    // Any later upload of api sends the tombstone again: stale, and the namespace stays.
    let again = |stack: &mut Stack| {
        let shop = stack.handle::<WorkerScript>("shop");
        let api = WorkerScript::new(
            Module::text("index.js", "export class Widget {}\nexport default {} // again\n"),
            "2026-11-01",
        )
        .durable_object("WIDGET", "Widget")
        .transfer_class("Widget", &shop);
        let api = stack.add("api", api);
        let receiver = WorkerScript::new(
            Module::text("index.js", "export class Widget {}\nexport default {}\n"),
            "2026-11-01",
        )
        .receive_class("WIDGET", "Widget", &api);
        stack.add("shop", receiver);
    };
    deploy(&world, &again);
    assert_eq!(world.cloud.namespace_of(&shop, "Widget"), Some(widget));
}

fn renamed_manifest() -> Manifest {
    Manifest {
        model: "Test".into(),
        class_name: "NewDomain".into(),
        binding: "DOMAIN".into(),
        wire_rev: 1,
        aggregates: Vec::new(),
        views: Vec::new(),
        policies: Vec::new(),
        projections: Vec::new(),
        bindings: Vec::<RequiredBinding>::new(),
        vault: None,
    }
}

fn bundle(class: &str) -> Bundle {
    let code = format!("class Be {{}}\nconst Je = {{}};\nexport{{Be as {class},Je as default}};");
    Bundle {
        main_module: "index.js".into(),
        modules: vec![Module::text("index.js", code)],
        exports: vec![class.to_owned()],
    }
}

#[test]
fn a_domain_worker_renamed_from_uploads_the_alias_and_points_its_binding_right_at_each_step() {
    let world = World::default();
    let mut old = renamed_manifest();
    old.class_name = "OldDomain".into();
    deploy(&world, &|stack: &mut Stack| {
        DomainWorker::from_bundle(old.clone(), bundle("OldDomain"))
            .secret("GESTA_TOKEN_KEY", token_key())
            .add(stack, "api");
    });
    let renamed = |stack: &mut Stack| {
        DomainWorker::from_bundle(renamed_manifest(), bundle("NewDomain"))
            .secret("GESTA_TOKEN_KEY", token_key())
            .renamed_from("OldDomain")
            .add(stack, "api");
    };
    let domain = |world: &World| -> Json {
        script(world, "app-test-api").bindings.into_iter().find(|b| b["name"] == "DOMAIN").unwrap()
    };

    let plan = deploy(&world, &renamed);
    assert_eq!(details(&plan, "api"), ["class OldDomain → NewDomain: rename, step 1 of 3 (alias)"]);
    assert_eq!(script(&world, "app-test-api").main, ALIAS_MODULE);
    assert_eq!(domain(&world)["class_name"], "OldDomain");

    deploy(&world, &renamed);
    assert_eq!(domain(&world)["class_name"], "NewDomain");
    deploy(&world, &renamed);
    assert_eq!(script(&world, "app-test-api").main, "index.js");
    assert_eq!(domain(&world)["class_name"], "NewDomain");
    let name = world.cloud.script_named("app-test-api");
    let namespace =
        world.cloud.namespaces.borrow().all.values().find(|n| n.script == name).cloned().unwrap();
    assert_eq!(
        (namespace.class.as_str(), namespace.born.ends_with(".OldDomain")),
        ("NewDomain", true)
    );
}

#[test]
fn a_domain_worker_received_from_expects_its_class_before_binding_it() {
    let world = World::default();
    let old = |stack: &mut Stack| {
        let code = "export class NewDomain {}\nexport default {}\n";
        let old = WorkerScript::new(Module::text("index.js", code), "2026-11-01")
            .durable_object("DOMAIN", "NewDomain");
        stack.add("old", old);
    };
    deploy(&world, &old);
    let moving = |stack: &mut Stack| {
        let api = stack.handle::<WorkerScript>("api");
        let code = "export class NewDomain {}\nexport default {}\n";
        let source = WorkerScript::new(Module::text("index.js", code), "2026-11-01")
            .durable_object("DOMAIN", "NewDomain")
            .transfer_class("NewDomain", &api);
        let source = stack.add("old", source);
        DomainWorker::from_bundle(renamed_manifest(), bundle("NewDomain"))
            .secret("GESTA_TOKEN_KEY", token_key())
            .received_from(&source)
            .add(stack, "api");
    };
    let plan = deploy(&world, &moving);
    assert_eq!(details(&plan, "api"), ["class NewDomain ← old: transfer, step 1 of 3 (expect it)"]);
    assert!(!script(&world, "app-test-api").bindings.iter().any(|b| b["name"] == "DOMAIN"));
    deploy(&world, &moving);
    deploy(&world, &moving);
    let api = world.cloud.script_named("app-test-api");
    assert!(world.cloud.namespace_of(&api, "NewDomain").is_some());
    assert!(script(&world, "app-test-api").bindings.iter().any(|b| b["name"] == "DOMAIN"));
}
