//! Durable Object class lifecycle against the fake account: renames, deletes and transfers, a
//! step a deploy, shown in the plan before anything is sent.

mod support;

use gesta_iac::{Action, Error, Plan, PlanOptions, Stack};
use gesta_iac_cloudflare::{ALIAS_MODULE, ClassRecord, Module, WorkerScript, WorkerScriptAttrs};
use serde_json::json;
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
Plan for default/app/test:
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
