//! The Cloudflare providers against a fake account (see `support`): what they send, the order the
//! engine runs them in, and recovery from a failed request or a crash at any point.

mod support;

use gesta_core::bindings::{Binding, D1, Queue as QueueOf};
use gesta_core::{BindingKind, Manifest, Migration, RequiredBinding, VaultManifest};
use gesta_iac::{Action, Secret, Stack, StepResult};
use gesta_iac_cloudflare::{
    Api, Bundle, D1Database, DomainWorker, Hyperdrive, Module, Queue, QueueConsumer, R2Bucket,
    WorkerScript,
};
use pollster::FutureExt as _;
use support::*;

fn cleanups(report: &gesta_iac::Report) -> Vec<&str> {
    report
        .steps
        .iter()
        .filter(|s| matches!(s.action, Action::Cleanup { .. }) && s.result == StepResult::Done)
        .map(|s| s.fqn.as_str())
        .collect()
}

fn steps(plan: &gesta_iac::Plan) -> Vec<(&str, Action)> {
    plan.steps().iter().map(|s| (s.fqn.as_str(), s.action)).collect()
}

#[test]
fn a_stack_deploys_changes_and_destroys_in_a_safe_order() {
    let world = World::default();
    let (plan, report) = run(&world.engine(), Some(&v1)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(steps(&plan).iter().all(|(_, a)| *a == Action::Create));
    assert_eq!(report.outputs["url"], "https://app-test-worker-i0000006.acme.workers.dev");
    assert_eq!(
        world.cloud.shape(),
        [
            "consumer app-test-jobs <- app-test-worker {\"batch_size\":10}",
            "d1 app-test-db hint=None migrations=[\"0001_accounts.sql\"]",
            "namespace app-test-worker.Counter sqlite=true born app-test-worker.Counter",
            "queue app-test-jobs {\"delivery_delay\":0,\"delivery_paused\":false,\"message_retention_period\":345600}",
            "r2 app-test-archive objects=3",
            "script app-test-worker main=70b classes={\"Counter\"} bindings=[\"COUNTER->do Counter\", \
             \"DB->d1 app-test-db\", \"JOBS->queue app-test-jobs\", \"ARCHIVE->r2 app-test-archive\", \
             \"STORE_KEY->store-secret app-test-key\", \"GREETING=hello\", \"ACCESS:secret_text\"] \
             secrets={\"ACCESS\"} workers_dev=true tags=[\"gesta\", \"gesta:stack:app\", \
             \"gesta:stage:test\", \"gesta:fqn:worker\"]",
            "store app-test-store",
            "store-secret app-test-key in app-test-store scopes=[\"workers\"] value=first-store-value-0123 \
             comment=\"gesta app/test key\"",
        ]
    );

    // An unchanged redeploy plans nothing and sends nothing.
    let before = world.cloud.request_count();
    let (plan, _) = run(&world.engine(), Some(&v1)).unwrap();
    assert!(!plan.has_changes(), "{plan}");
    assert_eq!(world.cloud.request_count(), before);

    let (plan, report) = run(&world.engine(), Some(&v2)).unwrap();
    assert_eq!(
        steps(&plan),
        [
            ("archive", Action::Update),
            ("db", Action::Replace { delete_first: false }),
            ("jobs", Action::Update),
            ("store", Action::Noop),
            ("key", Action::Update),
            ("worker", Action::Update),
            ("consumer", Action::Update),
        ]
    );
    assert!(report.succeeded(), "{report:#?}");
    // The old database goes in the second phase, after the Worker stopped binding it.
    assert_eq!(cleanups(&report), ["db"]);
    let shape = world.cloud.shape();
    // The dropped secret was deleted (Cloudflare would have kept it), the new class declared, and
    // the old database deleted only once the Worker no longer bound it.
    assert!(
        shape
            .iter()
            .any(|s| s.contains("classes={\"Counter\", \"Second\"}") && s.contains("secrets={}")),
        "{shape:#?}"
    );
    assert_eq!(
        shape.iter().filter(|s| s.starts_with("d1 ")).collect::<Vec<_>>(),
        // The new database was migrated before the Worker moved to it.
        ["d1 app-test-db hint=Some(\"weur\") migrations=[\"0001_accounts.sql\"]"]
    );
    // The store secret's new value was written in place.
    assert!(
        shape.contains(
            &"store-secret app-test-key in app-test-store scopes=[\"workers\"] value=second-store-value-4567 \
              comment=\"gesta app/test key\""
                .to_owned()
        ),
        "{shape:#?}"
    );
    // The queue's settings changed in place; the one the props leave alone kept its value.
    assert!(
        shape.contains(
            &"queue app-test-jobs {\"delivery_delay\":30,\"delivery_paused\":false,\"message_retention_period\":86400}"
                .to_owned()
        ),
        "{shape:#?}"
    );

    let (plan, report) = run(&world.engine(), Some(&v3)).unwrap();
    assert_eq!(
        steps(&plan),
        [
            ("archive", Action::Noop),
            // A new migration: applied in place.
            ("db", Action::Update),
            ("jobs", Action::Replace { delete_first: false }),
            ("store", Action::Noop),
            ("key", Action::Replace { delete_first: false }),
            ("worker", Action::Update),
            // The new queue's id is unknown: the consumer plans the worst case...
            ("consumer", Action::Replace { delete_first: true }),
        ]
    );
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(cleanups(&report), ["consumer", "jobs", "key"]);
    // ...and, once it is known to be another queue, makes the new consumer before deleting the old.
    let consumer = report.steps.iter().find(|s| s.fqn == "consumer").unwrap();
    assert_eq!(consumer.action, Action::Replace { delete_first: false });
    let shape = world.cloud.shape();
    assert!(
        shape.contains(&"consumer jobs <- app-test-worker {\"batch_size\":5}".to_owned()),
        "{shape:#?}"
    );
    // The Worker binds the renamed secret, and the old one is gone.
    assert!(
        shape.iter().any(|s| s.contains("\"STORE_KEY->store-secret shared-key\"")),
        "{shape:#?}"
    );
    assert_eq!(
        shape.iter().filter(|s| s.starts_with("store-secret ")).collect::<Vec<_>>(),
        [
            "store-secret shared-key in app-test-store scopes=[\"workers\"] value=second-store-value-4567 \
             comment=\"gesta app/test key\""
        ]
    );
    // The new queue has its settings; the old one is gone.
    assert_eq!(
        shape.iter().filter(|s| s.starts_with("queue ")).collect::<Vec<_>>(),
        [
            "queue jobs {\"delivery_delay\":30,\"delivery_paused\":false,\"message_retention_period\":86400}"
        ],
    );
    assert!(
        shape.contains(
            &"d1 app-test-db hint=Some(\"weur\") migrations=[\"0001_accounts.sql\", \"0002_alerts.sql\"]"
                .to_owned()
        ),
        "{shape:#?}"
    );

    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(world.cloud.shape().is_empty(), "{:#?}", world.cloud.shape());
}

#[test]
fn every_failed_request_recovers_on_the_next_run() {
    every_failed_request_recovers_in(World::default);
}

#[test]
fn every_failed_request_recovers_on_the_next_run_sealed() {
    every_failed_request_recovers_in(World::sealed);
}

fn every_failed_request_recovers_in(new_world: fn() -> World) {
    let faulted = fault_sweep(&SCRIPT, new_world, Pacing::Exact);
    assert!(faulted.len() > 60, "{}", faulted.len());
    // Among them the settings sent after a queue's create: refused, the next run finds the new
    // queue by name with no attributes recorded, and must still send them.
    assert!(faulted.iter().any(|r| r.starts_with("PATCH /queues/")), "{faulted:#?}");
}

#[test]
fn a_class_transfer_recovers_from_every_failed_request() {
    let faulted = fault_sweep(&TRANSFER, World::default, Pacing::Paced);
    // Among them the namespace list read after the commit.
    assert!(faulted.iter().any(|r| r == "GET /workers/durable_objects/namespaces"), "{faulted:#?}");
}

#[test]
fn a_class_transfer_recovers_from_every_crash_point() {
    crash_sweep(&TRANSFER, World::default);
}

#[test]
fn a_hyperdrive_config_recovers_from_every_failed_request() {
    let faulted = fault_sweep(&POSTGRES, World::default, Pacing::Exact);
    // Among them the update that sends a new password, and the create a replace begins with.
    assert!(faulted.iter().any(|r| r.starts_with("PUT /hyperdrive/configs/")), "{faulted:#?}");
    assert!(faulted.iter().any(|r| r == "POST /hyperdrive/configs"), "{faulted:#?}");
}

#[test]
fn a_hyperdrive_config_recovers_from_every_crash_point() {
    let writes = crash_sweep(&POSTGRES, World::sealed);
    assert!(writes > 10, "{writes}");
}

#[test]
fn a_namespace_a_route_and_a_custom_domain_deploy_change_and_destroy() {
    let world = World::default();
    let (plan, report) = run(&world.engine(), Some(&edge_v1)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(steps(&plan).iter().all(|(_, a)| *a == Action::Create), "{plan}");
    assert_eq!(report.outputs["url"], "https://www.example.com");
    assert_eq!(
        world.cloud.shape(),
        [
            "dns www.example.com (custom domain)",
            "domain www.example.com in example.com -> app-test-api",
            "kv app-test-cache keys=2",
            "route api.example.com/* in example.com -> app-test-api",
            "script app-test-api main=17b classes={} bindings=[\"CACHE->kv app-test-cache\"] \
             secrets={} workers_dev=false tags=[\"gesta\", \"gesta:stack:app\", \
             \"gesta:stage:test\", \"gesta:fqn:api\"]",
        ]
    );
    // The zones were listed once, for the route and the custom domain alike.
    let requests = world.cloud.requests.borrow().clone();
    assert_eq!(requests.iter().filter(|r| *r == "GET /zones").count(), 2, "two pages, once");

    // An unchanged redeploy plans nothing and sends nothing.
    let before = world.cloud.request_count();
    let (plan, _) = run(&world.engine(), Some(&edge_v1)).unwrap();
    assert!(!plan.has_changes(), "{plan}");
    assert_eq!(world.cloud.request_count(), before);

    // The namespace's id, a key someone wrote, and the route's id: all kept by v2.
    let namespace = world.cloud.kv_named("app-test-cache");
    world.cloud.kv.borrow_mut().get_mut(&namespace).unwrap().keys.insert("session/1".into());
    let route = world.cloud.route_at("api.example.com/*").unwrap();
    let old_worker = world.cloud.script_named("app-test-api");

    let (plan, report) = run(&world.engine(), Some(&edge_v2)).unwrap();
    assert_eq!(
        steps(&plan),
        [
            // A rename: nothing replaces a namespace.
            ("cache", Action::Update),
            ("api", Action::Replace { delete_first: false }),
            // The new Worker's name is not known yet: an update either way.
            ("route", Action::Update),
            ("domain", Action::Update),
        ]
    );
    assert!(report.succeeded(), "{report:#?}");
    // The old Worker went last, once nothing pointed at it.
    assert_eq!(cleanups(&report), ["api"]);
    assert!(!world.cloud.scripts.borrow().contains_key(&old_worker));
    assert_eq!(
        world.cloud.shape(),
        [
            "dns www.example.com (custom domain)",
            "domain www.example.com in example.com -> edge-api",
            "kv edge-cache keys=3",
            "route api.example.com/v2/* in example.com -> edge-api",
            "script edge-api main=17b classes={} bindings=[\"CACHE->kv edge-cache\"] secrets={} \
             workers_dev=false tags=[\"gesta\", \"gesta:stack:app\", \"gesta:stage:test\", \
             \"gesta:fqn:api\"]",
        ]
    );
    assert_eq!(world.cloud.kv_named("edge-cache"), namespace, "renamed in place");
    assert_eq!(world.cloud.route_at("api.example.com/v2/*"), Some(route), "updated in place");

    let (plan, report) = run(&world.engine(), Some(&edge_v3)).unwrap();
    assert_eq!(
        steps(&plan),
        [
            ("cache", Action::Noop),
            ("api", Action::Noop),
            ("route", Action::Replace { delete_first: false }),
            ("domain", Action::Replace { delete_first: false }),
        ]
    );
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(cleanups(&report), ["domain", "route"]);
    assert_eq!(report.outputs["url"], "https://api.eu.example.com");
    let shape = world.cloud.shape();
    assert_eq!(
        shape[..4],
        [
            "dns api.eu.example.com (custom domain)",
            // The longest of the account's zones that holds the hostname.
            "domain api.eu.example.com in eu.example.com -> edge-api",
            "kv edge-cache keys=3",
            "route *.example.org/v1/* in example.org -> edge-api",
        ]
    );

    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(world.cloud.shape().is_empty(), "{:#?}", world.cloud.shape());
}

#[test]
fn a_namespace_a_route_and_a_custom_domain_recover_from_every_failed_request() {
    edge_recovers_from_every_failed_request_in(World::default);
}

#[test]
fn a_namespace_a_route_and_a_custom_domain_recover_from_every_failed_request_sealed() {
    edge_recovers_from_every_failed_request_in(World::sealed);
}

fn edge_recovers_from_every_failed_request_in(new_world: fn() -> World) {
    let faulted = fault_sweep(&EDGE, new_world, Pacing::Exact);
    let has = |prefix: &str| faulted.iter().any(|r| r.starts_with(prefix));
    // Among them each create, the rename, the updates that follow the new Worker, and each
    // delete, whose lost answer the next run meets as "not found".
    for request in [
        "POST /storage/kv/namespaces",
        "PUT /storage/kv/namespaces/",
        "DELETE /storage/kv/namespaces/",
        "GET /zones",
        "POST /zones/zone-com/workers/routes",
        "PUT /zones/zone-com/workers/routes/",
        "DELETE /zones/zone-com/workers/routes/",
        "POST /zones/zone-org/workers/routes",
        "PUT /workers/domains",
        "DELETE /workers/domains/",
    ] {
        assert!(has(request), "{request}: {faulted:#?}");
    }
}

#[test]
fn a_namespace_a_route_and_a_custom_domain_recover_from_every_crash_point() {
    let writes = crash_sweep(&EDGE, World::default);
    assert!(writes > 20, "{writes}");
}

#[test]
fn a_namespace_a_route_and_a_custom_domain_recover_from_every_crash_point_sealed() {
    crash_sweep(&EDGE, World::sealed);
}

/// How closely a faulted script must follow an unfaulted one.
#[derive(Clone, Copy, PartialEq)]
enum Pacing {
    /// Every step ends with the unfaulted shape of that step.
    Exact,
    /// Workers that pace each other through recorded references: a failed run keeps the steps
    /// that succeeded, so a later run may take the next one early. Every step ends with an
    /// unfaulted shape of that step or a later one, and the script with the unfaulted end.
    Paced,
}

/// Each request of each step of `script` failing, before and after it takes effect, then the
/// rest of the script, ending as `pacing` says. The requests faulted.
fn fault_sweep(script: &[Program], new_world: fn() -> World, pacing: Pacing) -> Vec<String> {
    let (counts, shapes) = reference_of(script);
    let mut runs = 0;
    let mut recovered_in_run = Vec::new();
    let mut faulted = Vec::new();
    let mut ahead = 0;
    let check = |shape: &Vec<String>, k: usize, what: &str| match pacing {
        Pacing::Exact => assert_eq!(*shape, shapes[k], "{what}"),
        Pacing::Paced => {
            assert!(shapes[k..].contains(shape), "{what}: {shape:#?}");
            if k + 1 == shapes.len() {
                assert_eq!(*shape, shapes[k], "{what}");
            }
        }
    };
    for (step, &count) in counts.iter().enumerate() {
        for at in 0..count {
            for when in [When::Before, When::After] {
                let world = new_world();
                for p in &script[..step] {
                    assert!(run(&world.engine(), program(p)).unwrap().1.succeeded());
                }
                let index = world.cloud.request_count() + at;
                world.cloud.fail(index, when);
                let outcome = run(&world.engine(), program(&script[step]));
                world.cloud.calm();
                let request = world.cloud.requests.borrow()[index].clone();
                faulted.push(request.clone());
                let succeeded = match outcome {
                    Ok((_, report)) => report.succeeded(),
                    // A plan reads before it creates: only a read can fail it, and nothing but
                    // another resource's read is sent after it.
                    Err(e) => {
                        assert!(request.starts_with("GET "), "{request} failed the plan: {e:?}");
                        let later = world.cloud.requests.borrow()[index..].to_vec();
                        assert!(later.iter().all(|r| r.starts_with("GET ")), "{later:#?}");
                        false
                    }
                };
                if succeeded {
                    // The provider recovered within the run (a lost answer to a create, found
                    // again by name): the account must already be right.
                    recovered_in_run.push(format!("step {step} {request} ({when:?})"));
                    let what = format!("step {step}, {request} failing ({when:?})");
                    check(&world.cloud.shape(), step, &what);
                }
                // The interrupted step again (a no-op if it recovered), then the rest.
                for (k, p) in script.iter().enumerate().skip(step) {
                    let (_, report) = run(&world.engine(), program(p)).unwrap();
                    assert!(
                        report.succeeded(),
                        "step {k} after request {at} of step {step} failed ({when:?}): {report:#?}"
                    );
                    let shape = world.cloud.shape();
                    let what =
                        format!("step {k} after request {at} of step {step} failed ({when:?})");
                    check(&shape, k, &what);
                    ahead += usize::from(shape != shapes[k]);
                }
                runs += 1;
            }
        }
    }
    // Every request of every step, failing before and after it took effect.
    assert_eq!(runs, 2 * counts.iter().sum::<usize>());
    // Only lost answers recover in the run; a refused request always fails it.
    assert!(recovered_in_run.iter().all(|r| r.ends_with("(After)")), "{recovered_in_run:#?}");
    println!(
        "{runs} faulted runs, {ahead} steps ahead; recovered within the run: {recovered_in_run:#?}"
    );
    faulted
}

#[test]
fn every_crash_point_recovers() {
    every_crash_point_recovers_in(World::default);
}

/// The same over a sealed store: the first write also seals the stage.
#[test]
fn every_crash_point_recovers_sealed() {
    every_crash_point_recovers_in(World::sealed);
}

fn every_crash_point_recovers_in(new_world: fn() -> World) {
    let writes = crash_sweep(&SCRIPT, new_world);
    assert!(writes > 20, "{writes}");
}

/// The state store crashing at each write of `script`, then a restart: every step ends with the
/// shape of an uncrashed run. The number of writes.
fn crash_sweep(script: &[Program], new_world: fn() -> World) -> usize {
    let (_, shapes) = reference_of(script);
    let writes = {
        let world = new_world();
        let crashing = Crashing::after(&world.store, usize::MAX);
        let api = world.api();
        let engine = world.engine_on(&crashing, &api);
        for p in script {
            assert!(run(&engine, program(p)).unwrap().1.succeeded());
        }
        usize::MAX - crashing.writes_left()
    };
    for crash_at in 0..writes {
        let world = new_world();
        let crashing = Crashing::after(&world.store, crash_at);
        let api = world.api();
        let engine = world.engine_on(&crashing, &api);
        let mut step = 0;
        while step < script.len() {
            match run(&engine, program(&script[step])) {
                Ok((_, report)) => {
                    assert!(report.succeeded(), "{report:#?}");
                    step += 1;
                }
                Err(_) => break,
            }
        }
        assert!(step < script.len(), "write {crash_at} never crashed");
        // Restart: the interrupted step again, then the rest.
        for (k, p) in script.iter().enumerate().skip(step) {
            let (_, report) = run(&world.engine(), program(p)).unwrap();
            assert!(report.succeeded(), "step {k} after a crash at write {crash_at}: {report:#?}");
            assert_eq!(
                world.cloud.shape(),
                shapes[k],
                "step {k} after a crash at write {crash_at}"
            );
        }
    }
    println!("{writes} crash points");
    writes
}

#[test]
fn throttled_requests_are_retried_after_the_hinted_delay() {
    let world = World::default();
    world.cloud.throttle.set(2);
    let api = Api::new(Fake(world.cloud.clone()));
    let (_, report) = run(&world.engine_on(&world.store, &api), Some(&v1)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    // Two waits for the hinted second, and one for the new store secret to become active.
    let slept = world.cloud.slept.borrow();
    let hinted = slept.iter().filter(|d| **d == std::time::Duration::from_secs(1)).count();
    assert_eq!(hinted, 2, "{slept:?}");
    assert!(slept.iter().all(|d| d.as_millis() == 1000 || d.as_millis() == 500), "{slept:?}");
}

#[test]
fn dropping_a_durable_object_class_is_refused_before_anything_is_sent() {
    let world = World::default();
    run(&world.engine(), Some(&v1)).unwrap();
    let before = world.cloud.shape();
    let without = |stack: &mut Stack| {
        let archive = stack.add("archive", R2Bucket::default());
        let db = stack.add("db", D1Database::default());
        let jobs = stack.add("jobs", Queue::default());
        let key = store_key(stack, "first-store-value-0123", None);
        let mut script = worker("v1", &archive, &db, &jobs, &key);
        script.durable_object_classes.clear();
        script.bindings.retain(|b| b.name() != "COUNTER");
        let script = stack
            .add("worker", script.secret("ACCESS", Secret::new("ACCESS", "first-key-0123456789")));
        stack.add("consumer", QueueConsumer::new(&jobs, &script).settings(batch(10)));
    };
    let sent = world.cloud.request_count();
    let errors = match run(&world.engine(), Some(&without)) {
        Err(gesta_iac::Error::Invalid(errors)) => errors,
        other => panic!("expected a plan error, got {other:?}"),
    };
    assert!(
        errors.iter().any(|e| e.contains("removing Durable Object class Counter")
            && e.contains("would delete its data")
            && e.contains("delete_class")),
        "{errors:?}"
    );
    let writes = world.cloud.requests.borrow()[sent..]
        .iter()
        .filter(|r| !r.starts_with("GET "))
        .cloned()
        .collect::<Vec<_>>();
    assert!(writes.is_empty(), "{writes:?}");
    assert_eq!(world.cloud.shape(), before);
}

fn manifest() -> Manifest {
    Manifest {
        model: "Test".into(),
        class_name: "TestDomain".into(),
        binding: "DOMAIN".into(),
        wire_rev: 1,
        aggregates: Vec::new(),
        views: Vec::new(),
        policies: Vec::new(),
        projections: vec!["Ledger".into()],
        bindings: vec![RequiredBinding {
            name: "LEDGER".into(),
            kind: BindingKind::D1,
            used_by: vec!["projection Ledger".into()],
        }],
        vault: None,
    }
}

const LEDGER: Binding<D1> = Binding::new("LEDGER");

/// A model that seals under `VAULT_ROOT`, keeping `older` roots for what they wrapped.
fn vault_manifest(older: &[&str]) -> Manifest {
    let names = std::iter::once("VAULT_ROOT").chain(older.iter().copied());
    Manifest {
        projections: Vec::new(),
        bindings: names
            .map(|name| RequiredBinding {
                name: name.into(),
                kind: BindingKind::StoreSecret,
                used_by: vec!["the vault".into()],
            })
            .collect(),
        vault: Some(VaultManifest {
            root: "VAULT_ROOT".into(),
            older: older.iter().map(|name| name.to_string()).collect(),
        }),
        ..manifest()
    }
}

const ROOT_A: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROOT_B: &str = "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB";

#[test]
fn a_domain_without_a_vault_needs_a_signer_and_can_retire_an_older_key() {
    let dir = BuildDir::new("signed as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let program = |active: Option<&'static str>, older: Option<&'static str>| {
        let bundle = bundle.clone();
        move |stack: &mut Stack| {
            let ledger = stack.add("ledger", D1Database::default());
            let mut worker =
                DomainWorker::from_bundle(manifest(), bundle.clone()).d1(LEDGER, &ledger);
            if let Some(key) = active {
                worker = worker.secret("GESTA_TOKEN_KEY", Secret::new("ACTIVE", key));
            }
            if let Some(keys) = older {
                worker = worker.secret("GESTA_TOKEN_OLDER", Secret::new("OLDER", keys));
            }
            worker.add(stack, "api");
        }
    };
    for (active, older, binding) in [
        (None, Some(TOKEN_KEY), "GESTA_TOKEN_KEY"),
        (Some("too-short"), None, "GESTA_TOKEN_KEY"),
        // Non-canonical trailing bits in a 32-byte key.
        (Some("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB"), None, "GESTA_TOKEN_KEY"),
        (Some(TOKEN_KEY), Some(TOKEN_KEY), "GESTA_TOKEN_OLDER"),
        (Some(TOKEN_KEY), Some("invalid"), "GESTA_TOKEN_OLDER"),
    ] {
        let error = run(&world.engine(), Some(&program(active, older))).unwrap_err().to_string();
        assert!(error.contains(binding), "{error}");
        assert!(!error.contains(TOKEN_KEY) && !error.contains(ROOT_B));
    }
    assert!(world.cloud.shape().is_empty());

    let older = concat!(
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA,",
        "lqji9ALgBg5kuWfHO6py1qV5ZtrRMGV29qytcvhQVtI"
    );
    let (plan, report) =
        run(&world.engine(), Some(&program(Some(TOKEN_KEY), Some(older)))).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let shown = format!("{plan} {report:?}");
    assert!(!shown.contains(TOKEN_KEY) && !shown.contains(ROOT_A));
    let secrets = || world.cloud.scripts.borrow().values().next().unwrap().secrets.clone();
    assert!(secrets().contains("GESTA_TOKEN_OLDER"));
    let (_, report) = run(&world.engine(), Some(&program(Some(TOKEN_KEY), None))).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(secrets().contains("GESTA_TOKEN_KEY") && !secrets().contains("GESTA_TOKEN_OLDER"));
}

#[test]
fn a_signing_key_cannot_be_plain_text_or_reuse_a_vault_root() {
    let dir = BuildDir::new("independent as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    for plain in [true, false] {
        let program = |stack: &mut Stack| {
            let worker = DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone())
                .secret("VAULT_ROOT", Secret::new("VAULT_ROOT", ROOT_A));
            let worker = if plain {
                worker.var("GESTA_TOKEN_KEY", TOKEN_KEY)
            } else {
                worker.secret("GESTA_TOKEN_KEY", Secret::new("OTHER_NAME", ROOT_A))
            };
            worker.add(stack, "api");
        };
        let error = run(&world.engine(), Some(&program)).unwrap_err().to_string();
        assert!(error.contains("GESTA_TOKEN_KEY"), "{error}");
        assert!(!error.contains(TOKEN_KEY) && !error.contains(ROOT_A));
    }
    assert!(world.cloud.shape().is_empty());
}

#[test]
fn a_store_secret_cannot_supply_the_signer_or_share_its_value_with_a_signing_key() {
    let dir = BuildDir::new("stored as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    for as_root in [false, true] {
        let program = |stack: &mut Stack| {
            let store = stack.add("store", gesta_iac_cloudflare::SecretsStore::default());
            let stored =
                stack.add("key", gesta_iac_cloudflare::StoreSecret::new(&store, token_key()));
            let worker = DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone());
            let worker = if as_root {
                worker
                    .store_secret("VAULT_ROOT", &stored)
                    .secret("GESTA_TOKEN_KEY", Secret::new("ACTIVE", ROOT_A))
                    .secret("GESTA_TOKEN_OLDER", token_key())
            } else {
                worker
                    .secret("VAULT_ROOT", Secret::new("ROOT", ROOT_A))
                    .store_secret("GESTA_TOKEN_KEY", &stored)
            };
            worker.add(stack, "api");
        };
        let error = run(&world.engine(), Some(&program)).unwrap_err().to_string();
        assert!(error.contains("GESTA_TOKEN_KEY"), "{error}");
        assert!(!error.contains(TOKEN_KEY));
    }
    assert!(world.cloud.shape().is_empty());
}

#[test]
fn a_vault_root_is_bound_as_a_worker_secret_or_refused_at_plan_time() {
    let dir = BuildDir::new("bound as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let unbound = |stack: &mut Stack| {
        DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone())
            .secret("GESTA_TOKEN_KEY", token_key())
            .add(stack, "api");
    };
    let error = run(&world.engine(), Some(&unbound)).unwrap_err().to_string();
    assert!(
        error.contains(
            "needs Secrets Store secret binding VAULT_ROOT (the vault); bind it with .secret(..) \
             or .store_secret(..)"
        ),
        "{error}"
    );
    let bound = |stack: &mut Stack| {
        DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone())
            .secret("VAULT_ROOT", Secret::new("VAULT_ROOT", ROOT_A))
            .secret("GESTA_TOKEN_KEY", token_key())
            .add(stack, "api");
    };
    let (_, report) = run(&world.engine(), Some(&bound)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
}

#[test]
fn a_new_vault_root_is_refused_unless_the_old_one_stays_bound_as_an_older_root() {
    let dir = BuildDir::new("rotated as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let roots = |older: &'static [&'static str], bound: &'static [(&'static str, &'static str)]| {
        let bundle = bundle.clone();
        move |stack: &mut Stack| {
            let mut worker = DomainWorker::from_bundle(vault_manifest(older), bundle.clone())
                .secret("GESTA_TOKEN_KEY", token_key());
            for (name, value) in bound {
                worker = worker.secret(*name, Secret::new(*name, *value));
            }
            worker.add(stack, "api");
        }
    };
    let (_, report) = run(&world.engine(), Some(&roots(&[], &[("VAULT_ROOT", ROOT_A)]))).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let first = world.cloud.scripts.borrow().values().next().unwrap().clone();

    // The root's value replaced outright: every key it wrapped would stop unwrapping.
    let error =
        run(&world.engine(), Some(&roots(&[], &[("VAULT_ROOT", ROOT_B)]))).unwrap_err().to_string();
    assert!(error.contains("the vault's root VAULT_ROOT changed"), "{error}");
    assert!(error.contains("bind its old value as an older root"), "{error}");
    // Nor may the old value move to an older root the model does not declare.
    let error =
        run(&world.engine(), Some(&roots(&[], &[("VAULT_ROOT", ROOT_B), ("UNDECLARED", ROOT_A)])))
            .unwrap_err()
            .to_string();
    assert!(error.contains("the vault's root VAULT_ROOT changed"), "{error}");
    assert_eq!(world.cloud.scripts.borrow().values().next().unwrap().etag, first.etag);

    // Kept as an older root, the new root is an update.
    let rotated = roots(&["VAULT_ROOT_1"], &[("VAULT_ROOT", ROOT_B), ("VAULT_ROOT_1", ROOT_A)]);
    let (_, report) = run(&world.engine(), Some(&rotated)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_ne!(world.cloud.scripts.borrow().values().next().unwrap().etag, first.etag);
}

/// The version that leaves an older root out drops it, so the live check comes before that
/// upload, and again before every retry of it.
#[test]
fn retiring_a_root_needs_a_live_check_before_the_upload_that_drops_it() {
    use serde_json::json;
    let dir = BuildDir::new("retirement as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let api = world.api();
    api.set_admin_key(Secret::new("admin", "fake-admin"));
    let engine = world.engine_on(&world.store, &api);
    let worker = |older: &[&str]| {
        DomainWorker::from_bundle(vault_manifest(older), bundle.clone())
            .workers_dev(true)
            .secret("GESTA_TOKEN_KEY", token_key())
            .secret("VAULT_ROOT", Secret::new("VAULT_ROOT", ROOT_A))
    };
    let both = |stack: &mut Stack| {
        worker(&["OLD"]).secret("OLD", Secret::new("OLD", ROOT_B)).add(stack, "api");
    };
    assert!(run(&engine, Some(&both)).unwrap().1.succeeded());
    let name = world.cloud.script_named("app-test-api");
    let deployed = || world.cloud.scripts.borrow()[&name].clone();
    let initial = deployed();
    let binding =
        |name: &str| initial.bindings.iter().find(|b| b["name"] == name).unwrap()["text"].clone();
    assert_eq!(binding("GESTA_VAULT_FRESH"), "1");
    let namespace = binding("GESTA_VAULT_NAMESPACE");
    let unpinned = |stack: &mut Stack| {
        worker(&[]).add(stack, "api");
    };
    assert!(run(&engine, Some(&unpinned)).unwrap_err().to_string().contains("retire_roots"));
    let target = "ab92136dd6eabb84"; // Root id of 32 zero bytes.
    let retire = |stack: &mut Stack| {
        worker(&[]).retire_roots("switch", 1, target).add(stack, "api");
    };
    let complete = json!({
        "namespace": namespace, "model": "Test", "run": "switch", "epoch": 1,
        "active": target, "source": "aaaaaaaaaaaaaaaa", "target": target,
        "roots": {"VAULT_ROOT": target, "OLD": "aaaaaaaaaaaaaaaa"},
        "advanced": 64, "scanned": 64, "complete": true, "inventory_unverified": false,
    });
    let answer = |status| world.cloud.rotations.borrow_mut().push_back(status);
    for (field, wrong) in [
        ("namespace", json!("restored")),
        ("model", json!("other")),
        ("run", json!("previous")),
        ("epoch", json!(2)),
        ("inventory_unverified", json!(true)),
        ("complete", json!(false)),
        ("target", json!("aaaaaaaaaaaaaaaa")),
        ("active", json!("aaaaaaaaaaaaaaaa")),
        ("scanned", json!(63)),
        ("failure", json!("missing_root")),
    ] {
        let mut status = complete.clone();
        status[field] = wrong;
        answer(status);
        assert!(!run(&engine, Some(&retire)).unwrap().1.succeeded(), "{field}");
        assert_eq!(deployed().etag, initial.etag);
        assert!(deployed().secrets.contains("OLD"));
    }
    // With no answer at all, nothing is uploaded either.
    assert!(!run(&engine, Some(&retire)).unwrap().1.succeeded());
    assert_eq!(deployed().etag, initial.etag);
    assert!(deployed().secrets.contains("OLD"));
    // Lose the upload's answer: the version is live and the root is gone with it. The resume
    // uploads again only after a fresh check.
    answer(complete.clone());
    world.cloud.fail_on("POST /workers/workers/", When::After);
    assert!(!run(&engine, Some(&retire)).unwrap().1.succeeded());
    world.cloud.calm();
    let interrupted = deployed();
    assert_ne!(interrupted.etag, initial.etag);
    assert!(!interrupted.secrets.contains("OLD"));
    let mut stale = complete.clone();
    stale["epoch"] = json!(2);
    answer(stale);
    assert!(!run(&engine, Some(&retire)).unwrap().1.succeeded());
    assert_eq!(deployed().etag, interrupted.etag);
    answer(complete);
    let (_, report) = run(&engine, Some(&retire)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_ne!(deployed().etag, interrupted.etag);
    assert!(!deployed().secrets.contains("OLD"));
    assert!(world.cloud.rotations.borrow().is_empty(), "one check for each upload");
    assert!(run(&engine, Some(&both)).unwrap().1.succeeded());
    assert!(run(&engine, Some(&retire)).unwrap_err().to_string().contains("stale"));

    // A restored copy needs its own inventory even when it contains a complete coordinator.
    world.cloud.namespaces.borrow_mut().drop_script(&name);
    world.cloud.add_namespace(&name, "TestDomain");
    let restored = |stack: &mut Stack| {
        worker(&["OLD"])
            .secret("OLD", Secret::new("OLD", ROOT_B))
            .var("RESTORED", "1")
            .add(stack, "api");
    };
    assert!(run(&engine, Some(&restored)).unwrap().1.succeeded());
    let restored = deployed();
    assert!(!restored.bindings.iter().any(|b| b["name"] == "GESTA_VAULT_FRESH"));
    let generation =
        restored.bindings.iter().find(|b| b["name"] == "GESTA_VAULT_NAMESPACE").unwrap();
    assert_ne!(generation["text"], namespace);
}

/// A first deploy that stops between making the Worker and its first version leaves a Worker
/// with no code. The resume's upload is still the vault's first: its coverage is fresh.
#[test]
fn a_vault_is_fresh_when_its_first_upload_follows_an_interrupted_create() {
    let dir = BuildDir::new("fresh as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let vaulted = |stack: &mut Stack| {
        DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone())
            .workers_dev(true)
            .secret("GESTA_TOKEN_KEY", token_key())
            .secret("VAULT_ROOT", Secret::new("VAULT_ROOT", ROOT_A))
            .add(stack, "api");
    };
    let text = |script: &Script, name: &str| {
        script.bindings.iter().find(|b| b["name"] == name).map(|b| b["text"].clone())
    };
    let calm = World::default();
    assert!(run(&calm.engine(), Some(&vaulted)).unwrap().1.succeeded());
    let calm_name = calm.cloud.script_named("app-test-api");
    let expected = calm.cloud.scripts.borrow()[&calm_name].clone();
    assert_eq!(text(&expected, "GESTA_VAULT_FRESH"), Some("1".into()));

    let world = World::default();
    world.cloud.fail_on("POST /workers/workers/", When::Before);
    assert!(!run(&world.engine(), Some(&vaulted)).unwrap().1.succeeded());
    world.cloud.calm();
    let name = world.cloud.script_named("app-test-api");
    assert_eq!(world.cloud.scripts.borrow()[&name].version, None);
    let (_, report) = run(&world.engine(), Some(&vaulted)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let deployed = world.cloud.scripts.borrow()[&name].clone();
    assert_eq!(text(&deployed, "GESTA_VAULT_FRESH"), Some("1".into()));
    assert_eq!(text(&deployed, "GESTA_VAULT_NAMESPACE"), text(&expected, "GESTA_VAULT_NAMESPACE"));
}

#[test]
fn a_secrets_store_vault_root_cannot_be_rotated_in_place() {
    use gesta_iac_cloudflare::{SecretsStore, StoreSecret};
    let dir = BuildDir::new("immutable as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let program = |value: &'static str, immutable: bool| {
        let bundle = bundle.clone();
        move |stack: &mut Stack| {
            let store = stack.add("store", SecretsStore::default());
            let key = StoreSecret::new(&store, Secret::new("ROOT", value));
            let root = stack.add("root", if immutable { key.immutable() } else { key });
            DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone())
                .secret("GESTA_TOKEN_KEY", token_key())
                .store_secret("VAULT_ROOT", &root)
                .add(stack, "api");
        }
    };
    let mutable = run(&world.engine(), Some(&program(ROOT_A, false))).unwrap_err();
    assert!(mutable.to_string().contains("StoreSecret::immutable"));
    let (_, report) = run(&world.engine(), Some(&program(ROOT_A, true))).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let error = run(&world.engine(), Some(&program(ROOT_B, true))).unwrap_err();
    assert!(error.to_string().contains("immutable store secret"));
    assert_eq!(world.cloud.store_secrets.borrow().values().next().unwrap().value, ROOT_A);
}

const LEDGER_AS_QUEUE: Binding<QueueOf<String>> = Binding::new("LEDGER");

/// A fake worker-build output directory, removed when dropped.
struct BuildDir(std::path::PathBuf);

impl BuildDir {
    /// A build directory of its own, even when tests running at once export the same names: each
    /// removes its directory when dropped.
    fn new(exports: &str) -> Self {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("gesta-bundle-{}-{n}-{exports}", std::process::id()));
        std::fs::create_dir_all(dir.join("worker")).unwrap();
        std::fs::write(
            dir.join("index.js"),
            format!("import source w from\"./index_bg.wasm\";export{{{exports}}};"),
        )
        .unwrap();
        std::fs::write(dir.join("index_bg.wasm"), b"\0asm").unwrap();
        std::fs::write(dir.join("package.json"), "{}").unwrap();
        std::fs::write(dir.join("worker/shim.mjs"), "export * from '../index.js'").unwrap();
        Self(dir)
    }
}

impl Drop for BuildDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A model projecting into Postgres needs its Hyperdrive config bound under the projection's
/// binding: refused at plan time without it, or with another kind under that name.
#[test]
fn a_domain_worker_needs_a_hyperdrive_config_for_the_models_postgres_projections() {
    let dir = BuildDir::new("a as TestDomain,b as default");
    let bundle = Bundle::read(&dir.0).unwrap();
    let manifest = || Manifest {
        bindings: vec![RequiredBinding {
            name: "PG".into(),
            kind: BindingKind::Hyperdrive,
            used_by: vec!["projection Ledger".into()],
        }],
        ..manifest()
    };
    let world = World::default();
    let unbound = |stack: &mut Stack| {
        DomainWorker::from_bundle(manifest(), bundle.clone()).add(stack, "api");
    };
    let error = run(&world.engine(), Some(&unbound)).unwrap_err().to_string();
    assert!(
        error.contains(
            "needs Hyperdrive config binding PG (projection Ledger); bind it with .hyperdrive(..)"
        ),
        "{error}"
    );
    let as_d1 = |stack: &mut Stack| {
        let db = stack.add("db", D1Database::default());
        DomainWorker::from_bundle(manifest(), bundle.clone()).d1("PG", &db).add(stack, "api");
    };
    let error = run(&world.engine(), Some(&as_d1)).unwrap_err().to_string();
    assert!(error.contains("binding PG must be a Hyperdrive config"), "{error}");
    assert!(world.cloud.shape().is_empty());

    let bound = |stack: &mut Stack| {
        let url = Secret::new("PG_URL", "postgres://app:pw-0123@db.example.com/ledger");
        let pg = stack.add("pg", Hyperdrive::from_url(&url).unwrap());
        DomainWorker::from_bundle(manifest(), bundle.clone())
            .hyperdrive(PG, &pg)
            .secret("GESTA_TOKEN_KEY", token_key())
            .add(stack, "api");
    };
    let (_, report) = run(&world.engine(), Some(&bound)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let shape = world.cloud.shape();
    assert!(shape.iter().any(|s| s.contains("\"PG->hyperdrive app-test-pg\"")), "{shape:#?}");
}

const PG: Binding<gesta_core::bindings::Postgres> = Binding::new("PG");

#[test]
fn a_domain_worker_declares_the_models_class_and_binding_from_its_manifest() {
    let dir = BuildDir::new("a as TestDomain,b as default");
    let bundle = Bundle::read(&dir.0).unwrap();
    let names: Vec<&str> = bundle.modules.iter().map(|m| m.name.as_str()).collect();
    assert_eq!(names, ["index.js", "index_bg.wasm"], "package.json and worker/ are not modules");
    assert_eq!(bundle.modules[1].content_type, "application/wasm");

    let world = World::default();

    // The model projects into LEDGER: a Worker without it, or with a queue under that name, is
    // refused at plan time.
    let unbound = |stack: &mut Stack| {
        DomainWorker::from_bundle(manifest(), bundle.clone()).add(stack, "api");
    };
    let error = run(&world.engine(), Some(&unbound)).unwrap_err().to_string();
    assert!(
        error
            .contains("needs D1 database binding LEDGER (projection Ledger); bind it with .d1(..)"),
        "{error}"
    );
    let as_queue = |stack: &mut Stack| {
        let jobs = stack.add("jobs", Queue::default());
        DomainWorker::from_bundle(manifest(), bundle.clone())
            .queue(LEDGER_AS_QUEUE, &jobs)
            .add(stack, "api");
    };
    let error = run(&world.engine(), Some(&as_queue)).unwrap_err().to_string();
    assert!(error.contains("binding LEDGER must be a D1 database"), "{error}");
    assert!(world.cloud.shape().is_empty());

    let program = |stack: &mut Stack| {
        let ledger = stack.add("ledger", D1Database::default());
        DomainWorker::from_bundle(manifest(), bundle.clone())
            .d1(LEDGER, &ledger)
            .secret("GESTA_TOKEN_KEY", token_key())
            .var("MODE", "test")
            .add(stack, "api");
    };
    let (_, report) = run(&world.engine(), Some(&program)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let (name, script) = world.cloud.scripts.borrow().clone().into_iter().next().unwrap();
    assert_eq!(world.cloud.classes_of(&name).iter().collect::<Vec<_>>(), ["TestDomain"]);
    assert_eq!(script.bindings[0]["name"], "DOMAIN");
    assert_eq!(script.bindings[1]["name"], "LEDGER");
    assert_eq!(script.modules.keys().collect::<Vec<_>>(), ["index.js", "index_bg.wasm"]);

    // A Worker that does not export the model's class is refused at plan time.
    let other = BuildDir::new("a as OtherDomain");
    let bundle = Bundle::read(&other.0).unwrap();
    let program = |stack: &mut Stack| {
        DomainWorker::from_bundle(manifest(), bundle.clone()).add(stack, "api");
    };
    let error = run(&world.engine(), Some(&program)).unwrap_err().to_string();
    assert!(
        error.contains("does not export the model's Durable Object class TestDomain"),
        "{error}"
    );

    // A module rebuilt after the plan is not uploaded.
    let engine = world.engine();
    let session = engine.open(&stage()).block_on().unwrap();
    let mut stack = session.stack().block_on();
    let changed = |stack: &mut Stack| {
        let ledger = stack.add("ledger", D1Database::default());
        DomainWorker::from_bundle(manifest(), Bundle::read(&dir.0).unwrap())
            .d1(LEDGER, &ledger)
            .secret("GESTA_TOKEN_KEY", token_key())
            .var("MODE", "two")
            .add(stack, "api");
    };
    changed(&mut stack);
    let plan = session.plan(&stack).block_on().unwrap();
    std::fs::write(dir.0.join("index_bg.wasm"), b"\0asm-rebuilt").unwrap();
    let report = pollster::block_on(session.apply(&plan)).unwrap();
    let step = report.steps.iter().find(|s| s.fqn == "api").unwrap();
    assert!(
        matches!(&step.result, StepResult::Failed(e) if e.contains("changed since it was planned")),
        "{step:?}"
    );
}

#[test]
fn an_applied_migration_cannot_change() {
    let world = World::default();
    let with = |migration: Migration| {
        move |stack: &mut Stack| {
            stack.add("db", D1Database::default().migrations(&[migration]));
        }
    };
    assert!(run(&world.engine(), Some(&with(ACCOUNTS))).unwrap().1.succeeded());
    let edited = Migration { sql: "CREATE TABLE accounts (id TEXT, owner TEXT);", ..ACCOUNTS };
    let (plan, report) = run(&world.engine(), Some(&with(edited))).unwrap();
    assert_eq!(steps(&plan), [("db", Action::Update)]);
    assert!(!report.succeeded());
    let error = format!("{report:?}");
    assert!(error.contains("migration 0001_accounts.sql changed after it was applied"), "{error}");
    let bad = Migration { name: "../escape.sql", ..ACCOUNTS };
    let (_, report) = run(&world.engine(), Some(&with(bad))).unwrap();
    assert!(format!("{report:?}").contains("must be a file name"), "{report:?}");
}

#[test]
fn a_bucket_with_objects_is_deleted_only_with_force_destroy() {
    let world = World::default();
    let keep = |stack: &mut Stack| {
        stack.add("archive", R2Bucket::default());
    };
    assert!(run(&world.engine(), Some(&keep)).unwrap().1.succeeded());
    // R2 keeps a bucket that holds objects, and so does destroy, saying how to go on.
    let (_, report) = run(&world.engine(), None).unwrap();
    let step = report.steps.iter().find(|s| s.fqn == "archive").unwrap();
    assert!(
        matches!(&step.result, StepResult::Failed(e) if e.contains("is not empty") && e.contains("force_destroy")),
        "{step:?}"
    );
    assert_eq!(world.cloud.shape(), ["r2 app-test-archive objects=3"]);

    // Deployed with `force_destroy` (no request but a check), destroy empties it, then deletes it.
    let forced = |stack: &mut Stack| {
        stack.add("archive", R2Bucket::default().force_destroy(true));
    };
    let before = world.cloud.request_count();
    assert!(run(&world.engine(), Some(&forced)).unwrap().1.succeeded());
    let sent: Vec<String> = world.cloud.requests.borrow()[before..].to_vec();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0].starts_with("GET /r2/buckets/"), "{sent:?}");
    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(world.cloud.shape().is_empty(), "{:?}", world.cloud.shape());
}

#[test]
fn a_forced_delete_empties_again_when_a_late_writer_lands_an_object() {
    let forced = |stack: &mut Stack| {
        stack.add("archive", R2Bucket::default().force_destroy(true));
    };
    // Twice: emptied again each time, after a pause.
    let world = World::default();
    assert!(run(&world.engine(), Some(&forced)).unwrap().1.succeeded());
    world.cloud.late_writes.set(2);
    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(world.cloud.shape().is_empty(), "{:?}", world.cloud.shape());
    assert_eq!(*world.cloud.slept.borrow(), [std::time::Duration::from_secs(2); 2]);

    // A writer that never stops: the delete gives up, and says why.
    let world = World::default();
    assert!(run(&world.engine(), Some(&forced)).unwrap().1.succeeded());
    world.cloud.late_writes.set(100);
    let (_, report) = run(&world.engine(), None).unwrap();
    let step = report.steps.iter().find(|s| s.fqn == "archive").unwrap();
    assert!(
        matches!(&step.result, StepResult::Failed(e) if e.contains("is not empty")),
        "{step:?}"
    );
}

// ---- Secrets Store --------------------------------------------------------------------------

/// An account that already has a Secrets Store, holding a secret gesta did not make.
fn account_with_a_store(world: &World) {
    world.cloud.stores.borrow_mut().insert("theirs".into(), "default_secrets_store".into());
    world.cloud.store_secrets.borrow_mut().insert(
        "other".into(),
        support::StoreSecret {
            store: "theirs".into(),
            name: "OTHER".into(),
            value: "not ours".into(),
            scopes: vec!["workers".into()],
            status: "active",
            comment: String::new(),
        },
    );
}

fn just_a_key(stack: &mut Stack) {
    store_key(stack, "a-store-value-0123", None);
}

#[test]
fn an_accounts_secrets_store_is_adopted_and_never_deleted() {
    let world = World::default();
    account_with_a_store(&world);
    let (_, report) = run(&world.engine(), Some(&just_a_key)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(
        world.cloud.shape(),
        [
            "store default_secrets_store",
            "store-secret OTHER in default_secrets_store scopes=[\"workers\"] value=not ours comment=\"\"",
            "store-secret app-test-key in default_secrets_store scopes=[\"workers\"] value=a-store-value-0123 comment=\"gesta app/test key\"",
        ]
    );
    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    // Only what gesta made is gone; the store it adopted stays.
    assert_eq!(
        world.cloud.shape(),
        [
            "store default_secrets_store",
            "store-secret OTHER in default_secrets_store scopes=[\"workers\"] value=not ours comment=\"\"",
        ]
    );
}

#[test]
fn a_secrets_store_gesta_made_is_deleted_only_when_empty() {
    let world = World::default();
    let (_, report) = run(&world.engine(), Some(&just_a_key)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let store = world.cloud.stores.borrow().keys().next().unwrap().clone();
    world.cloud.store_secrets.borrow_mut().insert(
        "added".into(),
        support::StoreSecret {
            store: store.clone(),
            name: "ADDED_BY_HAND".into(),
            value: "x".into(),
            scopes: vec!["workers".into()],
            status: "active",
            comment: String::new(),
        },
    );
    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(!report.succeeded());
    let failed = report.steps.iter().find(|s| s.fqn == "store").unwrap();
    let StepResult::Failed(error) = &failed.result else { panic!("{failed:?}") };
    assert!(error.contains("still holds secrets"), "{error}");
    assert_eq!(world.cloud.store_secrets.borrow().len(), 1, "only gesta's secret is deleted");

    world.cloud.store_secrets.borrow_mut().clear();
    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(world.cloud.shape().is_empty(), "{:#?}", world.cloud.shape());
}

#[test]
fn a_store_secret_value_is_sent_only_when_it_changes() {
    let world = World::default();
    run(&world.engine(), Some(&just_a_key)).unwrap();
    let before = world.cloud.request_count();
    let (plan, _) = run(&world.engine(), Some(&just_a_key)).unwrap();
    assert!(!plan.has_changes(), "{plan}");
    assert_eq!(world.cloud.request_count(), before);

    let rotated = |stack: &mut Stack| {
        store_key(stack, "a-new-store-value-4567", None);
    };
    let (plan, report) = run(&world.engine(), Some(&rotated)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(steps(&plan), [("store", Action::Noop), ("key", Action::Update)]);
    let requests = world.cloud.requests.borrow()[before..].to_vec();
    assert!(
        requests.iter().any(|r| r.starts_with("PATCH /secrets_store/stores/")),
        "{requests:#?}"
    );
    assert!(world.cloud.shape().iter().any(|s| s.contains("value=a-new-store-value-4567 ")));
}

/// The Worker reads the value at run time, so a new one changes only the secret.
#[test]
fn a_new_store_secret_value_leaves_the_worker_that_binds_it_alone() {
    let world = World::default();
    let bound = |value: &'static str| {
        move |stack: &mut Stack| {
            let key = store_key(stack, value, None);
            let script =
                WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
                    .store_secret("KEY", &key);
            stack.add("worker", script);
        }
    };
    run(&world.engine(), Some(&bound("first-value-0123"))).unwrap();
    let (plan, report) = run(&world.engine(), Some(&bound("second-value-4567"))).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_eq!(
        steps(&plan),
        [("store", Action::Noop), ("key", Action::Update), ("worker", Action::Noop)]
    );
}

#[test]
fn a_new_store_secret_is_active_before_a_worker_binds_it() {
    let world = World::default();
    let bound = |stack: &mut Stack| {
        let key = store_key(stack, "bound-value-0123", None);
        let script = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
            .store_secret("KEY", &key);
        stack.add("worker", script);
    };
    let (_, report) = run(&world.engine(), Some(&bound)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let secrets = world.cloud.store_secrets.borrow();
    assert!(secrets.values().all(|s| s.status == "active"));
}

/// A run that made the secret but died before recording it, resumed with another value: the
/// value found by name cannot be read back, so the resuming run sends its own.
#[test]
fn a_store_secret_resumed_after_an_interrupted_create_holds_the_resuming_runs_value() {
    // Where the first read after the secret's create is, in an uninterrupted run.
    let reference = World::default();
    run(&reference.engine(), Some(&just_a_key)).unwrap();
    let requests = reference.cloud.requests.borrow();
    let create = requests
        .iter()
        .position(|r| r.starts_with("POST /secrets_store/stores/") && r.ends_with("/secrets"));
    let read = create.unwrap() + 1;
    assert!(requests[read].starts_with("GET /secrets_store/stores/"), "{requests:#?}");

    let world = World::default();
    world.cloud.fail(read, When::Before);
    let (_, report) = run(&world.engine(), Some(&just_a_key)).unwrap();
    world.cloud.calm();
    assert!(!report.succeeded());
    assert!(world.cloud.shape().iter().any(|s| s.contains("value=a-store-value-0123 ")));

    let changed = |stack: &mut Stack| {
        store_key(stack, "the-value-after-the-crash", None);
    };
    let (_, report) = run(&world.engine(), Some(&changed)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let shape = world.cloud.shape();
    assert!(shape.iter().any(|s| s.contains("value=the-value-after-the-crash ")), "{shape:#?}");
}
