//! The Cloudflare providers against a fake account (see `support`): what they send, the order the
//! engine runs them in, and recovery from a failed request or a crash at any point.

mod support;

use crucible_core::bindings::{Binding, D1, Queue as QueueOf};
use crucible_core::{BindingKind, Manifest, Migration, RequiredBinding};
use crucible_iac::{Action, Secret, Stack, StepResult};
use crucible_iac_cloudflare::{
    Api, Bundle, ConsumerSettings, D1Database, DomainWorker, Module, Queue, QueueConsumer,
    QueueSettings, R2Bucket, SecretsStore, StoreSecret, WorkerScript,
};
use pollster::FutureExt as _;
use support::*;

fn worker(
    version: &str,
    archive: &crucible_iac::Handle<R2Bucket>,
    db: &crucible_iac::Handle<D1Database>,
    jobs: &crucible_iac::Handle<Queue>,
    key: &crucible_iac::Handle<StoreSecret>,
) -> WorkerScript {
    WorkerScript::new(
        Module::text("index.js", format!("export default {{}} // {version}")),
        "2026-11-01",
    )
    .durable_object("COUNTER", "Counter")
    .d1("DB", db)
    .queue("JOBS", jobs)
    .r2("ARCHIVE", archive)
    .store_secret("STORE_KEY", key)
    .var("GREETING", "hello")
    .workers_dev(true)
}

/// The account's Secrets Store and a secret in it holding `value`, named `name` if given.
fn store_key(
    stack: &mut Stack,
    value: &str,
    name: Option<&str>,
) -> crucible_iac::Handle<StoreSecret> {
    let store = stack.add("store", SecretsStore::default());
    let secret = StoreSecret::new(&store, Secret::new("STORE_KEY", value));
    stack.add(
        "key",
        match name {
            Some(name) => secret.name(name),
            None => secret,
        },
    )
}

fn batch(size: u32) -> ConsumerSettings {
    ConsumerSettings { batch_size: Some(size), ..ConsumerSettings::default() }
}

/// Messages wait 30 s before delivery and are kept a day: not Cloudflare's defaults.
fn delayed() -> QueueSettings {
    QueueSettings { delivery_delay: Some(30), message_retention_period: Some(86_400) }
}

const ACCOUNTS: Migration =
    Migration { name: "0001_accounts.sql", sql: "CREATE TABLE accounts (id TEXT);" };
const ALERTS: Migration =
    Migration { name: "0002_alerts.sql", sql: "CREATE TABLE alerts (id TEXT);" };

fn v1(stack: &mut Stack) {
    let archive = stack.add("archive", R2Bucket::default());
    let db = stack.add("db", D1Database::default().migrations(&[ACCOUNTS]));
    let jobs = stack.add("jobs", Queue::default());
    let key = store_key(stack, "first-store-value-0123", None);
    let script = worker("v1", &archive, &db, &jobs, &key)
        .secret("ACCESS", Secret::new("ACCESS", "first-key-0123456789"));
    let script = stack.add("worker", script);
    stack.add("consumer", QueueConsumer::new(&jobs, &script).settings(batch(10)));
    stack.output("url", script.output::<String>("url"));
}

/// The database moves (a create-first replace the Worker follows, migrated afresh), the Worker
/// gets new code and a second Durable Object class and loses its secret, the queue delays and
/// keeps messages differently, the consumer takes smaller batches, the bucket may be deleted
/// with its objects (an update that sends nothing but a check), and the store secret gets a new
/// value (an update in place).
fn v2(stack: &mut Stack) {
    let archive = stack.add("archive", R2Bucket::default().force_destroy(true));
    let db = stack.add("db", D1Database::default().location_hint("weur").migrations(&[ACCOUNTS]));
    let jobs = stack.add("jobs", Queue::default().settings(delayed()));
    let key = store_key(stack, "second-store-value-4567", None);
    let script = stack.add(
        "worker",
        worker("v2, longer", &archive, &db, &jobs, &key).durable_object("SECOND", "Second"),
    );
    stack.add("consumer", QueueConsumer::new(&jobs, &script).settings(batch(5)));
}

/// The queue takes a fixed name: a replace that the Worker's binding and the consumer follow, and
/// a new queue that needs its settings sent after the create. The database gets a second
/// migration (an update in place). The store secret takes a fixed name: a create-first replace
/// the Worker's binding follows.
fn v3(stack: &mut Stack) {
    let archive = stack.add("archive", R2Bucket::default().force_destroy(true));
    let db = stack
        .add("db", D1Database::default().location_hint("weur").migrations(&[ACCOUNTS, ALERTS]));
    let jobs = stack.add("jobs", Queue::named("jobs").settings(delayed()));
    let key = store_key(stack, "second-store-value-4567", Some("shared-key"));
    let script = stack.add(
        "worker",
        worker("v2, longer", &archive, &db, &jobs, &key).durable_object("SECOND", "Second"),
    );
    stack.add("consumer", QueueConsumer::new(&jobs, &script).settings(batch(5)));
}

type Program = Option<fn(&mut Stack)>;

const SCRIPT: [Program; 4] = [Some(v1), Some(v2), Some(v3), None];

fn program(p: &Program) -> Option<&dyn Fn(&mut Stack)> {
    p.as_ref().map(|f| f as &dyn Fn(&mut Stack))
}

fn cleanups(report: &crucible_iac::Report) -> Vec<&str> {
    report
        .steps
        .iter()
        .filter(|s| matches!(s.action, Action::Cleanup { .. }) && s.result == StepResult::Done)
        .map(|s| s.fqn.as_str())
        .collect()
}

fn steps(plan: &crucible_iac::Plan) -> Vec<(&str, Action)> {
    plan.steps().iter().map(|s| (s.fqn.as_str(), s.action)).collect()
}

/// Requests made, and the account's shape, after each step of [`SCRIPT`] without failures.
fn reference() -> (Vec<usize>, Vec<Vec<String>>) {
    let world = World::default();
    let mut counts = Vec::new();
    let mut shapes = Vec::new();
    for p in &SCRIPT {
        let before = world.cloud.request_count();
        let (_, report) = run(&world.engine(), program(p)).unwrap();
        assert!(report.succeeded(), "{report:#?}");
        counts.push(world.cloud.request_count() - before);
        shapes.push(world.cloud.shape());
    }
    (counts, shapes)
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
            "queue app-test-jobs {\"delivery_delay\":0,\"delivery_paused\":false,\"message_retention_period\":345600}",
            "r2 app-test-archive objects=3",
            "script app-test-worker main=23b classes={\"Counter\"} bindings=[\"COUNTER->do Counter\", \
             \"DB->d1 app-test-db\", \"JOBS->queue app-test-jobs\", \"ARCHIVE->r2 app-test-archive\", \
             \"STORE_KEY->store-secret app-test-key\", \"GREETING=hello\", \"ACCESS:secret_text\"] \
             secrets={\"ACCESS\"} workers_dev=true",
            "store app-test-store",
            "store-secret app-test-key in app-test-store scopes=[\"workers\"] value=first-store-value-0123",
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
            &"store-secret app-test-key in app-test-store scopes=[\"workers\"] value=second-store-value-4567"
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
            "store-secret shared-key in app-test-store scopes=[\"workers\"] value=second-store-value-4567"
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
    let (counts, shapes) = reference();
    let mut runs = 0;
    let mut recovered_in_run = Vec::new();
    let mut faulted = Vec::new();
    for (step, &count) in counts.iter().enumerate() {
        for at in 0..count {
            for when in [When::Before, When::After] {
                let world = new_world();
                for p in &SCRIPT[..step] {
                    assert!(run(&world.engine(), program(p)).unwrap().1.succeeded());
                }
                let index = world.cloud.request_count() + at;
                world.cloud.fail(index, when);
                let (_, report) = run(&world.engine(), program(&SCRIPT[step])).unwrap();
                world.cloud.calm();
                faulted.push(world.cloud.requests.borrow()[index].clone());
                if report.succeeded() {
                    // The provider recovered within the run (a lost answer to a create, found
                    // again by name): the account must already be right.
                    let request = world.cloud.requests.borrow()[index].clone();
                    recovered_in_run.push(format!("step {step} {request} ({when:?})"));
                    assert_eq!(
                        world.cloud.shape(),
                        shapes[step],
                        "step {step}, {request} failing ({when:?})"
                    );
                }
                // The interrupted step again (a no-op if it recovered), then the rest.
                for (k, p) in SCRIPT.iter().enumerate().skip(step) {
                    let (_, report) = run(&world.engine(), program(p)).unwrap();
                    assert!(
                        report.succeeded(),
                        "step {k} after request {at} of step {step} failed ({when:?}): {report:#?}"
                    );
                    assert_eq!(
                        world.cloud.shape(),
                        shapes[k],
                        "step {k} after request {at} of step {step} failed ({when:?})"
                    );
                }
                runs += 1;
            }
        }
    }
    // Every request of every step, failing before and after it took effect.
    assert_eq!(runs, 2 * counts.iter().sum::<usize>());
    assert!(runs > 60, "{counts:?}");
    // Among them the settings sent after a queue's create: refused, the next run finds the new
    // queue by name with no attributes recorded, and must still send them.
    assert!(faulted.iter().any(|r| r.starts_with("PATCH /queues/")), "{faulted:#?}");
    // Only lost answers recover in the run; a refused request always fails it.
    assert!(recovered_in_run.iter().all(|r| r.ends_with("(After)")), "{recovered_in_run:#?}");
    println!("{runs} faulted runs; recovered within the run: {recovered_in_run:#?}");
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
    let (_, shapes) = reference();
    let writes = {
        let world = new_world();
        let crashing = Crashing::after(&world.store, usize::MAX);
        let api = world.api();
        let engine = world.engine_on(&crashing, &api);
        for p in &SCRIPT {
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
        while step < SCRIPT.len() {
            match run(&engine, program(&SCRIPT[step])) {
                Ok((_, report)) => {
                    assert!(report.succeeded(), "{report:#?}");
                    step += 1;
                }
                Err(_) => break,
            }
        }
        assert!(step < SCRIPT.len(), "write {crash_at} never crashed");
        // Restart: the interrupted step again, then the rest.
        for (k, p) in SCRIPT.iter().enumerate().skip(step) {
            let (_, report) = run(&world.engine(), program(p)).unwrap();
            assert!(report.succeeded(), "step {k} after a crash at write {crash_at}: {report:#?}");
            assert_eq!(
                world.cloud.shape(),
                shapes[k],
                "step {k} after a crash at write {crash_at}"
            );
        }
    }
    assert!(writes > 20, "{writes}");
    println!("{writes} crash points");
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
    let (_, report) = run(&world.engine(), Some(&without)).unwrap();
    let step = report.steps.iter().find(|s| s.fqn == "worker").unwrap();
    assert!(
        matches!(&step.result, StepResult::Failed(e) if e.contains("[\"Counter\"]") && e.contains("delete their data")),
        "{step:?}"
    );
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
    }
}

const LEDGER: Binding<D1> = Binding::new("LEDGER");
const LEDGER_AS_QUEUE: Binding<QueueOf<String>> = Binding::new("LEDGER");

/// A fake worker-build output directory, removed when dropped.
struct BuildDir(std::path::PathBuf);

impl BuildDir {
    fn new(exports: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("crucible-bundle-{}-{exports}", std::process::id()));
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
            .var("MODE", "test")
            .add(stack, "api");
    };
    let (_, report) = run(&world.engine(), Some(&program)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let script = world.cloud.scripts.borrow().values().next().unwrap().clone();
    assert_eq!(script.classes.iter().collect::<Vec<_>>(), ["TestDomain"]);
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

/// An account that already has a Secrets Store, holding a secret crucible did not make.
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
            "store-secret OTHER in default_secrets_store scopes=[\"workers\"] value=not ours",
            "store-secret app-test-key in default_secrets_store scopes=[\"workers\"] value=a-store-value-0123",
        ]
    );
    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    // Only what crucible made is gone; the store it adopted stays.
    assert_eq!(
        world.cloud.shape(),
        [
            "store default_secrets_store",
            "store-secret OTHER in default_secrets_store scopes=[\"workers\"] value=not ours",
        ]
    );
}

#[test]
fn a_secrets_store_crucible_made_is_deleted_only_when_empty() {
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
        },
    );
    let (_, report) = run(&world.engine(), None).unwrap();
    assert!(!report.succeeded());
    let failed = report.steps.iter().find(|s| s.fqn == "store").unwrap();
    let StepResult::Failed(error) = &failed.result else { panic!("{failed:?}") };
    assert!(error.contains("still holds secrets"), "{error}");
    assert_eq!(world.cloud.store_secrets.borrow().len(), 1, "only crucible's secret is deleted");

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
    assert!(world.cloud.shape().iter().any(|s| s.ends_with("value=a-new-store-value-4567")));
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
    assert!(world.cloud.shape().iter().any(|s| s.ends_with("value=a-store-value-0123")));

    let changed = |stack: &mut Stack| {
        store_key(stack, "the-value-after-the-crash", None);
    };
    let (_, report) = run(&world.engine(), Some(&changed)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let shape = world.cloud.shape();
    assert!(shape.iter().any(|s| s.ends_with("value=the-value-after-the-crash")), "{shape:#?}");
}
