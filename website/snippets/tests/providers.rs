//! The provider reference pages' code (`reference/providers/`): each resource declared in a stack
//! and planned against an empty state, and the diffs each page's props table states.
//!
//! Nothing here reaches Cloudflare. Diffing sends no requests, and a plan reads the account only
//! to find what a create would take over: here, an empty account.

use bank_domain::{ALERTS, ARCHIVE, LEDGER, MIGRATIONS, VAULT_ROOT};
use gesta_deploy_cloudflare::{COMPATIBILITY_DATE, DomainGuard, DomainWorker, WorkerPolicy};
use gesta_iac::{
    Diff, Engine, Error, Input, MemoryStore, Provider, Resource, Secret, Stack, StageAddress,
};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use gesta_iac_cloudflare::{
    Api, Base, Binding, Bundle, ClassChange, ConsumerSettings, CustomDomain, CustomDomains,
    D1Database, D1Databases, KvNamespace, KvNamespaces, Method, Module, Queue, QueueConsumer,
    QueueConsumers, QueueSettings, Queues, R2Bucket, R2Buckets, Request, Response, Route, Routes,
    SecretsStore, StoreSecret, StoreSecrets, Transport, WorkerScript, WorkerScripts, providers,
};
use pollster::FutureExt as _;
use serde_json::json;

/// A hand-written Worker: one Durable Object class, a fetch handler and a queue handler.
const WORKER_JS: &str = r#"import { DurableObject } from "cloudflare:workers";
export class Counter extends DurableObject {}
export default {
  async fetch() { return new Response("hello"); },
  async queue(batch) { batch.ackAll(); },
};
"#;

fn main_module() -> Module {
    Module::text("index.js", WORKER_JS)
}

fn stage() -> StageAddress {
    StageAddress::in_default("bank", "dev").unwrap()
}

/// An account that holds nothing but the zone `example.com`: every other listing is empty. It
/// answers reads only.
struct EmptyAccount;

impl Transport for EmptyAccount {
    fn send<'a>(
        &'a self,
        request: &'a Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, String>> + 'a>> {
        assert_eq!(request.method, Method::Get, "{}", request.path);
        let result = match (request.base, request.path.as_str()) {
            (Base::Zones, "/zones") => json!([{ "id": "zone-1", "name": "example.com" }]),
            _ => json!([]),
        };
        let body = json!({ "success": true, "errors": [], "messages": [], "result": result });
        Box::pin(async move { Ok(Response { status: 200, body, retry_after: None }) })
    }

    fn sleep(&self, _: Duration) -> Pin<Box<dyn Future<Output = ()>>> {
        Box::pin(async {})
    }
}

fn api() -> Api {
    Api::new(EmptyAccount)
}

/// Declare `program` on a stack for `bank/dev`.
fn declare(program: impl FnOnce(&mut Stack)) -> Stack {
    let mut stack = Stack::new(stage());
    program(&mut stack);
    stack
}

/// Plan `stack` against an empty state: one line per step.
fn plan(stack: &Stack) -> Result<Vec<String>, Error> {
    let api = api().with_guard(DomainGuard::new(None));
    let engine = Engine::new(MemoryStore::default(), providers(&api));
    let session = engine.open(&stage()).block_on()?;
    let plan = session.plan(stack).block_on()?;
    Ok(plan
        .steps()
        .iter()
        .map(|step| format!("{} {} ({})", step.action, step.fqn, step.resource_type))
        .collect())
}

/// The props `id` was declared with.
fn props<R: Resource>(stack: &Stack, id: &str) -> R {
    let declared = stack.resources().iter().find(|r| r.fqn == id).unwrap();
    assert_eq!(declared.resource_type, R::TYPE);
    serde_json::from_value(declared.props.clone()).unwrap()
}

#[test]
fn every_provider_is_registered_under_its_type() {
    assert_eq!(WorkerScript::TYPE, "Cloudflare.WorkerScript");
    assert_eq!(D1Database::TYPE, "Cloudflare.D1Database");
    assert_eq!(Queue::TYPE, "Cloudflare.Queue");
    assert_eq!(QueueConsumer::TYPE, "Cloudflare.QueueConsumer");
    assert_eq!(R2Bucket::TYPE, "Cloudflare.R2Bucket");
    assert_eq!(SecretsStore::TYPE, "Cloudflare.SecretsStore");
    assert_eq!(StoreSecret::TYPE, "Cloudflare.StoreSecret");
    assert_eq!(KvNamespace::TYPE, "Cloudflare.KvNamespace");
    assert_eq!(Route::TYPE, "Cloudflare.Route");
    assert_eq!(CustomDomain::TYPE, "Cloudflare.CustomDomain");
}

// ANCHOR: worker-script
fn site(stack: &mut Stack, api_key: Secret) {
    let db = stack.add("db", D1Database::default());
    let jobs = stack.add("jobs", Queue::default());
    let files = stack.add("files", R2Bucket::default());
    let worker = WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01")
        .durable_object("COUNTER", "Counter")
        .d1("DB", &db)
        .queue("JOBS", &jobs)
        .r2("FILES", &files)
        .var("GREETING", "hello")
        .secret("API_KEY", api_key)
        .workers_dev(true);
    let worker = stack.add("worker", worker);
    stack.output("url", worker.output::<String>("url"));
}
// ANCHOR_END: worker-script

#[test]
fn a_worker_script_binds_what_the_stack_declares() {
    let stack = declare(|stack| site(stack, Secret::new("API_KEY", "test-key-0123456789abcdef")));
    assert_eq!(
        plan(&stack).unwrap(),
        [
            "+ create db (Cloudflare.D1Database)",
            "+ create jobs (Cloudflare.Queue)",
            "+ create files (Cloudflare.R2Bucket)",
            "+ create worker (Cloudflare.WorkerScript)",
        ]
    );
    let worker: WorkerScript = props(&stack, "worker");
    assert_eq!(worker.name, None, "derived from the stack, stage and id");
    assert_eq!(worker.durable_object_classes, ["Counter"]);
    assert!(worker.observability && worker.workers_dev);
    assert!(worker.compatibility_flags.is_empty());
    let names: Vec<&str> = worker.bindings.iter().map(Binding::name).collect();
    assert_eq!(names, ["COUNTER", "DB", "JOBS", "FILES", "GREETING", "API_KEY"]);
    // State and plans hold the secret's name and hash, never its value.
    assert!(!stack.resources()[3].props.to_string().contains("test-key"));
}

#[test]
fn a_worker_script_is_replaced_only_when_its_name_changes() {
    let provider = WorkerScripts { api: api() };
    let diff = |news: &WorkerScript, olds: &WorkerScript| provider.diff(news, olds, None);
    let v1 = WorkerScript::new(main_module(), "2026-11-01").durable_object("COUNTER", "Counter");
    let v2 = v1.clone().module(Module::text("util.js", "export const two = 2;"));
    assert_eq!(diff(&v1, &v1), Diff::Noop);
    assert_eq!(diff(&v2, &v1), Diff::Update);
    assert_eq!(diff(&v1.clone().durable_object("SECOND", "Second"), &v1), Diff::Update);
    assert_eq!(diff(&v1.clone().workers_dev(true), &v1), Diff::Update);
    assert_eq!(diff(&v1.clone().observability(false), &v1), Diff::Update);
    assert_eq!(diff(&v1.clone().compatibility_flag("nodejs_compat"), &v1), Diff::Update);
    let named = v1.clone().name("bank-api");
    assert_eq!(diff(&named, &v1), Diff::Replace { delete_first: false });
    assert_eq!(
        diff(&named.clone().name("bank-api-2"), &named),
        Diff::Replace { delete_first: false }
    );
}

#[test]
fn a_database_with_migrations() {
    let stack = declare(|stack| {
        // ANCHOR: d1-database
        let ledger = stack.add("ledger", D1Database::default().migrations(MIGRATIONS));
        let worker = WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01")
            .d1("LEDGER", &ledger);
        stack.add("worker", worker);
        // ANCHOR_END: d1-database
    });
    assert_eq!(
        plan(&stack).unwrap(),
        ["+ create ledger (Cloudflare.D1Database)", "+ create worker (Cloudflare.WorkerScript)"]
    );
    let ledger: D1Database = props(&stack, "ledger");
    let names: Vec<&str> = ledger.migrations.iter().map(|m| m.name.as_str()).collect();
    let expected: Vec<&str> = MIGRATIONS.iter().map(|m| m.name).collect();
    assert_eq!(names, expected);
    assert_eq!((ledger.name, ledger.location_hint), (None, None));
}

#[test]
fn a_database_is_updated_only_by_new_migrations() {
    let provider = D1Databases { api: api() };
    let diff = |news: &D1Database, olds: &D1Database| provider.diff(news, olds, None);
    let derived = D1Database::default();
    assert_eq!(diff(&derived.clone().migrations(MIGRATIONS), &derived), Diff::Update);
    let moved = derived.clone().location_hint("weur");
    assert_eq!(diff(&moved, &derived), Diff::Replace { delete_first: false });
    let fixed = D1Database::named("ledger");
    assert_eq!(diff(&fixed, &derived), Diff::Replace { delete_first: false });
    assert_eq!(
        diff(&fixed.clone().location_hint("weur"), &fixed),
        Diff::Replace { delete_first: true }
    );
}

#[test]
fn a_queue_with_settings() {
    let stack = declare(|stack| {
        // ANCHOR: queue
        let settings = QueueSettings {
            message_retention_period: Some(24 * 60 * 60),
            ..QueueSettings::default()
        };
        let alerts = stack.add("alerts", Queue::default().settings(settings));
        let worker = WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01")
            .queue("ALERTS", &alerts);
        stack.add("worker", worker);
        // ANCHOR_END: queue
    });
    assert_eq!(
        plan(&stack).unwrap(),
        ["+ create alerts (Cloudflare.Queue)", "+ create worker (Cloudflare.WorkerScript)"]
    );
    let alerts: Queue = props(&stack, "alerts");
    assert_eq!(alerts.settings.message_retention_period, Some(86_400));
    assert_eq!(alerts.settings.delivery_delay, None);
}

#[test]
fn a_queue_is_updated_by_settings_and_replaced_by_a_new_name() {
    let provider = Queues { api: api() };
    let diff = |news: &Queue, olds: &Queue| provider.diff(news, olds, None);
    let queue = Queue::default();
    let delayed = queue
        .clone()
        .settings(QueueSettings { delivery_delay: Some(5), ..QueueSettings::default() });
    assert_eq!(diff(&delayed, &queue), Diff::Update);
    assert_eq!(diff(&Queue::named("alerts"), &queue), Diff::Replace { delete_first: false });
}

#[test]
fn a_consumer_with_a_dead_letter_queue() {
    let stack = declare(|stack| {
        // ANCHOR: queue-consumer
        let alerts = stack.add("alerts", Queue::default());
        let failed = stack.add("failed-alerts", Queue::default());
        let worker = WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01")
            .queue("ALERTS", &alerts);
        let worker = stack.add("worker", worker);
        let settings = ConsumerSettings {
            batch_size: Some(10),
            max_wait_time_ms: Some(1_000),
            max_retries: Some(3),
            ..ConsumerSettings::default()
        };
        let consumer =
            QueueConsumer::new(&alerts, &worker).settings(settings).dead_letter_queue(&failed);
        stack.add("alert-consumer", consumer);
        // ANCHOR_END: queue-consumer
    });
    assert_eq!(
        plan(&stack).unwrap(),
        [
            "+ create alerts (Cloudflare.Queue)",
            "+ create failed-alerts (Cloudflare.Queue)",
            "+ create worker (Cloudflare.WorkerScript)",
            "+ create alert-consumer (Cloudflare.QueueConsumer)",
        ]
    );
    let consumer = &stack.resources()[3];
    assert_eq!(consumer.upstream, ["alerts", "failed-alerts", "worker"]);
}

#[test]
fn a_consumer_is_replaced_when_its_queue_or_script_changes() {
    let provider = QueueConsumers { api: api() };
    let diff = |news: &QueueConsumer, olds: &QueueConsumer| provider.diff(news, olds, None);
    let resolved = |queue: &str, script: &str| QueueConsumer {
        queue: Input::from(queue),
        script: Input::from(script),
        settings: ConsumerSettings::default(),
        dead_letter_queue: None,
    };
    let current = resolved("queue-1", "worker");
    let smaller = current
        .clone()
        .settings(ConsumerSettings { batch_size: Some(5), ..ConsumerSettings::default() });
    assert_eq!(diff(&smaller, &current), Diff::Update);
    let with_dlq =
        QueueConsumer { dead_letter_queue: Some(Input::from("failed")), ..current.clone() };
    assert_eq!(diff(&with_dlq, &current), Diff::Update);
    // Another queue can take a consumer while the old one still has its own.
    assert_eq!(
        diff(&resolved("queue-2", "worker"), &current),
        Diff::Replace { delete_first: false }
    );
    assert_eq!(diff(&resolved("queue-1", "other"), &current), Diff::Replace { delete_first: true });
    // A queue or script being replaced in the same run: planned as the worst case.
    let mut stack = Stack::new(stage());
    let queue = stack.add("alerts", Queue::default());
    let worker = stack.add("worker", WorkerScript::new(main_module(), "2026-11-01"));
    let unknown = QueueConsumer::new(&queue, &worker);
    assert_eq!(diff(&unknown, &current), Diff::Replace { delete_first: true });
}

#[test]
fn a_protected_archive_bucket() {
    let stack = declare(|stack| {
        // ANCHOR: r2-bucket
        // Production history is never deleted with its bucket; other stages' may be.
        let disposable = stack.stage().stage() != "prod";
        let archive = stack.add("archive", R2Bucket::default().force_destroy(disposable));
        stack.protect(&archive);
        let worker = WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01")
            .r2("ARCHIVE", &archive);
        stack.add("worker", worker);
        // ANCHOR_END: r2-bucket
    });
    assert_eq!(
        plan(&stack).unwrap(),
        ["+ create archive (Cloudflare.R2Bucket)", "+ create worker (Cloudflare.WorkerScript)"]
    );
    let archive: R2Bucket = props(&stack, "archive");
    assert!(archive.force_destroy, "the stage is dev");
    assert_eq!(stack.resources()[0].removal, gesta_iac::Removal::Protect);
}

#[test]
fn a_bucket_is_replaced_by_a_new_name_or_location() {
    let provider = R2Buckets { api: api() };
    let diff = |news: &R2Bucket, olds: &R2Bucket| provider.diff(news, olds, None);
    let derived = R2Bucket::default();
    assert_eq!(diff(&derived.clone().force_destroy(true), &derived), Diff::Update);
    assert_eq!(
        diff(&derived.clone().location_hint("weur"), &derived),
        Diff::Replace { delete_first: false }
    );
    let fixed = R2Bucket::named("bank-archive");
    assert_eq!(diff(&fixed, &derived), Diff::Replace { delete_first: false });
    assert_eq!(
        diff(&fixed.clone().location_hint("weur"), &fixed),
        Diff::Replace { delete_first: true }
    );
}

// ANCHOR: secrets-store
fn access_key_in_the_store(stack: &mut Stack, key: Secret) {
    let store = stack.add("secrets", SecretsStore::default());
    let secret = stack.add("access-key-secret", StoreSecret::new(&store, key));
    let worker =
        WorkerScript::new(main_module(), "2026-11-01").store_secret("BANK_ACCESS_KEY", &secret);
    stack.add("worker", worker);
}
// ANCHOR_END: secrets-store

#[test]
fn a_worker_binds_an_access_key_from_the_secrets_store() {
    let key = Secret::new("BANK_ACCESS_KEY", "a-long-random-key-0123456789");
    let stack = declare(|stack| access_key_in_the_store(stack, key));
    assert_eq!(
        plan(&stack).unwrap(),
        [
            "+ create secrets (Cloudflare.SecretsStore)",
            "+ create access-key-secret (Cloudflare.StoreSecret)",
            "+ create worker (Cloudflare.WorkerScript)",
        ]
    );
    let secret: StoreSecret = props(&stack, "access-key-secret");
    assert_eq!(secret.scopes, ["workers"]);
    let worker: WorkerScript = props(&stack, "worker");
    assert!(matches!(
        &worker.bindings[..],
        [Binding::StoreSecret { name, .. }] if name == "BANK_ACCESS_KEY"
    ));
}

#[test]
fn a_store_secret_is_replaced_by_a_new_name_or_store_and_updated_by_a_new_value() {
    let provider = StoreSecrets { api: api() };
    let current = StoreSecret {
        store: Input::Value("store-1".into()),
        name: None,
        value: Secret::new("KEY", "one"),
        scopes: vec!["workers".into()],
        immutable: false,
    };
    let diff = |news: &StoreSecret| provider.diff(news, &current, None);
    let rotated = StoreSecret { value: Secret::new("KEY", "two"), ..current.clone() };
    assert_eq!(diff(&rotated), Diff::Update);
    assert_eq!(diff(&current.clone().scopes(&["workers", "ai_gateway"])), Diff::Update);
    assert_eq!(diff(&current.clone().name("shared-key")), Diff::Replace { delete_first: false });
    let moved = StoreSecret { store: Input::Value("store-2".into()), ..current.clone() };
    assert_eq!(diff(&moved), Diff::Replace { delete_first: false });
}

/// What worker-build makes of the bank's Worker crate, without running it.
fn bank_bundle() -> Bundle {
    Bundle {
        main_module: "index.js".into(),
        modules: vec![
            Module::text(
                "index.js",
                "import w from \"./index_bg.wasm\"; export { a as BankDomain };",
            ),
            Module::text("index_bg.wasm", "\0asm"),
        ],
        exports: vec!["BankDomain".into()],
    }
}

fn bank_keys() -> (Secret, Secret) {
    let root = Secret::new("BANK_VAULT_ROOT", "dGVzdC1yb290LXRlc3Qtcm9vdC10ZXN0LXJvb3QtdGU");
    let signing_key = Secret::new("BANK_TOKEN_KEY", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
    (root, signing_key)
}

#[test]
fn the_banks_worker_from_its_manifest() {
    let bundle = bank_bundle();
    let stack = declare(|stack| {
        let (root, signing_key) = bank_keys();
        // ANCHOR: domain-worker
        let model = bank_domain::model();
        let ledger = stack.add("ledger", D1Database::default().migrations(MIGRATIONS));
        let alerts = stack.add("alerts", Queue::default());
        let archive = stack.add("archive", R2Bucket::default());
        let api = DomainWorker::from_bundle(model.manifest(), bundle)
            .d1(LEDGER, &ledger)
            .queue(ALERTS, &alerts)
            .r2(ARCHIVE, &archive)
            .secret(VAULT_ROOT, root)
            .secret("GESTA_TOKEN_KEY", signing_key)
            .var("GESTA_READ_WAIT_MS", "2000")
            .workers_dev(true)
            .add(stack, "api");
        stack.add("alert-consumer", QueueConsumer::new(&alerts, &api));
        stack.output("url", api.output::<String>("url"));
        // ANCHOR_END: domain-worker
    });
    assert_eq!(
        plan(&stack).unwrap(),
        [
            "+ create ledger (Cloudflare.D1Database)",
            "+ create alerts (Cloudflare.Queue)",
            "+ create archive (Cloudflare.R2Bucket)",
            "+ create api (Cloudflare.WorkerScript)",
            "+ create alert-consumer (Cloudflare.QueueConsumer)",
        ]
    );
    let api: WorkerScript = props(&stack, "api");
    assert_eq!(api.durable_object_classes, ["BankDomain"]);
    assert_eq!(
        api.bindings[0],
        Binding::DurableObjectNamespace {
            name: "DOMAIN".into(),
            class_name: "BankDomain".into(),
            script_name: None,
        }
    );
    let names: Vec<&str> = api.bindings.iter().map(Binding::name).collect();
    assert_eq!(
        names,
        [
            "DOMAIN",
            "LEDGER",
            "ALERTS",
            "ARCHIVE",
            "BANK_VAULT_ROOT",
            "GESTA_TOKEN_KEY",
            "GESTA_READ_WAIT_MS"
        ]
    );
    // The vault is recorded, so a later deploy can refuse a changed root.
    let policy = WorkerPolicy::read(&api).unwrap();
    assert_eq!(policy.vault.as_ref().map(|v| v.root.as_str()), Some("BANK_VAULT_ROOT"));
    assert_eq!(api.compatibility_date, COMPATIBILITY_DATE);
    assert_eq!(api.main_module, "index.js");
    assert!(api.observability && api.workers_dev);
}

#[test]
fn a_domain_worker_missing_a_binding_fails_the_plan() {
    let bundle = bank_bundle();
    let stack = declare(|stack| {
        let (root, signing_key) = bank_keys();
        // ANCHOR: domain-worker-unbound
        let model = bank_domain::model();
        let alerts = stack.add("alerts", Queue::default());
        DomainWorker::from_bundle(model.manifest(), bundle)
            .queue(ALERTS, &alerts)
            .secret(VAULT_ROOT, root)
            .secret("GESTA_TOKEN_KEY", signing_key)
            .add(stack, "api");
        // ANCHOR_END: domain-worker-unbound
    });
    let error = plan(&stack).unwrap_err().to_string();
    assert!(
        error.contains(
            "api: the model needs D1 database binding LEDGER (projection Accounts); bind it with .d1(..)"
        ),
        "{error}"
    );
    assert!(error.contains("api: the model needs R2 bucket binding ARCHIVE"), "{error}");
    println!("{error}");

    // A bundle that does not export the model's class is refused too.
    let other = Bundle { exports: vec!["OtherDomain".into()], ..bank_bundle() };
    let stack = declare(|stack| {
        DomainWorker::from_bundle(bank_domain::model().manifest(), other).add(stack, "api");
    });
    let error = plan(&stack).unwrap_err().to_string();
    assert!(
        error.contains("does not export the model's Durable Object class BankDomain"),
        "{error}"
    );
}

#[test]
fn a_domain_worker_renamed_from_its_old_class() {
    let bundle = bank_bundle();
    let stack = declare(|stack| {
        let model = bank_domain::model();
        let ledger = stack.add("ledger", D1Database::default().migrations(MIGRATIONS));
        let alerts = stack.add("alerts", Queue::default());
        let archive = stack.add("archive", R2Bucket::default());
        let (root, signing_key) = bank_keys();
        // ANCHOR: domain-worker-renamed
        DomainWorker::from_bundle(model.manifest(), bundle)
            .renamed_from("Bank")
            .d1(LEDGER, &ledger)
            .queue(ALERTS, &alerts)
            .r2(ARCHIVE, &archive)
            .secret(VAULT_ROOT, root)
            .secret("GESTA_TOKEN_KEY", signing_key)
            .add(stack, "api");
        // ANCHOR_END: domain-worker-renamed
        assert!(stack.errors().is_empty(), "{:?}", stack.errors());
    });
    let api: WorkerScript = props(&stack, "api");
    assert_eq!(api.durable_object_classes, ["BankDomain"]);
    assert_eq!(
        api.class_changes,
        [ClassChange::Rename { from: "Bank".into(), to: "BankDomain".into(), alias: true }]
    );
}

/// A hand-written Worker that hosted the bank's objects before the bank had its own Worker.
const LEGACY_JS: &str = "export class BankDomain {}\nexport default {}\n";

#[test]
fn a_domain_worker_received_from_another_worker() {
    let bundle = bank_bundle();
    let stack = declare(|stack| {
        let model = bank_domain::model();
        let ledger = stack.add("ledger", D1Database::default().migrations(MIGRATIONS));
        let alerts = stack.add("alerts", Queue::default());
        let archive = stack.add("archive", R2Bucket::default());
        let (root, signing_key) = bank_keys();
        // ANCHOR: domain-worker-received
        let api = stack.handle::<WorkerScript>("api");
        let legacy = WorkerScript::new(Module::text("index.js", LEGACY_JS), "2026-11-01")
            .durable_object("DOMAIN", "BankDomain")
            .transfer_class("BankDomain", &api);
        let legacy = stack.add("legacy", legacy);
        DomainWorker::from_bundle(model.manifest(), bundle)
            .received_from(&legacy)
            .d1(LEDGER, &ledger)
            .queue(ALERTS, &alerts)
            .r2(ARCHIVE, &archive)
            .secret(VAULT_ROOT, root)
            .secret("GESTA_TOKEN_KEY", signing_key)
            .add(stack, "api");
        // ANCHOR_END: domain-worker-received
        assert!(stack.errors().is_empty(), "{:?}", stack.errors());
    });
    let api: WorkerScript = props(&stack, "api");
    assert_eq!(api.durable_object_classes, ["BankDomain"]);
    assert!(matches!(
        api.class_changes.as_slice(),
        [ClassChange::Receive { class, from }] if class == "BankDomain" && from.fqn == "legacy"
    ));
    // The binding is held back until the class arrives; the props still declare it.
    assert_eq!(api.bindings[0].name(), "DOMAIN");
}

#[test]
fn a_namespace_bound_to_a_worker() {
    let stack = declare(|stack| {
        // ANCHOR: kv-namespace
        let cache = stack.add("cache", KvNamespace::new());
        let worker = WorkerScript::new(main_module(), "2026-11-01").kv("CACHE", &cache);
        stack.add("worker", worker);
        // ANCHOR_END: kv-namespace
    });
    assert_eq!(
        plan(&stack).unwrap(),
        ["+ create cache (Cloudflare.KvNamespace)", "+ create worker (Cloudflare.WorkerScript)"]
    );
    let worker: WorkerScript = props(&stack, "worker");
    assert!(matches!(&worker.bindings[..], [Binding::KvNamespace { name, .. }] if name == "CACHE"));
}

#[test]
fn a_namespace_is_renamed_never_replaced() {
    let provider = KvNamespaces { api: api() };
    let diff = |news: &KvNamespace, olds: &KvNamespace| provider.diff(news, olds, None);
    let derived = KvNamespace::new();
    assert_eq!(diff(&derived, &derived), Diff::Noop);
    assert_eq!(diff(&KvNamespace::named("bank-flags"), &derived), Diff::Update);
    assert_eq!(diff(&derived, &KvNamespace::named("bank-flags")), Diff::Update);
}

#[test]
fn a_route_and_a_custom_domain_for_a_worker() {
    let stack = declare(|stack| {
        let worker = stack.add("worker", WorkerScript::new(main_module(), "2026-11-01"));
        // ANCHOR: route
        stack.add("route", Route::new("example.com/api/*", &worker));
        // ANCHOR_END: route
        // ANCHOR: custom-domain
        let domain = stack.add("domain", CustomDomain::new("bank.example.com", &worker));
        stack.output("url", domain.output::<String>("url"));
        // ANCHOR_END: custom-domain
    });
    assert_eq!(
        plan(&stack).unwrap(),
        [
            "+ create worker (Cloudflare.WorkerScript)",
            "+ create route (Cloudflare.Route)",
            "+ create domain (Cloudflare.CustomDomain)",
        ]
    );
}

#[test]
fn a_route_or_a_hostname_outside_the_accounts_zones_fails_the_plan() {
    let stack = declare(|stack| {
        let worker = stack.add("worker", WorkerScript::new(main_module(), "2026-11-01"));
        stack.add("route", Route::new("api.example.net/*", &worker));
        stack.add("domain", CustomDomain::new("bank.example.net", &worker));
    });
    let Err(Error::Invalid(errors)) = plan(&stack) else { panic!("the plan was not refused") };
    assert_eq!(errors.len(), 2, "{errors:#?}");
    assert!(errors[0].contains("no zone on this account holds api.example.net"), "{errors:#?}");
    assert!(errors[1].contains("no zone on this account holds bank.example.net"), "{errors:#?}");
}

#[test]
fn a_route_is_updated_in_place_and_a_hostname_is_replaced() {
    let stack = declare(|stack| {
        let worker = stack.add("worker", WorkerScript::new(main_module(), "2026-11-01"));
        stack.add("route", Route::new("example.com/api/*", &worker));
        stack.add("moved", Route::new("example.com/v2/*", &worker));
        stack.add("pinned", Route::new("example.com/api/*", &worker).zone("example.org"));
        stack.add("domain", CustomDomain::new("bank.example.com", &worker));
        stack.add("renamed", CustomDomain::new("app.example.com", &worker));
    });
    let routes = Routes { api: api() };
    let route: Route = props(&stack, "route");
    assert_eq!(routes.diff(&route, &route, None), Diff::Noop);
    assert_eq!(routes.diff(&props(&stack, "moved"), &route, None), Diff::Update);
    // A route cannot move between zones: naming another zone makes a new route first.
    assert_eq!(
        routes.diff(&props(&stack, "pinned"), &route, None),
        Diff::Replace { delete_first: false }
    );

    let domains = CustomDomains { api: api() };
    let domain: CustomDomain = props(&stack, "domain");
    assert_eq!(domains.diff(&domain, &domain, None), Diff::Noop);
    assert_eq!(
        domains.diff(&props(&stack, "renamed"), &domain, None),
        Diff::Replace { delete_first: false }
    );
}
