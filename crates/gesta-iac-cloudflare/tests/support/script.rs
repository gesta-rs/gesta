//! The script the providers' suites deploy: v1, v2 and v3 of a stack using every provider, v4
//! three times (an aliased rename of a Durable Object class, a step a deploy), v5 (a class
//! deleted), then a destroy. And [`TRANSFER`]: a class moving between two Workers; and
//! [`POSTGRES`]: a Hyperdrive config a Worker binds, changed in place, then renamed. And
//! [`EDGE`]: a KV namespace a Worker binds, and a route and a custom domain that point at it.

use gesta_iac::{Secret, Stack};
use gesta_iac_cloudflare::{
    Caching, ConsumerSettings, CustomDomain, D1Database, Hyperdrive, KvNamespace, Module, Queue,
    QueueConsumer, QueueSettings, R2Bucket, Route, SecretsStore, StoreSecret, WorkerScript,
};
use gesta_sqlite_migrations::Migration;

use super::{World, run};

/// The classes v1 to v3 of the suites' Worker define.
pub const CLASSES: &str = "export class Counter {}\nexport class Second {}\n";
/// v4 renames `Second` and adds `Third`.
pub const V4_CLASSES: &str =
    "export class Counter {}\nexport class SecondV2 {}\nexport class Third {}\n";
/// v5 drops `Third`.
pub const V5_CLASSES: &str = "export class Counter {}\nexport class SecondV2 {}\n";

pub fn worker(
    version: &str,
    archive: &gesta_iac::Handle<R2Bucket>,
    db: &gesta_iac::Handle<D1Database>,
    jobs: &gesta_iac::Handle<Queue>,
    key: &gesta_iac::Handle<StoreSecret>,
) -> WorkerScript {
    worker_defining(CLASSES, version, archive, db, jobs, key)
}

/// The suites' Worker, its code defining `classes`.
pub fn worker_defining(
    classes: &str,
    version: &str,
    archive: &gesta_iac::Handle<R2Bucket>,
    db: &gesta_iac::Handle<D1Database>,
    jobs: &gesta_iac::Handle<Queue>,
    key: &gesta_iac::Handle<StoreSecret>,
) -> WorkerScript {
    WorkerScript::new(
        Module::text("index.js", format!("{classes}export default {{}} // {version}")),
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
pub fn store_key(
    stack: &mut Stack,
    value: &str,
    name: Option<&str>,
) -> gesta_iac::Handle<StoreSecret> {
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

pub fn batch(size: u32) -> ConsumerSettings {
    ConsumerSettings { batch_size: Some(size), ..ConsumerSettings::default() }
}

/// Messages wait 30 s before delivery and are kept a day: not Cloudflare's defaults.
pub fn delayed() -> QueueSettings {
    QueueSettings { delivery_delay: Some(30), message_retention_period: Some(86_400) }
}

pub const ACCOUNTS: Migration =
    Migration { name: "0001_accounts.sql", sql: "CREATE TABLE accounts (id TEXT);" };
pub const ALERTS: Migration =
    Migration { name: "0002_alerts.sql", sql: "CREATE TABLE alerts (id TEXT);" };

pub fn v1(stack: &mut Stack) {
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
pub fn v2(stack: &mut Stack) {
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
pub fn v3(stack: &mut Stack) {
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

/// `Second` becomes `SecondV2` with an alias: three deploys of this program (alias, rename, drop
/// the alias). A class `Third` arrives.
pub fn v4(stack: &mut Stack) {
    later(stack, V4_CLASSES, |script| {
        script
            .durable_object("SECOND", "SecondV2")
            .rename_class_aliased("Second", "SecondV2")
            .durable_object("THIRD", "Third")
    });
}

/// `Third` is deleted with its data.
pub fn v5(stack: &mut Stack) {
    later(stack, V5_CLASSES, |script| {
        script
            .durable_object("SECOND", "SecondV2")
            .rename_class_aliased("Second", "SecondV2")
            .delete_class("Third")
    });
}

/// v3's stack, its Worker's code defining `classes` and its classes as `classes_of` declares.
fn later(stack: &mut Stack, classes: &str, classes_of: impl Fn(WorkerScript) -> WorkerScript) {
    let archive = stack.add("archive", R2Bucket::default().force_destroy(true));
    let db = stack
        .add("db", D1Database::default().location_hint("weur").migrations(&[ACCOUNTS, ALERTS]));
    let jobs = stack.add("jobs", Queue::named("jobs").settings(delayed()));
    let key = store_key(stack, "second-store-value-4567", Some("shared-key"));
    let script = worker_defining(classes, "v4", &archive, &db, &jobs, &key);
    let script = stack.add("worker", classes_of(script));
    stack.add("consumer", QueueConsumer::new(&jobs, &script).settings(batch(5)));
}

pub type Program = Option<fn(&mut Stack)>;

pub const SCRIPT: [Program; 8] =
    [Some(v1), Some(v2), Some(v3), Some(v4), Some(v4), Some(v4), Some(v5), None];

const WIDGET: &str = "export class Widget {}\nexport default {}\n";

/// Before the transfer: the Worker `api` hosts `Widget`.
pub fn widget_at_api(stack: &mut Stack) {
    let api = WorkerScript::new(Module::text("index.js", WIDGET), "2026-11-01")
        .durable_object("WIDGET", "Widget");
    stack.add("api", api);
}

/// `Widget` moves from `api` to `shop`, declared once: `shop` expects it, `api` commits, `shop`
/// binds it, a step a deploy. Each names the other through recorded references.
pub fn widget_to_shop(stack: &mut Stack) {
    let shop = stack.handle::<WorkerScript>("shop");
    let api = WorkerScript::new(Module::text("index.js", WIDGET), "2026-11-01")
        .durable_object("WIDGET", "Widget")
        .transfer_class("Widget", &shop);
    let api = stack.add("api", api);
    let receiver = WorkerScript::new(Module::text("index.js", WIDGET), "2026-11-01")
        .receive_class("WIDGET", "Widget", &api);
    stack.add("shop", receiver);
}

pub const TRANSFER: [Program; 5] =
    [Some(widget_at_api), Some(widget_to_shop), Some(widget_to_shop), Some(widget_to_shop), None];

/// The connection string the Postgres script starts from. Its host is one the fake account
/// accepts any credentials for.
pub const PG_URL: &str =
    "postgres://app:first-password-0123@db.example.com:6543/ledger?sslmode=require";

/// A Hyperdrive config for `url`, and a Worker binding it as `PG`.
fn ledger_db(stack: &mut Stack, url: &str, config: impl Fn(Hyperdrive) -> Hyperdrive) {
    let origin = gesta_iac_cloudflare::Origin::from_url(&Secret::new("LEDGER_URL", url)).unwrap();
    let pg = stack.add("pg", config(Hyperdrive::new(origin)));
    let api = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
        .hyperdrive("PG", &pg);
    stack.add("api", api);
}

/// A config, bound by a Worker.
pub fn pg_v1(stack: &mut Stack) {
    ledger_db(stack, PG_URL, |config| config);
}

/// A new password: the config is updated in place, and the Worker, which binds it by id, is not.
pub fn pg_v2(stack: &mut Stack) {
    let url = PG_URL.replace("first-password-0123", "second-password-4567");
    ledger_db(stack, &url, |config| config);
}

/// Caching on, with its own `max_age`: an update in place.
pub fn pg_v3(stack: &mut Stack) {
    let url = PG_URL.replace("first-password-0123", "second-password-4567");
    ledger_db(stack, &url, |config| config.caching(Caching::on().max_age(30)));
}

/// A fixed name: a create-first replace the Worker's binding follows.
pub fn pg_v4(stack: &mut Stack) {
    let url = PG_URL.replace("first-password-0123", "second-password-4567");
    ledger_db(stack, &url, |config| config.caching(Caching::on().max_age(30)).named("ledger-pg"));
}

pub const POSTGRES: [Program; 5] = [Some(pg_v1), Some(pg_v2), Some(pg_v3), Some(pg_v4), None];

/// A Worker binding `cache` as `CACHE`, under a fixed name if given.
fn edge_worker(
    stack: &mut Stack,
    cache: &gesta_iac::Handle<KvNamespace>,
    name: Option<&str>,
) -> gesta_iac::Handle<WorkerScript> {
    let api = WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01")
        .kv("CACHE", cache);
    stack.add(
        "api",
        match name {
            Some(name) => api.name(name),
            None => api,
        },
    )
}

/// A KV namespace, a Worker binding it, a route and a custom domain that point at the Worker.
pub fn edge_v1(stack: &mut Stack) {
    let cache = stack.add("cache", KvNamespace::new());
    let api = edge_worker(stack, &cache, None);
    stack.add("route", Route::new("api.example.com/*", &api));
    let domain = stack.add("domain", CustomDomain::new("www.example.com", &api));
    stack.output("url", domain.output::<String>("url"));
}

/// The namespace takes a fixed title (a rename in place: the Worker binds its id), the route a
/// new pattern (an update), and the Worker a fixed name: a create-first replace the route and
/// the custom domain follow, before the old Worker is deleted.
pub fn edge_v2(stack: &mut Stack) {
    let cache = stack.add("cache", KvNamespace::named("edge-cache"));
    let api = edge_worker(stack, &cache, Some("edge-api"));
    stack.add("route", Route::new("api.example.com/v2/*", &api));
    let domain = stack.add("domain", CustomDomain::new("www.example.com", &api));
    stack.output("url", domain.output::<String>("url"));
}

/// The route moves to another zone, named because its host is a wildcard's (a replace), and
/// the custom domain to a hostname in a zone under another of the account's (a replace).
pub fn edge_v3(stack: &mut Stack) {
    let cache = stack.add("cache", KvNamespace::named("edge-cache"));
    let api = edge_worker(stack, &cache, Some("edge-api"));
    stack.add("route", Route::new("*.example.org/v1/*", &api).zone("example.org"));
    let domain = stack.add("domain", CustomDomain::new("api.eu.example.com", &api));
    stack.output("url", domain.output::<String>("url"));
}

pub const EDGE: [Program; 4] = [Some(edge_v1), Some(edge_v2), Some(edge_v3), None];

pub fn program(p: &Program) -> Option<&dyn Fn(&mut Stack)> {
    p.as_ref().map(|f| f as &dyn Fn(&mut Stack))
}

/// Requests made, and the account's shape, after each step of [`SCRIPT`] without failures.
pub fn reference() -> (Vec<usize>, Vec<Vec<String>>) {
    reference_of(&SCRIPT)
}

/// Requests made, and the account's shape, after each step of `script` without failures.
pub fn reference_of(script: &[Program]) -> (Vec<usize>, Vec<Vec<String>>) {
    let world = World::default();
    let mut counts = Vec::new();
    let mut shapes = Vec::new();
    for p in script {
        let before = world.cloud.request_count();
        let (_, report) = run(&world.engine(), program(p)).unwrap();
        assert!(report.succeeded(), "{report:#?}");
        counts.push(world.cloud.request_count() - before);
        shapes.push(world.cloud.shape());
    }
    (counts, shapes)
}
