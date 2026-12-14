//! The script the providers' suites deploy: v1, v2 and v3 of a stack using every provider, then
//! a destroy.

use crucible_core::Migration;
use crucible_iac::{Secret, Stack};
use crucible_iac_cloudflare::{
    ConsumerSettings, D1Database, Module, Queue, QueueConsumer, QueueSettings, R2Bucket,
    SecretsStore, StoreSecret, WorkerScript,
};

use super::{World, run};

pub fn worker(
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
pub fn store_key(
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

pub type Program = Option<fn(&mut Stack)>;

pub const SCRIPT: [Program; 4] = [Some(v1), Some(v2), Some(v3), None];

pub fn program(p: &Program) -> Option<&dyn Fn(&mut Stack)> {
    p.as_ref().map(|f| f as &dyn Fn(&mut Stack))
}

/// Requests made, and the account's shape, after each step of [`SCRIPT`] without failures.
pub fn reference() -> (Vec<usize>, Vec<Vec<String>>) {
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
