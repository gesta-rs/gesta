//! The providers against a real Cloudflare account. Ignored by default; needs
//! `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`:
//!
//! ```text
//! cargo test -p gesta-iac-cloudflare --test live -- --ignored --nocapture
//! ```
//!
//! Under a fresh stage it deploys a D1 database, a queue, a small JS Worker (a Durable Object,
//! D1 and queue bindings, a var, two secrets, workers.dev) and the Worker's queue consumer; checks
//! them through the Worker; redeploys unchanged (no changes planned); deploys a second version
//! (new code, a second Durable Object class, one secret dropped, consumer settings changed); then
//! destroys everything and checks the account has nothing left under the stage's prefix. It
//! destroys even when a check fails. The Worker only answers requests carrying its secret token.
//!
//! A second test does the same for Secrets Store (the token needs Secrets Store read and write):
//! a secret in the account's store (adopted if the account has one, and then never deleted), read
//! by a Worker through its binding; a new value is an update of the secret alone, and the Worker
//! accepts it without being uploaded again.
//!
//! ```text
//! cargo test -p gesta-iac-cloudflare --test live secrets_store -- --ignored --nocapture
//! ```
//!
//! Another moves a Durable Object class with its data: a counter object is written, its class is
//! renamed with an alias (three deploys of one program), then transferred to a second Worker
//! (three more), and the counter is read back after every deploy; it must keep counting.
//!
//! ```text
//! cargo test -p gesta-iac-cloudflare --test live durable_object_classes -- --ignored --nocapture
//! ```
//!
//! A third covers operations. A bucket made through the API under a name the program fixes is
//! refused, then adopted with `--adopt`. A retained queue is forgotten by destroy and stays in the
//! account. The program then deploys again, its state is dropped, and nuke finds exactly what the
//! stage made, the forgotten queue among it, and deletes it.
//!
//! ```text
//! cargo test -p gesta-iac-cloudflare --test live operations -- --ignored --nocapture
//! ```
//!
//! `usage_reads_the_day_on_cloudflare` runs `usage`'s query for today, and
//! `the_analytics_schema_on_cloudflare` prints the Analytics types it relies on. Both read only,
//! and need the token permission Account Analytics: Read.
//!
//! ```text
//! cargo test -p gesta-iac-cloudflare --test live usage_reads -- --ignored --nocapture
//! cargo test -p gesta-iac-cloudflare --test live the_analytics_schema -- --ignored --nocapture
//! ```
//!
//! `hyperdrive_configs_on_cloudflare` needs `GESTA_LIVE_POSTGRES_URL` (a database reachable from
//! Cloudflare) and Hyperdrive edit on the token. It deploys a config and a Worker bound to it, has
//! the Worker open seven sockets to the config at once, then sends the API a read, an update, a
//! create under the taken name, a delete while bound, and a read after destroy, printing each
//! answer's status and codes. Nothing of the connection string prints.
//!
//! ```text
//! GESTA_LIVE_POSTGRES_URL=postgres://… cargo test -p gesta-iac-cloudflare --test live hyperdrive \
//!   -- --ignored --nocapture
//! ```
//!
//! `a_namespace_a_route_and_a_custom_domain_on_cloudflare` needs Workers KV Storage Write and
//! Zone Read on the token. It deploys a KV namespace bound to a Worker, which writes a key and
//! reads it back; renames the namespace and reads the key again; and plans a route in a zone the
//! account does not hold, which must fail the plan. It writes one KV key and no Durable Object
//! rows. With `GESTA_LIVE_ZONE` (a zone of the account; Workers Routes Write on it) it also
//! attaches a custom domain and a route on `{stage}.{zone}`, fetches the Worker there once its
//! certificate is issued, repairs a route changed outside gesta, replaces the Worker so both
//! follow it, nukes the stage without its state, makes it again from the state with
//! `--refresh`, and deletes the Worker under its route and its hostname. It prints each answer
//! Cloudflare gave where the docs are silent (the codes the providers' waits rest on, a delete
//! of a bound namespace, what a deleted Worker takes with it), and the zone only as `<zone>`.
//! About a minute.
//!
//! ```text
//! GESTA_LIVE_ZONE=… cargo test -p gesta-iac-cloudflare --test live a_namespace -- --ignored \
//!   --nocapture
//! ```
//!
//! `nothing_is_left_under_the_prefixes` lists scripts, D1 databases, queues, R2 buckets, KV
//! namespaces, custom domains, Hyperdrive configs and Durable Object namespaces whose names start with one of
//! `GESTA_LIVE_PREFIXES` (comma-separated; each must start with `bank-`, `bank-ops-`, `smoke-` or
//! `gesta-state-`), and fails if any remain. It reads only.
//!
//! ```text
//! GESTA_LIVE_PREFIXES=bank-m16w-,bank-m16pg- cargo test -p gesta-iac-cloudflare --test live \
//!   nothing_is_left -- --ignored --nocapture
//! ```

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use futures_util::future::LocalBoxFuture;
use gesta_iac::Resource;
use gesta_iac::{
    Action, Engine, MemoryStore, NukeOptions, Plan, PlanOptions, Report, Secret, Stack, StageId,
};
use gesta_iac_cloudflare::{
    Api, ApiError, Body, ConsumerSettings, CustomDomain, D1Database, Http, Hyperdrive, KvNamespace,
    Module, Origin, Part, Queue, QueueConsumer, R2Bucket, Request, Response, Route, SecretsStore,
    StoreSecret, Transport, WorkerScript, providers,
};
use serde_json::{Value as Json, json};

const STACK: &str = "smoke";

fn worker_js(version: &str, second_class: bool) -> String {
    let second = if second_class {
        "export class Second extends DurableObject { async fetch() { return new Response('second'); } }"
    } else {
        ""
    };
    format!(
        r#"import {{ DurableObject }} from "cloudflare:workers";
export class Counter extends DurableObject {{
  async fetch() {{
    const n = ((await this.ctx.storage.get("n")) ?? 0) + 1;
    await this.ctx.storage.put("n", n);
    return new Response(String(n));
  }}
}}
{second}
export default {{
  async fetch(request, env) {{
    const given = new TextEncoder().encode(request.headers.get("authorization") ?? "");
    const wanted = new TextEncoder().encode(`Bearer ${{env.ACCESS}}`);
    if (given.byteLength !== wanted.byteLength || !crypto.subtle.timingSafeEqual(given, wanted)) {{
      return new Response("unauthorized", {{ status: 401 }});
    }}
    const one = (await env.DB.prepare("select 1 as one").first()).one;
    await env.JOBS.send({{ at: Date.now() }});
    const stub = env.COUNTER.get(env.COUNTER.idFromName("c"));
    const counter = Number(await (await stub.fetch("https://do/")).text());
    return Response.json({{
      version: "{version}", one, counter, greeting: env.GREETING,
      extra: env.EXTRA !== undefined, second: env.SECOND !== undefined,
    }});
  }},
  async queue(batch) {{ batch.ackAll(); }},
}};
"#
    )
}

struct Keys {
    access: Secret,
    access_value: String,
    extra: Secret,
}

fn program(version: u32, keys: &Keys) -> impl Fn(&mut Stack) + '_ {
    move |stack: &mut Stack| {
        let db = stack.add("db", D1Database::default());
        let jobs = stack.add("jobs", Queue::default());
        let v2 = version >= 2;
        let mut worker = WorkerScript::new(
            Module::text("index.js", worker_js(&format!("v{version}"), v2)),
            "2026-11-01",
        )
        .durable_object("COUNTER", "Counter")
        .d1("DB", &db)
        .queue("JOBS", &jobs)
        .var("GREETING", "hello")
        .secret("ACCESS", keys.access.clone())
        .workers_dev(true);
        if v2 {
            worker = worker.durable_object("SECOND", "Second");
        } else {
            worker = worker.secret("EXTRA", keys.extra.clone());
        }
        let worker = stack.add("worker", worker);
        let settings = ConsumerSettings {
            batch_size: Some(if v2 { 5 } else { 10 }),
            max_wait_time_ms: Some(1000),
            ..ConsumerSettings::default()
        };
        stack.add("consumer", QueueConsumer::new(&jobs, &worker).settings(settings));
        stack.output("url", worker.output::<String>("url"));
    }
}

async fn deploy(
    engine: &Engine<&MemoryStore>,
    stage: &StageId,
    program: Option<&dyn Fn(&mut Stack)>,
) -> (Plan, Report) {
    let session = engine.open(stage).await.unwrap();
    let plan = match program {
        Some(program) => {
            let mut stack = session.stack().await;
            program(&mut stack);
            session.plan(&stack).await.unwrap()
        }
        None => session.plan_destroy().await.unwrap(),
    };
    println!("{plan}");
    let started = Instant::now();
    let report = session.apply(&plan).await.unwrap();
    for step in report.changes() {
        println!("  {:<28} {}  {:?}", step.action.to_string(), step.fqn, step.result);
    }
    println!("  ({:.1}s)", started.elapsed().as_secs_f64());
    (plan, report)
}

/// GET the Worker until it answers with `version` (new code and routes take a moment). An error,
/// not a panic, so the test still destroys what it deployed.
fn fetch_until(url: &str, token: &str, version: &str) -> Result<Json, String> {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(20)))
        .build()
        .into();
    let started = Instant::now();
    let mut last = String::new();
    while started.elapsed() < Duration::from_secs(120) {
        if let Ok(response) =
            agent.get(url).header("authorization", format!("Bearer {token}")).call()
        {
            let status = response.status().as_u16();
            let text = response.into_body().read_to_string().unwrap_or_default();
            if status == 200
                && let Ok(json) = serde_json::from_str::<Json>(&text)
                && json["version"] == version
            {
                return Ok(json);
            }
            last = format!("{status} {}", text.chars().take(200).collect::<String>());
        }
        std::thread::sleep(Duration::from_secs(2));
    }
    Err(format!("the Worker never answered with {version}; last: {last}"))
}

/// Names under `prefix` that are still in the account: scripts, databases, queues, Hyperdrive
/// configs, KV namespaces, custom domains by their Worker, and Durable Object namespaces by
/// their script.
async fn leftovers(api: &Api, prefix: &str) -> Vec<String> {
    let mut names = Vec::new();
    for (path, key) in [
        ("/workers/scripts", "id"),
        ("/d1/database", "name"),
        ("/queues", "queue_name"),
        ("/hyperdrive/configs", "name"),
        ("/storage/kv/namespaces", "title"),
        ("/workers/domains", "service"),
        ("/workers/durable_objects/namespaces", "script"),
    ] {
        for item in api.list(&Request::get(path)).await.unwrap() {
            if let Some(name) = item[key].as_str().filter(|n| n.starts_with(prefix)) {
                names.push(format!("{path}: {name}"));
            }
        }
    }
    names
}

async fn checks(engine: &Engine<&MemoryStore>, stage: &StageId, keys: &Keys) -> Result<(), String> {
    let v1 = program(1, keys);
    let (_, report) = deploy(engine, stage, Some(&v1)).await;
    if !report.succeeded() {
        return Err(format!("v1 deploy failed: {report:#?}"));
    }
    let url = report.outputs["url"].as_str().ok_or("no url output")?.to_owned();
    let first = fetch_until(&url, &keys.access_value, "v1")?;
    println!(
        "v1 answered: one={} counter={} extra={}",
        first["one"], first["counter"], first["extra"]
    );
    if first["one"] != 1
        || first["greeting"] != "hello"
        || first["extra"] != true
        || first["second"] != false
    {
        return Err(format!("unexpected v1 answer: {first}"));
    }

    // Unchanged: nothing to do.
    let session = engine.open(stage).await.unwrap();
    let mut stack = session.stack().await;
    v1(&mut stack);
    let again = session.plan(&stack).await.unwrap();
    drop(session);
    if again.has_changes() {
        return Err(format!("an unchanged redeploy plans changes:\n{again}"));
    }

    let v2 = program(2, keys);
    let (plan, report) = deploy(engine, stage, Some(&v2)).await;
    if !report.succeeded() {
        return Err(format!("v2 deploy failed: {report:#?}"));
    }
    let s = plan.summary();
    if (s.create, s.update, s.replace, s.delete) != (0, 2, 0, 0) {
        return Err(format!("v2 should update the worker and the consumer only:\n{plan}"));
    }
    let second = fetch_until(&url, &keys.access_value, "v2")?;
    println!(
        "v2 answered: counter={} extra={} second={}",
        second["counter"], second["extra"], second["second"]
    );
    if second["extra"] != false || second["second"] != true {
        return Err(format!("unexpected v2 answer (dropped secret still bound?): {second}"));
    }
    if second["counter"].as_u64() <= first["counter"].as_u64() {
        return Err(format!(
            "the Durable Object lost its state across the update: {first} then {second}"
        ));
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "deploys to a real Cloudflare account"]
async fn deploy_update_and_destroy_on_cloudflare() {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let stage = StageId::new(STACK, format!("t{now}")).unwrap();
    let prefix = format!("{STACK}-t{now}-");
    println!("stage {stage} (resource names start with {prefix})");

    let access_value = format!("{:x}{:x}", now, std::process::id()) + &"k".repeat(24);
    let keys = Keys {
        access: Secret::new("ACCESS", access_value.clone()),
        access_value,
        extra: Secret::new("EXTRA", format!("extra-{now}")),
    };
    let api = Api::from_env();
    let store = MemoryStore::new();
    let engine = Engine::new(&store, providers(&api));

    let outcome = checks(&engine, &stage, &keys).await;

    let (_, report) = deploy(&engine, &stage, None).await;
    let left = leftovers(&api, &prefix).await;
    outcome.unwrap();
    assert!(report.succeeded(), "destroy failed: {report:#?}");
    assert!(left.is_empty(), "left behind: {left:#?}");
}

/// A Worker that answers only requests carrying the value of its store secret `KEY`.
const STORE_WORKER_JS: &str = r#"export default {
  async fetch(request, env) {
    const key = await env.KEY.get();
    const given = new TextEncoder().encode(request.headers.get("authorization") ?? "");
    const wanted = new TextEncoder().encode(`Bearer ${key}`);
    if (given.byteLength !== wanted.byteLength || !crypto.subtle.timingSafeEqual(given, wanted)) {
      return new Response("unauthorized", { status: 401 });
    }
    return Response.json({ version: "store" });
  },
};
"#;

fn store_program(key: &Secret) -> impl Fn(&mut Stack) + '_ {
    move |stack: &mut Stack| {
        let store = stack.add("store", SecretsStore::default());
        let secret = stack.add("key", StoreSecret::new(&store, key.clone()));
        let worker = WorkerScript::new(Module::text("index.js", STORE_WORKER_JS), "2026-11-01")
            .store_secret("KEY", &secret)
            .workers_dev(true);
        let worker = stack.add("worker", worker);
        stack.output("url", worker.output::<String>("url"));
    }
}

/// Stores and store secrets under `prefix` that are still in the account.
async fn store_leftovers(api: &Api, prefix: &str) -> Vec<String> {
    let mut names = Vec::new();
    for store in api.list(&Request::get("/secrets_store/stores")).await.unwrap() {
        let (Some(id), Some(name)) = (store["id"].as_str(), store["name"].as_str()) else {
            continue;
        };
        if name.starts_with(prefix) {
            names.push(format!("store: {name}"));
        }
        let path = format!("/secrets_store/stores/{id}/secrets");
        for secret in api.list(&Request::get(path).query("search", prefix)).await.unwrap() {
            if let Some(name) = secret["name"].as_str().filter(|n| n.starts_with(prefix)) {
                names.push(format!("store secret: {name}"));
            }
        }
    }
    names
}

async fn store_checks(
    engine: &Engine<&MemoryStore>,
    stage: &StageId,
    values: [&str; 2],
) -> Result<(), String> {
    let first = Secret::new("KEY", values[0]);
    let v1 = store_program(&first);
    let (_, report) = deploy(engine, stage, Some(&v1)).await;
    if !report.succeeded() {
        return Err(format!("deploy failed: {report:#?}"));
    }
    let url = report.outputs["url"].as_str().ok_or("no url output")?.to_owned();
    fetch_until(&url, values[0], "store")?;
    println!("the Worker accepts the first value");

    let second = Secret::new("KEY", values[1]);
    let v2 = store_program(&second);
    let (plan, report) = deploy(engine, stage, Some(&v2)).await;
    if !report.succeeded() {
        return Err(format!("the new value's deploy failed: {report:#?}"));
    }
    let s = plan.summary();
    if (s.create, s.update, s.replace, s.delete) != (0, 1, 0, 0) {
        return Err(format!("a new value should update the store secret only:\n{plan}"));
    }
    fetch_until(&url, values[1], "store")?;
    println!("the Worker accepts the second value, with no new upload");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "deploys to a real Cloudflare account, and needs Secrets Store permissions"]
async fn a_secrets_store_secret_on_cloudflare() {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let stage = StageId::new(STACK, format!("s{now}")).unwrap();
    let prefix = format!("{STACK}-s{now}-");
    println!("stage {stage} (resource names start with {prefix})");

    let first = format!("{:x}{:x}", now, std::process::id()) + &"a".repeat(24);
    let second = format!("{:x}{:x}", now, std::process::id()) + &"b".repeat(24);
    let api = Api::from_env();
    let store = MemoryStore::new();
    let engine = Engine::new(&store, providers(&api));

    let outcome = store_checks(&engine, &stage, [&first, &second]).await;

    let (_, report) = deploy(&engine, &stage, None).await;
    let mut left = leftovers(&api, &prefix).await;
    left.extend(store_leftovers(&api, &prefix).await);
    outcome.unwrap();
    assert!(report.succeeded(), "destroy failed: {report:#?}");
    assert!(left.is_empty(), "left behind: {left:#?}");
}

/// A Worker that consumes a queue and binds a database: enough for nuke's order to matter.
const OPS_WORKER_JS: &str = r#"export default {
  async fetch() { return new Response("ok"); },
  async queue(batch) { batch.ackAll(); },
};
"#;

/// A retained queue, a consumed queue, a database and a Worker; with `taken`, a bucket under a
/// fixed name too.
fn ops_program(prefix: &str, taken: bool) -> impl Fn(&mut Stack) + '_ {
    move |stack: &mut Stack| {
        if taken {
            stack.add("taken", R2Bucket::named(format!("{prefix}taken")));
        }
        let kept = stack.add("kept", Queue::default());
        stack.retain(&kept);
        let jobs = stack.add("jobs", Queue::default());
        let db = stack.add("db", D1Database::default());
        let worker =
            WorkerScript::new(Module::text("index.js", OPS_WORKER_JS), "2026-11-01").d1("DB", &db);
        let worker = stack.add("worker", worker);
        stack.add("consumer", QueueConsumer::new(&jobs, &worker));
    }
}

/// Plan `program` with `options` and, if the plan stands, apply it.
async fn deploy_with(
    engine: &Engine<&MemoryStore>,
    stage: &StageId,
    program: &dyn Fn(&mut Stack),
    options: PlanOptions,
) -> Result<(Plan, Report), String> {
    let session = engine.open(stage).await.map_err(|e| e.to_string())?;
    let mut stack = session.stack().await;
    program(&mut stack);
    let plan = session.plan_with_options(&stack, &[], options).await.map_err(|e| e.to_string())?;
    println!("{plan}");
    let report = session.apply(&plan).await.map_err(|e| e.to_string())?;
    for step in report.changes() {
        println!("  {:<28} {}  {:?}", step.action.to_string(), step.fqn, step.result);
    }
    Ok((plan, report))
}

/// Names of queues under `prefix` in the account.
async fn queues(api: &Api, prefix: &str) -> Vec<String> {
    let listed = api.list(&Request::get("/queues")).await.unwrap_or_default();
    listed
        .iter()
        .filter_map(|q| q["queue_name"].as_str())
        .filter(|n| n.starts_with(prefix))
        .map(str::to_owned)
        .collect()
}

/// R2 buckets under `prefix` that are still in the account.
async fn bucket_leftovers(api: &Api, prefix: &str) -> Vec<String> {
    let request = Request::get("/r2/buckets").query("name_contains", prefix);
    let body = api.send(&request).await.unwrap();
    let buckets = body.pointer("/result/buckets").and_then(Json::as_array).cloned();
    buckets
        .unwrap_or_default()
        .iter()
        .filter_map(|b| b["name"].as_str())
        .filter(|n| n.starts_with(prefix))
        .map(|n| format!("/r2/buckets: {n}"))
        .collect()
}

async fn ops_checks(
    api: &Api,
    engine: &Engine<&MemoryStore>,
    stage: &StageId,
    prefix: &str,
) -> Result<(), String> {
    // A bucket made outside gesta, under the name the program fixes.
    let taken = format!("{prefix}taken");
    api.call(&Request::post("/r2/buckets", json!({ "name": taken })))
        .await
        .map_err(|e| format!("could not make the outside bucket: {e}"))?;
    let program = ops_program(prefix, true);
    match deploy_with(engine, stage, &program, PlanOptions::default()).await {
        Err(e) if e.contains("\"taken\"") && e.contains("--adopt") => println!("refused: {e}"),
        Err(e) => return Err(format!("unexpected failure: {e}")),
        Ok((plan, _)) => return Err(format!("the outside bucket was not refused:\n{plan}")),
    }
    let adopt = PlanOptions { adopt: true, ..PlanOptions::default() };
    let (plan, report) = deploy_with(engine, stage, &program, adopt).await?;
    if !report.succeeded() || plan.summary().adopt != 1 {
        return Err(format!("the adopting deploy should adopt 1 and succeed: {report:#?}"));
    }

    // Destroy forgets the retained queue and deletes the rest, the adopted bucket included.
    let (plan, report) = deploy(engine, stage, None).await;
    let kept_action = plan.steps().iter().find(|s| s.fqn == "kept").map(|s| s.action);
    if !report.succeeded() || kept_action != Some(Action::Forget) {
        return Err(format!("destroy should forget kept and succeed: {report:#?}"));
    }
    let forgotten = queues(api, &format!("{prefix}kept-")).await;
    if forgotten.len() != 1 {
        return Err(format!("the retained queue should stay in the account: {forgotten:?}"));
    }
    println!("forgotten, and still in the account: {}", forgotten[0]);
    if !bucket_leftovers(api, prefix).await.is_empty() {
        return Err("destroy left the adopted bucket".into());
    }

    // Deploy again, drop the state, and nuke from the cloud alone.
    let (_, report) = deploy(engine, stage, Some(&ops_program(prefix, false))).await;
    if !report.succeeded() {
        return Err(format!("the second deploy failed: {report:#?}"));
    }
    let empty = MemoryStore::new();
    let lost = Engine::new(&empty, providers(api));
    let session = lost.open(stage).await.map_err(|e| e.to_string())?;
    let nuke = session.plan_nuke(NukeOptions::default()).await.map_err(|e| e.to_string())?;
    println!("{nuke}");
    let mut found: BTreeMap<String, usize> = BTreeMap::new();
    for entry in nuke.entries() {
        if let Some(why) = &entry.keep {
            return Err(format!("nuke kept {} ({why})", entry.name));
        }
        *found.entry(entry.resource_type.clone()).or_default() += 1;
    }
    let wanted: BTreeMap<String, usize> = [
        ("Cloudflare.D1Database", 1),
        ("Cloudflare.Queue", 3),
        ("Cloudflare.QueueConsumer", 1),
        ("Cloudflare.WorkerScript", 1),
    ]
    .into_iter()
    .map(|(t, n)| (t.to_owned(), n))
    .collect();
    if found != wanted {
        return Err(format!("nuke should find exactly what the stage made: {found:?}"));
    }
    if !nuke.entries().iter().any(|e| e.name == forgotten[0]) {
        return Err(format!("nuke did not find the forgotten queue {}", forgotten[0]));
    }
    let started = Instant::now();
    let report = session.nuke(&nuke).await.map_err(|e| e.to_string())?;
    println!("{report}  ({:.1}s)", started.elapsed().as_secs_f64());
    if !report.succeeded() {
        return Err(format!("nuke failed: {report}"));
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "deploys to a real Cloudflare account"]
async fn operations_adopt_retain_and_nuke_on_cloudflare() {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let stage = StageId::new(STACK, format!("o{now}")).unwrap();
    let prefix = format!("{STACK}-o{now}-");
    println!("stage {stage} (resource names start with {prefix})");

    let api = Api::from_env();
    let store = MemoryStore::new();
    let engine = Engine::new(&store, providers(&api));

    let outcome = ops_checks(&api, &engine, &stage, &prefix).await;

    // Whatever happened: nuke the stage from no state, then the outside bucket by name.
    let empty = MemoryStore::new();
    let sweeper = Engine::new(&empty, providers(&api));
    let session = sweeper.open(&stage).await.unwrap();
    let sweep = session.plan_nuke(NukeOptions { empty_buckets: true }).await.unwrap();
    let swept = session.nuke(&sweep).await.unwrap();
    drop(session);
    let _ = api.call(&Request::delete(format!("/r2/buckets/{prefix}taken"))).await;
    let mut left = leftovers(&api, &prefix).await;
    left.extend(bucket_leftovers(&api, &prefix).await);
    outcome.unwrap();
    assert!(swept.succeeded(), "the sweep failed: {swept}");
    assert!(left.is_empty(), "left behind: {left:#?}");
}

/// A Worker whose class `class` counts, reached through the binding `COUNTER`.
fn counter_js(class: &str, version: &str) -> String {
    format!(
        r#"import {{ DurableObject }} from "cloudflare:workers";
export class {class} extends DurableObject {{
  async fetch() {{
    const n = ((await this.ctx.storage.get("n")) ?? 0) + 1;
    await this.ctx.storage.put("n", n);
    return new Response(String(n));
  }}
}}
export default {{
  async fetch(request, env) {{
    const given = new TextEncoder().encode(request.headers.get("authorization") ?? "");
    const wanted = new TextEncoder().encode(`Bearer ${{env.ACCESS}}`);
    if (given.byteLength !== wanted.byteLength || !crypto.subtle.timingSafeEqual(given, wanted)) {{
      return new Response("unauthorized", {{ status: 401 }});
    }}
    const stub = env.COUNTER.get(env.COUNTER.idFromName("c"));
    return Response.json({{ version: "{version}", n: Number(await (await stub.fetch("https://do/")).text()) }});
  }},
}};
"#
    )
}

/// `api` hosts the counter: as `Counter` (`phase` 0), renamed to `Tally` (1), then moving to
/// `shop` (2).
fn classes_program(phase: u32, access: &Secret) -> impl Fn(&mut Stack) + '_ {
    move |stack: &mut Stack| {
        let class = if phase == 0 { "Counter" } else { "Tally" };
        let code = counter_js(class, &format!("phase {phase}"));
        let mut api = WorkerScript::new(Module::text("index.js", code.clone()), "2026-11-01")
            .durable_object("COUNTER", class)
            .secret("ACCESS", access.clone())
            .workers_dev(true);
        if phase >= 1 {
            api = api.rename_class_aliased("Counter", "Tally");
        }
        if phase < 2 {
            let api = stack.add("api", api);
            stack.output("url", api.output::<String>("url"));
            return;
        }
        let shop_handle = stack.handle::<WorkerScript>("shop");
        let api = stack.add("api", api.transfer_class("Tally", &shop_handle));
        let shop = WorkerScript::new(Module::text("index.js", code), "2026-11-01")
            .receive_class("COUNTER", "Tally", &api)
            .secret("ACCESS", access.clone())
            .workers_dev(true);
        stack.add("shop", shop);
        stack.output("url", api.output::<String>("url"));
    }
}

/// Wraps the real transport and keeps what Cloudflare answered to each Worker upload (a
/// multipart `PUT /workers/scripts/{name}`): its `exports_reconciliation`, or its errors.
struct Uploads {
    http: Http,
    answers: Rc<RefCell<Vec<String>>>,
}

impl Transport for Uploads {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        Box::pin(async move {
            let answer = self.http.send(request).await;
            let upload = matches!(request.body, Body::Multipart(_))
                && request.path.starts_with("/workers/scripts/")
                && request.path.matches('/').count() == 3;
            if let (true, Ok(response)) = (upload, &answer) {
                let script = request.path.rsplit('/').next().unwrap_or_default();
                let reconciliation = response.body.pointer("/result/exports_reconciliation");
                let errors = response.body.get("errors").cloned().unwrap_or(Json::Null);
                self.answers.borrow_mut().push(format!(
                    "{script}: HTTP {} exports_reconciliation={} errors={errors}",
                    response.status,
                    reconciliation.cloned().unwrap_or(Json::Null),
                ));
            }
            answer
        })
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

async fn classes_checks(
    engine: &Engine<&MemoryStore>,
    stage: &StageId,
    access: &Secret,
    token: &str,
    answers: &RefCell<Vec<String>>,
) -> Result<Vec<u64>, String> {
    let mut counts = Vec::new();
    for (phase, deploys) in [(0, 1), (1, 3), (2, 3)] {
        let program = classes_program(phase, access);
        for deploy_number in 1..=deploys {
            let (_, report) = deploy(engine, stage, Some(&program)).await;
            for answer in answers.borrow_mut().drain(..) {
                println!("  phase {phase}, deploy {deploy_number}: {answer}");
            }
            if !report.succeeded() {
                return Err(format!("phase {phase} failed: {report:#?}"));
            }
            let url = report.outputs["url"].as_str().ok_or("no url output")?.to_owned();
            let answer = fetch_until(&url, token, &format!("phase {phase}"))?;
            let n = answer["n"].as_u64().ok_or(format!("no count: {answer}"))?;
            if counts.last().is_some_and(|last| n <= *last) {
                return Err(format!("the counter lost its data: {counts:?} then {n}"));
            }
            counts.push(n);
        }
    }
    Ok(counts)
}

/// The counter keeps counting through a rename and a transfer. Each upload's answer is printed,
/// with the phase and deploy, to settle what M17 left to the real API:
///
/// - what it answers to a repeated `transferred` tombstone after its commit (stale, or
///   `transferred_pending_not_found`);
/// - whether a source may send `transferred` while its code still exports the class;
/// - whether a binding with `script_name` to the target is accepted in the upload that commits;
/// - at each deploy, the `removable_entries` it lists, and whether a tombstone is listed while
///   its class is still in code.
#[tokio::test(flavor = "current_thread")]
#[ignore = "deploys to a real Cloudflare account"]
async fn durable_object_classes_keep_their_data() {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let stage = StageId::new(STACK, format!("c{now}")).unwrap();
    let prefix = format!("{STACK}-c{now}-");
    println!("stage {stage} (resource names start with {prefix})");
    let token = format!("{:x}{:x}", now, std::process::id()) + &"k".repeat(24);
    let access = Secret::new("ACCESS", token.clone());
    let answers = Rc::new(RefCell::new(Vec::new()));
    let api = Api::new(Uploads { http: Http::from_env(), answers: answers.clone() });
    let store = MemoryStore::new();
    let engine = Engine::new(&store, providers(&api));

    let outcome = classes_checks(&engine, &stage, &access, &token, &answers).await;

    let (_, report) = deploy(&engine, &stage, None).await;
    let left = leftovers(&api, &prefix).await;
    println!("counts: {outcome:?}");
    outcome.unwrap();
    assert!(report.succeeded(), "destroy failed: {report:#?}");
    assert!(left.is_empty(), "left behind: {left:#?}");
}

/// The Analytics API's types for Durable Objects, D1 and Hyperdrive, with their fields and
/// filter fields: what `usage` may query. Reads only.
#[tokio::test(flavor = "current_thread")]
#[ignore = "reads a real Cloudflare account's analytics schema"]
async fn the_analytics_schema_on_cloudflare() {
    let api = Api::from_env();
    let all = api.send(&Request::graphql("{ __schema { types { name } } }", json!({}))).await;
    let all = all.unwrap();
    if let Some(errors) = all.get("errors").filter(|e| !e.is_null()) {
        panic!("the schema query failed: {errors}");
    }
    let types = all.pointer("/data/__schema/types").and_then(Json::as_array).expect("types");
    let wanted = |name: &str| {
        let name = name.to_ascii_lowercase();
        name.starts_with("account")
            && ["durableobjects", "d1", "hyperdrive"].iter().any(|part| name.contains(part))
    };
    let query =
        "query ($name: String!) { __type(name: $name) { fields { name } inputFields { name } } }";
    for name in types.iter().filter_map(|t| t["name"].as_str()).filter(|n| wanted(n)) {
        let found = api.send(&Request::graphql(query, json!({ "name": name }))).await.unwrap();
        let names = |key: &str| -> Vec<String> {
            let list = found.pointer(&format!("/data/__type/{key}")).and_then(Json::as_array);
            list.into_iter()
                .flatten()
                .filter_map(|field| field["name"].as_str().map(str::to_owned))
                .collect()
        };
        println!("{name}: {} | {}", names("fields").join(" "), names("inputFields").join(" "));
    }
}

/// `usage`'s query against the account: the schema must accept it. Reads only.
#[tokio::test(flavor = "current_thread")]
#[ignore = "reads a real Cloudflare account's analytics"]
async fn usage_reads_the_day_on_cloudflare() {
    let today = gesta_iac_cloudflare::today_utc();
    let usage = gesta_iac_cloudflare::read_usage(&Api::from_env(), &today).await.unwrap();
    println!(
        "{today}: Durable Objects {:?}, D1 {:?}, Hyperdrive {:?}",
        usage.durable_objects, usage.d1, usage.hyperdrive
    );
}

/// A Worker that opens seven sockets at once to its Hyperdrive binding's host, and reports how
/// each fared after five seconds: Workers allow six open connections a request.
const SOCKETS_JS: &str = r#"import { connect } from "cloudflare:sockets";
export default {
  async fetch(request, env) {
    const given = new TextEncoder().encode(request.headers.get("authorization") ?? "");
    const wanted = new TextEncoder().encode(`Bearer ${env.ACCESS}`);
    if (given.byteLength !== wanted.byteLength || !crypto.subtle.timingSafeEqual(given, wanted)) {
      return new Response("unauthorized", { status: 401 });
    }
    const sockets = [], outcomes = [];
    for (let i = 0; i < 7; i++) {
      const socket = connect({ hostname: env.PG.host, port: env.PG.port });
      sockets.push(socket);
      outcomes.push(Promise.race([
        socket.opened.then(() => "opened", (e) => `failed: ${e.message}`),
        new Promise((done) => setTimeout(() => done("waiting after 5 s"), 5000)),
      ]));
    }
    const seen = await Promise.all(outcomes);
    await Promise.all(sockets.map((s) => s.close().catch(() => {})));
    return Response.json({ version: "sockets", seen });
  },
};
"#;

fn sockets_program<'a>(url: &'a Secret, access: &'a Secret) -> impl Fn(&mut Stack) + 'a {
    move |stack: &mut Stack| {
        let pg = stack.add("pg", Hyperdrive::from_url(url).unwrap());
        let worker = WorkerScript::new(Module::text("index.js", SOCKETS_JS), "2026-11-01")
            .hyperdrive("PG", &pg)
            .secret("ACCESS", access.clone())
            .workers_dev(true);
        let worker = stack.add("hd", worker);
        stack.output("url", worker.output::<String>("url"));
    }
}

/// An answer's status and codes, with the origin's host, user and password taken out.
fn answer(result: &Result<Json, ApiError>, origin: &Origin) -> String {
    let text = match result {
        Ok(body) => format!("ok {}", body.get("result").map_or(Json::Null, |r| r["name"].clone())),
        Err(e) => {
            let codes: Vec<String> =
                e.errors.iter().map(|m| format!("[{}] {}", m.code, m.message)).collect();
            format!("HTTP {} {}", e.status, codes.join("; "))
        }
    };
    let mut text = text.replace(&origin.host, "<host>").replace(&origin.user, "<user>");
    if let Ok(password) = origin.password.reveal() {
        text = text.replace(&password, "<password>");
    }
    text
}

async fn hyperdrive_checks(
    engine: &Engine<&MemoryStore>,
    api: &Api,
    stage: &StageId,
    url: &Secret,
    access: &Secret,
    token: &str,
) -> Result<(), String> {
    let origin = Origin::from_url(url)?;
    let program = sockets_program(url, access);
    let (_, report) = deploy(engine, stage, Some(&program)).await;
    if !report.succeeded() {
        return Err(format!("the deploy failed: {report:#?}"));
    }
    let worker = report.outputs["url"].as_str().ok_or("no url output")?.to_owned();
    let seen = fetch_until(&worker, token, "sockets")?;
    println!("1. seven sockets at once: {}", seen["seen"]);
    let rows = engine.read(stage).await.map_err(|e| e.to_string())?;
    let config = rows
        .iter()
        .find(|row| row.resource_type == Hyperdrive::TYPE)
        .and_then(|row| row.attrs.clone())
        .ok_or("no Hyperdrive config in the state")?;
    let (id, name) = (config["id"].as_str().unwrap_or_default(), config["name"].clone());
    let path = format!("/hyperdrive/configs/{id}");
    println!("2. read: {}", answer(&api.send(&Request::get(&path)).await, &origin));
    let patch = Request::patch(&path, json!({ "caching": { "disabled": true } }));
    println!("3. update: {}", answer(&api.send(&patch).await, &origin));
    let password = origin.password.reveal().map_err(|e| e.to_string())?;
    let taken = Request::post(
        "/hyperdrive/configs",
        json!({ "name": name, "origin": {
            "scheme": origin.scheme, "host": origin.host, "port": origin.port,
            "database": origin.database, "user": origin.user, "password": password,
        } }),
    );
    let created = api.send(&taken).await;
    println!("4. create under the taken name: {}", answer(&created, &origin));
    if let Ok(body) = &created
        && let Some(extra) = body.pointer("/result/id").and_then(Json::as_str)
    {
        // Not expected; if it happened, leave nothing behind.
        let removed = api.send(&Request::delete(format!("/hyperdrive/configs/{extra}"))).await;
        println!("   removed the second config: {}", answer(&removed, &origin));
    }
    println!(
        "5. delete while bound: {}",
        answer(&api.send(&Request::delete(&path)).await, &origin)
    );
    let (_, report) = deploy(engine, stage, None).await;
    println!("6. destroy: {}", if report.succeeded() { "ok" } else { "failed" });
    println!("7. read after destroy: {}", answer(&api.send(&Request::get(&path)).await, &origin));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "deploys to a real Cloudflare account and connects to GESTA_LIVE_POSTGRES_URL"]
async fn hyperdrive_configs_on_cloudflare() {
    let Ok(url) = std::env::var("GESTA_LIVE_POSTGRES_URL") else {
        println!("skipped: GESTA_LIVE_POSTGRES_URL is not set");
        return;
    };
    let url = Secret::new("GESTA_LIVE_POSTGRES_URL", url);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let stage = StageId::new(STACK, format!("h{now}")).unwrap();
    let prefix = format!("{STACK}-h{now}-");
    println!("stage {stage} (resource names start with {prefix})");
    let token = format!("{:x}{:x}", now, std::process::id()) + &"k".repeat(24);
    let access = Secret::new("ACCESS", token.clone());
    let api = Api::from_env();
    let store = MemoryStore::new();
    let engine = Engine::new(&store, providers(&api));

    let outcome = hyperdrive_checks(&engine, &api, &stage, &url, &access, &token).await;

    // Destroyed already when the checks ran to the end; a second destroy plans nothing.
    let (_, report) = deploy(&engine, &stage, None).await;
    let left = leftovers(&api, &prefix).await;
    outcome.unwrap();
    assert!(report.succeeded(), "destroy failed: {report:#?}");
    assert!(left.is_empty(), "8. left behind: {left:#?}");
    println!("8. nothing left under {prefix}");
}

/// Reads and writes one key of its KV namespace, and says which version answered.
const KV_JS: &str = r#"export default {
  async fetch(request, env) {
    const given = new TextEncoder().encode(request.headers.get("authorization") ?? "");
    const wanted = new TextEncoder().encode(`Bearer ${env.ACCESS}`);
    if (given.byteLength !== wanted.byteLength || !crypto.subtle.timingSafeEqual(given, wanted)) {
      return new Response("unauthorized", { status: 401 });
    }
    const url = new URL(request.url);
    const put = url.searchParams.get("put");
    if (put !== null) await env.CACHE.put("greeting", put);
    return Response.json({
      version: env.VERSION, path: url.pathname, greeting: await env.CACHE.get("greeting"),
    });
  },
};
"#;

/// The edge stack. v1: a namespace under a derived title, bound to a Worker. v2: the namespace
/// renamed. v3, with a zone: the Worker replaced under a fixed name. With a zone, every version
/// has a custom domain on `host` and a route on `host/routed/*`.
fn edge_program<'a>(
    version: u32,
    prefix: &'a str,
    access: &'a Secret,
    host: Option<&'a str>,
) -> impl Fn(&mut Stack) + 'a {
    move |stack: &mut Stack| {
        let cache = match version {
            1 => KvNamespace::new(),
            _ => KvNamespace::named(format!("{prefix}renamed")),
        };
        let cache = stack.add("cache", cache);
        let mut worker = WorkerScript::new(Module::text("index.js", KV_JS), "2026-11-01")
            .kv("CACHE", &cache)
            .var("VERSION", format!("v{version}"))
            .secret("ACCESS", access.clone())
            .workers_dev(true);
        if version == 3 {
            worker = worker.name(format!("{prefix}moved"));
        }
        let worker = stack.add("edge", worker);
        stack.output("url", worker.output::<String>("url"));
        if let Some(host) = host {
            stack.add("domain", CustomDomain::new(host, &worker));
            stack.add("route", Route::new(format!("{host}/routed/*"), &worker));
        }
    }
}

/// `text` with the zone's name taken out.
fn masked(text: impl std::fmt::Display, zone: Option<&str>) -> String {
    let text = text.to_string();
    match zone {
        Some(zone) => text.replace(zone, "<zone>"),
        None => text,
    }
}

/// An answer's status and codes, or what the result names.
fn codes(result: &Result<Json, ApiError>, zone: Option<&str>) -> String {
    match result {
        Ok(_) => "ok".into(),
        Err(e) => {
            let codes: Vec<String> =
                e.errors.iter().map(|m| format!("[{}] {}", m.code, m.message)).collect();
            masked(format!("HTTP {} {}", e.status, codes.join("; ")), zone)
        }
    }
}

/// Plan and apply `program`, printing the plan and each step with the zone taken out.
async fn edge_deploy(
    engine: &Engine<&MemoryStore>,
    stage: &StageId,
    program: &dyn Fn(&mut Stack),
    options: PlanOptions,
    zone: Option<&str>,
) -> Result<(Plan, Report), String> {
    let session = engine.open(stage).await.map_err(|e| e.to_string())?;
    let mut stack = session.stack().await;
    program(&mut stack);
    let plan =
        session.plan_with_options(&stack, &[], options).await.map_err(|e| masked(e, zone))?;
    println!("{}", masked(&plan, zone));
    let report = session.apply(&plan).await.map_err(|e| masked(e, zone))?;
    for step in report.changes() {
        let result = masked(format!("{:?}", step.result), zone);
        println!("  {:<28} {}  {result}", step.action.to_string(), step.fqn);
    }
    if !report.succeeded() {
        return Err("the deploy failed".into());
    }
    Ok((plan, report))
}

/// The stored attrs of the stage's resource of type `R`.
async fn attrs_of<R: Resource>(engine: &Engine<&MemoryStore>, stage: &StageId) -> Option<Json> {
    let rows = engine.read(stage).await.ok()?;
    rows.iter().find(|row| row.resource_type == R::TYPE).and_then(|row| row.attrs.clone())
}

async fn edge_checks(
    api: &Api,
    engine: &Engine<&MemoryStore>,
    stage: &StageId,
    prefix: &str,
    access: &Secret,
    token: &str,
    zone: Option<&str>,
) -> Result<(), String> {
    let host = zone.map(|zone| format!("{}.{zone}", prefix.trim_end_matches('-')));
    let host = host.as_deref();
    let plain = PlanOptions::default();

    // A route in a zone the account does not hold fails the plan, before anything is made.
    let outside = |stack: &mut Stack| {
        let worker = WorkerScript::new(Module::text("index.js", KV_JS), "2026-11-01");
        let worker = stack.add("edge", worker);
        stack.add("route", Route::new("gesta-live-test.invalid/*", &worker));
    };
    match edge_deploy(engine, stage, &outside, plain, zone).await {
        Err(e) if e.contains("no zone on this account holds") => println!("1. refused: {e}"),
        other => return Err(format!("a route outside the account's zones: {:?}", other.err())),
    }

    let v1 = edge_program(1, prefix, access, host);
    let (_, report) = edge_deploy(engine, stage, &v1, plain, zone).await?;
    let url = report.outputs["url"].as_str().ok_or("no url output")?.to_owned();
    fetch_until(&format!("{url}/?put=hello"), token, "v1")?;
    let seen = fetch_until(&url, token, "v1")?;
    println!("2. the Worker read its key back: {}", seen["greeting"]);
    let cache = attrs_of::<KvNamespace>(engine, stage).await.ok_or("no namespace in the state")?;
    let (id, title) = (cache["id"].as_str().unwrap_or_default(), cache["title"].clone());
    let drift = engine.drift(stage, &[]).await.map_err(|e| masked(e, zone))?;
    if drift.exit_code() != 0 {
        return Err(format!("a read after the deploy differs:\n{}", masked(&drift, zone)));
    }
    println!("3. every read equals the stored attributes");

    // Where the docs are silent: a second namespace under the title, by create and by rename.
    let second =
        api.send(&Request::post("/storage/kv/namespaces", json!({ "title": title }))).await;
    println!("4. create under the taken title: {}", codes(&second, zone));
    if let Ok(body) = &second
        && let Some(extra) = body.pointer("/result/id").and_then(Json::as_str)
    {
        // Not expected; if it happened, leave nothing behind.
        let removed = api.send(&Request::delete(format!("/storage/kv/namespaces/{extra}"))).await;
        println!("   removed the second namespace: {}", codes(&removed, zone));
    }
    let spare = json!({ "title": format!("{prefix}spare") });
    if let Ok(body) = api.send(&Request::post("/storage/kv/namespaces", spare)).await
        && let Some(spare) = body.pointer("/result/id").and_then(Json::as_str)
    {
        let path = format!("/storage/kv/namespaces/{spare}");
        let renamed = api.send(&Request::put(&path, json!({ "title": title }))).await;
        println!("5. rename onto the taken title: {}", codes(&renamed, zone));
        println!("   removed the spare: {}", codes(&api.send(&Request::delete(&path)).await, zone));
    }

    let v2 = edge_program(2, prefix, access, host);
    let (plan, _) = edge_deploy(engine, stage, &v2, plain, zone).await?;
    let renamed = plan.steps().iter().find(|s| s.fqn == "cache").map(|s| s.action);
    let cache = attrs_of::<KvNamespace>(engine, stage).await.ok_or("no namespace in the state")?;
    if renamed != Some(Action::Update) || cache["id"] != id {
        return Err(format!("a rename should update in place and keep the id: {renamed:?}"));
    }
    let seen = fetch_until(&url, token, "v2")?;
    if seen["greeting"] != "hello" {
        return Err(format!("the key did not survive the rename: {}", seen["greeting"]));
    }
    println!("6. renamed in place: the id and the key stayed");

    if let (Some(zone_name), Some(host)) = (zone, host) {
        edge_zone_checks(api, engine, stage, prefix, access, token, zone_name, host, id).await?;
    } else {
        println!("7. skipped the route and the custom domain: GESTA_LIVE_ZONE is not set");
        // Last, since it may take the namespace away: a delete while a Worker binds it.
        let bound = api.send(&Request::delete(format!("/storage/kv/namespaces/{id}"))).await;
        println!("8. delete while bound: {}", codes(&bound, zone));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn edge_zone_checks(
    api: &Api,
    engine: &Engine<&MemoryStore>,
    stage: &StageId,
    prefix: &str,
    access: &Secret,
    token: &str,
    zone: &str,
    host: &str,
    namespace: &str,
) -> Result<(), String> {
    let shown = Some(zone);
    // The certificate takes a while: fetch_until gives each address two minutes.
    let custom = (0..3).find_map(|_| fetch_until(&format!("https://{host}/"), token, "v2").ok());
    println!("7a. the custom domain served: {}", custom.is_some());
    let routed = fetch_until(&format!("https://{host}/routed/x"), token, "v2");
    println!("7b. the route served on the same host: {}", routed.is_ok());

    let route = attrs_of::<Route>(engine, stage).await.ok_or("no route in the state")?;
    let (route_id, zone_id) =
        (route["id"].as_str().unwrap_or_default(), route["zone_id"].as_str().unwrap_or_default());
    let routes = format!("/zones/{zone_id}/workers/routes");
    let service = route["script"].clone();
    let twin = json!({ "pattern": route["pattern"], "script": service });
    let duplicate = api.send(&Request::post(&routes, twin).zoned()).await;
    println!("7c0. a second route under the pattern: {}", codes(&duplicate, shown));
    if let Ok(body) = &duplicate
        && let Some(extra) = body.pointer("/result/id").and_then(Json::as_str)
    {
        let removed = api.send(&Request::delete(format!("{routes}/{extra}")).zoned()).await;
        println!("   removed the second route: {}", codes(&removed, shown));
    }
    // The codes the providers' waits and "already gone" checks rest on.
    let nobody = format!("{prefix}nobody");
    let stray = json!({ "pattern": format!("{host}/nowhere/*"), "script": nobody });
    let stray = api.send(&Request::post(&routes, stray).zoned()).await;
    println!("7c. a route to a Worker that does not exist: {}", codes(&stray, shown));
    if let Ok(body) = &stray
        && let Some(extra) = body.pointer("/result/id").and_then(Json::as_str)
    {
        let removed = api.send(&Request::delete(format!("{routes}/{extra}")).zoned()).await;
        println!("   removed it: {}", codes(&removed, shown));
    }
    let unknown = format!("{routes}/{}", "0".repeat(32));
    let body = json!({ "pattern": format!("{host}/unknown/*"), "script": service });
    let put = api.send(&Request::put(&unknown, body).zoned()).await;
    println!("   an update of a route id that never existed: {}", codes(&put, shown));
    if let Ok(body) = &put
        && let Some(extra) = body.pointer("/result/id").and_then(Json::as_str)
    {
        let removed = api.send(&Request::delete(format!("{routes}/{extra}")).zoned()).await;
        println!("   removed it: {}", codes(&removed, shown));
    }
    let delete = api.send(&Request::delete(&unknown).zoned()).await;
    println!("   a delete of it: {}", codes(&delete, shown));
    let attach =
        json!({ "hostname": format!("nobody-{host}"), "service": nobody, "zone_id": zone_id });
    let attach = api.send(&Request::put("/workers/domains", attach)).await;
    println!("   a hostname for a Worker that does not exist: {}", codes(&attach, shown));
    if let Ok(body) = &attach
        && let Some(extra) = body.pointer("/result/id").and_then(Json::as_str)
    {
        let removed = api.send(&Request::delete(format!("/workers/domains/{extra}"))).await;
        println!("   detached it: {}", codes(&removed, shown));
    }
    let unknown = format!("/workers/domains/{}", "0".repeat(32));
    println!(
        "   a read of a domain id that never existed: {}",
        codes(&api.send(&Request::get(&unknown)).await, shown)
    );
    println!("   a detach of it: {}", codes(&api.send(&Request::delete(&unknown)).await, shown));
    let unknown = format!("/storage/kv/namespaces/{}", "0".repeat(32));
    println!(
        "   a read of a namespace id that never existed: {}",
        codes(&api.send(&Request::get(&unknown)).await, shown)
    );
    println!("   a delete of it: {}", codes(&api.send(&Request::delete(&unknown)).await, shown));

    let other = json!({ "pattern": format!("{host}/elsewhere/*"), "script": service });
    let edited = api.send(&Request::put(format!("{routes}/{route_id}"), other).zoned()).await;
    println!("7d. the route changed outside gesta: {}", codes(&edited, shown));
    let drift = engine.drift(stage, &[]).await.map_err(|e| masked(e, shown))?;
    if drift.exit_code() == 0 {
        return Err("drift did not see the changed route".into());
    }
    let refresh = PlanOptions { refresh: true, ..PlanOptions::default() };
    let v2 = edge_program(2, prefix, access, Some(host));
    edge_deploy(engine, stage, &v2, refresh, shown).await?;
    println!("7e. found by drift and repaired by a refreshed deploy");

    // The Worker is replaced under a new name: the route and the hostname follow it.
    let attached = attrs_of::<CustomDomain>(engine, stage).await.ok_or("no custom domain")?;
    let v3 = edge_program(3, prefix, access, Some(host));
    let (plan, _) = edge_deploy(engine, stage, &v3, PlanOptions::default(), shown).await?;
    let action = |fqn: &str| plan.steps().iter().find(|s| s.fqn == fqn).map(|s| s.action);
    if action("route") != Some(Action::Update) || action("domain") != Some(Action::Update) {
        return Err("a replaced Worker should update its route and its custom domain".into());
    }
    let moved = fetch_until(&format!("https://{host}/"), token, "v3");
    let followed = attrs_of::<CustomDomain>(engine, stage).await.ok_or("no custom domain")?;
    println!(
        "7f. the hostname followed the new Worker: {}; its id changed: {}",
        moved.is_ok(),
        attached["id"] != followed["id"]
    );

    // It may take the namespace away: a delete while a Worker binds it.
    let bound = api.send(&Request::delete(format!("/storage/kv/namespaces/{namespace}"))).await;
    println!("7g. delete while bound: {}", codes(&bound, shown));

    // Without state, nuke finds the route and the hostname through the Worker's tags.
    let empty = MemoryStore::new();
    let lost = Engine::new(&empty, providers(api));
    let session = lost.open(stage).await.map_err(|e| e.to_string())?;
    let nuke = session.plan_nuke(NukeOptions::default()).await.map_err(|e| masked(e, shown))?;
    println!("{}", masked(&nuke, shown));
    let found: Vec<&str> = nuke.entries().iter().map(|e| e.resource_type.as_str()).collect();
    for wanted in [Route::TYPE, CustomDomain::TYPE, WorkerScript::TYPE] {
        if !found.contains(&wanted) {
            return Err(format!("nuke did not find the stage's {wanted}"));
        }
    }
    let report = session.nuke(&nuke).await.map_err(|e| masked(e, shown))?;
    if !report.succeeded() {
        return Err(format!("nuke failed: {}", masked(&report, shown)));
    }
    let left = api.list(&Request::get(&routes).zoned()).await.map_err(|e| masked(e, shown))?;
    let left = left.iter().filter(|r| r["pattern"].as_str().is_some_and(|p| p.contains(host)));
    println!("7h. nuked without state; routes left on the host: {}", left.count());

    // The state still names what the nuke deleted: a refreshed deploy makes it again, on a
    // hostname detached a moment ago.
    let started = Instant::now();
    edge_deploy(engine, stage, &v3, refresh, shown).await?;
    let took = started.elapsed().as_secs();
    let again = fetch_until(&format!("https://{host}/"), token, "v3");
    println!("7i. made again after the nuke, in {took} s; the hostname served: {}", again.is_ok());

    // Where the fake refuses: a Worker deleted while a route and a hostname point at it.
    let worker = attrs_of::<WorkerScript>(engine, stage).await.ok_or("no Worker in the state")?;
    let route = attrs_of::<Route>(engine, stage).await.ok_or("no route in the state")?;
    let (name, route_id) =
        (worker["name"].as_str().unwrap_or_default(), route["id"].as_str().unwrap_or_default());
    let delete = Request::delete(format!("/workers/scripts/{name}")).query("force", "true");
    println!("7j. the Worker deleted under them: {}", codes(&api.send(&delete).await, shown));
    let orphan = api.send(&Request::get(format!("{routes}/{route_id}")).zoned()).await;
    println!("    its route, read by id: {}", codes(&orphan, shown));
    let listed = api.list(&Request::get(&routes).zoned()).await.map_err(|e| masked(e, shown))?;
    let listed = listed.iter().filter(|r| r["pattern"].as_str().is_some_and(|p| p.contains(host)));
    println!("    routes still listed on the host: {}", listed.count());
    let unknown = format!("{routes}/{}", "0".repeat(32));
    let unknown = api.send(&Request::get(unknown).zoned()).await;
    println!("    a route id that never existed: {}", codes(&unknown, shown));
    let domains =
        api.list(&Request::get("/workers/domains")).await.map_err(|e| masked(e, shown))?;
    let held = domains.iter().filter(|d| d["hostname"] == host).count();
    println!("    hostnames still attached: {held}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "deploys to a real Cloudflare account, and needs KV and Zone Read permissions"]
async fn a_namespace_a_route_and_a_custom_domain_on_cloudflare() {
    let zone = std::env::var("GESTA_LIVE_ZONE").ok().filter(|z| !z.is_empty());
    let zone = zone.as_deref();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let stage = StageId::new(STACK, format!("e{now}")).unwrap();
    let prefix = format!("{STACK}-e{now}-");
    println!("stage {stage} (resource names start with {prefix})");
    let token = format!("{:x}{:x}", now, std::process::id()) + &"k".repeat(24);
    let access = Secret::new("ACCESS", token.clone());
    let api = Api::from_env();
    let store = MemoryStore::new();
    let engine = Engine::new(&store, providers(&api));

    let outcome = edge_checks(&api, &engine, &stage, &prefix, &access, &token, zone).await;

    // Whatever happened: destroy what the state holds, then nuke from no state.
    let session = engine.open(&stage).await.unwrap();
    let plan = session.plan_destroy().await.unwrap();
    let destroyed = session.apply(&plan).await.unwrap();
    drop(session);
    let empty = MemoryStore::new();
    let sweeper = Engine::new(&empty, providers(&api));
    let session = sweeper.open(&stage).await.unwrap();
    let sweep = session.plan_nuke(NukeOptions::default()).await.unwrap();
    let swept = session.nuke(&sweep).await.unwrap();
    drop(session);
    let mut left = leftovers(&api, &prefix).await;
    if let Some(zone) = zone {
        // A route or a hostname can outlive its Worker: look for them by the stage's host.
        let label = prefix.trim_end_matches('-');
        let zones = api.zones().await.unwrap();
        let id = &zones.iter().find(|z| z.name == zone).unwrap().id;
        let routes = Request::get(format!("/zones/{id}/workers/routes")).zoned();
        for route in api.list(&routes).await.unwrap() {
            if route["pattern"].as_str().is_some_and(|p| p.starts_with(label)) {
                left.push(format!("a route on {label}.<zone>"));
            }
        }
        for domain in api.list(&Request::get("/workers/domains")).await.unwrap() {
            if domain["hostname"].as_str().is_some_and(|h| h.starts_with(label)) {
                left.push(format!("a custom domain on {label}.<zone>"));
            }
        }
    }
    if let Err(e) = &outcome {
        println!("failed: {}", masked(e, zone));
    }
    assert!(outcome.is_ok(), "a check failed (printed above)");
    assert!(destroyed.succeeded() && swept.succeeded(), "the stage was not destroyed");
    assert!(left.is_empty(), "9. left behind: {left:#?}");
    println!("9. nothing left under {prefix}");
}

// ---- M24.1's spike: `WorkerScript` on the Workers API
//
// Throwaway. It answers the eight questions of M24's spec (Part 2) on the real account, and is
// replaced by M24.1's live tests or removed with its record.

/// A JSON object's keys: an answer's shape without its values.
fn keys(json: &Json) -> Vec<&str> {
    json.as_object().map(|o| o.keys().map(String::as_str).collect()).unwrap_or_default()
}

/// Each binding of a version as its type, its name and the fields it carries. Never a value: a
/// `secret_text` binding has one.
fn bindings_shape(version: &Json) -> Vec<String> {
    let bindings = version["bindings"].as_array().into_iter().flatten();
    bindings
        .map(|b| {
            let text = |key: &str| b[key].as_str().unwrap_or("?").to_owned();
            format!("{} {} {:?}", text("type"), text("name"), keys(b))
        })
        .collect()
}

fn base64(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// A version's JSON body: one module, `index.js`, and `more`.
fn version_body(code: &str, bindings: Json, more: Vec<Json>) -> Json {
    let mut modules = vec![json!({
        "name": "index.js",
        "content_type": "application/javascript+module",
        "content_base64": base64(code.as_bytes()),
    })];
    modules.extend(more);
    json!({
        "main_module": "index.js",
        "compatibility_date": "2026-11-01",
        "modules": modules,
        "bindings": bindings,
        "exports": { "Counter": { "type": "durable-object", "storage": "sqlite" } },
    })
}

/// The id of the Durable Object namespace `script` hosts for `class`.
async fn namespace_id(api: &Api, script: &str, class: &str) -> Option<String> {
    let namespaces = api.list(&Request::get("/workers/durable_objects/namespaces")).await.ok()?;
    let found = namespaces.iter().find(|n| n["script"] == script && n["class"] == class)?;
    found["id"].as_str().map(str::to_owned)
}

/// The version serving `script`, by its latest deployment.
async fn deployed_version(api: &Api, script: &str) -> Option<String> {
    let path = format!("/workers/scripts/{script}/deployments");
    let body = api.send(&Request::get(path)).await.ok()?;
    body.pointer("/result/deployments/0/versions/0/version_id")?.as_str().map(str::to_owned)
}

/// Fetch `url` until it answers as `version` under one of `tokens`: which, and the answer.
fn answers_under(url: &str, tokens: &[&str], version: &str) -> Option<(usize, Json)> {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(20)))
        .build()
        .into();
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(60) {
        for (index, token) in tokens.iter().enumerate() {
            let call = agent.get(url).header("authorization", format!("Bearer {token}")).call();
            if let Ok(response) = call
                && response.status().as_u16() == 200
                && let Ok(text) = response.into_body().read_to_string()
                && let Ok(json) = serde_json::from_str::<Json>(&text)
                && json["version"] == version
            {
                return Some((index, json));
            }
        }
        std::thread::sleep(Duration::from_secs(2));
    }
    None
}

/// [`deploy`], without its panics: the spike must reach its cleanup whatever is refused.
async fn try_deploy(
    engine: &Engine<&MemoryStore>,
    stage: &StageId,
    program: Option<&dyn Fn(&mut Stack)>,
) -> Result<(Plan, Report), String> {
    let session = engine.open(stage).await.map_err(|e| e.to_string())?;
    let plan = match program {
        Some(program) => {
            let mut stack = session.stack().await;
            program(&mut stack);
            session.plan(&stack).await.map_err(|e| e.to_string())?
        }
        None => session.plan_destroy().await.map_err(|e| e.to_string())?,
    };
    println!("{plan}");
    let report = session.apply(&plan).await.map_err(|e| e.to_string())?;
    for step in report.changes() {
        println!("  {:<28} {}  {:?}", step.action.to_string(), step.fqn, step.result);
    }
    Ok((plan, report))
}

/// One Worker, `api`, with the counter class, as gesta uploads it today.
fn spike_program<'a>(label: &'a str, access: &'a Secret) -> impl Fn(&mut Stack) + 'a {
    move |stack: &mut Stack| {
        let code = counter_js("Counter", label);
        let api = WorkerScript::new(Module::text("index.js", code), "2026-11-01")
            .durable_object("COUNTER", "Counter")
            .secret("ACCESS", access.clone())
            .workers_dev(true);
        let api = stack.add("api", api);
        stack.output("url", api.output::<String>("url"));
    }
}

/// Questions 1 and 3 to 7: a Worker the scripts API made, driven through the Workers API with
/// plain requests, then uploaded by gesta again.
async fn spike_plain(
    api: &Api,
    engine: &Engine<&MemoryStore>,
    stage: &StageId,
    access: &Secret,
    token: &str,
    answers: &RefCell<Vec<String>>,
) -> Result<(), String> {
    let first = spike_program("gesta first", access);
    let (_, report) = try_deploy(engine, stage, Some(&first)).await?;
    if !report.succeeded() {
        return Err(format!("the first deploy failed: {report:#?}"));
    }
    answers.borrow_mut().clear();
    let url = report.outputs["url"].as_str().ok_or("no url output")?.to_owned();
    let before = fetch_until(&url, token, "gesta first")?;
    let worker = attrs_of::<WorkerScript>(engine, stage).await.ok_or("no Worker in the state")?;
    let name = worker["name"].as_str().ok_or("no name")?.to_owned();
    let namespace = namespace_id(api, &name, "Counter").await;
    let at = format!("/workers/workers/{name}");

    // 1. Is it there, with its tags?
    let seen = api.send(&Request::get(&at)).await;
    println!("1a. a scripts-API Worker read at /workers/workers/{{name}}: {}", codes(&seen, None));
    let seen = seen.map_err(|e| e.to_string())?;
    let tags = seen["result"]["tags"].clone();
    println!("    fields {:?}", keys(&seen["result"]));
    println!("    tags {tags}");
    println!(
        "    subdomain fields {:?}, enabled {}; observability {}",
        keys(&seen["result"]["subdomain"]),
        seen["result"]["subdomain"]["enabled"],
        seen["result"]["observability"]
    );
    let id = seen["result"]["id"].as_str().unwrap_or_default().to_owned();
    let by_id = api.send(&Request::get(format!("/workers/workers/{id}"))).await;
    println!("    read by its id: {}", codes(&by_id, None));

    // 6. What a version read reports.
    let deployed = deployed_version(api, &name).await;
    println!("6a. the scripts upload left a deployed version: {}", deployed.is_some());
    if let Some(version) = &deployed {
        let read = api.send(&Request::get(format!("{at}/versions/{version}"))).await;
        println!("6b. that version read: {}", codes(&read, None));
        if let Ok(body) = &read {
            let result = &body["result"];
            println!("    fields {:?}", keys(result));
            println!("    bindings {:?}", bindings_shape(result));
            println!(
                "    number {}, source {}, migration_tag {}, exports {}",
                result["number"], result["source"], result["migration_tag"], result["exports"]
            );
        }
    }

    // 1 and 3. A version with the class's binding and no secret.
    let counter = json!([
        { "type": "durable_object_namespace", "name": "COUNTER", "class_name": "Counter" }
    ]);
    let mut bare = version_body(&counter_js("Counter", "spike v1"), counter.clone(), Vec::new());
    if let Some(body) = bare.as_object_mut() {
        body.remove("exports");
    }
    let refused = api.send(&Request::post(format!("{at}/versions"), bare)).await;
    println!("1b0. a version with no `exports`, not deployed: {}", codes(&refused, None));
    let body = version_body(&counter_js("Counter", "spike v2"), counter.clone(), Vec::new());
    let posted =
        api.send(&Request::post(format!("{at}/versions"), body).query("deploy", "true")).await;
    println!("1b. a version posted with deploy=true: {}", codes(&posted, None));
    let posted = posted.map_err(|e| e.to_string())?;
    let result = &posted["result"];
    println!("    fields {:?}", keys(result));
    println!(
        "    number {}, source {}, migration_tag {}, exports_reconciliation {}",
        result["number"],
        result["source"],
        result["migration_tag"],
        result["exports_reconciliation"]
    );
    println!("    bindings {:?}", bindings_shape(result));
    let version = result["id"].as_str().unwrap_or_default().to_owned();
    let serving = deployed_version(api, &name).await;
    println!("    deployed by the same call: {}", serving.as_deref() == Some(version.as_str()));
    if serving.as_deref() != Some(version.as_str()) {
        let deployment = json!({
            "strategy": "percentage",
            "versions": [{ "version_id": version, "percentage": 100 }],
        });
        let path = format!("/workers/scripts/{name}/deployments");
        let made = api.send(&Request::post(path, deployment)).await;
        println!("    deployed by its own request: {}", codes(&made, None));
    }
    let Some((which, after)) = answers_under(&url, &[token, "undefined"], "spike v2") else {
        return Err("the version never served".into());
    };
    println!(
        "1c. the count went {} -> {}; the namespace id stayed: {}",
        before["n"],
        after["n"],
        namespace.is_some() && namespace_id(api, &name, "Counter").await == namespace
    );
    println!("3.  a secret the version left out was {}", ["kept", "dropped"][which]);
    if which == 1 {
        let mut bindings = counter.clone();
        if let Some(list) = bindings.as_array_mut() {
            list.push(json!({ "type": "secret_text", "name": "ACCESS", "text": token }));
        }
        let body = version_body(&counter_js("Counter", "spike v3"), bindings, Vec::new());
        let again =
            api.send(&Request::post(format!("{at}/versions"), body).query("deploy", "true")).await;
        println!("    a version carrying the secret: {}", codes(&again, None));
        fetch_until(&url, token, "spike v3")?;
    }

    // 5. Tags after a version, and a PATCH of one field.
    let now = api.send(&Request::get(&at)).await.map_err(|e| e.to_string())?;
    println!("5a. the tags survived the version: {}", now["result"]["tags"] == tags);
    let listed = api.list(&Request::get("/workers/scripts")).await.map_err(|e| e.to_string())?;
    let script = listed.iter().find(|s| s["id"] == name.as_str());
    println!(
        "    the scripts list still holds it: {}, with an etag: {}",
        script.is_some(),
        script.is_some_and(|s| s["etag"].is_string())
    );
    let patch = json!({ "observability": { "enabled": true } });
    let patched = api.send(&Request::patch(&at, patch)).await;
    println!("5b. a PATCH of observability alone: {}", codes(&patched, None));
    let now = api.send(&Request::get(&at)).await.map_err(|e| e.to_string())?;
    println!(
        "    tags kept: {}; subdomain still enabled: {}; observability {}",
        now["result"]["tags"] == tags,
        now["result"]["subdomain"]["enabled"],
        now["result"]["observability"]
    );
    let settings = api.send(&Request::get(format!("/workers/scripts/{name}/settings"))).await;
    if let Ok(settings) = &settings {
        let result = &settings["result"];
        println!(
            "    the scripts API's settings now: tags kept {}, observability {}",
            result["tags"] == tags,
            result["observability"]
        );
    }

    // 4. The bank's size: 1.5 MB of module, 2 MB as base64. Not deployed.
    let blob = json!({
        "name": "blob.bin",
        "content_type": "application/octet-stream",
        "content_base64": base64(&vec![b'x'; 1_500_000]),
    });
    let body = version_body(&counter_js("Counter", "spike big"), counter, vec![blob]);
    let size = body.to_string().len();
    let big = api.send(&Request::post(format!("{at}/versions"), body)).await;
    println!("4.  a version of {size} bytes of JSON, not deployed: {}", codes(&big, None));

    // 7. gesta's own upload over a Worker the Workers API has versioned.
    let again = spike_program("gesta again", access);
    let (_, report) = try_deploy(engine, stage, Some(&again)).await?;
    for answer in answers.borrow_mut().drain(..) {
        println!("7a. gesta's scripts upload afterwards: {answer}");
    }
    if !report.succeeded() {
        return Err(format!("7. gesta could not upload again: {report:#?}"));
    }
    let last = fetch_until(&url, token, "gesta again")?;
    println!(
        "7b. it served, the count at {}; the namespace id stayed: {}",
        last["n"],
        namespace.is_some() && namespace_id(api, &name, "Counter").await == namespace
    );
    let drift = engine.drift(stage, &[]).await.map_err(|e| e.to_string())?;
    println!("7c. drift right after it: exit code {}", drift.exit_code());
    Ok(())
}

/// Question 8: a Worker deleted through the Workers API while its queue consumer detaches.
async fn spike_queue(
    api: &Api,
    engine: &Engine<&MemoryStore>,
    stage: &StageId,
) -> Result<(), String> {
    let program = |stack: &mut Stack| {
        let jobs = stack.add("jobs", Queue::default());
        let worker = WorkerScript::new(Module::text("index.js", OPS_WORKER_JS), "2026-11-01");
        let worker = stack.add("worker", worker);
        stack.add("consumer", QueueConsumer::new(&jobs, &worker));
    };
    let (_, report) = try_deploy(engine, stage, Some(&program)).await?;
    if !report.succeeded() {
        return Err(format!("the queue stack failed: {report:#?}"));
    }
    let worker = attrs_of::<WorkerScript>(engine, stage).await.ok_or("no Worker in the state")?;
    let consumer = attrs_of::<QueueConsumer>(engine, stage).await.ok_or("no consumer")?;
    let name = worker["name"].as_str().unwrap_or_default();
    let (queue, id) = (
        consumer["queue_id"].as_str().unwrap_or_default(),
        consumer["id"].as_str().unwrap_or_default(),
    );
    let delete = Request::delete(format!("/workers/workers/{name}")).query("force", "true");
    let consumed = api.send(&delete).await;
    println!("8a. deleted while a queue consumes it: {}", codes(&consumed, None));
    if consumed.is_ok() {
        return Ok(());
    }
    let detached = api.send(&Request::delete(format!("/queues/{queue}/consumers/{id}"))).await;
    println!("8b. the consumer detached: {}", codes(&detached, None));
    for attempt in 1..=8 {
        let gone = api.send(&delete).await;
        println!("8c. deleted right after, try {attempt}: {}", codes(&gone, None));
        if gone.is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_secs(2));
    }
    Ok(())
}

/// Sends gesta's Worker upload (a multipart `PUT /workers/scripts/{name}`) through the Workers
/// API instead: the Worker made once with its tags, then a version posted with `deploy=true`.
/// Every other request goes through unchanged. Keeps each translated upload's answer.
struct ViaVersions {
    http: Http,
    answers: Rc<RefCell<Vec<String>>>,
}

impl ViaVersions {
    async fn translated(&self, name: &str, parts: &[Part]) -> Result<Response, String> {
        let mut metadata = Json::Null;
        let mut modules = Vec::new();
        for part in parts {
            if part.name == "metadata" {
                metadata = serde_json::from_slice(&part.bytes).map_err(|e| e.to_string())?;
            } else {
                modules.push(json!({
                    "name": part.name,
                    "content_type": part.content_type,
                    "content_base64": base64(&part.bytes),
                }));
            }
        }
        let at = format!("/workers/workers/{name}");
        let found = self.http.send(&Request::get(&at)).await?;
        if found.status == 404 {
            let worker = json!({
                "name": name,
                "tags": metadata["tags"],
                "observability": metadata["observability"],
            });
            let made = self.http.send(&Request::post("/workers/workers", worker)).await?;
            self.answers.borrow_mut().push(format!(
                "{name}: POST /workers/workers HTTP {} errors={}",
                made.status, made.body["errors"]
            ));
            if made.status >= 400 {
                return Ok(made);
            }
        }
        let mut version = json!({
            "main_module": metadata["main_module"],
            "compatibility_date": metadata["compatibility_date"],
            "compatibility_flags": metadata["compatibility_flags"],
            "bindings": metadata["bindings"],
            "modules": modules,
        });
        if let (Some(body), Some(exports)) = (version.as_object_mut(), metadata.get("exports")) {
            body.insert("exports".into(), exports.clone());
        }
        let request =
            Request::post(format!("{at}/versions"), version.clone()).query("deploy", "true");
        let mut answer = self.http.send(&request).await?;
        let d1 = |b: &Json| b["type"] == "d1" && b.get("database_id").is_some();
        if answer.status >= 400 && version["bindings"].as_array().is_some_and(|b| b.iter().any(d1))
        {
            self.answers.borrow_mut().push(format!(
                "{name}: POST versions?deploy=true with a D1 `database_id` HTTP {} errors={}",
                answer.status, answer.body["errors"]
            ));
            for binding in version["bindings"].as_array_mut().into_iter().flatten() {
                if let Some(fields) = binding.as_object_mut().filter(|f| f["type"] == "d1")
                    && let Some(id) = fields.remove("database_id")
                {
                    fields.insert("id".into(), id);
                }
            }
            let request = Request::post(format!("{at}/versions"), version).query("deploy", "true");
            answer = self.http.send(&request).await?;
        }
        self.answers.borrow_mut().push(format!(
            "{name}: POST versions?deploy=true HTTP {} exports sent={} exports_reconciliation={} \
             errors={}",
            answer.status,
            metadata.get("exports").cloned().unwrap_or(Json::Null),
            answer.body.pointer("/result/exports_reconciliation").cloned().unwrap_or(Json::Null),
            answer.body.get("errors").cloned().unwrap_or(Json::Null),
        ));
        Ok(answer)
    }
}

impl Transport for ViaVersions {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        Box::pin(async move {
            let upload = request.path.starts_with("/workers/scripts/")
                && request.path.matches('/').count() == 3;
            match &request.body {
                Body::Multipart(parts) if upload => {
                    let name = request.path.rsplit('/').next().unwrap_or_default();
                    self.translated(name, parts).await
                }
                _ => self.http.send(request).await,
            }
        })
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// Two classes, each bound; without `extra`, the second is gone from the code.
fn two_classes_js(extra: bool, version: &str) -> String {
    let second = if extra {
        "export class Extra extends DurableObject {\n  async fetch() { return new Response(\"extra\"); }\n}\n"
    } else {
        ""
    };
    format!("{second}{}", counter_js("Counter", version))
}

/// `lone` hosts `Counter` and `Extra`, then deletes `Extra`.
fn delete_program(phase: u32, access: &Secret) -> impl Fn(&mut Stack) + '_ {
    move |stack: &mut Stack| {
        let code = two_classes_js(phase == 0, &format!("delete {phase}"));
        let mut lone = WorkerScript::new(Module::text("index.js", code), "2026-11-01")
            .durable_object("COUNTER", "Counter")
            .secret("ACCESS", access.clone())
            .workers_dev(true);
        lone = if phase == 0 {
            lone.durable_object("EXTRA", "Extra")
        } else {
            lone.delete_class("Extra")
        };
        let lone = stack.add("lone", lone);
        stack.output("url", lone.output::<String>("url"));
    }
}

/// Question 2: gesta's class lifecycle, every upload a version. A first upload that makes a
/// class and binds it, an aliased rename, a transfer, then a delete.
async fn spike_classes(
    engine: &Engine<&MemoryStore>,
    stages: [&StageId; 2],
    access: &Secret,
    token: &str,
    answers: &RefCell<Vec<String>>,
) -> Result<(), String> {
    let lifecycle = async {
        let mut counts: Vec<u64> = Vec::new();
        for (phase, deploys) in [(0, 1), (1, 3), (2, 3)] {
            let program = classes_program(phase, access);
            for deploy_number in 1..=deploys {
                let outcome = try_deploy(engine, stages[0], Some(&program)).await;
                for answer in answers.borrow_mut().drain(..) {
                    println!("  phase {phase}, deploy {deploy_number}: {answer}");
                }
                let (_, report) = outcome?;
                if !report.succeeded() {
                    return Err(format!("phase {phase}, deploy {deploy_number} failed"));
                }
                let url = report.outputs["url"].as_str().ok_or("no url output")?.to_owned();
                let answer = fetch_until(&url, token, &format!("phase {phase}"))?;
                let n = answer["n"].as_u64().ok_or(format!("no count: {answer}"))?;
                if counts.last().is_some_and(|last| n <= *last) {
                    return Err(format!("the counter lost its data: {counts:?} then {n}"));
                }
                counts.push(n);
            }
        }
        Ok(counts)
    }
    .await;
    println!("2a. create, rename and transfer through versions; the counts: {lifecycle:?}");
    let lifecycle = lifecycle.map(|_| ());

    let mut counts = Vec::new();
    for phase in [0, 1, 1] {
        let program = delete_program(phase, access);
        let outcome = try_deploy(engine, stages[1], Some(&program)).await;
        for answer in answers.borrow_mut().drain(..) {
            println!("  delete {phase}: {answer}");
        }
        let (_, report) = outcome?;
        if !report.succeeded() {
            return Err(format!("2b. the delete's phase {phase} failed: {report:#?}"));
        }
        let url = report.outputs["url"].as_str().ok_or("no url output")?.to_owned();
        let answer = fetch_until(&url, token, &format!("delete {phase}"))?;
        counts.push(answer["n"].as_u64().unwrap_or_default());
    }
    println!("2b. a class deleted through a version; the other class's counts: {counts:?}");
    lifecycle
}

/// A Worker that uses each of its bindings once, without writing.
fn bindings_js(version: &str) -> String {
    format!(
        r#"const tried = async (use) => {{
  try {{ return {{ ok: true, got: await use() }}; }} catch (e) {{ return {{ ok: false, error: String(e) }}; }}
}};
export default {{
  async fetch(request, env) {{
    if (request.headers.get("authorization") !== `Bearer ${{env.ACCESS}}`) {{
      return new Response("unauthorized", {{ status: 401 }});
    }}
    return Response.json({{
      version: "{version}",
      db: await tried(() => env.DB.prepare("select 1 as one").first("one")),
      cache: await tried(() => env.CACHE.get("absent")),
      files: await tried(() => env.FILES.head("absent")),
      jobs: typeof env.JOBS?.send,
      greeting: env.GREETING ?? null,
    }});
  }},
}};
"#
    )
}

/// A database, a queue, a bucket, a namespace and a Worker that binds each, with a text and a
/// secret.
fn bindings_program<'a>(version: &'a str, access: &'a Secret) -> impl Fn(&mut Stack) + 'a {
    move |stack: &mut Stack| {
        let db = stack.add("db", D1Database::default());
        let jobs = stack.add("jobs", Queue::default());
        let files = stack.add("files", R2Bucket::default());
        let cache = stack.add("cache", KvNamespace::new());
        let worker =
            WorkerScript::new(Module::text("index.js", bindings_js(version)), "2026-11-01")
                .d1("DB", &db)
                .queue("JOBS", &jobs)
                .r2("FILES", &files)
                .kv("CACHE", &cache)
                .var("GREETING", "hello")
                .secret("ACCESS", access.clone())
                .workers_dev(true);
        let worker = stack.add("worker", worker);
        stack.output("url", worker.output::<String>("url"));
    }
}

/// Each binding of `bindings` whole, but never a secret's text.
fn bindings_whole(bindings: &Json) -> Vec<String> {
    let mut lines: Vec<String> = bindings
        .as_array()
        .into_iter()
        .flatten()
        .map(|b| {
            let mut shown = b.clone();
            if let Some(fields) = shown.as_object_mut().filter(|f| f["type"] == "secret_text") {
                fields.remove("text");
            }
            shown.to_string()
        })
        .collect();
    lines.sort();
    lines
}

/// What the spike's eight questions left out: the other bindings in a version, as gesta spells
/// them, and as a version read and the scripts API's settings report them afterwards.
async fn spike_bindings(
    api: &Api,
    versions: &Engine<&MemoryStore>,
    stage: &StageId,
    access: &Secret,
    token: &str,
    answers: &RefCell<Vec<String>>,
) -> Result<(), String> {
    let first = bindings_program("bindings 1", access);
    let outcome = try_deploy(versions, stage, Some(&first)).await;
    for answer in answers.borrow_mut().drain(..) {
        println!("10a. gesta's bindings in a version: {answer}");
    }
    let (_, report) = outcome?;
    if !report.succeeded() {
        return Err(format!("the deploy through versions failed: {report:#?}"));
    }
    let url = report.outputs["url"].as_str().ok_or("no url output")?.to_owned();
    println!("10b. the Worker used each binding: {}", fetch_until(&url, token, "bindings 1")?);

    let worker = attrs_of::<WorkerScript>(versions, stage).await.ok_or("no Worker in the state")?;
    let name = worker["name"].as_str().ok_or("no name")?.to_owned();
    println!("10c. the bindings gesta stored:");
    for binding in worker["bindings"].as_array().into_iter().flatten() {
        println!("      {binding}");
    }
    let version = deployed_version(api, &name).await.ok_or("no deployed version")?;
    let at = format!("/workers/workers/{name}");
    let read = api.send(&Request::get(format!("{at}/versions/{version}"))).await;
    println!("10d. the deployed version read: {}", codes(&read, None));
    let read = read.map_err(|e| e.to_string())?;
    for line in bindings_whole(&read["result"]["bindings"]) {
        println!("      {line}");
    }
    println!(
        "      compatibility_date {}, compatibility_flags {}, main_module {}, modules {}",
        read["result"]["compatibility_date"],
        read["result"]["compatibility_flags"],
        read["result"]["main_module"],
        read["result"]["modules"]
    );
    let settings = api.send(&Request::get(format!("/workers/scripts/{name}/settings"))).await;
    println!("10e. the scripts API's settings of it: {}", codes(&settings, None));
    if let Ok(settings) = &settings {
        for line in bindings_whole(&settings["result"]["bindings"]) {
            println!("      {line}");
        }
    }
    let drift = versions.drift(stage, &[]).await.map_err(|e| e.to_string())?;
    println!("10f. drift, read through the scripts API: exit code {}", drift.exit_code());

    // The same bindings as the version read spells them, sent back in a new version.
    let mut bindings = read["result"]["bindings"].clone();
    for binding in bindings.as_array_mut().into_iter().flatten() {
        if let Some(fields) = binding.as_object_mut().filter(|f| f["type"] == "secret_text") {
            fields.insert("text".into(), json!(token));
        }
    }
    let mut body = version_body(&bindings_js("bindings 2"), bindings, Vec::new());
    if let Some(fields) = body.as_object_mut() {
        fields.remove("exports");
    }
    let again =
        api.send(&Request::post(format!("{at}/versions"), body).query("deploy", "true")).await;
    println!("10g. a version with the bindings as a read spells them: {}", codes(&again, None));
    if again.is_ok() {
        println!("      it used each binding: {}", fetch_until(&url, token, "bindings 2")?);
    }

    // A second upload by gesta: an update through a version, then nothing to do.
    let second = bindings_program("bindings 3", access);
    let outcome = try_deploy(versions, stage, Some(&second)).await;
    for answer in answers.borrow_mut().drain(..) {
        println!("10h. gesta's update through a version: {answer}");
    }
    let (_, report) = outcome?;
    if !report.succeeded() {
        return Err(format!("the update through versions failed: {report:#?}"));
    }
    println!("      it used each binding: {}", fetch_until(&url, token, "bindings 3")?);
    let (plan, _) = try_deploy(versions, stage, Some(&second)).await?;
    let s = plan.summary();
    println!(
        "10i. the same program planned again changes nothing: {}",
        (s.create, s.update, s.replace, s.delete) == (0, 0, 0, 0)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "M24.1's spike: deploys to a real Cloudflare account"]
async fn a_version_carries_every_binding() {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let stage = StageId::new(STACK, format!("b{now}")).unwrap();
    let prefix = format!("{STACK}-b{now}-");
    println!("stage {stage} (resource names start with {prefix})");
    let token = format!("{:x}{:x}", now, std::process::id()) + &"k".repeat(24);
    let access = Secret::new("ACCESS", token.clone());

    let api = Api::from_env();
    let store = MemoryStore::new();
    let engine = Engine::new(&store, providers(&api));
    let answers = Rc::new(RefCell::new(Vec::new()));
    let through = Api::new(ViaVersions { http: Http::from_env(), answers: answers.clone() });
    let versions = Engine::new(&store, providers(&through));

    let outcome = spike_bindings(&api, &versions, &stage, &access, &token, &answers).await;
    if let Err(e) = &outcome {
        println!("failed: {e}");
    }

    match try_deploy(&engine, &stage, None).await {
        Ok((_, report)) if report.succeeded() => {}
        other => println!("destroy failed: {:?}", other.map(|(_, report)| report)),
    }
    sweep_workers(&api, &prefix).await;
    let mut left = leftovers(&api, &prefix).await;
    left.extend(bucket_leftovers(&api, &prefix).await);
    left.extend((0..sweep_workers(&api, &prefix).await).map(|_| "a Worker".to_owned()));
    assert!(left.is_empty(), "left behind: {left:#?}");
    println!("11. nothing left under {prefix}; the probe: {outcome:?}");
}

/// Workers the Workers API lists under `prefix`: a Worker made there with no version may not
/// show in the scripts listing. Deletes each, and says how many there were.
async fn sweep_workers(api: &Api, prefix: &str) -> usize {
    let listed = api.list(&Request::get("/workers/workers").query("per_page", 100)).await;
    let mut swept = 0;
    for worker in listed.unwrap_or_default() {
        if let Some(name) = worker["name"].as_str().filter(|n| n.starts_with(prefix)) {
            let delete = Request::delete(format!("/workers/workers/{name}")).query("force", "true");
            println!("   swept a Worker under {prefix}: {}", codes(&api.send(&delete).await, None));
            swept += 1;
        }
    }
    swept
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "M24.1's spike: deploys to a real Cloudflare account"]
async fn the_workers_api_carries_what_the_scripts_upload_does() {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let letters = ["w", "q", "x", "y"];
    let stages = letters.map(|letter| StageId::new(STACK, format!("{letter}{now}")).unwrap());
    let prefixes = letters.map(|letter| format!("{STACK}-{letter}{now}-"));
    println!("stages {} (resource names start with {prefixes:?})", stages.len());
    let token = format!("{:x}{:x}", now, std::process::id()) + &"k".repeat(24);
    let access = Secret::new("ACCESS", token.clone());

    // Plain requests against Workers gesta uploaded as it does today.
    let answers = Rc::new(RefCell::new(Vec::new()));
    let api = Api::new(Uploads { http: Http::from_env(), answers: answers.clone() });
    let store = MemoryStore::new();
    let engine = Engine::new(&store, providers(&api));
    let plain = spike_plain(&api, &engine, &stages[0], &access, &token, &answers).await;
    if let Err(e) = &plain {
        println!("failed: {e}");
    }
    let queue = spike_queue(&api, &engine, &stages[1]).await;
    if let Err(e) = &queue {
        println!("failed: {e}");
    }

    // gesta's class lifecycle with every upload sent as a version.
    let translated = Rc::new(RefCell::new(Vec::new()));
    let through = Api::new(ViaVersions { http: Http::from_env(), answers: translated.clone() });
    let versions = Engine::new(&store, providers(&through));
    let classes =
        spike_classes(&versions, [&stages[2], &stages[3]], &access, &token, &translated).await;
    if let Err(e) = &classes {
        println!("failed: {e}");
    }

    // Whatever happened: destroy each stage, sweep what only the Workers API lists, and look.
    let mut left = Vec::new();
    for (stage, prefix) in stages.iter().zip(&prefixes) {
        match try_deploy(&engine, stage, None).await {
            Ok((_, report)) if report.succeeded() => {}
            other => println!("destroy of {stage} failed: {:?}", other.map(|(_, report)| report)),
        }
        sweep_workers(&api, prefix).await;
        left.extend(leftovers(&api, prefix).await);
        left.extend(
            (0..sweep_workers(&api, prefix).await).map(|_| format!("a Worker under {prefix}")),
        );
    }
    assert!(left.is_empty(), "left behind: {left:#?}");
    println!("9.  nothing left under {prefixes:?}");
    println!("plain: {plain:?}; queue: {queue:?}; classes: {classes:?}");
}

/// The prefixes `nothing_is_left_under_the_prefixes` may look for: gesta's own.
const OWN_PREFIXES: [&str; 4] = ["bank-", "bank-ops-", "smoke-", "gesta-state-"];

#[tokio::test(flavor = "current_thread")]
#[ignore = "reads a real Cloudflare account"]
async fn nothing_is_left_under_the_prefixes() {
    let Ok(listed) = std::env::var("GESTA_LIVE_PREFIXES") else {
        println!("skipped: GESTA_LIVE_PREFIXES is not set");
        return;
    };
    let prefixes: Vec<&str> = listed.split(',').map(str::trim).filter(|p| !p.is_empty()).collect();
    assert!(!prefixes.is_empty(), "GESTA_LIVE_PREFIXES names no prefix");
    for prefix in &prefixes {
        assert!(
            OWN_PREFIXES.iter().any(|own| prefix.starts_with(own) && prefix.len() > own.len()),
            "{prefix} is not a stage's prefix under {OWN_PREFIXES:?}"
        );
    }
    let api = Api::from_env();
    let mut left = Vec::new();
    for prefix in &prefixes {
        left.extend(leftovers(&api, prefix).await);
        left.extend(bucket_leftovers(&api, prefix).await);
    }
    for name in &left {
        println!("left: {name}");
    }
    assert!(left.is_empty(), "left behind under {prefixes:?}: {left:#?}");
    println!("nothing left under {prefixes:?}");
}
