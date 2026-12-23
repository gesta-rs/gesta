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
//! `nothing_is_left_under_the_prefixes` lists scripts, D1 databases, queues, R2 buckets,
//! Hyperdrive configs and Durable Object namespaces whose names start with one of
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
    Api, ApiError, Body, ConsumerSettings, D1Database, Http, Hyperdrive, Module, Origin, Queue,
    QueueConsumer, R2Bucket, Request, Response, SecretsStore, StoreSecret, Transport, WorkerScript,
    providers,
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
/// configs, and Durable Object namespaces by their script.
async fn leftovers(api: &Api, prefix: &str) -> Vec<String> {
    let mut names = Vec::new();
    for (path, key) in [
        ("/workers/scripts", "id"),
        ("/d1/database", "name"),
        ("/queues", "queue_name"),
        ("/hyperdrive/configs", "name"),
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
