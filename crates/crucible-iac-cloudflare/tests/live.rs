//! The providers against a real Cloudflare account. Ignored by default; needs
//! `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`:
//!
//! ```text
//! cargo test -p crucible-iac-cloudflare --test live -- --ignored --nocapture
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
//! cargo test -p crucible-iac-cloudflare --test live secrets_store -- --ignored --nocapture
//! ```

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crucible_iac::{Engine, MemoryStore, Plan, Report, Secret, Stack, StageId};
use crucible_iac_cloudflare::{
    Api, ConsumerSettings, D1Database, Module, Queue, QueueConsumer, Request, SecretsStore,
    StoreSecret, WorkerScript, providers,
};
use serde_json::Value as Json;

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

/// Names under `prefix` that are still in the account: scripts, databases, queues.
async fn leftovers(api: &Api, prefix: &str) -> Vec<String> {
    let mut names = Vec::new();
    for (path, key) in
        [("/workers/scripts", "id"), ("/d1/database", "name"), ("/queues", "queue_name")]
    {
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
