//! Spike S0.4: deploy the spike worker with one multipart PUT to the Cloudflare REST API — the call
//! `crucible-iac-cloudflare`'s WorkerScript provider will make. Reads CLOUDFLARE_API_TOKEN and
//! CLOUDFLARE_ACCOUNT_ID from the environment and never prints either.
//!
//! Usage (from spikes/):
//!   cargo run -p spike-upload -- upload v1      # first deploy, migration new_sqlite_classes=[SpikeObject]
//!   cargo run -p spike-upload -- upload none    # re-deploy without a migration
//!   cargo run -p spike-upload -- upload v1      # re-deploy repeating the applied migration
//!   cargo run -p spike-upload -- settings       # script settings (shows the current migration tag)
//!   cargo run -p spike-upload -- enable-subdomain
//!   cargo run -p spike-upload -- delete         # removes the script and its Durable Object data
use std::{env, path::PathBuf};

use anyhow::{Context, Result, bail};
use reqwest::multipart::{Form, Part};
use serde_json::{Value, json};

const API: &str = "https://api.cloudflare.com/client/v4";
const COMPATIBILITY_DATE: &str = "2026-11-01";

struct Cf {
    client: reqwest::Client,
    token: String,
    account: String,
}

impl Cf {
    fn from_env() -> Result<Self> {
        Ok(Self {
            client: reqwest::Client::new(),
            token: env::var("CLOUDFLARE_API_TOKEN").context("CLOUDFLARE_API_TOKEN not set")?,
            account: env::var("CLOUDFLARE_ACCOUNT_ID").context("CLOUDFLARE_ACCOUNT_ID not set")?,
        })
    }

    fn url(&self, path: &str) -> String {
        format!("{API}/accounts/{}{path}", self.account)
    }

    /// Unwraps Cloudflare's `{success, errors, messages, result}` envelope.
    async fn send(&self, req: reqwest::RequestBuilder) -> Result<(u16, Value)> {
        let res = req.bearer_auth(&self.token).send().await?;
        let status = res.status().as_u16();
        let body: Value = res.json().await.unwrap_or(Value::Null);
        Ok((status, body))
    }
}

fn summarize(label: &str, status: u16, body: &Value) {
    let ok = body["success"].as_bool().unwrap_or(false);
    println!("{label}: http={status} success={ok}");
    if let Some(errors) = body["errors"].as_array().filter(|e| !e.is_empty()) {
        println!("  errors: {}", Value::Array(errors.clone()));
    }
    if let Some(messages) = body["messages"].as_array().filter(|m| !m.is_empty()) {
        println!("  messages: {}", Value::Array(messages.clone()));
    }
}

async fn upload(cf: &Cf, name: &str, migration: &str) -> Result<()> {
    let build = PathBuf::from(env::var("SPIKE_BUILD").unwrap_or_else(|_| "do-worker/build".into()));
    let js = std::fs::read(build.join("index.js")).context("read index.js (run worker-build first)")?;
    let wasm = std::fs::read(build.join("index_bg.wasm")).context("read index_bg.wasm")?;
    let mut metadata = json!({
        "main_module": "index.js",
        "compatibility_date": COMPATIBILITY_DATE,
        "bindings": [
            { "type": "durable_object_namespace", "name": "SPIKE", "class_name": "SpikeObject" }
        ],
        "tags": ["crucible:spike"],
        "observability": { "enabled": true },
    });
    if migration != "none" {
        metadata["migrations"] = json!({ "new_tag": migration, "new_sqlite_classes": ["SpikeObject"] });
    }
    println!("metadata: {metadata}");
    // Module part names must match the import specifiers inside the main module ("./index_bg.wasm").
    let form = Form::new()
        .part("metadata", Part::text(metadata.to_string()).mime_str("application/json")?)
        .part(
            "index.js",
            Part::bytes(js).file_name("index.js").mime_str("application/javascript+module")?,
        )
        .part(
            "index_bg.wasm",
            Part::bytes(wasm).file_name("index_bg.wasm").mime_str("application/wasm")?,
        );
    let (status, body) = cf
        .send(cf.client.put(cf.url(&format!("/workers/scripts/{name}"))).multipart(form))
        .await?;
    summarize(&format!("PUT /workers/scripts/{name} (migration={migration})"), status, &body);
    let r = &body["result"];
    if !r.is_null() {
        for key in ["id", "etag", "startup_time_ms", "migration_tag", "has_modules", "handlers", "usage_model"] {
            if !r[key].is_null() {
                println!("  result.{key} = {}", r[key]);
            }
        }
    }
    Ok(())
}

async fn enable_subdomain(cf: &Cf, name: &str) -> Result<()> {
    let (status, body) = cf.send(cf.client.get(cf.url("/workers/subdomain"))).await?;
    summarize("GET /workers/subdomain", status, &body);
    let Some(sub) = body["result"]["subdomain"].as_str().map(str::to_string) else {
        bail!("account has no workers.dev subdomain; registering one changes account settings, so ask first");
    };
    let (status, body) = cf
        .send(
            cf.client
                .post(cf.url(&format!("/workers/scripts/{name}/subdomain")))
                .json(&json!({ "enabled": true, "previews_enabled": false })),
        )
        .await?;
    summarize(&format!("POST /workers/scripts/{name}/subdomain"), status, &body);
    println!("url: https://{name}.{sub}.workers.dev");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let name = env::var("SPIKE_SCRIPT").unwrap_or_else(|_| "crucible-spike".into());
    let cf = Cf::from_env()?;
    match args.first().map(String::as_str) {
        Some("upload") => upload(&cf, &name, args.get(1).map(String::as_str).unwrap_or("v1")).await,
        Some("settings") => {
            let (status, body) =
                cf.send(cf.client.get(cf.url(&format!("/workers/scripts/{name}/settings")))).await?;
            summarize("GET settings", status, &body);
            println!("  result = {}", body["result"]);
            Ok(())
        }
        Some("enable-subdomain") => enable_subdomain(&cf, &name).await,
        Some("delete") => {
            let (status, body) = cf
                .send(cf.client.delete(cf.url(&format!("/workers/scripts/{name}?force=true"))))
                .await?;
            summarize(&format!("DELETE /workers/scripts/{name}"), status, &body);
            Ok(())
        }
        _ => bail!("usage: spike-upload upload <tag|none> | settings | enable-subdomain | delete"),
    }
}
