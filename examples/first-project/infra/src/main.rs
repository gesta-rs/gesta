// ANCHOR: infra
use std::process::ExitCode;

use first_domain::{ACCESS_KEY, definition};
use gesta_iac::Stack;
use gesta_iac_cloudflare::{DomainWorker, run};

const WORKER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../worker");

fn booking(stack: &mut Stack) {
    let model = match definition() {
        Ok(model) => model,
        Err(errors) => {
            for error in errors {
                stack.error(error.to_string());
            }
            return;
        }
    };
    let mut worker = DomainWorker::build(model.manifest(), WORKER).workers_dev(true);
    match stack.secret(ACCESS_KEY) {
        Ok(key) => worker = worker.secret(ACCESS_KEY, key),
        Err(error) => stack.error(error.to_string()),
    }
    if !stack.is_dev() {
        match stack.secret("FIRST_TOKEN_KEY") {
            Ok(key) => worker = worker.secret("GESTA_TOKEN_KEY", key),
            Err(error) => stack.error(error.to_string()),
        }
    }
    let api = worker.add(stack, "api");
    stack.output("url", api.output::<String>("url"));
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    run("booking", booking).await
}
// ANCHOR_END: infra
