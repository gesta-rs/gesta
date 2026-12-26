// ANCHOR: infra
use std::process::ExitCode;

use first_domain::{ACCESS_KEY, definition};
use gesta_deploy_cloudflare::{DomainWorker, Runner};
use gesta_iac::Stack;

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
    Runner::new("booking")
        .backend(gesta_state_client::UrlStore)
        .backend(gesta_state_cloudflare::Opener::default())
        .run(booking)
        .await
}
// ANCHOR_END: infra
