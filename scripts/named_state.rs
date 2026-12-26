mod support;

use std::{env, path::Path};

use gesta_iac::secrets::Secrets;
use gesta_iac::{Secret, StoreChoice, StoreOpener};
use gesta_iac_cloudflare::Bundle;
use gesta_state_cloudflare::{Opener, deploy_state_worker, state_worker};
use support::World;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let world = World::default();
    let api = world.api();
    let choice = StoreChoice::named("cloudflare", Some("rehearsal".into()));
    let secrets = Secrets::prepare(vec![]).await.unwrap();
    let error = Opener::new(api.clone()).open(&choice, &secrets).await.err().unwrap();
    let message = error.to_string();
    assert!(message.contains("gesta-state-rehearsal"), "{message}");
    assert!(message.contains("state init --state cloudflare:rehearsal"), "{message}");

    // With --dev, the rehearsal also has the real packaged state Worker bundle.
    if let Some(directory) = env::args_os().nth(1) {
        let bundle = Bundle::read(Path::new(&directory)).unwrap();
        let token = Secret::new("GESTA_STATE_TOKEN", "rehearsal");
        let script = state_worker(bundle, Some("rehearsal"), &token, 30).unwrap();
        deploy_state_worker(&api, script.clone()).await.unwrap();
        let namespace = |class| world.cloud.namespace_of("gesta-state-rehearsal", class).unwrap();
        let classes = ["StateIndex", "StateStage"];
        let before = classes.map(namespace);
        deploy_state_worker(&api, script).await.unwrap();
        assert_eq!(classes.map(namespace), before);
    }
}
