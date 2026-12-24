//! Against a real Infisical project. Opt-in: needs credentials and a secret to find.
//!
//! ```bash
//! INFISICAL_TOKEN=… \
//! INFISICAL_LIVE_PROJECT=<project id or slug> INFISICAL_LIVE_ENVIRONMENT=dev \
//! INFISICAL_LIVE_KEY=<a key defined there> \
//!   cargo test -p gesta-infisical --test live -- --ignored
//! ```
//!
//! `INFISICAL_CLIENT_ID` and `INFISICAL_CLIENT_SECRET` work instead of `INFISICAL_TOKEN`. In a CI
//! job with an OIDC token, so does `INFISICAL_MACHINE_IDENTITY_ID`. `INFISICAL_API_URL` points at a
//! self-hosted instance. The value found is never printed.

use gesta_iac::secrets::{Env, SecretSource, Secrets};
use gesta_infisical::Infisical;

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name}"))
}

#[tokio::test]
#[ignore = "needs an Infisical project and credentials"]
async fn a_live_environment_holds_the_expected_key() {
    let (project, environment, key) = (
        var("INFISICAL_LIVE_PROJECT"),
        var("INFISICAL_LIVE_ENVIRONMENT"),
        var("INFISICAL_LIVE_KEY"),
    );
    let sources: Vec<Box<dyn SecretSource>> =
        vec![Env::process().into(), Infisical::new(project, environment).into()];
    let secrets = Secrets::prepare(sources).await.map_err(|e| e.to_string()).unwrap();
    let found = secrets.get(&key).unwrap();
    assert!(found.is_some_and(|v| !v.is_empty()), "{key} was not found");
}
