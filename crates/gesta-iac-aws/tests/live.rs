//! Against AWS itself. Opt-in: it needs two symmetric KMS keys in one region, a Secrets Manager
//! secret that holds a JSON object, and credentials (the crate's front page lists them). It makes
//! nothing, and prints no value.
//!
//! ```bash
//! AWS_REGION=eu-west-1 AWS_LIVE_KEY=alias/one AWS_LIVE_OTHER_KEY=alias/two \
//! AWS_LIVE_SECRET=gesta/test AWS_LIVE_SECRET_KEY=<a member of it> \
//!   cargo test -p gesta-iac-aws --test live -- --ignored
//! ```

use gesta_iac::StageId;
use gesta_iac::kms::Kms;
use gesta_iac::seal::{KeyWrapper, OpenKeyring, SealError};
use gesta_iac::secrets::SecretSource;
use gesta_iac_aws::{AwsKms, AwsSecretsManager};

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name}"))
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn stage(name: &str) -> StageId {
    StageId::new("gesta-live", name).unwrap()
}

fn kms(name: &str) -> Kms<AwsKms> {
    let mut kms = Kms::new(AwsKms::new(name));
    kms.prepare(&env);
    kms
}

#[tokio::test]
#[ignore = "needs KMS keys and credentials"]
async fn kms_itself_agrees_with_the_fake() {
    let (key, other) = (var("AWS_LIVE_KEY"), var("AWS_LIVE_OTHER_KEY"));
    let mut ring = OpenKeyring::create(&stage("prod"), &[&kms(&key)]).await.unwrap();
    ring.finish().unwrap();
    let ring = ring.keyring().clone();
    OpenKeyring::open(&stage("prod"), ring.clone(), &[&kms(&key)]).await.unwrap();
    // `IncorrectKeyException`: passed over, not an outage.
    let error = OpenKeyring::open(&stage("prod"), ring.clone(), &[&kms(&other)]).await.err();
    assert!(
        !matches!(error, None | Some(SealError::Unavailable(_))),
        "another key was not refused"
    );
    let error = OpenKeyring::open(&stage("dev"), ring, &[&kms(&key)]).await.err().unwrap();
    assert!(error.to_string().contains("InvalidCiphertextException"), "{error}");
}

#[tokio::test]
#[ignore = "needs a Secrets Manager secret and credentials"]
async fn a_live_secret_holds_the_expected_key() {
    let mut source = AwsSecretsManager::new(var("AWS_LIVE_SECRET"));
    source.prepare(&env).await.map_err(|e| e.to_string()).unwrap();
    let key = var("AWS_LIVE_SECRET_KEY");
    assert!(source.get(&key).unwrap().is_some_and(|v| !v.is_empty()), "{key} was not found");
}
