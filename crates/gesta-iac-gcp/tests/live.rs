//! Against Google Cloud itself. Opt-in: it needs two symmetric Cloud KMS keys and credentials (the
//! crate's front page lists them). It makes nothing.
//!
//! ```bash
//! GOOGLE_OAUTH_ACCESS_TOKEN="$(gcloud auth print-access-token)" \
//! GCP_LIVE_KEY=projects/…/cryptoKeys/one GCP_LIVE_OTHER_KEY=projects/…/cryptoKeys/two \
//!   cargo test -p gesta-iac-gcp --test live -- --ignored --nocapture
//! ```
//!
//! Google does not document how it refuses another key's ciphertext, a changed one or another
//! stage's, so this prints what it answers.

use gesta_iac::StageId;
use gesta_iac::kms::Kms;
use gesta_iac::seal::{KeyWrapper, Keyring, OpenKeyring};
use gesta_iac_gcp::GcpKms;

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name}"))
}

fn stage(name: &str) -> StageId {
    StageId::new("gesta-live", name).unwrap()
}

fn kms(name: &str) -> Kms<GcpKms> {
    let mut kms = Kms::new(GcpKms::new(name));
    kms.prepare(&|key| std::env::var(key).ok().filter(|v| !v.is_empty()));
    kms
}

/// What Google says of `ring`, which it must refuse, without the keys' names.
async fn refusal(what: &str, ring: Keyring, at: &str, key: &str) {
    let error = OpenKeyring::open(&stage(at), ring, &[&kms(key)]).await.err();
    let error = error.unwrap_or_else(|| panic!("{what} was not refused")).to_string();
    assert!(error.contains("refused the wrapping"), "{what} was not a refusal");
    let answer = error.split("cloudkms decrypt answered").nth(1).unwrap_or("nothing");
    eprintln!("{what}:{}", answer.replace(key, "KEY"));
}

#[tokio::test]
#[ignore = "needs Cloud KMS keys and credentials"]
async fn cloud_kms_itself_agrees_with_the_fake() {
    let (key, other) = (var("GCP_LIVE_KEY"), var("GCP_LIVE_OTHER_KEY"));
    let mut ring = OpenKeyring::create(&stage("prod"), &[&kms(&key)]).await.unwrap();
    ring.finish().unwrap();
    let ring = ring.keyring().clone();
    OpenKeyring::open(&stage("prod"), ring.clone(), &[&kms(&key)]).await.unwrap();

    refusal("another stage", ring.clone(), "dev", &key).await;
    let mut renamed = ring.clone();
    renamed.data_keys[0].wrappings[0].kms.as_mut().unwrap().key = other.clone();
    refusal("another key", renamed, "prod", &other).await;
    let mut changed = ring;
    let ciphertext = &mut changed.data_keys[0].wrappings[0].ciphertext;
    let last = if ciphertext.ends_with('A') { "Q" } else { "A" };
    ciphertext.replace_range(ciphertext.len() - 1.., last);
    refusal("a changed ciphertext", changed, "prod", &key).await;
}
