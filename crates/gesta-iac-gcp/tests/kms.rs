//! A stage sealed under a Cloud KMS key, against a fake Google.

mod support;

use fake_http::Lost;
use gesta_iac::StageId;
use gesta_iac::kms::Kms;
use gesta_iac::seal::{Key, KeyWrapper, Keyring, OpenKeyring, SealError, StateKey};
use gesta_iac_gcp::GcpKms;
use support::{Google, OTHER, STATE, TOKEN, symmetric};

const ROW: &[u8] = br#"{"format":1,"fqn":"photos"}"#;

fn stage() -> StageId {
    StageId::new("bank", "prod").unwrap()
}

fn key(google: &Google, name: &str) -> Kms<GcpKms> {
    let mut kms = Kms::new(GcpKms::new(name).endpoint(google.server.url()));
    kms.prepare(&|key| (key == "GOOGLE_OAUTH_ACCESS_TOKEN").then(|| TOKEN.to_owned()));
    kms
}

fn state(google: &Google) -> Kms<GcpKms> {
    key(google, STATE)
}

async fn create(wrappers: &[&dyn KeyWrapper]) -> Result<OpenKeyring, SealError> {
    let mut ring = OpenKeyring::create(&stage(), wrappers).await?;
    ring.finish()?;
    Ok(ring)
}

async fn open(ring: &Keyring, wrappers: &[&dyn KeyWrapper]) -> Result<OpenKeyring, SealError> {
    OpenKeyring::open(&stage(), ring.clone(), wrappers).await
}

async fn error(ring: &Keyring, wrapper: &dyn KeyWrapper) -> String {
    open(ring, &[wrapper]).await.err().expect("the keyring should not open").to_string()
}

#[tokio::test]
async fn a_cloud_kms_key_seals_and_opens_a_stage() {
    let google = Google::start();
    google.account().keys.get_mut(STATE).unwrap().versions = 3;
    let made = create(&[&state(&google)]).await.unwrap();
    let sealed = made.sealer().seal("photos", ROW).unwrap();
    let seen = google.server.seen();
    let paths: Vec<_> = seen.iter().map(|r| r.path.clone()).collect();
    assert_eq!(paths, [format!("/v1/{STATE}:encrypt"), format!("/v1/{STATE}:decrypt")]);
    let data = |n: usize| seen[n].json()["additionalAuthenticatedData"].clone();
    assert!(data(0).is_string());
    assert_eq!(data(0), data(1));

    let kms = made.keyring().data_keys[0].wrappings[0].kms.clone().unwrap();
    assert_eq!((kms.key.as_str(), kms.version.as_deref()), (STATE, Some("3")));
    assert!(made.keyring().wrapper_ids()[0].starts_with("gcp-kms:"));
    let opened = open(made.keyring(), &[&state(&google)]).await.unwrap();
    assert_eq!(opened.sealer().open("photos", &sealed).unwrap(), ROW);
}

#[tokio::test]
async fn another_key_s_wrapping_is_passed_over_without_a_request() {
    let google = Google::start();
    let made = create(&[&state(&google)]).await.unwrap();
    google.take_calls();
    let result = open(made.keyring(), &[&key(&google, OTHER)]).await;
    assert!(matches!(result, Err(SealError::NoKey(_))));
    assert!(google.take_calls().is_empty());

    // A keyring that says the other key made it is sent to that key, and Google refuses.
    let mut renamed = made.keyring().clone();
    renamed.data_keys[0].wrappings[0].kms.as_mut().unwrap().key = OTHER.into();
    let text = error(&renamed, &key(&google, OTHER)).await;
    assert!(text.contains("refused the wrapping gcp-kms:"), "{text}");
    assert!(text.contains("400 Bad Request: INVALID_ARGUMENT: Decryption failed"), "{text}");
}

#[tokio::test]
async fn a_changed_wrapping_and_another_stage_are_refused() {
    let google = Google::start();
    let made = create(&[&state(&google)]).await.unwrap();
    let elsewhere = StageId::new("bank", "dev").unwrap();
    let moved = OpenKeyring::open(&elsewhere, made.keyring().clone(), &[&state(&google)]).await;
    assert!(moved.err().unwrap().to_string().contains("INVALID_ARGUMENT"));
    let mut changed = made.keyring().clone();
    changed.data_keys[0].wrappings[0].ciphertext = "AAAA".into();
    assert!(error(&changed, &state(&google)).await.contains("INVALID_ARGUMENT"));
}

#[tokio::test]
async fn a_key_that_cannot_be_used_is_an_error_with_google_s_reason() {
    let google = Google::start();
    let named = |name: &str| STATE.replace("cryptoKeys/state", &format!("cryptoKeys/{name}"));
    let rsa = support::Key { purpose: "ASYMMETRIC_DECRYPT", ..symmetric() };
    let disabled = support::Key { enabled: false, ..symmetric() };
    google.account().keys.insert(named("rsa"), rsa);
    google.account().keys.insert(named("disabled"), disabled);
    for (name, why) in [
        ("rsa", "FAILED_PRECONDITION: CryptoKey purpose: ASYMMETRIC_DECRYPT"),
        ("disabled", "is not enabled"),
        ("missing", "404 Not Found: NOT_FOUND"),
    ] {
        let made = create(&[&key(&google, &named(name))]).await;
        let text = made.err().expect(name).to_string();
        assert!(text.contains("could not be asked: cloudkms encrypt answered"), "{text}");
        assert!(text.contains(why), "{text}");
    }
    google.account().denied.insert("decrypt".into());
    let text = create(&[&state(&google)]).await.err().unwrap().to_string();
    assert!(text.contains("cannot unwrap it, so the keyring was not changed"), "{text}");
    assert!(text.contains("403 Forbidden: PERMISSION_DENIED"), "{text}");
}

#[tokio::test]
async fn a_name_that_is_not_a_key_s_is_refused_before_any_request() {
    let google = Google::start();
    for name in [
        "state",
        "alias/state",
        &format!("{STATE}/cryptoKeyVersions/1"),
        &format!("/{STATE}"),
        &STATE.replace("acme", ".."),
        &STATE.replace("state", "state:destroy"),
        &STATE.replace("state", "a?b"),
        &STATE.replace("gesta", ""),
    ] {
        let made = create(&[&key(&google, name)]).await;
        assert!(made.is_err(), "{name}");
    }
    let text = create(&[&key(&google, "state")]).await.err().unwrap().to_string();
    assert!(text.contains("projects/PROJECT/locations/LOCATION/keyRings/RING"), "{text}");
    assert!(google.take_calls().is_empty());
    let domain = STATE.replace("acme", "example.com:acme");
    google.account().keys.insert(domain.clone(), symmetric());
    create(&[&key(&google, &domain)]).await.unwrap();
}

#[tokio::test]
async fn a_lost_answer_at_any_request_changes_nothing() {
    for n in 0..2 {
        for lost in [Lost::Before, Lost::After] {
            let google = Google::start();
            google.server.lose(n, lost);
            let made = create(&[&state(&google)]).await.unwrap();
            assert_eq!(google.take_calls().len(), 3, "{n} {lost:?}");
            google.server.lose(0, lost);
            open(made.keyring(), &[&state(&google)]).await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_busy_service_is_asked_again_and_an_outage_is_not_a_wrong_key() {
    let google = Google::start();
    let local = StateKey::new(Key::generate().unwrap());
    let made = create(&[&state(&google), &local]).await.unwrap();
    for status in [429, 500, 503, 504] {
        google.account().statuses = vec![status];
        open(made.keyring(), &[&state(&google)]).await.unwrap_or_else(|e| panic!("{status}: {e}"));
    }
    google.server.down(true);
    let result = open(made.keyring(), &[&state(&google)]).await;
    assert!(matches!(result, Err(SealError::Unavailable(_))));
    open(made.keyring(), &[&state(&google), &local]).await.unwrap();
}
