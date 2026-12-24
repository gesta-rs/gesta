//! A stage sealed under a KMS key, against a fake AWS.

mod support;

use fake_http::Lost;
use gesta_iac::StageId;
use gesta_iac::kms::Kms;
use gesta_iac::seal::{Key, KeyWrapper, Keyring, OpenKeyring, SealError, StateKey};
use gesta_iac_aws::AwsKms;
use serde_json::json;
use support::{Aws, KEYS, OTHER, STATE};

const ROW: &[u8] = br#"{"format":1,"fqn":"photos"}"#;

fn stage() -> StageId {
    StageId::new("bank", "prod").unwrap()
}

/// `kms`, prepared with the static keys.
fn prepared(aws: &Aws, kms: AwsKms) -> Kms<AwsKms> {
    let mut kms = Kms::new(kms);
    kms.prepare(&aws.vars(&KEYS));
    kms
}

fn state(aws: &Aws) -> Kms<AwsKms> {
    prepared(aws, AwsKms::new("alias/gesta-state"))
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
async fn a_kms_key_seals_and_opens_a_stage_by_any_of_its_names() {
    let aws = Aws::start();
    let made = create(&[&state(&aws)]).await.unwrap();
    let sealed = made.sealer().seal("photos", ROW).unwrap();

    let seen = aws.server.seen();
    let context = json!({ "gesta:stack": "bank", "gesta:stage": "prod" });
    for (request, action) in seen.iter().zip(["Encrypt", "Decrypt"]) {
        assert_eq!(request.header("x-amz-target"), Some(&*format!("TrentService.{action}")));
        let body = request.json();
        assert_eq!(body["EncryptionContext"], context);
        // As the program names it, not as the keyring does.
        assert_eq!(body["KeyId"], "alias/gesta-state");
    }
    assert_eq!(aws.take_calls(), ["kms:Encrypt", "kms:Decrypt"]);
    let kms = made.keyring().data_keys[0].wrappings[0].kms.clone().unwrap();
    assert_eq!((kms.key.as_str(), kms.version), (STATE, None));
    assert!(made.keyring().wrapper_ids()[0].starts_with("aws-kms:"));

    for name in ["alias/gesta-state", "state", STATE] {
        let opened = open(made.keyring(), &[&prepared(&aws, AwsKms::new(name))]).await;
        assert_eq!(opened.unwrap().sealer().open("photos", &sealed).unwrap(), ROW, "{name}");
        // Two names of one key are one wrapper.
        let again = create(&[&prepared(&aws, AwsKms::new(name))]).await.unwrap();
        assert_eq!(again.keyring().wrapper_ids(), made.keyring().wrapper_ids(), "{name}");
    }
}

#[tokio::test]
async fn another_key_s_wrapping_is_passed_over_even_when_it_may_be_used() {
    let aws = Aws::start();
    let made = create(&[&state(&aws)]).await.unwrap();
    let other = prepared(&aws, AwsKms::new("other"));
    // The caller may use both keys, so without `KeyId` KMS would open it for either.
    let result = open(made.keyring(), &[&other]).await;
    assert!(matches!(result, Err(SealError::NoKey(_))));
    open(made.keyring(), &[&other, &state(&aws)]).await.unwrap();
}

#[tokio::test]
async fn a_changed_wrapping_and_another_stage_are_refused() {
    let aws = Aws::start();
    let made = create(&[&state(&aws)]).await.unwrap();
    let elsewhere = StageId::new("bank", "dev").unwrap();
    let moved = OpenKeyring::open(&elsewhere, made.keyring().clone(), &[&state(&aws)]).await;
    let text = moved.err().unwrap().to_string();
    assert!(text.contains("refused the wrapping aws-kms:"), "{text}");
    assert!(text.contains("InvalidCiphertextException"), "{text}");

    let mut changed = made.keyring().clone();
    changed.data_keys[0].wrappings[0].ciphertext = "AAAA".into();
    let text = error(&changed, &state(&aws)).await;
    assert!(text.contains("kms:Decrypt answered 400 Bad Request: Invalid"), "{text}");
}

#[tokio::test]
async fn a_key_that_cannot_be_used_is_an_error_with_kms_s_reason() {
    let aws = Aws::start();
    let rsa = "arn:aws:kms:eu-west-1:111122223333:key/rsa";
    aws.account().keys.insert(rsa.into(), false);
    aws.account().disabled.push(OTHER.into());
    for (name, why) in [
        ("rsa", "InvalidKeyUsageException: The algorithm"),
        ("other", "DisabledException: "),
        ("missing", "NotFoundException: Key 'missing' does not exist"),
    ] {
        let made = create(&[&prepared(&aws, AwsKms::new(name))]).await;
        let text = made.err().expect(name).to_string();
        assert!(text.contains(&format!("AWS KMS key {name} could not be asked")), "{text}");
        assert!(text.contains(why), "{text}");
    }
    aws.account().denied.push("kms:Decrypt".into());
    let text = create(&[&state(&aws)]).await.err().unwrap().to_string();
    assert!(text.contains("cannot unwrap it, so the keyring was not changed"), "{text}");
    assert!(text.contains("403 Forbidden: AccessDeniedException: User is not"), "{text}");
}

#[tokio::test]
async fn a_lost_answer_at_any_request_changes_nothing() {
    for n in 0..2 {
        for lost in [Lost::Before, Lost::After] {
            let aws = Aws::start();
            aws.server.lose(n, lost);
            let made = create(&[&state(&aws)]).await.unwrap();
            assert_eq!(aws.take_calls().len(), 3, "{n} {lost:?}");
            aws.server.lose(0, lost);
            open(made.keyring(), &[&state(&aws)]).await.unwrap();
        }
    }
}

#[tokio::test]
async fn throttling_and_faults_are_retried_by_type_and_an_outage_is_not_a_wrong_key() {
    let aws = Aws::start();
    let local = StateKey::new(Key::generate().unwrap());
    let made = create(&[&state(&aws), &local]).await.unwrap();
    aws.take_calls();
    for failure in [
        (400, "ThrottlingException"),
        (408, "RequestTimeoutException"),
        (500, "KMSInternalException"),
        (500, "DependencyTimeoutException"),
        (500, "KeyUnavailableException"),
        (503, "ServiceUnavailable"),
    ] {
        aws.account().failures = vec![failure];
        open(made.keyring(), &[&state(&aws)]).await.unwrap_or_else(|e| panic!("{failure:?}: {e}"));
        assert_eq!(aws.take_calls().len(), 2, "{failure:?}");
    }
    // Also 400, and final.
    aws.account().failures = vec![(400, "KMSInvalidStateException")];
    assert!(error(made.keyring(), &state(&aws)).await.contains("KMSInvalidStateException"));
    assert_eq!(aws.take_calls().len(), 1);

    aws.server.down(true);
    let result = open(made.keyring(), &[&state(&aws)]).await;
    assert!(matches!(result, Err(SealError::Unavailable(_))));
    open(made.keyring(), &[&state(&aws), &local]).await.unwrap();
}

#[tokio::test]
async fn a_key_in_another_region_is_passed_over_without_a_request() {
    let aws = Aws::start();
    let made = create(&[&state(&aws)]).await.unwrap();
    aws.take_calls();
    let ring = |arn: &str| {
        let mut ring = made.keyring().clone();
        ring.data_keys[0].wrappings[0].kms.as_mut().unwrap().key = arn.into();
        ring
    };
    let there = ring("arn:aws:kms:us-east-1:111122223333:key/state");
    assert!(open(&there, &[&state(&aws)]).await.is_err());
    assert!(aws.take_calls().is_empty());
    // A multi-Region key's replica here may open what one there wrapped, so it is asked. Then the
    // keyring's `mac` refuses the name this test changed.
    let replica = ring("arn:aws:kms:us-east-1:111122223333:key/mrk-state");
    assert!(open(&replica, &[&state(&aws)]).await.is_err());
    assert_eq!(aws.take_calls(), ["kms:Decrypt"]);
}
