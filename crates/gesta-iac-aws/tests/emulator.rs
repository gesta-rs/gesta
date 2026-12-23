//! Against moto, an AWS emulator someone else wrote. Opt-in. It checks the shape of requests and
//! answers, and verifies no signature.
//!
//! ```bash
//! docker run -d --name gesta-moto -p 127.0.0.1:8822:5000 motoserver/moto
//! AWS_EMULATOR_URL=http://127.0.0.1:8822 \
//!   cargo test -p gesta-iac-aws --test emulator -- --ignored
//! docker rm -f gesta-moto
//! ```

use gesta_iac::StageId;
use gesta_iac::http::{Http, Request};
use gesta_iac::kms::Kms;
use gesta_iac::seal::{KeyWrapper, OpenKeyring};
use gesta_iac::secrets::SecretSource;
use gesta_iac_aws::{AwsKms, AwsSecretsManager};
use serde_json::{Value, json};

/// Ask the emulator for something this crate never does.
async fn ask(address: &str, service: &str, target: &str, body: Value) -> Value {
    // It takes the service and the region from the credential's scope.
    let scope = format!("Credential=AKID/20261223/eu-west-1/{service}/aws4_request");
    let request = Request::post(address, body.to_string())
        .header("content-type", "application/x-amz-json-1.1")
        .header("x-amz-target", target)
        .header(
            "authorization",
            &format!("AWS4-HMAC-SHA256 {scope}, SignedHeaders=host, Signature=0"),
        );
    let answer = Http::new().unwrap().send(&request, |_| false).await.unwrap();
    let text = String::from_utf8_lossy(answer.body()).into_owned();
    assert!(answer.is_success(), "{target}: {text}");
    serde_json::from_str(&text).unwrap()
}

#[tokio::test]
#[ignore = "needs the moto emulator"]
async fn the_emulator_agrees_with_the_fake() {
    let address = std::env::var("AWS_EMULATOR_URL").expect("set AWS_EMULATOR_URL");
    let made = ask(&address, "kms", "TrentService.CreateKey", json!({})).await;
    let arn = made["KeyMetadata"]["Arn"].as_str().unwrap().to_owned();
    let alias = json!({ "AliasName": "alias/gesta-state", "TargetKeyId": arn });
    let request = Request::post(address.clone(), alias.to_string())
        .header("content-type", "application/x-amz-json-1.1")
        .header("x-amz-target", "TrentService.CreateAlias")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=AKID/20261223/eu-west-1/kms/aws4_request, \
             SignedHeaders=host, Signature=0",
        );
    Http::new().unwrap().send(&request, |_| false).await.unwrap();
    let secret =
        json!({ "Name": "bank/prod", "SecretString": r#"{"TEXT":"a value","PORT":3306}"# });
    ask(&address, "secretsmanager", "secretsmanager.CreateSecret", secret).await;

    // Static keys, then a role assumed with an OIDC token.
    let keys = [("AWS_ACCESS_KEY_ID", "AKID"), ("AWS_SECRET_ACCESS_KEY", "a-test-secret-key")];
    let role = [
        ("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/deploys"),
        ("AWS_WEB_IDENTITY_TOKEN", "header.claims.signature"),
    ];
    for vars in [keys, role] {
        let lookup = |key: &str| match key {
            "AWS_ENDPOINT_URL" => Some(address.clone()),
            "AWS_REGION" => Some("eu-west-1".to_owned()),
            _ => vars.iter().find(|(k, _)| *k == key).map(|(_, v)| (*v).to_owned()),
        };
        let kms = |name: &str| {
            let mut kms = Kms::new(AwsKms::new(name));
            kms.prepare(&lookup);
            kms
        };
        let stage = |name| StageId::new("bank", name).unwrap();
        let mut ring =
            OpenKeyring::create(&stage("prod"), &[&kms("alias/gesta-state")]).await.unwrap();
        ring.finish().unwrap();
        let ring = ring.keyring().clone();
        assert_eq!(ring.data_keys[0].wrappings[0].kms.clone().unwrap().key, arn);
        OpenKeyring::open(&stage("prod"), ring.clone(), &[&kms(&arn)]).await.unwrap();
        let error = OpenKeyring::open(&stage("dev"), ring, &[&kms(&arn)]).await.err().unwrap();
        assert!(error.to_string().contains("InvalidCiphertextException"), "{error}");
        let error = OpenKeyring::create(&stage("prod"), &[&kms("alias/missing")]).await.err();
        assert!(error.unwrap().to_string().contains("NotFoundException"));

        let mut source = AwsSecretsManager::new("bank/prod");
        source.prepare(&lookup).await.unwrap();
        assert_eq!(source.get("TEXT").unwrap().as_deref(), Some("a value"));
        assert_eq!(source.get("PORT").unwrap().as_deref(), Some("3306"));
        let error = AwsSecretsManager::new("missing").prepare(&lookup).await.unwrap_err();
        assert!(error.to_string().contains("ResourceNotFoundException"), "{error}");
    }
}
