//! Secrets Manager as a secret source, against a fake AWS.

mod support;

use gesta_iac::secrets::SecretSource;
use gesta_iac_aws::AwsSecretsManager;
use support::{Aws, KEYS, Stored};

async fn prepared(aws: &Aws, mut source: AwsSecretsManager) -> Result<AwsSecretsManager, String> {
    source.prepare(&aws.vars(&KEYS)).await.map_err(|e| e.to_string())?;
    Ok(source)
}

async fn error(aws: &Aws, source: AwsSecretsManager) -> String {
    prepared(aws, source).await.err().expect("the source should fail")
}

#[tokio::test]
async fn a_json_object_holds_a_key_for_each_member() {
    let aws = Aws::start();
    let text = r#"{"TEXT":"a value","PORT":3306,"ON":true,"OBJECT":{},"LIST":[1],"NOTHING":null}"#;
    aws.account().secrets.insert("bank/prod".into(), Stored::Text(text.into()));
    let source = prepared(&aws, AwsSecretsManager::new("bank/prod")).await.unwrap();
    assert_eq!(source.describe(), "AWS Secrets Manager bank/prod");
    assert_eq!(aws.take_calls(), ["secretsmanager:GetSecretValue"]);
    let get = |key: &str| source.get(key).unwrap();
    assert_eq!(get("TEXT").as_deref(), Some("a value"));
    assert_eq!((get("PORT").as_deref(), get("ON").as_deref()), (Some("3306"), Some("true")));
    for absent in ["OBJECT", "LIST", "NOTHING", "OTHER"] {
        assert_eq!(get(absent), None, "{absent}");
    }
    assert!(aws.take_calls().is_empty(), "a lookup sent a request");
}

#[tokio::test]
async fn a_plain_secret_is_one_key_s_value() {
    let aws = Aws::start();
    aws.account().secrets.insert("bank/cf".into(), Stored::Text("{\"a\": 1}".into()));
    let source = AwsSecretsManager::plain("CLOUDFLARE_API_TOKEN", "bank/cf");
    let source = prepared(&aws, source).await.unwrap();
    assert_eq!(source.get("CLOUDFLARE_API_TOKEN").unwrap().as_deref(), Some("{\"a\": 1}"));
    assert_eq!(source.get("a").unwrap(), None);
}

#[tokio::test]
async fn a_secret_that_cannot_be_read_is_an_error_that_shows_no_value() {
    let aws = Aws::start();
    let text = Stored::Text("a-value-nobody-should-see".into());
    aws.account().secrets.insert("text".into(), text);
    aws.account().secrets.insert("binary".into(), Stored::Binary);
    aws.account().secrets.insert("deleted".into(), Stored::Deleted);
    for (name, why) in [
        ("text", "it is not a JSON object; for one value, use AwsSecretsManager::plain"),
        ("binary", "it is binary"),
        ("deleted", "InvalidRequestException: You can't perform this operation"),
        ("missing", "ResourceNotFoundException: Secrets Manager can't find"),
    ] {
        let text = error(&aws, AwsSecretsManager::new(name)).await;
        assert!(text.contains(&format!("AWS Secrets Manager {name}")), "{text}");
        assert!(text.contains(why) && !text.contains("nobody"), "{text}");
    }
    // Secrets Manager answers this with 400, and names the type in a header alone.
    aws.account().denied.push("secretsmanager:GetSecretValue".into());
    let text = error(&aws, AwsSecretsManager::new("text")).await;
    assert!(text.contains("AccessDeniedException: User is not authorized"), "{text}");
}
