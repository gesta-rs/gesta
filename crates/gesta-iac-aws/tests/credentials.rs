//! How a run signs in to AWS, against a fake one: each way, their order, the region and the
//! address, keys that expire, and what errors say.

mod support;

use std::collections::BTreeMap;

use fake_http::{Lost, Reply, Server};
use gesta_iac::secrets::{SecretSource, redact};
use gesta_iac_aws::AwsSecretsManager;
use serde_json::json;
use support::{Aws, FEDERATED, JWT, KEY_ID, KEYS, ROLE, SECRET, Stored, owned};

const READ: &str = "secretsmanager:GetSecretValue";

fn start() -> Aws {
    let aws = Aws::start();
    aws.account().secrets.insert("bank".into(), Stored::Text(r#"{"KEY":"value"}"#.into()));
    aws
}

/// Read the secret: the shortest thing that needs a key.
async fn read(vars: &dyn Fn(&str) -> Option<String>) -> Result<(), String> {
    let mut source = AwsSecretsManager::new("bank");
    source.prepare(vars).await.map_err(|e| e.to_string())?;
    assert_eq!(source.get("KEY").unwrap().as_deref(), Some("value"));
    Ok(())
}

#[tokio::test]
async fn the_first_complete_set_of_variables_signs_in() {
    let aws = start();
    let all = [&KEYS[..], &FEDERATED[..2]].concat();
    read(&aws.vars(&all)).await.unwrap();
    assert_eq!(aws.take_calls(), [READ]);
    // Half of a set is not one.
    read(&aws.vars(&all[1..])).await.unwrap();
    let seen = aws.server.seen();
    let form = seen[0].form();
    assert_eq!((&*form["RoleArn"], &*form["RoleSessionName"]), (ROLE, "gesta"));
    assert_eq!(seen[1].header("x-amz-security-token"), Some("a-session-token-1/+=="));
    assert_eq!(aws.take_calls(), ["sts", READ]);

    let named = [&FEDERATED[..], &[("AWS_ROLE_SESSION_NAME", "ci-42")]].concat();
    read(&aws.vars(&named)).await.unwrap();
    assert_eq!(aws.server.seen()[0].form()["RoleSessionName"], "ci-42");
}

#[tokio::test]
async fn the_token_can_come_from_a_file_or_from_github() {
    let aws = start();
    let file = std::env::temp_dir().join(format!("gesta-aws-jwt-{}", std::process::id()));
    std::fs::write(&file, format!("{JWT}\n")).unwrap();
    let path = file.to_str().unwrap().to_owned();
    let vars = [FEDERATED[0], FEDERATED[2], ("AWS_WEB_IDENTITY_TOKEN_FILE", &path)];
    read(&aws.vars(&vars)).await.unwrap();
    std::fs::remove_file(file).unwrap();

    let github = Server::start(|_| Reply::json(200, json!({ "value": JWT })));
    let vars = [
        FEDERATED[0],
        FEDERATED[2],
        ("ACTIONS_ID_TOKEN_REQUEST_URL", github.url()),
        ("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "a-github-request-token"),
    ];
    read(&aws.vars(&vars)).await.unwrap();
    assert_eq!(github.seen()[0].query["audience"], "sts.amazonaws.com");
}

#[tokio::test]
async fn an_expired_session_is_replaced_once() {
    let aws = start();
    aws.account().expired_sessions = 1;
    read(&aws.vars(&FEDERATED)).await.unwrap();
    assert_eq!(aws.take_calls(), ["sts", READ, "sts", READ]);
    aws.account().expired_sessions = 5;
    let error = read(&aws.vars(&FEDERATED)).await.unwrap_err();
    assert!(error.contains("ExpiredTokenException"), "{error}");
    assert_eq!(aws.take_calls(), ["sts", READ, "sts", READ]);
}

#[tokio::test]
async fn a_lost_answer_while_assuming_the_role_is_asked_for_again() {
    for lost in [Lost::Before, Lost::After] {
        let aws = start();
        aws.server.lose(0, lost);
        read(&aws.vars(&FEDERATED)).await.unwrap();
        assert_eq!(aws.take_calls(), ["sts", "sts", READ]);
    }
}

#[tokio::test]
async fn refused_keys_that_were_given_name_their_variables() {
    let aws = start();
    let wrong_secret = [KEYS[0], ("AWS_SECRET_ACCESS_KEY", "a-wrong-secret-key"), KEYS[2]];
    let unknown = [("AWS_ACCESS_KEY_ID", "AKIDUNKNOWN"), KEYS[1], KEYS[2]];
    for (vars, why) in
        [(wrong_secret, "InvalidSignatureException"), (unknown, "UnrecognizedClientException")]
    {
        let error = read(&aws.vars(&vars)).await.unwrap_err();
        assert!(error.contains("AWS_SECRET_ACCESS_KEY") && error.contains(why), "{error}");
        assert!(!error.contains("a-wrong-secret"), "{error}");
        assert_eq!(aws.take_calls().len(), 1);
    }
    aws.account().access_keys.get_mut(KEY_ID).unwrap().expired = true;
    let error = read(&aws.vars(&KEYS)).await.unwrap_err();
    assert!(error.contains("AWS_SESSION_TOKEN was refused"), "{error}");
    assert!(error.contains("ExpiredTokenException: The security token"), "{error}");
}

#[tokio::test]
async fn a_role_that_cannot_be_assumed_says_why_and_shows_no_token() {
    let aws = start();
    let old = [FEDERATED[0], ("AWS_WEB_IDENTITY_TOKEN", "an.expired.jwt"), FEDERATED[2]];
    let error = read(&aws.vars(&old)).await.unwrap_err();
    assert!(error.contains("sts:AssumeRoleWithWebIdentity answered 400"), "{error}");
    assert!(error.contains("ExpiredTokenException: Token [redacted] is expired"), "{error}");
    let role = [("AWS_ROLE_ARN", "arn:aws:iam::1:role/other"), FEDERATED[1], FEDERATED[2]];
    let error = read(&aws.vars(&role)).await.unwrap_err();
    assert!(error.contains("403 Forbidden: AccessDenied: Not authorized"), "{error}");
}

#[tokio::test]
async fn what_is_missing_is_named_and_nothing_is_sent() {
    let aws = start();
    let error = read(&aws.vars(&KEYS[1..])).await.unwrap_err();
    for name in ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_ROLE_ARN", "OIDC"] {
        assert!(error.contains(name), "{name}: {error}");
    }
    let error = read(&aws.vars(&[FEDERATED[0], FEDERATED[2]])).await.unwrap_err();
    assert!(error.contains("AWS_WEB_IDENTITY_TOKEN_FILE"), "{error}");
    assert!(error.contains("id-token: write"), "{error}");
    let error = read(&aws.vars(&KEYS[..2])).await.unwrap_err();
    assert!(error.contains("no region: set AWS_REGION"), "{error}");
    // A region becomes part of a host name.
    let bad = [KEYS[0], KEYS[1], ("AWS_REGION", "evil.example.com/")];
    let error = read(&aws.vars(&bad)).await.unwrap_err();
    assert!(error.contains("is not a region"), "{error}");
    assert!(aws.take_calls().is_empty());
}

#[tokio::test]
async fn the_region_is_the_program_s_then_the_arn_s_then_the_variables() {
    let aws = start();
    let arn = "arn:aws:secretsmanager:eu-west-1:111122223333:secret:bank";
    aws.account().secrets.insert(arn.into(), Stored::Text(r#"{"KEY":"value"}"#.into()));
    let elsewhere = [KEYS[0], KEYS[1], ("AWS_REGION", "us-east-1")];
    // The fake takes signatures for eu-west-1 alone.
    assert!(read(&aws.vars(&elsewhere)).await.is_err());
    for mut source in
        [AwsSecretsManager::new("bank").region("eu-west-1"), AwsSecretsManager::new(arn)]
    {
        source.prepare(&aws.vars(&elsewhere)).await.unwrap();
    }
    let default = [KEYS[0], KEYS[1], ("AWS_DEFAULT_REGION", "eu-west-1")];
    read(&aws.vars(&default)).await.unwrap();
}

#[tokio::test]
async fn each_service_s_own_address_wins() {
    let (aws, nowhere) = (start(), Server::start(|_| Reply::json(400, json!({}))));
    let mut vars: BTreeMap<String, String> = owned(&FEDERATED);
    vars.insert("AWS_ENDPOINT_URL".into(), nowhere.url().into());
    vars.insert("AWS_ENDPOINT_URL_STS".into(), aws.server.url().into());
    vars.insert("AWS_ENDPOINT_URL_SECRETS_MANAGER".into(), aws.server.url().into());
    read(&|key: &str| vars.get(key).cloned()).await.unwrap();
    assert!(nowhere.seen().is_empty());
}

#[tokio::test]
async fn credentials_are_hidden_from_output_and_settings_are_not() {
    let aws = start();
    read(&aws.vars(&KEYS)).await.unwrap();
    read(&aws.vars(&FEDERATED)).await.unwrap();
    for secret in [SECRET, JWT, "a-session-secret-1/+=", "a-session-token-1/+=="] {
        assert_eq!(redact(secret), "[redacted]");
    }
    assert_eq!(redact("eu-west-1 gesta"), "eu-west-1 gesta");
    assert_eq!(redact(ROLE), ROLE);
}
