//! How a run signs in to Vault, against a fake one: each way, their order, tokens that expire, and
//! what errors say.

mod support;

use std::cell::RefCell;
use std::collections::BTreeSet;

use fake_http::{Reply, Server};
use gesta_iac::secrets::{SecretSource, redact};
use gesta_iac_hashicorp_vault::VaultKv;
use serde_json::json;
use support::{JWT, SECRET_ID, TOKEN, Vars, Vault};

const APPROLE: [(&str, &str); 2] = [("VAULT_ROLE_ID", "a-role-id"), ("VAULT_SECRET_ID", SECRET_ID)];
const LOGIN: [(&str, &str); 2] = [("VAULT_ROLE", "deploys"), ("VAULT_JWT", JWT)];
const READ: &str = "secret/data/bank";

fn start() -> Vault {
    let vault = Vault::start();
    vault.account().v2.insert("secret/bank".into(), Some(json!({ "KEY": "value" })));
    vault
}

/// Read the secret: the shortest thing that needs a token.
async fn read_with(mut kv: VaultKv, vars: &Vars) -> Result<(), String> {
    kv.prepare(&vars.get()).await.map_err(|e| e.to_string())?;
    assert_eq!(kv.get("KEY").unwrap().as_deref(), Some("value"));
    Ok(())
}

async fn read(vars: &Vars) -> Result<(), String> {
    read_with(VaultKv::new("secret", "bank"), vars).await
}

#[tokio::test]
async fn the_first_complete_set_of_variables_signs_in() {
    let vault = start();
    let all = [&[("VAULT_TOKEN", TOKEN)][..], &APPROLE, &LOGIN].concat();
    read(&vault.vars(&all)).await.unwrap();
    assert_eq!(vault.take_paths(), [READ]);
    read(&vault.vars(&all[1..])).await.unwrap();
    assert_eq!(vault.take_paths(), ["auth/approle/login", READ]);
    // Half of a set is not one.
    read(&vault.vars(&all[2..])).await.unwrap();
    assert_eq!(vault.take_paths(), ["auth/jwt/login", READ]);
}

#[tokio::test]
async fn the_jwt_can_come_from_a_file_or_from_github() {
    let vault = start();
    let file = std::env::temp_dir().join(format!("gesta-vault-jwt-{}", std::process::id()));
    std::fs::write(&file, format!("{JWT}\n")).unwrap();
    let path = file.to_str().unwrap().to_owned();
    read(&vault.vars(&[("VAULT_ROLE", "deploys"), ("VAULT_JWT_FILE", &path)])).await.unwrap();
    std::fs::remove_file(file).unwrap();

    let github = Server::start(|_| Reply::json(200, json!({ "value": JWT })));
    let vars = [
        ("VAULT_ROLE", "deploys"),
        ("VAULT_JWT_AUDIENCE", "https://vault.example.com"),
        ("ACTIONS_ID_TOKEN_REQUEST_URL", github.url()),
        ("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "a-github-request-token"),
    ];
    read(&vault.vars(&vars)).await.unwrap();
    assert_eq!(github.seen()[0].query["audience"], "https://vault.example.com");
}

#[tokio::test]
async fn auth_can_be_mounted_elsewhere() {
    let vault = start();
    vault.account().approle = "ci/roles".into();
    let kv = VaultKv::new("secret", "bank").auth_mount("/ci/roles/");
    read_with(kv, &vault.vars(&APPROLE)).await.unwrap();
    assert_eq!(vault.take_paths(), ["auth/ci/roles/login", READ]);
}

#[tokio::test]
async fn an_expired_token_is_replaced_once() {
    for (vars, openbao) in [(APPROLE, false), (LOGIN, false), (APPROLE, true), (LOGIN, true)] {
        let vault = start();
        vault.account().openbao = openbao;
        vault.account().revoked = 1;
        read(&vault.vars(&vars)).await.unwrap();
        assert_eq!(vault.take_paths().len(), 4);
        vault.account().revoked = 5;
        let error = read(&vault.vars(&vars)).await.unwrap_err();
        assert!(error.contains("403 Forbidden: "), "{error}");
        assert_eq!(vault.take_paths().len(), 4);
    }
}

#[tokio::test]
async fn a_refused_token_that_was_given_names_its_variable() {
    let vault = start();
    let error = read(&vault.vars(&[("VAULT_TOKEN", "hvs.expired-token")])).await.unwrap_err();
    assert!(error.contains("VAULT_TOKEN was refused"), "{error}");
    assert!(!error.contains("hvs.expired"), "{error}");
    assert_eq!(vault.take_paths(), [READ]);
}

#[tokio::test]
async fn a_token_without_permission_is_an_error_that_says_so() {
    let vault = start();
    vault.account().denied.insert(READ.into());
    let error = read(&vault.vars(&[("VAULT_TOKEN", TOKEN)])).await.unwrap_err();
    assert!(error.contains("VAULT_TOKEN was refused"), "{error}");
    assert!(error.contains("permission denied") && !error.contains("invalid token"), "{error}");
    assert_eq!(vault.take_paths(), [READ]);
    // OpenBao does not say whether the token or its permission is at fault, so a run that can sign
    // in again does, once.
    let error = read(&vault.vars(&APPROLE)).await.unwrap_err();
    assert!(error.contains("permission denied"), "{error}");
    assert_eq!(vault.take_paths(), ["auth/approle/login", READ, "auth/approle/login", READ]);
    // A secret id good for one login must not hide why the second was needed.
    let uses = vault.account().logins + 1;
    vault.account().secret_id_uses = Some(uses);
    let error = read(&vault.vars(&APPROLE)).await.unwrap_err();
    let refused = "GET /v1/secret/data/bank answered 403, and signing in again failed: ";
    assert!(error.contains(refused), "{error}");
}

#[tokio::test]
async fn a_rejected_login_says_why_and_shows_no_credential() {
    let vault = start();
    let wrong = [("VAULT_ROLE_ID", "a-role-id"), ("VAULT_SECRET_ID", "wrong-secret-id")];
    let error = read(&vault.vars(&wrong)).await.unwrap_err();
    assert!(error.contains("POST /v1/auth/approle/login answered 400"), "{error}");
    assert!(error.contains("invalid role or secret ID") && !error.contains("wrong-"), "{error}");
    // Vault's own message quotes the token here.
    let old = [("VAULT_ROLE", "deploys"), ("VAULT_JWT", "an.expired.jwt")];
    let error = read(&vault.vars(&old)).await.unwrap_err();
    assert!(error.contains("error validating token: [redacted] has expired"), "{error}");
}

#[tokio::test]
async fn what_is_missing_is_named_and_nothing_is_sent() {
    let vault = start();
    let error = read(&vault.vars(&[("VAULT_ROLE_ID", "a-role-id")])).await.unwrap_err();
    for name in ["VAULT_TOKEN", "VAULT_ROLE_ID", "VAULT_SECRET_ID", "VAULT_ROLE", "OIDC"] {
        assert!(error.contains(name), "{name}: {error}");
    }
    let error = read(&vault.vars(&[("VAULT_ROLE", "deploys")])).await.unwrap_err();
    assert!(error.contains("VAULT_JWT") && error.contains("id-token: write"), "{error}");
    let no_address = vault.vars(&[("VAULT_TOKEN", TOKEN)]).without("VAULT_ADDR");
    let error = read(&no_address).await.unwrap_err();
    assert!(error.contains("set VAULT_ADDR"), "{error}");
    let bad = vault.vars(&[("VAULT_TOKEN", TOKEN), ("VAULT_ADDR", "ops:pa55word@vault")]);
    let error = read(&bad).await.unwrap_err();
    assert!(error.contains("VAULT_ADDR: the address is not"), "{error}");
    assert!(!error.contains("pa55word"), "{error}");
    assert!(vault.take_paths().is_empty());
}

#[tokio::test]
async fn certificates_are_always_checked() {
    let vault = start();
    let vars = vault.vars(&[("VAULT_TOKEN", TOKEN), ("VAULT_SKIP_VERIFY", "true")]);
    let asked = RefCell::new(BTreeSet::new());
    let get = vars.get();
    let mut kv = VaultKv::new("secret", "bank");
    let recording = |key: &str| {
        asked.borrow_mut().insert(key.to_owned());
        get(key)
    };
    kv.prepare(&recording).await.unwrap();
    assert!(asked.borrow().contains("VAULT_CACERT"));
    assert!(!asked.borrow().iter().any(|key| key.contains("SKIP_VERIFY")), "{asked:?}");

    vault.take_paths();
    for path in ["/nowhere/ca.pem", concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml")] {
        let vars = vault.vars(&[("VAULT_TOKEN", TOKEN), ("VAULT_CACERT", path)]);
        let error = read(&vars).await.unwrap_err();
        assert!(error.contains(&format!("VAULT_CACERT, {path}: ")), "{error}");
    }
    assert!(vault.take_paths().is_empty(), "a request went out without the certificate authority");
}

#[tokio::test]
async fn credentials_are_hidden_from_output_and_settings_are_not() {
    let vault = start();
    read(&vault.vars(&APPROLE)).await.unwrap();
    read(&vault.vars(&[("VAULT_ROLE", "deploys"), ("VAULT_JWT", JWT)])).await.unwrap();
    let secrets = [SECRET_ID, JWT, "hvs.a-token-from-login-1", "hvs.a-token-from-login-2"];
    for secret in secrets {
        assert_eq!(redact(secret), "[redacted]");
    }
    assert_eq!(redact("role deploys"), "role deploys");
    assert_eq!(redact(vault.server.url()), vault.server.url());
}
