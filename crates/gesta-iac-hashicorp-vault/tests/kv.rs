//! KV as a secret source, against a fake Vault.

mod support;

use gesta_iac::secrets::SecretSource;
use gesta_iac_hashicorp_vault::VaultKv;
use serde_json::json;
use support::{TOKEN, Vault};

async fn prepared(vault: &Vault, mut kv: VaultKv) -> Result<VaultKv, String> {
    let vars = vault.vars(&[("VAULT_TOKEN", TOKEN)]);
    kv.prepare(&vars.get()).await.map_err(|e| e.to_string())?;
    Ok(kv)
}

async fn error(vault: &Vault, kv: VaultKv) -> String {
    prepared(vault, kv).await.err().expect("the source should fail")
}

#[tokio::test]
async fn both_versions_hold_the_secret_s_keys() {
    let vault = Vault::start();
    let data = json!({
        "TEXT": "a value", "EMPTY": "", "PORT": 3306, "ON": true,
        "OBJECT": { "a": 1 }, "LIST": [1], "NOTHING": null,
    });
    vault.account().v2.insert("secret/bank/prod".into(), Some(data.clone()));
    vault.account().v1.insert("kv/bank/prod".into(), data);
    for (kv, path, name) in [
        (VaultKv::new("secret", "bank/prod"), "secret/data/bank/prod", "secret/bank/prod"),
        (VaultKv::new("/kv/", "/bank/prod/").v1(), "kv/bank/prod", "kv/bank/prod"),
    ] {
        let kv = prepared(&vault, kv).await.unwrap();
        assert_eq!(vault.take_paths(), [path]);
        assert_eq!(kv.describe(), format!("HashiCorp Vault {name}"));
        let get = |key: &str| kv.get(key).unwrap();
        assert_eq!(get("TEXT").as_deref(), Some("a value"));
        assert_eq!(get("EMPTY").as_deref(), Some(""));
        assert_eq!((get("PORT").as_deref(), get("ON").as_deref()), (Some("3306"), Some("true")));
        for absent in ["OBJECT", "LIST", "NOTHING", "OTHER"] {
            assert_eq!(get(absent), None, "{absent}");
        }
        assert!(vault.take_paths().is_empty(), "a lookup sent a request");
    }
}

#[tokio::test]
async fn a_missing_secret_names_the_version_tried() {
    let vault = Vault::start();
    vault.account().v1.insert("kv/bank".into(), json!({ "KEY": "v" }));
    vault.account().v2.insert("secret/bank".into(), Some(json!({ "KEY": "v" })));
    let text = error(&vault, VaultKv::new("kv", "bank")).await;
    assert!(text.contains("HashiCorp Vault kv/bank"), "{text}");
    assert!(text.contains("KV version 2") && text.contains("use .v1()"), "{text}");
    let text = error(&vault, VaultKv::new("secret", "bank").v1()).await;
    assert!(text.contains("KV version 1") && text.contains("leave .v1() out"), "{text}");
}

#[tokio::test]
async fn a_deleted_secret_is_an_error_that_says_so() {
    let vault = Vault::start();
    vault.account().v2.insert("secret/bank".into(), None);
    let text = error(&vault, VaultKv::new("secret", "bank")).await;
    assert!(text.contains("its latest version is deleted"), "{text}");
}

#[tokio::test]
async fn an_answer_that_is_not_the_expected_json_shows_no_values() {
    let vault = Vault::start();
    vault.account().v1.insert("kv/bank".into(), json!(["a-value-nobody-should-see"]));
    let text = error(&vault, VaultKv::new("kv", "bank").v1()).await;
    assert!(text.contains("the answer to GET /v1/kv/bank is not the expected JSON"), "{text}");
    assert!(!text.contains("nobody"), "{text}");
}
