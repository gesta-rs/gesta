//! Against Vault itself, in development mode. Opt-in: it makes engines, keys, a policy and logins,
//! so it takes variables of its own and never the ones a run reads.
//!
//! ```bash
//! docker run -d --name gesta-vault -p 127.0.0.1:8820:8200 \
//!   -e VAULT_DEV_ROOT_TOKEN_ID=dev-only-token hashicorp/vault
//! VAULT_DEV_ADDR=http://127.0.0.1:8820 VAULT_DEV_TOKEN=dev-only-token \
//!   cargo test -p gesta-iac-hashicorp-vault --test dev_server -- --ignored
//! docker rm -f gesta-vault
//! ```
//!
//! OpenBao's image (`openbao/openbao`, `BAO_DEV_ROOT_TOKEN_ID`) works in its place.

use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE_NO_PAD};
use gesta_iac::StageId;
use gesta_iac::http::{Answer, Http, Request};
use gesta_iac::kms::Kms;
use gesta_iac::seal::{KeyWrapper, Keyring, OpenKeyring};
use gesta_iac::secrets::SecretSource;
use gesta_iac_hashicorp_vault::{VaultKv, VaultTransit};
use serde_json::{Value, json};

const MOUNT: &str = "gesta-test-transit";
const V1: &str = "gesta-test-v1";
const V2: &str = "gesta-test-v2";
const APPROLE: &str = "gesta-test-approle";
const JWT: &str = "gesta-test-jwt";
const POLICY: &str = "gesta-test";

/// The dev server, as its root.
struct Root {
    address: String,
    token: String,
    http: Http,
}

impl Root {
    fn new() -> Self {
        let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("set {name}"));
        let http = Http::new().unwrap();
        Self { address: var("VAULT_DEV_ADDR"), token: var("VAULT_DEV_TOKEN"), http }
    }

    async fn send(&self, method: &str, path: &str, body: Value) -> Answer {
        let url = format!("{}/v1/{path}", self.address);
        let request = match method {
            "GET" => Request::get(url),
            _ => Request::post(url, body.to_string()),
        };
        self.http.send(&request.header("X-Vault-Token", &self.token), |_| false).await.unwrap()
    }

    async fn post(&self, path: &str, body: Value) -> Value {
        let answer = self.send("POST", path, body).await;
        let text = String::from_utf8_lossy(answer.body()).into_owned();
        assert!(answer.is_success(), "{path}: {}", answer.error(&text));
        serde_json::from_str(&text).unwrap_or_default()
    }

    async fn get(&self, path: &str) -> Value {
        self.send("GET", path, Value::Null).await.json().unwrap()
    }

    /// Make everything the test reads.
    async fn set_up(&self) {
        let mounts = self.get("sys/mounts").await;
        assert!(
            mounts["data"][format!("{MOUNT}/")].is_null(),
            "this server was used before: start a new one"
        );
        self.post(&format!("sys/mounts/{MOUNT}"), json!({ "type": "transit" })).await;
        self.post(&format!("sys/mounts/{V1}"), json!({ "type": "kv" })).await;
        let v2 = json!({ "type": "kv", "options": { "version": "2" } });
        self.post(&format!("sys/mounts/{V2}"), v2).await;
        for (name, props) in [
            ("state", json!({})),
            ("other", json!({})),
            ("rsa", json!({ "type": "rsa-2048" })),
            ("derived", json!({ "derived": true })),
        ] {
            self.post(&format!("{MOUNT}/keys/{name}"), props).await;
        }
        let data = json!({ "TEXT": "a value", "PORT": 3306, "ON": true, "OBJECT": { "a": 1 } });
        self.post(&format!("{V1}/bank/prod"), data.clone()).await;
        for name in ["bank/prod", "bank/deleted"] {
            self.post(&format!("{V2}/data/{name}"), json!({ "data": data })).await;
        }
        self.post(&format!("{V2}/delete/bank/deleted"), json!({ "versions": [1] })).await;

        // The policy the guide gives: `update`, and no `create`.
        let policy = format!(
            r#"path "{MOUNT}/encrypt/*" {{ capabilities = ["update"] }}
               path "{MOUNT}/decrypt/*" {{ capabilities = ["update"] }}
               path "{V1}/bank/*" {{ capabilities = ["read"] }}
               path "{V2}/data/bank/*" {{ capabilities = ["read"] }}"#
        );
        self.post(&format!("sys/policies/acl/{POLICY}"), json!({ "policy": policy })).await;
        self.post(&format!("sys/auth/{APPROLE}"), json!({ "type": "approle" })).await;
        let role = json!({ "token_policies": [POLICY] });
        self.post(&format!("auth/{APPROLE}/role/deploys"), role).await;
    }

    async fn approle(&self) -> [(&'static str, String); 2] {
        let id = self.get(&format!("auth/{APPROLE}/role/deploys/role-id")).await;
        let secret = self.post(&format!("auth/{APPROLE}/role/deploys/secret-id"), json!({})).await;
        let text = |value: &Value| value.as_str().unwrap().to_owned();
        [
            ("VAULT_ROLE_ID", text(&id["data"]["role_id"])),
            ("VAULT_SECRET_ID", text(&secret["data"]["secret_id"])),
        ]
    }

    /// Mount JWT auth for an issuer whose key is Vault's own RSA key, and sign a token with it.
    async fn jwt(&self) -> String {
        let key = self.get(&format!("{MOUNT}/keys/rsa")).await;
        let public = key["data"]["keys"]["1"]["public_key"].clone();
        self.post(&format!("sys/auth/{JWT}"), json!({ "type": "jwt" })).await;
        let config = json!({ "jwt_validation_pubkeys": [public], "bound_issuer": "gesta-test" });
        self.post(&format!("auth/{JWT}/config"), config).await;
        let role = json!({
            "role_type": "jwt", "user_claim": "sub", "bound_audiences": ["vault"],
            "bound_subject": "repo:acme/bank", "token_policies": [POLICY],
        });
        self.post(&format!("auth/{JWT}/role/deploys"), role).await;

        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let encode = |value: Value| URL_SAFE_NO_PAD.encode(value.to_string());
        let claims = json!({
            "iss": "gesta-test", "aud": "vault", "sub": "repo:acme/bank",
            "iat": now, "nbf": now - 5, "exp": now + 300,
        });
        let signed = format!("{}.{}", encode(json!({ "alg": "RS256" })), encode(claims));
        let ask = json!({
            "input": STANDARD.encode(&signed), "signature_algorithm": "pkcs1v15",
            "marshaling_algorithm": "jws",
        });
        let answer = self.post(&format!("{MOUNT}/sign/rsa/sha2-256"), ask).await;
        let signature = answer["data"]["signature"].as_str().unwrap().rsplit(':').next().unwrap();
        format!("{signed}.{signature}")
    }

    /// A lookup that has `vars` and the server's address.
    fn vars(&self, vars: &[(&'static str, String)]) -> impl Fn(&str) -> Option<String> + use<> {
        let vars = [&[("VAULT_ADDR", self.address.clone())], vars].concat();
        move |key| vars.iter().find(|(k, _)| *k == key).map(|(_, v)| v.clone())
    }
}

fn stage(name: &str) -> StageId {
    StageId::new("bank", name).unwrap()
}

fn key(name: &str, vars: &dyn Fn(&str) -> Option<String>) -> Kms<VaultTransit> {
    let mut kms = Kms::new(VaultTransit::new(name).mount(MOUNT).auth_mount(APPROLE));
    kms.prepare(vars);
    kms
}

async fn create(kms: &dyn KeyWrapper) -> Result<Keyring, String> {
    let mut ring = OpenKeyring::create(&stage("prod"), &[kms]).await.map_err(|e| e.to_string())?;
    ring.finish().map_err(|e| e.to_string())?;
    Ok(ring.keyring().clone())
}

async fn open(ring: &Keyring, at: &str, kms: &dyn KeyWrapper) -> Result<(), String> {
    let opened = OpenKeyring::open(&stage(at), ring.clone(), &[kms]).await;
    opened.map(|_| ()).map_err(|e| e.to_string())
}

async fn read(kv: VaultKv, vars: &dyn Fn(&str) -> Option<String>) -> Result<VaultKv, String> {
    let mut kv = kv;
    kv.prepare(vars).await.map_err(|e| e.to_string())?;
    Ok(kv)
}

#[tokio::test]
#[ignore = "needs a Vault dev server"]
async fn vault_itself_agrees_with_the_fake() {
    let root = Root::new();
    root.set_up().await;
    let approle = root.approle().await;
    let vars = root.vars(&approle);

    // Transit: a round trip, then every way it must refuse.
    let state = key("state", &vars);
    let ring = create(&state).await.unwrap();
    open(&ring, "prod", &key("state", &vars)).await.unwrap();
    let refusals = [
        ("another key", open(&ring, "prod", &key("other", &vars)).await),
        ("another stage", open(&ring, "dev", &key("state", &vars)).await),
        ("a missing key", open(&ring, "prod", &key("missing", &vars)).await),
        ("sealing with an RSA key", create(&key("rsa", &vars)).await.map(|_| ())),
        ("sealing with a derived key", create(&key("derived", &vars)).await.map(|_| ())),
        ("sealing with a missing key", create(&key("missing", &vars)).await.map(|_| ())),
    ];
    for (what, result) in refusals {
        eprintln!("{what}: {}", result.expect_err(what));
    }
    let made = root.send("GET", &format!("{MOUNT}/keys/missing"), Value::Null).await;
    assert_eq!(made.status(), 404, "`update` alone made a missing key");
    let mut changed = ring.clone();
    let wrapping = &mut changed.data_keys[0].wrappings[0];
    let text = String::from_utf8(STANDARD_NO_PAD.decode(&wrapping.ciphertext).unwrap()).unwrap();
    let (head, last) = text.split_at(text.len() - 6);
    let other = if last.starts_with('A') { "B" } else { "A" };
    wrapping.ciphertext = STANDARD_NO_PAD.encode(format!("{head}{other}{}", &last[1..]));
    let refused = open(&changed, "prod", &key("state", &vars)).await;
    eprintln!("a changed ciphertext: {}", refused.expect_err("a changed ciphertext opened"));

    // A rotated key opens what its first version wrapped.
    root.post(&format!("{MOUNT}/keys/state/rotate"), json!({})).await;
    open(&ring, "prod", &key("state", &vars)).await.unwrap();
    let again = create(&key("state", &vars)).await.unwrap();
    let kms = again.data_keys[0].wrappings[0].kms.clone().unwrap();
    assert_eq!(kms.version.as_deref(), Some("2"));

    // The token `state` signed in for is revoked, and it signs in again. It has not asked Vault
    // about `again` yet, so this is a request and not what it remembers.
    root.post(&format!("sys/leases/revoke-prefix/auth/{APPROLE}"), json!({})).await;
    open(&again, "prod", &state).await.unwrap();
    // A token that was given cannot be replaced.
    let bad = root.vars(&[("VAULT_TOKEN", "hvs.not-a-token".into())]);
    let error = open(&ring, "prod", &key("state", &bad)).await.unwrap_err();
    assert!(error.contains("VAULT_TOKEN was refused"), "{error}");
    eprintln!("a token Vault does not know: {error}");
    let wrong = [approle[0].clone(), ("VAULT_SECRET_ID", "not-a-secret-id".into())];
    let error = open(&ring, "prod", &key("state", &root.vars(&wrong))).await.unwrap_err();
    eprintln!("a wrong secret id: {error}");

    // KV, signing in with a token, with AppRole and with a JWT.
    let token = root.vars(&[("VAULT_TOKEN", root.token.clone())]);
    let jwt = [("VAULT_ROLE", "deploys".into()), ("VAULT_JWT", root.jwt().await)];
    for (mount, vars) in [(APPROLE, &token), (APPROLE, &vars), (JWT, &root.vars(&jwt))] {
        for kv in [VaultKv::new(V2, "bank/prod"), VaultKv::new(V1, "bank/prod").v1()] {
            let kv = read(kv.auth_mount(mount), vars).await.unwrap();
            let get = |key: &str| kv.get(key).unwrap();
            assert_eq!(get("TEXT").as_deref(), Some("a value"));
            assert_eq!(
                (get("PORT").as_deref(), get("ON").as_deref()),
                (Some("3306"), Some("true"))
            );
            assert_eq!(get("OBJECT"), None);
        }
    }
    for (kv, expected) in [
        (VaultKv::new(V2, "bank/deleted"), "its latest version is deleted"),
        (VaultKv::new(V2, "bank/missing"), "KV version 2"),
        (VaultKv::new(V1, "bank/missing").v1(), "KV version 1"),
    ] {
        let error = read(kv.auth_mount(APPROLE), &vars).await.err().unwrap();
        assert!(error.contains(expected), "{error}");
    }
    // The wrong version of the engine. A token without a policy for the path hears only 403.
    for kv in [VaultKv::new(V1, "bank/prod"), VaultKv::new(V2, "bank/prod").v1()] {
        let error = read(kv, &token).await.err().unwrap();
        eprintln!("the engine's other version: {error}");
    }
    let expired = [("VAULT_ROLE", "deploys".into()), ("VAULT_JWT", "a.b.c".into())];
    let kv = VaultKv::new(V2, "bank/prod").auth_mount(JWT);
    let error = read(kv, &root.vars(&expired)).await.err().unwrap();
    eprintln!("a bad JWT: {error}");
}
