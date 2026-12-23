//! A fake Google: Cloud KMS, the token endpoint, Security Token Service and the IAM Credentials
//! API behind one address, with the rules of the real ones.
#![allow(dead_code)]

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, MutexGuard};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use fake_http::{Reply, Seen, Server};
use serde_json::{Value, json};

pub const TOKEN: &str = "ya29.a-token-given-to-the-run";
pub const REFRESH: &str = "1//a-refresh-token-0123456789";
pub const CLIENT_SECRET: &str = "a-client-secret-0123456789";
pub const JWT: &str = "header.a-jwt-from-the-platform.signature";
pub const AUDIENCE: &str =
    "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/ci/providers/github";
pub const STATE: &str = "projects/acme/locations/europe-west1/keyRings/gesta/cryptoKeys/state";
pub const OTHER: &str = "projects/acme/locations/europe-west1/keyRings/gesta/cryptoKeys/other";

/// A KMS key.
#[derive(Clone)]
pub struct Key {
    pub purpose: &'static str,
    pub versions: u32,
    pub enabled: bool,
}

pub fn symmetric() -> Key {
    Key { purpose: "ENCRYPT_DECRYPT", versions: 1, enabled: true }
}

#[derive(Default)]
pub struct Account {
    pub keys: BTreeMap<String, Key>,
    /// Access tokens Google knows.
    pub tokens: BTreeSet<String>,
    /// `encrypt` or `decrypt`.
    pub denied: BTreeSet<String>,
    pub granted: usize,
    /// How many of the next tokens have already expired.
    pub expired: usize,
    /// Answer the next requests with these statuses.
    pub statuses: Vec<u16>,
}

pub struct Google {
    pub server: Server,
    account: Arc<Mutex<Account>>,
}

impl Google {
    /// A Google with two symmetric keys, which knows [`TOKEN`].
    pub fn start() -> Self {
        let account = Account {
            keys: [(STATE.into(), symmetric()), (OTHER.into(), symmetric())].into(),
            tokens: [TOKEN.into()].into(),
            ..Account::default()
        };
        let account = Arc::new(Mutex::new(account));
        let shared = account.clone();
        let server = Server::start(move |request| {
            let mut account = shared.lock().unwrap();
            if !account.statuses.is_empty() {
                let status = account.statuses.remove(0);
                return refuse(status, "UNAVAILABLE", "as the test asked");
            }
            account.answer(request)
        });
        Self { server, account }
    }

    pub fn account(&self) -> MutexGuard<'_, Account> {
        self.account.lock().unwrap()
    }

    /// The last part of each path requested so far, forgetting them.
    pub fn take_calls(&self) -> Vec<String> {
        let seen = self.server.seen();
        self.server.reset();
        let last = |r: &Seen| r.path.rsplit(['/', ':']).next().unwrap().to_owned();
        seen.iter().map(last).collect()
    }
}

pub fn refuse(code: u16, status: &str, message: &str) -> Reply {
    let error = json!({ "code": code, "message": message, "status": status });
    Reply::json(code, json!({ "error": error }))
}

fn oauth(error: &str, description: &str) -> Reply {
    Reply::json(400, json!({ "error": error, "error_description": description }))
}

fn sum(parts: &[&str]) -> String {
    let mut hasher = DefaultHasher::new();
    parts.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

impl Account {
    fn answer(&mut self, request: &Seen) -> Reply {
        let form = request.form();
        let get = |name: &str| form.get(name).map(String::as_str).unwrap_or_default();
        match request.path.as_str() {
            "/token" => {
                let known = get("grant_type") == "refresh_token"
                    && get("client_id") == "a-client-id"
                    && get("client_secret") == CLIENT_SECRET;
                match (known, get("refresh_token") == REFRESH) {
                    (true, true) => self.grant("access_token"),
                    (true, false) => oauth("invalid_grant", "Token has been expired or revoked."),
                    _ => oauth("invalid_client", "The OAuth client was not found."),
                }
            }
            "/v1/token" => {
                let right = get("grant_type") == "urn:ietf:params:oauth:grant-type:token-exchange"
                    && get("requested_token_type")
                        == "urn:ietf:params:oauth:token-type:access_token"
                    && get("subject_token_type") == "urn:ietf:params:oauth:token-type:jwt"
                    && get("scope") == "https://www.googleapis.com/auth/cloud-platform"
                    && request.header("authorization").is_none();
                if !right {
                    return oauth("invalid_request", "Invalid value for a parameter");
                }
                if get("audience") != AUDIENCE {
                    return oauth("invalid_target", "The target service is unavailable");
                }
                if get("subject_token") != JWT {
                    let text = format!("The subject token {} is expired", get("subject_token"));
                    return oauth("invalid_grant", &text);
                }
                self.grant("access_token")
            }
            _ => self.api(request),
        }
    }

    /// A new token, in the member called `field`.
    fn grant(&mut self, field: &str) -> Reply {
        self.granted += 1;
        let token = format!("ya29.a-token-granted-{}", self.granted);
        match self.expired {
            0 => {
                self.tokens.insert(token.clone());
            }
            _ => self.expired -= 1,
        }
        Reply::json(200, json!({ field: token, "expires_in": 3599, "token_type": "Bearer" }))
    }

    fn api(&mut self, request: &Seen) -> Reply {
        if !request.bearer().is_some_and(|token| self.tokens.contains(token)) {
            let text = "Request had invalid authentication credentials.";
            return refuse(401, "UNAUTHENTICATED", text);
        }
        let Some((name, action)) = request.path.rsplit_once(':') else {
            return refuse(404, "NOT_FOUND", "no such method");
        };
        let body = request.json();
        if action == "generateAccessToken" {
            if name != "/v1/projects/-/serviceAccounts/deploys@acme.iam.gserviceaccount.com" {
                let text = "Permission 'iam.serviceAccounts.getAccessToken' denied";
                return refuse(403, "PERMISSION_DENIED", text);
            }
            if body["scope"] != json!(["https://www.googleapis.com/auth/cloudkms"]) {
                return refuse(400, "INVALID_ARGUMENT", "scope");
            }
            return self.grant("accessToken");
        }
        let name = name.trim_start_matches("/v1/");
        if name.contains("/cryptoKeyVersions/") {
            return refuse(400, "INVALID_ARGUMENT", "The name is a version's");
        }
        if self.denied.contains(action) {
            let text = format!("Permission 'cloudkms.cryptoKeyVersions' denied on '{name}'");
            return refuse(403, "PERMISSION_DENIED", &text);
        }
        let Some(key) = self.keys.get(name) else {
            return refuse(404, "NOT_FOUND", &format!("CryptoKey {name} not found."));
        };
        if key.purpose != "ENCRYPT_DECRYPT" {
            let text = format!("CryptoKey purpose: {} is not usable for {action}", key.purpose);
            return refuse(400, "FAILED_PRECONDITION", &text);
        }
        if !key.enabled {
            let text = format!("{name}/cryptoKeyVersions/{} is not enabled", key.versions);
            return refuse(400, "FAILED_PRECONDITION", &text);
        }
        let data = body["additionalAuthenticatedData"].as_str().unwrap_or_default();
        match action {
            "encrypt" => encrypt(name, key, body["plaintext"].as_str().unwrap_or_default(), data),
            "decrypt" => decrypt(name, &body, data),
            _ => refuse(404, "NOT_FOUND", "no such method"),
        }
    }
}

fn encrypt(name: &str, key: &Key, plaintext: &str, data: &str) -> Reply {
    let made = json!({ "plaintext": plaintext, "sum": sum(&[name, plaintext, data]) });
    let version = format!("{name}/cryptoKeyVersions/{}", key.versions);
    let ciphertext = STANDARD.encode(made.to_string());
    Reply::json(200, json!({ "name": version, "ciphertext": ciphertext }))
}

fn decrypt(name: &str, body: &Value, data: &str) -> Reply {
    let ciphertext = STANDARD.decode(body["ciphertext"].as_str().unwrap_or_default());
    let made: Value = serde_json::from_slice(&ciphertext.unwrap_or_default()).unwrap_or_default();
    let plaintext = made["plaintext"].as_str().unwrap_or_default();
    if made["sum"] != sum(&[name, plaintext, data]) {
        let text = "Decryption failed: verify that 'name' refers to the correct CryptoKey.";
        return refuse(400, "INVALID_ARGUMENT", text);
    }
    Reply::json(200, json!({ "plaintext": plaintext, "usedPrimary": true }))
}
