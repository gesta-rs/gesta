//! A fake HashiCorp Vault: Transit, KV and two ways to log in, with the rules of the real one.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex, MutexGuard};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use fake_http::{Reply, Seen, Server};
use serde_json::{Value, json};

pub const TOKEN: &str = "hvs.a-token-given-to-the-run";
pub const SECRET_ID: &str = "a-secret-id-0123456789";
pub const JWT: &str = "header.a-jwt-from-the-platform.signature";

/// A Transit key.
#[derive(Clone, Debug)]
pub struct TransitKey {
    /// Whether its cipher takes `associated_data`.
    pub aead: bool,
    pub derived: bool,
    pub versions: u32,
    /// Material, so that two keys of one name in two mounts differ.
    pub material: String,
}

#[derive(Default)]
pub struct Account {
    /// Keys by `{namespace}|{mount}/{name}`.
    pub keys: BTreeMap<String, TransitKey>,
    /// KV version 2 secrets by `{mount}/{path}`; `None` is a deleted latest version.
    pub v2: BTreeMap<String, Option<Value>>,
    pub v1: BTreeMap<String, Value>,
    /// Tokens Vault knows.
    pub tokens: BTreeSet<String>,
    /// Paths a known token may not use.
    pub denied: BTreeSet<String>,
    /// Where each login is mounted.
    pub approle: String,
    pub jwt: String,
    pub logins: usize,
    /// How many of the next tokens from a login are already revoked.
    pub revoked: usize,
    /// Word a refusal as OpenBao does: an unknown token hears what one without permission does.
    pub openbao: bool,
    /// How many logins a secret id is good for, if not for any number.
    pub secret_id_uses: Option<usize>,
    /// Answer the next requests with these statuses.
    pub statuses: Vec<u16>,
}

pub struct Vault {
    pub server: Server,
    account: Arc<Mutex<Account>>,
}

impl Vault {
    /// A Vault with the AES key `transit/gesta-state`, which knows [`TOKEN`].
    pub fn start() -> Self {
        let mut account =
            Account { approle: "approle".into(), jwt: "jwt".into(), ..Account::default() };
        account.tokens.insert(TOKEN.into());
        account.keys.insert("|transit/gesta-state".into(), aes("a"));
        let account = Arc::new(Mutex::new(account));
        let shared = account.clone();
        let server = Server::start(move |request| {
            let mut account = shared.lock().unwrap();
            if !account.statuses.is_empty() {
                let status = account.statuses.remove(0);
                return refuse(status, "Vault is sealed");
            }
            account.answer(request)
        });
        Self { server, account }
    }

    pub fn account(&self) -> MutexGuard<'_, Account> {
        self.account.lock().unwrap()
    }

    /// The paths requested so far, without `/v1/`, forgetting them.
    pub fn take_paths(&self) -> Vec<String> {
        let seen = self.server.seen();
        self.server.reset();
        seen.iter().map(|r| r.path.trim_start_matches("/v1/").to_owned()).collect()
    }

    /// The variables of a run that has `vars` and this Vault's address.
    pub fn vars(&self, vars: &[(&str, &str)]) -> Vars {
        let address = ("VAULT_ADDR".to_owned(), self.server.url().to_owned());
        let vars = vars.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned()));
        Vars([address].into_iter().chain(vars).collect())
    }
}

/// A run's secret sources.
#[derive(Clone)]
pub struct Vars(pub BTreeMap<String, String>);

impl Vars {
    pub fn get(&self) -> impl Fn(&str) -> Option<String> + use<> {
        let vars = self.0.clone();
        move |key| vars.get(key).cloned()
    }

    pub fn without(mut self, key: &str) -> Self {
        self.0.remove(key);
        self
    }
}

pub fn aes(material: &str) -> TransitKey {
    TransitKey { aead: true, derived: false, versions: 1, material: material.into() }
}

pub fn refuse(status: u16, message: &str) -> Reply {
    Reply::json(status, json!({ "errors": [message] }))
}

fn sum(parts: &[&str]) -> String {
    let mut hasher = DefaultHasher::new();
    parts.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

impl Account {
    fn answer(&mut self, request: &Seen) -> Reply {
        let Some(path) = request.path.strip_prefix("/v1/") else {
            return refuse(404, "no handler for route");
        };
        if path.contains("//") {
            return refuse(400, "path is not canonical");
        }
        if let Some(mount) = path.strip_prefix("auth/").and_then(|p| p.strip_suffix("/login")) {
            return self.log_in(mount, &request.json());
        }
        let known = request.header("x-vault-token").is_some_and(|t| self.tokens.contains(t));
        if !known {
            // As Vault words it, in one string.
            let vault = "2 errors occurred:\n\t* permission denied\n\t* invalid token\n\n";
            return refuse(403, if self.openbao { "permission denied" } else { vault });
        }
        if self.denied.contains(path) {
            return refuse(403, "1 error occurred:\n\t* permission denied\n\n");
        }
        let namespace = request.header("x-vault-namespace").unwrap_or_default();
        match (request.method.as_str(), path.rsplitn(3, '/').collect::<Vec<_>>()[..].as_ref()) {
            ("POST", [name, "encrypt", mount]) => {
                self.encrypt(&format!("{namespace}|{mount}/{name}"), &request.json())
            }
            ("POST", [name, "decrypt", mount]) => {
                self.decrypt(&format!("{namespace}|{mount}/{name}"), &request.json())
            }
            ("GET", _) => self.read(path),
            _ => refuse(405, "unsupported operation"),
        }
    }

    fn log_in(&mut self, mount: &str, body: &Value) -> Reply {
        let good = if mount == self.approle {
            let used_up = self.secret_id_uses.is_some_and(|uses| self.logins >= uses);
            if used_up || body["role_id"] != "a-role-id" || body["secret_id"] != SECRET_ID {
                return refuse(400, "invalid role or secret ID");
            }
            true
        } else {
            mount == self.jwt
        };
        if !good {
            return refuse(403, "permission denied");
        }
        if mount == self.jwt {
            if body["role"] != "deploys" {
                let role = body["role"].as_str().unwrap_or_default();
                return refuse(400, &format!("role \"{role}\" could not be found"));
            }
            if body["jwt"] != JWT {
                let jwt = body["jwt"].as_str().unwrap_or_default();
                return refuse(400, &format!("error validating token: {jwt} has expired"));
            }
        }
        self.logins += 1;
        let token = format!("hvs.a-token-from-login-{}", self.logins);
        match self.revoked {
            0 => {
                self.tokens.insert(token.clone());
            }
            _ => self.revoked -= 1,
        }
        Reply::json(200, json!({ "auth": { "client_token": token, "lease_duration": 1200 } }))
    }

    fn encrypt(&self, name: &str, body: &Value) -> Reply {
        // A token with `update` and without `create` may not make the missing key.
        let Some(key) = self.keys.get(name) else {
            return refuse(403, "1 error occurred:\n\t* permission denied\n\n");
        };
        if let Err(reply) = usable(key, body) {
            return reply;
        }
        let text = |field: &str| body[field].as_str().unwrap_or_default().to_owned();
        let (plaintext, data) = (text("plaintext"), text("associated_data"));
        if STANDARD.decode(&plaintext).is_err() || STANDARD.decode(&data).is_err() {
            return refuse(400, "failed to base64-decode plaintext");
        }
        let version = key.versions;
        let made = json!({
            "plaintext": plaintext,
            "sum": sum(&[&key.material, &version.to_string(), &plaintext, &data]),
        });
        let ciphertext = format!("vault:v{version}:{}", STANDARD.encode(made.to_string()));
        Reply::json(200, json!({ "data": { "ciphertext": ciphertext, "key_version": version } }))
    }

    fn decrypt(&self, name: &str, body: &Value) -> Reply {
        let Some(key) = self.keys.get(name) else {
            return refuse(400, "encryption key not found");
        };
        if let Err(reply) = usable(key, body) {
            return reply;
        }
        let ciphertext = body["ciphertext"].as_str().unwrap_or_default();
        let parts: Vec<&str> = ciphertext.splitn(3, ':').collect();
        let ["vault", version, made] = parts[..] else {
            return refuse(400, "invalid ciphertext: no prefix");
        };
        let Some(version) = version.strip_prefix('v').and_then(|v| v.parse::<u32>().ok()) else {
            return refuse(400, "invalid ciphertext: version number could not be decoded");
        };
        if version == 0 || version > key.versions {
            return refuse(400, "invalid ciphertext: version is too new");
        }
        let made = STANDARD.decode(made).unwrap_or_default();
        let made: Value = serde_json::from_slice(&made).unwrap_or_default();
        let plaintext = made["plaintext"].as_str().unwrap_or_default();
        let data = body["associated_data"].as_str().unwrap_or_default();
        if made["sum"] != sum(&[&key.material, &version.to_string(), plaintext, data]) {
            return refuse(400, "cipher: message authentication failed");
        }
        Reply::json(200, json!({ "data": { "plaintext": plaintext } }))
    }

    fn read(&self, path: &str) -> Reply {
        if let Some(data) = self.v1.get(path) {
            return Reply::json(200, json!({ "data": data }));
        }
        let mut versioned = self.v2.iter();
        let found = versioned.find(|(name, _)| {
            let (mount, rest) = name.split_once('/').unwrap();
            path == format!("{mount}/data/{rest}")
        });
        let metadata = json!({ "version": 3, "destroyed": false });
        match found {
            Some((_, Some(data))) => {
                Reply::json(200, json!({ "data": { "data": data, "metadata": metadata } }))
            }
            Some((_, None)) => {
                Reply::json(404, json!({ "data": { "data": null, "metadata": metadata } }))
            }
            None => Reply::json(404, json!({ "errors": [] })),
        }
    }
}

fn usable(key: &TransitKey, body: &Value) -> Result<(), Reply> {
    if !key.aead && body["associated_data"].is_string() {
        let text = "'[0].associated_data' provided for non-AEAD cipher suite rsa-2048";
        return Err(refuse(400, text));
    }
    if key.derived && !body["context"].is_string() {
        return Err(refuse(400, "missing 'context' for key derivation"));
    }
    Ok(())
}
