//! A fake AWS: KMS, Secrets Manager and STS behind one address, with the rules of the real ones.
//! It checks every signature with code of its own.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use fake_http::{Reply, Seen, Server};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub const KEY_ID: &str = "AKIDGIVENTOTHERUN";
pub const SECRET: &str = "a-secret-access-key/0123456789";
pub const JWT: &str = "header.a-jwt-from-the-platform.signature";
pub const ROLE: &str = "arn:aws:iam::111122223333:role/deploys";
pub const STATE: &str = "arn:aws:kms:eu-west-1:111122223333:key/state";
pub const OTHER: &str = "arn:aws:kms:eu-west-1:111122223333:key/other";

/// Static keys, and a region.
pub const KEYS: [(&str, &str); 3] =
    [("AWS_ACCESS_KEY_ID", KEY_ID), ("AWS_SECRET_ACCESS_KEY", SECRET), ("AWS_REGION", "eu-west-1")];
/// A role to assume with the platform's token, and a region.
pub const FEDERATED: [(&str, &str); 3] =
    [("AWS_ROLE_ARN", ROLE), ("AWS_WEB_IDENTITY_TOKEN", JWT), ("AWS_REGION", "eu-west-1")];

pub struct AccessKey {
    pub secret: String,
    pub token: Option<String>,
    pub expired: bool,
}

pub enum Stored {
    Text(String),
    Binary,
    Deleted,
}

#[derive(Default)]
pub struct Account {
    pub access_keys: BTreeMap<String, AccessKey>,
    /// KMS keys by ARN: whether each is symmetric.
    pub keys: BTreeMap<String, bool>,
    pub aliases: BTreeMap<String, String>,
    pub disabled: Vec<String>,
    /// `kms:Decrypt`, say.
    pub denied: Vec<String>,
    pub secrets: BTreeMap<String, Stored>,
    pub sessions: usize,
    /// How many of the next sessions have already expired.
    pub expired_sessions: usize,
    /// Answer the next requests with these statuses and types.
    pub failures: Vec<(u16, &'static str)>,
}

pub struct Aws {
    pub server: Server,
    account: Arc<Mutex<Account>>,
}

impl Aws {
    /// An AWS with two symmetric keys, `alias/gesta-state` for the first, and [`KEYS`].
    pub fn start() -> Self {
        let mut account = Account::default();
        let key = AccessKey { secret: SECRET.into(), token: None, expired: false };
        account.access_keys.insert(KEY_ID.into(), key);
        account.keys = [(STATE.into(), true), (OTHER.into(), true)].into();
        account.aliases.insert("alias/gesta-state".into(), STATE.into());
        let account = Arc::new(Mutex::new(account));
        let shared = account.clone();
        let server = Server::start(move |request| shared.lock().unwrap().answer(request));
        Self { server, account }
    }

    pub fn account(&self) -> MutexGuard<'_, Account> {
        self.account.lock().unwrap()
    }

    /// What was asked so far (`kms:Encrypt`, `sts`), forgetting it.
    pub fn take_calls(&self) -> Vec<String> {
        let seen = self.server.seen();
        self.server.reset();
        seen.iter().map(action).collect()
    }

    /// A lookup that has `vars` and this server's address.
    pub fn vars(&self, vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let mut found = owned(vars);
        found.entry("AWS_ENDPOINT_URL".into()).or_insert(self.server.url().into());
        move |key| found.get(key).cloned()
    }
}

pub fn owned(vars: &[(&str, &str)]) -> BTreeMap<String, String> {
    vars.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect()
}

fn action(request: &Seen) -> String {
    match request.header("x-amz-target").and_then(|t| t.split_once('.')) {
        Some(("TrentService", action)) => format!("kms:{action}"),
        Some((service, action)) => format!("{service}:{action}"),
        None => "sts".into(),
    }
}

fn refuse(status: u16, kind: &str, message: &str) -> Reply {
    Reply::json(status, json!({ "__type": kind, "message": message }))
}

fn hex(bytes: impl AsRef<[u8]>) -> String {
    bytes.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

impl Account {
    fn answer(&mut self, request: &Seen) -> Reply {
        if !self.failures.is_empty() {
            let (status, kind) = self.failures.remove(0);
            return refuse(status, kind, "as the test asked");
        }
        if !request.is("POST", "/") {
            return refuse(404, "UnknownOperationException", "");
        }
        let action = action(request);
        if action == "sts" {
            return self.assume(request);
        }
        let service = action.split(':').next().unwrap();
        if let Err(reply) = self.check_signature(service, request) {
            return reply;
        }
        if request.header("content-type") != Some("application/x-amz-json-1.1") {
            return refuse(400, "UnknownOperationException", "");
        }
        if self.denied.contains(&action) {
            let status = if service == "kms" { 403 } else { 400 };
            let text = format!("User is not authorized to perform: {action}");
            // Secrets Manager says `Message`, and either may name the type in a header alone.
            return Reply::json(status, json!({ "Message": text }))
                .header("X-Amzn-Errortype", "AccessDeniedException:http://internal.amazon.com/");
        }
        let body = request.json();
        match action.as_str() {
            "kms:Encrypt" => self.encrypt(&body),
            "kms:Decrypt" => self.decrypt(&body),
            "secretsmanager:GetSecretValue" => self.secret(&body),
            _ => refuse(400, "UnknownOperationException", ""),
        }
    }

    fn check_signature(&self, service: &str, request: &Seen) -> Result<(), Reply> {
        let invalid = |why: &str| refuse(403, "InvalidSignatureException", why);
        let header = request.header("authorization").ok_or_else(|| invalid("no signature"))?;
        let rest = header.strip_prefix("AWS4-HMAC-SHA256 Credential=").ok_or(invalid("scheme"))?;
        let (credential, rest) = rest.split_once(", SignedHeaders=").unwrap();
        let (names, signature) = rest.split_once(", Signature=").unwrap();
        let (id, scope) = credential.split_once('/').unwrap();
        let time = request.header("x-amz-date").ok_or_else(|| invalid("no date"))?;
        let expected = format!("{}/eu-west-1/{service}/aws4_request", &time[..8]);
        if scope != expected {
            return Err(invalid(&format!("the scope is {scope}, not {expected}")));
        }
        let Some(key) = self.access_keys.get(id) else {
            let text = "The security token included in the request is invalid.";
            return Err(refuse(403, "UnrecognizedClientException", text));
        };
        // A temporary key without its token is not known either.
        if key.token.as_deref() != request.header("x-amz-security-token") {
            let text = "The security token included in the request is invalid.";
            return Err(refuse(403, "UnrecognizedClientException", text));
        }
        let mut must = vec!["content-type", "host", "x-amz-date", "x-amz-target"];
        must.extend(key.token.iter().map(|_| "x-amz-security-token"));
        if let Some(name) = must.iter().find(|name| !names.split(';').any(|n| n == **name)) {
            return Err(invalid(&format!("{name} is not signed")));
        }
        let mut canonical = String::from("POST\n/\n\n");
        for name in names.split(';') {
            canonical += &format!("{name}:{}\n", request.header(name).unwrap_or_default());
        }
        canonical += &format!("\n{names}\n{}", hex(Sha256::digest(&request.body)));
        let text =
            format!("AWS4-HMAC-SHA256\n{time}\n{scope}\n{}", hex(Sha256::digest(&canonical)));
        let mac = |key: &[u8], text: &str| {
            let mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
            mac.chain_update(text).finalize().into_bytes().to_vec()
        };
        let first = format!("AWS4{}", key.secret).into_bytes();
        let signing = scope.split('/').fold(first, |key, part| mac(&key, part));
        if hex(mac(&signing, &text)) != signature {
            return Err(invalid("The request signature we calculated does not match"));
        }
        if key.expired {
            let text = "The security token included in the request is expired";
            return Err(refuse(403, "ExpiredTokenException", text));
        }
        Ok(())
    }

    fn assume(&mut self, request: &Seen) -> Reply {
        let xml = |status, text: String| Reply::text(status, "text/xml", text);
        let error = |status, code: &str, message: &str| {
            let text = format!(
                "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><Error>\
                 <Type>Sender</Type><Code>{code}</Code><Message>{message}</Message></Error>\
                 <RequestId>r</RequestId></ErrorResponse>"
            );
            xml(status, text)
        };
        let form = request.form();
        let get = |name: &str| form.get(name).map(String::as_str).unwrap_or_default();
        let session = get("RoleSessionName");
        let plain = request.header("content-type") == Some("application/x-www-form-urlencoded")
            && request.header("authorization").is_none()
            && get("Action") == "AssumeRoleWithWebIdentity"
            && get("Version") == "2011-06-15"
            && (2..=64).contains(&session.len());
        if !plain {
            return error(400, "ValidationError", "the request is not one STS takes");
        }
        if get("RoleArn") != ROLE {
            let text = "Not authorized to perform sts:AssumeRoleWithWebIdentity";
            return error(403, "AccessDenied", text);
        }
        if get("WebIdentityToken") != JWT {
            let text = format!("Token {} is expired", get("WebIdentityToken"));
            return error(400, "ExpiredTokenException", &text);
        }
        self.sessions += 1;
        let n = self.sessions;
        let (id, secret) = (format!("ASIASESSION{n}"), format!("a-session-secret-{n}/+="));
        let token = format!("a-session-token-{n}/+==");
        let expired = self.expired_sessions > 0;
        self.expired_sessions = self.expired_sessions.saturating_sub(1);
        let key = AccessKey { secret: secret.clone(), token: Some(token.clone()), expired };
        self.access_keys.insert(id.clone(), key);
        xml(
            200,
            format!(
                "<AssumeRoleWithWebIdentityResponse xmlns=\"https://sts.amazonaws.com/doc/\">\n\
                 <AssumeRoleWithWebIdentityResult>\n<Audience>sts.amazonaws.com</Audience>\n\
                 <AssumedRoleUser><AssumedRoleId>AROA:{session}</AssumedRoleId></AssumedRoleUser>\n\
                 <Credentials>\n<SessionToken>{token}</SessionToken>\n\
                 <SecretAccessKey>{secret}</SecretAccessKey>\n\
                 <Expiration>2026-12-23T18:00:00Z</Expiration>\n<AccessKeyId>{id}</AccessKeyId>\n\
                 </Credentials>\n</AssumeRoleWithWebIdentityResult>\n\
                 </AssumeRoleWithWebIdentityResponse>"
            ),
        )
    }

    /// The key `body` names, by id, ARN or alias.
    fn key(&self, body: &Value) -> Result<String, Reply> {
        let name = body["KeyId"].as_str().unwrap_or_default();
        let id = format!("arn:aws:kms:eu-west-1:111122223333:key/{name}");
        let arn = self.aliases.get(name).cloned();
        let arn = arn.or_else(|| self.keys.contains_key(name).then(|| name.to_owned()));
        let arn = arn.or_else(|| self.keys.contains_key(&id).then_some(id));
        let missing = || refuse(400, "NotFoundException", &format!("Key '{name}' does not exist"));
        let arn = arn.ok_or_else(missing)?;
        if self.disabled.contains(&arn) {
            return Err(refuse(400, "DisabledException", &format!("{arn} is disabled.")));
        }
        if !self.keys[&arn] {
            let text = "The algorithm SYMMETRIC_DEFAULT is not supported by this key";
            return Err(refuse(400, "InvalidKeyUsageException", text));
        }
        Ok(arn)
    }

    fn encrypt(&self, body: &Value) -> Reply {
        let arn = match self.key(body) {
            Ok(arn) => arn,
            Err(reply) => return reply,
        };
        let plaintext = body["Plaintext"].as_str().unwrap_or_default();
        let sum = hex(Sha256::digest(format!("{arn}{plaintext}{}", body["EncryptionContext"])));
        let blob = json!({ "key": arn, "plaintext": plaintext, "sum": sum }).to_string();
        let blob = STANDARD.encode(blob);
        let algorithm = "SYMMETRIC_DEFAULT";
        let answer =
            json!({ "CiphertextBlob": blob, "KeyId": arn, "EncryptionAlgorithm": algorithm });
        Reply::json(200, answer)
    }

    fn decrypt(&self, body: &Value) -> Reply {
        let arn = match self.key(body) {
            Ok(arn) => arn,
            Err(reply) => return reply,
        };
        let blob = STANDARD.decode(body["CiphertextBlob"].as_str().unwrap_or_default());
        let blob: Value = serde_json::from_slice(&blob.unwrap_or_default()).unwrap_or_default();
        let Some(made_by) = blob["key"].as_str() else {
            return refuse(400, "InvalidCiphertextException", "");
        };
        if made_by != arn {
            let text = "The key ID in the request does not identify a CMK that can perform this \
                        operation.";
            return refuse(400, "com.amazonaws.kms#IncorrectKeyException", text);
        }
        let plaintext = blob["plaintext"].as_str().unwrap_or_default();
        let sum = hex(Sha256::digest(format!("{arn}{plaintext}{}", body["EncryptionContext"])));
        if blob["sum"] != sum {
            return refuse(400, "InvalidCiphertextException", "");
        }
        Reply::json(200, json!({ "Plaintext": plaintext, "KeyId": arn }))
    }

    fn secret(&self, body: &Value) -> Reply {
        let name = body["SecretId"].as_str().unwrap_or_default();
        let about = |field: &str, value: &str| {
            Reply::json(200, json!({ "Name": name, "CreatedDate": 1.5e9, field: value }))
        };
        match self.secrets.get(name) {
            Some(Stored::Text(text)) => about("SecretString", text),
            Some(Stored::Binary) => about("SecretBinary", "AAEC"),
            Some(Stored::Deleted) => refuse(
                400,
                "InvalidRequestException",
                "You can't perform this operation on the secret because it was marked for deletion.",
            ),
            None => {
                let text = "Secrets Manager can't find the specified secret.";
                refuse(400, "ResourceNotFoundException", text)
            }
        }
    }
}
