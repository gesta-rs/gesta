//! A Cloud KMS key as the key that seals a stage's state.

use std::cell::OnceCell;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use gesta_iac::http::{Answer, Http, Request, url};
use gesta_iac::kms::{Encrypted, KeyService, ServiceError, Zeroizing};
use gesta_iac::seal::Context;
use gesta_iac::secrets::LocalBoxFuture;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::credentials::{Credentials, error};

/// A key of Google Cloud KMS, as a key that opens a stage's sealed state.
///
/// ```ignore
/// .key_wrappers(|_stage| {
///     let ring = "projects/acme/locations/europe-west1/keyRings/gesta";
///     vec![GcpKms::new(format!("{ring}/cryptoKeys/state")).into()]
/// })
/// ```
///
/// The key's purpose must be `ENCRYPT_DECRYPT`. Opening a stage needs
/// `cloudkms.cryptoKeyVersions.useToDecrypt` (`roles/cloudkms.cryptoKeyDecrypter`). Sealing one,
/// `state rekey` and a rotation need `cloudkms.cryptoKeyVersions.useToEncrypt` as well
/// (`roles/cloudkms.cryptoKeyEncrypterDecrypter`).
///
/// The stack, the stage and the data key's id go with every request as
/// `additionalAuthenticatedData`. The crate's front page lists the credentials it reads.
pub struct GcpKms {
    name: String,
    endpoint: Option<String>,
    credentials: Credentials,
    http: OnceCell<Http>,
}

impl GcpKms {
    /// The key with this full name: `projects/{project}/locations/{location}/keyRings/{ring}/
    /// cryptoKeys/{key}`. It is a key's name, not a version's: Google picks the version.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            endpoint: None,
            credentials: Credentials::default(),
            http: OnceCell::new(),
        }
    }

    /// The API's address. Default: `https://cloudkms.googleapis.com`, which serves every location.
    pub fn endpoint(mut self, url: impl Into<String>) -> Self {
        self.endpoint = Some(url.into());
        self
    }

    /// Ask the key to `encrypt` or `decrypt`.
    async fn ask<T: DeserializeOwned>(
        &self,
        action: &str,
        body: Value,
        refusal: impl Fn(String) -> ServiceError,
    ) -> Result<T, ServiceError> {
        let answer = self.send(action, &body.to_string()).await;
        let answer = answer.map_err(ServiceError::Unavailable)?;
        match answer.status() {
            200 => answer.json().map_err(ServiceError::Unavailable),
            400 => Err(refusal(error(&answer))),
            _ => Err(ServiceError::Unavailable(error(&answer))),
        }
    }

    async fn send(&self, action: &str, body: &str) -> Result<Answer, String> {
        if !is_key(&self.name) {
            return Err("its name is not a key's full name, which is projects/PROJECT/locations/\
                        LOCATION/keyRings/RING/cryptoKeys/KEY"
                .into());
        }
        let endpoint = self.endpoint.as_deref().unwrap_or("https://cloudkms.googleapis.com");
        let path = format!("v1/{}:{action}", self.name);
        let url = url(endpoint, &path.split('/').collect::<Vec<_>>(), &[])?;
        let http = match self.http.get() {
            Some(http) => http,
            None => {
                let http = Http::new()?;
                self.http.get_or_init(|| http)
            }
        };
        let make = |token: &crate::credentials::Token| {
            let request = Request::post(url.clone(), body)
                .named(format!("cloudkms {action}"))
                .header("content-type", "application/json");
            token.sign(request)
        };
        self.credentials.call(http, make).await
    }
}

/// Whether `name` is a key's full name.
fn is_key(name: &str) -> bool {
    let parts: Vec<&str> = name.split('/').collect();
    let ["projects", project, "locations", location, "keyRings", ring, "cryptoKeys", key] =
        parts[..]
    else {
        return false;
    };
    let word = |text: &str, others: &str| {
        !text.is_empty() && text.chars().all(|c| c.is_ascii_alphanumeric() || others.contains(c))
    };
    // A project may have a domain: `example.com:acme`.
    word(project, "-.:") && word(location, "-") && word(ring, "-_") && word(key, "-_")
}

impl KeyService for GcpKms {
    fn service(&self) -> &'static str {
        "gcp-kms"
    }

    fn describe(&self) -> String {
        format!("Google Cloud KMS key {}", self.name)
    }

    fn key(&self) -> Option<String> {
        Some(self.name.clone())
    }

    fn prepare(&mut self, secrets: &dyn Fn(&str) -> Option<String>) {
        self.credentials.read(secrets);
    }

    fn encrypt<'a>(
        &'a self,
        plaintext: &'a [u8],
        context: &'a Context<'a>,
    ) -> LocalBoxFuture<'a, Result<Encrypted, ServiceError>> {
        #[derive(Deserialize)]
        struct Made {
            /// The version that encrypted: `{key}/cryptoKeyVersions/{n}`.
            name: String,
            ciphertext: String,
        }
        Box::pin(async move {
            let body = json!({
                "plaintext": STANDARD.encode(plaintext),
                "additionalAuthenticatedData": STANDARD.encode(context.aad()),
            });
            let made: Made = self.ask("encrypt", body, ServiceError::Unavailable).await?;
            let ciphertext = STANDARD.decode(made.ciphertext).map_err(|_| {
                ServiceError::Unavailable("the ciphertext it answered is not base64".into())
            })?;
            let version = made.name.rsplit_once("/cryptoKeyVersions/").map(|(_, n)| n.to_owned());
            Ok(Encrypted { key: self.name.clone(), version, ciphertext })
        })
    }

    /// Google does not document how it refuses another key's ciphertext, a changed one or another
    /// stage's. Only this key's wrappings are sent, and every 400 is a refusal.
    fn decrypt<'a>(
        &'a self,
        encrypted: &'a Encrypted,
        context: &'a Context<'a>,
    ) -> LocalBoxFuture<'a, Result<Option<Zeroizing<Vec<u8>>>, ServiceError>> {
        #[derive(Deserialize)]
        struct Opened {
            plaintext: String,
        }
        Box::pin(async move {
            let body = json!({
                "ciphertext": STANDARD.encode(&encrypted.ciphertext),
                "additionalAuthenticatedData": STANDARD.encode(context.aad()),
            });
            let opened: Opened = self.ask("decrypt", body, ServiceError::Refused).await?;
            let plaintext = STANDARD.decode(&*Zeroizing::new(opened.plaintext));
            let plaintext = plaintext.map_err(|_| {
                ServiceError::Unavailable("the plaintext it answered is not base64".into())
            })?;
            Ok(Some(Zeroizing::new(plaintext)))
        })
    }
}
