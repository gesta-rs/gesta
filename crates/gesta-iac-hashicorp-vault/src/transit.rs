//! A Transit key as the key that seals a stage's state.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use gesta_iac::kms::{Encrypted, KeyService, ServiceError, Zeroizing};
use gesta_iac::seal::Context;
use gesta_iac::secrets::LocalBoxFuture;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::json;

use crate::client::{Vault, error, split};

/// A key of Vault's Transit engine, as a key that opens a stage's sealed state.
///
/// ```ignore
/// .key_wrappers(|_stage| vec![VaultTransit::new("gesta-state").into()])
/// ```
///
/// The key's type must be an AEAD cipher, such as Transit's default `aes256-gcm96`: gesta sends the
/// stack, the stage and the data key's id as `associated_data`, which Vault refuses for any other
/// type. A derived key is refused too.
///
/// Opening a stage needs `update` on `{mount}/decrypt/{name}`. Sealing one, `state rekey` and a
/// rotation need `update` on `{mount}/encrypt/{name}` as well. Do not grant `create` there: with
/// it, Vault makes a key that is missing instead of refusing.
///
/// The crate's front page lists the credentials it reads.
pub struct VaultTransit {
    name: String,
    mount: String,
    vault: Vault,
}

impl VaultTransit {
    /// The key called `name` in the engine mounted at `transit`.
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into(), mount: "transit".into(), vault: Vault::default() }
    }

    /// Where the Transit engine is mounted. Default: `transit`.
    pub fn mount(mut self, mount: impl Into<String>) -> Self {
        self.mount = mount.into().trim_matches('/').to_owned();
        self
    }

    /// Where AppRole or JWT auth is mounted. Default: `approle` or `jwt`.
    pub fn auth_mount(mut self, mount: impl Into<String>) -> Self {
        self.vault.auth_mount = Some(mount.into());
        self
    }

    /// The key's name, with its namespace. It holds no address, since one Vault has several.
    fn full_name(&self) -> String {
        let namespace = self.vault.namespace().map(|n| format!("{n}/")).unwrap_or_default();
        format!("{namespace}{}/{}", self.mount, self.name)
    }

    /// Ask the key to `encrypt` or `decrypt`.
    async fn ask<T: DeserializeOwned>(
        &self,
        action: &str,
        body: serde_json::Value,
        refusal: impl Fn(String) -> ServiceError,
    ) -> Result<T, ServiceError> {
        #[derive(Deserialize)]
        struct Answered<T> {
            data: T,
        }
        let path = [&split(&self.mount)[..], &[action, &self.name]].concat();
        let answer = self.vault.call(&path, Some(body)).await.map_err(ServiceError::Unavailable)?;
        match answer.status() {
            200 => Ok(answer.json::<Answered<T>>().map_err(ServiceError::Unavailable)?.data),
            400 => Err(refusal(error(&answer))),
            _ => Err(ServiceError::Unavailable(error(&answer))),
        }
    }
}

impl KeyService for VaultTransit {
    fn service(&self) -> &'static str {
        "vault-transit"
    }

    fn describe(&self) -> String {
        format!("HashiCorp Vault key {}", self.full_name())
    }

    fn prepare(&mut self, secrets: &dyn Fn(&str) -> Option<String>) {
        self.vault.read(secrets);
    }

    fn encrypt<'a>(
        &'a self,
        plaintext: &'a [u8],
        context: &'a Context<'a>,
    ) -> LocalBoxFuture<'a, Result<Encrypted, ServiceError>> {
        #[derive(Deserialize)]
        struct Data {
            ciphertext: String,
        }
        Box::pin(async move {
            let body = json!({
                "plaintext": STANDARD.encode(plaintext),
                "associated_data": STANDARD.encode(context.aad()),
            });
            let data: Data = self.ask("encrypt", body, ServiceError::Unavailable).await?;
            // `vault:v3:…`
            let version = data.ciphertext.split(':').nth(1).and_then(|v| v.strip_prefix('v'));
            Ok(Encrypted {
                key: self.full_name(),
                version: version.map(str::to_owned),
                ciphertext: data.ciphertext.into_bytes(),
            })
        })
    }

    /// Vault gives one answer for a changed ciphertext, another key's, and another stage's, so
    /// every 400 is a refusal and none says which it was.
    fn decrypt<'a>(
        &'a self,
        encrypted: &'a Encrypted,
        context: &'a Context<'a>,
    ) -> LocalBoxFuture<'a, Result<Option<Zeroizing<Vec<u8>>>, ServiceError>> {
        #[derive(Deserialize)]
        struct Data {
            plaintext: String,
        }
        Box::pin(async move {
            let ciphertext = std::str::from_utf8(&encrypted.ciphertext)
                .map_err(|_| ServiceError::Refused("it is not a Vault ciphertext".into()))?;
            let body = json!({
                "ciphertext": ciphertext,
                "associated_data": STANDARD.encode(context.aad()),
            });
            let data: Data = self.ask("decrypt", body, ServiceError::Refused).await?;
            let plaintext = STANDARD.decode(&*Zeroizing::new(data.plaintext));
            let plaintext = plaintext.map_err(|_| {
                ServiceError::Unavailable("the plaintext it answered is not base64".into())
            })?;
            Ok(Some(Zeroizing::new(plaintext)))
        })
    }
}
