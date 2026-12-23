//! A KMS key as the key that seals a stage's state.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use gesta_iac::http::Answer;
use gesta_iac::kms::{Encrypted, KeyService, ServiceError, Zeroizing};
use gesta_iac::seal::Context;
use gesta_iac::secrets::LocalBoxFuture;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::client::{Aws, Service, error, kind};

/// A key of AWS KMS, as a key that opens a stage's sealed state.
///
/// ```ignore
/// .key_wrappers(|_stage| vec![AwsKms::new("alias/gesta-state").into()])
/// ```
///
/// The key must be symmetric. Opening a stage needs `kms:Decrypt`. Sealing one, `state rekey` and a
/// rotation need `kms:Encrypt` as well.
///
/// Every request carries the encryption context `gesta:stack` and `gesta:stage`, so a key policy
/// can limit a role to one stage with the condition `kms:EncryptionContext:gesta:stage`. CloudTrail
/// logs it.
///
/// The crate's front page lists the credentials it reads, and where the region comes from.
pub struct AwsKms {
    key: String,
    aws: Aws,
}

impl AwsKms {
    /// The key called `key`: a key id, a key ARN, an alias (`alias/gesta-state`) or an alias ARN.
    pub fn new(key: impl Into<String>) -> Self {
        let key = key.into();
        let mut aws = Aws::new(Service {
            id: "kms",
            target: "TrentService",
            endpoint: "AWS_ENDPOINT_URL_KMS",
        });
        aws.region = region_of(&key).map(str::to_owned);
        Self { key, aws }
    }

    /// The key's region. Default: the ARN's, else `AWS_REGION`, else `AWS_DEFAULT_REGION`.
    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.aws.region = Some(region.into());
        self
    }

    /// Whether `arn` names a key in another region, which this one cannot open. A multi-Region key
    /// has replicas that can.
    fn is_elsewhere(&self, arn: &str) -> bool {
        let region = region_of(arn);
        let here = self.aws.region().ok();
        region.is_some() && here.is_some() && region != here && !arn.contains(":key/mrk-")
    }
}

/// `eu-west-1`, of `arn:aws:kms:eu-west-1:111122223333:key/…`.
fn region_of(arn: &str) -> Option<&str> {
    let region = arn.strip_prefix("arn:")?.split(':').nth(2)?;
    Some(region).filter(|r| !r.is_empty())
}

fn encryption_context(context: &Context<'_>) -> Value {
    json!({ "gesta:stack": context.stage.stack(), "gesta:stage": context.stage.stage() })
}

fn unavailable(answer: &Answer) -> ServiceError {
    ServiceError::Unavailable(error(answer))
}

impl KeyService for AwsKms {
    fn service(&self) -> &'static str {
        "aws-kms"
    }

    fn describe(&self) -> String {
        format!("AWS KMS key {}", self.key)
    }

    fn prepare(&mut self, secrets: &dyn Fn(&str) -> Option<String>) {
        self.aws.read(secrets);
    }

    fn encrypt<'a>(
        &'a self,
        plaintext: &'a [u8],
        context: &'a Context<'a>,
    ) -> LocalBoxFuture<'a, Result<Encrypted, ServiceError>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Made {
            ciphertext_blob: String,
            /// The key's ARN, whatever the request called it.
            key_id: String,
        }
        Box::pin(async move {
            let body = json!({
                "KeyId": self.key,
                "Plaintext": STANDARD.encode(plaintext),
                "EncryptionContext": encryption_context(context),
            });
            let answer = self.aws.call("Encrypt", &body).await;
            let answer = answer.map_err(ServiceError::Unavailable)?;
            if !answer.is_success() {
                return Err(unavailable(&answer));
            }
            let made: Made = answer.json().map_err(ServiceError::Unavailable)?;
            let ciphertext = STANDARD.decode(made.ciphertext_blob).map_err(|_| {
                ServiceError::Unavailable("the ciphertext it answered is not base64".into())
            })?;
            Ok(Encrypted { key: made.key_id, version: None, ciphertext })
        })
    }

    fn decrypt<'a>(
        &'a self,
        encrypted: &'a Encrypted,
        context: &'a Context<'a>,
    ) -> LocalBoxFuture<'a, Result<Option<Zeroizing<Vec<u8>>>, ServiceError>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Opened {
            plaintext: String,
        }
        Box::pin(async move {
            if self.is_elsewhere(&encrypted.key) {
                return Ok(None);
            }
            // The program's key, never the keyring's: KMS then refuses another key's ciphertext,
            // which it would otherwise open for anyone who may use that key.
            let body = json!({
                "KeyId": self.key,
                "CiphertextBlob": STANDARD.encode(&encrypted.ciphertext),
                "EncryptionContext": encryption_context(context),
            });
            let answer = self.aws.call("Decrypt", &body).await;
            let answer = answer.map_err(ServiceError::Unavailable)?;
            if !answer.is_success() {
                return match kind(&answer).as_str() {
                    "IncorrectKeyException" => Ok(None),
                    "InvalidCiphertextException" => Err(ServiceError::Refused(error(&answer))),
                    _ => Err(unavailable(&answer)),
                };
            }
            let opened: Opened = answer.json().map_err(ServiceError::Unavailable)?;
            let plaintext = STANDARD.decode(&*Zeroizing::new(opened.plaintext));
            let plaintext = plaintext.map_err(|_| {
                ServiceError::Unavailable("the plaintext it answered is not base64".into())
            })?;
            Ok(Some(Zeroizing::new(plaintext)))
        })
    }
}
