//! A Secrets Manager secret as a secret source.

use std::collections::BTreeMap;

use gesta_iac::SecretError;
use gesta_iac::secrets::{LocalBoxFuture, SecretSource, json_values};
use serde::Deserialize;
use serde_json::json;

use crate::client::{Aws, Service, error};

/// One secret of AWS Secrets Manager, as a secret source.
///
/// ```ignore
/// .secrets(|stage| vec![
///     AwsSecretsManager::new(format!("bank/{}", stage.stage())).into(),
///     AwsSecretsManager::plain("CLOUDFLARE_API_TOKEN", "bank/cloudflare").into(),
/// ])
/// ```
///
/// The secret is read once, when a run starts, at its `AWSCURRENT` version. It needs
/// `secretsmanager:GetSecretValue`, and `kms:Decrypt` on the secret's key if it has one of its own.
///
/// The crate's front page lists the credentials it reads, from the sources before it, and where
/// the region comes from.
pub struct AwsSecretsManager {
    secret: String,
    /// The one key a plain secret is the value of.
    key: Option<String>,
    aws: Aws,
    values: BTreeMap<String, String>,
}

impl AwsSecretsManager {
    /// The secret called `secret` (a name or an ARN), which holds a JSON object: each member is a
    /// key, as the console's key/value editor stores them. A value that is not a string is read as
    /// its JSON text (`3306`, `true`); an object, a list or `null` is not a key it holds.
    pub fn new(secret: impl Into<String>) -> Self {
        let secret = secret.into();
        let mut aws = Aws::new(Service {
            id: "secretsmanager",
            target: "secretsmanager",
            endpoint: "AWS_ENDPOINT_URL_SECRETS_MANAGER",
        });
        aws.region =
            secret.strip_prefix("arn:").and_then(|arn| arn.split(':').nth(2)).map(Into::into);
        Self { secret, key: None, aws, values: BTreeMap::new() }
    }

    /// The secret called `secret`, whose whole text is the value of `key`.
    pub fn plain(key: impl Into<String>, secret: impl Into<String>) -> Self {
        Self { key: Some(key.into()), ..Self::new(secret) }
    }

    /// The secret's region. Default: the ARN's, else `AWS_REGION`, else `AWS_DEFAULT_REGION`.
    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.aws.region = Some(region.into());
        self
    }

    async fn download(&self) -> Result<BTreeMap<String, String>, String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Found {
            secret_string: Option<String>,
        }
        let answer = self.aws.call("GetSecretValue", &json!({ "SecretId": self.secret })).await?;
        if !answer.is_success() {
            return Err(error(&answer));
        }
        let text = answer.json::<Found>()?.secret_string;
        let text = text.ok_or("it is binary, and a secret source holds text")?;
        match &self.key {
            Some(key) => Ok([(key.clone(), text)].into()),
            None => serde_json::from_str(&text).map(json_values).map_err(|_| {
                "it is not a JSON object; for one value, use AwsSecretsManager::plain".into()
            }),
        }
    }
}

impl SecretSource for AwsSecretsManager {
    /// `AWS Secrets Manager SECRET`.
    fn describe(&self) -> String {
        format!("AWS Secrets Manager {}", self.secret)
    }

    fn prepare<'a>(
        &'a mut self,
        earlier: &'a dyn Fn(&str) -> Option<String>,
    ) -> LocalBoxFuture<'a, Result<(), SecretError>> {
        Box::pin(async move {
            self.aws.read(earlier);
            let values = self.download().await;
            let fail = |message| SecretError::Failed { origin: self.describe(), message };
            self.values = values.map_err(fail)?;
            Ok(())
        })
    }

    fn get(&self, key: &str) -> Result<Option<String>, SecretError> {
        Ok(self.values.get(key).cloned())
    }
}
