//! A KV secret as a secret source.

use std::collections::BTreeMap;

use gesta_iac::SecretError;
use gesta_iac::secrets::{LocalBoxFuture, SecretSource, json_values};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::client::{Vault, error, split};

/// One secret of Vault's KV engine, as a secret source: each of its keys is a secret.
///
/// ```ignore
/// .secrets(|stage| vec![VaultKv::new("secret", format!("bank/{}", stage.stage())).into()])
/// ```
///
/// The secret is read once, when a run starts, at its latest version. A value that is not a string
/// is read as its JSON text (`3306`, `true`); an object, a list or `null` is not a key it holds.
///
/// It needs `read` on `{mount}/data/{path}`, or on `{mount}/{path}` with [`v1`](Self::v1). The
/// crate's front page lists the credentials it reads, from the sources before it.
pub struct VaultKv {
    mount: String,
    path: String,
    v1: bool,
    vault: Vault,
    values: BTreeMap<String, String>,
}

impl VaultKv {
    /// The secret at `path` in the KV version 2 engine mounted at `mount`.
    pub fn new(mount: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            mount: mount.into().trim_matches('/').to_owned(),
            path: path.into().trim_matches('/').to_owned(),
            v1: false,
            vault: Vault::default(),
            values: BTreeMap::new(),
        }
    }

    /// The engine is KV version 1, which keeps no versions.
    pub fn v1(mut self) -> Self {
        self.v1 = true;
        self
    }

    /// Where AppRole or JWT auth is mounted. Default: `approle` or `jwt`.
    pub fn auth_mount(mut self, mount: impl Into<String>) -> Self {
        self.vault.auth_mount = Some(mount.into());
        self
    }

    async fn download(&self) -> Result<BTreeMap<String, String>, String> {
        #[derive(Deserialize)]
        struct V1 {
            data: Map<String, Value>,
        }
        #[derive(Deserialize)]
        struct V2 {
            data: Versioned,
        }
        #[derive(Deserialize)]
        struct Versioned {
            /// `null` once the version is deleted or destroyed.
            data: Option<Map<String, Value>>,
        }
        let (mount, path) = (split(&self.mount), split(&self.path));
        let path = match self.v1 {
            true => [mount, path].concat(),
            false => [&mount[..], &["data"], &path[..]].concat(),
        };
        let answer = self.vault.call(&path, None).await?;
        match (answer.status(), self.v1) {
            (200, true) => Ok(json_values(answer.json::<V1>()?.data)),
            (200, false) => match answer.json::<V2>()?.data.data {
                Some(data) => Ok(json_values(data)),
                None => Err("its latest version is deleted".into()),
            },
            (404, false) if answer.json::<V2>().is_ok() => {
                Err("its latest version is deleted".into())
            }
            (404, false) => Err("there is no such secret in a KV version 2 engine; use .v1() for \
                                 version 1"
                .into()),
            (404, true) => {
                Err("there is no such secret in a KV version 1 engine; leave .v1() out \
                                for version 2"
                    .into())
            }
            _ => Err(error(&answer)),
        }
    }
}

impl SecretSource for VaultKv {
    /// `HashiCorp Vault MOUNT/PATH`.
    fn describe(&self) -> String {
        format!("HashiCorp Vault {}/{}", self.mount, self.path)
    }

    fn prepare<'a>(
        &'a mut self,
        earlier: &'a dyn Fn(&str) -> Option<String>,
    ) -> LocalBoxFuture<'a, Result<(), SecretError>> {
        Box::pin(async move {
            self.vault.read(earlier);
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
