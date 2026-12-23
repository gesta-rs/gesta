//! # gesta-infisical
//!
//! An [Infisical](https://infisical.com) secret source for [`gesta_iac`]: when a run starts,
//! [`Infisical`] downloads one environment's secrets (imports included, references expanded,
//! personal overrides applied) and answers lookups from them.
//!
//! ```ignore
//! gesta_iac_cloudflare::Runner::new("bank")
//!     .secrets(|stage| vec![Infisical::new("bank", stage.stage()).into()])
//!     .run(program)
//!     .await
//! ```
//!
//! Credentials come from the sources before it (the environment, usually). The first set that is
//! complete is used:
//!
//! 1. `INFISICAL_TOKEN`.
//! 2. A machine identity's `INFISICAL_CLIENT_ID` and `INFISICAL_CLIENT_SECRET` (universal auth).
//! 3. `INFISICAL_MACHINE_IDENTITY_ID` and an OIDC token (OIDC auth). The token is
//!    `INFISICAL_JWT`, else GitHub Actions', asked for with the audience in
//!    `INFISICAL_OIDC_AUDIENCE` if that is set.
//!
//! `INFISICAL_API_URL`, else `INFISICAL_DOMAIN`, points it at a self-hosted instance.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

use std::collections::BTreeMap;

use gesta_iac::SecretError;
use gesta_iac::http::{Answer, Http, Request, SignIn, url};
use gesta_iac::oidc::{Oidc, Wanted};
use gesta_iac::secrets::{LocalBoxFuture, SecretSource, hide, setting};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

/// Infisical Cloud's API, used unless `INFISICAL_API_URL` or [`Infisical::api_url`] says
/// otherwise.
pub const DEFAULT_API_URL: &str = "https://app.infisical.com";

/// The secrets of one Infisical environment, as a secret source.
pub struct Infisical {
    project: String,
    environment: String,
    path: String,
    recursive: bool,
    api_url: Option<String>,
    vars: BTreeMap<String, String>,
}

impl Infisical {
    /// The secrets of `environment` (a slug: `dev`, `prod`) in `project` (its id, or its slug).
    pub fn new(project: impl Into<String>, environment: impl Into<String>) -> Self {
        Self {
            project: project.into(),
            environment: environment.into(),
            path: "/".into(),
            recursive: false,
            api_url: None,
            vars: BTreeMap::new(),
        }
    }

    /// Only the secrets in the folder at `path`. Default: `/`.
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    /// The folder's subfolders too. A key in two folders takes the value listed last.
    pub fn recursive(mut self) -> Self {
        self.recursive = true;
        self
    }

    /// The API's base URL, such as `https://infisical.example.com`. It overrides
    /// `INFISICAL_API_URL` and `INFISICAL_DOMAIN`. A trailing `/api` is accepted.
    pub fn api_url(mut self, url: impl Into<String>) -> Self {
        self.api_url = Some(url.into());
        self
    }

    fn fail(&self, message: impl Into<String>) -> SecretError {
        SecretError::Failed { origin: self.describe(), message: message.into() }
    }

    async fn download(
        &self,
        earlier: &dyn Fn(&str) -> Option<String>,
    ) -> Result<BTreeMap<String, String>, String> {
        let auth = Auth::find(earlier)?;
        let from_vars = || {
            setting(earlier, "INFISICAL_API_URL").or_else(|| setting(earlier, "INFISICAL_DOMAIN"))
        };
        let base = self.api_url.clone().or_else(from_vars);
        let base = base.as_deref().unwrap_or(DEFAULT_API_URL).trim_end_matches('/');
        let base = base.strip_suffix("/api").unwrap_or(base).to_owned();
        url(&base, &[], &[]).map_err(|e| format!("the API URL is not valid: {e}"))?;
        self.list(&Client { http: Http::new()?, base, auth, signed_in: SignIn::default() }).await
    }

    async fn list(&self, client: &Client) -> Result<BTreeMap<String, String>, String> {
        let project = if is_uuid(&self.project) {
            self.project.clone()
        } else {
            let path = ["api", "v1", "projects", "slug", self.project.as_str()];
            client.get::<Project>(&path, &[]).await?.id
        };
        let flag = |on: bool| if on { "true" } else { "false" };
        let query = [
            ("projectId", project.as_str()),
            ("environment", self.environment.as_str()),
            ("secretPath", self.path.as_str()),
            ("recursive", flag(self.recursive)),
            ("includeImports", "true"),
            ("expandSecretReferences", "true"),
            ("includePersonalOverrides", "true"),
            ("viewSecretValue", "true"),
        ];
        let listed: Listed = client.get(&["api", "v4", "secrets"], &query).await?;
        // Imports first, so a secret defined here overrides an imported one.
        let entries = listed.imports.into_iter().flat_map(|i| i.secrets).chain(listed.secrets);
        Ok(entries.map(|e| (e.secret_key, e.secret_value)).collect())
    }
}

impl SecretSource for Infisical {
    /// `Infisical PROJECT/ENVIRONMENT:PATH`.
    fn describe(&self) -> String {
        format!("Infisical {}/{}:{}", self.project, self.environment, self.path)
    }

    fn prepare<'a>(
        &'a mut self,
        earlier: &'a dyn Fn(&str) -> Option<String>,
    ) -> LocalBoxFuture<'a, Result<(), SecretError>> {
        Box::pin(async move {
            self.vars = self.download(earlier).await.map_err(|e| self.fail(e))?;
            Ok(())
        })
    }

    fn get(&self, key: &str) -> Result<Option<String>, SecretError> {
        Ok(self.vars.get(key).cloned())
    }
}

/// How this run signs in.
enum Auth {
    /// A token given to us; it cannot be renewed.
    Token(String),
    /// A machine identity's client id and secret.
    Universal { id: String, secret: String },
    /// A machine identity that trusts the platform's OIDC token.
    Oidc { identity: String, oidc: Oidc },
}

impl Auth {
    fn find(earlier: &dyn Fn(&str) -> Option<String>) -> Result<Self, String> {
        if let Some(token) = earlier("INFISICAL_TOKEN") {
            hide(&token);
            return Ok(Auth::Token(token));
        }
        let client = (earlier("INFISICAL_CLIENT_ID"), earlier("INFISICAL_CLIENT_SECRET"));
        if let (Some(id), Some(secret)) = client {
            hide(&secret);
            return Ok(Auth::Universal { id, secret });
        }
        let Some(identity) = setting(earlier, "INFISICAL_MACHINE_IDENTITY_ID") else {
            return Err("no credentials: set INFISICAL_TOKEN, or INFISICAL_CLIENT_ID and \
                        INFISICAL_CLIENT_SECRET (a machine identity's universal auth), or \
                        INFISICAL_MACHINE_IDENTITY_ID with an OIDC token (its OIDC auth)"
                .into());
        };
        let audience = setting(earlier, "INFISICAL_OIDC_AUDIENCE");
        match Oidc::find(earlier, &Wanted { token: "INFISICAL_JWT", file: None, audience }) {
            Some(oidc) => Ok(Auth::Oidc { identity, oidc }),
            None => Err("INFISICAL_MACHINE_IDENTITY_ID is set, but there is no OIDC token to log \
                         in with: set INFISICAL_JWT, or give a GitHub Actions job \
                         permissions: id-token: write"
                .into()),
        }
    }
}

struct Client {
    http: Http,
    base: String,
    auth: Auth,
    signed_in: SignIn<String>,
}

impl Client {
    /// Read the JSON at `path`. A machine identity logs in first, and logs in again once if its
    /// token is refused.
    async fn get<T: DeserializeOwned>(
        &self,
        path: &[&str],
        query: &[(&str, &str)],
    ) -> Result<T, String> {
        let url = url(&self.base, path, query)?;
        let call = async |token: &String| {
            self.http.send(&Request::get(url.clone()).bearer(token), transient).await
        };
        let answer = match &self.auth {
            Auth::Token(token) => {
                let answer = call(token).await?;
                if refused(&answer) {
                    return Err(format!("INFISICAL_TOKEN was refused: {}", error(&answer)));
                }
                answer
            }
            Auth::Universal { id, secret } => {
                let log_in = async || {
                    let body = json!({ "clientId": id, "clientSecret": secret });
                    self.log_in("universal-auth", body).await
                };
                self.signed_in.call(log_in, call, refused).await?
            }
            Auth::Oidc { identity, oidc } => {
                let log_in = async || {
                    let jwt = oidc.token(&self.http).await?;
                    self.log_in("oidc-auth", json!({ "identityId": identity, "jwt": jwt })).await
                };
                self.signed_in.call(log_in, call, refused).await?
            }
        };
        if answer.is_success() { answer.json() } else { Err(error(&answer)) }
    }

    /// Log in with `method` for an access token.
    async fn log_in(&self, method: &str, body: Value) -> Result<String, String> {
        let url = url(&self.base, &["api", "v1", "auth", method, "login"], &[])?;
        let request =
            Request::post(url, body.to_string()).header("content-type", "application/json");
        let answer = self.http.send(&request, transient).await?;
        if !answer.is_success() {
            return Err(error(&answer));
        }
        let token = answer.json::<Login>()?.access_token;
        hide(&token);
        Ok(token)
    }
}

fn transient(answer: &Answer) -> bool {
    answer.status() == 429 || answer.status() >= 500
}

/// What Infisical says about a request it refuses.
#[derive(Default, Deserialize)]
#[serde(default)]
struct Problem {
    message: Option<String>,
    error: Option<String>,
}

/// Whether the access token was refused: Infisical documents 401 for one that expired, and its
/// server answers 403 with `TokenError`.
fn refused(answer: &Answer) -> bool {
    let error = || answer.json::<Problem>().unwrap_or_default().error;
    answer.status() == 401 || (answer.status() == 403 && error().as_deref() == Some("TokenError"))
}

fn error(answer: &Answer) -> String {
    let problem = answer.json::<Problem>().unwrap_or_default();
    answer.error(&problem.message.unwrap_or_default())
}

fn is_uuid(text: &str) -> bool {
    text.len() == 36
        && text.char_indices().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => c == '-',
            _ => c.is_ascii_hexdigit(),
        })
}

#[derive(Deserialize)]
struct Project {
    id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Login {
    access_token: String,
}

#[derive(Deserialize)]
struct Listed {
    secrets: Vec<Entry>,
    #[serde(default)]
    imports: Vec<Import>,
}

#[derive(Deserialize)]
struct Import {
    secrets: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    secret_key: String,
    secret_value: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_ids_are_told_from_slugs() {
        assert!(is_uuid("0b9e7d1c-4c1a-4f6e-9a57-2f9c0d1e3a4b"));
        assert!(!is_uuid("bank"));
        assert!(!is_uuid("0b9e7d1c-4c1a-4f6e-9a57-2f9c0d1e3a4"));
        assert!(!is_uuid("0b9e7d1c04c1a-4f6e-9a57-2f9c0d1e3a4b"));
    }
}
