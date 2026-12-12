//! # crucible-infisical
//!
//! An [Infisical](https://infisical.com) secret source for [`crucible_iac`]: when a run starts,
//! [`Infisical`] downloads one environment's secrets (imports included, references expanded,
//! personal overrides applied) and answers lookups from them.
//!
//! ```ignore
//! crucible_iac_cloudflare::Runner::new("bank")
//!     .secrets(|stage| vec![Infisical::new("bank", stage.stage()).into()])
//!     .run(program)
//!     .await
//! ```
//!
//! Credentials come from the sources before it (the environment, usually): `INFISICAL_TOKEN`, or
//! a machine identity's `INFISICAL_CLIENT_ID` and `INFISICAL_CLIENT_SECRET` (universal auth).
//! `INFISICAL_API_URL` points it at a self-hosted instance.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

use std::collections::BTreeMap;
use std::time::Duration;

use crucible_iac::SecretError;
use crucible_iac::secrets::{LocalBoxFuture, SecretSource, redact};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Method, StatusCode, Url};
use serde::Deserialize;
use serde::de::DeserializeOwned;

/// Infisical Cloud's API, used unless `INFISICAL_API_URL` or [`Infisical::api_url`] says
/// otherwise.
pub const DEFAULT_API_URL: &str = "https://app.infisical.com";

/// How long one request may take.
const TIMEOUT: Duration = Duration::from_secs(30);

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
    /// `INFISICAL_API_URL`. A trailing `/api` is accepted.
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
        let auth = match (
            earlier("INFISICAL_TOKEN"),
            earlier("INFISICAL_CLIENT_ID"),
            earlier("INFISICAL_CLIENT_SECRET"),
        ) {
            (Some(token), _, _) => Auth::Token(token),
            (None, Some(id), Some(secret)) => Auth::Universal { id, secret, token: None },
            _ => {
                return Err("no credentials: set INFISICAL_TOKEN, or INFISICAL_CLIENT_ID and \
                            INFISICAL_CLIENT_SECRET (a machine identity's universal auth)"
                    .into());
            }
        };
        let base = self.api_url.clone().or_else(|| earlier("INFISICAL_API_URL"));
        let base = base.as_deref().unwrap_or(DEFAULT_API_URL).trim_end_matches('/');
        let base = base.strip_suffix("/api").unwrap_or(base);
        let base = Url::parse(base).map_err(|e| format!("the API URL is not valid: {e}"))?;
        let http = reqwest::Client::builder()
            .timeout(TIMEOUT)
            .build()
            .map_err(|e| format!("cannot make an HTTP client: {e}"))?;
        let mut client = Client { http, base, auth };
        let result = self.list(&mut client).await;
        result.map_err(|e| client.auth.hide(&redact(&e)))
    }

    async fn list(&self, client: &mut Client) -> Result<BTreeMap<String, String>, String> {
        let project = if is_uuid(&self.project) {
            self.project.clone()
        } else {
            let path = ["api", "v1", "projects", "slug", self.project.as_str()];
            client.call::<Project>(Method::GET, &path, &[]).await?.id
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
        let listed: Listed = client.call(Method::GET, &["api", "v4", "secrets"], &query).await?;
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

enum Auth {
    /// A token given to us; it cannot be renewed.
    Token(String),
    /// A machine identity, which logs in for a token and may log in again.
    Universal { id: String, secret: String, token: Option<String> },
}

impl Auth {
    fn can_log_in(&self) -> bool {
        matches!(self, Auth::Universal { .. })
    }

    fn forget_token(&mut self) {
        if let Auth::Universal { token, .. } = self {
            *token = None;
        }
    }

    /// `text` without this run's credentials.
    fn hide(&self, text: &str) -> String {
        let secrets: Vec<&str> = match self {
            Auth::Token(token) => vec![token],
            Auth::Universal { secret, token, .. } => {
                std::iter::once(secret.as_str()).chain(token.as_deref()).collect()
            }
        };
        secrets
            .iter()
            .filter(|s| !s.is_empty())
            .fold(text.to_owned(), |text, secret| text.replace(secret, "[redacted]"))
    }
}

struct Client {
    http: reqwest::Client,
    base: Url,
    auth: Auth,
}

impl Client {
    /// Send a request and read its JSON answer. A machine identity logs in first, and logs in
    /// again once if its token is refused.
    async fn call<T: DeserializeOwned>(
        &mut self,
        method: Method,
        path: &[&str],
        query: &[(&str, &str)],
    ) -> Result<T, String> {
        let mut retried = false;
        loop {
            let token = match &self.auth {
                Auth::Token(token) => token.clone(),
                Auth::Universal { token: Some(token), .. } => token.clone(),
                Auth::Universal { token: None, .. } => self.login().await?,
            };
            let request = self
                .http
                .request(method.clone(), self.url(path)?)
                .query(query)
                .header(AUTHORIZATION, format!("Bearer {token}"));
            match self.send(request, &method, path).await {
                Err(Refused::Unauthorized(_)) if !retried && self.auth.can_log_in() => {
                    retried = true;
                    self.auth.forget_token();
                }
                result => return result.map_err(|e| e.describe(&method, path)),
            }
        }
    }

    /// Log in with universal auth, keep the token and return it.
    async fn login(&mut self) -> Result<String, String> {
        let Auth::Universal { id, secret, .. } = &self.auth else {
            return Err("a token cannot log in".into());
        };
        let body = serde_json::json!({ "clientId": id, "clientSecret": secret });
        let path = ["api", "v1", "auth", "universal-auth", "login"];
        let request = self
            .http
            .post(self.url(&path)?)
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_string());
        let login: Login = self
            .send(request, &Method::POST, &path)
            .await
            .map_err(|e| e.describe(&Method::POST, &path))?;
        if let Auth::Universal { token, .. } = &mut self.auth {
            *token = Some(login.access_token.clone());
        }
        Ok(login.access_token)
    }

    fn url(&self, path: &[&str]) -> Result<Url, String> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|()| format!("{} cannot be a base URL", self.base))?
            .pop_if_empty()
            .extend(path);
        Ok(url)
    }

    async fn send<T: DeserializeOwned>(
        &self,
        request: reqwest::RequestBuilder,
        method: &Method,
        path: &[&str],
    ) -> Result<T, Refused> {
        let response =
            request.send().await.map_err(|e| Refused::Other(e.without_url().to_string()))?;
        let status = response.status();
        let body = response.bytes().await.map_err(|e| Refused::Other(e.to_string()))?;
        if status == StatusCode::UNAUTHORIZED {
            return Err(Refused::Unauthorized(message(&body)));
        }
        if !status.is_success() {
            return Err(Refused::Other(format!("answered {status}: {}", message(&body))));
        }
        // Never show serde's error: it can quote a value.
        serde_json::from_slice(&body).map_err(|_| {
            Refused::Other(format!(
                "its answer to {method} /{} is not the expected JSON",
                path.join("/")
            ))
        })
    }
}

/// Why a request failed.
enum Refused {
    /// 401, with the server's message.
    Unauthorized(String),
    Other(String),
}

impl Refused {
    fn describe(self, method: &Method, path: &[&str]) -> String {
        let path = path.join("/");
        match self {
            Refused::Unauthorized(message) => {
                format!("{method} /{path} answered 401 Unauthorized: {message}")
            }
            Refused::Other(message) if message.starts_with("its answer") => message,
            Refused::Other(message) => format!("{method} /{path} {message}"),
        }
    }
}

/// The `message` of an Infisical error body, at most 300 characters.
fn message(body: &[u8]) -> String {
    #[derive(Deserialize)]
    struct Error {
        message: Option<String>,
    }
    let text = serde_json::from_slice::<Error>(body).ok().and_then(|e| e.message);
    text.unwrap_or_else(|| "no message".into()).chars().take(300).collect()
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
