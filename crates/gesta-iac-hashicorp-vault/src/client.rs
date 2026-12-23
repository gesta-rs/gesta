//! Requests to one Vault: its address, its namespace, and signing in.

use std::cell::OnceCell;

use gesta_iac::http::{Answer, Http, Request, SignIn, url};
use gesta_iac::oidc::{Oidc, Wanted};
use gesta_iac::secrets::{hide, setting};
use serde::Deserialize;
use serde_json::{Value, json};

/// Looks a variable up in the run's secret sources.
pub(crate) type Lookup<'a> = dyn Fn(&str) -> Option<String> + 'a;

/// What the variables say about the Vault to call.
#[derive(Default)]
pub(crate) struct Vault {
    address: Option<String>,
    namespace: Option<String>,
    authorities: Option<String>,
    credentials: Option<Credentials>,
    /// `VAULT_ROLE` is set, but no OIDC token was found.
    role_without_token: bool,
    /// Where AppRole or JWT auth is mounted, if not at its usual place.
    pub auth_mount: Option<String>,
    http: OnceCell<Http>,
    signed_in: SignIn<String>,
}

enum Credentials {
    /// A token given to the run, which cannot get another.
    Token(String),
    AppRole {
        role_id: String,
        secret_id: String,
    },
    Jwt {
        role: String,
        oidc: Oidc,
    },
}

impl Vault {
    /// Read the variables, and nothing else.
    pub fn read(&mut self, secrets: &Lookup<'_>) {
        // `VAULT_X`, or OpenBao's `BAO_X`.
        let get =
            |name: &str| secrets(name).or_else(|| secrets(&name.replacen("VAULT_", "BAO_", 1)));
        self.address = setting(&get, "VAULT_ADDR");
        self.namespace = setting(&get, "VAULT_NAMESPACE").map(|n| n.trim_matches('/').to_owned());
        self.authorities = setting(&get, "VAULT_CACERT");
        self.credentials = Self::credentials(&get);
        self.role_without_token = self.credentials.is_none() && get("VAULT_ROLE").is_some();
    }

    fn credentials(get: &Lookup<'_>) -> Option<Credentials> {
        if let Some(token) = get("VAULT_TOKEN") {
            hide(&token);
            return Some(Credentials::Token(token));
        }
        if let (Some(role_id), Some(secret_id)) = (get("VAULT_ROLE_ID"), get("VAULT_SECRET_ID")) {
            hide(&secret_id);
            return Some(Credentials::AppRole { role_id, secret_id });
        }
        let role = setting(get, "VAULT_ROLE")?;
        let wanted = Wanted {
            token: "VAULT_JWT",
            file: Some("VAULT_JWT_FILE"),
            audience: setting(get, "VAULT_JWT_AUDIENCE"),
        };
        Some(Credentials::Jwt { role, oidc: Oidc::find(get, &wanted)? })
    }

    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref().filter(|n| !n.is_empty())
    }

    /// `GET /v1/{path}`, or a `POST` of `body`, signed in.
    pub async fn call(&self, path: &[&str], body: Option<Value>) -> Result<Answer, String> {
        let call = async |token: &String| {
            let request = self.request(path, body.as_ref())?.header("X-Vault-Token", token);
            self.send(&request).await
        };
        match &self.credentials {
            None if self.role_without_token => {
                Err("VAULT_ROLE is set, but there is no OIDC token \
                to log in with: set VAULT_JWT or VAULT_JWT_FILE, or give a GitHub Actions job \
                permissions: id-token: write"
                    .into())
            }
            None => Err("no credentials: set VAULT_TOKEN, or VAULT_ROLE_ID and VAULT_SECRET_ID \
                (AppRole), or VAULT_ROLE with an OIDC token (JWT auth)"
                .into()),
            Some(Credentials::Token(token)) => {
                let answer = call(token).await?;
                match refused(&answer) {
                    true => Err(format!("VAULT_TOKEN was refused: {}", error(&answer))),
                    false => Ok(answer),
                }
            }
            Some(Credentials::AppRole { role_id, secret_id }) => {
                let log_in = async || {
                    let body = json!({ "role_id": role_id, "secret_id": secret_id });
                    self.log_in("approle", body).await
                };
                self.signed_in.call(log_in, call, refused).await
            }
            Some(Credentials::Jwt { role, oidc }) => {
                let log_in = async || {
                    let jwt = oidc.token(self.http()?).await?;
                    self.log_in("jwt", json!({ "role": role, "jwt": jwt })).await
                };
                self.signed_in.call(log_in, call, refused).await
            }
        }
    }

    /// Log in with `body` where `method` is mounted, for a token. It is not renewed: a run is
    /// short, and logs in again if it must.
    async fn log_in(&self, method: &str, body: Value) -> Result<String, String> {
        #[derive(Deserialize)]
        struct Login {
            auth: Auth,
        }
        #[derive(Deserialize)]
        struct Auth {
            client_token: String,
        }
        let mount = self.auth_mount.as_deref().unwrap_or(method);
        let path = [&["auth"], &split(mount)[..], &["login"]].concat();
        let answer = self.send(&self.request(&path, Some(&body))?).await?;
        if !answer.is_success() {
            return Err(error(&answer));
        }
        let token = answer.json::<Login>()?.auth.client_token;
        hide(&token);
        Ok(token)
    }

    fn request(&self, path: &[&str], body: Option<&Value>) -> Result<Request, String> {
        let address = self.address.as_deref().ok_or("no address: set VAULT_ADDR")?;
        let address = url(address, &[], &[]).map_err(|e| format!("VAULT_ADDR: {e}"))?;
        let url = url(&address, &[&["v1"], path].concat(), &[])?;
        let mut request = match body {
            Some(body) => {
                Request::post(url, body.to_string()).header("Content-Type", "application/json")
            }
            None => Request::get(url),
        };
        if let Some(namespace) = self.namespace() {
            request = request.header("X-Vault-Namespace", namespace);
        }
        Ok(request)
    }

    async fn send(&self, request: &Request) -> Result<Answer, String> {
        // 412: an Enterprise standby that has not caught up. 503: sealed, or no active node.
        let transient = |status| matches!(status, 412 | 429) || (status >= 500 && status != 501);
        self.http()?.send(request, |answer| transient(answer.status())).await
    }

    fn http(&self) -> Result<&Http, String> {
        if let Some(http) = self.http.get() {
            return Ok(http);
        }
        let http = match &self.authorities {
            Some(path) => std::fs::read(path)
                .map_err(|e| e.to_string())
                .and_then(|pem| Http::trusting(&pem))
                .map_err(|e| format!("VAULT_CACERT, {path}: {e}"))?,
            None => Http::new()?,
        };
        Ok(self.http.get_or_init(|| http))
    }
}

/// `path` in segments: a mount or a secret's path may have several.
pub(crate) fn split(path: &str) -> Vec<&str> {
    path.trim_matches('/').split('/').collect()
}

fn messages(answer: &Answer) -> Vec<String> {
    #[derive(Deserialize)]
    struct Errors {
        errors: Vec<String>,
    }
    answer.json::<Errors>().map(|e| e.errors).unwrap_or_default()
}

/// Whether the token was refused: Vault does not know it, or does not allow it this path. Vault
/// says which; OpenBao answers `permission denied` for both.
fn refused(answer: &Answer) -> bool {
    answer.status() == 403
}

/// An error for `answer`, with what Vault says about it.
pub(crate) fn error(answer: &Answer) -> String {
    answer.error(&messages(answer).join("; "))
}
