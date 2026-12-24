//! Access tokens: one given to the run, or one a credentials file is traded for.

use std::collections::BTreeMap;

use gesta_iac::http::{Answer, Http, Request, SignIn, form};
use gesta_iac::secrets::{hide, setting};
use serde::Deserialize;
use serde_json::{Value, json};

/// Looks a variable up in the run's secret sources.
pub(crate) type Lookup<'a> = dyn Fn(&str) -> Option<String> + 'a;

const TOKEN: &str = "GOOGLE_OAUTH_ACCESS_TOKEN";
const FILE: &str = "GOOGLE_APPLICATION_CREDENTIALS";
/// Security Token Service takes no narrower scope.
const ALL_SCOPES: &str = "https://www.googleapis.com/auth/cloud-platform";
const KMS_SCOPE: &str = "https://www.googleapis.com/auth/cloudkms";

/// Where a file's credentials may be sent.
pub(crate) struct Addresses {
    /// Where an `authorized_user` file's refresh token is traded.
    pub refresh: String,
    /// Whether a URL is Security Token Service's.
    pub sts: fn(&str) -> bool,
    /// Whether a URL is the IAM Credentials API's.
    pub impersonation: fn(&str) -> bool,
}

impl Default for Addresses {
    fn default() -> Self {
        Self {
            refresh: "https://oauth2.googleapis.com/token".into(),
            sts: is_sts,
            impersonation: |url| host(url) == Some("iamcredentials.googleapis.com"),
        }
    }
}

/// The host of an https URL that names no port and no user.
fn host(url: &str) -> Option<&str> {
    let rest = url.strip_prefix("https://")?;
    let host = rest.split(['/', '?', '#']).next()?;
    let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.';
    host.bytes().all(plain).then_some(host)
}

/// `sts.googleapis.com`, or `sts.{location}.rep.googleapis.com`.
fn is_sts(url: &str) -> bool {
    let Some(host) = host(url) else { return false };
    let location = host.strip_prefix("sts.").and_then(|h| h.strip_suffix(".rep.googleapis.com"));
    host == "sts.googleapis.com" || location.is_some_and(|l| !l.is_empty() && !l.contains('.'))
}

/// How this run signs in to Google.
#[derive(Default)]
pub(crate) struct Credentials {
    found: Option<Found>,
    pub addresses: Addresses,
    signed_in: SignIn<Token>,
}

enum Found {
    /// A token given to the run, which cannot get another.
    Token(Token),
    /// The path of a credentials file.
    File(String),
}

/// An access token.
#[derive(Clone)]
pub(crate) struct Token {
    text: String,
    /// The project a person's requests are counted against.
    quota_project: Option<String>,
}

impl Token {
    fn new(text: String) -> Self {
        hide(&text);
        Self { text, quota_project: None }
    }

    /// Sign `request` with it.
    pub fn sign(&self, request: Request) -> Request {
        let request = request.bearer(&self.text);
        match &self.quota_project {
            Some(project) => request.header("x-goog-user-project", project),
            None => request,
        }
    }
}

/// A credentials file.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum File {
    AuthorizedUser {
        client_id: String,
        client_secret: String,
        refresh_token: String,
        quota_project_id: Option<String>,
    },
    ExternalAccount(External),
    ServiceAccount {},
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct External {
    audience: String,
    subject_token_type: String,
    token_url: String,
    credential_source: TokenSource,
    service_account_impersonation_url: Option<String>,
}

/// Where the platform's OIDC token is.
#[derive(Deserialize)]
struct TokenSource {
    file: Option<String>,
    url: Option<String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    format: Format,
}

#[derive(Default, Deserialize)]
struct Format {
    /// `text`, the default, or `json`.
    #[serde(rename = "type")]
    kind: Option<String>,
    /// The member that holds the token, in JSON.
    subject_token_field_name: Option<String>,
}

impl Credentials {
    /// Read the variables, and nothing else.
    pub fn read(&mut self, secrets: &Lookup<'_>) {
        let token = secrets(TOKEN).map(|token| Found::Token(Token::new(token)));
        self.found = token.or_else(|| setting(secrets, FILE).map(Found::File));
    }

    /// Send the request `make` signs with a token. One the run signed in for is replaced once if
    /// it is refused.
    pub async fn call(
        &self,
        http: &Http,
        make: impl Fn(&Token) -> Request,
    ) -> Result<Answer, String> {
        let call = async |token: &Token| http.send(&make(token), transient).await;
        let refused = |answer: &Answer| answer.status() == 401;
        match &self.found {
            None => Err(format!(
                "no credentials: set {TOKEN}, or {FILE} to the path of a credentials file"
            )),
            Some(Found::Token(token)) => {
                let answer = call(token).await?;
                match refused(&answer) {
                    true => Err(format!("{TOKEN} was refused: {}", error(&answer))),
                    false => Ok(answer),
                }
            }
            Some(Found::File(path)) => {
                let sign_in = async || {
                    let token = self.trade(http, path).await;
                    token.map_err(|why| format!("{FILE}, {path}: {why}"))
                };
                self.signed_in.call(sign_in, call, refused).await
            }
        }
    }

    /// Trade the credentials file at `path` for a token.
    async fn trade(&self, http: &Http, path: &str) -> Result<Token, String> {
        let text = std::fs::read(path).map_err(|e| e.to_string())?;
        // serde's own text can quote the file, and the file holds secrets.
        let file = serde_json::from_slice(&text)
            .map_err(|_| "it is not a Google credentials file this version reads")?;
        match file {
            File::AuthorizedUser { client_id, client_secret, refresh_token, quota_project_id } => {
                hide(&client_secret);
                hide(&refresh_token);
                let form = form(&[
                    ("grant_type", "refresh_token"),
                    ("client_id", &client_id),
                    ("client_secret", &client_secret),
                    ("refresh_token", &refresh_token),
                ]);
                let token =
                    ask_token(http, &self.addresses.refresh, form).await.map_err(|why| {
                        format!("{why}; sign in again with gcloud auth application-default login")
                    })?;
                Ok(Token { quota_project: quota_project_id, ..token })
            }
            File::ExternalAccount(external) => self.federate(http, &external).await,
            File::ServiceAccount {} => Err("it is a service account's key, which gesta does not \
                read: use workload identity federation, or gcloud auth application-default login \
                --impersonate-service-account"
                .into()),
            File::Other => Err("only authorized_user and external_account files are read".into()),
        }
    }

    /// Workload identity federation: the platform's OIDC token for Google's, and that for a
    /// service account's when the file names one.
    async fn federate(&self, http: &Http, external: &External) -> Result<Token, String> {
        // Before anything is sent: a file from elsewhere could name an address of its own.
        if !(self.addresses.sts)(&external.token_url) {
            return Err("its token_url is not Google's Security Token Service".into());
        }
        let impersonation = external.service_account_impersonation_url.as_deref();
        if impersonation.is_some_and(|url| !(self.addresses.impersonation)(url)) {
            return Err(
                "its service_account_impersonation_url is not Google's IAM Credentials API".into(),
            );
        }
        let subject = external.credential_source.token(http).await?;
        let form = form(&[
            ("grant_type", "urn:ietf:params:oauth:grant-type:token-exchange"),
            ("requested_token_type", "urn:ietf:params:oauth:token-type:access_token"),
            ("audience", &external.audience),
            ("scope", ALL_SCOPES),
            ("subject_token_type", &external.subject_token_type),
            ("subject_token", &subject),
        ]);
        let federated = ask_token(http, &external.token_url, form).await?;
        let Some(url) = impersonation else { return Ok(federated) };

        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Impersonated {
            access_token: String,
        }
        let body = json!({ "scope": [KMS_SCOPE], "lifetime": "3600s" }).to_string();
        let request = Request::post(url, body)
            .named("generateAccessToken")
            .header("content-type", "application/json");
        let answer = http.send(&federated.sign(request), transient).await?;
        match answer.is_success() {
            true => Ok(Token::new(answer.json::<Impersonated>()?.access_token)),
            false => Err(error(&answer)),
        }
    }
}

impl TokenSource {
    /// The platform's OIDC token now: it lasts minutes, so it is read again each time.
    async fn token(&self, http: &Http) -> Result<String, String> {
        let text = match (&self.file, &self.url) {
            (Some(file), _) => std::fs::read_to_string(file)
                .map_err(|e| format!("cannot read {file}, its credential_source: {e}"))?,
            (None, Some(url)) => {
                let mut request = Request::get(url).named("its credential_source");
                for (name, value) in &self.headers {
                    hide(value);
                    // `Bearer x`: a service quotes the token without the scheme.
                    value.split_once(' ').iter().for_each(|(_, token)| hide(token));
                    request = request.header(name, value);
                }
                let answer = http.send(&request, transient).await?;
                let text = String::from_utf8_lossy(answer.body()).into_owned();
                if !answer.is_success() {
                    return Err(answer.error(&text));
                }
                text
            }
            (None, None) => {
                return Err("its credential_source is neither a file nor a url".into());
            }
        };
        let token = if self.format.kind.as_deref() == Some("json") {
            let field = self.format.subject_token_field_name.as_deref().unwrap_or_default();
            let body: Value = serde_json::from_str(&text).unwrap_or_default();
            let token = body.get(field).and_then(Value::as_str).map(str::to_owned);
            token.ok_or_else(|| format!("its credential_source answered no {field:?}"))?
        } else {
            text
        };
        let token = token.trim().to_owned();
        if token.is_empty() {
            return Err("its credential_source holds an empty token".into());
        }
        hide(&token);
        Ok(token)
    }
}

/// Post an OAuth `form` to `url` for an access token.
async fn ask_token(http: &Http, url: &str, form: String) -> Result<Token, String> {
    #[derive(Deserialize)]
    struct Granted {
        access_token: String,
    }
    let request = Request::post(url, form)
        .named("Google's token endpoint")
        .header("content-type", "application/x-www-form-urlencoded");
    let answer = http.send(&request, transient).await?;
    match answer.is_success() {
        true => Ok(Token::new(answer.json::<Granted>()?.access_token)),
        false => Err(error(&answer)),
    }
}

fn transient(answer: &Answer) -> bool {
    answer.status() == 429 || answer.status() >= 500
}

/// An error for `answer`, with what Google says: `{"error": {"status", "message"}}` from an API,
/// `{"error", "error_description"}` from a token endpoint.
pub(crate) fn error(answer: &Answer) -> String {
    let body: Value = answer.json().unwrap_or_default();
    let text = |value: Option<&Value>| value.and_then(Value::as_str).unwrap_or_default().to_owned();
    let error = body.get("error");
    let (kind, message) = match error {
        Some(Value::Object(error)) => (text(error.get("status")), text(error.get("message"))),
        _ => (text(error), text(body.get("error_description"))),
    };
    answer.error(format!("{kind}: {message}").trim_matches([':', ' ']))
}

#[cfg(test)]
#[path = "../tests/support/mod.rs"]
mod support;

#[cfg(test)]
mod tests;
