//! How a run signs in to Google, against a fake one. These tests are in the crate because only it
//! can replace the addresses a credentials file may name.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use fake_http::{Lost, Reply, Server};
use gesta_iac::secrets::redact;
use serde_json::{Value, json};

use super::support::{AUDIENCE, CLIENT_SECRET, Google, JWT, REFRESH, STATE, TOKEN};
use super::*;

/// A file removed with the test.
struct Temp(PathBuf);

impl Temp {
    fn new(text: &str) -> Self {
        static MADE: AtomicUsize = AtomicUsize::new(0);
        let n = MADE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("gesta-gcp-{}-{n}", std::process::id()));
        std::fs::write(&path, text).unwrap();
        Self(path)
    }

    fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// The fake's own addresses.
fn addresses(google: &Google) -> Addresses {
    let here = |url: &str| url.starts_with("http://127.0.0.1:");
    let refresh = format!("{}/token", google.server.url());
    Addresses { refresh, sts: here, impersonation: here }
}

/// Encrypt something: the shortest thing that needs a token.
async fn ask(google: &Google, vars: &[(&str, &str)], at: Addresses) -> Result<(), String> {
    let mut credentials = Credentials { addresses: at, ..Credentials::default() };
    credentials.read(&|key| vars.iter().find(|(k, _)| *k == key).map(|(_, v)| (*v).to_owned()));
    let url = format!("{}/v1/{STATE}:encrypt", google.server.url());
    let http = Http::new()?;
    let make = |token: &Token| token.sign(Request::post(url.clone(), "{}").named("the test"));
    let answer = credentials.call(&http, make).await?;
    if answer.is_success() { Ok(()) } else { Err(error(&answer)) }
}

async fn with_file(google: &Google, file: &Value) -> Result<(), String> {
    let file = Temp::new(&file.to_string());
    ask(google, &[(FILE, file.path())], addresses(google)).await
}

fn user() -> Value {
    json!({
        "type": "authorized_user", "client_id": "a-client-id", "client_secret": CLIENT_SECRET,
        "refresh_token": REFRESH, "quota_project_id": "acme-quota", "universe_domain": "x",
    })
}

fn external(google: &Google, source: Value) -> Value {
    json!({
        "type": "external_account", "audience": AUDIENCE,
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "token_url": format!("{}/v1/token", google.server.url()), "credential_source": source,
    })
}

fn impersonating(google: &Google, file: &Value) -> Value {
    let account = "v1/projects/-/serviceAccounts/deploys@acme.iam.gserviceaccount.com";
    let url = format!("{}/{account}:generateAccessToken", google.server.url());
    let mut file = file.clone();
    file["service_account_impersonation_url"] = url.into();
    file
}

#[tokio::test]
async fn a_token_given_to_the_run_comes_before_a_file() {
    let google = Google::start();
    let file = Temp::new(&user().to_string());
    let vars = [(TOKEN_VAR, TOKEN), (FILE, file.path())];
    ask(&google, &vars, addresses(&google)).await.unwrap();
    assert_eq!(google.server.seen()[0].header("x-goog-user-project"), None);
    assert_eq!(google.take_calls(), ["encrypt"]);
    ask(&google, &vars[1..], addresses(&google)).await.unwrap();
    assert_eq!(google.server.seen()[1].header("x-goog-user-project"), Some("acme-quota"));
    assert_eq!(google.take_calls(), ["token", "encrypt"]);
}

const TOKEN_VAR: &str = super::TOKEN;

#[tokio::test]
async fn an_oidc_token_from_a_file_or_a_url_is_traded_for_google_s() {
    let google = Google::start();
    let token = Temp::new(&format!("{JWT}\n"));
    let in_file = external(&google, json!({ "file": token.path() }));
    with_file(&google, &in_file).await.unwrap();
    assert_eq!(google.take_calls(), ["token", "encrypt"]);
    with_file(&google, &impersonating(&google, &in_file)).await.unwrap();
    assert_eq!(google.take_calls(), ["token", "generateAccessToken", "encrypt"]);

    // What google-github-actions/auth writes.
    let github = Server::start(|_| Reply::json(200, json!({ "value": JWT, "count": 1 })));
    let source = json!({
        "url": format!("{}/oidc?audience=x", github.url()),
        "headers": { "Authorization": "Bearer a-github-request-token" },
        "format": { "type": "json", "subject_token_field_name": "value" },
    });
    with_file(&google, &external(&google, source)).await.unwrap();
    assert_eq!(github.seen()[0].bearer(), Some("a-github-request-token"));

    let secrets = [TOKEN, REFRESH, CLIENT_SECRET, JWT, "a-github-request-token"];
    with_file(&google, &user()).await.unwrap();
    let _ = ask(&google, &[(TOKEN_VAR, TOKEN)], addresses(&google)).await;
    for secret in secrets {
        assert_eq!(redact(secret), "[redacted]");
    }
}

#[tokio::test]
async fn an_expired_token_is_replaced_once() {
    let token = Temp::new(JWT);
    let google = Google::start();
    for file in [user(), external(&google, json!({ "file": token.path() }))] {
        google.account().expired = 1;
        with_file(&google, &file).await.unwrap();
        assert_eq!(google.take_calls(), ["token", "encrypt", "token", "encrypt"]);
        google.account().expired = 2;
        let error = with_file(&google, &file).await.unwrap_err();
        assert!(error.contains("401 Unauthorized: UNAUTHENTICATED"), "{error}");
        assert_eq!(google.take_calls().len(), 4);
    }
}

#[tokio::test]
async fn a_lost_answer_at_any_step_is_asked_for_again() {
    let token = Temp::new(JWT);
    for n in 0..3 {
        for lost in [Lost::Before, Lost::After] {
            let google = Google::start();
            let file = external(&google, json!({ "file": token.path() }));
            google.server.lose(n, lost);
            with_file(&google, &impersonating(&google, &file)).await.unwrap();
            assert_eq!(google.take_calls().len(), 4, "{n} {lost:?}");
        }
    }
}

#[tokio::test]
async fn a_refused_credential_says_why_and_is_not_shown() {
    let google = Google::start();
    let error = ask(&google, &[(TOKEN_VAR, "ya29.an-expired-token")], addresses(&google)).await;
    let error = error.unwrap_err();
    assert!(error.contains("GOOGLE_OAUTH_ACCESS_TOKEN was refused: the test answered"), "{error}");
    assert!(!error.contains("ya29"), "{error}");

    let mut revoked = user();
    revoked["refresh_token"] = "1//a-revoked-refresh-token".into();
    let error = with_file(&google, &revoked).await.unwrap_err();
    assert!(error.contains("invalid_grant: Token has been expired or revoked."), "{error}");
    assert!(error.contains("gcloud auth application-default login"), "{error}");
    assert!(!error.contains("revoked-refresh"), "{error}");

    let old = Temp::new("an.expired.jwt");
    let file = external(&google, json!({ "file": old.path() }));
    let error = with_file(&google, &file).await.unwrap_err();
    assert!(error.contains("The subject token [redacted] is expired"), "{error}");
}

#[tokio::test]
async fn a_file_cannot_send_a_token_to_another_host() {
    let google = Google::start();
    let token = Temp::new(JWT);
    let good = external(&google, json!({ "file": token.path() }));
    // With Google's own addresses, the fake's are another host.
    let stolen = Temp::new(&good.to_string());
    let error = ask(&google, &[(FILE, stolen.path())], Addresses::default()).await.unwrap_err();
    assert!(error.contains("its token_url is not Google's"), "{error}");
    let mut half = impersonating(&google, &good);
    half["token_url"] = "https://sts.googleapis.com/v1/token".into();
    let half = Temp::new(&half.to_string());
    let error = ask(&google, &[(FILE, half.path())], Addresses::default()).await.unwrap_err();
    assert!(error.contains("its service_account_impersonation_url is not Google's"), "{error}");
    assert!(google.take_calls().is_empty(), "a request went out before the hosts were checked");

    let sts = Addresses::default().sts;
    assert!(sts("https://sts.googleapis.com/v1/token"));
    assert!(sts("https://sts.europe-west1.rep.googleapis.com/v1/token"));
    for bad in [
        "http://sts.googleapis.com/v1/token",
        "https://sts.googleapis.com.evil.example/v1/token",
        "https://sts.googleapis.com@evil.example/v1/token",
        "https://sts.googleapis.com:8443/v1/token",
        "https://evil.example/sts.googleapis.com",
        "https://evil.example?https://sts.googleapis.com",
        "https://sts.a.b.rep.googleapis.com/v1/token",
        "https://sts..rep.googleapis.com/v1/token",
        "https://sts.googleapis.com\\@evil.example/",
        "https://storage.googleapis.com/v1/token",
    ] {
        assert!(!sts(bad), "{bad}");
        assert!(!(Addresses::default().impersonation)(bad), "{bad}");
    }
    let iam = "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/a:x";
    assert!((Addresses::default().impersonation)(iam));
}

#[tokio::test]
async fn a_file_that_cannot_be_used_says_why_and_is_not_quoted() {
    let google = Google::start();
    let key = json!({ "type": "service_account", "private_key": "a-private-key" });
    let aws = json!({ "environment_id": "aws1" });
    for (file, why) in [
        (key, "it is a service account's key"),
        (json!({ "type": "impersonated_service_account" }), "only authorized_user and"),
        (json!({ "type": "authorized_user", "refresh_token": 42_4242 }), "not a Google"),
        (json!("a-private-key"), "it is not a Google credentials file"),
        (external(&google, aws), "neither a file nor a url"),
        (external(&google, json!({ "file": "/nowhere/token" })), "cannot read /nowhere/token"),
    ] {
        let error = with_file(&google, &file).await.unwrap_err();
        assert!(error.starts_with("GOOGLE_APPLICATION_CREDENTIALS, "), "{error}");
        assert!(error.contains(why), "{error}");
        assert!(!error.contains("a-private-key") && !error.contains("424242"), "{error}");
    }
    assert!(!Path::new("/nowhere").exists());
    let error = ask(&google, &[], addresses(&google)).await.unwrap_err();
    assert!(error.contains(TOKEN_VAR) && error.contains(FILE), "{error}");
    assert!(google.take_calls().is_empty());
}
