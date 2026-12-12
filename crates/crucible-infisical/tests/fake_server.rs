//! The Infisical source against a fake Infisical server on localhost.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use crucible_iac::secrets::SecretSource;
use crucible_infisical::Infisical;
use serde_json::{Value, json};

const PROJECT_ID: &str = "0b9e7d1c-4c1a-4f6e-9a57-2f9c0d1e3a4b";

/// A request the fake server received.
#[derive(Clone, Debug)]
struct Seen {
    method: String,
    path: String,
    query: BTreeMap<String, String>,
    auth: Option<String>,
    body: String,
}

impl Seen {
    fn is(&self, method: &str, path: &str) -> bool {
        self.method == method && self.path == path
    }
}

/// A fake server answering each request with `answer(request, earlier requests)`.
struct Server {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Server {
    fn start(answer: impl Fn(&Seen, &[Seen]) -> (u16, Value) + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let Some(request) = read_request(&mut stream) else { continue };
                let (status, body) = answer(&request, &log.lock().unwrap());
                log.lock().unwrap().push(request);
                let body = body.to_string();
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} Fake\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        Self { url, seen }
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

fn read_request(stream: &mut std::net::TcpStream) -> Option<Seen> {
    let mut reader = BufReader::new(stream.try_clone().ok()?);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();
    let (mut auth, mut length) = (None, 0);
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).ok()?;
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        let (name, value) = header.split_once(':')?;
        match name.to_ascii_lowercase().as_str() {
            "authorization" => auth = Some(value.trim().to_owned()),
            "content-length" => length = value.trim().parse().ok()?,
            _ => {}
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).ok()?;
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let query = query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .filter_map(|pair| pair.split_once('='))
        .map(|(k, v)| (decode(k), decode(v)))
        .collect();
    Some(Seen { method, path: path.to_owned(), query, auth, body: String::from_utf8(body).ok()? })
}

fn decode(text: &str) -> String {
    let mut bytes = Vec::new();
    let mut iter = text.bytes();
    while let Some(b) = iter.next() {
        match b {
            b'%' => {
                let hex: String =
                    [iter.next().unwrap(), iter.next().unwrap()].map(char::from).iter().collect();
                bytes.push(u8::from_str_radix(&hex, 16).unwrap());
            }
            b'+' => bytes.push(b' '),
            b => bytes.push(b),
        }
    }
    String::from_utf8(bytes).unwrap()
}

fn secret(key: &str, value: &str) -> Value {
    json!({
        "id": "s", "_id": "s", "workspace": PROJECT_ID, "environment": "dev", "version": 1,
        "type": "shared", "secretKey": key, "secretValue": value, "secretComment": "",
        "createdAt": "2026-12-12T00:00:00Z", "updatedAt": "2026-12-12T00:00:00Z",
        "secretValueHidden": false
    })
}

/// An environment with two direct secrets and an import, which `API_KEY` overrides.
fn listing() -> Value {
    json!({
        "secrets": [secret("API_KEY", "direct"), secret("DB_URL", "postgres://db")],
        "imports": [{
            "secretPath": "/shared", "environment": "dev", "folderId": "f",
            "secrets": [secret("API_KEY", "imported"), secret("SHARED", "from-import")]
        }]
    })
}

fn rejected(message: &str) -> (u16, Value) {
    (401, json!({ "reqId": "r", "statusCode": 401, "message": message, "error": "Unauthorized" }))
}

/// Prepare `source` with `credentials` as the sources before it.
async fn prepare(source: &mut Infisical, credentials: &[(&str, &str)]) -> Result<(), String> {
    let earlier =
        |key: &str| credentials.iter().find(|(k, _)| *k == key).map(|(_, v)| (*v).to_owned());
    source.prepare(&earlier).await.map_err(|e| e.to_string())
}

fn get(source: &Infisical, key: &str) -> Option<String> {
    source.get(key).unwrap()
}

#[tokio::test]
async fn a_token_downloads_the_environment_with_imports_under_direct_secrets() {
    let server = Server::start(|request, _| match request.is("GET", "/api/v4/secrets") {
        true => (200, listing()),
        false => (404, json!({})),
    });
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(&server.url);
    prepare(&mut source, &[("INFISICAL_TOKEN", "tok-1")]).await.unwrap();

    assert_eq!(get(&source, "API_KEY").as_deref(), Some("direct"));
    assert_eq!(get(&source, "SHARED").as_deref(), Some("from-import"));
    assert_eq!(get(&source, "DB_URL").as_deref(), Some("postgres://db"));
    assert_eq!(get(&source, "NOPE"), None);

    let seen = server.seen();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].auth.as_deref(), Some("Bearer tok-1"));
    let query: Vec<(&str, &str)> =
        seen[0].query.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    assert_eq!(
        query,
        [
            ("environment", "dev"),
            ("expandSecretReferences", "true"),
            ("includeImports", "true"),
            ("includePersonalOverrides", "true"),
            ("projectId", PROJECT_ID),
            ("recursive", "false"),
            ("secretPath", "/"),
            ("viewSecretValue", "true"),
        ]
    );
}

#[tokio::test]
async fn a_project_slug_is_resolved_to_its_id_and_a_folder_can_be_recursive() {
    let server = Server::start(|request, _| {
        if request.is("GET", "/api/v1/projects/slug/bank") {
            (200, json!({ "id": PROJECT_ID, "_id": PROJECT_ID, "slug": "bank", "name": "Bank" }))
        } else if request.is("GET", "/api/v4/secrets")
            && request.query.get("projectId").map(String::as_str) == Some(PROJECT_ID)
        {
            (200, json!({ "secrets": [secret("IN_APP", "yes")] }))
        } else {
            (400, json!({ "message": "bad request" }))
        }
    });
    let mut source = Infisical::new("bank", "prod").path("/app").recursive().api_url(&server.url);
    assert_eq!(source.describe(), "Infisical bank/prod:/app");
    prepare(&mut source, &[("INFISICAL_TOKEN", "tok-1")]).await.unwrap();
    assert_eq!(get(&source, "IN_APP").as_deref(), Some("yes"));

    let list = &server.seen()[1];
    assert_eq!(list.query["environment"], "prod");
    assert_eq!(list.query["secretPath"], "/app");
    assert_eq!(list.query["recursive"], "true");
}

/// A server whose universal-auth logins hand out `t1`, `t2`, … and whose listing answers 401 to
/// the first `expired` tokens it sees.
fn universal(expired: usize) -> Server {
    Server::start(move |request, earlier| {
        let logins = earlier.iter().filter(|r| r.is("POST", "/api/v1/auth/universal-auth/login"));
        if request.is("POST", "/api/v1/auth/universal-auth/login") {
            let token = format!("t{}", logins.count() + 1);
            (
                200,
                json!({ "accessToken": token, "expiresIn": 7200,
                          "accessTokenMaxTTL": 7200, "tokenType": "Bearer" }),
            )
        } else if token_number(request) > expired {
            (200, listing())
        } else {
            rejected("Token expired")
        }
    })
}

/// `n` for a request authorized with `Bearer tn`, else 0.
fn token_number(request: &Seen) -> usize {
    let token = request.auth.as_deref().and_then(|auth| auth.strip_prefix("Bearer t"));
    token.and_then(|n| n.parse().ok()).unwrap_or(0)
}

const CLIENT: [(&str, &str); 2] =
    [("INFISICAL_CLIENT_ID", "cid"), ("INFISICAL_CLIENT_SECRET", "csecret-0123456789")];

#[tokio::test]
async fn universal_auth_logs_in_and_again_once_when_the_token_is_refused() {
    let server = universal(1);
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(&server.url);
    prepare(&mut source, &CLIENT).await.unwrap();
    assert_eq!(get(&source, "API_KEY").as_deref(), Some("direct"));

    let seen = server.seen();
    let steps: Vec<(&str, &str, Option<&str>)> =
        seen.iter().map(|r| (r.method.as_str(), r.path.as_str(), r.auth.as_deref())).collect();
    assert_eq!(
        steps,
        [
            ("POST", "/api/v1/auth/universal-auth/login", None),
            ("GET", "/api/v4/secrets", Some("Bearer t1")),
            ("POST", "/api/v1/auth/universal-auth/login", None),
            ("GET", "/api/v4/secrets", Some("Bearer t2")),
        ]
    );
    let body: Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(body, json!({ "clientId": "cid", "clientSecret": "csecret-0123456789" }));
}

#[tokio::test]
async fn a_second_refusal_after_logging_in_again_is_an_error() {
    let server = universal(2);
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(&server.url);
    let error = prepare(&mut source, &CLIENT).await.unwrap_err();
    assert!(error.starts_with("Infisical "), "{error}");
    assert!(error.contains("401") && error.contains("Token expired"), "{error}");
    assert_eq!(server.seen().len(), 4);
}

#[tokio::test]
async fn a_refused_token_is_an_error_that_shows_no_credentials() {
    let token = "tok-secret-0123456789";
    let server = Server::start(move |_, _| rejected(&format!("invalid token {token}")));
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(&server.url);
    let error = prepare(&mut source, &[("INFISICAL_TOKEN", token)]).await.unwrap_err();
    assert!(error.contains("401") && error.contains("invalid token [redacted]"), "{error}");
    assert!(!error.contains("tok-secret"), "{error}");
    // A token cannot be renewed, so it is not retried.
    assert_eq!(server.seen().len(), 1);
}

#[tokio::test]
async fn missing_credentials_name_what_to_set_and_send_nothing() {
    let server = Server::start(|_, _| (200, listing()));
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(&server.url);
    let error = prepare(&mut source, &[("INFISICAL_CLIENT_ID", "cid")]).await.unwrap_err();
    assert!(
        error.contains("INFISICAL_TOKEN") && error.contains("INFISICAL_CLIENT_SECRET"),
        "{error}"
    );
    assert!(server.seen().is_empty());
}

#[tokio::test]
async fn the_api_url_can_come_from_the_sources_with_or_without_api() {
    let server = Server::start(|request, _| match request.is("GET", "/api/v4/secrets") {
        true => (200, listing()),
        false => (404, json!({})),
    });
    for url in [server.url.clone(), format!("{}/api", server.url), format!("{}/api/", server.url)] {
        let mut source = Infisical::new(PROJECT_ID, "dev");
        prepare(&mut source, &[("INFISICAL_TOKEN", "tok-1"), ("INFISICAL_API_URL", &url)])
            .await
            .unwrap();
        assert_eq!(get(&source, "API_KEY").as_deref(), Some("direct"), "{url}");
    }
}

#[tokio::test]
async fn an_answer_that_is_not_the_expected_json_shows_no_values() {
    let server = Server::start(|_, _| {
        (200, json!({ "secrets": [{ "secretKey": "K", "secretValue": 4242424242_u64 }] }))
    });
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(&server.url);
    let error = prepare(&mut source, &[("INFISICAL_TOKEN", "tok-1")]).await.unwrap_err();
    assert!(error.contains("not the expected JSON"), "{error}");
    assert!(!error.contains("4242424242"), "{error}");
}
