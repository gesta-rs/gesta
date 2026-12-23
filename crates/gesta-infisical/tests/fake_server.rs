//! The Infisical source against a fake Infisical server on localhost.

use fake_http::{Lost, Reply, Seen, Server};
use gesta_iac::secrets::SecretSource;
use gesta_infisical::Infisical;
use serde_json::{Value, json};

const PROJECT_ID: &str = "0b9e7d1c-4c1a-4f6e-9a57-2f9c0d1e3a4b";

/// A fake server answering each request with `answer(request, earlier requests)`.
fn serve(answer: impl Fn(&Seen, &[Seen]) -> (u16, Value) + Send + 'static) -> Server {
    let mut earlier = Vec::new();
    Server::start(move |request| {
        let (status, body) = answer(request, &earlier);
        earlier.push(request.clone());
        Reply::json(status, body)
    })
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
    let server = serve(|request, _| match request.is("GET", "/api/v4/secrets") {
        true => (200, listing()),
        false => (404, json!({})),
    });
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
    prepare(&mut source, &[("INFISICAL_TOKEN", "tok-1")]).await.unwrap();

    assert_eq!(get(&source, "API_KEY").as_deref(), Some("direct"));
    assert_eq!(get(&source, "SHARED").as_deref(), Some("from-import"));
    assert_eq!(get(&source, "DB_URL").as_deref(), Some("postgres://db"));
    assert_eq!(get(&source, "NOPE"), None);

    let seen = server.seen();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].header("authorization"), Some("Bearer tok-1"));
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
    let server = serve(|request, _| {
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
    let mut source = Infisical::new("bank", "prod").path("/app").recursive().api_url(server.url());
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
    serve(move |request, earlier| {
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
    let token = request.bearer().and_then(|token| token.strip_prefix('t'));
    token.and_then(|n| n.parse().ok()).unwrap_or(0)
}

const CLIENT: [(&str, &str); 2] =
    [("INFISICAL_CLIENT_ID", "cid"), ("INFISICAL_CLIENT_SECRET", "csecret-0123456789")];

#[tokio::test]
async fn universal_auth_logs_in_and_again_once_when_the_token_is_refused() {
    let server = universal(1);
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
    prepare(&mut source, &CLIENT).await.unwrap();
    assert_eq!(get(&source, "API_KEY").as_deref(), Some("direct"));

    let seen = server.seen();
    let steps: Vec<(&str, &str, Option<&str>)> = seen
        .iter()
        .map(|r| (r.method.as_str(), r.path.as_str(), r.header("authorization")))
        .collect();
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
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
    let error = prepare(&mut source, &CLIENT).await.unwrap_err();
    assert!(error.starts_with("Infisical "), "{error}");
    assert!(error.contains("401") && error.contains("Token expired"), "{error}");
    assert_eq!(server.seen().len(), 4);
}

#[tokio::test]
async fn a_refused_token_is_an_error_that_shows_no_credentials() {
    let token = "tok-secret-0123456789";
    let server = serve(move |_, _| rejected(&format!("invalid token {token}")));
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
    let error = prepare(&mut source, &[("INFISICAL_TOKEN", token)]).await.unwrap_err();
    assert!(error.contains("401") && error.contains("invalid token [redacted]"), "{error}");
    assert!(!error.contains("tok-secret"), "{error}");
    // A token cannot be renewed, so it is not retried.
    assert_eq!(server.seen().len(), 1);
}

#[tokio::test]
async fn missing_credentials_name_what_to_set_and_send_nothing() {
    let server = serve(|_, _| (200, listing()));
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
    let error = prepare(&mut source, &[("INFISICAL_CLIENT_ID", "cid")]).await.unwrap_err();
    assert!(
        error.contains("INFISICAL_TOKEN") && error.contains("INFISICAL_CLIENT_SECRET"),
        "{error}"
    );
    assert!(server.seen().is_empty());
}

#[tokio::test]
async fn the_api_url_can_come_from_the_sources_with_or_without_api() {
    let server = serve(|request, _| match request.is("GET", "/api/v4/secrets") {
        true => (200, listing()),
        false => (404, json!({})),
    });
    for url in
        [server.url().to_owned(), format!("{}/api", server.url()), format!("{}/api/", server.url())]
    {
        let mut source = Infisical::new(PROJECT_ID, "dev");
        prepare(&mut source, &[("INFISICAL_TOKEN", "tok-1"), ("INFISICAL_API_URL", &url)])
            .await
            .unwrap();
        assert_eq!(get(&source, "API_KEY").as_deref(), Some("direct"), "{url}");
    }
}

#[tokio::test]
async fn an_answer_that_is_not_the_expected_json_shows_no_values() {
    let server = serve(|_, _| {
        (200, json!({ "secrets": [{ "secretKey": "K", "secretValue": 4242424242_u64 }] }))
    });
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
    let error = prepare(&mut source, &[("INFISICAL_TOKEN", "tok-1")]).await.unwrap_err();
    assert!(error.contains("not the expected JSON"), "{error}");
    assert!(!error.contains("4242424242"), "{error}");
}

// ---- OIDC auth ----------------------------------------------------------------------------

const JWT: &str = "header.a-jwt-from-the-platform.signature";
const IDENTITY: (&str, &str) = ("INFISICAL_MACHINE_IDENTITY_ID", "an-identity-id");

/// A server whose identity trusts [`JWT`]. Its listing refuses the first `expired` tokens as
/// Infisical's server does, not as its docs say.
fn trusting(expired: usize) -> Server {
    serve(move |request, earlier| {
        let login = "/api/v1/auth/oidc-auth/login";
        if request.is("POST", login) {
            let body = request.json();
            let jwt = body["jwt"].as_str().unwrap_or_default();
            return match (body["identityId"] == "an-identity-id", jwt == JWT) {
                (false, _) => {
                    (404, json!({ "message": "Identity not found", "error": "NotFound" }))
                }
                (_, false) => rejected(&format!("Access denied: {jwt} has expired")),
                _ => {
                    let n = earlier.iter().filter(|r| r.is("POST", login)).count() + 1;
                    (200, json!({ "accessToken": format!("t{n}"), "expiresIn": 7200 }))
                }
            };
        }
        if token_number(request) > expired {
            return (200, listing());
        }
        let text = "Your token has expired. Please re-authenticate.";
        (403, json!({ "statusCode": 403, "message": text, "error": "TokenError" }))
    })
}

fn paths(server: &Server) -> Vec<String> {
    server.seen().iter().map(|r| r.path.trim_start_matches("/api/").to_owned()).collect()
}

const LOGIN: &str = "v1/auth/oidc-auth/login";
const LIST: &str = "v4/secrets";

#[tokio::test]
async fn an_identity_logs_in_with_the_platform_s_token_and_again_once() {
    let server = trusting(1);
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
    prepare(&mut source, &[IDENTITY, ("INFISICAL_JWT", JWT)]).await.unwrap();
    assert_eq!(get(&source, "API_KEY").as_deref(), Some("direct"));
    assert_eq!(paths(&server), [LOGIN, LIST, LOGIN, LIST]);
    assert_eq!(server.seen()[0].json(), json!({ "identityId": "an-identity-id", "jwt": JWT }));

    let server = trusting(9);
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
    let error = prepare(&mut source, &[IDENTITY, ("INFISICAL_JWT", JWT)]).await.unwrap_err();
    assert!(error.contains("403 Forbidden: Your token has expired"), "{error}");
    assert_eq!(server.seen().len(), 4);
}

#[tokio::test]
async fn github_s_token_is_asked_for_with_the_audience_given() {
    let github = Server::start(|_| Reply::json(200, json!({ "value": JWT })));
    let server = trusting(0);
    let vars = [
        IDENTITY,
        ("INFISICAL_OIDC_AUDIENCE", "https://infisical.example.com"),
        ("ACTIONS_ID_TOKEN_REQUEST_URL", github.url()),
        ("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "a-github-request-token"),
    ];
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
    prepare(&mut source, &vars).await.unwrap();
    assert_eq!(github.seen()[0].query["audience"], "https://infisical.example.com");
}

#[tokio::test]
async fn the_ways_to_sign_in_have_an_order() {
    let all = [&[("INFISICAL_TOKEN", "tok-1")][..], &CLIENT, &[IDENTITY, ("INFISICAL_JWT", JWT)]];
    let all = all.concat();
    for (vars, path) in [
        (&all[..], "/api/v4/secrets"),
        (&all[1..], "/api/v1/auth/universal-auth/login"),
        // Half of universal auth is not a way in.
        (&all[2..], "/api/v1/auth/oidc-auth/login"),
    ] {
        let server = serve(|_, _| (404, json!({ "message": "not here" })));
        let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
        prepare(&mut source, vars).await.unwrap_err();
        assert_eq!(server.seen()[0].path, path);
    }
}

#[tokio::test]
async fn a_rejected_identity_says_why_and_shows_no_token() {
    let server = trusting(0);
    let source = || Infisical::new(PROJECT_ID, "dev").api_url(server.url());
    let old = [IDENTITY, ("INFISICAL_JWT", "an.expired.jwt")];
    let error = prepare(&mut source(), &old).await.unwrap_err();
    assert!(error.contains("POST /api/v1/auth/oidc-auth/login answered 401"), "{error}");
    assert!(error.contains("Access denied: [redacted] has expired"), "{error}");
    let unknown = [("INFISICAL_MACHINE_IDENTITY_ID", "another"), ("INFISICAL_JWT", JWT)];
    let error = prepare(&mut source(), &unknown).await.unwrap_err();
    assert!(error.contains("404 Not Found: Identity not found"), "{error}");
    // A login that is rejected is not tried again: Infisical locks an identity out.
    assert_eq!(server.seen().len(), 2);
    let error = prepare(&mut source(), &[IDENTITY]).await.unwrap_err();
    assert!(error.contains("INFISICAL_JWT") && error.contains("id-token: write"), "{error}");
    assert_eq!(server.seen().len(), 2);
}

#[tokio::test]
async fn a_token_without_permission_does_not_log_in_again() {
    let server = serve(|request, _| match request.method.as_str() {
        "POST" => (200, json!({ "accessToken": "t1" })),
        _ => {
            (403, json!({ "message": "You are not allowed to read", "error": "PermissionDenied" }))
        }
    });
    let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
    let error = prepare(&mut source, &CLIENT).await.unwrap_err();
    assert!(error.contains("403 Forbidden: You are not allowed to read"), "{error}");
    assert_eq!(server.seen().len(), 2);
}

#[tokio::test]
async fn a_lost_answer_at_any_request_is_asked_for_again() {
    for n in 0..2 {
        for lost in [Lost::Before, Lost::After] {
            let server = trusting(0);
            server.lose(n, lost);
            let mut source = Infisical::new(PROJECT_ID, "dev").api_url(server.url());
            prepare(&mut source, &[IDENTITY, ("INFISICAL_JWT", JWT)]).await.unwrap();
            assert_eq!(server.seen().len(), 3, "{n} {lost:?}");
        }
    }
}

#[tokio::test]
async fn the_cli_s_name_for_the_address_works_after_gesta_s() {
    let (server, other) = (trusting(0), trusting(0));
    let vars = [IDENTITY, ("INFISICAL_JWT", JWT), ("INFISICAL_DOMAIN", server.url())];
    prepare(&mut Infisical::new(PROJECT_ID, "dev"), &vars).await.unwrap();
    let both = [&vars[..], &[("INFISICAL_API_URL", other.url())]].concat();
    prepare(&mut Infisical::new(PROJECT_ID, "dev"), &both).await.unwrap();
    assert_eq!((server.seen().len(), other.seen().len()), (2, 2));
}
