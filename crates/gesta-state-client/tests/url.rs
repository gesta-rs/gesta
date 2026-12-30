//! Exercise URL selection and the protocol over HTTP, with no resource providers.

use fake_http::{Reply, Server};
use gesta_iac::secrets::{Env, Secrets};
use gesta_iac::{
    Error, SelectedStore, StageAddress, StateStore, StoreBackend, StoreChoice, StoreError,
};
use gesta_state::PROTOCOL;
use gesta_state_client::{DurableStateStore, HttpTransport, STATE_TOKEN, UrlStore, open_url};
use serde_json::json;

const TOKEN: &str = "private-stage-token";

async fn secrets() -> Secrets {
    let source = Env::from_fn(|key| (key == STATE_TOKEN).then(|| TOKEN.into()));
    Secrets::prepare(vec![source.into()]).await.unwrap()
}

fn version() -> Reply {
    Reply::json(200, json!({"protocol": PROTOCOL}))
}

fn assert_private(text: &str, url: &str) {
    for sensitive in [TOKEN, url, "127.0.0.1", "private-account"] {
        assert!(!text.contains(sensitive), "leaked private state service details");
    }
}

#[tokio::test]
async fn registration_probes_before_the_first_authenticated_read() {
    let server = Server::start(|request| match request.path.as_str() {
        "/v1/version" if request.bearer().is_none() => version(),
        "/v1/s/web/prod/outputs" if request.bearer() == Some(TOKEN) => {
            Reply::text(200, "application/octet-stream", "opaque record")
        }
        _ => Reply::json(401, json!({})),
    });
    let selector = SelectedStore::new("unused").backend(UrlStore);
    let choice = selector.resolve(Some(server.url()), |_| Ok(None)).unwrap();
    assert!(server.seen().is_empty());
    selector.select(choice, &secrets().await).await.unwrap();
    let stage = StageAddress::in_default("web", "prod").unwrap();
    assert_eq!(selector.outputs(&stage).await.unwrap().unwrap(), b"opaque record");
    let seen = server.seen();
    assert_eq!(seen.len(), 2);
    assert!(seen[0].is("GET", "/v1/version"));
    assert!(seen[1].is("GET", "/v1/s/web/prod/outputs"));
}

#[tokio::test]
async fn missing_credentials_and_incompatible_services_leave_the_store_unselected() {
    let server = Server::start(|_| Reply::json(200, json!({"protocol": PROTOCOL + 1})));
    let selector = SelectedStore::new("unused").backend(UrlStore);
    let choice = StoreChoice::Url(server.url().into());
    let empty = Secrets::prepare(vec![]).await.unwrap();
    let error = selector.select(choice.clone(), &empty).await.unwrap_err().to_string();
    assert!(error.contains(STATE_TOKEN));
    assert_private(&error, server.url());
    assert!(server.seen().is_empty());
    let result = selector.select(choice, &secrets().await).await;
    assert!(
        matches!(result, Err(Error::Store(StoreError::Protocol { ours: PROTOCOL, theirs: Some(n) })) if n == PROTOCOL + 1)
    );
    assert!(selector.chosen().is_none());
    assert_eq!(server.seen().len(), 1);
}

#[tokio::test]
async fn a_missing_or_unreachable_url_never_suggests_initialising_a_store() {
    let server = Server::start(|_| Reply::json(404, json!({})));
    let secrets = secrets().await;
    let choice = StoreChoice::Url(server.url().into());
    let missing = open_url(server.url(), &secrets, &choice).await.unwrap_err();
    assert!(matches!(missing, Error::Choice(_)));
    server.down(true);
    let down = open_url(server.url(), &secrets, &choice).await.unwrap_err();
    assert!(matches!(down, Error::Store(StoreError::Io { .. })));
    for error in [missing, down] {
        let text = error.to_string();
        assert!(!text.contains("state init"));
        assert_private(&text, server.url());
    }
}

#[tokio::test]
async fn list_follows_the_cursor_and_propagates_inventory_failures_without_echoing_the_server() {
    for (failure, expected) in [("auth", 2), ("summary", 3), ("page", 4), ("none", 5)] {
        let server = Server::start(move |request| {
            if request.path == "/v1/version" {
                return version();
            }
            if request.bearer() != Some(TOKEN) || failure == "auth" {
                return Reply::json(401, json!({}));
            }
            let refused = || {
                Reply::json(
                    403,
                    json!({
                        "error": "forbidden", "message": format!("https://private-account.example/{TOKEN}")
                    }),
                )
            };
            let after = request.query.get("after").map(String::as_str);
            match (request.path.as_str(), after) {
                ("/v1/stages", None) => Reply::json(
                    200,
                    json!({
                        "stages": [{"stack":"web", "stage":"dev"}], "next":"web/dev"
                    }),
                ),
                ("/v1/s/web/dev/summary", _) if failure == "summary" => refused(),
                ("/v1/s/web/dev/summary", _) => Reply::json(200, json!({"rows": 0})),
                ("/v1/stages", Some("web/dev")) if failure == "page" => refused(),
                ("/v1/stages", Some("web/dev")) => Reply::json(
                    200,
                    json!({
                        "stages": [{"stack":"web", "stage":"prod"}]
                    }),
                ),
                ("/v1/s/web/prod/summary", _) => Reply::json(200, json!({"rows": 1})),
                _ => Reply::json(400, json!({})),
            }
        });
        let choice = StoreChoice::Url(server.url().into());
        let result = UrlStore.command(&choice, &secrets().await, &["list".into()]).await;
        match failure {
            "none" => result.unwrap(),
            "auth" => assert_eq!(result.unwrap_err(), StoreError::Unauthorized.to_string()),
            _ => {
                let error = result.unwrap_err();
                assert!(error.contains("403"));
                assert_private(&error, server.url());
            }
        }
        assert_eq!(server.seen().len(), expected);
    }
}

#[test]
fn debug_output_hides_the_service_and_its_token() {
    let url = "https://private-account.example";
    let transport = HttpTransport::new(url);
    let store = DurableStateStore::http(url, TOKEN);
    assert_private(&format!("{transport:?} {store:?}"), url);
}
