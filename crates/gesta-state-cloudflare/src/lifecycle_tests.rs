use std::sync::{Arc, Mutex};

use futures_util::future::LocalBoxFuture;
use gesta_iac::StateStore;
use gesta_iac::secrets::DotEnv;
use gesta_iac_cloudflare::Module;
use gesta_state::http::{Request, Response};
use gesta_state::server::Server;
use gesta_state_client::{Connect, StateTransport};
use pollster::FutureExt as _;

use super::support::{Script, When, World};
use super::*;

fn bundle() -> Bundle {
    Bundle {
        main_module: "index.js".into(),
        modules: vec![Module::text(
            "index.js",
            "export class StateStage {} export class StateIndex {}",
        )],
        exports: vec!["StateStage".into(), "StateIndex".into()],
    }
}

#[test]
fn init_reuses_the_saved_token_and_namespaces_after_an_interrupted_upload() {
    for when in [When::Before, When::After] {
        let world = World::default();
        let api = world.api();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.env");
        let sources =
            || Secrets::prepare(vec![DotEnv::file(&path).optional().into()]).block_on().unwrap();
        let token = init_token(&sources(), Some(&path)).unwrap();
        world.cloud.fail_on("POST /workers/workers/gesta-state/versions", when);
        let error = install(&api, bundle(), None, &token, Some(&path), 30).block_on().unwrap_err();
        assert!(!error.contains(&token));
        let original = world.cloud.scripts.borrow()[STATE_SCRIPT].clone();
        assert_eq!(original.version.is_some(), when == When::After);
        let namespaces = || CLASSES.map(|(_, class)| world.cloud.namespace_of(STATE_SCRIPT, class));
        let before = namespaces();
        let retry = sources();
        assert!(init_token(&retry, Some(&path)).unwrap_err().contains("already hold"));
        let saved = init_token(&retry, None).unwrap();
        assert_eq!(saved, token);
        install(&api, bundle(), None, &saved, None, 30).block_on().unwrap();
        let scripts = world.cloud.scripts.borrow();
        let deployed = &scripts[STATE_SCRIPT];
        assert_eq!(deployed.id, original.id);
        assert!(deployed.bindings.iter().any(|b| b["name"] == STATE_TOKEN && b["text"] == token));
        if when == When::After {
            assert!(before.iter().all(Option::is_some));
            assert_eq!(namespaces(), before);
        }
    }
}

#[derive(Clone)]
struct Propagating {
    server: Arc<Mutex<Server>>,
    inventory: Arc<Mutex<std::collections::VecDeque<u16>>>,
}

impl StateTransport for Propagating {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        Box::pin(async move {
            if request.path == "/v1/stages"
                && let Some(status) = self.inventory.lock().unwrap().pop_front()
            {
                return Ok(Response::json(status, &serde_json::json!({})));
            }
            Ok(self.server.lock().unwrap().serve(request))
        })
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

fn propagating(statuses: impl IntoIterator<Item = u16>) -> DurableStateStore {
    let transport = Propagating {
        server: Arc::new(Mutex::new(Server::new("inventory-token"))),
        inventory: Arc::new(Mutex::new(statuses.into_iter().collect())),
    };
    DurableStateStore::new(
        transport.clone(),
        Arc::new(move || Box::new(transport.clone())),
        "inventory-token",
    )
}

#[tokio::test(start_paused = true)]
async fn init_waits_for_inventory_after_the_version_route_answers() {
    let choice = StoreChoice::named(SCHEME, None);
    let start = tokio::time::Instant::now();
    wait_until_ready(&propagating([404, 404]), &choice).await.unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(4));
    assert!(stage_summaries(&propagating([404])).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn init_bounds_missing_inventory_but_fails_fast_on_refusal_or_corruption() {
    let choice = StoreChoice::named(SCHEME, None);
    let start = tokio::time::Instant::now();
    for status in [401, 200] {
        let error = wait_until_ready(&propagating([status]), &choice).await.unwrap_err();
        assert!(!error.contains("inventory-token"));
        assert_eq!(start.elapsed(), Duration::ZERO);
    }
    let store = propagating([404; 100]);
    let error = wait_until_ready(&store, &choice).await.unwrap_err();
    assert!(error.contains("/v1/stages") && error.contains("404"), "{error}");
    assert_eq!(start.elapsed(), ANSWER_WITHIN);
}

// Cap the index at one stage per page so the last page needs a real cursor.
#[derive(Clone)]
struct Paged {
    server: Arc<Mutex<Server>>,
    fail_next: bool,
}

impl StateTransport for Paged {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        Box::pin(async move {
            let server = self.server.lock().unwrap();
            if request.path != "/v1/stages" {
                return Ok(server.serve(request));
            }
            if self.fail_next && request.query_value("after").is_some() {
                return Ok(Response::json(401, &serde_json::json!({})));
            }
            let mut page = request.clone();
            page.query.retain(|(key, _)| key != "limit");
            Ok(server.serve(&page.query("limit", 1)))
        })
    }

    fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

impl Paged {
    fn client(self) -> DurableStateStore {
        let transport = self.clone();
        let connect: Connect = Arc::new(move || Box::new(transport.clone()));
        DurableStateStore::new(self, connect, "inventory-token")
    }
}

#[test]
fn destroy_yes_requires_a_complete_empty_inventory_and_the_same_worker() {
    let world = World::default();
    let scripts = WorkerScripts { api: world.api() };
    let original = Script::outside(&["gesta", "gesta:stack:gesta", "gesta:stage:state"]);
    let replace = |script| {
        world.cloud.scripts.borrow_mut().insert(STATE_SCRIPT.into(), script);
    };
    replace(original.clone());
    let owned = || scripts.owned(STATE_SCRIPT, STACK, STAGE, RESOURCE).block_on().unwrap().unwrap();
    let server = Arc::new(Mutex::new(Server::new("inventory-token")));
    let store = Paged { server: server.clone(), fail_next: false }.client();
    let last = StageAddress::in_default("z", "prod").unwrap();
    for stage in [&StageAddress::in_default("a", "dev").unwrap(), &last] {
        let lock = store.lock(stage, "seed").block_on().unwrap();
        if stage == &last {
            store.put(stage, "db", b"row").block_on().unwrap();
        }
        lock.close().block_on().unwrap();
    }
    let failed = Paged { server, fail_next: true }.client();
    let error = destroy(owned(), &failed, STATE_SCRIPT, true).block_on().unwrap_err();
    assert_eq!(error, gesta_iac::StoreError::Unauthorized.to_string());
    let error = destroy(owned(), &store, STATE_SCRIPT, true).block_on().unwrap_err();
    assert!(error.contains("default/z/prod (1 row)"), "{error}");
    assert_eq!(world.cloud.scripts.borrow()[STATE_SCRIPT], original);

    let lock = store.lock(&last, "teardown").block_on().unwrap();
    store.delete(&last, "db").block_on().unwrap();
    lock.close().block_on().unwrap();
    let worker = owned();
    let mut replacement = original.clone();
    replacement.id = "replacement".into();
    replace(replacement.clone());
    let error = destroy(worker, &store, STATE_SCRIPT, true).block_on().unwrap_err();
    assert!(error.contains("replaced"), "{error}");
    assert_eq!(world.cloud.scripts.borrow()[STATE_SCRIPT], replacement);
    let worker = owned();
    replacement.tags.clear();
    replace(replacement.clone());
    let error = destroy(worker, &store, STATE_SCRIPT, true).block_on().unwrap_err();
    assert!(error.contains("not owned"), "{error}");
    assert_eq!(world.cloud.scripts.borrow()[STATE_SCRIPT], replacement);

    replace(original);
    destroy(owned(), &store, STATE_SCRIPT, true).block_on().unwrap();
    assert!(!world.cloud.scripts.borrow().contains_key(STATE_SCRIPT));
}
