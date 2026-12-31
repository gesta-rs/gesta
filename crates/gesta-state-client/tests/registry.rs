use std::cell::{Cell, RefCell};
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;

use futures_util::future::LocalBoxFuture;
use gesta_iac::StoreChoice;
use gesta_iac::identity::{OperationId, StageAddress};
use gesta_iac::registry::intent::{Intent, Reply, Request as Mutation};
use gesta_iac::registry::{CreateProject, Error as Refusal, Initialize, Register};
use gesta_iac::secrets::{Env, Secrets};
use gesta_state::http::{Method, PROTOCOL_HEADER, Request, Response};
use gesta_state::server::Server;
use gesta_state_client::registry::{Error, RegistryClient};
use gesta_state_client::{STATE_TOKEN, StateTransport, UrlStore};
use serde_json::json;

const TOKEN: &str = "private-registry-token";
const URL: &str = "https://private-account.example";

fn id<T: std::str::FromStr>(n: u32) -> T {
    format!("{n:032x}").parse().ok().unwrap()
}

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        let unique = OperationId::candidate().unwrap();
        let path = std::env::temp_dir().join(format!("registry-{unique}"));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn prepare(&self, name: &str, request: Mutation) -> Intent {
        Intent::prepare(self.0.join(name), request).unwrap()
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn init() -> Mutation {
    Mutation::Initialize(Initialize { request: id(20), store: id(1), default_project: id(2) })
}

#[derive(Clone)]
struct Connection {
    server: Rc<Server>,
    writes: Rc<RefCell<Vec<Request>>>,
    lose: Rc<Cell<bool>>,
}

impl Connection {
    fn new() -> Self {
        let server = Server::new_v2(TOKEN);
        server.set_now(1000);
        Self { server: Rc::new(server), writes: Rc::default(), lose: Rc::default() }
    }
}

impl StateTransport for Connection {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        Box::pin(async move {
            if request.path == "/v2/version" {
                assert!(request.headers.is_empty());
            } else {
                assert!(request.path.starts_with("/v2/"));
                assert_eq!(request.header_value(PROTOCOL_HEADER), Some("2"));
                assert!(request.header_value("authorization").is_some());
            }
            let response = self.server.serve(request);
            if request.method == Method::Post {
                self.writes.borrow_mut().push(request.clone());
                if self.lose.get() {
                    return Err(format!("{TOKEN} {URL}"));
                }
            }
            Ok(response)
        })
    }

    fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

#[tokio::test]
async fn bootstrap_requires_authentication_and_exact_durable_retries() {
    let connection = Connection::new();
    let open = |token, expected| RegistryClient::connect(connection.clone(), token, expected);
    assert_eq!(open("wrong", None).await.unwrap_err(), Error::Credentials);
    assert_eq!(open(TOKEN, Some(id(1))).await.unwrap_err(), Error::Registry(Refusal::PinMismatch));
    let client = open(TOKEN, None).await.unwrap();
    assert_eq!(client.discover().await, Err(Error::Registry(Refusal::Uninitialized)));
    let dir = Directory::new();
    connection.lose.set(true);
    let error = client.send(dir.prepare("init", init())).await.unwrap_err();
    assert_eq!(error, Error::Unavailable);
    let diagnostic = format!("{client:?} {error} {error:?}");
    assert!(!diagnostic.contains(TOKEN) && !diagnostic.contains(URL));
    drop(client);
    connection.lose.set(false);
    let client = open(TOKEN, Some(id(1))).await.unwrap();
    let intent = Intent::reopen(dir.0.join("init")).unwrap();
    let reply = client.send(intent).await.unwrap();
    assert_eq!(reply, Reply::Initialized(client.discover().await.unwrap()));
    {
        let writes = connection.writes.borrow();
        assert!(writes.len() > 2);
        assert!(writes.iter().all(|r| r == &writes[0]));
    }
    let wrong =
        Mutation::Initialize(Initialize { request: id(20), store: id(1), default_project: id(9) });
    assert_eq!(
        client.send(dir.prepare("other", wrong)).await,
        Err(Error::Registry(Refusal::RequestConflict))
    );
    assert_eq!(open(TOKEN, Some(id(8))).await.unwrap_err(), Error::Registry(Refusal::PinMismatch));
}

#[tokio::test]
async fn membership_changes_force_a_full_listing_restart() {
    let connection = Connection::new();
    let client = RegistryClient::connect(connection.clone(), TOKEN, None).await.unwrap();
    let dir = Directory::new();
    client.send(dir.prepare("init", init())).await.unwrap();
    let reader = RegistryClient::connect(connection, TOKEN, Some(id(1))).await.unwrap();
    let address: StageAddress = "bank/web/prod".parse().unwrap();
    assert_eq!(reader.lookup(&address).await.unwrap().project, None);
    let project = Mutation::CreateProject(CreateProject {
        request: id(21),
        store: id(1),
        expected_membership_generation: 1,
        name: "bank".into(),
        project: id(3),
    });
    client.send(dir.prepare("project", project)).await.unwrap();
    let register = |name: &str, stage: u32, generation| {
        let mutation = Mutation::Register(Register {
            request: id(30 + stage),
            store: id(1),
            expected_membership_generation: generation,
            project: id(3),
            stack: id(4),
            stack_name: "web".into(),
            stage: id(stage),
            stage_name: name.into(),
        });
        client.send(dir.prepare(name, mutation))
    };
    register("prod", 5, 2).await.unwrap();
    register("test", 6, 3).await.unwrap();
    let first = reader.list(None, 1, None).await.unwrap();
    assert_eq!(first.items[0].address(), &address);
    let cursor = first.next.as_deref().unwrap();
    let restart = Err(Error::Registry(Refusal::Restart));
    assert_eq!(reader.list(Some("bank"), 1, Some(cursor)).await, restart);
    register("dev", 7, 4).await.unwrap();
    assert_eq!(reader.list(None, 1, Some(cursor)).await, restart);
    let first = reader.list(Some("bank"), 2, None).await.unwrap();
    let last = reader.list(Some("bank"), 2, first.next.as_deref()).await.unwrap();
    assert_eq!(last.next, None);
    let names: Vec<_> =
        first.items.iter().chain(&last.items).map(|b| b.address().stage()).collect();
    assert_eq!(names, ["dev", "prod", "test"]);
    assert!(reader.list(Some("default"), 2, None).await.unwrap().items.is_empty());
    let snapshot = reader.lookup(&address).await.unwrap();
    assert_eq!(snapshot.metadata.membership_generation, 5);
    assert_eq!(reader.resolve(id(5)).await.unwrap(), (snapshot.binding.unwrap(), 5));
}

#[tokio::test]
async fn url_probe_never_downgrades_or_echoes_an_untrusted_response() {
    use fake_http::{Reply, Server};
    let source = Env::from_fn(|key| (key == STATE_TOKEN).then(|| TOKEN.into()));
    let secrets = Secrets::prepare(vec![source.into()]).await.unwrap();
    for protocol in [1, 2] {
        let server = Server::start(move |request| {
            if request.path == "/v2/version" && request.bearer().is_none() {
                Reply::json(200, json!({"protocol":protocol}))
            } else if request.path == "/v2/identity" && request.bearer() == Some(TOKEN) {
                Reply::json(409, json!({"error":format!("{URL} {TOKEN}")}))
            } else {
                Reply::json(401, json!({}))
            }
        });
        let choice = StoreChoice::url(server.url()).unwrap();
        let error = UrlStore.open_registry(&choice, &secrets, None).await.unwrap_err();
        assert_eq!(error, if protocol == 1 { Error::Protocol } else { Error::InvalidResponse });
        assert_eq!(server.seen().len(), protocol);
        for secret in [TOKEN, URL, server.url()] {
            assert!(!format!("{error:?} {error}").contains(secret));
        }
    }
}
