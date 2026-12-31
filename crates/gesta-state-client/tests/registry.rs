use std::cell::{Cell, RefCell};
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;

use futures_util::future::LocalBoxFuture;
use gesta_iac::StoreChoice;
use gesta_iac::identity::{OperationId, StageAddress};
use gesta_iac::registry::intent::{Intent, Reply, Request as Mutation};
use gesta_iac::registry::{CreateProject, Error as Refusal, Initialize, Lease, Mode, Register};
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
    corrupt: Option<fn(&mut serde_json::Value)>,
}

impl Connection {
    fn new() -> Self {
        let server = Server::new_v2(TOKEN);
        server.set_now(1000);
        Self { server: Rc::new(server), writes: Rc::default(), lose: Rc::default(), corrupt: None }
    }

    async fn registered(&self) -> RegistryClient {
        let client = RegistryClient::connect(self.clone(), TOKEN, None).await.unwrap();
        let dir = Directory::new();
        client.send(dir.prepare("init", init())).await.unwrap();
        let registration = Mutation::Register(Register {
            request: id(21),
            store: id(1),
            expected_membership_generation: 1,
            project: id(2),
            stack: id(3),
            stack_name: "web".into(),
            stage: id(4),
            stage_name: "prod".into(),
        });
        client.send(dir.prepare("prod", registration)).await.unwrap();
        client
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
                if let Some(corrupt) = self.corrupt
                    && response.status == 200
                {
                    let mut body = serde_json::from_slice(&response.body).unwrap();
                    corrupt(&mut body);
                    return Ok(Response::json(200, &body));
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

fn lease() -> Lease {
    Lease {
        store: id(1),
        nonce: id(30),
        holder: "first".into(),
        ttl_ms: 60_000,
        binding_generation: 1,
        membership_generation: 2,
        graph_generation: 1,
    }
}

#[tokio::test]
async fn the_remote_catalog_rechecks_output_targets_before_a_first_lease() {
    use gesta_iac::{
        Stack,
        registry::{ReferenceBindings, catalog::Catalog},
    };
    let connection = Connection::new();
    let client = connection.registered().await;
    let mut stack = Stack::new("default/web/test".parse().unwrap());
    let prod = stack.reference("web", "prod");
    stack.output("url", prod.output::<String>("url"));
    let missing = Stack::new("absent/web/test".parse().unwrap());
    assert_eq!(
        ReferenceBindings::preview(&client, &missing).await,
        Err(Error::Registry(Refusal::MissingProject))
    );
    let old = ReferenceBindings::preview(&client, &stack).await.unwrap();
    assert_eq!(old.producers[0].binding.stage(), id(4));
    assert!(old.consumer.binding.is_none());
    let dir = Directory::new();
    let intent = dir.prepare(
        "register",
        Mutation::Register(Register {
            request: id(35),
            store: id(1),
            expected_membership_generation: 2,
            project: id(2),
            stack: id(3),
            stack_name: "web".into(),
            stage: id(6),
            stage_name: "test".into(),
        }),
    );
    Catalog::send(&client, intent).await.unwrap();
    let mut proposed = lease();
    assert_eq!(
        old.admit(&client, &stack, &proposed).await,
        Err(Error::Registry(Refusal::StaleMembership))
    );
    proposed.membership_generation = 3;
    let current = ReferenceBindings::preview(&client, &stack).await.unwrap();
    let changed = Stack::new(stack.stage().clone());
    assert_eq!(
        current.admit(&client, &changed, &proposed).await,
        Err(Error::Registry(Refusal::StaleBinding))
    );
    let grant = current.admit(&client, &stack, &proposed).await.unwrap();
    assert_eq!(grant.stage, id(6));
    assert_eq!(grant.writer_generation, 1);
    Catalog::release(&client, &grant, id(55)).await.unwrap();
}

#[tokio::test]
async fn writer_replays_preserve_deadlines_and_fence_stale_clients() {
    let connection = Connection::new();
    let first = connection.registered().await;
    let second = RegistryClient::connect(connection.clone(), TOKEN, Some(id(1))).await.unwrap();
    let stage = id(4);
    let lease = lease();
    connection.lose.set(true);
    assert_eq!(first.acquire(stage, &lease, id(40)).await, Err(Error::Unavailable));
    connection.lose.set(false);
    connection.server.set_now(2000);
    let grant = first.acquire(stage, &lease, id(40)).await.unwrap();
    assert_eq!((grant.mode, grant.operation, grant.expires_ms), (Mode::Active, None, 61_000));
    assert_eq!(second.acquire(stage, &lease, id(41)).await.unwrap(), grant);
    let mut contender = Lease { holder: "second".into(), ..lease.clone() };
    assert_eq!(
        second.acquire(stage, &contender, id(42)).await,
        Err(Error::Registry(Refusal::RequestConflict))
    );
    contender.nonce = id(31);
    assert_eq!(
        second.acquire(stage, &contender, id(43)).await,
        Err(Error::Registry(Refusal::LeaseBusy))
    );

    connection.lose.set(true);
    assert_eq!(first.renew(&grant, 60_000, id(44)).await, Err(Error::Unavailable));
    connection.lose.set(false);
    connection.server.set_now(3000);
    let renewed = first.renew(&grant, 60_000, id(44)).await.unwrap();
    assert_eq!(renewed.expires_ms, 62_000);
    assert_eq!(first.release(&grant, id(45)).await, Err(Error::Registry(Refusal::GrantMismatch)));
    let closed = first.release(&renewed, id(46)).await.unwrap();
    assert_eq!(closed, renewed.writer_generation + 1);
    let successor = second.acquire(stage, &contender, id(47)).await.unwrap();
    assert_eq!(successor.writer_generation, closed + 1);
    assert!(successor.token > grant.token);
    assert_eq!(first.release(&renewed, id(46)).await, Ok(closed));
    assert_eq!(
        first.renew(&renewed, 60_000, id(48)).await,
        Err(Error::Registry(Refusal::StaleWriter))
    );
    assert_eq!(
        first.break_writer(lease.store, stage, grant.writer_generation, id(49)).await,
        Err(Error::Registry(Refusal::StaleWriter))
    );
    let generation = successor.writer_generation;
    assert_eq!(
        first.break_writer(lease.store, stage, generation, id(50)).await,
        Ok(generation + 1)
    );
    assert_eq!(
        second.release(&successor, id(51)).await,
        Err(Error::Registry(Refusal::StaleWriter))
    );
}

#[tokio::test]
async fn writer_rejects_corrupted_authority_and_close_receipts() {
    let mut connection = Connection::new();
    let client = connection.registered().await;
    let stage = id(4);
    let lease = lease();
    let grant = client.acquire(stage, &lease, id(40)).await.unwrap();
    connection.corrupt = Some(|body| body["grant"]["holder"] = json!(TOKEN));
    let corrupted = RegistryClient::connect(connection.clone(), TOKEN, Some(id(1))).await.unwrap();
    let error = corrupted.acquire(stage, &lease, id(40)).await.unwrap_err();
    assert_eq!(error, Error::InvalidResponse);
    assert!(!format!("{error:?} {error}").contains(TOKEN));

    connection.server.set_now(2000);
    connection.corrupt = Some(|body| {
        body["grant"]["mode"] = json!("recovery_only");
        body["grant"]["operation"] = json!(id::<OperationId>(80));
    });
    let corrupted = RegistryClient::connect(connection.clone(), TOKEN, Some(id(1))).await.unwrap();
    assert_eq!(corrupted.renew(&grant, 60_000, id(41)).await, Err(Error::InvalidResponse));
    let renewed = client.renew(&grant, 60_000, id(41)).await.unwrap();
    connection.corrupt = Some(|body| body["writer_generation"] = json!(1));
    let corrupted = RegistryClient::connect(connection, TOKEN, Some(id(1))).await.unwrap();
    assert_eq!(corrupted.release(&renewed, id(42)).await, Err(Error::InvalidResponse));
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
