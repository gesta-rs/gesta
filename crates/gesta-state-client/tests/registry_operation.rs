#[path = "registry_operation/abort.rs"]
mod abort;
#[path = "registry_operation/evidence.rs"]
mod evidence;
#[path = "registry_operation/intents.rs"]
mod intents;
#[path = "registry_operation/journal.rs"]
mod journal;
#[path = "registry_operation/pins.rs"]
mod pins;
#[path = "registry_operation/program.rs"]
mod program;
#[path = "registry_operation/publication.rs"]
mod publication;
#[path = "registry_operation/race.rs"]
mod race;
#[path = "registry_operation/takeover.rs"]
mod takeover;
use futures_util::future::LocalBoxFuture;
use gesta_iac::{
    capacity::{Bounds, Error as Capacity, FrozenPlan, Open, Reservation},
    identity::{OperationId, StageId},
    record::transport,
    registry::{Error as Refusal, Grant, Mode},
};
use gesta_state::{
    http::{LEASE_HEADER, Method, PROTOCOL_HEADER, REQUEST_HEADER, Request, Response},
    server::Server,
};
use gesta_state_client::{
    StateTransport,
    registry::{
        Error, RegistryClient,
        operation::{ObjectKind, VersionKind},
    },
};
use serde_json::{Value, json};
use std::{cell::Cell, rc::Rc, sync::LazyLock, time::Duration};

fn case(name: &str) -> Value {
    static WIRE: LazyLock<String> = LazyLock::new(|| {
        std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/superpowers/fixtures/m32-1/v9/wire.jsonl"
        ))
        .unwrap()
    });
    let prefix = format!("{{\"case\":\"{name}\",");
    serde_json::from_str(WIRE.lines().find(|line| line.starts_with(&prefix)).unwrap()).unwrap()
}
fn request(n: u32) -> OperationId {
    format!("{n:032x}").parse().unwrap()
}
fn id(name: &str) -> OperationId {
    serde_json::from_value(case(name)["input"]["request"]["headers"][REQUEST_HEADER].take())
        .unwrap()
}
fn body(name: &str) -> Value {
    case(name)["input"]["request"]["body"].take()
}
fn open() -> Open {
    opening("first-open")
}
fn opening(name: &str) -> Open {
    let mut value = body(name);
    value.as_object_mut().unwrap().remove("grant");
    serde_json::from_value(value).unwrap()
}
fn quote() -> (Bounds, Reservation) {
    capacity("reserve-capacity")
}
fn capacity(name: &str) -> (Bounds, Reservation) {
    let mut value = body(name);
    (
        serde_json::from_value(value["bounds"].take()).unwrap(),
        serde_json::from_value(value["reservation"].take()).unwrap(),
    )
}

type Corrupt = fn(&mut Value);

#[derive(Clone)]
struct Connection {
    server: Rc<Server>,
    lose: Rc<Cell<bool>>,
    corrupt: Rc<Cell<Option<Corrupt>>>,
}
impl Connection {
    fn new(server: Rc<Server>) -> Self {
        Self { server, lose: Rc::default(), corrupt: Rc::default() }
    }

    fn bootstrap(cases: &[&str]) -> Self {
        let server = Server::new_v2("test");
        server.set_now(1000);
        for name in cases {
            let request = &case(name)["input"]["request"];
            let req = Request::new(Method::Post, request["path"].as_str().unwrap())
                .header("authorization", "Bearer test")
                .header(PROTOCOL_HEADER, "2")
                .header(REQUEST_HEADER, id(name).to_string())
                .json(&request["body"]);
            assert_eq!(server.serve(&req).status, 200);
        }
        Self::new(Rc::new(server))
    }

    async fn start() -> (Self, RegistryClient, Grant) {
        let conn = Self::bootstrap(&["bootstrap", "create-project", "binding-new"]);
        let lease: gesta_iac::registry::Lease =
            serde_json::from_value(body("initial-lease")).unwrap();
        let stage: StageId = serde_json::from_value(body("binding-new")["stage"].take()).unwrap();
        let client =
            RegistryClient::connect(conn.clone(), "test", Some(lease.store)).await.unwrap();
        let grant = client.acquire(stage, &lease, id("initial-lease")).await.unwrap();
        (conn, client, grant)
    }
}
impl StateTransport for Connection {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        Box::pin(async move {
            if request.path != "/v2/version" {
                assert_eq!(request.header_value(PROTOCOL_HEADER), Some("2"));
                assert_eq!(request.header_value("authorization"), Some("Bearer test"));
            }
            let mut reply = self.server.serve(request);
            if request.header_value(LEASE_HEADER).is_some() {
                let value = transport::parse(&request.body).unwrap();
                assert_eq!(
                    request.header_value(LEASE_HEADER).unwrap(),
                    value["grant"]["token"].to_string()
                );
                if self.lose.replace(false) {
                    return Err("lost reply".into());
                }
                if let Some(f) = self.corrupt.take() {
                    assert_eq!(reply.status, 200);
                    let mut body = serde_json::from_slice(&reply.body).unwrap();
                    f(&mut body);
                    reply = Response::json(200, &body);
                }
            }
            Ok(reply)
        })
    }
    fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

#[tokio::test]
async fn stage_and_admit_the_verified_v9_plan_after_lost_answers() {
    let (conn, client, grant) = Connection::start().await;
    let open = open();
    let op = client.operation(grant.stage, &grant, &open).unwrap();
    let opening = op.open(id("first-open")).await.unwrap();
    assert_eq!(opening.predecessor_head, open.predecessor);
    let (bounds, reservation) = quote();
    conn.lose.set(true);
    assert_eq!(
        op.reserve_capacity(bounds, reservation, id("reserve-capacity")).await.unwrap(),
        reservation
    );
    assert!(!conn.lose.get());
    let intent = "put-first-deploy-race-approved-intent";
    let bytes = transport::decode(body(intent)["bytes"].as_str().unwrap()).unwrap();
    let staged = op.stage_version(VersionKind::ApprovedIntent, &bytes, id(intent)).await.unwrap();
    assert_eq!(staged.id, body(intent)["id"]);
    let name = "put-first-deploy-race-plan";
    let page = body(name)["object"].take();
    let page_bytes = transport::canonical(&page).unwrap();
    let root = body(name)["id"].as_str().unwrap().to_owned();
    let plan = FrozenPlan::verify(grant.stage, open.operation, &root, |key| {
        (key == root).then_some(page_bytes.as_slice())
    })
    .unwrap();
    assert_eq!(
        op.freeze_plan(&plan, id("first-freeze")).await.unwrap_err(),
        Error::Registry(Refusal::Capacity(Capacity::MissingObject))
    );
    let staged = op.stage_object(ObjectKind::Plan, page, id(name)).await.unwrap();
    assert_eq!(staged.id, root);
    assert_eq!(
        op.freeze_plan(&plan, id("first-freeze")).await.unwrap().plan_root.as_deref(),
        Some(root.as_str())
    );
    conn.lose.set(true);
    let receipt = op.admit_bounds(&plan, id("admit-plan")).await.unwrap();
    assert_eq!(receipt.resources, 1);
    assert_eq!(receipt.capacity, reservation.id);
    conn.corrupt.set(Some(|body| body["resources"] = json!(2)));
    assert_eq!(op.admit_bounds(&plan, id("admit-plan")).await, Err(Error::InvalidResponse));
    assert_eq!(
        op.release_capacity(id("first-release")).await,
        Err(Error::Registry(Refusal::Incomplete))
    );
}

#[tokio::test]
async fn takeover_can_resume_only_the_bound_operation_and_original_debit() {
    let (conn, client, grant) = Connection::start().await;
    let open = open();
    let op = client.operation(grant.stage, &grant, &open).unwrap();
    let (bounds, reservation) = quote();
    op.open(id("first-open")).await.unwrap();
    let charge = op.begin_capacity(bounds, reservation, id("stage-charge")).await.unwrap();
    assert_eq!(charge.id, reservation.id);
    conn.server.set_now(grant.expires_ms);
    let lease = serde_json::from_value(body("takeover")).unwrap();
    let next = client.acquire(grant.stage, &lease, id("takeover")).await.unwrap();
    assert_eq!(next.mode, Mode::RecoveryOnly);
    assert_eq!(
        op.resume_capacity(reservation, id("inherit-capacity")).await,
        Err(Error::Registry(Refusal::StaleWriter))
    );
    let other = Open { operation: id("first-open"), ..open.clone() };
    assert!(matches!(
        client.operation(grant.stage, &next, &other),
        Err(Error::Registry(Refusal::RecoveryOnly))
    ));
    let recovery = client.operation(grant.stage, &next, &open).unwrap();
    assert_eq!(
        recovery.resume_capacity(reservation, id("inherit-capacity")).await.unwrap(),
        reservation
    );
    let changed = Reservation { index_bytes: reservation.index_bytes + 1, ..reservation };
    assert_eq!(
        recovery.resume_capacity(changed, id("inherit-capacity")).await,
        Err(Error::InvalidResponse)
    );
}

#[tokio::test]
async fn reject_wrong_targets_and_corrupt_or_incomplete_receipts() {
    let (conn, client, grant) = Connection::start().await;
    let open = open();
    let mut foreign = grant.clone();
    foreign.store = "00000000000000000000000000000009".parse().unwrap();
    assert!(matches!(
        client.operation(grant.stage, &foreign, &open),
        Err(Error::Registry(Refusal::PinMismatch))
    ));
    let other = "00000000000000000000000000000009".parse().unwrap();
    assert!(matches!(
        client.operation(other, &grant, &open),
        Err(Error::Registry(Refusal::WrongStage))
    ));
    let op = client.operation(grant.stage, &grant, &open).unwrap();
    conn.corrupt.set(Some(|r| r["graph_generation"] = json!(2)));
    assert_eq!(op.open(id("first-open")).await.unwrap_err(), Error::InvalidResponse);
    conn.corrupt.set(Some(|r| {
        r.as_object_mut().unwrap().remove("journal_root");
    }));
    assert_eq!(op.open(id("first-open")).await.unwrap_err(), Error::InvalidResponse);
    let (bounds, reservation) = quote();
    op.reserve_capacity(bounds, reservation, id("reserve-capacity")).await.unwrap();
    let plan = FrozenPlan::empty(grant.stage, open.operation);
    conn.corrupt.set(Some(|r| {
        r.as_object_mut().unwrap().remove("plan_root");
    }));
    assert_eq!(
        op.freeze_plan(&plan, id("local-freeze")).await.unwrap_err(),
        Error::InvalidResponse
    );
    assert_eq!(op.freeze_plan(&plan, id("local-freeze")).await.unwrap().plan_root, None);
    assert_eq!(op.admit_bounds(&plan, id("admit-plan")).await.unwrap().resources, 0);
}
