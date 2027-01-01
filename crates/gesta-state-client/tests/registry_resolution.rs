use futures_util::future::LocalBoxFuture;
use gesta_iac::{
    capacity::{FrozenPlan, Open},
    dispatch::{ReleaseState, Resolution},
    identity::OperationId,
    ownership::Owner,
    record::transport,
    registry::{Grant, Mode},
};
use gesta_state::{
    http::{LEASE_HEADER, Method, Request, Response},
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

fn wire(name: &str) -> Value {
    static WIRE: LazyLock<String> = LazyLock::new(|| {
        std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/superpowers/fixtures/m32-1/v9/wire.jsonl"
        ))
        .unwrap()
    });
    let key = format!("{{\"case\":\"{name}\",");
    let mut row: Value =
        serde_json::from_str(WIRE.lines().find(|l| l.starts_with(&key)).unwrap()).unwrap();
    row["input"]["request"].take()
}
fn id(n: u32) -> OperationId {
    format!("{n:032x}").parse().unwrap()
}

type Alter = fn(&mut Value);
#[derive(Clone)]
struct Connection {
    server: Rc<Server>,
    alter: Rc<Cell<Option<Alter>>>,
}
impl StateTransport for Connection {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        Box::pin(async move {
            let reply = self.server.serve(request);
            if let Some(alter) = self.alter.take() {
                assert_eq!(reply.status, 200);
                let mut body = serde_json::from_slice(&reply.body).unwrap();
                alter(&mut body);
                return Ok(Response::json(200, &body));
            }
            Ok(reply)
        })
    }
    fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

// Publish a real owner before reserving a new physical copy of the same resource.
fn published() -> (Connection, Grant, Owner) {
    let server = Rc::new(Server::new_v2("test"));
    server.set_now(1000);
    let mut grant = Value::Null;
    for name in [
        "bootstrap",
        "create-project",
        "binding-new",
        "initial-lease",
        "first-open",
        "reserve-capacity",
        "put-first-deploy-race-approved-intent",
        "put-first-deploy-race-plan",
        "first-freeze",
        "admit-plan",
        "reserve-owner",
        "first-mark",
        "record-create",
        "record-create-observed",
        "put-first-deploy-race-resource",
        "put-first-deploy-race-resources",
        "put-first-deploy-race-ownership",
        "put-first-deploy-race-owner-delta",
        "put-first-deploy-race-inventory",
        "put-first-deploy-race-evidence",
        "put-first-deploy-race-evidence-index",
        "put-first-deploy-race-head",
        "put-first-deploy-race-affected",
        "first-checkpoint",
        "first-prepare",
        "first-verify-0",
        "first-verify-1",
        "first-decide",
        "first-resume",
        "first-release",
    ] {
        let mut input = wire(name);
        let mut request = Request::new(Method::Post, input["path"].as_str().unwrap())
            .header("authorization", "Bearer test");
        for (key, value) in input["headers"].as_object().unwrap() {
            if key != LEASE_HEADER {
                request = request.header(key, value.as_str().unwrap());
            }
        }
        if !grant.is_null() {
            request = request.header(LEASE_HEADER, grant["token"].to_string());
            input["body"]["grant"] = grant.clone();
        }
        let reply = server.serve(&request.json(&input["body"]));
        assert_eq!(reply.status, 200, "{name}: {:?}", reply.body);
        if name == "initial-lease" {
            grant = serde_json::from_slice::<Value>(&reply.body).unwrap()["grant"].take();
        }
    }
    let owner = wire("put-first-deploy-race-owner-delta")["body"]["object"]["entries"][0]["value"]
        ["after"]
        .take();
    (
        Connection { server, alter: Rc::default() },
        serde_json::from_value(grant).unwrap(),
        serde_json::from_value(owner).unwrap(),
    )
}

#[tokio::test]
async fn recover_unconfirmed_proposal_and_reject_substituted_release() {
    let (conn, grant, owner) = published();
    let client = RegistryClient::connect(conn.clone(), "test", Some(grant.store)).await.unwrap();
    let mut opening = wire("create-first-open")["body"].take();
    opening.as_object_mut().unwrap().remove("grant");
    opening["predecessor"] = wire("put-first-deploy-race-head")["body"]["id"].take();
    opening["operation"] = json!(id(80000));
    opening["requested_capacity"] = json!(id(80001));
    let open: Open = serde_json::from_value(opening).unwrap();
    let op = client.operation(grant.stage, &grant, &open).unwrap();
    op.open(id(80002)).await.unwrap();
    let mut quote = wire("reserve-capacity")["body"].take();
    quote["reservation"]["id"] = json!(open.requested_capacity);
    op.reserve_capacity(
        serde_json::from_value(quote["bounds"].take()).unwrap(),
        serde_json::from_value(quote["reservation"].take()).unwrap(),
        id(80003),
    )
    .await
    .unwrap();
    let bytes = transport::decode(
        wire("put-create-first-replacement-approved-intent")["body"]["bytes"].as_str().unwrap(),
    )
    .unwrap();
    op.stage_version(VersionKind::ApprovedIntent, &bytes, id(80004)).await.unwrap();
    let mut page = wire("put-create-first-replacement-plan")["body"]["object"].take();
    page["entries"][0]["value"]["instance"] = json!("zyxwvutsrqponmlk");
    let bytes = transport::canonical(&page).unwrap();
    let root = op.stage_object(ObjectKind::Plan, page, id(80005)).await.unwrap().id;
    let plan = FrozenPlan::verify(grant.stage, open.operation, &root, |k| {
        (k == root).then_some(bytes.as_slice())
    })
    .unwrap();
    op.freeze_plan(&plan, id(80006)).await.unwrap();
    op.admit_bounds(&plan, id(80007)).await.unwrap();
    let entry = op.recover_plan(&root, None, 1, id(80008)).await.unwrap().entries.pop().unwrap();
    let proposed = entry.value.instance;
    let prior = owner.instances().first().unwrap().id;
    assert_eq!(op.reserve_replacement(&owner, proposed, id(80009)).await.unwrap(), proposed);
    let resolution = Resolution {
        action: "update".into(),
        instance: prior,
        intent: entry.value.intent.version.clone(),
        mode: "reduced".into(),
    };
    conn.alter.set(Some(|body| body["release"]["instance"] = json!("abcdefghijklmno2")));
    assert_eq!(
        op.resolve_dispatch(&root, &entry, &resolution, None, id(80010)).await,
        Err(Error::InvalidResponse)
    );
    let receipt = op.resolve_dispatch(&root, &entry, &resolution, None, id(80010)).await.unwrap();
    assert_eq!(receipt.instance, proposed);
    conn.server.set_now(61000);
    let lease = serde_json::from_value(wire("takeover")["body"].take()).unwrap();
    let successor = client.acquire(grant.stage, &lease, id(80011)).await.unwrap();
    assert_eq!(successor.mode, Mode::RecoveryOnly);
    let recovery = client.operation(successor.stage, &successor, &open).unwrap();
    let root = Some(receipt.resolution_root.as_str());
    conn.alter.set(Some(|body| body["releases"] = json!([])));
    assert!(matches!(
        recovery.recover_resolutions(root, None, 1, id(80012)).await,
        Err(Error::InvalidResponse)
    ));
    let mut page = recovery.recover_resolutions(root, None, 1, id(80013)).await.unwrap();
    assert_eq!(page.entries.pop().unwrap().value, resolution);
    let release = page.releases.pop().unwrap();
    assert_eq!(release, receipt);
    recovery.resolve_release(&release, id(80014)).await.unwrap();
    let confirmed = recovery.recover_resolutions(root, None, 1, id(80015)).await.unwrap();
    assert_eq!(confirmed.releases.first().unwrap().state, ReleaseState::Confirmed);
}
