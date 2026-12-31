use super::{
    publication::{pending_create, publish_observation},
    *,
};
use gesta_iac::identity::PinId;
use gesta_state_client::registry::{operation::Version, pins::ResourcePage};

fn pin_id(name: &str) -> PinId {
    serde_json::from_value(body(name)["id"].take()).unwrap()
}

#[tokio::test]
async fn historical_pin_reaches_only_its_published_resources_until_release() {
    let (conn, client, grant) = Connection::start().await;
    let (binding, _) = client.resolve(grant.stage).await.unwrap();
    let open = open();
    let early = client
        .pin_resources(&binding, 0, pin_id("pin-before"), || 1000, id("pin-before"))
        .await
        .unwrap();
    assert_eq!(early.snapshot().head, open.predecessor);
    let row =
        serde_json::from_value(case("reserve-owner")["expect"]["ok"]["body"]["declaration"].take())
            .unwrap();
    let pending = pending_create(&client, &grant, &open, &row).await;
    let op = client.operation(grant.stage, &grant, &open).unwrap();
    let manifest = publish_observation(&conn, &op, &pending).await;
    op.resume(&manifest, id("first-resume")).await.unwrap();
    op.release_capacity(id("first-release")).await.unwrap();

    let current = client
        .pin_resources(&binding, manifest.revision, pin_id("pin-after"), || 1000, id("pin-after"))
        .await
        .unwrap();
    assert_eq!(current.snapshot().head, manifest.candidate_head);
    assert_eq!(current.snapshot().expires_ms, 61_000);
    let head = current.head(1000).await.unwrap();
    assert_eq!((head.revision, head.ownership_epoch), (1, 1));
    let root = head.roots.resources.unwrap();
    for path in [
        format!("planning/declarations/{}", row.resource()),
        format!("planning/ownership/{}", head.roots.ownership.unwrap()),
        format!("planning/evidence_index/{}", head.roots.evidence.unwrap()),
    ] {
        let req = Request::new(Method::Get, format!("/v2/stages/{}/{path}", grant.stage))
            .query("pin", current.snapshot().id)
            .header("authorization", "Bearer test")
            .header(PROTOCOL_HEADER, "2");
        let response = conn.server.serve(&req);
        assert_eq!(response.status, 409);
        assert!(String::from_utf8_lossy(&response.body).contains("not_reachable"));
    }
    let ResourcePage::Leaf { entries } = current.page(&root, 1000).await.unwrap() else { panic!() };
    let [entry] = entries.as_slice() else { panic!() };
    assert_eq!(entry.key, row.resource());
    let frame = current.version(&entry.value, 1000).await.unwrap();
    assert_eq!(transport::encode(&frame).unwrap(), body("put-first-deploy-race-resource")["bytes"]);
    let intent: Version = serde_json::from_value(
        body("put-first-deploy-race-plan")["object"]["entries"][0]["value"]["intent"].take(),
    )
    .unwrap();
    assert_eq!(current.version(&intent, 1000).await, Err(Error::NotReachable));
    assert_eq!(early.page(&root, 1000).await.unwrap_err(), Error::NotReachable);
    assert_eq!(early.version(&entry.value, 1000).await, Err(Error::NotReachable));
    assert_eq!(early.head(1000).await.unwrap().revision, 0);
    current.release(id("unpin-after")).await.unwrap();
    assert_eq!(current.version(&entry.value, 1000).await, Err(Error::Registry(Refusal::Restart)));
    conn.server.set_now(61_000);
    assert_eq!(early.head(60_999).await.unwrap_err(), Error::Registry(Refusal::Restart));
}

// Replay exact public exchanges with a single modified field, so the client
// cannot rely on the server having validated its own reply.
#[derive(Clone)]
struct Wire {
    connection: Connection,
    corrupt: Rc<Cell<Option<Corrupt>>>,
}
impl StateTransport for Wire {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        let name = if request.path.ends_with("/pins") {
            "pin-before"
        } else if request.path.ends_with("/pins/release") {
            "unpin-before"
        } else if request.path.contains("/pages/") {
            "read-before"
        } else if request.path.contains("/versions/") {
            "payload"
        } else {
            return self.connection.send(request);
        };
        Box::pin(async move {
            let mut wire = case(name);
            let fixture = &wire["input"]["request"];
            assert_eq!(request.target(), fixture["path"]);
            assert_eq!(request.method.as_str(), fixture["method"]);
            assert_eq!(request.header_value("authorization"), Some("Bearer test"));
            assert_eq!(request.header_value(PROTOCOL_HEADER), Some("2"));
            assert_eq!(
                request.header_value(REQUEST_HEADER),
                fixture["headers"][REQUEST_HEADER].as_str()
            );
            if request.method == Method::Post {
                assert_eq!(transport::parse(&request.body).unwrap(), fixture["body"]);
            } else {
                assert!(request.body.is_empty());
            }
            let mut reply = wire["expect"]["ok"]["body"].take();
            if let Some(corrupt) = self.corrupt.take() {
                corrupt(&mut reply);
            }
            Ok(Response::json(200, &reply))
        })
    }
    fn sleep(&self, delay: Duration) -> LocalBoxFuture<'static, ()> {
        self.connection.sleep(delay)
    }
}

#[tokio::test]
async fn pin_wire_rejects_foreign_metadata_and_substituted_content() {
    let wire = Wire {
        connection: Connection::bootstrap(&["bootstrap", "create-project", "binding-new"]),
        corrupt: Rc::default(),
    };
    let client = RegistryClient::connect(wire.clone(), "test", None).await.unwrap();
    let binding =
        client.lookup(&"bank/backend/prod".parse().unwrap()).await.unwrap().binding.unwrap();
    let pin = || client.pin_resources(&binding, 7, pin_id("pin-before"), || 1000, id("pin-before"));
    let changes: &[Corrupt] = &[
        |v| v["filter"] = json!("ownership"),
        |v| v["stage"] = json!("1".repeat(32)),
        |v| v["id"] = json!("1".repeat(32)),
        |v| v["revision"] = json!(8),
        |v| v["expires_ms"] = json!(61_001),
        |v| {
            v.as_object_mut().unwrap().remove("availability");
        },
        |v| {
            v["dirty"].as_object_mut().unwrap().remove("root");
        },
    ];
    for change in changes {
        wire.corrupt.set(Some(*change));
        assert_eq!(pin().await.unwrap_err(), Error::InvalidResponse);
    }
    wire.corrupt.set(Some(|v| v["expires_ms"] = json!(1000)));
    assert_eq!(pin().await.unwrap_err(), Error::Registry(Refusal::Restart));
    let pin = pin().await.unwrap();
    let root = "d191c9226fe732aa7e5b1c28cb63ef2759ff2097b767b445118283b542d5f670";
    wire.corrupt.set(Some(|v| v["dirty"]["generation"] = json!(1)));
    assert_eq!(pin.page(root, 2000).await.unwrap_err(), Error::InvalidResponse);
    wire.corrupt.set(Some(|v| v["page"]["entries"][0]["value"]["length"] = json!(1)));
    assert_eq!(pin.page(root, 2000).await.unwrap_err(), Error::InvalidResponse);
    let ResourcePage::Leaf { entries } = pin.page(root, 2000).await.unwrap() else { panic!() };
    let slot = &entries.first().unwrap().value;
    assert_eq!(pin.version(slot, 2000).await.unwrap().len() as u64, slot.length);
    wire.corrupt.set(Some(|v| v["revision"] = json!(8)));
    assert_eq!(pin.version(slot, 2000).await, Err(Error::InvalidResponse));
    wire.corrupt.set(Some(|v| {
        let mut bytes = v["bytes"].as_str().unwrap().to_owned();
        bytes.replace_range(..1, "A");
        v["bytes"] = json!(bytes);
    }));
    assert_eq!(pin.version(slot, 2000).await, Err(Error::InvalidResponse));
    assert_eq!(pin.version(slot, 61_000).await, Err(Error::Registry(Refusal::Restart)));
    wire.corrupt.set(Some(|v| v["released"] = json!(false)));
    assert_eq!(pin.release(id("unpin-before")).await, Err(Error::InvalidResponse));
    pin.release(id("unpin-before")).await.unwrap();
}
