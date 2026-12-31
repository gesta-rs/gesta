use super::{
    publication::{pending_create, publish_observation},
    *,
};
use futures_util::FutureExt;
use gesta_state::server::{Barrier, Queue};
use gesta_state_client::registry::{
    operation::{Header, Manifest, WorkPhase},
    pins::ResourcePage,
};
use std::pin::pin;
use tokio::sync::oneshot;

// Hand the first resume to the scheduler. A retry after a lost reply goes
// directly to the same authorities through the normal transport.
type Delivery = Rc<Cell<Option<(Request, oneshot::Sender<Response>)>>>;
struct Scheduled {
    conn: Connection,
    delivery: Delivery,
    scheduled: Cell<bool>,
}
impl StateTransport for Scheduled {
    fn send<'a>(&'a self, req: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        if !req.path.ends_with("/resume") || self.scheduled.replace(true) {
            return self.conn.send(req);
        }
        Box::pin(async move {
            let (tx, rx) = oneshot::channel();
            self.delivery.set(Some((req.clone(), tx)));
            rx.await.map_err(|_| "lost resume reply".into())
        })
    }
    fn sleep(&self, wait: Duration) -> LocalBoxFuture<'static, ()> {
        self.conn.sleep(wait)
    }
}

async fn client(conn: &Connection, grant: &Grant) -> (RegistryClient, Delivery) {
    let delivery = Delivery::default();
    let transport = Scheduled {
        conn: Connection::new(conn.server.clone()),
        delivery: delivery.clone(),
        scheduled: Cell::new(false),
    };
    (RegistryClient::connect(transport, "test", Some(grant.store)).await.unwrap(), delivery)
}

fn advance(queue: &mut Queue<'_>, delivery: u64, transactions: usize) {
    for _ in 0..transactions {
        assert_eq!(queue.step(delivery), Some(Barrier::After));
        assert_eq!(queue.step(delivery), Some(Barrier::Before));
    }
}

async fn fenced(
    client: &RegistryClient,
    grant: &Grant,
    open: &Open,
    manifest: &Manifest,
    phase: WorkPhase,
    now: u64,
    seq: u32,
) {
    let op = client.operation(grant.stage, grant, open).unwrap();
    let Header::Charged(header) = op.recover_header(request(seq)).await.unwrap() else { panic!() };
    assert_eq!(header.phase, phase);
    assert_eq!(header.checkpoint.as_ref(), Some(&manifest.checkpoint));
    assert_eq!(op.result(manifest).await, Err(Error::NotFound));
    assert_eq!(
        op.release_capacity(request(seq + 1)).await,
        Err(Error::Registry(Refusal::Incomplete))
    );
    let (binding, _) = client.resolve(grant.stage).await.unwrap();
    let pin = serde_json::from_value(body("pin-after")["id"].take()).unwrap();
    let read =
        client.pin_resources(&binding, manifest.revision, pin, || now, request(seq + 2)).await;
    assert_eq!(read.unwrap_err(), Error::Registry(Refusal::Fenced));
}

#[tokio::test]
async fn two_recovery_clients_race_between_head_install_and_owner_ack() {
    let (conn, writer, grant) = Connection::start().await;
    let open = open();
    let (binding, _) = writer.resolve(grant.stage).await.unwrap();
    let pin = serde_json::from_value(body("pin-before")["id"].take()).unwrap();
    let prior = writer.pin_resources(&binding, 0, pin, || 1000, id("pin-before")).await.unwrap();
    let row =
        serde_json::from_value(case("reserve-owner")["expect"]["ok"]["body"]["declaration"].take())
            .unwrap();
    let pending = pending_create(&writer, &grant, &open, &row).await;
    let original = writer.operation(grant.stage, &grant, &open).unwrap();
    let manifest = publish_observation(&conn, &original, &pending).await;
    let next = Open {
        operation: request(5000),
        requested_capacity: format!("{:032x}", 5001).parse().unwrap(),
        predecessor: manifest.candidate_head.clone(),
        ..open.clone()
    };
    {
        let (coordinator, delivery) = client(&conn, &grant).await;
        let op = coordinator.operation(grant.stage, &grant, &open).unwrap();
        let mut resume = pin!(op.resume(&manifest, request(5002)));
        assert!(resume.as_mut().now_or_never().is_none());
        let mut queue = conn.server.queue().unwrap();
        let (req, _reply) = delivery.take().unwrap();
        assert!(queue.send(1, req));
        // Authorize, load the prepared stage, replay the decision, install the head.
        advance(&mut queue, 1, 4);
        fenced(&writer, &grant, &open, &manifest, WorkPhase::Installing, 1000, 5010).await;
        let historical = prior.head(1000).await.unwrap();
        assert_eq!(prior.snapshot().head, open.predecessor);
        assert_eq!((historical.revision, historical.roots.resources), (0, None));
        let fresh = writer.operation(grant.stage, &grant, &next).unwrap();
        assert_eq!(
            fresh.open(request(5013)).await.unwrap_err(),
            Error::Registry(Refusal::WrongOperation)
        );
        // Crash before the installation acknowledgement reaches the index.
    }

    let (a, first) = client(&conn, &grant).await;
    let (b, second) = client(&conn, &grant).await;
    conn.server.set_now(grant.expires_ms);
    let lease = serde_json::from_value(body("takeover")).unwrap();
    let one = a.acquire(grant.stage, &lease, id("takeover")).await.unwrap();
    assert_eq!((one.mode, one.operation), (Mode::RecoveryOnly, Some(open.operation)));
    let recovery = a.operation(one.stage, &one, &open).unwrap();
    let mut delayed = pin!(recovery.resume(&manifest, request(5020)));
    assert!(delayed.as_mut().now_or_never().is_none());
    let (req, reply) = first.take().unwrap();
    let mut queue = conn.server.queue().unwrap();
    assert!(queue.send(2, req));
    // Replay the install and stage the owner batch, holding the flip in flight.
    advance(&mut queue, 2, 7);
    fenced(&a, &one, &open, &manifest, WorkPhase::Installing, grant.expires_ms, 5030).await;
    let lease = serde_json::from_value(body("second-takeover")).unwrap();
    assert_eq!(
        b.acquire(one.stage, &lease, request(5033)).await,
        Err(Error::Registry(Refusal::LeaseBusy))
    );
    let now = one.expires_ms;
    conn.server.set_now(now);
    let two = b.acquire(one.stage, &lease, id("second-takeover")).await.unwrap();
    assert_eq!((two.mode, two.operation), (Mode::RecoveryOnly, Some(open.operation)));
    assert!(two.token > one.token);
    let winner = b.operation(two.stage, &two, &open).unwrap();
    let mut finish = pin!(winner.resume(&manifest, request(5040)));
    assert!(finish.as_mut().now_or_never().is_none());
    let (req, lost) = second.take().unwrap();
    assert!(queue.send(3, req));
    // The new coordinator finds the staged batch and commits the flip first.
    advance(&mut queue, 3, 6);
    assert_eq!(queue.step(2), Some(Barrier::After));
    assert_eq!(queue.step(2), Some(Barrier::Reply));
    reply.send(queue.receive(2).unwrap()).unwrap();
    assert_eq!(delayed.await.unwrap_err(), Error::Registry(Refusal::StaleWriter));
    assert_eq!(
        original.resume(&manifest, request(5041)).await.unwrap_err(),
        Error::Registry(Refusal::StaleWriter)
    );
    fenced(&b, &two, &open, &manifest, WorkPhase::Installing, now, 5050).await;
    advance(&mut queue, 3, 1);
    fenced(&b, &two, &open, &manifest, WorkPhase::Published, now, 5060).await;
    assert!(matches!(
        b.operation(two.stage, &two, &next),
        Err(Error::Registry(Refusal::RecoveryOnly))
    ));
    // Also exercise admission at the service, bypassing the client's operation check.
    let mut input = json!(&next);
    input["grant"] = json!(two);
    let attempt = Request::new(Method::Post, format!("/v2/stages/{}/open", two.stage))
        .header("authorization", "Bearer test")
        .header(PROTOCOL_HEADER, "2")
        .header(REQUEST_HEADER, request(5063).to_string())
        .header(LEASE_HEADER, two.token.to_string())
        .json(&input);
    assert_eq!(
        conn.server.serve(&attempt),
        Response::json(409, &json!({"error":"recovery_only"}))
    );

    // Lose the terminal promotion reply. Retry must return the original receipt.
    advance(&mut queue, 3, 4);
    assert_eq!(queue.step(3), Some(Barrier::After));
    assert_eq!(queue.step(3), Some(Barrier::Reply));
    assert!(queue.discard(3));
    drop(lost);
    let completed = finish.await.unwrap();
    assert_eq!(completed.receipt, original.result(&manifest).await.unwrap());
    assert_eq!(completed.grant.mode, Mode::Active);
    let active = b.operation(two.stage, &completed.grant, &open).unwrap();
    let fresh = b.operation(two.stage, &completed.grant, &next).unwrap();
    assert_eq!(
        fresh.open(request(5070)).await.unwrap_err(),
        Error::Registry(Refusal::WrongOperation)
    );
    active.release_capacity(id("first-release")).await.unwrap();
    let pin = serde_json::from_value(body("pin-after")["id"].take()).unwrap();
    let current =
        b.pin_resources(&binding, manifest.revision, pin, || now, id("pin-after")).await.unwrap();
    assert_eq!(current.snapshot().head, manifest.candidate_head);
    assert_eq!(current.snapshot().gate_sequence, 2);
    let head = current.head(now).await.unwrap();
    assert_eq!((head.revision, head.ownership_epoch), (1, 1));
    let root = head.roots.resources.unwrap();
    let ResourcePage::Leaf { entries } = current.page(&root, now).await.unwrap() else { panic!() };
    let [entry] = entries.as_slice() else { panic!() };
    assert_eq!(entry.key, row.resource());
    let frame = current.version(&entry.value, now).await.unwrap();
    assert_eq!(transport::encode(&frame).unwrap(), body("put-first-deploy-race-resource")["bytes"]);
    current.release(id("unpin-after")).await.unwrap();
    b.release(&completed.grant, id("initial-release")).await.unwrap();
}
