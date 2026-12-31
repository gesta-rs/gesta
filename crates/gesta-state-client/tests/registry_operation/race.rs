use super::{
    intents::Directory,
    publication::{pending_create, publish_observation},
    *,
};
use futures_util::FutureExt;
use gesta_iac::{
    Resource, Stack, StoreChoice,
    identity::{ResourceKey, StageAddress},
    registry::{
        Lease, ReferenceBindings, Register,
        intent::{Intent, Reply, Request as Mutation},
    },
    reservation::Row,
    secrets::{Env, Secrets},
};
use gesta_state::server::Barrier;
use gesta_state_client::{STATE_TOKEN, UrlStore, registry::operation::Header};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, pin::pin};
use tokio::sync::oneshot;

// Pause both real requests at the transport boundary. Only the test scheduler
// delivers them to the SQL coordinator, independently of client poll order.
type Delivery = Rc<Cell<Option<(Request, oneshot::Sender<Response>)>>>;
struct Registrant {
    connection: Connection,
    delivery: Delivery,
}
impl StateTransport for Registrant {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        if request.path != "/v2/register" {
            return self.connection.send(request);
        }
        Box::pin(async move {
            let (tx, rx) = oneshot::channel();
            assert!(self.delivery.replace(Some((request.clone(), tx))).is_none());
            rx.await.map_err(|_| "registration reply lost".into())
        })
    }
    fn sleep(&self, wait: Duration) -> LocalBoxFuture<'static, ()> {
        self.connection.sleep(wait)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Queue {}
impl Resource for Queue {
    const TYPE: &'static str = "Cloudflare.Queue";
    type Attrs = Value;
}
fn program(address: &StageAddress) -> (Stack, ResourceKey) {
    let mut stack = Stack::new(address.clone());
    stack.add("archive", Queue {});
    let key = {
        let plan = stack.match_declarations(&BTreeMap::new()).unwrap();
        let [queue] = plan.as_slice() else { panic!() };
        assert!(queue.parent.is_none() && queue.existing.is_none());
        ResourceKey::new(None, queue.path.segments().last().unwrap().clone())
    };
    (stack, key)
}
fn intent(dir: &Directory, name: &str, preview: &ReferenceBindings) -> Intent {
    let mut input = body(name);
    input["request"] = json!(id(name));
    let mut register: Register = serde_json::from_value(input).unwrap();
    register.expected_membership_generation = preview.consumer.metadata.membership_generation;
    register.store = preview.consumer.metadata.store;
    register.project = preview.consumer.project.unwrap();
    dir.prepare(name, Mutation::Register(register))
}
fn request(n: u32) -> OperationId {
    format!("{n:032x}").parse().unwrap()
}

#[tokio::test]
async fn first_deploy_race_drops_registration_then_recovers_the_other_clients_pending_create() {
    let a = Connection::bootstrap(&["bootstrap", "create-project"]);
    let b = Connection::new(a.server.clone());
    let lease: Lease = serde_json::from_value(body("initial-lease")).unwrap();
    let first = Delivery::default();
    let second = Delivery::default();
    let registrar = RegistryClient::connect(
        Registrant { connection: a.clone(), delivery: first.clone() },
        "test",
        Some(lease.store),
    )
    .await
    .unwrap();
    let source = Env::from_fn(|key| (key == STATE_TOKEN).then(|| "test".into()));
    let secrets = Secrets::prepare(vec![source.into()]).await.unwrap();
    let url = StoreChoice::url("https://state.example").unwrap();
    let writer = UrlStore
        .open_registry_with(&url, &secrets, None, |_| Registrant {
            connection: b.clone(),
            delivery: second.clone(),
        })
        .await
        .unwrap();
    let address = "bank/backend/prod".parse().unwrap();
    let (a_stack, a_key) = program(&address);
    let (b_stack, b_key) = program(&address);
    assert_eq!(a_key, b_key);
    let a_preview = ReferenceBindings::preview(&registrar, &a_stack).await.unwrap();
    let b_preview = ReferenceBindings::preview(&writer, &b_stack).await.unwrap();
    assert_eq!(a_preview, b_preview);
    assert!(a_preview.consumer.binding.is_none());
    let dir = Directory::new();
    {
        let mut winning = pin!(registrar.send(intent(&dir, "binding-new", &a_preview)));
        let mut losing = pin!(writer.send(intent(&dir, "binding-stale", &b_preview)));
        assert!(winning.as_mut().now_or_never().is_none());
        assert!(losing.as_mut().now_or_never().is_none());
        let mut queue = a.server.queue().unwrap();
        let (one, held) = first.take().unwrap();
        let (two, deliver) = second.take().unwrap();
        assert!(queue.send(1, one));
        assert!(queue.send(2, two));
        for delivery in [1, 2] {
            assert_eq!(queue.step(delivery), Some(Barrier::After));
            assert_eq!(queue.step(delivery), Some(Barrier::Reply));
        }
        deliver.send(queue.receive(2).unwrap()).unwrap();
        assert_eq!(losing.await, Err(Error::Registry(Refusal::StaleMembership)));
        assert!(queue.discard(1));
        drop(held);
        // Crash before the first client can retry the lost reply.
    }
    drop(registrar);
    assert_eq!(
        b_preview.admit(&writer, &b_stack, &lease).await,
        Err(Error::Registry(Refusal::StaleMembership))
    );
    let fresh = ReferenceBindings::preview(&writer, &b_stack).await.unwrap();
    let grant = fresh.admit(&writer, &b_stack, &lease).await.unwrap();
    assert_eq!((grant.token, grant.writer_generation), (1, 1));
    let binding = fresh.consumer.binding.unwrap();
    let open = open();
    let proposal = body("reserve-owner");
    let row = Row::reserved(
        grant.stage,
        b_key,
        open.operation,
        serde_json::from_value(proposal["resource"].clone()).unwrap(),
        serde_json::from_value(proposal["instance"].clone()).unwrap(),
    );
    let pending = pending_create(&writer, &grant, &open, &row).await;

    let reopened = Connection::new(a.server.clone());
    let successor =
        RegistryClient::connect(reopened.clone(), "test", Some(lease.store)).await.unwrap();
    let replay = Intent::reopen(dir.0.join("binding-new")).unwrap();
    assert_eq!(successor.send(replay).await.unwrap(), Reply::Registered(binding.clone()));
    let page = successor.list(None, 2, None).await.unwrap();
    assert_eq!(page.items, [binding]);
    assert!(page.next.is_none());
    let takeover: Lease = serde_json::from_value(body("takeover")).unwrap();
    assert_eq!(
        a_preview.admit(&successor, &a_stack, &takeover).await,
        Err(Error::Registry(Refusal::StaleMembership))
    );
    let refreshed = ReferenceBindings::preview(&successor, &a_stack).await.unwrap();
    assert_eq!(
        refreshed.admit(&successor, &a_stack, &takeover).await,
        Err(Error::Registry(Refusal::LeaseBusy))
    );
    a.server.set_now(grant.expires_ms);
    let next = refreshed.admit(&successor, &a_stack, &takeover).await.unwrap();
    assert_eq!((next.mode, next.operation), (Mode::RecoveryOnly, Some(open.operation)));
    let stale = writer.operation(grant.stage, &grant, &open).unwrap();
    assert_eq!(
        stale.reserve_owner(&row, id("reserve-owner")).await.unwrap_err(),
        Error::Registry(Refusal::StaleWriter)
    );
    let losing = Open { operation: request(0x194), ..open.clone() };
    assert!(matches!(
        successor.operation(next.stage, &next, &losing),
        Err(Error::Registry(Refusal::RecoveryOnly))
    ));
    let recovery = successor.operation(next.stage, &next, &open).unwrap();
    let other_instance = "bbbbbbbbbbbbbbbb".parse().unwrap();
    let other_resource = "00000000000000000000000000000193".parse().unwrap();
    for (seq, resource, instance) in
        [(900, row.resource(), Some(other_instance)), (901, other_resource, row.instance())]
    {
        let duplicate =
            Row::reserved(next.stage, a_key.clone(), open.operation, resource, instance);
        assert_eq!(
            recovery.reserve_owner(&duplicate, request(seq)).await.unwrap_err(),
            Error::Registry(Refusal::OutsideScope)
        );
    }
    let claim = recovery.reserve_owner(&row, request(902)).await.unwrap();
    assert_eq!(claim.declaration, row);
    assert_eq!(claim.owner_generation, 1);
    let Header::Charged(header) =
        recovery.recover_header(id("recover-replacement-header")).await.unwrap()
    else {
        panic!()
    };
    let root = header.journal_root.unwrap();
    let page =
        recovery.recover_journal_page(&root, 0, 2, None, id("journal-page-0")).await.unwrap();
    let [entry] = page.entries.as_slice() else { panic!() };
    assert!(page.next.is_none());
    assert_eq!(entry.resource, row.resource());
    assert_eq!(entry.version, pending);
    assert_eq!(entry.outcome, "pending");
    // Supply the corpus observation for the same dispatch. No provider is invoked.
    let manifest = publish_observation(&reopened, &recovery, &pending).await;
    let completed = recovery.resume(&manifest, id("first-resume")).await.unwrap();
    assert_eq!(completed.receipt.revision, 1);
    assert_eq!(completed.receipt.manifest, body("first-resume")["manifest"]);
    let active = successor.operation(next.stage, &completed.grant, &open).unwrap();
    active.release_capacity(id("first-release")).await.unwrap();
    assert_eq!(stale.result(&manifest).await.unwrap(), completed.receipt);
    let stale_plan = successor.operation(next.stage, &completed.grant, &losing).unwrap();
    assert_eq!(
        stale_plan.open(request(903)).await.unwrap_err(),
        Error::Registry(Refusal::Capacity(Capacity::StalePlan))
    );
    let published = BTreeMap::from([(claim.declaration.key().clone(), claim.resource)]);
    let matched = a_stack.match_declarations(&published).unwrap();
    let [queue] = matched.as_slice() else { panic!() };
    assert_eq!(queue.existing, Some(row.resource()));
    successor.release(&completed.grant, id("initial-release")).await.unwrap();
}
