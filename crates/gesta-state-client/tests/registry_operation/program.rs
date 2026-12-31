use super::*;
use gesta_iac::{
    Cx, Observed, Owner, Prior, Provider, ProviderError, Providers, Resource, Stack,
    dispatch::{CreateProvider, ExistingProvider, RecoveryRequest},
    identity::PinId,
    record::RecordKey,
    registered::{Budget, PinnedWriter, Quote, Snapshot},
    registry::ReferenceBindings,
    seal::Key,
};
use gesta_state_client::registry::operation::{Header, WorkPhase};
use std::{cell::RefCell, collections::BTreeMap};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Queue {
    delay: u32,
}
impl Resource for Queue {
    const TYPE: &'static str = "Cloudflare.Queue";
    type Attrs = Value;
}
type Call<'a> = RecoveryRequest<'a, Queue, Value>;
#[derive(Default, Clone)]
struct Account(Rc<RefCell<BTreeMap<Vec<u8>, Value>>>);
impl Provider<Queue> for Account {
    async fn read(
        &self,
        _: &Cx,
        _: &Queue,
        _: Option<&Value>,
    ) -> Result<Observed<Value>, ProviderError> {
        panic!("legacy read")
    }
    async fn reconcile(
        &self,
        _: &Cx,
        _: &Queue,
        _: Option<Prior<'_, Queue>>,
    ) -> Result<Value, ProviderError> {
        panic!("legacy reconcile")
    }
    async fn delete(&self, _: &Cx, _: &Queue, _: Option<&Value>) -> Result<(), ProviderError> {
        panic!("legacy delete")
    }
}
impl CreateProvider<Queue> for Account {
    fn scope(&self) -> &[u8] {
        b"native-queue"
    }
    async fn absent(&self, _: &Cx, r: &Call<'_>) -> Result<bool, ProviderError> {
        Ok(!self.0.borrow().contains_key(r.lookup))
    }
    async fn create(&self, cx: &Cx, r: &Call<'_>) -> Result<Value, ProviderError> {
        assert_eq!(cx.resource_id(), Some(r.resource));
        let attrs = json!({"delay":r.props.delay,"id":r.instance});
        assert!(self.0.borrow_mut().insert(r.lookup.to_vec(), attrs.clone()).is_none());
        Ok(attrs)
    }
}
impl ExistingProvider<Queue> for Account {
    async fn observe_copy(&self, _: &Cx, r: &Call<'_>) -> Result<(Owner, String), ProviderError> {
        assert!(self.0.borrow().contains_key(r.lookup));
        Ok((Owner::Ours, r.instance.to_string()))
    }
    async fn update_copy(&self, _: &Cx, r: &Call<'_>) -> Result<Value, ProviderError> {
        let attrs = json!({"delay":r.props.delay,"id":r.instance});
        *self.0.borrow_mut().get_mut(r.lookup).unwrap() = attrs.clone();
        Ok(attrs)
    }
    async fn delete_copy(&self, _: &Cx, r: &Call<'_>) -> Result<(), ProviderError> {
        self.0.borrow_mut().remove(r.lookup);
        Ok(())
    }
}

#[tokio::test]
async fn remote_program_replays_the_same_approvals_and_reservations() {
    let (conn, client, grant) = Connection::start().await;
    let (binding, generation) = client.resolve(grant.stage).await.unwrap();
    let mut stack = Stack::new(binding.address().clone());
    stack.add("mail", Queue { delay: 3 });
    stack.add("retry", Queue { delay: 8 });
    let account = Account::default();
    let providers = Providers::new().with_registered::<Queue>(account.clone());
    let bindings = ReferenceBindings::preview(&client, &stack).await.unwrap();
    let secret = Key::generate().unwrap();
    let key = RecordKey::new(binding.stack(), grant.stage, "remote", &secret).unwrap();
    let pin = client
        .pin_resources(&binding, 0, PinId::candidate().unwrap(), || 1000, request(2001))
        .await
        .unwrap();
    let head = serde_json::to_value(pin.head(1000).await.unwrap()).unwrap();
    let read = |_: &str| Err(gesta_iac::dispatch::Error::MissingObject);
    let load = || {
        Snapshot::from_pinned(&binding, generation, pin.snapshot(), &head, [], &key, read).unwrap()
    };
    let (plan, _) = load().plan(&stack, &providers, BTreeMap::new()).unwrap();
    let source = PinnedWriter {
        grant: &grant,
        key: &key,
        bindings: &bindings,
        pin: pin.snapshot(),
        head: &head,
        read: &read,
    };
    let batch = plan
        .compile_pinned(&source, load(), OperationId::candidate().unwrap(), |d| {
            Ok(Quote {
                lookup: d.instance.to_string().into_bytes(),
                outcome_bytes: 8192,
                locator_bytes: 256,
            })
        })
        .unwrap();
    pin.release(request(2002)).await.unwrap();
    let deployment = batch
        .prepare_remote(
            &grant,
            &key,
            Budget { publication_bytes: 131072, emergency_bytes: 8192 },
            RegistryClient::COSTS,
        )
        .unwrap();
    let approvals = deployment.batch().approvals();
    let root = approvals.plan().root().unwrap();
    conn.lose.set(true);
    client.admit_deployment(&grant, &deployment).await.unwrap();
    let op = client.admit_deployment(&grant, &deployment).await.unwrap();
    let Header::Charged(h) = op.recover_header(request(2003)).await.unwrap() else { panic!() };
    assert_eq!(h.phase, WorkPhase::Reserved);
    assert_eq!(h.capacity, deployment.reservation());
    assert_eq!(h.plan_root.as_deref(), Some(root));
    let page = op.recover_plan(root, None, 256, request(2004)).await.unwrap();
    assert_eq!(page.entries.len(), 2);
    for (n, entry) in page.entries.iter().enumerate() {
        let stored = op.recover_intent(root, entry, request(2010 + n as u32)).await.unwrap();
        assert_eq!(stored.frame, approvals.intent(entry.key).unwrap());
        assert!(
            deployment.batch().declarations().iter().any(|r| r.resource() == entry.value.resource
                && r.instance() == Some(entry.value.instance))
        );
    }
    assert!(account.0.borrow().is_empty());
}
