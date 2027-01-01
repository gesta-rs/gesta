use super::{Error, FutureExt, Refusal, World, id};
use gesta_iac::{
    Action, Cx, Diff, Observed, Owner, Prior, Provider, ProviderError, Providers, Stack,
    StageBinding,
    dispatch::{CreateProvider, ExistingProvider, RecoveryRequest},
    record::RecordKey,
    registered::{self, Budget, PinnedWriter, Quote},
    registry::{Lease, ReferenceBindings},
    reservation::Status,
    seal::Key,
};
use gesta_iac_cloudflare::{Queue, QueueAttrs, Queues};
use gesta_state_client::registry::{RegistryClient, operation::ReleaseStatus};
use std::{cell::OnceCell, collections::BTreeMap};

// The ordinary Queues provider does not implement registered dispatch. Use the same
// Cloudflare transport and pin the successful POST's physical id for re-observation.
struct Mail(Queues, OnceCell<QueueAttrs>);
type Call<'a> = RecoveryRequest<'a, Queue, QueueAttrs>;

impl Provider<Queue> for Mail {
    fn diff(&self, new: &Queue, old: &Queue, attrs: Option<&QueueAttrs>) -> Diff {
        self.0.diff(new, old, attrs)
    }

    async fn read(
        &self,
        _: &Cx,
        _: &Queue,
        _: Option<&QueueAttrs>,
    ) -> Result<Observed<QueueAttrs>, ProviderError> {
        panic!("unregistered read")
    }

    async fn reconcile(
        &self,
        _: &Cx,
        _: &Queue,
        _: Option<Prior<'_, Queue>>,
    ) -> Result<QueueAttrs, ProviderError> {
        panic!("unregistered reconcile")
    }

    async fn delete(&self, _: &Cx, _: &Queue, _: Option<&QueueAttrs>) -> Result<(), ProviderError> {
        panic!("unexpected delete")
    }
}

impl CreateProvider<Queue> for Mail {
    fn scope(&self) -> &[u8] {
        b"acme-queues"
    }

    async fn absent(&self, cx: &Cx, r: &Call<'_>) -> Result<bool, ProviderError> {
        assert_eq!(r.lookup, r.props.name.as_deref().unwrap().as_bytes());
        Ok(matches!(self.0.read(cx, r.props, None).await?, Observed::Gone))
    }

    async fn create(&self, cx: &Cx, r: &Call<'_>) -> Result<QueueAttrs, ProviderError> {
        assert_eq!(cx.resource_id(), Some(r.resource));
        let attrs = self.0.reconcile(cx, r.props, None).await?;
        assert_eq!(attrs.name.as_bytes(), r.lookup);
        self.1.set(attrs.clone()).expect("second create");
        Ok(attrs)
    }
}

impl ExistingProvider<Queue> for Mail {
    async fn observe_copy(&self, cx: &Cx, r: &Call<'_>) -> Result<(Owner, String), ProviderError> {
        let created = self.1.get().unwrap();
        let Observed::Found { attrs, owner } = self.0.read(cx, r.props, Some(created)).await?
        else {
            panic!("created queue disappeared")
        };
        assert_eq!(&attrs, created);
        assert_eq!(attrs.name.as_bytes(), r.lookup);
        Ok((owner, attrs.id))
    }

    async fn update_copy(&self, _: &Cx, _: &Call<'_>) -> Result<QueueAttrs, ProviderError> {
        panic!("unexpected update")
    }

    async fn delete_copy(&self, _: &Cx, _: &Call<'_>) -> Result<(), ProviderError> {
        panic!("unexpected delete")
    }
}

pub(super) async fn deploy<F: Future<Output = Result<RegistryClient, Error>>>(
    world: &World,
    binding: &StageBinding,
    named: RegistryClient,
    url: RegistryClient,
    reconnect: impl FnOnce() -> F,
) {
    let stage = binding.stage();
    let secret = Key::generate().unwrap();
    let key = RecordKey::new(binding.stack(), stage, "remote", &secret).unwrap();
    let mut stack = Stack::new(binding.address().clone());
    stack.add("mail", Queue::named("mail"));
    let providers = Providers::new()
        .with_registered::<Queue>(Mail(Queues { api: world.api() }, OnceCell::new()));
    let now = || 1000;
    let first = named.planning_sample(binding, 0, now).await.unwrap();
    let other = url.planning_sample(binding, 0, now).await.unwrap();
    let plan = |sample: &gesta_state_client::registry::pins::PlanningSample| {
        sample.snapshot(&key).unwrap().plan(&stack, &providers, BTreeMap::new()).unwrap().0
    };
    let stale = plan(&first);
    let winner = plan(&other);
    assert_eq!(stale.pin(), winner.pin());
    for preview in [&stale, &winner] {
        let [step] = preview.steps() else { panic!() };
        assert!(matches!(step.action, Action::Create));
        assert_eq!(step.existing, None);
    }
    let lease = |holder: &str, n| Lease {
        store: binding.store(),
        nonce: id(n),
        holder: holder.into(),
        ttl_ms: 60_000,
        binding_generation: binding.generation(),
        membership_generation: winner.pin().membership_generation,
        graph_generation: 1,
    };
    let url_lease = lease("url", 30);
    let named_lease = lease("named", 31);
    {
        let mut winning = Box::pin(url.acquire(stage, &url_lease, id(32)));
        let mut losing = Box::pin(named.acquire(stage, &named_lease, id(33)));
        assert!(winning.as_mut().now_or_never().is_none());
        assert!(losing.as_mut().now_or_never().is_none());
        assert!(winning.as_mut().now_or_never().is_none());
        assert_eq!(losing.await, Err(Error::Registry(Refusal::LeaseBusy)));
        // Drop the URL connection's grant acknowledgement after the fence committed.
    }
    drop(url);
    let url = reconnect().await.unwrap();
    let grant = url.acquire(stage, &url_lease, id(32)).await.unwrap();
    assert_eq!(grant.token, 1);
    let bindings = ReferenceBindings::preview(&url, &stack).await.unwrap();
    let read = |hash: &str| other.read(hash);
    let source = PinnedWriter {
        grant: &grant,
        key: &key,
        bindings: &bindings,
        pin: other.pin(),
        head: other.head(),
        read: &read,
    };
    let batch = winner
        .compile_pinned(&source, other.snapshot(&key).unwrap(), id(34), |_| {
            Ok(Quote { lookup: b"mail".to_vec(), outcome_bytes: 8192, locator_bytes: 256 })
        })
        .unwrap();
    let [row] = batch.declarations() else { panic!() };
    let resource = row.resource();
    let instance = row.instance().unwrap();
    let deployment = batch
        .prepare_remote(
            &grant,
            &key,
            Budget { publication_bytes: 131072, emergency_bytes: 8192 },
            RegistryClient::COSTS,
        )
        .unwrap();
    let op = url.admit_deployment(&grant, &deployment).await.unwrap();
    assert!(world.cloud.queues.borrow().is_empty());
    let candidate = op.apply_deployment(&deployment, &key, &read).await.unwrap();
    let (checkpoint, manifest) = op.stage_candidate(&candidate).await.unwrap();
    let published = op.finish_publication(&checkpoint, &manifest).await.unwrap();
    assert_eq!(published.receipt.revision, 1);
    let active = url.operation(stage, &published.grant, deployment.opening()).unwrap();
    assert!(matches!(
        active.begin_capacity_release(id(35)).await.unwrap(),
        ReleaseStatus::Released { released: true }
    ));
    url.release(&published.grant, id(36)).await.unwrap();

    let grant = named.acquire(stage, &lease("named", 37), id(38)).await.unwrap();
    let current = named.planning_sample(binding, 1, now).await.unwrap();
    let bindings = ReferenceBindings::preview(&named, &stack).await.unwrap();
    let source = PinnedWriter {
        grant: &grant,
        key: &key,
        bindings: &bindings,
        pin: current.pin(),
        head: current.head(),
        read: &|hash| current.read(hash),
    };
    let snapshot = current.snapshot(&key).unwrap();
    {
        let mut rows = snapshot.declarations().rows();
        let row = rows.next().unwrap();
        assert!(rows.next().is_none());
        assert_eq!(row.status(), Status::Published);
        assert_eq!((row.resource(), row.instance()), (resource, Some(instance)));
    }
    let current_copy =
        snapshot.resource(resource).unwrap().payload().unwrap()["current"].map().unwrap();
    let attrs: QueueAttrs = serde_json::from_slice(current_copy["attrs"].bytes().unwrap()).unwrap();
    assert_eq!(attrs.id, world.cloud.queue_named("mail"));
    let owner = snapshot.owner(resource).unwrap();
    assert_eq!((owner.resource(), owner.operation()), (resource, id(34)));
    let [copy] = owner.instances() else { panic!() };
    assert_eq!(copy.id, instance);
    let before_replan = world.cloud.request_count();
    assert!(matches!(
        stale.compile_pinned(&source, snapshot, id(39), |_| panic!("stale quote")),
        Err(registered::Error::Stale)
    ));
    let fresh = plan(&current);
    let [step] = fresh.steps() else { panic!() };
    assert!(matches!(step.action, Action::Noop));
    assert_eq!(step.existing, Some(resource));
    let unchanged = fresh
        .compile_pinned(&source, current.snapshot(&key).unwrap(), id(40), |_| panic!("new copy"))
        .unwrap();
    assert!(unchanged.declarations().is_empty());
    assert!(unchanged.approvals().order().is_empty());
    named.release(&grant, id(41)).await.unwrap();
    assert_eq!(world.cloud.request_count(), before_replan);
    assert_eq!(world.cloud.queues.borrow().len(), 1);
    assert_eq!(world.cloud.requests.borrow().iter().filter(|r| *r == "POST /queues").count(), 1);
}
