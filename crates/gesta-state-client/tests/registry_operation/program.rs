use super::*;
use gesta_iac::{
    Cx, Observed, Owner, Prior, Provider, ProviderError, Providers, Resource, Stack,
    dispatch::{
        CreateProvider, ExistingProvider, JournalEntry, JournalReader, Recovery, RecoveryRequest,
        dirty_root,
    },
    identity::PinId,
    record::RecordKey,
    registered::{Budget, PinnedWriter, Quote, Snapshot},
    registry::ReferenceBindings,
    seal::Key,
};
use gesta_state_client::registry::operation::{Header, Outcome, WorkPhase};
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
struct Account(Rc<RefCell<BTreeMap<Vec<u8>, Value>>>, Rc<Cell<Option<gesta_iac::Diff>>>);
impl Provider<Queue> for Account {
    fn diff(&self, new: &Queue, old: &Queue, _: Option<&Value>) -> gesta_iac::Diff {
        if let Some(diff) = self.1.get() {
            diff
        } else if new.delay == old.delay {
            gesta_iac::Diff::Noop
        } else if new.delay >= 10 {
            gesta_iac::Diff::Replace { delete_first: new.delay == 10 }
        } else {
            gesta_iac::Diff::Update
        }
    }
    async fn recover(&self, _: &Cx, r: Call<'_>) -> Result<Recovery<Value>, ProviderError> {
        Ok(self.0.borrow().get(r.lookup).cloned().map_or(Recovery::Inconclusive, Recovery::Applied))
    }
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
        if r.props.delay == 8 {
            return Err(ProviderError::new("lost create reply"));
        }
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
    run(client, grant, || 1000, || conn.lose.set(true)).await;
}

#[tokio::test]
#[ignore = "requires a fresh local v2-test-store Worker on GESTA_V2_TEST_PORT"]
async fn registered_program_on_local_workerd() {
    use gesta_iac::registry::{Lease, intent::Request as Mutation};
    use gesta_state_client::{HttpTransport, STATE_TOKEN};
    struct Local(HttpTransport, Rc<Cell<bool>>);
    impl StateTransport for Local {
        fn send<'a>(&'a self, req: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
            Box::pin(async move {
                let reply = self.0.send(req).await?;
                if self.1.replace(false) {
                    return Err("lost reply".into());
                }
                Ok(reply)
            })
        }
        fn sleep(&self, d: Duration) -> LocalBoxFuture<'static, ()> {
            self.0.sleep(d)
        }
    }
    let port = std::env::var("GESTA_V2_TEST_PORT").unwrap().parse::<u16>().unwrap();
    let token = std::env::var(STATE_TOKEN).unwrap();
    let lose = Rc::new(Cell::new(false));
    let local = Local(HttpTransport::new(&format!("http://127.0.0.1:{port}")), lose.clone());
    let client = RegistryClient::connect(local, token, None).await.unwrap();
    let dir = intents::Directory::new();
    for (name, kind) in [
        ("bootstrap", "initialize"),
        ("create-project", "create_project"),
        ("binding-new", "register"),
    ] {
        let mut input = body(name);
        input["request"] = json!(id(name));
        input["kind"] = json!(kind);
        let mutation: Mutation = serde_json::from_value(input).unwrap();
        client.send(dir.prepare(name, mutation)).await.unwrap();
    }
    let mut lease: Lease = serde_json::from_value(body("initial-lease")).unwrap();
    lease.ttl_ms = 60_000;
    let stage = serde_json::from_value(body("binding-new")["stage"].take()).unwrap();
    let grant = client.acquire(stage, &lease, id("initial-lease")).await.unwrap();
    let now = || u64::try_from(std::time::UNIX_EPOCH.elapsed().unwrap().as_millis()).unwrap();
    run(client, grant, now, || lose.set(true)).await;
}

async fn run(client: RegistryClient, grant: Grant, now: impl Fn() -> u64, lose: impl Fn()) {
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
        .pin_resources(&binding, 0, PinId::candidate().unwrap(), &now, request(2001))
        .await
        .unwrap();
    let head = serde_json::to_value(pin.head(now()).await.unwrap()).unwrap();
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
    lose();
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
    let mut members =
        deployment.batch().declarations().iter().map(|r| r.resource()).collect::<Vec<_>>();
    members.sort();
    let root = dirty_root(members.iter().copied()).unwrap();
    let mark = op.mark_dirty(0, &members, root.as_deref(), request(2030)).await.unwrap();
    let reader = JournalReader {
        plan: approvals.plan(),
        binding: &binding,
        key: &key,
        predecessor: 0,
        reservation: deployment.reservation(),
    };
    let mut lost = None;
    for e in &page.entries {
        let frame = deployment.pending(e.key).unwrap();
        let row = deployment
            .batch()
            .declarations()
            .iter()
            .find(|r| r.resource() == e.value.resource)
            .unwrap();
        let entry = JournalEntry {
            stage: grant.stage,
            operation: reader.plan.operation(),
            resource: row.resource(),
            dispatch: e.key,
            predecessor: 0,
            outcome: "pending".into(),
            length: frame.len() as u64,
            version: gesta_state::v2::objects::digest(frame),
        };
        let j = reader.open(&entry, approvals.intent(e.key).unwrap(), frame, &[]).unwrap();
        let wrong = deployment
            .batch()
            .declarations()
            .iter()
            .find(|other| other.resource() != row.resource())
            .unwrap();
        assert_eq!(
            op.dispatch_create(&providers, wrong, &j, Some((frame, mark.generation))).await,
            Err(Error::Registry(Refusal::ReservationMismatch))
        );
        let outcome =
            op.dispatch_create(&providers, row, &j, Some((frame, mark.generation))).await.unwrap();
        if row.key().segment.name.as_str() == "retry" {
            assert_eq!(outcome, Outcome::Unknown);
            lost = Some((row, e.key))
        } else {
            assert_eq!(outcome, Outcome::Observed)
        }
    }
    assert!(lost.is_some());
    let candidate = op.apply_deployment(&deployment, &key, &read).await.unwrap();
    let Header::Charged(h) = op.recover_header(request(2034)).await.unwrap() else { panic!() };
    let page = op
        .recover_journal_page(h.journal_root.as_ref().unwrap(), 0, 10, None, request(2035))
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 2);
    assert!(page.entries.iter().all(|e| e.outcome == "observed"));
    assert_eq!(account.0.borrow().len(), 2);
    use gesta_state_client::registry::{operation::Verification, pins::ResourcePage};
    lose();
    let (checkpoint, manifest) = op.stage_candidate(&candidate).await.unwrap();
    let progress = op.prepare(&checkpoint, &manifest, request(2036)).await.unwrap();
    assert!(!matches!(progress, Verification::Verified { .. }));
    op.verify(&manifest, &progress, 1, request(2040)).await.unwrap();
    let published = op.finish_publication(&checkpoint, &manifest).await.unwrap();
    assert_eq!(published.receipt.revision, 1);
    let retry = op.finish_publication(&checkpoint, &manifest).await.unwrap();
    assert_eq!(retry.receipt, published.receipt);
    let pin = client
        .pin_resources(&binding, 1, PinId::candidate().unwrap(), &now, request(2064))
        .await
        .unwrap();
    let head = pin.head(now()).await.unwrap();
    assert_eq!(head.deployment, 1);
    let ResourcePage::Leaf { entries } =
        pin.page(&head.roots.resources.unwrap(), now()).await.unwrap()
    else {
        panic!()
    };
    assert_eq!(entries.len(), 2);
    for entry in entries {
        let frame = pin.version(&entry.value, now()).await.unwrap();
        let slot = gesta_iac::record::Slot::new("resource", entry.key, None).unwrap();
        let record = key.open(&frame, &slot).unwrap();
        let current = record.payload().unwrap()["current"].map().unwrap();
        let attrs: Value = serde_json::from_slice(current["attrs"].bytes().unwrap()).unwrap();
        assert_eq!(account.0.borrow().get(current["lookup"].bytes().unwrap()), Some(&attrs));
    }
    pin.release(request(2065)).await.unwrap();
    let sampled = client.planning_sample(&binding, 1, &now).await.unwrap();
    let (next, _) =
        sampled.snapshot(&key).unwrap().plan(&stack, &providers, BTreeMap::new()).unwrap();
    let read = |id: &str| sampled.read(id);
    let source = PinnedWriter {
        grant: &grant,
        key: &key,
        bindings: &bindings,
        pin: sampled.pin(),
        head: sampled.head(),
        read: &read,
    };
    let unchanged = next
        .compile_pinned(
            &source,
            sampled.snapshot(&key).unwrap(),
            OperationId::candidate().unwrap(),
            |_| panic!("no new copy"),
        )
        .unwrap();
    assert!(unchanged.approvals().order().is_empty());
    let mut update = Stack::new(binding.address().clone());
    update.add("mail", Queue { delay: 4 });
    update.add("retry", Queue { delay: 8 });
    let (next, _) =
        sampled.snapshot(&key).unwrap().plan(&update, &providers, BTreeMap::new()).unwrap();
    let batch = next
        .compile_pinned(
            &source,
            sampled.snapshot(&key).unwrap(),
            OperationId::candidate().unwrap(),
            |d| {
                Ok(Quote {
                    lookup: d.pinned.unwrap().to_vec(),
                    outcome_bytes: 8192,
                    locator_bytes: 256,
                })
            },
        )
        .unwrap();
    assert_eq!(batch.approvals().order().len(), 1);
    assert!(batch.declarations().is_empty());
    let deployment = batch
        .prepare_remote(
            &grant,
            &key,
            Budget { publication_bytes: 131072, emergency_bytes: 8192 },
            RegistryClient::COSTS,
        )
        .unwrap();
    let op = client.admit_deployment(&grant, &deployment).await.unwrap();
    let approvals = deployment.batch().approvals();
    let plan = approvals.plan();
    let p = op.recover_plan(plan.root().unwrap(), None, 1, request(2100)).await.unwrap();
    let resource = p.entries[0].value.resource;
    let candidate = op.apply_deployment(&deployment, &key, &read).await.unwrap();
    let (checkpoint, manifest) = op.stage_candidate(&candidate).await.unwrap();
    assert!(manifest.delta_root.is_none());
    let published = op.finish_publication(&checkpoint, &manifest).await.unwrap();
    assert_eq!(published.receipt.revision, 2);
    let after = client.planning_sample(&binding, 2, &now).await.unwrap();
    assert_eq!(after.head()["roots"]["ownership"], sampled.head()["roots"]["ownership"]);
    assert_eq!(after.head()["roots"]["evidence"], sampled.head()["roots"]["evidence"]);
    let old = sampled.snapshot(&key).unwrap();
    let current = after.snapshot(&key).unwrap();
    assert_eq!(current.owner(resource), old.owner(resource));
    let delay = |snapshot: &Snapshot| {
        let copy =
            snapshot.resource(resource).unwrap().payload().unwrap()["current"].map().unwrap();
        serde_json::from_slice::<Value>(copy["attrs"].bytes().unwrap()).unwrap()["delay"]
            .as_u64()
            .unwrap()
    };
    assert_eq!((delay(&old), delay(&current)), (3, 4));
    let (noop, _) = current.plan(&update, &providers, BTreeMap::new()).unwrap();
    assert!(noop.steps().iter().all(|s| matches!(s.action, gesta_iac::Action::Noop)));
    for (rev, delay, expected) in [
        (2, Some(10), 2),
        (3, Some(11), 3),
        (4, Some(11), 2),
        (5, None, 1),
        (6, None, 1),
        (7, Some(8), 2),
        (8, None, 2),
    ] {
        let sample = client.planning_sample(&binding, rev, &now).await.unwrap();
        let mut desired = Stack::new(binding.address().clone());
        if let Some(delay) = delay {
            let handle = desired.add("mail", Queue { delay });
            if rev == 7 {
                desired.retain(&handle);
            }
        }
        desired.add("retry", Queue { delay: 8 });
        let (preview, _) =
            sample.snapshot(&key).unwrap().plan(&desired, &providers, BTreeMap::new()).unwrap();
        let read = |id: &str| sample.read(id);
        let pinned = PinnedWriter {
            grant: &grant,
            key: &key,
            bindings: &bindings,
            pin: sample.pin(),
            head: sample.head(),
            read: &read,
        };
        let batch = preview
            .compile_pinned(
                &pinned,
                sample.snapshot(&key).unwrap(),
                OperationId::candidate().unwrap(),
                |d| {
                    Ok(Quote {
                        lookup: d
                            .pinned
                            .map_or_else(|| d.instance.to_string().into_bytes(), <[u8]>::to_vec),
                        outcome_bytes: 8192,
                        locator_bytes: 256,
                    })
                },
            )
            .unwrap();
        let deployment = batch
            .prepare_remote(
                &grant,
                &key,
                Budget { publication_bytes: 131072, emergency_bytes: 8192 },
                RegistryClient::COSTS,
            )
            .unwrap();
        let op = client.admit_deployment(&grant, &deployment).await.unwrap();
        if rev == 7 {
            assert!(matches!(
                op.apply_deployment(&deployment, &key, &read).await,
                Err(Error::OutcomeUnknown)
            ));
        }
        let candidate = op.apply_deployment(&deployment, &key, &read).await.unwrap();
        if rev == 8 {
            let Header::Charged(h) = op.recover_header(request(2200)).await.unwrap() else {
                panic!()
            };
            assert!(h.journal_root.is_none());
            let page = op
                .recover_plan(h.plan_root.as_deref().unwrap(), None, 1, request(2201))
                .await
                .unwrap();
            assert_eq!(
                page.entries[0].value.action,
                gesta_state_client::registry::operation::PlanAction::Retain
            );
            let prior = sample.snapshot(&key).unwrap();
            let managed = prior.owner(page.entries[0].value.resource).unwrap();
            assert_ne!(managed.resource(), resource);
            assert!(
                account.0.borrow().contains_key(managed.instances()[0].id.to_string().as_bytes())
            );
        }
        let (ck, m) = op.stage_candidate(&candidate).await.unwrap();
        let result = op.finish_publication(&ck, &m).await.unwrap();
        assert_eq!(result.receipt.revision, rev + 1);
        assert_eq!(account.0.borrow().len(), expected);
        let next = client.planning_sample(&binding, rev + 1, &now).await.unwrap();
        let snapshot = next.snapshot(&key).unwrap();
        assert_eq!(snapshot.owner(resource).is_some(), rev < 5);
        if rev == 8 {
            let (plan, _) = snapshot.plan(&desired, &providers, BTreeMap::new()).unwrap();
            assert!(plan.steps().iter().all(|s| matches!(s.action, gesta_iac::Action::Noop)));
        } else if rev == 2 || rev == 3 {
            assert_ne!(snapshot.owner(resource), sample.snapshot(&key).unwrap().owner(resource));
        }
    }
    client.release(&grant, request(2066)).await.unwrap();
    let mut stale = Stack::new(binding.address().clone());
    stale.add("retry", Queue { delay: 8 });
    let old = client.preview(&stale, &providers, &key, BTreeMap::new(), &now).await.unwrap();
    assert_eq!(old.revision(), 9);
    assert!(old.plan().steps().iter().all(|s| matches!(s.action, gesta_iac::Action::Noop)));
    let mut lease: gesta_iac::registry::Lease =
        serde_json::from_value(body("initial-lease")).unwrap();
    lease.ttl_ms = 60_000;
    let prior = account.0.borrow().clone();
    for (rev, diff) in [(9, gesta_iac::Diff::Noop), (10, gesta_iac::Diff::Update)] {
        let mut desired = Stack::new(binding.address().clone());
        desired.add("retry", Queue { delay: 12 });
        let preview =
            client.preview(&desired, &providers, &key, BTreeMap::new(), &now).await.unwrap();
        assert_eq!(preview.revision(), rev);
        lease.nonce = OperationId::candidate().unwrap();
        let session = preview.acquire(&lease, &now).await.unwrap();
        let mut quote = |d: gesta_iac::registered::Destination<'_>| {
            account.1.set(Some(diff));
            Ok(Quote {
                lookup: d.instance.to_string().into_bytes(),
                outcome_bytes: 8192,
                locator_bytes: 256,
            })
        };
        let (deployment, sample) = session
            .prepare(
                &key,
                OperationId::candidate().unwrap(),
                Budget { publication_bytes: 131072, emergency_bytes: 8192 },
                &mut quote,
                &now,
            )
            .await
            .unwrap();
        let op = client.admit_deployment(session.grant(), &deployment).await.unwrap();
        let read = |id: &str| sample.read(id);
        let candidate = op.apply_deployment(&deployment, &key, &read).await.unwrap();
        let (ck, m) = op.stage_candidate(&candidate).await.unwrap();
        assert!(m.delta_root.is_none());
        op.finish_publication(&ck, &m).await.unwrap();
        session.release(OperationId::candidate().unwrap()).await.unwrap();
        account.1.set(None);
        let copies = account.0.borrow();
        assert!(prior.keys().eq(copies.keys()));
        if rev == 9 {
            assert_eq!(*copies, prior)
        } else {
            assert!(copies.values().any(|attrs| attrs["delay"] == 12))
        }
    }
    lease.nonce = OperationId::candidate().unwrap();
    assert!(matches!(old.acquire(&lease, &now).await, Err(Error::Registry(Refusal::Restart))));
}
