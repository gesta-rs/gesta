use super::*;
use gesta_iac::dispatch::JournalWrite;
use gesta_state_client::registry::operation::JournalMutation;

#[tokio::test]
async fn takeover_distinguishes_unadmitted_slots_from_a_lost_reply() {
    let (conn, client, grant) = Connection::start().await;
    let (binding, _) = client.resolve(grant.stage).await.unwrap();
    let mut stack = Stack::new(binding.address().clone());
    stack.add("one", Queue { delay: 1 });
    stack.add("two", Queue { delay: 2 });
    stack.add("lost", Queue { delay: 8 });
    let account = Account { scope: b"native-queue", ..Account::default() };
    let providers = Providers::new().with_registered::<Queue>(account.clone());
    let bindings = ReferenceBindings::preview(&client, &stack).await.unwrap();
    let secret = Key::generate().unwrap();
    let key = RecordKey::new(binding.stack(), grant.stage, "remote", &secret).unwrap();
    let sample = client.planning_sample(&binding, 0, || 1000).await.unwrap();
    let read = |id: &str| sample.read(id);
    let source = PinnedWriter {
        grant: &grant,
        key: &key,
        bindings: &bindings,
        pin: sample.pin(),
        head: sample.head(),
        read: &read,
    };
    let (plan, _) =
        sample.snapshot(&key).unwrap().plan(&stack, &providers, BTreeMap::new()).unwrap();
    let deployment = plan
        .compile_pinned(
            &source,
            sample.snapshot(&key).unwrap(),
            OperationId::candidate().unwrap(),
            |d| {
                Ok(Quote {
                    lookup: d.instance.to_string().into_bytes(),
                    outcome_bytes: 8192,
                    locator_bytes: 256,
                })
            },
        )
        .unwrap()
        .prepare_remote(
            &grant,
            &key,
            Budget { publication_bytes: 131072, emergency_bytes: 8192 },
            RegistryClient::COSTS,
        )
        .unwrap();
    let op = client.admit_deployment(&grant, &deployment).await.unwrap();
    let batch = deployment.batch();
    let calls = deployment.calls(&key).unwrap();
    let mut members: Vec<_> = batch.declarations().iter().map(|r| r.resource()).collect();
    members.sort_unstable();
    let root = dirty_root(members.iter().copied()).unwrap();
    let dirty = op.mark_dirty(0, &members, root.as_deref(), request(3000)).await.unwrap();
    let mut pending = Vec::new();
    for &dispatch in batch.approvals().order() {
        let resource = calls.step(dispatch).unwrap().resource;
        let row = batch.declarations().iter().find(|r| r.resource() == resource).unwrap();
        let frame = deployment.pending(dispatch).unwrap();
        if row.key().segment.name.as_str() == "lost" {
            let entry = JournalEntry {
                stage: grant.stage,
                operation: deployment.opening().operation,
                resource,
                dispatch,
                predecessor: 0,
                outcome: "pending".into(),
                length: frame.len() as u64,
                version: gesta_state::v2::objects::digest(frame),
            };
            let journal = calls.open(&entry, frame, |_| None).unwrap();
            assert_eq!(
                op.dispatch_create(&providers, row, &journal, Some((frame, dirty.generation)))
                    .await
                    .unwrap(),
                Outcome::Unknown
            );
        } else {
            let mutation = JournalMutation {
                resource,
                dispatch,
                outcome: Outcome::Pending,
                write: JournalWrite {
                    frame,
                    expected: None,
                    dirty_generation: Some(dirty.generation),
                },
                resolution_root: None,
            };
            op.record_journal(&mutation, OperationId::candidate().unwrap()).await.unwrap();
            pending.push(mutation);
        }
    }
    conn.server.set_now(grant.expires_ms);
    let lease = serde_json::from_value(body("takeover")).unwrap();
    let next = client.acquire(grant.stage, &lease, id("takeover")).await.unwrap();
    let recovery = client.operation(grant.stage, &next, deployment.opening()).unwrap();
    assert_eq!(
        recovery.admit_dispatch(&pending[0], request(3001)).await,
        Err(Error::OutcomeUnknown)
    );
    assert_eq!(account.copies.borrow().len(), 1);
    recovery.apply_deployment(&deployment, &key, &read).await.unwrap();
    assert_eq!(account.copies.borrow().len(), 3);
    for mutation in pending {
        assert!(
            recovery.admit_dispatch(&mutation, OperationId::candidate().unwrap()).await.is_err()
        );
    }
}
