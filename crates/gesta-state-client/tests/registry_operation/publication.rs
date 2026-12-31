use super::journal::apply;
use super::*;
use gesta_iac::{
    dispatch::{Error as Dispatch, JournalWrite, ObligationUpdate},
    reservation::Row,
};
use gesta_state_client::registry::operation::{
    Checkpoint, Decision, JournalMutation, Manifest, Operation, Outcome, Verification,
};

pub(super) async fn stage(op: &Operation<'_>, name: &str) {
    let mut input = body(name);
    let kind = input["kind"].take();
    let actual = if let Some(encoded) = input["bytes"].as_str() {
        let bytes = transport::decode(encoded).unwrap();
        op.stage_version(serde_json::from_value(kind).unwrap(), &bytes, id(name)).await.unwrap().id
    } else {
        op.stage_object(serde_json::from_value(kind).unwrap(), input["object"].take(), id(name))
            .await
            .unwrap()
            .id
    };
    assert_eq!(actual, input["id"]);
}

pub(super) async fn plan(op: &Operation<'_>, grant: &Grant, open: &Open, name: &str, freeze: &str) {
    let mut input = body(name);
    let page = transport::canonical(&input["object"].take()).unwrap();
    let root = input["id"].as_str().unwrap();
    let plan = FrozenPlan::verify(grant.stage, open.operation, root, |key| {
        (key == root).then_some(page.as_slice())
    })
    .unwrap();
    stage(op, name).await;
    op.freeze_plan(&plan, id(freeze)).await.unwrap();
    op.admit_bounds(&plan, open.operation).await.unwrap();
}

pub(super) async fn reserve_create(
    op: &Operation<'_>,
    grant: &Grant,
    open: &Open,
    row: &Row,
) -> u64 {
    let opening = op.open(id("first-open")).await.unwrap();
    let (bounds, reservation) = quote();
    op.reserve_capacity(bounds, reservation, id("reserve-capacity")).await.unwrap();
    stage(op, "put-first-deploy-race-approved-intent").await;
    plan(op, grant, open, "put-first-deploy-race-plan", "first-freeze").await;
    let claim = op.reserve_owner(row, id("reserve-owner")).await.unwrap();
    assert_eq!(claim.declaration, *row);
    assert_eq!(claim.owner_generation, 1);
    opening.dirty.generation
}

pub(super) async fn pending_create(
    client: &RegistryClient,
    grant: &Grant,
    open: &Open,
    row: &Row,
) -> String {
    let op = client.operation(grant.stage, grant, open).unwrap();
    let generation = reserve_create(&op, grant, open, row).await;
    let mark = op
        .mark_dirty(
            generation,
            &[row.resource()],
            body("first-mark")["root"].as_str(),
            id("first-mark"),
        )
        .await
        .unwrap();
    journal(&op, "record-create", Outcome::Pending, None, Some(mark.generation)).await
}

pub(super) async fn journal(
    op: &Operation<'_>,
    name: &str,
    outcome: Outcome,
    expected: Option<&str>,
    dirty_generation: Option<u64>,
) -> String {
    let mut input = body(name);
    let frame = transport::decode(input["record"].as_str().unwrap()).unwrap();
    let mutation = JournalMutation {
        resource: serde_json::from_value(input["resource"].take()).unwrap(),
        dispatch: serde_json::from_value(input["dispatch"].take()).unwrap(),
        outcome,
        write: JournalWrite { frame: &frame, expected, dirty_generation },
        resolution_root: None,
    };
    op.record_journal(&mutation, id(name)).await.unwrap().version
}

pub(super) async fn publish_observation(
    conn: &Connection,
    op: &Operation<'_>,
    pending: &str,
) -> Manifest {
    journal(op, "record-create-observed", Outcome::Observed, Some(pending), None).await;
    for kind in [
        "resource",
        "resources",
        "ownership",
        "owner-delta",
        "inventory",
        "affected",
        "evidence",
        "evidence-index",
        "head",
    ] {
        stage(op, &format!("put-first-deploy-race-{kind}")).await;
    }
    let checkpoint: Checkpoint =
        serde_json::from_value(body("first-checkpoint")["checkpoint"].take()).unwrap();
    let manifest: Manifest =
        serde_json::from_value(body("first-prepare")["manifest"].take()).unwrap();
    assert_eq!(op.result(&manifest).await, Err(Error::NotFound));
    conn.lose.set(true);
    assert_eq!(
        op.checkpoint(&checkpoint, id("first-checkpoint")).await.unwrap(),
        manifest.checkpoint
    );
    let start = op.prepare(&checkpoint, &manifest, id("first-prepare")).await.unwrap();
    let Verification::Inventory(p) = &start else { panic!() };
    assert_eq!(p.version, 0);
    assert_eq!(
        p.frontier.as_deref(),
        case("first-prepare")["expect"]["ok"]["body"]["frontier"].as_str()
    );
    conn.lose.set(true);
    let walk = op.verify(&manifest, &start, 2, id("first-verify-0")).await.unwrap();
    assert!(matches!(&walk,Verification::Walk(p) if p.version==1 && p.offset==2));
    conn.corrupt.set(Some(|r| r["manifest"] = json!("0".repeat(64))));
    assert_eq!(
        op.verify(&manifest, &walk, 2, id("first-verify-1")).await.unwrap_err(),
        Error::InvalidResponse
    );
    let proof = op.verify(&manifest, &walk, 2, id("first-verify-1")).await.unwrap();
    assert!(
        matches!(&proof,Verification::Verified{checkpoint,..} if *checkpoint==manifest.checkpoint)
    );
    assert_eq!(op.swap(&manifest, id("local-swap")).await, Err(Error::WrongAuthority));
    conn.lose.set(true);
    assert_eq!(
        op.decide(&manifest, id("first-decide")).await.unwrap(),
        Decision::Decided { gate_sequence: 1 }
    );
    assert_eq!(
        op.release_capacity(id("first-release")).await,
        Err(Error::Registry(Refusal::Incomplete))
    );
    manifest
}

#[tokio::test]
async fn terminal_resume_preserves_the_fence_and_only_then_allows_release() {
    for takeover in [false, true] {
        let (conn, client, grant) = Connection::start().await;
        let open = open();
        let row: Row = serde_json::from_value(
            case("reserve-owner")["expect"]["ok"]["body"]["declaration"].take(),
        )
        .unwrap();
        let pending = pending_create(&client, &grant, &open, &row).await;
        let original = client.operation(grant.stage, &grant, &open).unwrap();
        let manifest = publish_observation(&conn, &original, &pending).await;
        assert_eq!(
            original.abort_prepared(&manifest, id("first-abort")).await.unwrap_err(),
            Error::Decided
        );
        let writer = if takeover {
            original.resume(&manifest, id("first-completed")).await.unwrap();
            conn.server.set_now(grant.expires_ms);
            let lease = serde_json::from_value(body("takeover")).unwrap();
            let next = client.acquire(grant.stage, &lease, id("takeover")).await.unwrap();
            assert_eq!(next.mode, Mode::RecoveryOnly);
            let recovery = client.operation(next.stage, &next, &open).unwrap();
            assert_eq!(recovery.result(&manifest).await.unwrap().revision, 1);
            assert_eq!(
                recovery.release_capacity(id("first-release")).await,
                Err(Error::Registry(Refusal::Incomplete))
            );
            next
        } else {
            grant
        };
        let op = client.operation(writer.stage, &writer, &open).unwrap();
        conn.corrupt.set(Some(|r| r["revision"] = json!(2)));
        assert_eq!(
            op.resume(&manifest, id("first-resume")).await.unwrap_err(),
            Error::InvalidResponse
        );
        conn.lose.set(true);
        let resumed = op.resume(&manifest, id("first-resume")).await.unwrap();
        assert!(!conn.lose.get());
        assert_eq!(resumed.receipt.manifest, body("first-resume")["manifest"]);
        let mut expected = writer.clone();
        expected.operation = None;
        expected.mode = Mode::Active;
        assert_eq!(resumed.grant.as_ref(), &expected);
        if takeover {
            assert_eq!(
                op.release_capacity(id("first-release")).await,
                Err(Error::Registry(Refusal::GrantMismatch))
            );
        }
        let active = client.operation(writer.stage, &resumed.grant, &open).unwrap();
        conn.lose.set(true);
        active.release_capacity(id("first-release")).await.unwrap();
        assert_eq!(active.result(&manifest).await.unwrap(), resumed.receipt);
    }
}

fn proposal(name: &str) -> ObligationUpdate {
    let mut input = body(name);
    input.as_object_mut().unwrap().remove("grant");
    serde_json::from_value(input).unwrap()
}

#[tokio::test]
async fn obligations_track_unknown_failed_and_blocked_work_across_takeover() {
    let (conn, client, grant) = Connection::start().await;
    let open = open();
    let op = client.operation(grant.stage, &grant, &open).unwrap();
    for name in [
        "partial-open",
        "reserve-capacity",
        "put-partial-deployment-approved-intent",
        "put-partial-deployment-approved-intent-2",
        "put-partial-deployment-approved-intent-3",
        "put-partial-deployment-approved-intent-4",
    ] {
        apply(&conn, &grant, name);
    }
    plan(&op, &grant, &open, "put-partial-deployment-plan", "partial-freeze").await;
    apply(&conn, &grant, "reserve-owner");
    for (index, name, instance) in
        [(1, "peer", "cccccccccccccccc"), (2, "refused", "dddddddddddddddd")]
    {
        let mut row = case("reserve-owner")["expect"]["ok"]["body"]["declaration"].take();
        row["resource"] = body(&format!("record-multi-start-{index}"))["resource"].take();
        row["instance"] = json!(instance);
        row["key"]["name"] = json!(name);
        op.reserve_owner(
            &serde_json::from_value(row).unwrap(),
            format!("{index:032x}").parse().unwrap(),
        )
        .await
        .unwrap();
    }
    apply(&conn, &grant, "partial-mark");
    for step in ["start", "end"] {
        for index in 0..3 {
            apply(&conn, &grant, &format!("record-multi-{step}-{index}"));
        }
    }
    conn.server.set_now(grant.expires_ms);
    let lease = serde_json::from_value(body("takeover")).unwrap();
    let next = client.acquire(grant.stage, &lease, id("takeover")).await.unwrap();
    let recovery = client.operation(grant.stage, &next, &open).unwrap();
    let update = proposal("recovery-obligations");
    conn.lose.set(true);
    let root =
        recovery.record_obligations(&update, id("recovery-obligations")).await.unwrap().unwrap();
    assert_eq!(root, body("recover-obligations-0")["root"]);
    let first =
        recovery.recover_obligations(&root, None, 2, id("recover-obligations-0")).await.unwrap();
    let last = recovery
        .recover_obligations(&root, first.next, 2, id("recover-obligations-1"))
        .await
        .unwrap();
    assert!(last.next.is_none());
    assert!(first.entries.into_iter().chain(last.entries).eq(update.entries));
    apply(&conn, &next, "record-multi-resolved");
    let stale = proposal("stale-expected_journal");
    assert_eq!(
        recovery.record_obligations(&stale, id("stale-expected_journal")).await,
        Err(Error::Registry(Refusal::Dispatch(Dispatch::StaleObligations)))
    );
    let settled = proposal("settle-obligations");
    let fresh =
        recovery.record_obligations(&settled, id("settle-obligations")).await.unwrap().unwrap();
    assert_ne!(fresh, root);
    assert_eq!(
        recovery
            .recover_obligations(&root, None, 2, id("recover-obligations-0"))
            .await
            .unwrap_err(),
        Error::NotReachable
    );
}
