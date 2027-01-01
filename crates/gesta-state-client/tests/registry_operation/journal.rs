use super::*;
use gesta_iac::{
    dispatch::{Error as Dispatch, JournalWrite, dirty_root},
    reservation::Row,
};
use gesta_state_client::registry::operation::{Header, JournalMutation, Outcome, Verification};

pub(super) fn apply(conn: &Connection, grant: &Grant, name: &str) {
    let input = &case(name)["input"]["request"];
    let mut body = input["body"].clone();
    body["grant"] = json!(grant);
    let req = Request::new(Method::Post, input["path"].as_str().unwrap())
        .header("authorization", "Bearer test")
        .header(PROTOCOL_HEADER, "2")
        .header(REQUEST_HEADER, id(name).to_string())
        .header(LEASE_HEADER, grant.token.to_string())
        .json(&body);
    let reply = conn.server.serve(&req);
    assert_eq!(reply.status, 200, "{name}: {}", String::from_utf8_lossy(&reply.body));
}
async fn admitted() -> (Connection, RegistryClient, Grant) {
    let (conn, client, grant) = Connection::start().await;
    for name in [
        "first-open",
        "reserve-capacity",
        "put-first-deploy-race-approved-intent",
        "put-first-deploy-race-plan",
        "first-freeze",
        "admit-plan",
    ] {
        apply(&conn, &grant, name);
    }
    (conn, client, grant)
}
fn frame(name: &str) -> Vec<u8> {
    transport::decode(body(name)["record"].as_str().unwrap()).unwrap()
}

#[tokio::test]
async fn renewed_authority_replays_the_opening_but_cannot_change_its_arguments() {
    let (conn, client, grant) = admitted().await;
    let mut input = open();
    let request_id = id("first-open");
    conn.server.advance(1000);
    let renewed = client.renew(&grant, 60000, request(9281)).await.unwrap();
    let original = client.operation(grant.stage, &grant, &input).unwrap();
    assert_eq!(
        original.open(request_id).await.unwrap_err(),
        Error::Registry(Refusal::GrantMismatch)
    );
    let current = client.operation(grant.stage, &renewed, &input).unwrap();
    let receipt = current.open(request_id).await.unwrap();
    assert_eq!(receipt.predecessor_head, input.predecessor);
    input.requested_capacity = serde_json::from_value(json!(format!("{:032x}", 9282))).unwrap();
    let other = client.operation(grant.stage, &renewed, &input).unwrap();
    assert_eq!(
        other.open(request_id).await.unwrap_err(),
        Error::Registry(Refusal::RequestConflict)
    );
}

#[tokio::test]
async fn a_replayed_pending_receipt_never_permits_a_second_send() {
    for (lose, separate) in [(false, false), (true, false), (false, true), (true, true)] {
        let (conn, client, grant) = admitted().await;
        let open = open();
        let op = client.operation(grant.stage, &grant, &open).unwrap();
        let row: Row = serde_json::from_value(
            case("reserve-owner")["expect"]["ok"]["body"]["declaration"].take(),
        )
        .unwrap();
        op.reserve_owner(&row, id("reserve-owner")).await.unwrap();
        let pending = frame("record-create");
        let members = [row.resource()];
        let root = dirty_root(members).unwrap();
        let mut call = JournalMutation {
            resource: row.resource(),
            dispatch: serde_json::from_value(body("record-create")["dispatch"].take()).unwrap(),
            outcome: Outcome::Pending,
            write: JournalWrite { frame: &pending, expected: None, dirty_generation: Some(1) },
            resolution_root: None,
        };
        assert!(op.start_dispatch(&call, request(701)).await.is_err());
        let mark = op.mark_dirty(0, &members, root.as_deref(), id("first-mark")).await.unwrap();
        call.write.dirty_generation = Some(mark.generation);
        let stale = Error::Registry(Refusal::Dispatch(Dispatch::StaleJournal));
        if separate {
            op.record_journal(&call, request(700)).await.unwrap();
            call.write.dirty_generation = Some(0);
            assert_eq!(
                op.admit_dispatch(&call, request(705)).await,
                Err(Error::Registry(Refusal::Dispatch(Dispatch::StaleDirty)))
            );
            call.write.dirty_generation = Some(mark.generation);
        }
        conn.lose.set(lose);
        let first = if separate {
            op.admit_dispatch(&call, request(702)).await
        } else {
            op.start_dispatch(&call, request(702)).await.map(|_| ())
        };
        if lose {
            assert_eq!(first.unwrap_err(), stale)
        } else {
            first.unwrap()
        }
        assert_eq!(op.admit_dispatch(&call, request(706)).await.unwrap_err(), stale);
        for n in [if separate { 707 } else { 702 }, 703] {
            assert_eq!(op.start_dispatch(&call, request(n)).await.unwrap_err(), stale);
        }
        let prior = op.record_journal(&call, request(704)).await.unwrap();
        assert_eq!(prior.version, body("record-create-observed")["expected"]);
        apply(&conn, &grant, "record-create-observed");
        assert_eq!(op.start_dispatch(&call, request(708)).await.unwrap_err(), stale);
        assert_eq!(op.record_journal(&call, request(704)).await.unwrap(), prior);
    }
}

#[tokio::test]
async fn claim_and_fence_before_pending_then_recover_the_exact_frame() {
    let (conn, client, grant) = admitted().await;
    let open = open();
    let op = client.operation(grant.stage, &grant, &open).unwrap();
    let row: Row =
        serde_json::from_value(case("reserve-owner")["expect"]["ok"]["body"]["declaration"].take())
            .unwrap();
    let members = [row.resource()];
    let root = dirty_root(members).unwrap();
    assert_eq!(
        op.mark_dirty(0, &members, root.as_deref(), id("first-mark")).await,
        Err(Error::Registry(Refusal::Dispatch(Dispatch::StaleOwner)))
    );
    conn.lose.set(true);
    let owner = op.reserve_owner(&row, id("reserve-owner")).await.unwrap();
    assert_eq!(owner.declaration, row);
    conn.corrupt.set(Some(|reply| reply["declaration"]["key"]["name"] = json!("different")));
    assert_eq!(
        op.reserve_owner(&row, id("reserve-owner")).await.unwrap_err(),
        Error::InvalidResponse
    );
    conn.lose.set(true);
    let mark = op.mark_dirty(0, &members, root.as_deref(), id("first-mark")).await.unwrap();
    assert_eq!(mark.root, root);
    conn.corrupt.set(Some(|reply| reply["generation"] = json!(0)));
    assert_eq!(
        op.mark_dirty(0, &members, root.as_deref(), id("first-mark")).await,
        Err(Error::InvalidResponse)
    );
    let pending = frame("record-create");
    let mutation = JournalMutation {
        resource: row.resource(),
        dispatch: serde_json::from_value(body("record-create")["dispatch"].take()).unwrap(),
        outcome: Outcome::Pending,
        write: JournalWrite {
            frame: &pending,
            expected: None,
            dirty_generation: Some(mark.generation),
        },
        resolution_root: None,
    };
    conn.lose.set(true);
    let slot = op.record_journal(&mutation, id("record-create")).await.unwrap();
    assert_eq!(slot.version, body("record-create-observed")["expected"]);
    conn.corrupt.set(Some(|reply| reply["version"] = json!("1".repeat(64))));
    assert_eq!(
        op.record_journal(&mutation, id("record-create")).await,
        Err(Error::InvalidResponse)
    );
    conn.server.set_now(grant.expires_ms);
    let lease = serde_json::from_value(body("takeover")).unwrap();
    let next = client.acquire(grant.stage, &lease, id("takeover")).await.unwrap();
    let recovery = client.operation(grant.stage, &next, &open).unwrap();
    let header_id = id("recover-replacement-header");
    conn.corrupt.set(Some(|reply| reply["stage"] = json!("1".repeat(32))));
    assert_eq!(recovery.recover_header(header_id).await.unwrap_err(), Error::InvalidResponse);
    let Header::Charged(header) = recovery.recover_header(header_id).await.unwrap() else {
        panic!()
    };
    assert_eq!(header.dirty, mark);
    let plan_root = header.plan_root.unwrap();
    let page =
        recovery.recover_plan(&plan_root, None, 1, id("recover-replacement-plan")).await.unwrap();
    assert!(page.next.is_none());
    let entry = page.entries.first().unwrap();
    assert_eq!(entry.key, mutation.dispatch);
    let intent =
        recovery.recover_intent(&plan_root, entry, id("recover-replacement-07d")).await.unwrap();
    assert_eq!(
        transport::encode(&intent.frame).unwrap(),
        body("put-first-deploy-race-approved-intent")["bytes"]
    );
    let journal = header.journal_root.unwrap();
    conn.corrupt.set(Some(|reply| reply["entries"][0]["operation"] = json!("2".repeat(32))));
    assert_eq!(
        recovery
            .recover_journal_page(&journal, 0, 2, None, id("journal-page-0"))
            .await
            .unwrap_err(),
        Error::InvalidResponse
    );
    let page =
        recovery.recover_journal_page(&journal, 0, 2, None, id("journal-page-0")).await.unwrap();
    let entry = page.entries.first().unwrap();
    assert_eq!(entry.version, slot.version);
    conn.corrupt.set(Some(|reply| reply["record"] = json!("AA")));
    assert!(matches!(
        recovery.recover_journal(&journal, entry, id("read-create")).await,
        Err(Error::InvalidResponse)
    ));
    let read = recovery.recover_journal(&journal, entry, id("read-create")).await.unwrap();
    assert_eq!(read.frame, pending);
    let observed = frame("record-create-observed");
    let update = JournalMutation {
        write: JournalWrite {
            frame: &observed,
            expected: Some(&slot.version),
            dirty_generation: None,
        },
        outcome: Outcome::Observed,
        ..mutation
    };
    let settled = recovery.record_journal(&update, id("record-create-observed")).await.unwrap();
    assert_ne!(settled.version, slot.version);
    assert!(matches!(
        recovery.recover_journal(&journal, entry, id("read-create")).await,
        Err(Error::NotReachable)
    ));
}

#[tokio::test]
async fn recovery_verifies_prepared_commitments_and_evidence() {
    let (conn, client, grant) = admitted().await;
    let open = open();
    let op = client.operation(grant.stage, &grant, &open).unwrap();
    let prior = op.recover_roots(id("recover-roots")).await.unwrap();
    assert_eq!(prior.predecessor, open.predecessor);
    assert!(prior.evidence_root.is_none());
    for name in ["reserve-owner", "first-mark", "record-create", "record-create-observed"] {
        apply(&conn, &grant, name);
    }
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
        apply(&conn, &grant, &format!("put-first-deploy-race-{kind}"));
    }
    apply(&conn, &grant, "first-checkpoint");
    let Header::Charged(h) = op.recover_header(request(9200)).await.unwrap() else { panic!() };
    let frozen = h.checkpoint.unwrap();
    assert_eq!(op.prepared_manifest(&frozen, request(9201)).await.unwrap(), None);
    for name in ["first-prepare", "first-verify-0"] {
        apply(&conn, &grant, name);
    }
    conn.server.set_now(grant.expires_ms);
    let mut project = body("create-project");
    project["expected_membership_generation"] = json!(3);
    project["project"] = json!(format!("{:032x}", 9312));
    project["name"] = json!("other");
    let path = &case("create-project")["input"]["request"]["path"];
    let registration = Request::new(Method::Post, path.as_str().unwrap())
        .header("authorization", "Bearer test")
        .header(PROTOCOL_HEADER, "2")
        .header(REQUEST_HEADER, request(9313).to_string())
        .json(&project);
    assert_eq!(conn.server.serve(&registration).status, 200);
    let fresh = RegistryClient::connect(conn.clone(), "test", Some(grant.store)).await.unwrap();
    let mut takeover = body("takeover");
    takeover["membership_generation"] = json!(4);
    let next = fresh
        .acquire(grant.stage, &serde_json::from_value(takeover).unwrap(), id("takeover"))
        .await
        .unwrap();
    let recovered = fresh.pending_open(&next, request(9202)).await.unwrap();
    assert_eq!(recovered, open);
    let op = fresh.operation(next.stage, &next, &recovered).unwrap();
    let Header::Charged(h) = op.recover_header(request(9203)).await.unwrap() else { panic!() };
    assert_eq!((h.membership_generation, next.membership_generation), (3, 4));
    conn.corrupt.set(Some(|r| r["membership_generation"] = json!(4)));
    assert_eq!(op.recover_header(request(9314)).await.unwrap_err(), Error::InvalidResponse);
    assert_eq!(
        op.prepared_manifest(&"a".repeat(64), request(9204)).await.unwrap_err(),
        Error::NotReachable
    );
    let manifest =
        op.prepared_manifest(&h.checkpoint.unwrap(), request(9205)).await.unwrap().unwrap();
    assert_eq!(manifest, body("recover-publication")["manifest"]);
    let publication = op.recover_publication(&manifest, id("recover-publication")).await.unwrap();
    assert!(matches!(publication.cursor, Verification::Walk(_)));
    conn.corrupt.set(Some(|reply| reply["checkpoint"]["ownership_epoch"] = json!(2)));
    assert_eq!(
        op.recover_publication(&manifest, id("recover-publication")).await.unwrap_err(),
        Error::InvalidResponse
    );
    let key = serde_json::from_value(body("recover-evidence")["evidence"].take()).unwrap();
    let root = publication.checkpoint.evidence_root.unwrap();
    let evidence = op.recover_evidence(&root, key, id("recover-evidence")).await.unwrap();
    assert_eq!(
        transport::encode(&evidence.frame).unwrap(),
        body("put-first-deploy-race-evidence")["bytes"]
    );
}
