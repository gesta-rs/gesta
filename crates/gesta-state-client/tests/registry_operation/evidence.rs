use super::{
    publication::{pending_create, publish_observation},
    *,
};
use gesta_iac::dispatch::Error as Dispatch;

#[tokio::test]
async fn evidence_pages_are_exclusive_and_only_reach_the_pending_predecessor() {
    let (conn, client, grant) = Connection::start().await;
    let first = open();
    let row =
        serde_json::from_value(case("reserve-owner")["expect"]["ok"]["body"]["declaration"].take())
            .unwrap();
    let pending = pending_create(&client, &grant, &first, &row).await;
    let op = client.operation(grant.stage, &grant, &first).unwrap();
    let manifest = publish_observation(&conn, &op, &pending).await;
    let index = body("put-first-deploy-race-evidence-index");
    let root = index["id"].as_str().unwrap();
    // The checkpoint's evidence can be read by id, but isn't the predecessor.
    assert_eq!(
        op.recover_evidence_index(root, None, 1, request(1100)).await.unwrap_err(),
        Error::NotReachable
    );
    op.resume(&manifest, id("first-resume")).await.unwrap();
    op.release_capacity(id("first-release")).await.unwrap();

    let mut fresh = opening("fresh-open");
    fresh.predecessor = manifest.candidate_head;
    let next = client.operation(grant.stage, &grant, &fresh).unwrap();
    next.open(id("fresh-open")).await.unwrap();
    let roots = next.recover_roots(request(1101)).await.unwrap();
    assert_eq!(roots.evidence_root.as_deref(), Some(root));
    let page = next.recover_evidence_index(root, None, 1, request(1102)).await.unwrap();
    let [entry] = page.entries.as_slice() else { panic!() };
    assert!(page.next.is_none());
    assert_eq!(json!(entry.key), index["object"]["entries"][0]["key"]);
    let record = next.recover_evidence(root, entry.key, request(1103)).await.unwrap();
    assert_eq!(record.entry.value, entry.value);
    let end = next.recover_evidence_index(root, Some(entry.key), 1, request(1104)).await.unwrap();
    assert!(end.entries.is_empty() && end.next.is_none());

    let missing = "f".repeat(32).parse().unwrap();
    assert_eq!(
        next.recover_evidence_index(root, Some(missing), 1, request(1105)).await.unwrap_err(),
        Error::Registry(Refusal::Dispatch(Dispatch::StaleCursor))
    );
    for limit in [0, 257] {
        assert_eq!(
            next.recover_evidence_index(root, None, limit, request(1106)).await.unwrap_err(),
            Error::Registry(Refusal::InvalidLimit)
        );
    }
    let changes: &[Corrupt] = &[
        |v| v["next"] = json!("f".repeat(32)),
        |v| v["entries"][0]["value"]["length"] = json!(0),
        |v| v["entries"][0]["value"]["version"] = json!("bad"),
        |v| v["entries"] = json!([v["entries"][0], v["entries"][0]]),
    ];
    for change in changes {
        conn.corrupt.set(Some(*change));
        assert_eq!(
            next.recover_evidence_index(root, None, 2, request(1107)).await.unwrap_err(),
            Error::InvalidResponse
        );
    }
}
