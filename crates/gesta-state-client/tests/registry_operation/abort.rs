use super::{
    publication::{journal, pending_create, plan, reserve_create, stage},
    *,
};
use gesta_iac::reservation::Row;
use gesta_state_client::registry::operation::{AbortStatus, Header, Outcome, WorkPhase};

fn row(name: &str) -> Row {
    serde_json::from_value(case(name)["expect"]["ok"]["body"]["declaration"].take()).unwrap()
}

#[tokio::test]
async fn opening_abort_needs_no_credit_but_a_charge_does() {
    for charged in [false, true] {
        let (conn, client, grant) = Connection::start().await;
        let open = open();
        let op = client.operation(grant.stage, &grant, &open).unwrap();
        op.open(id("first-open")).await.unwrap();
        let receipt = if charged {
            let (bounds, reservation) = quote();
            op.reserve_capacity(bounds, reservation, id("reserve-capacity")).await.unwrap();
            assert!(matches!(
                op.abort(id("abort-capacity-only")).await.unwrap(),
                AbortStatus::Aborting { operation, capacity } if operation==open.operation && capacity==reservation.id
            ));
            op.release_abort(id("abort-release")).await.unwrap();
            op.finish_abort(id("abort-finish")).await.unwrap().receipt
        } else {
            conn.lose.set(true);
            let AbortStatus::Aborted(done) = op.abort(id("close-opening")).await.unwrap() else {
                panic!()
            };
            assert!(!conn.lose.get());
            done.receipt
        };
        assert_eq!(receipt.head, open.predecessor);
        assert_eq!(op.abort_result().await.unwrap(), receipt);
        client.release(&grant, id("first-release")).await.unwrap();
    }
}

#[tokio::test]
async fn retirement_survives_reply_loss_takeover_and_a_new_reservation_for_the_same_key() {
    for (failed, takeover) in [(false, false), (false, true), (true, false)] {
        let (conn, client, grant) = Connection::start().await;
        let open = open();
        let op = client.operation(grant.stage, &grant, &open).unwrap();
        let old = row("reserve-owner");
        let abort_id = if failed {
            let pending = pending_create(&client, &grant, &open, &old).await;
            journal(&op, "record-refused", Outcome::Failed, Some(&pending), None).await;
            id("abort-refused")
        } else {
            reserve_create(&op, &grant, &open, &old).await;
            id("abort-unused")
        };
        conn.corrupt.set(Some(|v| v["operation"] = json!("a".repeat(32))));
        assert_eq!(op.abort(abort_id).await.unwrap_err(), Error::InvalidResponse);
        conn.lose.set(true);
        assert!(matches!(op.abort(abort_id).await.unwrap(), AbortStatus::Aborting { .. }));
        assert!(!conn.lose.get());
        let writer = if takeover {
            conn.server.set_now(grant.expires_ms);
            let lease = serde_json::from_value(body("takeover")).unwrap();
            let next = client.acquire(grant.stage, &lease, id("takeover")).await.unwrap();
            assert_eq!(next.mode, Mode::RecoveryOnly);
            next
        } else {
            grant.clone()
        };
        let recovery = client.operation(writer.stage, &writer, &open).unwrap();
        let Header::Charged(header) =
            recovery.recover_header(id("recover-replacement-header")).await.unwrap()
        else {
            panic!()
        };
        assert_eq!(header.phase, WorkPhase::Aborting);
        conn.corrupt.set(Some(|v| v["phase"] = json!("aborting")));
        assert_eq!(recovery.release_abort(id("abort-release")).await, Err(Error::InvalidResponse));
        conn.lose.set(true);
        recovery.release_abort(id("abort-release")).await.unwrap();
        assert!(!conn.lose.get());
        conn.corrupt.set(Some(|v| v["head"] = json!("0".repeat(64))));
        assert_eq!(
            recovery.finish_abort(id("abort-finish")).await.unwrap_err(),
            Error::InvalidResponse
        );
        conn.lose.set(true);
        let done = recovery.finish_abort(id("abort-finish")).await.unwrap();
        assert!(!conn.lose.get());
        assert_eq!(done.receipt.head, open.predecessor);
        assert_eq!(op.abort_result().await.unwrap(), done.receipt);
        let mut expected = writer.clone();
        expected.mode = Mode::Active;
        expected.operation = None;
        assert_eq!(done.grant.as_ref(), &expected);

        let fresh = opening("fresh-open");
        let next = client.operation(writer.stage, &done.grant, &fresh).unwrap();
        let opened = next.open(id("fresh-open")).await.unwrap();
        assert_eq!(opened.dirty.generation, if failed { 2 } else { 0 });
        let (bounds, reservation) = capacity("fresh-capacity");
        next.reserve_capacity(bounds, reservation, id("fresh-capacity")).await.unwrap();
        stage(&next, "put-redeploy-after-abort-approved-intent").await;
        plan(&next, &done.grant, &fresh, "put-redeploy-after-abort-plan", "fresh-freeze").await;
        let replacement = row("fresh-reserve");
        assert_eq!(replacement.key(), old.key());
        let recycled = Row::reserved(
            writer.stage,
            old.key().clone(),
            fresh.operation,
            old.resource(),
            replacement.instance(),
        );
        assert_eq!(
            next.reserve_owner(&recycled, id("recycle-aborted")).await.unwrap_err(),
            Error::Retired
        );
        let claimed = next.reserve_owner(&replacement, id("fresh-reserve")).await.unwrap();
        assert_eq!(claimed.declaration, replacement);
        let prior = client.operation(writer.stage, &done.grant, &open).unwrap();
        let AbortStatus::Aborted(replay) = prior.abort(id("abort-repeat")).await.unwrap() else {
            panic!()
        };
        assert_eq!(replay.receipt, done.receipt);
        assert_eq!(
            next.reserve_owner(&replacement, request(903)).await.unwrap().declaration,
            replacement
        );
    }
}

#[tokio::test]
async fn pending_unknown_and_applied_journals_forbid_clean_abort() {
    for (record, outcome, request, refusal) in [
        ("record-create-unknown", Outcome::Unknown, "abort-unknown", Error::OutcomeUnknown),
        (
            "record-create-observed",
            Outcome::Observed,
            "abort-applied",
            Error::Registry(Refusal::Recovery),
        ),
    ] {
        let (_, client, grant) = Connection::start().await;
        let open = open();
        let pending = pending_create(&client, &grant, &open, &row("reserve-owner")).await;
        let op = client.operation(grant.stage, &grant, &open).unwrap();
        assert_eq!(op.abort(id("abort-unused")).await.unwrap_err(), Error::OutcomeUnknown);
        journal(&op, record, outcome, Some(&pending), None).await;
        assert_eq!(op.abort(id(request)).await.unwrap_err(), refusal);
        assert_eq!(op.abort_result().await, Err(Error::NotFound));
    }
}
