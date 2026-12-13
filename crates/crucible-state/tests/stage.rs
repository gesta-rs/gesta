//! The store's protocol over HTTP requests, run in process on rusqlite: the same routing, auth and
//! SQL the Worker runs.

mod support;

use crucible_state::PROTOCOL;
use crucible_state::http::{Method, Request};
use crucible_state::wire::{Broken, Lease, RowsPage, Stages, Summary, Version};
use serde_json::json;
use support::*;

#[test]
fn the_version_needs_no_token() {
    let response = server().serve(&Request::new(Method::Get, "/v1/version"));
    assert_eq!(response.status, 200);
    assert_eq!(json::<Version>(&response).protocol, PROTOCOL);
}

#[test]
fn a_request_without_the_token_is_refused() {
    let server = server();
    let bare = Request::new(Method::Get, "/v1/s/app/test/rows")
        .header("crucible-state-protocol", PROTOCOL.to_string());
    assert_eq!(server.serve(&bare).status, 401);
    let wrong = bare.clone().header("authorization", "Bearer not-the-token");
    let response = server.serve(&wrong);
    assert_eq!(response.status, 401);
    assert_eq!(error(&response).error, "unauthorized");
    assert!(!String::from_utf8_lossy(&response.body).contains(TOKEN));
}

#[test]
fn a_different_protocol_is_refused_with_426() {
    let server = server();
    let newer = Request::new(Method::Get, "/v1/s/app/test/rows")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("crucible-state-protocol", "2");
    let response = server.serve(&newer);
    assert_eq!(response.status, 426);
    assert_eq!(error(&response).protocol, Some(PROTOCOL));
    let missing = Request::new(Method::Get, "/v1/s/app/test/rows")
        .header("authorization", format!("Bearer {TOKEN}"));
    assert_eq!(server.serve(&missing).status, 426);
}

#[test]
fn tokens_only_grow_across_releases_and_breaks() {
    let server = server();
    let first = token(&server, "a", "n1");
    let release = at(Method::Delete, &format!("/lease/{first}"));
    assert_eq!(server.serve(&release).status, 204);
    let second = token(&server, "b", "n2");
    assert_eq!(server.serve(&at(Method::Delete, "/lease")).status, 200);
    let third = token(&server, "c", "n3");
    assert!(first < second && second < third, "{first} {second} {third}");
}

#[test]
fn a_live_lease_refuses_another_take_naming_its_holder() {
    let server = server();
    token(&server, "deployer one", "n1");
    let response = take(&server, "deployer two", "n2", 60_000);
    assert_eq!(response.status, 409);
    let body = error(&response);
    assert_eq!(body.error, "lease_held");
    assert_eq!(body.holder.as_deref(), Some("deployer one"));
    assert_eq!(body.expires_at, Some(1_060_000));
}

#[test]
fn a_take_with_the_live_lease_nonce_returns_that_lease() {
    let server = server();
    let first = token(&server, "a", "n1");
    server.advance(1_000);
    let again = take(&server, "a", "n1", 60_000);
    assert_eq!(again.status, 200);
    assert_eq!(json::<Lease>(&again).token, first);
}

#[test]
fn an_expired_lease_is_taken_over_and_its_token_refused() {
    let server = server();
    let old = token(&server, "a", "n1");
    server.advance(60_001);
    let new = token(&server, "b", "n2");
    assert!(new > old);
    let response = put(&server, old, "r1", "web", b"stale");
    assert_eq!(response.status, 409);
    let body = error(&response);
    assert_eq!(body.error, "lease_lost");
    assert_eq!(body.holder.as_deref(), Some("b"));
    assert!(rows(&server).is_empty());
}

#[test]
fn a_current_token_renews_and_writes_after_expiry() {
    let server = server();
    let token = token(&server, "a", "n1");
    server.advance(5 * 60_000);
    let renew = server.serve(&at(Method::Put, &format!("/lease/{token}")));
    assert_eq!(renew.status, 200);
    assert_eq!(json::<Lease>(&renew).expires_at, 1_000_000 + 5 * 60_000 + 60_000);
    assert_eq!(put(&server, token, "r1", "web", b"v1").status, 204);
}

#[test]
fn breaking_a_lease_refuses_its_holder() {
    let server = server();
    let token = token(&server, "a", "n1");
    let broken = server.serve(&at(Method::Delete, "/lease"));
    assert_eq!(broken.status, 200);
    assert_eq!(json::<Broken>(&broken).holder.as_deref(), Some("a"));
    let write = put(&server, token, "r1", "web", b"v1");
    assert_eq!(write.status, 409);
    assert_eq!(error(&write).holder, None);
    assert_eq!(server.serve(&at(Method::Put, &format!("/lease/{token}"))).status, 409);
    // Nothing to break any more.
    let again = server.serve(&at(Method::Delete, "/lease"));
    assert_eq!(json::<Broken>(&again).holder, None);
}

#[test]
fn releasing_another_runs_lease_changes_nothing() {
    let server = server();
    let old = token(&server, "a", "n1");
    server.advance(60_001);
    let new = token(&server, "b", "n2");
    assert_eq!(server.serve(&at(Method::Delete, &format!("/lease/{old}"))).status, 204);
    assert_eq!(put(&server, new, "r1", "web", b"v1").status, 204);
}

#[test]
fn a_write_without_a_lease_is_refused() {
    let server = server();
    let response = put(&server, 1, "r1", "web", b"v1");
    assert_eq!(response.status, 409);
    assert_eq!(error(&response).error, "lease_lost");
    let missing = server.serve(&at(Method::Put, "/rows/web").body(b"v1".to_vec()));
    assert_eq!(missing.status, 400);
}

#[test]
fn rows_round_trip_in_pages() {
    let server = server();
    let token = token(&server, "a", "n1");
    let mut expected = Vec::new();
    for i in 0..600 {
        let fqn = format!("api/worker-{i:03}");
        let bytes = format!("row {i}").into_bytes();
        assert_eq!(put(&server, token, &format!("r{i}"), &fqn, &bytes).status, 204);
        expected.push((fqn, bytes));
    }
    let first = server.serve(&at(Method::Get, "/rows"));
    assert_eq!(json::<RowsPage>(&first).rows.len(), 256);
    assert_eq!(rows(&server), expected);
    assert_eq!(delete(&server, token, "d1", "api/worker-000").status, 204);
    assert_eq!(delete(&server, token, "d2", "never-written").status, 204);
    assert_eq!(rows(&server).len(), 599);
}

#[test]
fn a_repeated_write_is_applied_once() {
    let server = server();
    let token = token(&server, "a", "n1");
    assert_eq!(put(&server, token, "r1", "web", b"v1").status, 204);
    assert_eq!(put(&server, token, "r2", "web", b"v2").status, 204);
    // A late copy of the first request.
    assert_eq!(put(&server, token, "r1", "web", b"v1").status, 204);
    assert_eq!(rows(&server), [("web".to_owned(), b"v2".to_vec())]);
}

#[test]
fn request_ids_last_only_as_long_as_the_lease() {
    let server = server();
    let first = token(&server, "a", "n1");
    assert_eq!(put(&server, first, "r1", "web", b"v1").status, 204);
    assert_eq!(server.serve(&at(Method::Delete, &format!("/lease/{first}"))).status, 204);
    let second = token(&server, "a", "n2");
    assert_eq!(put(&server, second, "r1", "web", b"v2").status, 204);
    assert_eq!(rows(&server), [("web".to_owned(), b"v2".to_vec())]);
    // A lease that expires and is taken over ends too.
    server.advance(60_001);
    let third = token(&server, "b", "n3");
    assert_eq!(put(&server, third, "r1", "web", b"v3").status, 204);
    assert_eq!(rows(&server), [("web".to_owned(), b"v3".to_vec())]);
}

#[test]
fn the_keyring_round_trips() {
    let server = server();
    assert_eq!(server.serve(&at(Method::Get, "/keyring")).status, 404);
    let token = token(&server, "a", "n1");
    let write = at(Method::Put, "/keyring")
        .header("crucible-lease", token.to_string())
        .header("crucible-request", "k1")
        .body(b"{\"keyring\":1}".to_vec());
    assert_eq!(server.serve(&write).status, 204);
    let read = server.serve(&at(Method::Get, "/keyring"));
    assert_eq!(read.status, 200);
    assert_eq!(read.body, b"{\"keyring\":1}");
}

#[test]
fn reads_of_an_unknown_stage_store_nothing() {
    let server = server();
    assert!(rows(&server).is_empty());
    assert_eq!(server.serve(&at(Method::Get, "/keyring")).status, 404);
    assert_eq!(server.serve(&at(Method::Get, "/summary")).status, 200);
    assert_eq!(json::<Broken>(&server.serve(&at(Method::Delete, "/lease"))).holder, None);
    assert!(!server.has_storage("app/test"));
    let stages = server.serve(
        &Request::new(Method::Get, "/v1/stages")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("crucible-state-protocol", PROTOCOL.to_string()),
    );
    assert!(json::<Stages>(&stages).stages.is_empty());
}

#[test]
fn a_take_lists_the_stage_in_the_index() {
    let server = server();
    token(&server, "a", "n1");
    let other = Request::new(Method::Post, "/v1/s/billing/prod/lease")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("crucible-state-protocol", PROTOCOL.to_string())
        .json(&json!({ "holder": "b", "nonce": "n2", "ttl_ms": 60_000 }));
    assert_eq!(server.serve(&other).status, 200);
    let stages = server.serve(
        &Request::new(Method::Get, "/v1/stages")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("crucible-state-protocol", PROTOCOL.to_string()),
    );
    let listed: Vec<(String, String)> =
        json::<Stages>(&stages).stages.into_iter().map(|s| (s.stack, s.stage)).collect();
    assert_eq!(listed, [("app".into(), "test".into()), ("billing".into(), "prod".into())]);
}

#[test]
fn the_index_lists_in_pages_after_a_name() {
    let server = server();
    for (stack, stage) in [("b", "x"), ("a", "z"), ("a", "y"), ("c", "w")] {
        let take = Request::new(Method::Post, format!("/v1/s/{stack}/{stage}/lease"))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("crucible-state-protocol", PROTOCOL.to_string())
            .json(
                &json!({ "holder": "h", "nonce": format!("n-{stack}-{stage}"), "ttl_ms": 60_000 }),
            );
        assert_eq!(server.serve(&take).status, 200);
    }
    let page = |query: &[(&str, &str)]| {
        let request = query.iter().fold(
            Request::new(Method::Get, "/v1/stages")
                .header("authorization", format!("Bearer {TOKEN}"))
                .header("crucible-state-protocol", PROTOCOL.to_string()),
            |request, (name, value)| request.query(name, value),
        );
        let response = server.serve(&request);
        assert_eq!(response.status, 200, "{}", String::from_utf8_lossy(&response.body));
        let page = json::<Stages>(&response);
        let names: Vec<String> =
            page.stages.into_iter().map(|s| format!("{}/{}", s.stack, s.stage)).collect();
        (names, page.next)
    };
    assert_eq!(page(&[("limit", "2")]), (vec!["a/y".into(), "a/z".into()], Some("a/z".into())));
    assert_eq!(page(&[("limit", "2"), ("after", "a/z")]), (vec!["b/x".into(), "c/w".into()], None));
    assert_eq!(page(&[("limit", "2"), ("after", "c/w")]), (vec![], None));
    assert_eq!(page(&[("after", "a/y")]).0, ["a/z", "b/x", "c/w"]);
    for bad in [[("limit", "0")], [("limit", "1001")], [("after", "no-slash")]] {
        let request = Request::new(Method::Get, "/v1/stages")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("crucible-state-protocol", PROTOCOL.to_string())
            .query(bad[0].0, bad[0].1);
        assert_eq!(server.serve(&request).status, 400, "{bad:?}");
    }
}

#[test]
fn the_summary_counts_rows_and_names_the_holder() {
    let server = server();
    let token = token(&server, "a", "n1");
    put(&server, token, "r1", "web", b"v1");
    put(&server, token, "r2", "db", b"v1");
    let summary: Summary = json(&server.serve(&at(Method::Get, "/summary")));
    assert_eq!(summary.rows, 2);
    assert_eq!(summary.holder.as_deref(), Some("a"));
    assert_eq!(summary.expires_at, Some(1_060_000));
    server.advance(60_001);
    let summary: Summary = json(&server.serve(&at(Method::Get, "/summary")));
    assert_eq!(summary.holder, None, "an expired lease is not reported");
}

#[test]
fn bad_input_is_refused_before_anything_is_written() {
    let server = server();
    assert_eq!(take(&server, "a", "n1", 999).status, 400);
    assert_eq!(take(&server, "a", "n1", 600_001).status, 400);
    assert_eq!(take(&server, "", "n1", 60_000).status, 400);
    assert_eq!(take(&server, &"h".repeat(257), "n1", 60_000).status, 400);
    let token = token(&server, "a", "n1");
    let big = vec![0u8; crucible_state::MAX_VALUE_BYTES + 1];
    let response = put(&server, token, "r1", "web", &big);
    assert_eq!(response.status, 413);
    assert_eq!(error(&response).error, "too_large");
    assert_eq!(put(&server, token, "r2", "", b"v").status, 400);
    assert_eq!(put(&server, token, &"r".repeat(129), "web", b"v").status, 400);
    let bad_escape = at(Method::Put, "/rows/web%zz")
        .header("crucible-lease", token.to_string())
        .header("crucible-request", "r3")
        .body(b"v".to_vec());
    assert_eq!(server.serve(&bad_escape).status, 400);
    assert_eq!(server.serve(&at(Method::Get, "/nowhere")).status, 404);
    let bad_stage = Request::new(Method::Get, "/v1/s/app/Te st/rows")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("crucible-state-protocol", PROTOCOL.to_string());
    assert_eq!(server.serve(&bad_stage).status, 404);
    assert!(rows(&server).is_empty());
}

#[test]
fn a_newer_schema_is_refused() {
    let server = server();
    token(&server, "a", "n1");
    server.raw("app/test", "UPDATE state_meta SET schema = schema + 1").unwrap();
    let response = server.serve(&at(Method::Get, "/rows"));
    assert_eq!(response.status, 500);
    assert!(error(&response).message.contains("newer"), "{}", error(&response).message);
}
