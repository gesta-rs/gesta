mod support;
use gesta_state::http::{LEASE_HEADER, Method, REQUEST_HEADER, Request, Response};
use gesta_state::sql::{Sql, SqlError};
use gesta_state::v2::{
    inventory,
    writer::{self, Authority, Grant, Mode, Receipt, Rpc},
};
use rusqlite::Connection;
use serde_json::{Value as Json, json};
use support::Db;

const STAGE: &str = "00000000000000000000000000000005";
const OP: &str = "0000000000000000000000000000000a";

impl Db {
    fn run(&self, work: impl FnOnce(&Self) -> Result<Response, SqlError>) -> Response {
        let tx = self.0.unchecked_transaction().unwrap();
        let reply = work(self).unwrap();
        tx.commit().unwrap();
        reply
    }
}

fn fixture(file: &str, name: &str) -> Json {
    let path = format!(
        "{}/../../docs/superpowers/fixtures/m32-1/v9/{file}.jsonl",
        env!("CARGO_MANIFEST_DIR")
    );
    let prefix = format!("{{\"case\":\"{name}\",");
    let data = std::fs::read_to_string(path).unwrap();
    serde_json::from_str(data.lines().find(|line| line.starts_with(&prefix)).unwrap()).unwrap()
}

fn wire(name: &str) -> Request {
    let case = fixture("wire", name);
    let input = &case["input"]["request"];
    let mut req = Request::new(Method::Post, input["path"].as_str().unwrap());
    for (key, value) in input["headers"].as_object().unwrap() {
        req = req.header(key, value.as_str().unwrap());
    }
    req.json(&input["body"])
}

fn fenced(action: &str, grant: &Grant, id: u64) -> Request {
    let mut body = json!({"grant":grant});
    if action == "renew" {
        body["ttl_ms"] = json!(60000);
    }
    Request::new(Method::Post, format!("/v2/stages/{STAGE}/lease/{action}"))
        .header(REQUEST_HEADER, format!("{id:032x}"))
        .header(LEASE_HEADER, grant.token.to_string())
        .json(&body)
}

struct Store {
    index: Db,
    stage: Db,
}

impl Store {
    fn new() -> Self {
        let index = Db(Connection::open_in_memory().unwrap());
        for case in ["bootstrap", "create-project", "binding-new"] {
            assert_eq!(index.run(|db| inventory(db, &wire(case), 0)).status, 200);
        }
        Self { index, stage: Db(Connection::open_in_memory().unwrap()) }
    }

    fn begin(&self, req: &Request, now: u64) -> Response {
        self.index.run(|db| writer::begin(db, req, now))
    }

    fn step(&self, continuation: &Response, now: u64) -> Response {
        assert_eq!(continuation.status, 202, "{}", String::from_utf8_lossy(&continuation.body));
        let rpc: Rpc = serde_json::from_slice(&continuation.body).unwrap();
        let target = if let Some(locator) = &rpc.locator {
            assert_eq!(locator, &format!("stage:{STAGE}"));
            &self.stage
        } else {
            &self.index
        };
        target.run(|db| writer::participant(db, &rpc, now))
    }

    fn finish(&self, mut reply: Response, now: u64) -> Response {
        for _ in 0..4 {
            if reply.status != 202 {
                break;
            }
            reply = self.step(&reply, now);
        }
        assert_ne!(reply.status, 202);
        reply
    }

    fn acquire(&self, case: &str, now: u64) -> Grant {
        let reply = self.finish(self.begin(&wire(case), now), now);
        assert_eq!(reply.status, 200, "{}", String::from_utf8_lossy(&reply.body));
        let response: Json = serde_json::from_slice(&reply.body).unwrap();
        serde_json::from_value(response["grant"].clone()).unwrap()
    }

    fn authorize(
        &self,
        authority: Authority,
        grant: &Grant,
        recovery: Option<&str>,
        now: u64,
    ) -> Response {
        let db = match authority {
            Authority::Registry => &self.index,
            Authority::Stage => &self.stage,
        };
        db.run(|db| writer::authorize(db, authority, grant, recovery, now))
    }
}

fn refused(response: Response, error: &str) {
    assert_eq!(response.status, 409);
    assert_eq!(response.body, json!({"error":error}).to_string().as_bytes());
}

#[cfg(feature = "rusqlite")]
#[test]
fn queued_takeover_rejects_delayed_activation_and_recovers_after_every_barrier() {
    use gesta_state::server::{Barrier::*, Server};
    let request = |case| wire(case).header("authorization", "Bearer test");
    for stop in 0..=10 {
        let server = Server::new_v2("test");
        server.set_now(1000);
        for name in ["bootstrap", "create-project", "binding-new"] {
            assert_eq!(server.serve(&request(name)).status, 200);
        }
        let mut q = server.queue().unwrap();
        assert!(q.send(1, request("initial-lease")));
        for expected in [After, Before, After, Before, After, Before] {
            assert_eq!(q.step(1), Some(expected));
        }
        assert!(q.duplicate(1, 2));
        assert_eq!(q.step(2), Some(After));
        assert!(q.discard(2));
        server.set_now(61000);
        assert!(q.send(3, request("takeover")));
        for expected in [After, Before, After] {
            assert_eq!(q.step(3), Some(expected));
        }
        assert_eq!(q.step(1), Some(After));
        assert_eq!(q.step(1), Some(Reply));
        refused(q.receive(1).unwrap(), "stale_writer");
        drop(q);
        let mut retry = server.queue().unwrap();
        assert!(retry.send(4, request("takeover")));
        for _ in 0..stop {
            if retry.step(4) == Some(Reply) {
                break;
            }
        }
        drop(retry);
        let result = server.serve(&request("takeover"));
        assert_eq!(result.status, 200);
        let body: Json = serde_json::from_slice(&result.body).unwrap();
        assert_eq!(body["grant"]["token"], 2);
        assert_eq!(body["grant"]["writer_generation"], 2);
        assert_eq!(server.serve(&request("takeover")), result);
    }
}

#[test]
fn winning_nonce_replays_without_rotating_token_or_changing_expiry() {
    let store = Store::new();
    let req = wire("initial-lease");
    let bind = store.begin(&req, 1000);
    let bound = store.step(&bind, 1000);
    assert_eq!(store.step(&store.begin(&req, 1500), 1500), bound);
    let expected = fixture("wire", "initial-lease");
    let response = store.finish(bound, 1500);
    assert_eq!(response, Response::json(200, &expected["expect"]["ok"]["body"]));
    assert_eq!(store.begin(&req, 2000), response);
    let mut alias = req.clone();
    alias.headers.iter_mut().find(|(k, _)| k == REQUEST_HEADER).unwrap().1 = format!("{:032x}", 42);
    assert_eq!(store.begin(&alias, 2000), response);
    let mut changed = alias.clone();
    let mut body: Json = serde_json::from_slice(&changed.body).unwrap();
    body["holder"] = json!("different");
    changed.body = serde_json::to_vec(&body).unwrap();
    refused(store.begin(&changed, 2000), "request_conflict");
    refused(store.begin(&req, 61000), "lease_lost");
}

#[test]
fn delayed_activation_and_confirmation_cannot_cross_a_new_binding() {
    let store = Store::new();
    let bind = store.begin(&wire("initial-lease"), 1000);
    let admit = store.step(&bind, 1000);
    let activate = store.step(&admit, 1000);
    let confirm = store.step(&activate, 1000);
    let first: Grant = serde_json::from_value(
        fixture("wire", "initial-lease")["expect"]["ok"]["body"]["grant"].clone(),
    )
    .unwrap();
    refused(store.authorize(Authority::Registry, &first, None, 1000), "incomplete");
    refused(store.begin(&wire("takeover"), 60999), "lease_busy");
    let bind2 = store.begin(&wire("takeover"), 61000);
    refused(store.step(&confirm, 61000), "stale_writer");
    refused(store.step(&admit, 61000), "stale_writer");
    let admit2 = store.step(&bind2, 61000);
    refused(store.step(&activate, 61000), "stale_writer");
    refused(store.step(&bind, 61000), "stale_writer");
    let activate2 = store.step(&admit2, 61000);
    let mut successor: Grant = serde_json::from_value(
        fixture("wire", "eligible-successor")["expect"]["ok"]["body"]["grant"].clone(),
    )
    .unwrap();
    successor.fence.writer_generation = 2;
    successor.fence.expires_ms = 121000;
    successor.token = 2;
    for side in [Authority::Stage, Authority::Registry] {
        refused(store.authorize(side, &successor, None, 61000), "incomplete");
    }
    assert_eq!(store.finish(activate2, 61000), Response::json(200, &json!({"grant":successor})));
    for side in [Authority::Stage, Authority::Registry] {
        assert_eq!(store.authorize(side, &successor, None, 61000).status, 204);
        refused(store.authorize(side, &first, None, 61000), "stale_writer");
    }
}

#[test]
fn renewal_does_not_extend_the_stage_after_its_deadline() {
    let store = Store::new();
    let first = store.acquire("initial-lease", 1000);
    let req = fenced("renew", &first, 81);
    let extend = store.begin(&req, 2000);
    refused(store.authorize(Authority::Registry, &first, None, 60999), "renewal_incomplete");
    assert_eq!(store.begin(&req, 60999), extend);
    refused(store.step(&extend, 61000), "lease_lost");
    refused(store.begin(&wire("eligible-busy"), 61999), "lease_busy");
    let successor = store.acquire("eligible-successor", 62000);
    assert_eq!(successor.fence.expires_ms, 122000);
    refused(store.step(&extend, 62000), "stale_writer");
}

#[test]
fn extended_grant_fences_old_expiry_and_break_waits_for_stage() {
    let store = Store::new();
    let first = store.acquire("initial-lease", 1000);
    let req = fenced("renew", &first, 81);
    let extend = store.begin(&req, 2000);
    let confirm = store.step(&extend, 2000);
    let mut renewed = first.clone();
    renewed.fence.expires_ms = 62000;
    refused(store.authorize(Authority::Registry, &renewed, None, 2000), "renewal_incomplete");
    let reply = store.finish(store.begin(&req, 2500), 2500);
    assert_eq!(reply, store.step(&confirm, 2500));
    assert_eq!(reply, Response::json(200, &json!({"grant":renewed})));
    for side in [Authority::Stage, Authority::Registry] {
        refused(store.authorize(side, &first, None, 2500), "grant_mismatch");
    }
    let mut admin = wire("break");
    admin.body =
        serde_json::to_vec(&json!({"expected_writer_generation":1,"store":first.fence.store}))
            .unwrap();
    let close = store.begin(&admin, 3000);
    refused(store.authorize(Authority::Registry, &renewed, None, 3000), "stale_writer");
    let closed = store.step(&close, 3000);
    refused(store.authorize(Authority::Stage, &renewed, None, 3000), "stale_writer");
    refused(store.begin(&wire("takeover"), 3000), "lease_busy");
    assert_eq!(
        store.step(&closed, 3000),
        Response::json(200, &json!({"mode":"closed","writer_generation":2}))
    );
    let successor = store.acquire("takeover", 3000);
    assert_eq!((successor.token, successor.fence.writer_generation), (2, 3));
    refused(store.step(&close, 3000), "stale_writer");
    refused(store.step(&closed, 3000), "stale_writer");
}

#[test]
fn released_receipt_survives_reuse_and_does_not_close_the_successor() {
    let store = Store::new();
    store.acquire("initial-lease", 1000);
    assert!(!writer::membership_available(&store.index, 2000).unwrap());
    let req = wire("initial-release");
    let reply = store.finish(store.begin(&req, 2000), 2000);
    assert_eq!(
        reply,
        Response::json(200, &fixture("wire", "initial-release")["expect"]["ok"]["body"])
    );
    assert!(writer::membership_available(&store.index, 2000).unwrap());
    let next = store.acquire("takeover", 2000);
    assert_eq!(store.begin(&req, 3000), reply);
    assert_eq!(store.authorize(Authority::Registry, &next, None, 3000).status, 204);
}

#[test]
fn recovery_requires_the_same_terminal_receipt_on_both_sides() {
    let store = Store::new();
    store.acquire("initial-lease", 1000);
    for db in [&store.index, &store.stage] {
        db.0.execute("UPDATE v2_writer_work SET pending=?1", [OP]).unwrap();
    }
    let grant = store.acquire("takeover", 61000);
    assert_eq!(grant.mode, Mode::RecoveryOnly);
    assert_eq!(grant.operation.as_deref(), Some(OP));
    for side in [Authority::Stage, Authority::Registry] {
        refused(store.authorize(side, &grant, None, 61000), "recovery_only");
        refused(store.authorize(side, &grant, Some(STAGE), 61000), "recovery_only");
        assert_eq!(store.authorize(side, &grant, Some(OP), 61000).status, 204);
    }
    let receipt: Receipt = serde_json::from_value(
        fixture("participants", "abort-promote")["input"]["message"]["receipt"].clone(),
    )
    .unwrap();
    let promote = || store.index.run(|db| writer::promote(db, &grant, &receipt, 61000));
    refused(promote(), "incomplete");
    let bytes = serde_json::to_vec(&receipt).unwrap();
    store
        .index
        .0
        .execute("UPDATE v2_writer_work SET receipt=?1, reservations=1", [&bytes])
        .unwrap();
    refused(promote(), "incomplete");
    store.index.0.execute("UPDATE v2_writer_work SET reservations=0", []).unwrap();
    let activate = promote();
    refused(store.step(&activate, 61000), "incomplete");
    store.stage.0.execute("UPDATE v2_writer_work SET receipt=?1", [&bytes]).unwrap();
    let confirm = store.step(&activate, 61000);
    let active = Grant { mode: Mode::Active, operation: None, ..grant.clone() };
    refused(store.authorize(Authority::Registry, &active, None, 61000), "incomplete");
    assert_eq!(store.step(&confirm, 61000), Response::json(200, &json!({"grant":active})));
    assert_eq!(promote(), Response::json(200, &json!({"grant":active})));
    for side in [Authority::Stage, Authority::Registry] {
        assert_eq!(store.authorize(side, &active, None, 61000).status, 204);
        refused(store.authorize(side, &grant, Some(OP), 61000), "grant_mismatch");
    }
}

#[test]
fn a_registry_decision_cannot_be_skipped_by_a_conflicting_stage_report() {
    let store = Store::new();
    store.acquire("initial-lease", 1000);
    let decision = "c".repeat(64);
    store
        .index
        .0
        .execute("UPDATE v2_writer_work SET pending=?1, decision_head=?2", [OP, decision.as_str()])
        .unwrap();
    store
        .stage
        .0
        .execute("UPDATE v2_writer_work SET pending=?1, head=?2", [OP, "d".repeat(64).as_str()])
        .unwrap();
    let bind = store.begin(&wire("takeover"), 61000);
    let report = store.step(&bind, 61000);
    refused(store.step(&report, 61000), "ack_mismatch");
    let pending: String = store
        .index
        .0
        .query_row("SELECT decision_head FROM v2_writer_work", [], |row| row.get(0))
        .unwrap();
    assert_eq!(pending, decision);
    refused(store.begin(&wire("second-takeover"), 61001), "lease_busy");
}

#[test]
fn unknown_stage_and_public_confirmation_cannot_bootstrap_a_writer() {
    let store = Store::new();
    let mut unknown = wire("initial-lease");
    unknown.path = format!("/v2/stages/{OP}/lease");
    refused(store.begin(&unknown, 1000), "unknown_stage");
    let continuation = store.begin(&wire("initial-lease"), 1000);
    let public = Request::new(Method::Post, format!("/v2/stages/{STAGE}/lease/activate"))
        .header(REQUEST_HEADER, format!("{:032x}", 60))
        .body(continuation.body);
    assert!(!writer::matches(&public));
    assert_eq!(store.begin(&public, 1000).status, 400);
    assert!(store.stage.query("SELECT name FROM sqlite_master", &[]).unwrap().is_empty());
}
