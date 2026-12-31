#![cfg(feature = "rusqlite")]

mod support;
use support::Db;

use gesta_state::{
    http::{LEASE_HEADER, Method, REQUEST_HEADER, Request, Response},
    server::{Barrier, Server},
    v2::writer,
};
use serde_json::{Value as Json, json};
use std::sync::LazyLock;

fn case(name: &str) -> Json {
    static WIRE: LazyLock<String> = LazyLock::new(|| {
        std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/superpowers/fixtures/m32-1/v9/wire.jsonl"
        ))
        .unwrap()
    });
    let prefix = format!("{{\"case\":\"{name}\",");
    serde_json::from_str(WIRE.lines().find(|line| line.starts_with(&prefix)).unwrap()).unwrap()
}

fn request(name: &str, grant: Option<&Json>) -> Request {
    let input = &case(name)["input"]["request"];
    let mut req = Request::new(Method::Post, input["path"].as_str().unwrap())
        .header("authorization", "Bearer test");
    let mut body = input["body"].clone();
    for (key, value) in input["headers"].as_object().unwrap() {
        if key != LEASE_HEADER {
            req = req.header(key, value.as_str().unwrap());
        }
    }
    if let Some(grant) = grant {
        req = req.header(LEASE_HEADER, grant["token"].to_string());
        body["grant"] = grant.clone();
    }
    if input["method"] == "GET" {
        req.method = Method::Get;
        return req;
    }
    req.json(&body)
}

trait Serve {
    fn serve(&self, request: &Request) -> Response;
}

impl Serve for Server {
    fn serve(&self, request: &Request) -> Response {
        Server::serve(self, request)
    }
}

fn check(server: &impl Serve, name: &str, grant: Option<&Json>) -> Json {
    let expected = &case(name)["expect"]["ok"];
    let actual = server.serve(&request(name, grant));
    let body: Json = serde_json::from_slice(&actual.body).unwrap();
    assert_eq!(body, expected["body"], "{name}");
    assert_eq!(actual.status, expected["status"].as_u64().unwrap() as u16, "{name}");
    body
}

fn start() -> (Server, Json) {
    let server = Server::new_v2("test");
    server.set_now(1000);
    for name in ["bootstrap", "create-project", "binding-new"] {
        check(&server, name, None);
    }
    let mut lease = check(&server, "initial-lease", None);
    (server, lease["grant"].take())
}

fn denied(reply: Response, error: &str) {
    assert_eq!(reply, Response::json(409, &json!({"error":error})));
}

#[test]
fn stage_arguments_never_reach_the_index_and_opening_is_conditional() {
    let (server, grant) = start();
    let req = request("first-open", Some(&grant));
    let gate = writer::routed(&req).unwrap();
    assert_eq!(serde_json::from_slice::<Json>(&gate.request.body).unwrap(), grant);
    let mut forged = gate.request.into_owned();
    forged.headers = req.headers.clone();
    assert_eq!(server.serve(&forged).status, 404);
    check(&server, "unsupported-feature", Some(&grant));
    let mut changed = req.clone();
    let mut body: Json = serde_json::from_slice(&req.body).unwrap();
    body["predecessor"] = json!("0".repeat(64));
    changed.body = serde_json::to_vec(&body).unwrap();
    assert_eq!(server.serve(&changed).status, 409);
    check(&server, "first-open", Some(&grant));
    denied(server.serve(&changed), "request_conflict");
    check(&server, "first-open", Some(&grant));
    let duplicate = req.header(REQUEST_HEADER, "00000000000000000000000000000001");
    assert_eq!(server.serve(&duplicate).status, 400);
}

#[test]
fn capacity_and_plan_freeze_survive_lost_registry_and_stage_replies() {
    for stop in 0..=8 {
        let (server, grant) = start();
        check(&server, "first-open", Some(&grant));
        let mut q = server.queue().unwrap();
        assert!(q.send(1, request("reserve-capacity", Some(&grant))));
        for _ in 0..stop {
            if q.step(1) == Some(Barrier::Reply) {
                break;
            }
        }
        drop(q);
        for name in [
            "reserve-capacity",
            "put-first-deploy-race-approved-intent",
            "put-first-deploy-race-plan",
            "first-freeze",
            "admit-plan",
        ] {
            check(&server, name, Some(&grant));
            check(&server, name, Some(&grant));
        }
    }
}

fn frozen() -> (Server, Json) {
    let (server, grant) = start();
    for name in [
        "first-open",
        "reserve-capacity",
        "put-first-deploy-race-approved-intent",
        "put-first-deploy-race-plan",
        "first-freeze",
    ] {
        check(&server, name, Some(&grant));
    }
    (server, grant)
}

fn change(mut req: Request, id: u64, edit: impl FnOnce(&mut Json)) -> Request {
    let mut body: Json = serde_json::from_slice(&req.body).unwrap();
    edit(&mut body);
    req.headers.iter_mut().find(|(name, _)| name == REQUEST_HEADER).unwrap().1 =
        format!("{id:032x}");
    req.json(&body)
}

fn advance_membership(server: &Server) -> Json {
    let project = change(request("create-project", None), 17001, |body| {
        body["expected_membership_generation"] = json!(3);
        body["project"] = json!(format!("{:032x}", 17002));
        body["name"] = json!("other");
    });
    let register = change(request("binding-new", None), 17003, |body| {
        body["expected_membership_generation"] = json!(4);
        body["stage"] = json!(format!("{:032x}", 17004));
        body["stage_name"] = json!("test");
    });
    denied(server.serve(&project), "lease_busy");
    server.set_now(61000);
    assert_eq!(ok(server, &project)["membership_generation"], 4);
    assert_eq!(ok(server, &register)["registered_at"], 5);
    denied(server.serve(&request("takeover", None)), "stale_membership");
    let takeover = change(request("takeover", None), 17005, |body| {
        body["membership_generation"] = json!(5);
    });
    let grant = ok(server, &takeover)["grant"].take();
    assert_eq!(grant["membership_generation"], 5);
    grant
}

#[test]
fn registration_after_expiry_preserves_idle_and_stage_only_takeovers() {
    let (server, _) = start();
    assert_eq!(advance_membership(&server)["mode"], "active");

    let (server, grant) = start();
    let opening = check(&server, "first-open", Some(&grant));
    let next = advance_membership(&server);
    assert_eq!(next["mode"], "recovery_only");
    assert_eq!(read_recovery(&server, &next, "header", json!({})), opening);
    denied(server.serve(&request("fresh-open", Some(&next))), "recovery_only");
    assert_eq!(
        ok(&server, &request("abort-unused", Some(&next))),
        case("abort-finish")["expect"]["ok"]["body"]
    );
    assert_eq!(
        ok(&server, &request("fresh-open", Some(&active(&next))))["membership_generation"],
        5
    );
}

#[test]
fn a_successor_can_abort_admitted_work_after_unrelated_registration() {
    let (server, grant) = frozen();
    check(&server, "admit-plan", Some(&grant));
    check(&server, "reserve-owner", Some(&grant));
    let next = advance_membership(&server);
    for name in ["abort-unused", "abort-release", "abort-finish"] {
        check(&server, name, Some(&next));
    }
    assert_eq!(
        ok(&server, &request("fresh-open", Some(&active(&next))))["membership_generation"],
        5
    );
}

#[test]
fn a_successor_can_publish_the_original_checkpoint_after_unrelated_registration() {
    let (server, grant) = prepared();
    check(&server, "first-verify-0", Some(&grant));
    check(&server, "first-verify-1", Some(&grant));
    let next = advance_membership(&server);
    assert_eq!(next["mode"], "recovery_only");
    assert_eq!(read_recovery(&server, &next, "header", json!({}))["membership_generation"], 3);
    check(&server, "first-decide", Some(&next));
    check(&server, "first-resume", Some(&next));
    check(&server, "first-release", Some(&active(&next)));
}

#[test]
fn the_stage_reservation_survives_every_lost_claim_reply() {
    for stop in 0..=8 {
        let (server, grant) = frozen();
        let reserve = request("reserve-owner", Some(&grant));
        denied(server.serve(&reserve), "bounds_pending");
        check(&server, "admit-plan", Some(&grant));
        let other =
            change(reserve.clone(), 900, |body| body["instance"] = json!("aaaaaaaaaaaaaaaa"));
        denied(server.serve(&other), "outside_scope");
        let mut q = server.queue().unwrap();
        assert!(q.send(1, reserve.clone()));
        for _ in 0..stop {
            if q.step(1) == Some(Barrier::Reply) {
                break;
            }
        }
        drop(q);
        check(&server, "reserve-owner", Some(&grant));
        check(&server, "reserve-owner", Some(&grant));
        let changed = change(reserve, 901, |body| body["key"]["name"] = json!("different"));
        denied(server.serve(&changed), "key_reserved");
    }
}

#[test]
fn a_lost_claim_acknowledgement_can_be_recovered_but_not_reassigned() {
    let (server, grant) = frozen();
    check(&server, "admit-plan", Some(&grant));
    let mut queue = server.queue().unwrap();
    assert!(queue.send(1, request("reserve-owner", Some(&grant))));
    for expected in [
        Barrier::After,
        Barrier::Before,
        Barrier::After,
        Barrier::Before,
        Barrier::After,
        Barrier::Before,
    ] {
        assert_eq!(queue.step(1), Some(expected));
    }
    server.set_now(61000);
    let response = server.serve(&request("takeover", None));
    assert_eq!(response.status, 200);
    let body: Json = serde_json::from_slice(&response.body).unwrap();
    let next = &body["grant"];
    assert_eq!(next["mode"], "recovery_only");
    assert_eq!(queue.step(1), Some(Barrier::After));
    assert_eq!(queue.step(1), Some(Barrier::Reply));
    denied(queue.receive(1).unwrap(), "stale_writer");
    let reserve = request("reserve-owner", Some(next));
    let replay = change(reserve.clone(), 902, |_| {});
    assert_eq!(
        server.serve(&replay),
        Response::json(200, &case("reserve-owner")["expect"]["ok"]["body"])
    );
    let changed = change(reserve, 903, |body| body["key"]["name"] = json!("different"));
    denied(server.serve(&changed), "recovery_only");
}

fn dirty() -> (Server, Json) {
    let (server, grant) = frozen();
    check(&server, "admit-plan", Some(&grant));
    denied(server.serve(&request("first-mark", Some(&grant))), "stale_owner");
    check(&server, "reserve-owner", Some(&grant));
    let mark = request("first-mark", Some(&grant));
    denied(
        server.serve(&change(mark.clone(), 920, |body| body["root"] = json!("a".repeat(64)))),
        "stale_dirty",
    );
    let receipt = check(&server, "first-mark", Some(&grant));
    assert_eq!(server.serve(&change(mark.clone(), 921, |_| {})), Response::json(200, &receipt));
    denied(
        server.serve(&change(mark, 922, |body| body["expected_generation"] = json!(1))),
        "stale_dirty",
    );
    (server, grant)
}

fn read_recovery(server: &impl Serve, grant: &Json, suffix: &str, mut body: Json) -> Json {
    let mut req = request("read-create", Some(grant));
    req.path = format!("{}/recover/{suffix}", req.path.split_once("/recover/").unwrap().0);
    body["grant"] = grant.clone();
    let response = server.serve(&req.json(&body));
    let result: Json = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(response.status, 200, "{suffix}: {result:?}");
    result
}

#[test]
fn a_successor_recovers_the_pinned_intent_and_settles_the_exact_pending_version() {
    let (server, grant) = dirty();
    check(&server, "record-create", Some(&grant));
    server.set_now(61000);
    let takeover = server.serve(&request("takeover", None));
    let body: Json = serde_json::from_slice(&takeover.body).unwrap();
    let next = &body["grant"];
    assert_eq!(next["mode"], "recovery_only");
    let header = read_recovery(&server, next, "header", json!({}));
    assert_eq!(header["dirty"], case("first-mark")["expect"]["ok"]["body"]);
    let plan = read_recovery(
        &server,
        next,
        "plan",
        json!({"after":null,"limit":1,"root":header["plan_root"]}),
    );
    assert_eq!(plan["next"], Json::Null);
    let dispatch = &case("record-create")["input"]["request"]["body"]["dispatch"];
    assert_eq!(&plan["entries"][0]["key"], dispatch);
    let intent = read_recovery(
        &server,
        next,
        "intent",
        json!({"dispatch":dispatch,"root":header["plan_root"]}),
    );
    assert_eq!(intent["entry"], plan["entries"][0]);
    assert_eq!(
        intent["record"],
        case("put-first-deploy-race-approved-intent")["input"]["request"]["body"]["bytes"]
    );
    let pending = check(&server, "read-create", Some(next));
    let page = read_recovery(&server, next, "journal", json!({"root":header["journal_root"]}));
    assert_eq!(page, json!({"entries":[pending["entry"]],"next":null}));
    let wrong = change(request("read-create", Some(next)), 925, |body| {
        body["root"] = header["plan_root"].clone()
    });
    denied(server.serve(&wrong), "wrong_kind");
    let observed = request("record-create-observed", Some(next));
    denied(
        server.serve(&change(observed, 926, |body| body["expected"] = Json::Null)),
        "stale_journal",
    );
    check(&server, "record-create-observed", Some(next));
    denied(server.serve(&request("read-create", Some(next))), "not_reachable");
    let stale = change(request("record-create", Some(next)), 927, |_| {});
    denied(server.serve(&stale), "stale_journal");
}

#[test]
fn competing_outcomes_cannot_overwrite_a_completed_dispatch() {
    let (server, grant) = dirty();
    check(&server, "record-create", Some(&grant));
    let observed = request("record-create-observed", Some(&grant));
    let late = change(observed.clone(), 928, |b| {
        b["outcome"] = json!("failed");
        b["record"] = json!("YWJj")
    });
    let mut q = server.queue().unwrap();
    assert!(q.send(1, late));
    assert_eq!(q.step(1), Some(Barrier::After));
    assert_eq!(q.step(1), Some(Barrier::Before));
    let installed = check(&server, "record-create-observed", Some(&grant));
    assert_eq!(q.step(1), Some(Barrier::After));
    assert_eq!(q.step(1), Some(Barrier::Reply));
    denied(q.receive(1).unwrap(), "stale_journal");
    assert_eq!(server.serve(&change(observed, 929, |_| {})), Response::json(200, &installed));
}

#[test]
fn immutable_uploads_survive_conflicts_and_replay_in_dependency_order() {
    let (server, grant) = start();
    for name in ["first-open", "reserve-capacity", "missing-plan"] {
        check(&server, name, Some(&grant));
    }
    for complete in [false, true] {
        let (server, grant) = dirty();
        let apply = |name: &str| check(&server, name, Some(&grant));
        apply("record-create");
        apply("record-create-observed");
        let stage = |kind| {
            for action in ["put", "conflict", "repeat"] {
                apply(&format!("{action}-{kind}"));
            }
        };
        for kind in ["payload", "leaf", "delta"] {
            stage(kind);
        }
        for kind in ["ownership", "affected", "evidence", "evidence-index"] {
            apply(&format!("put-first-deploy-race-{kind}"));
        }
        if complete {
            stage("head");
        }
        stage("inventory");
        apply("first-checkpoint");
        if complete {
            apply("first-prepare");
            apply("first-verify-0");
            apply("first-verify-1");
        } else {
            apply("missing-candidate");
        }
    }
}

fn checkpointed() -> (Server, Json) {
    let (server, grant) = dirty();
    check(&server, "record-create", Some(&grant));
    let early = change(request("first-checkpoint", Some(&grant)), 940, |body| {
        let header = read_recovery(&server, &grant, "header", json!({}));
        body["expected_journal"] = header["journal_root"].clone();
        body["checkpoint"]["journal_root"] = header["journal_root"].clone();
        body["checkpoint"]["resolution_root"] = header["resolution_root"].clone();
    });
    denied(server.serve(&early), "incomplete");
    check(&server, "record-create-observed", Some(&grant));
    for kind in ["resource", "resources", "ownership", "owner-delta", "inventory", "affected"] {
        check(&server, &format!("put-first-deploy-race-{kind}"), Some(&grant));
    }
    check(&server, "missing-evidence", Some(&grant));
    for kind in ["evidence", "evidence-index", "head"] {
        check(&server, &format!("put-first-deploy-race-{kind}"), Some(&grant));
    }
    let substituted = change(request("first-checkpoint", Some(&grant)), 941, |body| {
        body["checkpoint"]["resolution_root"] = Json::Null
    });
    denied(server.serve(&substituted), "resolution_conflict");
    check(&server, "first-checkpoint", Some(&grant));
    (server, grant)
}

fn prepared() -> (Server, Json) {
    let (server, grant) = checkpointed();
    let forged = change(request("first-prepare", Some(&grant)), 942, |body| {
        body["manifest"]["revision"] = json!(2)
    });
    denied(server.serve(&forged), "manifest_mismatch");
    check(&server, "first-prepare", Some(&grant));
    (server, grant)
}

#[test]
fn verification_resumes_at_the_committed_page_not_the_clients_offset() {
    let (server, grant) = prepared();
    let mut q = server.queue().unwrap();
    assert!(q.send(1, request("first-verify-0", Some(&grant))));
    for barrier in [Barrier::After, Barrier::Before, Barrier::After] {
        assert_eq!(q.step(1), Some(barrier));
    }
    drop(q);
    server.set_now(61000);
    let body: Json =
        serde_json::from_slice(&server.serve(&request("takeover", None)).body).unwrap();
    let next = &body["grant"];
    assert_eq!(next["mode"], "recovery_only");
    for name in [
        "recover-prepared",
        "recover-publication",
        "recover-evidence",
        "recover-wrong-role",
        "recover-unreachable",
        "recover-other-operation",
        "other-operation",
        "different-plan",
        "stale-verification",
        "cursor-skip",
        "cursor-stale-visited",
        "cursor-skip-offset",
        "cursor-override-phase",
        "cursor-erase-frontier",
        "first-verify-1",
        "cursor-after-completion",
    ] {
        check(&server, name, Some(next));
    }
    server.set_now(next["expires_ms"].as_u64().unwrap());
    check(&server, "recover-expired", Some(next));
}

#[test]
fn proof_binds_the_exact_inventory_and_checkpoint() {
    let (server, grant) = prepared();
    let first = check(&server, "first-verify-0", Some(&grant));
    let replay = change(request("first-prepare", Some(&grant)), 943, |_| {});
    assert_eq!(server.serve(&replay), Response::json(200, &first));
    let proof = check(&server, "first-verify-1", Some(&grant));
    let recovered =
        read_recovery(&server, &grant, "publication", json!({"manifest":proof["manifest"]}));
    assert_eq!(recovered["cursor"], proof);
    assert_eq!(
        recovered["checkpoint"],
        case("first-checkpoint")["input"]["request"]["body"]["checkpoint"]
    );
}

fn reader(id: u64, revision: u64) -> Request {
    change(request("pin-before", None), 1000 + id, |body| {
        body["revision"] = json!(revision);
        body["id"] = json!(format!("{id:032x}"));
    })
}
fn pinned(pin: &Json, kind: &str, id: &Json) -> Request {
    let target = format!(
        "/v2/stages/{}/{kind}/{}?pin={}",
        pin["stage"].as_str().unwrap(),
        id.as_str().unwrap(),
        pin["id"].as_str().unwrap()
    );
    Request::from_target(Method::Get, &target)
        .header("authorization", "Bearer test")
        .header("gesta-state-protocol", "2")
}
fn ok(server: &Server, req: &Request) -> Json {
    let reply = server.serve(req);
    let body = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.status, 200, "{body}");
    body
}
#[test]
fn a_reader_is_not_live_until_the_registry_rechecks_its_sample() {
    let (server, grant) = prepared();
    let old = ok(&server, &reader(1, 0));
    assert_eq!(old["dirty"]["generation"], 1);
    let mut pending = old.clone();
    pending["id"] = json!(format!("{:032x}", 2));
    let mut delayed = server.queue().unwrap();
    assert!(delayed.send(1, reader(2, 0)));
    for _ in 0..2 {
        assert_eq!(delayed.step(1), Some(Barrier::After));
        assert_eq!(delayed.step(1), Some(Barrier::Before));
    }
    let read = pinned(&pending, "pages", &old["head"]);
    denied(server.serve(&read), "restart");
    check(&server, "first-verify-0", Some(&grant));
    check(&server, "first-verify-1", Some(&grant));
    check(&server, "first-decide", Some(&grant));
    denied(server.serve(&reader(3, 0)), "fenced");
    check(&server, "first-resume", Some(&grant));
    assert_eq!(delayed.step(1), Some(Barrier::After));
    assert_eq!(delayed.step(1), Some(Barrier::Reply));
    denied(delayed.receive(1).unwrap(), "restart");
    denied(server.serve(&read), "restart");
    let now = ok(&server, &reader(4, 1));
    assert_eq!(now["ownership_epoch"], 1);
    assert_eq!(now["gate_sequence"], 2);
    assert_eq!(now["dirty"], json!({"generation":2,"root":null}));
    let before = ok(&server, &pinned(&old, "pages", &old["head"]));
    assert_eq!(before["dirty"], old["dirty"]);
    assert_eq!(before["revision"], 0);
    assert_eq!(before["page"]["revision"], old["revision"]);
    let head = ok(&server, &pinned(&now, "pages", &now["head"]));
    let resources = &head["page"]["roots"]["resources"];
    let page = ok(&server, &pinned(&now, "pages", resources));
    let version = &page["page"]["entries"][0]["value"]["version"];
    assert_eq!(ok(&server, &pinned(&now, "versions", version))["revision"], 1);
    denied(server.serve(&pinned(&old, "pages", resources)), "not_reachable");
    denied(server.serve(&pinned(&old, "versions", version)), "not_reachable");
    denied(
        server.serve(&pinned(&now, "pages", &head["page"]["roots"]["ownership"])),
        "not_reachable",
    );
}

#[test]
fn expired_and_released_pins_stop_authorizing_reads_and_free_slots() {
    let (server, _) = start();
    for id in 1..=64 {
        ok(&server, &reader(id, 0));
    }
    let pin = ok(&server, &reader(1, 0));
    let read = pinned(&pin, "pages", &pin["head"]);
    denied(server.serve(&reader(65, 0)), "pin_limit");
    let release = change(request("unpin-before", None), 2000, |b| b["id"] = pin["id"].clone());
    for _ in 0..2 {
        assert_eq!(ok(&server, &release), json!({"released":true}));
    }
    denied(server.serve(&read), "restart");
    let last = ok(&server, &reader(65, 0));
    let read = pinned(&last, "pages", &last["head"]);
    server.advance(59999);
    assert_eq!(ok(&server, &read)["revision"], 0);
    server.advance(1);
    denied(server.serve(&read), "restart");
    denied(server.serve(&reader(65, 0)), "restart");
    ok(&server, &reader(66, 0));
}

fn decided() -> (Server, Json) {
    let (server, grant) = prepared();
    check(&server, "first-verify-0", Some(&grant));
    check(&server, "first-verify-1", Some(&grant));
    check(&server, "first-decide", Some(&grant));
    check(&server, "first-decide", Some(&grant));
    (server, grant)
}

#[test]
fn only_a_terminal_gate_receipt_releases_the_slot_for_a_new_deployment() {
    let (server, grant) = decided();
    denied(server.serve(&request("first-release", Some(&grant))), "incomplete");
    let wrong = change(request("first-resume", Some(&grant)), 951, |body| {
        body["manifest"] = json!("f".repeat(64))
    });
    denied(server.serve(&wrong), "manifest_mismatch");
    let receipt = check(&server, "first-resume", Some(&grant));
    assert_eq!(receipt, check(&server, "first-completed", Some(&grant)));
    check(&server, "first-release", Some(&grant));
    check(&server, "first-release", Some(&grant));
    check(&server, "first-result", None);
    let reused = change(request("first-open", Some(&grant)), 952, |_| {});
    denied(server.serve(&reused), "id_collision");
    let fresh = change(request("first-open", Some(&grant)), 953, |body| {
        body["operation"] = json!(format!("{:032x}", 954));
        body["requested_capacity"] = json!(format!("{:032x}", 955));
        body["predecessor"] =
            case("first-prepare")["input"]["request"]["body"]["manifest"]["candidate_head"].clone();
    });
    let next = server.serve(&fresh);
    assert_eq!(next.status, 200);
    let header: Json = serde_json::from_slice(&next.body).unwrap();
    assert_eq!(header["dirty"], json!({"generation":2,"root":null}));
    assert_eq!(header["ownership_epoch"], 1);
    check(&server, "first-result", None);
}

#[test]
fn takeover_recovers_every_lost_publication_acknowledgement() {
    for step in 0..=24 {
        let (server, grant) = decided();
        let mut q = server.queue().unwrap();
        assert!(q.send(1, change(request("first-resume", Some(&grant)), 960, |_| {})));
        for _ in 0..step {
            if q.step(1) == Some(Barrier::Reply) {
                break;
            }
        }
        drop(q);
        server.set_now(61000);
        let next: Json =
            serde_json::from_slice(&server.serve(&request("takeover", None)).body).unwrap();
        let successor = &next["grant"];
        assert_eq!(successor["mode"], "recovery_only", "step {step}");
        check(&server, "first-resume", Some(successor));
        check(&server, "first-result", None);
        check(&server, "first-release", Some(&active(successor)));
    }
}

fn active(recovery: &Json) -> Json {
    let mut grant = recovery.clone();
    grant["mode"] = json!("active");
    grant["operation"] = Json::Null;
    grant
}

#[test]
fn lost_promotion_replies_replay_only_the_terminal_resume_and_preserve_the_slot() {
    for stop in 0..=10 {
        let (server, predecessor) = decided();
        let terminal = check(&server, "first-completed", Some(&predecessor));
        server.set_now(61000);
        let takeover: Json =
            serde_json::from_slice(&server.serve(&request("takeover", None)).body).unwrap();
        let recovery = &takeover["grant"];
        assert_eq!(recovery["mode"], "recovery_only");
        let promoted = active(recovery);
        denied(server.serve(&request("first-release", Some(&promoted))), "grant_mismatch");
        denied(server.serve(&request("first-release", Some(recovery))), "incomplete");
        let resume = request("first-resume", Some(recovery));
        let mut queue = server.queue().unwrap();
        assert!(queue.send(1, resume.clone()));
        for _ in 0..stop {
            if queue.step(1) == Some(Barrier::Reply) {
                break;
            }
        }
        drop(queue);
        assert_eq!(server.serve(&resume), Response::json(200, &terminal), "step {stop}");
        denied(server.serve(&request("first-release", Some(recovery))), "grant_mismatch");
        denied(server.serve(&request("first-resume", Some(&predecessor))), "stale_writer");
        let wrong = change(resume.clone(), 970, |b| b["manifest"] = json!("a".repeat(64)));
        denied(server.serve(&wrong), "manifest_mismatch");
        let next = change(request("first-open", Some(&promoted)), 971, |body| {
            body["operation"] = json!(format!("{:032x}", 972));
            body["requested_capacity"] = json!(format!("{:032x}", 973));
            body["predecessor"] =
                case("first-prepare")["input"]["request"]["body"]["manifest"]["candidate_head"]
                    .clone();
        });
        denied(server.serve(&next), "wrong_operation");
        check(&server, "first-release", Some(&promoted));
        assert_eq!(server.serve(&next).status, 200);
        assert_eq!(server.serve(&resume), Response::json(200, &terminal));
        server.set_now(121000);
        denied(server.serve(&resume), "lease_lost");
    }
}

#[test]
fn a_lost_index_credit_and_delayed_promotion_confirmation_survive_another_takeover() {
    let (server, first) = decided();
    check(&server, "first-completed", Some(&first));
    let mut queue = server.queue().unwrap();
    assert!(queue.send(1, request("first-release", Some(&first))));
    // Stop after the index credit, before the stage receives it.
    for _ in 0..3 {
        assert_eq!(queue.step(1), Some(Barrier::After));
        assert_eq!(queue.step(1), Some(Barrier::Before));
    }
    server.set_now(61000);
    let second: Json =
        serde_json::from_slice(&server.serve(&request("takeover", None)).body).unwrap();
    assert!(queue.send(2, request("first-resume", Some(&second["grant"]))));
    // The stage has activated, but confirmation is still in flight.
    for _ in 0..4 {
        assert_eq!(queue.step(2), Some(Barrier::After));
        assert_eq!(queue.step(2), Some(Barrier::Before));
    }
    server.set_now(121000);
    let third: Json =
        serde_json::from_slice(&server.serve(&request("second-takeover", None)).body).unwrap();
    assert_eq!(third["grant"]["mode"], "recovery_only");
    for id in [1, 2] {
        assert_eq!(queue.step(id), Some(Barrier::After));
        assert_eq!(queue.step(id), Some(Barrier::Reply));
        denied(queue.receive(id).unwrap(), "stale_writer");
    }
    let resume = change(request("first-resume", Some(&third["grant"])), 980, |_| {});
    assert_eq!(
        server.serve(&resume),
        Response::json(200, &case("first-resume")["expect"]["ok"]["body"])
    );
    let release = change(request("first-release", Some(&active(&third["grant"]))), 981, |_| {});
    assert_eq!(server.serve(&release), Response::json(200, &json!({"released":true})));
}

// Keep the authorities separate and observable. Every step uses the same
// routing and transaction boundaries as the server, including lost answers.
struct SqlStore {
    index: Db,
    stage: Db,
    now: u64,
}

impl SqlStore {
    fn transaction(
        db: &Db,
        f: impl FnOnce(&Db) -> Result<Response, gesta_state::sql::SqlError>,
    ) -> Response {
        let tx = db.0.unchecked_transaction().unwrap();
        let reply = f(db).unwrap();
        tx.commit().unwrap();
        reply
    }

    fn begin(&self, req: &Request) -> Response {
        match gesta_state::front::route_v2(req, Some("test")) {
            gesta_state::front::Route::Index => (),
            gesta_state::front::Route::Respond(response) => return response,
            _ => panic!("unexpected v2 route"),
        }
        let routed = writer::routed(req).unwrap();
        let answer = Self::transaction(&self.index, |db| {
            gesta_state::v2::index(db, &routed.request, self.now)
        });
        routed.forward(answer)
    }

    fn step(&self, reply: &Response) -> Response {
        assert_eq!(reply.status, 202);
        let rpc = gesta_state::v2::continuation(reply).unwrap();
        let target = if rpc.locator.is_some() { &self.stage } else { &self.index };
        Self::transaction(target, |db| writer::participant(db, &rpc, self.now))
    }
}

impl Serve for SqlStore {
    fn serve(&self, request: &Request) -> Response {
        let mut reply = self.begin(request);
        while reply.status == 202 {
            reply = self.step(&reply);
        }
        reply
    }
}

fn scenario(file: &str, name: &str) -> Json {
    let prefix = format!("{{\"case\":\"{name}\",");
    let data = std::fs::read_to_string(format!(
        "{}/../../docs/superpowers/fixtures/m32-1/v9/{file}.jsonl",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap();
    serde_json::from_str(data.lines().find(|line| line.starts_with(&prefix)).unwrap()).unwrap()
}

fn authorities() -> (SqlStore, Json) {
    let server = SqlStore {
        index: Db(rusqlite::Connection::open_in_memory().unwrap()),
        stage: Db(rusqlite::Connection::open_in_memory().unwrap()),
        now: 1000,
    };
    for name in ["bootstrap", "create-project", "binding-new"] {
        check(&server, name, None);
    }
    let grant = check(&server, "initial-lease", None)["grant"].take();
    (server, grant)
}

fn leased(initial: &Json) -> (SqlStore, Json) {
    let (mut server, _) = authorities();
    server.now = initial["now_ms"].as_u64().unwrap();
    let grant = &initial["active"];
    let stage = grant["stage"].as_str().unwrap();
    let writer: writer::Grant = serde_json::from_value(grant.clone()).unwrap();
    let lease=serde_json::to_vec(&json!({"fence":writer.fence,"operation":writer.operation,"token":writer.token,"phase":"Ready","promoted":null})).unwrap();
    for db in [&server.index.0, &server.stage.0] {
        db.execute(
            "UPDATE v2_writers SET lease=?2,deadline=?3 WHERE stage=?1",
            rusqlite::params![stage, lease, grant["expires_ms"].as_i64().unwrap()],
        )
        .unwrap();
    }
    (server, grant.clone())
}

// Seed only the declared predecessor closure. These scenarios have leaf
// indexes and sealed versions for resources and active or outstanding copies.
fn prior_stage(initial: &Json, registry_owner: &Json) -> (SqlStore, Json) {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use gesta_state::v2::objects::Objects;
    use rusqlite::params;
    let (server, grant) = leased(initial);
    let stage = grant["stage"].as_str().unwrap();
    let data = |file: &str| -> Json {
        serde_json::from_reader(
            std::fs::File::open(format!(
                "{}/../../docs/superpowers/fixtures/m32-1/v9/{file}.json",
                env!("CARGO_MANIFEST_DIR")
            ))
            .unwrap(),
        )
        .unwrap()
    };
    let objects = data("objects");
    let versions = data("versions");
    let id = initial["head"].as_str().unwrap();
    let head = &objects[id];
    let store = Objects::open(&server.stage, stage).unwrap();
    for (root, kind, record) in [
        ("resources", "resources", Some("resource")),
        ("ownership", "ownership", None),
        ("evidence", "evidence_index", Some("evidence")),
    ] {
        let page = head["roots"][root].as_str().unwrap();
        if let Some(role) = record {
            for entry in objects[page]["entries"].as_array().unwrap() {
                let version = entry["value"]["version"].as_str().unwrap();
                store
                    .put(
                        role,
                        version,
                        URL_SAFE_NO_PAD.decode(versions[version].as_str().unwrap()).unwrap(),
                    )
                    .unwrap();
            }
        }
        store.put(kind, page, serde_json::to_vec(&objects[page]).unwrap()).unwrap();
    }
    store.put("head", id, serde_json::to_vec(head).unwrap()).unwrap();
    let owner = &initial["owner"];
    let resource = owner["resource"].as_str().unwrap();
    let operation = owner["operation"].as_str().unwrap();
    let epoch = head["ownership_epoch"].as_i64().unwrap();
    for db in [&server.index.0, &server.stage.0] {
        db.execute(
            "UPDATE v2_writer_work SET head=?2,ownership_epoch=?3 WHERE stage=?1",
            params![stage, id, epoch],
        )
        .unwrap();
    }
    let index = &server.index.0;
    index.execute_batch("CREATE TABLE v2_gates(stage TEXT PRIMARY KEY,sequence INTEGER NOT NULL,closed_by TEXT);
        CREATE TABLE v2_owner_heads(stage TEXT PRIMARY KEY,generation INTEGER NOT NULL);
        CREATE TABLE v2_owner_changes(stage TEXT,resource TEXT,generation INTEGER,claim BLOB,disposition BLOB,PRIMARY KEY(stage,resource,generation));").unwrap();
    index
        .execute(
            "INSERT INTO v2_gates VALUES(?1,?2,NULL)",
            params![stage, initial["gate_sequence"].as_i64().unwrap()],
        )
        .unwrap();
    index.execute("INSERT INTO v2_owner_heads VALUES(?1,?2)", params![stage, epoch]).unwrap();
    index.execute_batch("CREATE TABLE v2_claims(resource TEXT PRIMARY KEY,operation TEXT,instance TEXT UNIQUE,stage TEXT,status TEXT,owner_generation INTEGER)").unwrap();
    index
        .execute(
            "INSERT INTO v2_claims VALUES(?1,?2,?3,?4,'installed',?5)",
            params![
                resource,
                operation,
                registry_owner["instances"][0]["id"].as_str().unwrap(),
                stage,
                registry_owner["owner_generation"].as_i64().unwrap()
            ],
        )
        .unwrap();
    index
        .execute(
            "INSERT INTO v2_owner_changes VALUES(?1,?2,?3,?4,?5)",
            params![stage, resource, epoch, serde_json::to_vec(registry_owner).unwrap(), b"null"],
        )
        .unwrap();
    server
        .stage
        .0
        .execute_batch(
            "CREATE TABLE v2_dirty(stage TEXT PRIMARY KEY,generation INTEGER NOT NULL,root TEXT)",
        )
        .unwrap();
    server
        .stage
        .0
        .execute(
            "INSERT INTO v2_dirty VALUES(?1,?2,NULL)",
            params![stage, initial["dirty"]["generation"].as_i64().unwrap()],
        )
        .unwrap();
    let local = &server.stage.0;
    local.execute_batch("CREATE TABLE v2_declarations(resource TEXT PRIMARY KEY,operation TEXT,instance TEXT UNIQUE,parent TEXT,token TEXT,name TEXT,status TEXT,confirmed INTEGER,depth INTEGER,UNIQUE(parent,token,name));
        CREATE TABLE v2_published_members(operation TEXT,resource TEXT,delta BLOB,PRIMARY KEY(operation,resource));").unwrap();
    local
        .execute(
            "INSERT INTO v2_declarations VALUES(?1,?2,?3,'',?4,'archive','published',1,1)",
            params![
                resource,
                operation,
                owner["instances"][0]["id"].as_str().unwrap(),
                owner["type"].as_str().unwrap()
            ],
        )
        .unwrap();
    local
        .execute(
            "INSERT INTO v2_published_members VALUES(?1,?2,?3)",
            params![
                operation,
                resource,
                serde_json::to_vec(&json!({"before":null,"after":owner})).unwrap()
            ],
        )
        .unwrap();
    (server, grant)
}

fn local_plan(server: &SqlStore, grant: &Json, prefix: &str) {
    check(server, &format!("{prefix}-open"), Some(grant));
    check(server, "reserve-capacity", Some(grant));
    if prefix != "local" {
        let name = match prefix {
            "retain" => "retained-copy",
            "create-first" => "create-first-replacement",
            "replacement" => "delete-first-crash",
            "delete" => "delete-last",
            "cleanup" => "ordinary-cleanup",
            "update" => "ordinary-update",
            _ => panic!("unknown plan: {prefix}"),
        };
        check(server, &format!("put-{name}-approved-intent"), Some(grant));
        if prefix == "replacement" {
            check(server, "put-delete-first-crash-approved-intent-2", Some(grant));
        }
        check(server, &format!("put-{name}-plan"), Some(grant));
    }
    let frozen = check(server, &format!("{prefix}-freeze"), Some(grant));
    let admit = change(request("admit-plan", Some(grant)), 12100, |b| {
        b["plan_root"] = frozen["plan_root"].clone()
    });
    let bounds = scenario("participants", &format!("bounds-{prefix}-confirm"));
    let reply = server.serve(&admit);
    assert_eq!(reply.status, 200);
    assert_eq!(serde_json::from_slice::<Json>(&reply.body).unwrap(), bounds["expect"]["ok"]);
}

fn reserve_copy(grant: &Json) -> Request {
    let step = scenario("steps", "reserve-replacement");
    change(request("reserve-owner", Some(grant)), 18100, |b| {
        *b = step.get("input").unwrap().clone();
        b["grant"] = grant.clone();
    })
}

#[test]
fn reduced_replacements_recover_on_either_side_of_registry_retirement() {
    for name in ["reduce-update", "reduce-noop"] {
        let trace = scenario("scenarios", name);
        let initial = &trace["input"]["initial"];
        let (mut server, old) = prior_stage(initial, &initial["owner"]);
        local_plan(&server, &old, "create-first");
        let reserve = reserve_copy(&old);
        let proposal = server.step(&server.begin(&reserve));
        assert_eq!(server.step(&server.step(&proposal)).status, 200);
        let resolve = format!("{name}-resolve");
        let release = format!("{name}-confirm-release");
        let stale = change(request(&resolve, Some(&old)), 19100, |b| {
            b["expected_root"] = json!("0".repeat(64))
        });
        denied(server.serve(&stale), "stale_journal");
        let resolved = check(&server, &resolve, Some(&old));
        if name == "reduce-update" {
            check(&server, "change-resolution", Some(&old));
        }
        let conflicting = change(request(&resolve, Some(&old)), 19101, |b| {
            b["resolution"]["instance"] = resolved["release"]["instance"].clone()
        });
        denied(server.serve(&conflicting), "resolution_conflict");
        denied(server.serve(&request("create-first-mark", Some(&old))), "blocked");
        let foreign =
            change(request(&release, Some(&old)), 19102, |b| b["root"] = json!("0".repeat(64)));
        denied(server.serve(&foreign), "ack_mismatch");
        let delayed = if name == "reduce-noop" {
            let attempt = change(request(&release, Some(&old)), 19103, |_| {});
            let answer = server.step(&server.step(&server.begin(&attempt)));
            denied(server.step(&proposal), "retired");
            Some(answer)
        } else {
            None
        };
        server.now = 61000;
        let grant = check(&server, "takeover", None)["grant"].take();
        if let Some(answer) = delayed {
            denied(server.step(&answer), "stale_writer");
        }
        denied(server.serve(&request(&release, Some(&old))), "stale_writer");
        let run = |suffix: &str| check(&server, &format!("{name}-{suffix}"), Some(&grant));
        run("read-header");
        let mut page = run("read-resolution");
        let stale_page =
            change(request(&format!("{name}-read-resolution"), Some(&grant)), 19107, |b| {
                b["root"] = Json::Null
            });
        denied(server.serve(&stale_page), "stale_cursor");
        if name == "reduce-update" {
            let answer = server.step(&server.step(&server.begin(&request(&release, Some(&grant)))));
            let mut ack = serde_json::from_slice::<Json>(&answer.body).unwrap();
            let foreign = scenario("participants", "reduce-update-foreign-release");
            ack["action"]["ReleaseInstance"]["receipt"] =
                foreign["input"]["message"]["receipt"].clone();
            denied(server.step(&Response::json(202, &ack)), "ack_mismatch");
            assert_eq!(run("read-resolution"), page);
        }
        run("confirm-release");
        run("confirm-release");
        let reserve_again = change(reserve_copy(&grant), 19108, |_| {});
        denied(server.serve(&reserve_again), "retired");
        let replay = change(request(&resolve, Some(&grant)), 19104, |_| {});
        assert_eq!(server.serve(&replay), Response::json(200, &resolved));
        page["releases"][0]["state"] = json!("confirmed");
        let read = change(request(&format!("{name}-read-resolution"), Some(&grant)), 19105, |_| {});
        assert_eq!(server.serve(&read), Response::json(200, &page));
        if name == "reduce-update" {
            check(&server, "create-first-mark", Some(&grant));
            let missing = change(request("reduce-update-pending", Some(&grant)), 19106, |b| {
                b.as_object_mut().unwrap().remove("resolution_root");
            });
            denied(server.serve(&missing), "resolution_conflict");
            run("pending");
            run("observed");
        }
        for object in
            ["put-local-only-inventory", "put-reduce-update-head", "put-first-deploy-race-affected"]
        {
            check(&server, object, Some(&grant));
        }
        for suffix in ["checkpoint", "prepare", "verify-0", "swap"] {
            run(suffix);
        }
        check(&server, &format!("{name}-release"), Some(&active(&grant)));
        published_copy(&server, &trace["expect"]["ok"]);
        let gate:i64=server.index.0.query_row("SELECT sequence FROM v2_gates WHERE closed_by IS NULL AND NOT EXISTS(SELECT 1 FROM v2_copy_claims)",[],|r|r.get(0)).unwrap();
        assert_eq!(initial["gate_sequence"], gate);
        let calls: i64 =
            server.stage.0.query_row("SELECT count(*) FROM v2_journal", [], |r| r.get(0)).unwrap();
        assert_eq!(trace["expect"]["ok"]["updates"], calls);
    }
}

fn reserved_copy(name: &str, prefix: &str) -> (SqlStore, Json) {
    let initial = &scenario("scenarios", name)["input"]["initial"];
    let (server, grant) = prior_stage(initial, &initial["owner"]);
    local_plan(&server, &grant, prefix);
    let reserve = reserve_copy(&grant);
    let stale = change(reserve_copy(&grant), 18101, |b| {
        b["expected"]["instances"][0]["evidence"] = json!(format!("{:032x}", 34))
    });
    denied(server.serve(&stale), "stale_owner");
    let other = change(reserve_copy(&grant), 18102, |b| b["instance"] = json!("xxxxxxxxxxxxxxxx"));
    denied(server.serve(&other), "outside_scope");
    let sent = server.step(&server.begin(&reserve));
    let delayed = server.step(&sent);
    let mark = format!("{prefix}-mark");
    denied(server.serve(&request(&mark, Some(&grant))), "stale_owner");
    let expected = Response::json(200, &scenario("steps", "reserve-replacement")["expect"]["ok"]);
    assert_eq!(server.serve(&reserve), expected);
    assert_eq!(server.step(&delayed), expected);
    check(&server, &mark, Some(&grant));
    (server, grant)
}

fn published_copy(server: &SqlStore, expected: &Json) {
    let claim: Vec<u8> = server
        .index
        .0
        .query_row(
            "SELECT claim FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(expected["owner"], serde_json::from_slice::<Json>(&claim).unwrap());
    for (db, query) in [
        (&server.index.0, "SELECT instance FROM v2_claims WHERE status='installed'"),
        (
            &server.stage.0,
            "SELECT instance FROM v2_declarations WHERE status='published' AND NOT EXISTS(SELECT 1 FROM v2_replacements)",
        ),
    ] {
        let current: String = db.query_row(query, [], |r| r.get(0)).unwrap();
        assert_eq!(expected["owner"]["instances"][0]["id"], current);
        let head: String = db
            .query_row(
                "SELECT head FROM v2_writer_work WHERE pending IS NULL AND reservations=0",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(expected["head"], head);
    }
}

fn start_copy(name: &str, grant: &Json, id: u64) -> Request {
    let mut req = change(request(name, Some(grant)), id, |_| {});
    req.path.push_str("/start");
    req
}

#[test]
fn aborting_a_lost_copy_reservation_preserves_the_live_declaration() {
    let initial = &scenario("scenarios", "create-first-replacement")["input"]["initial"];
    for charged in [false, true] {
        let (server, grant) = prior_stage(initial, &initial["owner"]);
        local_plan(&server, &grant, "create-first");
        let sent = server.step(&server.begin(&reserve_copy(&grant)));
        let late = if charged { server.step(&sent) } else { sent };
        let abort = change(request("abort-unused", Some(&grant)), 18130, |b| {
            b["predecessor"] = initial["head"].clone()
        });
        assert_eq!(
            server.serve(&abort),
            Response::json(200, &case("abort-unused")["expect"]["ok"]["body"])
        );
        denied(server.step(&late), if charged { "reserved" } else { "aborting" });
        check(&server, "abort-release", Some(&grant));
        let result = server.serve(&request("abort-finish", Some(&grant)));
        let mut expected = case("abort-finish")["expect"]["ok"]["body"].take();
        expected["head"] = initial["head"].clone();
        assert_eq!(result, Response::json(200, &expected));
        published_copy(&server, initial);
        let free: bool = server
            .index
            .0
            .query_row("SELECT NOT EXISTS(SELECT 1 FROM v2_copy_claims)", [], |r| r.get(0))
            .unwrap();
        assert!(free);
    }
}

#[test]
fn delete_first_replacement_recovers_each_pending_slot_without_reusing_the_prior() {
    for name in [
        "delete-first-crash",
        "delete-first-before-call",
        "replacement-create-crash",
        "replacement-before-create",
    ] {
        let (mut server, mut grant) = reserved_copy(name, "replacement");
        let trace = scenario("scenarios", name);
        denied(server.serve(&request("record-replacement-create", Some(&grant))), "blocked");
        denied(server.serve(&start_copy("record-replacement-create", &grant, 18103)), "blocked");
        let mut marked = false;
        for item in trace["input"]["steps"].as_array().unwrap() {
            let Some(case) = item["run"].as_str().and_then(|s| s.strip_prefix("wire/")) else {
                continue;
            };
            if case == "replacement-mark" {
                marked = true;
                continue;
            }
            if !marked {
                continue;
            }
            match case {
                "takeover" => {
                    server.now = 61000;
                    let old = grant;
                    grant = check(&server, "takeover", None)["grant"].take();
                    denied(
                        server.serve(&request("record-delete-first", Some(&old))),
                        "stale_writer",
                    );
                    let header = read_recovery(&server, &grant, "header", json!({}));
                    let journal = read_recovery(
                        &server,
                        &grant,
                        "journal",
                        json!({"root":header["journal_root"]}),
                    );
                    let discover = &scenario("steps", &format!("discover-{name}"))["expect"]["ok"];
                    assert_eq!(header["dirty"], discover["dirty"]);
                    assert_eq!(header["resolution_root"], discover["resolution"]);
                    let entries = journal["entries"].as_array().unwrap();
                    assert_eq!(entries.len(), discover["journal"].as_object().unwrap().len());
                    for entry in entries {
                        let dispatch = entry["dispatch"].as_str().unwrap();
                        assert_eq!(entry["version"], discover["journal"][dispatch]);
                        assert_eq!(
                            entry["resource"],
                            trace["input"]["initial"]["owner"]["resource"]
                        );
                    }
                    assert_eq!(entries.last().unwrap()["outcome"], "pending");
                    if name.starts_with("replacement-") {
                        // The standalone root has only the create slot. The actual
                        // replacement retains its delete result under the same key.
                        let standalone = request("read-replacement", Some(&grant));
                        denied(server.serve(&standalone), "not_reachable");
                        let both = change(standalone, 18109, |b| {
                            b["root"] = header["journal_root"].clone()
                        });
                        assert_eq!(
                            server.serve(&both),
                            Response::json(
                                200,
                                &self::case("read-replacement")["expect"]["ok"]["body"]
                            )
                        );
                    }
                }
                "record-replacement-create" | "record-delete-first" => {
                    let id = if case == "record-delete-first" { 18104 } else { 18107 };
                    let start = start_copy(case, &grant, id);
                    if name.ends_with("before-call") || name == "replacement-before-create" {
                        let installed = server.serve(&start);
                        assert_eq!(installed.status, 200);
                        assert_eq!(
                            serde_json::from_slice::<Json>(&installed.body).unwrap(),
                            self::case(case)["expect"]["ok"]["body"]
                        );
                    }
                    check(&server, case, Some(&grant));
                    denied(server.serve(&start), "stale_journal");
                }
                "replacement-release" => {
                    let receipt = check(&server, "replacement-resume", Some(&grant));
                    assert_eq!(check(&server, "replacement-resume", Some(&grant)), receipt);
                    grant = active(&grant);
                    assert_eq!(
                        grant,
                        scenario("participants", "replacement-promote")["expect"]["ok"]
                    );
                    check(&server, "replacement-completed", Some(&grant));
                    check(&server, case, Some(&grant));
                }
                "replacement-result" => {
                    check(&server, case, None);
                }
                _ => {
                    check(&server, case, Some(&grant));
                }
            }
        }
        published_copy(&server, &trace["expect"]["ok"]);
    }
}

#[test]
fn create_first_replacement_keeps_the_prior_until_a_separate_cleanup() {
    let (server, grant) = reserved_copy("create-first-replacement", "create-first");
    let trace = scenario("scenarios", "create-first-replacement");
    let mut marked = false;
    let mut delayed = None;
    for item in trace["input"]["steps"].as_array().unwrap() {
        let Some(case) = item["run"].as_str().and_then(|s| s.strip_prefix("wire/")) else {
            continue;
        };
        if case == "create-first-mark" {
            marked = true;
            continue;
        }
        if !marked {
            continue;
        }
        if case == "follow-freeze" {
            check(&server, case, Some(&grant));
            let admit = change(request("admit-plan", Some(&grant)), 18109, |b| {
                let follow = &self::case("follow-freeze")["input"]["request"]["body"];
                for k in ["capacity", "operation", "plan_root"] {
                    b[k] = follow[k].clone();
                }
            });
            let admitted = server.serve(&admit);
            assert_eq!(admitted.status, 200);
            assert_eq!(
                serde_json::from_slice::<Json>(&admitted.body).unwrap(),
                scenario("participants", "bounds-follow-confirm")["expect"]["ok"]
            );
            continue;
        }
        if let Some(prefix) = case.strip_suffix("-release") {
            let receipt = &scenario("participants", &format!("{prefix}-terminal"))["expect"]["ok"];
            let resume = change(
                request("first-resume", Some(&grant)),
                if prefix == "follow" { 18106 } else { 18105 },
                |b| {
                    b["operation"] = receipt["operation"].clone();
                    b["manifest"] = receipt["manifest"].clone();
                },
            );
            if prefix == "create-first" {
                let mut batch = server.begin(&resume);
                for _ in 0..5 {
                    batch = server.step(&batch);
                }
                assert_eq!(server.step(&batch).status, 202);
                delayed = Some(batch);
            }
            assert_eq!(server.serve(&resume), Response::json(200, receipt));
        }
        if let Some(prefix) = case.strip_suffix("-result") {
            check(&server, case, None);
            let expected = if prefix == "follow" { "after-cleanup" } else { "both-live" };
            published_copy(&server, &scenario("steps", expected)["expect"]["ok"]);
            let held:bool=server.index.0.query_row("SELECT EXISTS(SELECT 1 FROM v2_copy_claims WHERE instance='zyxwvutsrqponmlk' AND status='outstanding')",[],|r|r.get(0)).unwrap();
            assert_eq!(held, prefix != "follow");
        } else {
            check(&server, case, Some(&grant));
        }
    }
    denied(server.step(&delayed.unwrap()), "superseded_operation");
}

#[test]
fn deletion_cleanup_and_retention_publish_only_the_approved_disposition() {
    for (prefix, name) in
        [("delete", "delete-last"), ("cleanup", "ordinary-cleanup"), ("retain", "retained-copy")]
    {
        let trace = scenario("scenarios", name);
        let initial = &trace["input"]["initial"];
        let expected = &trace["expect"]["ok"];
        let (server, grant) = prior_stage(initial, &initial["owner"]);
        local_plan(&server, &grant, prefix);
        let apply = |case: &str| check(&server, case, Some(&grant));
        let mut started = false;
        for item in trace["input"]["steps"].as_array().unwrap() {
            let Some(case) = item["run"].as_str().and_then(|s| s.strip_prefix("wire/")) else {
                continue;
            };
            if case.ends_with("-mark") {
                started = true;
            }
            if !started {
                continue;
            }
            if case.ends_with("-release") {
                let resume = format!("{prefix}-resume");
                let mut step = server.begin(&request(&resume, Some(&grant)));
                while step.status == 202 {
                    step = server.step(&step);
                    let published:bool=server.stage.0.query_row("SELECT json_extract(CAST(header AS TEXT),'$.phase')='published' FROM v2_operations",[],|r|r.get(0)).unwrap();
                    if published {
                        let closed: bool = server
                            .index
                            .0
                            .query_row("SELECT closed_by IS NOT NULL FROM v2_gates", [], |r| {
                                r.get(0)
                            })
                            .unwrap();
                        assert!(closed);
                        let status: String = server
                            .index
                            .0
                            .query_row("SELECT status FROM v2_claims", [], |r| r.get(0))
                            .unwrap();
                        assert_eq!(status, "installed");
                        break;
                    }
                }
                assert_eq!(step.status, 202);
                // Lose the stage release acknowledgment; resume must not apply
                // the disposition twice or issue another provider call.
                apply(&resume);
            }
            if case.ends_with("-result") {
                check(&server, case, None);
            } else {
                apply(case);
            }
        }
        let head: String = server
            .stage
            .0
            .query_row(
                "SELECT head FROM v2_writer_work WHERE reservations=0 AND pending IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(expected["head"], head);
        let deletes:i64=server.stage.0.query_row("SELECT count(*) FROM v2_journal WHERE json_extract(CAST(entry AS TEXT),'$.outcome')='deleted'",[],|r|r.get(0)).unwrap();
        assert_eq!(expected["deletes"], deletes);
        let claim: Vec<u8> = server
            .index
            .0
            .query_row(
                "SELECT claim FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(expected["owner"], serde_json::from_slice::<Json>(&claim).unwrap());
        if prefix == "delete" {
            for (db, query) in [
                (
                    &server.stage.0,
                    "SELECT resource FROM v2_retired WHERE NOT EXISTS(SELECT 1 FROM v2_declarations)",
                ),
                (&server.index.0, "SELECT resource FROM v2_claims WHERE status='retired'"),
            ] {
                let retired: String = db.query_row(query, [], |r| r.get(0)).unwrap();
                assert_eq!(expected["retired"], json!([retired]));
            }
        } else {
            let delta:Vec<u8>=server.stage.0.query_row("SELECT delta FROM v2_declarations JOIN v2_published_members USING(operation,resource) WHERE status='published'",[],|r|r.get(0)).unwrap();
            let published: Json = serde_json::from_slice(&delta).unwrap();
            assert_eq!(published.get("after"), expected.get("owner"));
        }
        if prefix == "retain" {
            use gesta_state::v2::objects::Objects;
            let db = &server.stage.0;
            let (id, version, length, disposition): (String, String, i64, Vec<u8>) = db
                .query_row(
                    "SELECT evidence,version,length,disposition FROM v2_disposition_pins",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .unwrap();
            assert_eq!(
                expected["dispositions"],
                json!([serde_json::from_slice::<Json>(&disposition).unwrap()])
            );
            let gc = scenario("steps", "retention-gc");
            assert_eq!(
                gc["expect"]["ok"]["retained"],
                json!({id:{"version":version,"length":length}})
            );
            db.execute_batch("DELETE FROM v2_checkpoints; DELETE FROM v2_uploads;").unwrap();
            db.execute("DELETE FROM v2_object_chunks WHERE id=?1", [&version]).unwrap();
            db.execute("DELETE FROM v2_objects WHERE id=?1", [&version]).unwrap();
            let objects =
                Objects::open(&server.stage, initial["active"]["stage"].as_str().unwrap()).unwrap();
            assert_eq!(objects.get("evidence", &version).unwrap().len() as i64, length);
        }
    }
}

#[test]
fn retention_cannot_publish_a_deletion_for_the_same_candidate_head() {
    let initial = &scenario("scenarios", "retained-copy")["input"]["initial"];
    let (server, grant) = prior_stage(initial, &initial["owner"]);
    local_plan(&server, &grant, "retain");
    for name in [
        "retain-mark",
        "put-first-deploy-race-resource",
        "put-first-deploy-race-resources",
        "put-pinned-reader-owner-delta",
        "put-ordinary-cleanup-inventory",
        "put-first-deploy-race-evidence",
        "put-delete-first-crash-evidence-index-2",
        "put-retained-copy-head",
        "put-delete-first-crash-evidence",
        "put-delete-first-crash-evidence-index",
        "put-first-deploy-race-affected",
        "retain-checkpoint",
    ] {
        check(&server, name, Some(&grant));
    }
    let deleted = &case("cleanup-prepare")["input"]["request"]["body"]["manifest"];
    let prepare = change(request("retain-prepare", Some(&grant)), 17211, |b| {
        for k in ["inventory", "delta_root"] {
            b["manifest"][k] = deleted[k].clone();
        }
    });
    let response = server.serve(&prepare);
    assert_eq!(response.status, 200);
    let state: Json = serde_json::from_slice(&response.body).unwrap();
    let verify = change(request("retain-verify-0", Some(&grant)), 17212, |b| {
        b["manifest"] = state.get("manifest").unwrap().clone();
    });
    denied(server.serve(&verify), "stale_owner");
    let head: String =
        server.stage.0.query_row("SELECT head FROM v2_writer_work", [], |r| r.get(0)).unwrap();
    assert_eq!(initial["head"], head);
}

#[test]
fn cleanup_rejects_a_changed_predecessor_or_the_wrong_copy_before_dispatch() {
    let protected = &scenario("scenarios", "protected-cleanup")["input"]["initial"];
    let (server, grant) = prior_stage(protected, &protected["owner"]);
    denied(server.serve(&request("cleanup-open", Some(&grant))), "stale_plan");
    denied(server.serve(&request("record-cleanup", Some(&grant))), "wrong_operation");
    let initial = &scenario("scenarios", "ordinary-cleanup")["input"]["initial"];
    let mut other = initial["owner"].clone();
    other["instances"][1]["id"] = json!("xxxxxxxxxxxxxxxx");
    let (server, grant) = prior_stage(initial, &other);
    local_plan(&server, &grant, "cleanup");
    denied(server.serve(&request("cleanup-mark", Some(&grant))), "stale_owner");
    assert_eq!(read_recovery(&server, &grant, "header", json!({}))["dirty"], initial["dirty"]);
}

#[test]
fn update_rejects_another_predecessor_and_substituted_owner_at_the_same_generation() {
    let initial = &scenario("scenarios", "ordinary-update")["input"]["initial"];
    let mut other = initial["owner"].clone();
    other["instances"][0]["evidence"] = json!(format!("{:032x}", 44));
    let (server, grant) = prior_stage(initial, &other);
    denied(server.serve(&request("local-open", Some(&grant))), "stale_plan");
    local_plan(&server, &grant, "update");
    denied(server.serve(&request("update-mark", Some(&grant))), "stale_owner");
    let header = read_recovery(&server, &grant, "header", json!({}));
    assert_eq!(header["dirty"], initial["dirty"]);
    assert_eq!(header["phase"], "reserved");
}

#[test]
fn ordinary_update_and_no_op_swap_only_the_stage_and_replay_the_terminal_answer() {
    for (name, prefix) in [("ordinary-update", "update"), ("local-only", "local")] {
        let trace = scenario("scenarios", name);
        let initial = &trace["input"]["initial"];
        let (server, grant) = prior_stage(initial, &initial["owner"]);
        local_plan(&server, &grant, prefix);
        let apply = |name: &str| check(&server, name, Some(&grant));
        apply(&format!("{prefix}-mark"));
        if prefix == "update" {
            let stale = change(request("record-update", Some(&grant)), 12101, |body| {
                body["dirty_generation"] = json!(0)
            });
            denied(server.serve(&stale), "stale_dirty");
            let receipt = apply("record-update");
            let dispatch = &scenario("steps", "dispatch-update")["input"];
            let header = read_recovery(&server, &grant, "header", json!({}));
            assert_eq!(header["dirty"]["generation"], dispatch["dirty_generation"]);
            let pending = read_recovery(
                &server,
                &grant,
                "journal",
                json!({"root":header["journal_root"],"resource":initial["owner"]["resource"],"dispatch":dispatch["dispatch"]}),
            );
            assert_eq!(pending["entry"]["operation"], dispatch["operation"]);
            assert_eq!(pending["entry"]["version"], dispatch["version"]);
            assert_eq!(pending["entry"]["outcome"], "pending");
            assert_eq!(receipt["version"], dispatch["version"]);
            let intent = read_recovery(
                &server,
                &grant,
                "intent",
                json!({"root":header["plan_root"],"dispatch":dispatch["dispatch"]}),
            );
            assert_eq!(intent["entry"]["value"]["instance"], initial["instances"][0]);
            apply("record-update-done");
            apply("put-ordinary-update-resource");
            apply("put-ordinary-update-resources");
        }
        apply(&format!("put-{name}-inventory"));
        apply(&format!("put-{name}-head"));
        for kind in ["evidence", "evidence-index", "affected"] {
            apply(&format!("put-first-deploy-race-{kind}"));
        }
        let replaced =
            change(request(&format!("{prefix}-checkpoint"), Some(&grant)), 12102, |body| {
                body["checkpoint"]["evidence_root"] = Json::Null
            });
        denied(server.serve(&replaced), "missing_evidence");
        apply(&format!("{prefix}-checkpoint"));
        apply(&format!("{prefix}-prepare"));
        apply(&format!("{prefix}-verify-0"));
        let wrong_authority = change(request("first-decide", Some(&grant)), 12103, |body| {
            body["manifest"] =
                case(&format!("{prefix}-swap"))["input"]["request"]["body"]["manifest"].clone();
        });
        denied(server.serve(&wrong_authority), "wrong_authority");
        let swapped = apply(&format!("{prefix}-swap"));
        if prefix == "local" {
            apply("local-abort");
        }
        assert_eq!(apply(&format!("{prefix}-repeat-swap")), swapped);
        apply(&format!("{prefix}-release"));
        assert_eq!(check(&server, &format!("{prefix}-result"), None)["receipt"], swapped);
        let expected = &trace["expect"]["ok"];
        let index = &server.index.0;
        let owner: Vec<u8> = index
            .query_row(
                "SELECT claim FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(serde_json::from_slice::<Json>(&owner).unwrap(), expected["owner"]);
        let sequence: i64 = index
            .query_row("SELECT sequence FROM v2_gates WHERE closed_by IS NULL", [], |r| r.get(0))
            .unwrap();
        assert_eq!(initial["gate_sequence"], sequence);
        let decisions: i64 =
            index.query_row("SELECT count(*) FROM v2_decisions", [], |r| r.get(0)).unwrap();
        assert_eq!(expected["registry_publications"], decisions);
        let (head, generation): (String, i64) = server
            .stage
            .0
            .query_row(
                "SELECT head,generation FROM v2_writer_work JOIN v2_dirty USING(stage)
             WHERE root IS NULL AND ownership_epoch=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(expected["head"], head);
        assert_eq!(generation, if prefix == "update" { 2 } else { 1 });
        for db in [&server.stage.0, index] {
            let used:i64=db.query_row(
                "SELECT used FROM v2_capacity_pool,v2_writer_work WHERE pending IS NULL AND reservations=0",
                [],|r|r.get(0)).unwrap();
            assert_eq!(used, 0);
        }
    }
}

fn abortable() -> (SqlStore, Json) {
    let trace = scenario("scenarios", "clean-abort");
    let (server, grant) = leased(&trace["input"]["initial"]);
    for name in [
        "first-open",
        "reserve-capacity",
        "put-first-deploy-race-approved-intent",
        "put-first-deploy-race-plan",
        "first-freeze",
        "admit-plan",
        "reserve-owner",
    ] {
        check(&server, name, Some(&grant));
    }
    (server, grant)
}

fn aborted(server: &SqlStore, grant: &Json, name: &str) {
    let trace = scenario("scenarios", name);
    let expected = &trace["expect"]["ok"];
    let receipt = check(server, "abort-receipt", None);
    assert_eq!(receipt, expected["receipt"]);
    for db in [&server.index.0, &server.stage.0] {
        let (head,used,claims):(String,i64,i64)=db.query_row(
            "SELECT head,used,reservations FROM v2_writer_work,v2_capacity_pool WHERE pending IS NULL AND decision_head IS NULL",
            [],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(expected["head"], head);
        assert_eq!(used, 0);
        assert_eq!(expected["reservations"], claims);
    }
    let retired: String = server
        .stage
        .0
        .query_row(
            "SELECT resource FROM v2_retired WHERE NOT EXISTS(SELECT 1 FROM v2_declarations)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(expected["retired"], json!([retired]));
    let retired_registry: String = server
        .index
        .0
        .query_row(
            "SELECT resource FROM v2_unused_claims WHERE NOT EXISTS(SELECT 1 FROM v2_claims)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(retired, retired_registry);
    let generation: i64 = server
        .stage
        .0
        .query_row("SELECT generation FROM v2_dirty WHERE root IS NULL", [], |r| r.get(0))
        .unwrap();
    assert_eq!(generation, if name == "abort-definitive-refusal" { 2 } else { 0 });
    let stale = request("read-create", Some(grant));
    denied(server.serve(&stale), "wrong_operation");
}

#[test]
fn clean_abort_and_definitive_refusal_retire_only_the_old_claim() {
    for name in ["clean-abort", "abort-definitive-refusal"] {
        let (server, grant) = abortable();
        let apply = |case: &str| check(&server, case, Some(&grant));
        let abort = if name == "clean-abort" {
            "abort-unused"
        } else {
            apply("first-mark");
            apply("record-create");
            apply("abort-unknown");
            apply("record-refused");
            "abort-refused"
        };
        let arbitration = server.step(&server.begin(&request(abort, Some(&grant))));
        let chosen = server.step(&arbitration);
        denied(server.serve(&request("abort-release", Some(&grant))), "incomplete");
        let retired = server.step(&chosen);
        let delayed = server.step(&retired);
        denied(server.serve(&request("abort-release", Some(&grant))), "incomplete");
        apply(abort);
        denied(server.serve(&request("abort-finish", Some(&grant))), "incomplete");
        let release = request("abort-release", Some(&grant));
        let index = server.step(&server.begin(&release));
        let credit = server.step(&index);
        assert_eq!(credit.status, 202);
        apply("abort-release");
        assert_eq!(server.step(&credit), server.serve(&release));
        assert_eq!(apply("abort-finish"), apply("abort-repeat"));
        aborted(&server, &grant, name);
        if name == "clean-abort" {
            for step in [
                "fresh-open",
                "fresh-capacity",
                "put-redeploy-after-abort-approved-intent",
                "put-redeploy-after-abort-plan",
                "fresh-freeze",
            ] {
                apply(step);
            }
            let admission = change(request("admit-plan", Some(&grant)), 14200, |b| {
                let frozen = &case("fresh-freeze")["input"]["request"]["body"];
                for k in ["operation", "capacity", "plan_root"] {
                    b[k] = frozen[k].clone();
                }
            });
            assert_eq!(server.serve(&admission).status, 200);
            apply("recycle-aborted");
            apply("fresh-reserve");
            denied(server.step(&delayed), "wrong_operation");
            apply("redeploy-mark");
        }
    }
}

#[test]
fn abort_replays_lost_retirement_and_promotes_only_after_both_refunds() {
    for stop in 1..=4 {
        let (mut server, grant) = abortable();
        let arbitration = server.step(&server.begin(&request("abort-unused", Some(&grant))));
        let chosen = server.step(&arbitration);
        let release = server.step(&chosen);
        let lost = server.step(&release);
        server.now = 61000;
        let next = check(&server, "takeover", None)["grant"].take();
        denied(server.step(&lost), "stale_writer");
        let header = read_recovery(&server, &next, "header", json!({}));
        assert_eq!(header["phase"], "aborting");
        let current = active(&next);
        let fresh = request("fresh-open", Some(&current));
        denied(server.serve(&fresh), "grant_mismatch");
        let retry = change(request("abort-unused", Some(&next)), 14201, |_| {});
        assert_eq!(
            server.serve(&retry),
            Response::json(200, &case("abort-unused")["expect"]["ok"]["body"])
        );
        check(&server, "abort-release", Some(&next));
        denied(server.serve(&fresh), "grant_mismatch");
        let finish = request("abort-finish", Some(&next));
        let mut result = server.begin(&finish);
        for _ in 0..stop {
            result = server.step(&result);
        }
        check(&server, "abort-receipt", None);
        if stop < 4 {
            assert_ne!(server.serve(&fresh).status, 200);
        }
        check(&server, "abort-finish", Some(&next));
        aborted(&server, &current, "aborted-claim");
        check(&server, "fresh-open", Some(&current));
        check(&server, "abort-repeat", Some(&next));
    }
}

#[test]
fn uncharged_abort_and_late_index_charge_cannot_reopen_a_slot() {
    for charged in [false, true] {
        let (server, grant) = authorities();
        check(&server, "first-open", Some(&grant));
        let abort = request("abort-unused", Some(&grant));
        if charged {
            let delayed = server.step(&server.begin(&request("reserve-capacity", Some(&grant))));
            check(&server, "abort-unused", Some(&grant));
            check(&server, "abort-release", Some(&grant));
            denied(server.step(&delayed), "released");
            check(&server, "abort-finish", Some(&grant));
        } else {
            let receipt = server.serve(&abort);
            assert_eq!(receipt.status, 200);
            assert_eq!(
                serde_json::from_slice::<Json>(&receipt.body).unwrap(),
                case("abort-finish")["expect"]["ok"]["body"]
            );
        }
        check(&server, "abort-repeat", Some(&grant));
        denied(server.serve(&request("first-open", Some(&grant))), "id_collision");
    }
}

#[test]
fn abort_refuses_pending_unknown_applied_and_decided_without_discarding_work() {
    let (server, grant) = dirty();
    check(&server, "record-create", Some(&grant));
    check(&server, "abort-unknown", Some(&grant));
    check(&server, "record-create-unknown", Some(&grant));
    check(&server, "abort-unknown", Some(&grant));
    let (server, grant) = prepared();
    check(&server, "first-verify-0", Some(&grant));
    check(&server, "first-verify-1", Some(&grant));
    check(&server, "abort-applied", Some(&grant));
    check(&server, "first-decide", Some(&grant));
    check(&server, "first-abort", Some(&grant));
    check(&server, "first-resume", Some(&grant));
    check(&server, "first-release", Some(&grant));
    check(&server, "first-result", None);
}

#[test]
fn abort_and_decision_arbitrate_once_even_when_the_winner_loses_the_reply() {
    for name in ["abort-wins", "decision-wins"] {
        let trace = scenario("scenarios", name);
        let initial = &trace["input"]["initial"];
        let (server, grant) = prior_stage(initial, &initial["owner"]);
        local_plan(&server, &grant, "retain");
        let apply = |case: &str| check(&server, case, Some(&grant));
        for case in [
            "retain-mark",
            "put-first-deploy-race-resource",
            "put-first-deploy-race-resources",
            "put-retained-copy-owner-delta",
            "put-retained-copy-inventory",
            "put-first-deploy-race-evidence",
            "put-delete-first-crash-evidence-index-2",
            "put-retained-copy-head",
            "put-delete-first-crash-evidence",
            "put-delete-first-crash-evidence-index",
            "put-first-deploy-race-affected",
            "retain-checkpoint",
            "retain-prepare",
            "retain-verify-0",
        ] {
            apply(case);
        }
        let freeze = |case: &str| server.step(&server.begin(&request(case, Some(&grant))));
        let decide = freeze("retain-decide");
        let abort = freeze("retain-abort");
        if name == "abort-wins" {
            let lost = server.step(&abort);
            assert_eq!(lost.status, 202);
            denied(server.step(&decide), "aborting");
            apply("retain-abort");
            apply("abort-release");
            let terminal = apply("retain-finish");
            assert_eq!(trace["expect"]["ok"]["receipt"], terminal);
        } else {
            let lost = server.step(&decide);
            assert_eq!(lost.status, 200);
            denied(server.step(&abort), "decided");
            apply("retain-decide");
            apply("retain-resume");
            apply("retain-release");
            check(&server, "retain-result", None);
        }
        let head: String = server
            .stage
            .0
            .query_row(
                "SELECT head FROM v2_writer_work WHERE pending IS NULL AND reservations=0",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(trace["expect"]["ok"]["head"], head);
        let claim: Vec<u8> = server
            .index
            .0
            .query_row(
                "SELECT claim FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(trace["expect"]["ok"]["owner"], serde_json::from_slice::<Json>(&claim).unwrap());
        let disposition:Vec<u8>=server.index.0.query_row(
            "SELECT disposition FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)",
            [],|r|r.get(0)).unwrap();
        let actual: Option<Json> = serde_json::from_slice(&disposition).unwrap();
        assert_eq!(
            trace["expect"]["ok"]["dispositions"],
            json!(actual.into_iter().collect::<Vec<_>>())
        );
        let gate: i64 = server
            .index
            .0
            .query_row(
                "SELECT sequence FROM v2_gates JOIN v2_writer_work USING(stage)
            WHERE closed_by IS NULL AND ownership_epoch=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(gate, if name == "abort-wins" { 14 } else { 16 });
    }
}

fn partial(chain: bool) -> (SqlStore, Json) {
    let (mut server, grant) = authorities();
    for name in [
        "partial-open",
        "reserve-capacity",
        "put-partial-deployment-approved-intent",
        "put-partial-deployment-approved-intent-2",
        "put-partial-deployment-approved-intent-3",
        "put-partial-deployment-approved-intent-4",
    ] {
        check(&server, name, Some(&grant));
    }
    let plan = request("put-partial-deployment-plan", Some(&grant));
    let mut body: Json = serde_json::from_slice(&plan.body).unwrap();
    if chain {
        body["object"]["entries"][0]["value"]["requires"] =
            body["object"]["entries"][3]["key"].clone();
        body["id"] =
            json!(gesta_state::v2::objects::digest(&serde_json::to_vec(&body["object"]).unwrap()));
    }
    assert_eq!(server.serve(&plan.json(&body)).status, 200);
    for (id, name) in [(10000, "partial-freeze"), (10001, "admit-plan")] {
        let req = change(request(name, Some(&grant)), id, |b| b["plan_root"] = body["id"].clone());
        assert_eq!(server.serve(&req).status, 200, "{name}");
    }
    for index in 0..3 {
        let step = scenario("steps", &format!("reserve-{index}"));
        let reserve = change(request("reserve-owner", Some(&grant)), 10002 + index, |b| {
            *b = step["input"].clone();
            b["grant"] = grant.clone();
        });
        let reply = server.serve(&reserve);
        assert_eq!(reply.status, 200);
        let actual: Json = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(actual["declaration"], step["expect"]["ok"]["declaration"]);
    }
    check(&server, "partial-mark", Some(&grant));
    for step in ["start", "end"] {
        for i in usize::from(chain)..3 {
            check(&server, &format!("record-multi-{step}-{i}"), Some(&grant));
        }
    }
    server.now = 61000;
    let mut takeover: Json =
        serde_json::from_slice(&server.serve(&request("takeover", None)).body).unwrap();
    assert_eq!(takeover["grant"]["mode"], "recovery_only");
    (server, takeover["grant"].take())
}

#[test]
fn partial_obligations_follow_the_live_journal_through_publication_and_release() {
    let (server, grant) = partial(false);
    let before = check(&server, "recover-pre-obligations", Some(&grant));
    let proposal = request("recovery-obligations", Some(&grant));
    for i in 0..3 {
        let omitted = change(proposal.clone(), 10010 + i, |b| {
            b["entries"].as_array_mut().unwrap().remove(i as usize);
        });
        denied(server.serve(&omitted), "incomplete");
    }
    let wrong = change(proposal.clone(), 10013, |b| {
        b["entries"][0]["value"]["dispatch"] = b["entries"][1]["value"]["dispatch"].clone()
    });
    denied(server.serve(&wrong), "incomplete");
    let invented = change(proposal, 10014, |b| {
        b["entries"][0]["value"] = json!({"dispatch":null,"reason":"blocked"})
    });
    denied(server.serve(&invented), "incomplete");
    assert_eq!(before, check(&server, "recover-pre-obligations", Some(&grant)));
    let root = check(&server, "recovery-obligations", Some(&grant));
    check(&server, "recovery-obligations", Some(&grant));
    let mut header = before;
    header["obligations_root"] = root["root"].clone();
    header["resolution_root"] =
        case("partial-checkpoint")["input"]["request"]["body"]["checkpoint"]["resolution_root"]
            .clone();
    assert_eq!(read_recovery(&server, &grant, "header", json!({})), header);
    for name in [
        "recover-obligations-0",
        "recover-obligations-1",
        "record-multi-resolved",
        "stale-expected_root",
        "stale-expected_journal",
        "stale-phase",
    ] {
        check(&server, name, Some(&grant));
    }
    let stale = change(request("partial-checkpoint", Some(&grant)), 10032, |b| {
        b["checkpoint"]["obligations_root"] = root["root"].clone();
    });
    denied(server.serve(&stale), "incomplete");
    let settle = request("settle-obligations", Some(&grant));
    let retire = server.step(&server.begin(&settle));
    let lost = server.step(&retire);
    assert_eq!(lost.status, 202);
    let step = scenario("steps", "close-failed");
    let resource = step["input"]["resource"].as_str().unwrap();
    let receipt: Vec<u8> = server
        .index
        .0
        .query_row("SELECT receipt FROM v2_unused_claims WHERE resource=?1", [resource], |r| {
            r.get(0)
        })
        .unwrap();
    let released: Json = serde_json::from_slice(&receipt).unwrap();
    for name in ["dispatch", "operation", "resource"] {
        assert_eq!(released[name], step["input"][name]);
    }
    let absent: bool = server
        .index
        .0
        .query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM v2_claims WHERE resource=?1)",
            [resource],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(json!({"released":absent}), step["expect"]["ok"]);
    // The registry committed, but the stage has not received its proof.
    denied(server.serve(&request("partial-checkpoint", Some(&grant))), "incomplete");
    let settled = check(&server, "settle-obligations", Some(&grant));
    assert_eq!(server.step(&lost), Response::json(200, &settled));
    let retired: bool = server
        .stage
        .0
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM v2_retired WHERE resource=?1) AND NOT EXISTS
         (SELECT 1 FROM v2_declarations WHERE resource=?1)",
            [resource],
            |r| r.get(0),
        )
        .unwrap();
    assert!(retired);
    denied(server.serve(&request("recover-obligations-0", Some(&grant))), "not_reachable");
    let expected = case("settle-obligations")["input"]["request"]["body"]["entries"].clone();
    let page = json!({"after":null,"limit":2,"root":settled["root"]});
    assert_eq!(
        read_recovery(&server, &grant, "obligations", page.clone()),
        json!({"entries":expected,"next":null})
    );
    for name in [
        "put-first-deploy-race-resource",
        "put-partial-deployment-resource",
        "put-partial-deployment-resources",
        "put-partial-deployment-ownership",
        "put-partial-deployment-availability",
        "put-first-deploy-race-owner-delta",
        "put-partial-deployment-owner-delta",
        "put-partial-deployment-owner-delta-2",
        "put-partial-deployment-inventory",
        "put-first-deploy-race-evidence",
        "put-partial-deployment-evidence",
        "put-partial-deployment-evidence-index",
        "put-partial-deployment-head",
        "put-partial-deployment-affected",
        "put-first-deploy-race-affected",
    ] {
        check(&server, name, Some(&grant));
    }
    let wrong = change(request("partial-checkpoint", Some(&grant)), 10033, |b| {
        b["checkpoint"]["affected"] =
            case("put-first-deploy-race-affected")["input"]["request"]["body"]["id"].clone();
    });
    denied(server.serve(&wrong), "incomplete");
    check(&server, "partial-checkpoint", Some(&grant));
    let omitted = change(request("partial-prepare", Some(&grant)), 10034, |b| {
        b["manifest"]["delta_root"] =
            case("put-first-deploy-race-owner-delta")["input"]["request"]["body"]["id"].clone();
    });
    denied(server.serve(&omitted), "incomplete");
    for name in [
        "partial-prepare",
        "partial-verify-0",
        "partial-verify-1",
        "partial-verify-2",
        "partial-decide",
        "partial-resume",
    ] {
        check(&server, name, Some(&grant));
    }
    let active = active(&grant);
    let closed = change(request("settle-obligations", Some(&active)), 10015, |b| {
        b["phase"] = json!("completed");
        b["expected_root"] = settled["root"].clone();
    });
    denied(server.serve(&closed), "invalid_phase");
    check(&server, "partial-release", Some(&active));
    check(&server, "partial-result", None);
    let expected_state = scenario("scenarios", "partial-deployment")["expect"]["ok"].take();
    let mut owners = Json::Object(Default::default());
    let mut stmt = server.index.0.prepare(
        "SELECT resource,claim FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)").unwrap();
    let rows =
        stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?))).unwrap();
    for row in rows {
        let (key, claim) = row.unwrap();
        owners[key] = serde_json::from_slice(&claim).unwrap();
    }
    assert_eq!(owners, expected_state["owners"]);
    for db in [&server.index, &server.stage] {
        let (head, reservations): (String, i64) =
            db.0.query_row("SELECT head,reservations FROM v2_writer_work", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(head, expected_state["head"]);
        assert_eq!(reservations, expected_state["reservations"]);
        assert_eq!(
            db.0.query_row("SELECT used FROM v2_capacity_pool", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
    let bytes: Vec<u8> = server
        .stage
        .0
        .query_row(
            "SELECT data FROM v2_object_chunks WHERE kind='head' AND id=?1",
            [expected_state["head"].as_str().unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    let head: Json = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(head["deployment"], expected_state["deployment"]);
    assert_eq!(head["revision"], 1);
    denied(server.serve(&request("recover-obligations-0", Some(&active))), "not_reachable");
    let bad_limit = change(request("recover-obligations-0", Some(&active)), 10016, |b| {
        b["root"] = settled["root"].clone();
        b["limit"] = json!(257);
    });
    assert_eq!(server.serve(&bad_limit), Response::json(400, &json!({"error":"invalid_limit"})));
    assert_eq!(
        read_recovery(&server, &active, "obligations", page),
        json!({"entries":expected,"next":null})
    );
}

#[test]
fn obligations_include_every_transitively_blocked_dispatch_even_in_reverse_id_order() {
    let (mut server, grant) = partial(true);
    let header = read_recovery(&server, &grant, "header", json!({}));
    let short = change(request("recovery-obligations", Some(&grant)), 10020, |b| {
        b["expected_journal"] = header["journal_root"].clone()
    });
    denied(server.serve(&short), "incomplete");
    let complete = change(short, 10021, |b| {
        let key = case("record-multi-start-0")["input"]["request"]["body"]["resource"].clone();
        b["entries"]
            .as_array_mut()
            .unwrap()
            .insert(0, json!({"key":key,"value":{"dispatch":null,"reason":"blocked"}}));
    });
    let response = server.serve(&complete);
    assert_eq!(response.status, 200);
    let entries = serde_json::from_slice::<Json>(&complete.body).unwrap()["entries"].take();
    let root = gesta_state::v2::objects::digest(
        &serde_json::to_vec(&json!({"entries":entries,"kind":"leaf"})).unwrap(),
    );
    assert_eq!(response, Response::json(200, &json!({"root":root})));

    check(&server, "record-multi-resolved", Some(&grant));
    let header = read_recovery(&server, &grant, "header", json!({}));
    let settle = change(complete, 10022, |b| {
        b["expected_root"] = json!(root);
        b["expected_journal"] = header["journal_root"].clone();
        b["entries"].as_array_mut().unwrap().remove(1);
    });
    // Lose the registry's acknowledgement for the reserved but unstarted
    // dispatch. The successor must finish both retirements, not re-reserve.
    let held = server.step(&server.step(&server.begin(&settle)));
    assert_eq!(held.status, 202);
    server.now = 121000;
    let takeover: Json =
        serde_json::from_slice(&server.serve(&request("second-takeover", None)).body).unwrap();
    let next = &takeover["grant"];
    denied(server.step(&held), "stale_writer");
    let header = read_recovery(&server, next, "header", json!({}));
    let resume = change(request("settle-obligations", Some(next)), 10023, |b| {
        let pending: Json = serde_json::from_slice(&settle.body).unwrap();
        b["entries"] = pending["entries"].clone();
        b["expected_root"] = header["obligations_root"].clone();
        b["expected_journal"] = header["journal_root"].clone();
    });
    assert_eq!(
        server.serve(&resume),
        Response::json(200, &json!({"root":header["obligations_root"]}))
    );
    let peer = entries[1]["key"].as_str().unwrap();
    for (db, query) in [
        (&server.index, "SELECT resource FROM v2_claims"),
        (&server.stage, "SELECT resource FROM v2_declarations"),
    ] {
        let mut stmt = db.0.prepare(query).unwrap();
        let rows: Vec<String> =
            stmt.query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
        assert_eq!(rows, [peer]);
    }
}

#[test]
fn recovery_cannot_abort_a_committed_retention_decision() {
    let trace = scenario("scenarios", "decision-wins");
    let initial = &trace["input"]["initial"];
    let (mut server, grant) = prior_stage(initial, &initial["owner"]);
    local_plan(&server, &grant, "retain");
    let commands = trace["input"]["steps"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|step| step["run"].as_str()?.strip_prefix("wire/"))
        .skip_while(|name| *name != "retain-mark");
    for name in commands {
        check(&server, name, Some(&grant));
        if name == "retain-verify-0" {
            break;
        }
    }
    check(&server, "retain-decide", Some(&grant));
    server.now = grant["expires_ms"].as_u64().unwrap();
    let next = &check(&server, "takeover", None)["grant"];
    denied(server.serve(&request("retain-abort", Some(next))), "decided");
    check(&server, "retain-resume", Some(next));
}

#[test]
fn pins_on_the_same_head_keep_their_own_dirty_generation() {
    let (server, grant) = frozen();
    check(&server, "admit-plan", Some(&grant));
    check(&server, "reserve-owner", Some(&grant));
    let before = ok(&server, &reader(1, 0));
    let mark = check(&server, "first-mark", Some(&grant));
    let after = ok(&server, &reader(2, 0));
    assert_eq!(before["head"], after["head"]);
    for (pin, dirty) in [(&before, json!({"generation":0,"root":null})), (&after, mark)] {
        assert_eq!(pin["dirty"], dirty);
        assert_eq!(ok(&server, &pinned(pin, "pages", &pin["head"]))["dirty"], dirty);
    }
}

#[test]
fn recovery_cannot_checkpoint_a_pending_dispatch() {
    let (server, grant) = dirty();
    check(&server, "record-create", Some(&grant));
    for kind in ["evidence", "evidence-index", "affected"] {
        check(&server, &format!("put-first-deploy-race-{kind}"), Some(&grant));
    }
    server.set_now(61000);
    let next = &ok(&server, &request("takeover", None))["grant"];
    let header = read_recovery(&server, next, "header", json!({}));
    let early = change(request("first-checkpoint", Some(next)), 19201, |body| {
        body["expected_journal"] = header["journal_root"].clone();
        for key in ["journal_root", "resolution_root"] {
            body["checkpoint"][key] = header[key].clone();
        }
    });
    denied(server.serve(&early), "incomplete");
}

#[test]
fn deleting_the_prior_does_not_authorize_an_unjournaled_creation() {
    let (server, grant) = reserved_copy("delete-first-crash", "replacement");
    check(&server, "record-delete-first", Some(&grant));
    let deleted = check(&server, "record-delete-first-gap", Some(&grant));
    let forged = change(request("record-replacement-observed", Some(&grant)), 19202, |body| {
        body["expected"] = deleted["version"].clone();
    });
    denied(server.serve(&forged), "stale_journal");
    check(&server, "record-replacement-create", Some(&grant));
    check(&server, "record-replacement-observed", Some(&grant));
}

#[test]
fn a_delayed_local_swap_cannot_publish_after_takeover() {
    let initial = &scenario("scenarios", "local-only")["input"]["initial"];
    let (mut server, grant) = prior_stage(initial, &initial["owner"]);
    local_plan(&server, &grant, "local");
    for name in [
        "local-mark",
        "put-local-only-inventory",
        "put-local-only-head",
        "put-first-deploy-race-evidence",
        "put-first-deploy-race-evidence-index",
        "put-first-deploy-race-affected",
        "local-checkpoint",
        "local-prepare",
        "local-verify-0",
    ] {
        check(&server, name, Some(&grant));
    }
    let mut substituted = case("local-prepare")["input"]["request"]["body"]["manifest"].take();
    substituted["candidate_head"] = initial["head"].clone();
    let forged = change(request("local-swap", Some(&grant)), 19203, |body| {
        body["manifest"] =
            json!(gesta_state::v2::objects::digest(&serde_json::to_vec(&substituted).unwrap()));
    });
    denied(server.serve(&forged), "manifest_mismatch");
    let delayed = server.begin(&request("local-swap", Some(&grant)));
    server.now = grant["expires_ms"].as_u64().unwrap();
    check(&server, "takeover", None);
    denied(server.step(&delayed), "stale_writer");
}

#[test]
fn a_delayed_stage_request_cannot_cross_a_takeover() {
    let (server, grant) = start();
    check(&server, "first-open", Some(&grant));
    let mut queue = server.queue().unwrap();
    assert!(queue.send(1, request("reserve-capacity", Some(&grant))));
    assert_eq!(queue.step(1), Some(Barrier::After));
    assert_eq!(queue.step(1), Some(Barrier::Before));
    server.set_now(61000);
    let response = server.serve(&request("takeover", None));
    assert_eq!(response.status, 200);
    let body: Json = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(body["grant"]["mode"], "recovery_only");
    assert_eq!(
        body["grant"]["operation"],
        case("first-open")["input"]["request"]["body"]["operation"]
    );
    assert_eq!(queue.step(1), Some(Barrier::After));
    assert_eq!(queue.step(1), Some(Barrier::Reply));
    denied(queue.receive(1).unwrap(), "stale_writer");
    denied(server.serve(&request("first-open", Some(&grant))), "stale_writer");
}
