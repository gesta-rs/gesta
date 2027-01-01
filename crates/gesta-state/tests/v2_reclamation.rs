#![cfg(feature = "rusqlite")]
//! Reuse the native stage authorities and the scenario predecessor loader.
//! The only simulated failure is loss of a reply after its SQLite commit.
#[path = "v2_scenarios/initial.rs"]
mod initial;
#[path = "v2_scenarios/store.rs"]
pub mod store;
mod support;
use gesta_state::{
    http::{LEASE_HEADER, Method, REQUEST_HEADER, Request, Response},
    v2::{
        objects::{Error, Objects, digest},
        writer::{Grant, reclaim::*},
    },
};
use serde_json::{Value as Json, json};
use std::{collections::BTreeMap, sync::LazyLock};
use store::{Store, scalar};
use support::Db;
const STAGE: &str = "00000000000000000000000000000005";
const FIXTURES: &str =
    concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/superpowers/fixtures/m32-1/v9");
fn case(path: &str) -> Json {
    static DATA: LazyLock<BTreeMap<&str, String>> = LazyLock::new(|| {
        ["scenarios", "steps", "wire", "participants", "publication"]
            .into_iter()
            .map(|name| {
                (name, std::fs::read_to_string(format!("{FIXTURES}/{name}.jsonl")).unwrap())
            })
            .collect()
    });
    let (file, id) = path.split_once('/').unwrap();
    let prefix = format!("{{\"case\":\"{id}\",");
    serde_json::from_str(
        DATA[file]
            .lines()
            .find(|line| line.starts_with(&prefix))
            .unwrap_or_else(|| panic!("missing {path}")),
    )
    .unwrap()
}
fn request(input: &Json) -> Request {
    let mut req = Request::from_target(
        Method::parse(input["method"].as_str().unwrap()),
        input["path"].as_str().unwrap(),
    )
    .header("authorization", "Bearer test");
    for (key, value) in input["headers"].as_object().unwrap() {
        req = req.header(key, value.as_str().unwrap());
    }
    if input["body"].is_null() { req } else { req.json(&input["body"]) }
}
fn body(reply: &Response) -> Json {
    serde_json::from_slice(&reply.body).unwrap()
}
fn check(reply: &Response, expected: &Json) -> Json {
    assert_eq!(reply.status, expected["status"], "{}", body(reply));
    let actual = body(reply);
    assert_eq!(actual, expected["body"]);
    actual
}
fn transaction<T>(db: &Db, f: impl FnOnce() -> T) -> T {
    let tx = db.0.unchecked_transaction().unwrap();
    let result = f();
    tx.commit().unwrap();
    result
}
fn drain(db: &Db, now: u64) {
    for _ in 0..64 {
        let n = transaction(db, || maintain(db, STAGE, now, 16).unwrap());
        assert!(n <= 16);
        if n == 0 {
            return;
        }
    }
    panic!("collector did not converge");
}
fn refs(db: &Db, kind: &str, id: &str) -> i64 {
    db.0.query_row(
        "SELECT refs FROM v2_incoming WHERE stage=?1 AND kind=?2 AND id=?3",
        [STAGE, kind, id],
        |r| r.get(0),
    )
    .unwrap()
}
fn pin_id(name: &str) -> String {
    case(&format!("wire/pin-{name}"))["input"]["request"]["body"]["id"].as_str().unwrap().into()
}
fn wire(store: &Store, name: &str, initial: &Json) -> Json {
    let mut v = case(name);
    let input = &mut v["input"]["request"];
    if input["body"].get("grant").is_some() {
        input["body"]["grant"] = initial["active"].clone();
        input["headers"][LEASE_HEADER] = json!(initial["active"]["token"].to_string());
    }
    let reply = store.serve(&request(input));
    if name.starts_with("wire/pin-") {
        v["expect"]["ok"]["body"]["gate_sequence"] = initial["gate_sequence"].clone();
    }
    check(&reply, &v["expect"]["ok"])
}

// Drive the actual public requests up to the GC barrier, letting the server
// carry all private admission and publication continuations. No fixture reply
// installs a head, reference, receipt or ticket.
fn publish(name: &str, history: bool, extra_leaf: bool) -> (Store, Json) {
    let fixture = case(&format!("scenarios/{name}"));
    let initial = &fixture["input"]["initial"];
    let store = Store::new(initial);
    let db = &store.stage;
    if history {
        let grant: Grant = serde_json::from_value(initial["active"].clone()).unwrap();
        let locator = initial["binding"]["locator"].as_str().unwrap();
        let head = initial["head"].as_str().unwrap();
        assert!(!retain_history(db, "another-stage", &grant, head, 90000, 1000).unwrap());
        assert!(retain_history(db, locator, &grant, head, 90000, 1000).unwrap());
        assert!(retain_history(db, locator, &grant, head, 80000, 1000).unwrap());
    }
    for step in fixture["input"]["steps"].as_array().unwrap() {
        let Some(path) = step["run"].as_str() else { continue };
        if path.starts_with("steps/gc-") || path == "steps/retention-gc" {
            break;
        }
        if !path.starts_with("wire/") {
            continue;
        }
        wire(&store, path, initial);
        if let Some(freeze) = path.strip_suffix("-freeze") {
            let mut req = case("wire/admit-plan")["input"]["request"].take();
            req["body"] = case(path)["input"]["request"]["body"].take();
            let prefix = freeze.strip_prefix("wire/").unwrap();
            let expected = case(&format!("participants/bounds-{prefix}-confirm"));
            check(
                &store.serve(&request(&req)),
                &json!({"status":200,"body":expected["expect"]["ok"]}),
            );
        }
        if extra_leaf && path == "wire/put-first-deploy-race-resources" {
            let graph = case("publication/shared-version");
            let id = graph["input"]["release"].as_str().unwrap();
            let mut req = case(path)["input"]["request"].take();
            let data: Json =
                serde_json::from_slice(&std::fs::read(format!("{FIXTURES}/objects.json")).unwrap())
                    .unwrap();
            req["body"]["object"] = data[id].clone();
            req["body"]["id"] = json!(id);
            for i in 1..=2 {
                req["headers"][REQUEST_HEADER] = json!(format!("bc{i:030x}"));
                assert_eq!(store.serve(&request(&req)).status, 200);
            }
            drain(db, 1000);
            let version = graph["input"]["version"].as_str().unwrap();
            let parents:i64=db.0.query_row("SELECT count(*) FROM v2_edges WHERE stage=?1 AND kind='resources' AND child=?2 AND queued=0",
                [STAGE,version],|r|r.get(0)).unwrap();
            assert_eq!(parents, graph["input"]["references"]);
            // The pending operation owns an independent upload reference.
            assert_eq!(refs(db, "resource", version), parents + 1);
        }
        if let Some(prefix) = path.strip_suffix("-decide") {
            drain(db, 1000);
            wire(&store, &format!("{prefix}-resume"), initial);
        }
    }
    (store, initial.clone())
}
fn unpin(store: &Store, initial: &Json) {
    wire(store, "wire/unpin-before", initial);
    assert!(begin_reclamation(&store.stage, STAGE, 1000).unwrap().is_none());
    wire(store, "wire/unpin-during", initial);
}

#[test]
fn cleanup_crash_replays_one_durable_decrement_and_keeps_the_shared_branch() {
    let (store, initial) = publish("cleanup-crash", false, false);
    let db = &store.stage;
    let resource = initial["owner"]["resource"].as_str().unwrap();
    assert!(!dirty_member(db, STAGE, &pin_id("before"), resource, 1000).unwrap());
    assert!(dirty_member(db, STAGE, &pin_id("during"), resource, 1000).unwrap());
    assert!(begin_reclamation(db, STAGE, 1000).unwrap().is_none());
    unpin(&store, &initial);
    let begin = || transaction(db, || begin_reclamation(db, STAGE, 1000).unwrap().unwrap());
    let ticket = begin();
    let example = case("steps/gc-begin");
    for key in ["stage", "parent", "edge"] {
        assert_eq!(json!(ticket)[key], example["expect"]["ok"][key]);
    }
    assert!(acknowledge_reclamation(db, &ticket).is_err());
    let mut wrong = ticket.clone();
    wrong.edge = ticket.parent.clone();
    assert!(release_edge(db, &wrong).is_err());
    let used = || scalar::<i64>(db, "SELECT used FROM v2_retained_usage");
    let before = used();
    let tx = db.0.unchecked_transaction().unwrap();
    release_edge(db, &ticket).unwrap();
    tx.rollback().unwrap();
    assert_eq!(used(), before);
    assert_eq!(refs(db, "resources", &ticket.edge), 1);
    let effect = transaction(db, || release_edge(db, &ticket).unwrap());
    let after = used();
    assert!(after < before);
    assert_eq!(json!(effect), case("steps/gc-edge")["expect"]["ok"]);
    let recovered = begin();
    assert_eq!(recovered, ticket);
    let replay = transaction(db, || release_edge(db, &recovered).unwrap());
    assert_eq!(json!(replay), case("steps/gc-replay")["expect"]["ok"]);
    assert_eq!(used(), after);
    transaction(db, || acknowledge_reclamation(db, &ticket).unwrap());
    drain(db, 1000);
    let gc = case("steps/gc-drain");
    let objects = Objects::open(db, STAGE).unwrap();
    for (role, id) in ["resources", "resources", "resource"]
        .into_iter()
        .zip(gc["expect"]["ok"]["retired"].as_array().unwrap())
    {
        assert_eq!(objects.get(role, id.as_str().unwrap()), Err(Error::Missing));
    }
    for (role, id) in ["resources", "resource", "ownership"]
        .into_iter()
        .zip(gc["expect"]["ok"]["preserved"].as_array().unwrap())
    {
        let id = id.as_str().unwrap();
        assert_eq!(digest(&objects.get(role, id).unwrap()), id);
        assert_eq!(refs(db, role, id), 1);
    }
    assert!(release_edge(db, &ticket).is_err());
    assert_eq!(scalar::<i64>(db, "SELECT count(*) FROM v2_dirty_members"), 0);
    wire(&store, "wire/shared-result", &initial);
}

#[test]
fn one_version_survives_a_retired_leaf_and_duplicate_uploads() {
    let (store, initial) = publish("cleanup-crash", false, true);
    let db = &store.stage;
    let graph = case("publication/shared-version");
    let version = graph["input"]["version"].as_str().unwrap();
    drain(db, 1000);
    let objects = Objects::open(db, STAGE).unwrap();
    assert_eq!(
        objects.get("resources", graph["input"]["release"].as_str().unwrap()),
        Err(Error::Missing)
    );
    assert_eq!(digest(&objects.get("resource", version).unwrap()), version);
    assert_eq!(refs(db, "resource", version), graph["expect"]["ok"]["references"]);
    assert!(
        dirty_member(
            db,
            STAGE,
            &pin_id("during"),
            initial["owner"]["resource"].as_str().unwrap(),
            1000
        )
        .unwrap()
    );
    wire(&store, "wire/read-before", &initial);
    wire(&store, "wire/read-during", &initial);
    drain(db, 61000);
    assert_eq!(objects.get("head", initial["head"].as_str().unwrap()), Err(Error::Missing));
    assert_eq!(scalar::<i64>(db, "SELECT count(*) FROM v2_dirty_members"), 0);
}

#[test]
fn pinned_history_blocks_a_new_debit_until_reclaimed_but_not_reads_or_retries() {
    let (store, initial) = publish("cleanup-crash", false, false);
    let db = &store.stage;
    drain(db, 1000);
    let operation = json!("a".repeat(32));
    let capacity = json!("b".repeat(32));
    let next = |name: &str, id: &str| {
        let mut req = case(name)["input"]["request"].take();
        req["headers"][REQUEST_HEADER] = json!(id.repeat(32));
        req["body"]["operation"] = operation.clone();
        req["body"]["grant"] = initial["active"].clone();
        req
    };
    let mut open = next("wire/shared-open", "c");
    open["body"]["predecessor"] = json!(scalar::<String>(db, "SELECT head FROM v2_writer_work"));
    open["body"]["requested_capacity"] = capacity.clone();
    let reply = store.serve(&request(&open));
    assert_eq!(reply.status, 200, "{}", body(&reply));

    let mut reserve = next("wire/reserve-capacity", "d");
    reserve["body"]["reservation"]["id"] = capacity;
    let quote = &reserve["body"]["reservation"];
    let room = 64 * 1024 * 1024 - quote["stage_bytes"].as_i64().unwrap();
    let used = || scalar::<i64>(db, "SELECT used FROM v2_retained_usage");
    let pool = |db: &Db| scalar::<i64>(db, "SELECT used FROM v2_capacity_pool");
    let before = (pool(db), pool(&store.index));

    // Seed the bulk of the prior usage instead of allocating 64 MiB. An
    // unreachable version costs its payload and framing, even with no root.
    db.0.execute("UPDATE v2_retained_usage SET used=?1", [room - 512]).unwrap();
    let objects = Objects::open(db, STAGE).unwrap();
    let put = |bytes: Vec<u8>| objects.put("resource", &digest(&bytes), bytes).unwrap();
    put(vec![1]);
    put(vec![1]);
    assert_eq!(used(), room + 1);
    let req = request(&reserve);
    check(&store.serve(&req), &json!({"status":507,"body":{"error":"capacity"}}));
    assert_eq!((pool(db), pool(&store.index)), before);
    wire(&store, "wire/read-before", &initial);

    let mut admit = next("wire/record-cleanup", "e");
    admit["path"] = json!(format!("/v2/stages/{STAGE}/journal/admit"));
    admit["body"] = case("steps/dispatch-cleanup")["input"].take();
    admit["body"]["operation"] = operation.clone();
    admit["body"]["grant"] = initial["active"].clone();
    admit["body"]["resource"] = initial["owner"]["resource"].clone();
    check(&store.serve(&request(&admit)), &json!({"status":409,"body":{"error":"bounds_pending"}}));
    assert_eq!(
        scalar::<i64>(
            db,
            "SELECT count(*) FROM v2_journal JOIN v2_operations USING(operation) WHERE started=1"
        ),
        0
    );

    unpin(&store, &initial);
    drain(db, 1000);
    let expected = json!({"status":200,"body":quote});
    check(&store.serve(&req), &expected);
    let charged = (pool(db), pool(&store.index));
    assert_eq!(charged.0 - before.0, quote["stage_bytes"]);
    assert_eq!(charged.1 - before.1, quote["index_bytes"]);

    put(vec![2; (room - used() + 1).try_into().unwrap()]);
    assert!(used() > room);
    check(&store.serve(&req), &expected);
    assert_eq!((pool(db), pool(&store.index)), charged);
}

#[test]
fn history_deadline_survives_reader_release_and_cannot_be_shortened() {
    let (store, initial) = publish("cleanup-crash", true, false);
    unpin(&store, &initial);
    let db = &store.stage;
    let objects = Objects::open(db, STAGE).unwrap();
    let prior = initial["head"].as_str().unwrap();
    drain(db, 89999);
    assert_eq!(digest(&objects.get("head", prior).unwrap()), prior);
    drain(db, 90000);
    assert_eq!(objects.get("head", prior), Err(Error::Missing));
    let head = scalar::<String>(db, "SELECT head FROM v2_writer_work");
    assert_eq!(digest(&objects.get("head", &head).unwrap()), head);
}

#[test]
fn a_retained_copy_keeps_only_its_evidence_after_checkpoint_cleanup() {
    let (store, initial) = publish("retained-copy", false, false);
    let db = &store.stage;
    drain(db, 61000);
    let gc = case("steps/retention-gc");
    let expected = &gc["expect"]["ok"];
    assert_eq!(
        scalar::<bool>(db, "SELECT EXISTS(SELECT 1 FROM v2_checkpoints)"),
        expected["checkpoint"]
    );
    assert_eq!(scalar::<bool>(db, "SELECT EXISTS(SELECT 1 FROM v2_uploads)"), expected["staging"]);
    let objects = Objects::open(db, STAGE).unwrap();
    assert_eq!(objects.get("head", initial["head"].as_str().unwrap()), Err(Error::Missing));
    for slot in expected["retained"].as_object().unwrap().values() {
        let version = slot["version"].as_str().unwrap();
        let bytes = objects.get("evidence", version).unwrap();
        assert_eq!(bytes.len(), slot["length"]);
        assert_eq!(digest(&bytes), version);
        assert_eq!(refs(db, "evidence", version), 1);
    }
    wire(&store, "wire/retain-result", &initial);
}
