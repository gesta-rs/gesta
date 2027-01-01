mod support;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use gesta_state::{
    MAX_VALUE_BYTES,
    v2::objects::{Error, Objects, digest},
};
use rusqlite::Connection;
use serde_json::{Value as Json, json};
use support::Db;

const STAGE: &str = "00000000000000000000000000000005";
const OTHER: &str = "00000000000000000000000000000009";
const FIXTURES: &str =
    concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/superpowers/fixtures/m32-1/v9");

fn wire(name: &str) -> Json {
    static CASES: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        std::fs::read_to_string(format!("{FIXTURES}/wire.jsonl")).unwrap()
    });
    let prefix = format!("{{\"case\":\"{name}\",");
    let mut case: Json =
        serde_json::from_str(CASES.lines().find(|line| line.starts_with(&prefix)).unwrap())
            .unwrap();
    case["input"]["request"]["body"].take()
}

fn put(objects: &Objects<'_, Db>, role: &str, value: Json) -> Result<String, Error> {
    let bytes = serde_json::to_vec(&value).unwrap();
    let id = digest(&bytes);
    objects.put(role, &id, bytes)?;
    Ok(id)
}

#[test]
fn first_deploy_admits_only_uploaded_objects_and_replays_exact_bytes() {
    let db = Db(Connection::open_in_memory().unwrap());
    let dictionary = |file: &str| -> Json {
        serde_json::from_slice(&std::fs::read(format!("{FIXTURES}/{file}.json")).unwrap()).unwrap()
    };
    let versions = dictionary("versions");
    let pages = dictionary("objects");
    let objects = Objects::open(&db, STAGE).unwrap();
    assert_eq!(objects.stage(&wire("put-leaf")), Err(Error::Missing));
    for role in [
        "approved-intent",
        "plan",
        "evidence",
        "evidence-index",
        "affected",
        "resource",
        "resources",
        "ownership",
        "owner-delta",
        "inventory",
        "head",
    ] {
        let body = wire(&format!("put-first-deploy-race-{role}"));
        let id = body["id"].as_str().unwrap();
        let kind = body["kind"].as_str().unwrap();
        assert_eq!(objects.get(kind, id), Err(Error::Missing));
        objects.stage(&body).unwrap();
        objects.stage(&body).unwrap();
        let expected = if let Some(encoded) = versions.get(id) {
            URL_SAFE_NO_PAD.decode(encoded.as_str().unwrap()).unwrap()
        } else {
            serde_json::to_vec(&pages[id]).unwrap()
        };
        assert_eq!(objects.length(kind, id).unwrap(), expected.len());
        assert_eq!(Objects::open(&db, STAGE).unwrap().get(kind, id).unwrap(), expected);
    }
    for name in ["payload", "leaf", "delta", "inventory", "head"] {
        let altered = wire(&format!("conflict-{name}"));
        assert_eq!(objects.stage(&altered), Err(Error::Conflict));
        objects.stage(&wire(&format!("repeat-{name}"))).unwrap();
    }
}

#[test]
fn capacity_refusal_prevents_insertion_but_preserves_prior_admissions() {
    let db = Db(Connection::open_in_memory().unwrap());
    let objects = Objects::open(&db, STAGE).unwrap();
    let body = wire("put-payload");
    let id = body["id"].as_str().unwrap();
    let length = URL_SAFE_NO_PAD.decode(body["bytes"].as_str().unwrap()).unwrap().len();
    let mut available = length - 1;
    let charge = |pool: &mut usize, size| -> Result<(), Error> {
        *pool = pool.checked_sub(size).ok_or(Error::TooLarge)?;
        Ok(())
    };
    assert_eq!(objects.stage_with(&body, |n| charge(&mut available, n)), Err(Error::TooLarge));
    assert_eq!(objects.get("resource", id), Err(Error::Missing));
    available += 1;
    objects.stage_with(&body, |n| charge(&mut available, n)).unwrap();
    assert_eq!(available, 0);
    assert_eq!(objects.stage_with(&body, |n| charge(&mut available, n)), Err(Error::TooLarge));
    assert_eq!(objects.get("resource", id).unwrap().len(), length);
}

#[test]
fn slot_requires_the_right_stage_role_length_and_digest() {
    let db = Db(Connection::open_in_memory().unwrap());
    let objects = Objects::open(&db, STAGE).unwrap();
    let other = Objects::open(&db, OTHER).unwrap();
    assert_eq!(other.stage(&wire("put-payload")), Err(Error::Invalid));
    let bytes = vec![255, 0, 1];
    let id = digest(&bytes);
    let leaf = |length| json!({"entries":[{"key":OTHER,"value":{"version":id,"length":length}}],"kind":"leaf"});
    objects.put("resource", &id, bytes.clone()).unwrap();
    assert_eq!(other.get("resource", &id), Err(Error::Missing));
    assert_eq!(put(&other, "resources", leaf(3)), Err(Error::Missing));
    assert_eq!(put(&objects, "evidence_index", leaf(3)), Err(Error::Missing));
    assert_eq!(put(&objects, "resources", leaf(4)), Err(Error::Invalid));
    let page = put(&objects, "resources", leaf(3)).unwrap();
    objects.put("evidence", &id, bytes).unwrap();
    assert_eq!(put(&objects, "evidence_index", leaf(3)).unwrap(), page);
    let mut head = wire("put-head")["object"].take();
    head["roots"] = json!({"resources":page,"ownership":null,"availability":null,"evidence":page});
    put(&objects, "head", head.clone()).unwrap();
    assert_eq!(put(&other, "head", head), Err(Error::Invalid));
}

#[test]
fn branch_separators_match_real_ranges_and_bound_depth() {
    let db = Db(Connection::open_in_memory().unwrap());
    let objects = Objects::open(&db, STAGE).unwrap();
    let leaf = |keys: &[&str]| json!({"kind":"leaf","entries":keys.iter().map(|k| json!({"key":k,"value":1})).collect::<Vec<_>>()});
    for keys in [[OTHER, STAGE], [STAGE, STAGE]] {
        assert_eq!(put(&objects, "ownership", leaf(&keys)), Err(Error::Invalid));
    }
    let left = put(&objects, "ownership", leaf(&[STAGE, OTHER])).unwrap();
    let right = put(&objects, "ownership", leaf(&[OTHER])).unwrap();
    let branch = |children: Json| json!({"kind":"branch","children":children});
    let overlap = branch(json!([{"first":STAGE,"page":left},{"first":OTHER,"page":right}]));
    assert_eq!(put(&objects, "ownership", overlap), Err(Error::Invalid));
    let wrong = branch(json!([{"first":STAGE,"page":right}]));
    assert_eq!(put(&objects, "ownership", wrong), Err(Error::Invalid));
    let parent = |child: &str| branch(json!([{"first":STAGE,"page":child}]));
    assert_eq!(put(&objects, "affected", parent(&left)), Err(Error::Missing));
    let mut child = left;
    for _ in 1..16 {
        child = put(&objects, "ownership", parent(&child)).unwrap();
    }
    assert_eq!(put(&objects, "ownership", parent(&child)), Err(Error::TooLarge));
}

#[test]
fn inventory_checks_combined_limit_and_order_across_links() {
    let db = Db(Connection::open_in_memory().unwrap());
    let objects = Objects::open(&db, STAGE).unwrap();
    let id = digest(b"opaque");
    let inventory = |next: Json| json!({"kind":"inventory","pages":[],"versions":[id],"next":next});
    objects.put("evidence", &id, b"opaque".to_vec()).unwrap();
    assert_eq!(put(&objects, "inventory", inventory(Json::Null)), Err(Error::Missing));
    objects.put("resource", &id, b"opaque".to_vec()).unwrap();
    let tail = put(&objects, "inventory", inventory(Json::Null)).unwrap();
    assert_eq!(put(&objects, "inventory", inventory(json!(tail))), Err(Error::Invalid));
    let mut long = inventory(Json::Null);
    long["pages"] = json!(vec![id; 256]);
    assert_eq!(put(&objects, "inventory", long), Err(Error::TooLarge));
}

#[test]
fn reject_ambiguous_or_noncanonical_content() {
    let db = Db(Connection::open_in_memory().unwrap());
    let objects = Objects::open(&db, STAGE).unwrap();
    let mut body = wire("put-payload");
    let id = digest(&[0]);
    body["id"] = json!(id);
    for encoded in ["AA==", "AB", ""] {
        body["bytes"] = json!(encoded);
        assert_eq!(objects.stage(&body), Err(Error::Invalid));
    }
    body["bytes"] = json!("AA");
    body["object"] = json!({});
    assert_eq!(objects.stage(&body), Err(Error::Invalid));
    for kind in ["journal", "Resource", "resource/", "unknown"] {
        let mut version = wire("put-payload");
        version["kind"] = json!(kind);
        assert_eq!(objects.stage(&version), Err(Error::Invalid));
    }
    for bad in [id.to_uppercase(), id.chars().skip(1).collect(), "g".repeat(64)] {
        assert_eq!(objects.put("resource", &bad, vec![0]), Err(Error::Invalid));
    }
    let mut bytes = serde_json::to_vec(&wire("put-leaf")["object"]).unwrap();
    bytes.push(b'\n');
    assert_eq!(objects.put("resources", &digest(&bytes), bytes), Err(Error::Invalid));
    let mut delta = wire("put-delta")["object"].take();
    delta["entries"][0]["value"]["after"]["instances"][0]["lookup"] = json!("private");
    assert_eq!(put(&objects, "owner_delta", delta), Err(Error::Invalid));
    for (kind, size) in [("resource", MAX_VALUE_BYTES), ("head", 4096), ("resources", 65536)] {
        assert_eq!(objects.put(kind, &id, vec![0; size + 1]), Err(Error::TooLarge));
    }
}

#[test]
fn maximum_frame_round_trips_and_tampering_fails_closed() {
    let db = Db(Connection::open_in_memory().unwrap());
    let objects = Objects::open(&db, STAGE).unwrap();
    let mut bytes = vec![0; MAX_VALUE_BYTES];
    bytes[MAX_VALUE_BYTES - 1] = 1;
    let id = digest(&bytes);
    objects.put("journal", &id, bytes.clone()).unwrap();
    assert_eq!(objects.get("journal", &id).unwrap(), bytes);
    db.0.execute("UPDATE v2_object_chunks SET data=zeroblob(length(data)) WHERE part=3", [])
        .unwrap();
    assert!(matches!(objects.get("journal", &id), Err(Error::Sql(_))));
    assert!(matches!(objects.put("journal", &id, bytes), Err(Error::Sql(_))));
}
