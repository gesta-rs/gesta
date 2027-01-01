//! Offline contract checks. Never import backend types, serializers or transition code.
#![recursion_limit = "256"]
mod admission;
mod authority;
mod codec;
mod graph;
#[cfg(test)]
mod mutations;
mod registry;
mod replay;
mod staging;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path};

struct Corpus {
    version: u64,
    limits: Value,
    cases: BTreeMap<String, Value>,
    objects: Value,
    versions: Value,
    opened: Value,
    roles: BTreeMap<String, String>,
}
fn text(v: &Value) -> &str {
    v.as_str().unwrap()
}
fn num(v: &Value) -> u64 {
    v.as_u64().unwrap()
}
fn raw(v: &Value) -> Vec<u8> {
    let mut v = v.clone();
    v.sort_all_objects();
    serde_json::to_vec(&v).unwrap()
}
fn hash(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut output = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        write!(&mut output, "{byte:02x}").unwrap();
    }
    output
}
fn digest(v: &Value) -> String {
    hash(&raw(v))
}
fn decode(s: &str) -> Vec<u8> {
    URL_SAFE_NO_PAD.decode(s).unwrap()
}
fn canonical(line: &str) -> Value {
    let value = serde_json::from_str(line).unwrap();
    assert!(raw(&value) == line.as_bytes(), "noncanonical JSON");
    value
}
fn load(version: u64) -> Corpus {
    let pin = match version {
        7 => "8e8e77da9827193b8b5d81d978280f37cb1f47392c1450d238603c3ab5c8df00",
        8 => "06ddf205e33bfee39fefff8d023edc97cab5a40c35aa89d39a5450c870ded12c",
        9 => "31a3ac73575215f9f51b3d734c42977a015072e5f2d637ef935fa582c3aca248",
        _ => panic!("unsupported fixture version"),
    };
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("../../docs/superpowers/fixtures/m32-1/v{version}"));
    let data = fs::read_to_string(dir.join("manifest.json")).unwrap();
    assert_eq!(hash(data.as_bytes()), pin);
    let meta = canonical(data.strip_suffix('\n').unwrap());
    assert_eq!(meta["version"], version);
    let files = meta["files"].as_object().unwrap();
    assert_eq!(fs::read_dir(&dir).unwrap().count(), files.len() + 1);
    let mut cases = BTreeMap::new();
    let mut tables = BTreeMap::new();
    for (file, info) in files {
        let data = fs::read_to_string(dir.join(file)).unwrap();
        assert_eq!(hash(data.as_bytes()), info["sha256"], "{file}");
        let data = data.strip_suffix('\n').unwrap();
        if let Some(group) = file.strip_suffix(".jsonl") {
            let start = cases.len();
            for line in data.split('\n') {
                let case = canonical(line);
                let id = format!("{group}/{}", text(&case["case"]));
                let expected = case["expect"].as_object().unwrap();
                assert!(
                    expected.len() == 1
                        && (expected.contains_key("ok") || expected.contains_key("error"))
                );
                assert!(cases.insert(id, case).is_none());
            }
            assert_eq!(info["cases"], cases.len() - start);
        } else {
            let table = canonical(data);
            let entries = table.as_object().unwrap();
            assert_eq!(info["objects"], entries.len());
            for (key, v) in entries {
                assert_eq!(
                    *key,
                    if file == "versions.json" { hash(&decode(text(v))) } else { digest(v) }
                );
            }
            tables.insert(file.as_str(), table);
        }
    }
    for (name, scenario) in cases.iter().filter(|(name, _)| name.starts_with("scenarios/")) {
        for step in scenario["input"]["steps"].as_array().unwrap() {
            if let Some(target) = step.get("run") {
                assert!(cases.contains_key(text(target)), "{name}: unknown case {target}");
            }
        }
    }
    let mut c = Corpus {
        version,
        limits: meta["limits"].clone(),
        cases,
        objects: tables.remove("objects.json").unwrap(),
        versions: tables.remove("versions.json").unwrap(),
        opened: Value::Null,
        roles: BTreeMap::new(),
    };
    assert!(tables.is_empty());
    c.opened = codec::open_records(&c);
    for case in c.cases.values().filter(|v| v["check"] == "open" && v["expect"].get("ok").is_some())
    {
        let input = &case["input"];
        c.roles
            .insert(hash(&decode(text(&input["record"]))), text(&input["context"][4]).to_owned());
    }
    c
}

#[derive(Default)]
struct Coverage {
    structural: usize,
    transitions: usize,
    backend: usize,
    schedules: usize,
    steps: usize,
    deferred: usize,
}
fn classify(c: &Corpus, case: &Value, stats: &mut Coverage) {
    let x = &case["input"];
    let expected = &case["expect"];
    let ok = &expected["ok"];
    match text(&case["check"]) {
        "http" => {
            let req = &x["request"];
            assert!(req["method"] == "GET" || req["headers"]["gesta-request"].is_string());
            if num(&ok["status"]) < 400 && text(&req["path"]).ends_with("/prepare") {
                graph::check_manifest(c, &req["body"]["manifest"]);
            }
            stats.structural += 1;
        }
        "open" => stats.structural += 1,
        "owner_bytes" => {
            assert_eq!(
                num(&x["bytes"]) <= num(&c.limits[text(&x["field"])]),
                expected.get("ok").is_some()
            );
            stats.structural += 1;
        }
        "charge" | "quote_index" => {
            admission::quote(c, case);
            stats.transitions += 1;
        }
        "provider_evidence" => {
            let e = &x["evidence"];
            let answer =
                if x.as_object().unwrap().iter().any(|(k, v)| k != "evidence" && e[k] != *v) {
                    json!({"error":"evidence_mismatch"})
                } else {
                    let deletes =
                        matches!(text(&x["action"]), "delete" | "cleanup" | "replace_delete_first");
                    match text(&e["proof"]) {
                        "present" | "absent" => json!({"ok":"wait"}),
                        "applied" if !deletes => json!({"ok":"record"}),
                        "deleted" if deletes => json!({"ok":"record_deleted"}),
                        "deleted" | "applied" => json!({"error":"invalid_recovery"}),
                        "not_applied_final" => json!({"ok":"retry"}),
                        "refusal_final" => json!({"ok":"fail"}),
                        p => panic!("unknown evidence {p}"),
                    }
                };
            assert_eq!(answer, *expected);
            stats.transitions += 1;
        }
        "scenario" => {
            replay::run(c, case, stats);
            stats.schedules += 1;
            stats.transitions += 1;
        }
        "aad"
        | "abort"
        | "address"
        | "admit_dispatch"
        | "admit_write"
        | "advance"
        | "allocate"
        | "append"
        | "authorize"
        | "availability"
        | "base64"
        | "begin_ownership"
        | "bounds"
        | "capacity"
        | "capacity_status"
        | "check_binding"
        | "check_intent"
        | "check_writer"
        | "claim"
        | "clear_dirty"
        | "collect_batch"
        | "collect_one"
        | "component_type"
        | "counter"
        | "decide"
        | "decode"
        | "delete_copy"
        | "deploy"
        | "diagnostic"
        | "dispatch"
        | "disposition"
        | "drop_parent"
        | "extend_dirty"
        | "fence"
        | "freeze_dispatch"
        | "get_version"
        | "head"
        | "id"
        | "initialize"
        | "inspect"
        | "inspect_authority"
        | "inspect_charges"
        | "inspect_copies"
        | "inspect_dirty"
        | "inspect_owner"
        | "inspect_published"
        | "inspect_registry"
        | "install"
        | "journal_cas"
        | "journal_index"
        | "journal_root"
        | "local_swap"
        | "lookup_receipt"
        | "match_claim"
        | "observe"
        | "open_state"
        | "opening_capacity"
        | "operation"
        | "owner"
        | "page"
        | "parse"
        | "participant"
        | "pin_count"
        | "pin_disposition"
        | "pinned_availability"
        | "plan"
        | "preflight_collection"
        | "preflight_count"
        | "prepare"
        | "publish_declaration"
        | "publish_verified_shadow"
        | "read_intent"
        | "read_operation"
        | "read_shadow"
        | "read_verification"
        | "reclaim_operation"
        | "reclamation_ticket"
        | "record_emergency"
        | "redispatch"
        | "register"
        | "register_type"
        | "release_edge"
        | "release_unused"
        | "reserve"
        | "reserve_copy"
        | "reserve_declaration"
        | "resolve"
        | "resolve_binding"
        | "resolve_declaration"
        | "resume_verification"
        | "retire_declaration"
        | "rewrite_without_extensions"
        | "roundtrip"
        | "scan_obligations"
        | "settle_failed"
        | "start_collection"
        | "start_verify"
        | "structural_limits"
        | "transition"
        | "typed_reference"
        | "validate_inner"
        | "validate_outcome"
        | "validate_server_cursor"
        | "verify"
        | "visit"
        | "retry_input"
        | "discover"
        | "discover_ticket" => stats.backend += 1,
        unknown => panic!("unclassified {unknown}"),
    }
}
fn validate(version: u64) {
    let c = load(version);
    let mut stats = Coverage::default();
    for (key, case) in &c.cases {
        if let Err(err) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            classify(&c, case, &mut stats)
        })) {
            eprintln!("v{version}: {key}");
            std::panic::resume_unwind(err)
        }
    }
    println!(
        "v{version}: {} cases, {} objects, {} sealed records: {} structural, {} static ({} schedules), {} backend-only; {} steps: {} checked, {} deferred",
        c.cases.len(),
        c.objects.as_object().unwrap().len(),
        c.opened.as_object().unwrap().len(),
        stats.structural,
        stats.transitions,
        stats.schedules,
        stats.backend,
        stats.steps,
        stats.steps - stats.deferred,
        stats.deferred
    );
    if version == 7 {
        assert_eq!(
            (stats.structural, stats.transitions, stats.schedules, stats.backend),
            (549, 74, 58, 663)
        );
    }
}
fn main() {
    validate(7);
    validate(8);
    validate(9);
}
