//! The version log: an entry per write in the same transaction, pruned to a window that keeps a
//! baseline per fqn, so the stage can be rebuilt at any seq inside it.

use std::collections::BTreeMap;

use serde_json::json;

use super::support::*;
use crate::http::{Method, Request, Response};
use crate::server::Server;
use crate::stage::Config;
use crate::wire::{HistoryPage, KeyringSummary, LogEntry};

const DAY: u64 = 86_400_000;
const HOUR: u64 = 3_600_000;

/// `GET …/history` with `query`'s pairs.
fn history_page(server: &Server, query: &[(&str, &str)]) -> HistoryPage {
    let response = server.serve(&history_request(query));
    assert_eq!(response.status, 200, "{}", String::from_utf8_lossy(&response.body));
    json(&response)
}

fn history_request(query: &[(&str, &str)]) -> Request {
    query
        .iter()
        .fold(at(Method::Get, "/history"), |request, (name, value)| request.query(name, value))
}

/// Every entry, newest first, and the oldest restorable seq.
fn history(server: &Server) -> (Vec<LogEntry>, Option<u64>) {
    let mut page = history_page(server, &[]);
    let (mut entries, restorable_from) = (std::mem::take(&mut page.entries), page.restorable_from);
    while let Some(before) = page.next {
        page = history_page(server, &[("before", &before.to_string())]);
        entries.append(&mut page.entries);
    }
    (entries, restorable_from)
}

fn put_keyring(
    server: &Server,
    token: u64,
    request: &str,
    keyring: &serde_json::Value,
) -> Response {
    server.serve(
        &at(Method::Put, "/keyring")
            .header("gesta-lease", token.to_string())
            .header("gesta-request", request)
            .json(keyring),
    )
}

fn reseal(server: &Server, token: u64, request: &str, seq: u64, bytes: &[u8]) -> Response {
    server.serve(
        &at(Method::Put, &format!("/history/{seq}"))
            .header("gesta-lease", token.to_string())
            .header("gesta-request", request)
            .body(bytes.to_vec()),
    )
}

fn keyring(active: &str) -> serde_json::Value {
    json!({
        "format": 1,
        "active": active,
        "sealing": false,
        "data_keys": [{
            "id": active,
            "wrappings": [{ "wrapper": "key:k1", "nonce": "bm9uY2U", "ciphertext": "c2VjcmV0" }],
        }],
        "mac": "x.y",
    })
}

/// The rows at `seq`: each fqn's latest entry at or before it; absent if that is a delete.
fn rebuild(entries: &[LogEntry], seq: u64) -> BTreeMap<String, Vec<u8>> {
    let mut latest: BTreeMap<&str, &LogEntry> = BTreeMap::new();
    for entry in entries.iter().filter(|e| e.seq <= seq && (e.op == "put" || e.op == "delete")) {
        let Some(fqn) = entry.fqn.as_deref() else { continue };
        if latest.get(fqn).is_none_or(|e| e.seq < entry.seq) {
            latest.insert(fqn, entry);
        }
    }
    latest
        .into_iter()
        .filter(|(_, e)| e.op == "put")
        .map(|(fqn, e)| (fqn.to_owned(), e.bytes.clone().unwrap_or_default()))
        .collect()
}

#[test]
fn every_write_appends_an_entry_newest_first() {
    let server = server();
    let token = token(&server, "run 1", "n1");
    assert_eq!(put(&server, token, "r1", "api/db", b"v1").status, 204);
    assert_eq!(put(&server, token, "r2", "web", b"v1").status, 204);
    assert_eq!(delete(&server, token, "r3", "api/db").status, 204);
    let (entries, restorable_from) = history(&server);
    let summary: Vec<_> =
        entries.iter().map(|e| (e.seq, e.op.as_str(), e.fqn.as_deref(), e.bytes.clone())).collect();
    assert_eq!(
        summary,
        [
            (3, "delete", Some("api/db"), None),
            (2, "put", Some("web"), Some(b"v1".to_vec())),
            (1, "put", Some("api/db"), Some(b"v1".to_vec())),
        ]
    );
    assert!(entries.iter().all(|e| e.holder == "run 1" && e.at == 1_000_000));
    assert_eq!(restorable_from, Some(1));
}

#[test]
fn history_comes_in_pages() {
    let server = server();
    let token = token(&server, "run", "n");
    for i in 0..600 {
        assert_eq!(put(&server, token, &format!("r{i}"), "web", b"v").status, 204);
    }
    let first = history_page(&server, &[]);
    assert_eq!((first.entries.len(), first.next), (256, Some(345)));
    let small = history_page(&server, &[("before", "10"), ("limit", "4")]);
    let seqs: Vec<u64> = small.entries.iter().map(|e| e.seq).collect();
    assert_eq!((seqs, small.next), (vec![9, 8, 7, 6], Some(6)));
    assert_eq!(history(&server).0.len(), 600);
    // A page holds at most 4 MiB of entries, and at least one.
    let big = vec![b'x'; 3 * 1024 * 1024];
    for i in 0..3 {
        assert_eq!(put(&server, token, &format!("big{i}"), "web", &big).status, 204);
    }
    assert_eq!(history_page(&server, &[]).entries.len(), 1);
    for query in [("limit", "0"), ("limit", "257"), ("before", "x")] {
        assert_eq!(server.serve(&history_request(&[query])).status, 400, "{query:?}");
    }
}

#[test]
fn a_repeated_write_is_logged_once_and_a_refused_one_not_at_all() {
    let server = server();
    let token = token(&server, "run", "n");
    assert_eq!(put(&server, token, "r1", "web", b"v1").status, 204);
    assert_eq!(put(&server, token, "r1", "web", b"v1").status, 204);
    assert_eq!(put(&server, token + 1, "r2", "web", b"v2").status, 409);
    let too_large = vec![0u8; crate::MAX_VALUE_BYTES + 1];
    assert_eq!(put(&server, token, "r3", "web", &too_large).status, 413);
    assert_eq!(history(&server).0.len(), 1);
}

#[test]
fn a_keyring_entry_holds_only_metadata() {
    let server = server();
    let token = token(&server, "run", "n");
    assert_eq!(put_keyring(&server, token, "r1", &keyring("d2")).status, 204);
    let (entries, _) = history(&server);
    let [entry] = entries.as_slice() else { panic!("{entries:?}") };
    assert_eq!((entry.op.as_str(), entry.fqn.as_deref()), ("keyring", Some(".keyring")));
    let bytes = entry.bytes.as_deref().unwrap();
    let summary: KeyringSummary = serde_json::from_slice(bytes).unwrap();
    assert_eq!(summary, KeyringSummary { active: "d2".into(), wrappers: vec!["key:k1".into()] });
    assert!(!String::from_utf8_lossy(bytes).contains("c2VjcmV0"), "a wrapped key was logged");
}

#[test]
fn a_reseal_replaces_an_entry_in_place_and_is_not_logged() {
    let server = server();
    let token = token(&server, "run", "n");
    assert_eq!(put(&server, token, "r1", "web", b"sealed under d1").status, 204);
    assert_eq!(delete(&server, token, "r2", "web").status, 204);
    assert_eq!(put_keyring(&server, token, "r3", &keyring("d1")).status, 204);
    assert_eq!(put(&server, token, "r4", "db", b"row").status, 204);
    assert_eq!(reseal(&server, token, "r5", 1, b"sealed under d2").status, 204);
    let (entries, _) = history(&server);
    assert_eq!(entries.len(), 4);
    let first = entries.iter().find(|e| e.seq == 1).unwrap();
    assert_eq!(first.bytes.as_deref(), Some(&b"sealed under d2"[..]));
    // The rows themselves are untouched.
    assert_eq!(rows(&server), [("db".to_owned(), b"row".to_vec())]);
    for (seq, why) in [(2, "a delete"), (3, "a keyring"), (99, "no entry")] {
        assert_eq!(reseal(&server, token, &format!("x{seq}"), seq, b"v").status, 404, "{why}");
    }
    assert_eq!(reseal(&server, token + 1, "r6", 1, b"v").status, 409);
    let too_large = vec![0u8; crate::MAX_VALUE_BYTES + 1];
    assert_eq!(reseal(&server, token, "r7", 1, &too_large).status, 413);
}

#[test]
fn history_of_an_unknown_stage_is_empty_and_stores_nothing() {
    let server = server();
    let page = history_page(&server, &[]);
    assert_eq!(page, HistoryPage { entries: Vec::new(), next: None, restorable_from: None });
    assert!(!server.has_storage("app/test"));
}

#[test]
fn an_existing_stage_keeps_the_last_tied_baseline_and_every_entry_at_the_horizon() {
    let server = server().with_config(Config::with_history_days(1).unwrap());
    server.set_now(DAY);
    let first = token(&server, "first", "n1");
    assert_eq!(put(&server, first, "r1", "web", b"old").status, 204);
    assert_eq!(put(&server, first, "r2", "web", b"baseline").status, 204);
    server.raw("app/test", "DROP INDEX state_log_by_at").unwrap();
    server.advance(1);
    assert_eq!(put(&server, first, "r3", "db", b"db").status, 204);
    assert_eq!(put(&server, first, "r4", "web", b"new").status, 204);

    server.advance(DAY);
    let second = token(&server, "second", "n2");
    assert_eq!(delete(&server, second, "r5", "web").status, 204);
    let (entries, floor) = history(&server);
    assert_eq!(floor, Some(3));
    assert_eq!(entries.iter().map(|e| e.seq).collect::<Vec<_>>(), [5, 4, 3, 2]);
    assert_eq!(rebuild(&entries, 3)["web"].as_slice(), b"baseline");
    assert_eq!(rebuild(&entries, 4)["web"].as_slice(), b"new");
    assert!(!rebuild(&entries, 5).contains_key("web"));
    server.raw("app/test", "DROP INDEX state_log_by_at").unwrap();
}

#[test]
fn pruning_removes_at_most_100_entries_per_write() {
    let server = server().with_config(Config::with_history_days(1).unwrap());
    server.set_now(DAY);
    let token = token(&server, "run", "n");
    for i in 0..250 {
        assert_eq!(put(&server, token, &format!("r{i}"), "web", b"v").status, 204);
    }
    server.advance(2 * DAY);
    let mut left = Vec::new();
    for i in 0..3 {
        assert_eq!(put(&server, token, &format!("late{i}"), "web", b"v").status, 204);
        let (entries, _) = history(&server);
        assert_eq!(entries.last().unwrap().seq, [101, 201, 250][i]);
        left.push(entries.len());
    }
    // 249 superseded entries go 100 a write; the 250th is web's baseline.
    assert_eq!(left, [151, 52, 4]);
}

/// A small deterministic generator, so a failure replays.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 =
            self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

/// Random writes over simulated weeks with a one-day window. After every write, the stage
/// rebuilt from the log at every restorable seq equals what it was then, and the log keeps no
/// more than one entry per fqn from before the window.
#[test]
fn the_stage_can_be_rebuilt_at_every_restorable_seq() {
    let fqns = ["a", "b", "c", "d/e", "f", "g"];
    for seed in 1..=4 {
        let server = server().with_config(Config::with_history_days(1).unwrap());
        server.set_now(DAY);
        let token = token(&server, "run", "n");
        let mut rng = Lcg(seed);
        let mut state: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        let mut truth: Vec<(u64, BTreeMap<String, Vec<u8>>)> = Vec::new();
        for i in 0..1_500u64 {
            server.advance(rng.below(6 * HOUR));
            let fqn = fqns[usize::try_from(rng.below(6)).unwrap()];
            let request = format!("r{i}");
            let response = match rng.below(10) {
                0..=5 => {
                    let bytes = format!("{fqn}@{i}").into_bytes();
                    state.insert(fqn.to_owned(), bytes.clone());
                    put(&server, token, &request, fqn, &bytes)
                }
                6..=8 => {
                    state.remove(fqn);
                    delete(&server, token, &request, fqn)
                }
                _ => put_keyring(&server, token, &request, &keyring(&format!("d{i}"))),
            };
            assert_eq!(response.status, 204);
            truth.push((server.now(), state.clone()));
            let (entries, restorable_from) = history(&server);
            let latest = entries.first().map(|e| e.seq);
            assert_eq!(latest, Some(i + 1), "seed {seed}: seqs grow by one");
            let horizon = server.now() - DAY;
            let expected = truth.iter().position(|(at, _)| *at >= horizon).map(|p| p as u64 + 1);
            assert_eq!(restorable_from, expected, "seed {seed}, write {i}");
            for seq in restorable_from.unwrap_or(u64::MAX)..=i + 1 {
                let then = &truth[usize::try_from(seq - 1).unwrap()].1;
                assert_eq!(&rebuild(&entries, seq), then, "seed {seed}: at seq {seq} after {i}");
            }
            let mut old: BTreeMap<Option<&str>, usize> = BTreeMap::new();
            for entry in entries.iter().filter(|e| e.at < horizon) {
                *old.entry(entry.fqn.as_deref()).or_default() += 1;
            }
            assert!(old.values().all(|&n| n == 1), "seed {seed}, write {i}: {old:?}");
        }
    }
}

#[test]
fn the_outputs_record_is_kept_logged_and_resealable() {
    let server = server();
    assert_eq!(server.serve(&at(Method::Get, "/outputs")).status, 404);
    let token = token(&server, "run", "n");
    let write = |method: Method, request: &str, body: &[u8]| {
        server.serve(
            &at(method, "/outputs")
                .header("gesta-lease", token.to_string())
                .header("gesta-request", request)
                .body(body.to_vec()),
        )
    };
    assert_eq!(write(Method::Put, "r1", b"record 1").status, 204);
    let read = server.serve(&at(Method::Get, "/outputs"));
    assert_eq!((read.status, read.body.as_slice()), (200, &b"record 1"[..]));
    assert_eq!(write(Method::Delete, "r2", b"").status, 204);
    assert_eq!(server.serve(&at(Method::Get, "/outputs")).status, 404);
    let (entries, _) = history(&server);
    let ops: Vec<(&str, Option<&str>)> =
        entries.iter().map(|e| (e.op.as_str(), e.fqn.as_deref())).collect();
    assert_eq!(ops, [("delete_outputs", Some(".outputs")), ("outputs", Some(".outputs"))]);
    assert_eq!(reseal(&server, token, "r3", 1, b"record 1, resealed").status, 204);
    assert_eq!(reseal(&server, token, "r4", 2, b"x").status, 404, "a delete holds nothing");
    assert_eq!(write(Method::Put, "r5", b"x").status, 204);
    assert_eq!(server.serve(&at(Method::Put, "/outputs").body(b"no lease".to_vec())).status, 400);
}

#[test]
fn the_moved_marker_is_kept_apart_from_the_rows_and_logged() {
    let server = server();
    assert_eq!(server.serve(&at(Method::Get, "/moved")).status, 404);
    let token = token(&server, "migrate", "n");
    let write = |method: Method, rest: &str, request: &str, body: &[u8]| {
        server.serve(
            &at(method, rest)
                .header("gesta-lease", token.to_string())
                .header("gesta-request", request)
                .body(body.to_vec()),
        )
    };
    assert_eq!(write(Method::Put, "/moved", "r1", b"cloudflare:b").status, 204);
    let read = server.serve(&at(Method::Get, "/moved"));
    assert_eq!((read.status, read.body.as_slice()), (200, &b"cloudflare:b"[..]));
    assert!(rows(&server).is_empty(), "the marker is not a row");
    assert_eq!(write(Method::Put, "/moved", "r2", b"\xff").status, 400, "not UTF-8");
    assert_eq!(write(Method::Delete, "/moved", "r3", b"").status, 204);
    assert_eq!(server.serve(&at(Method::Get, "/moved")).status, 404);
    let (entries, _) = history(&server);
    type Op<'a> = (&'a str, Option<&'a str>, Option<&'a [u8]>);
    let ops: Vec<Op> =
        entries.iter().map(|e| (e.op.as_str(), e.fqn.as_deref(), e.bytes.as_deref())).collect();
    assert_eq!(
        ops,
        [("moved", Some(".moved"), None), ("moved", Some(".moved"), Some(&b"cloudflare:b"[..]))]
    );
    assert_eq!(server.serve(&at(Method::Put, "/moved").body(b"x".to_vec())).status, 400);
}

#[test]
fn a_migrated_entry_is_the_floor_of_what_can_be_restored() {
    let server = server();
    let token = token(&server, "migrate", "n");
    assert_eq!(put(&server, token, "r1", "web", b"copied").status, 204);
    let migrated = server.serve(
        &at(Method::Put, "/migrated")
            .header("gesta-lease", token.to_string())
            .header("gesta-request", "r2")
            .body(b"local".to_vec()),
    );
    assert_eq!(migrated.status, 204);
    assert_eq!(put(&server, token, "r3", "web", b"after").status, 204);
    let (entries, restorable_from) = history(&server);
    let ops: Vec<(u64, &str, Option<&str>)> =
        entries.iter().map(|e| (e.seq, e.op.as_str(), e.fqn.as_deref())).collect();
    assert_eq!(ops, [(3, "put", Some("web")), (2, "migrated", None), (1, "put", Some("web"))]);
    assert_eq!(entries[1].bytes.as_deref(), Some(&b"local"[..]));
    assert_eq!(restorable_from, Some(2), "nothing before the migrated entry is restorable");
    assert_eq!(rebuild(&entries, 2).get("web").map(Vec::as_slice), Some(&b"copied"[..]));
}
