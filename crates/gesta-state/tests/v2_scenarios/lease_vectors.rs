use super::*;
use gesta_state::v2::writer::{Authority, Grant, authorize};
use participants::action;

fn seeded(before: &Json) -> Store {
    let mut initial = case("scenarios/delayed-registry")["input"]["initial"].take();
    initial["now_ms"] = before["now_ms"].clone();
    if let Some(active) = before.get("active") {
        initial["active"] = active.clone();
    } else {
        // The prior lease expires exactly at acquisition, not one tick earlier.
        initial["binding"] = before["binding"].clone();
        let prior = &mut initial["active"];
        prior["nonce"] = json!("e".repeat(32));
        for key in ["token", "writer_generation", "expires_ms"] {
            prior[key] = before[key].clone();
        }
    }
    Store::new(&initial)
}

#[track_caller]
fn exchange(store: &Store, fixture: &Json) -> Json {
    let reply = store.serve(&request(&fixture["input"]["request"]));
    check(&reply, &fixture["expect"]["ok"])
}

#[test]
fn lease_limits_and_fencing() {
    for name in [
        "lease-min",
        "lease-max",
        "lease-long",
        "lease-short",
        "break",
        "renew-expired",
        "renew-superseded",
        "header-mismatch",
    ] {
        eprintln!("wire/{name}");
        let fixture = case(&format!("wire/{name}"));
        exchange(&seeded(&fixture["input"]["before"]), &fixture);
    }
}

#[test]
fn recovery_only_refusals() {
    for path in ["wire/restricted", "wire/resume-other"] {
        let fixture = case(path);
        exchange(&seeded(&fixture["input"]["before"]), &fixture);
    }
}

#[test]
fn release_and_replay() {
    let release = case("wire/release");
    let repeat = case("wire/repeat-release");
    let store = seeded(&release["input"]["before"]);
    let receipt = &repeat["input"]["before"]["receipt"];
    assert_eq!(release["input"]["request"], receipt["request"]);
    assert_eq!(exchange(&store, &release), receipt["response"]);
    exchange(&store, &repeat);
}

#[test]
fn retired_write() {
    let fixture = case("wire/retired-write");
    let before = &fixture["input"]["before"];
    let store = Store::new(&json!({}));
    let registered = exchange(&store, &case("wire/binding-new"));
    assert_eq!(registered, before["receipt"]["response"]);
    assert_eq!(registered["address"], before["retired"][0]);
    let binding = &before["binding"];
    let name = binding["address"].as_str().unwrap().split('/').nth(1).unwrap();
    let db = &store.index.0;
    db.execute("UPDATE v2_stacks SET name=?1", [name]).unwrap();
    db.execute(
        "UPDATE v2_bindings SET stack_name=?1, binding_generation=?2",
        (name, binding["binding_generation"].as_i64().unwrap()),
    )
    .unwrap();
    db.execute(
        "UPDATE v2_registry SET membership_generation=?1",
        [before["membership_generation"].as_i64().unwrap()],
    )
    .unwrap();
    exchange(&store, &fixture);
}

#[test]
fn public_ack() {
    exchange(&Store::new(&Json::Null), &case("wire/public-ack"));
}

#[test]
fn acquire_and_takeover() {
    let acquire = case("wire/acquire");
    let mut store = seeded(&acquire["input"]["before"]);
    let bind = store.begin(&request(&acquire["input"]["request"]));
    let admit = store.send(&bind);
    let original = store.send(&admit);
    let confirm = store.send(&original);
    let result = check(&store.send(&confirm), &acquire["expect"]["ok"]);
    let live = case("steps/check-live");
    let grant: Grant = serde_json::from_value(result["grant"].clone()).unwrap();
    assert_eq!(grant.fence.holder, live["input"]["holder"]);
    for (db, authority) in [(&store.index, Authority::Registry), (&store.stage, Authority::Stage)] {
        assert_eq!(authorize(db, authority, &grant, None, store.now).unwrap(), Response::empty());
    }
    assert_eq!(json!({"mode":grant.mode}), live["expect"]["ok"]);

    let takeover = case("wire/takeover");
    assert_eq!(result["grant"], takeover["input"]["before"]["active"]);
    let opened = exchange(&store, &case("wire/first-open"));
    assert_eq!(opened["operation"], takeover["input"]["before"]["pending"]);
    store.now = takeover["input"]["before"]["now_ms"].as_u64().unwrap();
    let bind = store.begin(&request(&takeover["input"]["request"]));
    let binding = case("participants/takeover-bind");
    assert_eq!(action(&bind)["Bind"], binding["input"]["message"]);
    let admit = store.send(&bind);
    let admission = case("participants/takeover-admit");
    let incoming = &action(&admit)["Admit"];
    let mut bound = incoming["fence"].clone();
    bound["head"] = incoming["snapshot"]["head"].clone();
    bound["pending"] = incoming["snapshot"]["pending"].clone();
    bound["token"] = incoming["token"].clone();
    let lease = stored(&store.stage, "SELECT lease FROM v2_writers");
    bound["mode"] = json!(lease["phase"].as_str().unwrap().to_lowercase());
    assert_eq!(bound, binding["expect"]["ok"]);
    assert_eq!(bound, admission["input"]["message"]);
    let activate = store.send(&admit);
    let activation = case("participants/takeover-activate");
    let successor = &action(&activate)["Activate"]["grant"];
    assert_eq!(successor, &admission["expect"]["ok"]);
    assert_eq!(successor, &activation["input"]["message"]);
    let confirm = store.send(&activate);
    assert_eq!(action(&confirm)["Confirm"]["grant"], activation["expect"]["ok"]);
    let result = check(&store.send(&confirm), &takeover["expect"]["ok"]);

    let late = case("participants/late-confirm");
    assert_eq!(result["grant"], late["input"]["before"]["active"]);
    assert_eq!(action(&original)["Activate"]["grant"], late["input"]["message"]);
    assert_eq!(store.send(&original), Response::json(409, &late["expect"]));
}
