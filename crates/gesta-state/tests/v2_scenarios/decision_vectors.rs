use super::*;
use participants::action;

pub(super) fn before_decision(scenario: &str, stop: &str) -> Schedule {
    let resume = match scenario {
        "replacement-before-create" => "steps/dispatch-replacement-create",
        "partial-deployment" | "dirty-advanced" => "wire/recovery-obligations",
        _ => return prefix(scenario, stop),
    };
    // Standalone decisions keep the original writer. Run the same operations
    // without the crash, clock advance, takeover and successor discovery reads.
    let mut fixture = case(&format!("scenarios/{scenario}"));
    let steps = fixture["input"]["steps"].as_array_mut().unwrap();
    steps.truncate(steps.iter().position(|s| s["run"] == stop).unwrap());
    let crash = steps.iter().position(|s| s["fault"] == "restart").unwrap();
    let resume = steps.iter().position(|s| s["run"] == resume).unwrap();
    steps.drain(crash..resume);
    let input = &fixture["input"];
    replay(scenario, &input["initial"], input["steps"].as_array().unwrap())
}

#[test]
fn stage_freeze_and_registry_arbitration() {
    // first and retain are covered at both boundaries by the race schedules.
    for (name, scenario) in [
        ("cleanup", "ordinary-cleanup"),
        ("replacement", "replacement-before-create"),
        ("delete", "delete-last"),
        ("partial", "partial-deployment"),
        ("shared", "pinned-reader"),
        ("create-first", "create-first-replacement"),
        ("redeploy", "redeploy-after-abort"),
        ("follow", "create-first-replacement"),
        ("advanced-partial", "dirty-advanced"),
        ("prior", "fresh-client-recovery"),
    ] {
        let wire = format!("wire/{name}-decide");
        let mut schedule = before_decision(scenario, &wire);
        let freeze = case(&format!("steps/{name}-freeze-decision"));
        let input = &freeze["input"];
        let participant = case(&format!("participants/{name}-arbitrate"));
        let before = &participant["input"]["before"];
        assert_eq!(schedule.grant, before["active"]);
        assert_eq!(input["operation"], before["pending"]);
        let rpc = schedule.choose(&request(&case(&wire)["input"]["request"]));
        let outgoing = &action(&rpc)["Publication"];
        assert_eq!(outgoing["operation"], input["operation"]);
        let choose = &outgoing["step"]["Choose"];
        assert_eq!(choose["resume"], false);
        let publication = schedule.recover(
            input["operation"].as_str().unwrap(),
            "publication",
            json!({"manifest":input["manifest"]}),
        );
        let manifest = &choose["manifest"];
        assert_eq!(manifest, &publication["manifest"]);
        let mut proof = publication["cursor"].clone();
        assert_eq!(proof["manifest"], input["manifest"]);
        schedule.check_dispatch_frozen(&publication["checkpoint"]);
        proof["admission"] = json!("closed");
        for key in
            ["stage", "membership_generation", "ownership_epoch", "predecessor_head", "revision"]
        {
            proof[key] = manifest[key].clone();
        }
        assert_eq!(proof, freeze["expect"]["ok"], "{name}");
        assert_eq!(
            json!({"choice":input["choice"],"proof":proof,"grant":outgoing["grant"]}),
            participant["input"]["message"]
        );
        let reply = schedule.store.send(&rpc);
        assert_eq!(reply.status, 200, "{name}: {}", body(&reply));
        assert_eq!(body(&reply), participant["expect"]["ok"], "{name}");
    }
}

#[test]
fn abort_proof_refusals() {
    for name in ["missing", "not-frozen", "old-epoch", "unresolved"] {
        let schedule = prefix("retained-copy", "wire/retain-decide");
        let fixture = case(&format!("participants/arbitrate-{name}"));
        let message = &fixture["input"]["message"];
        let mut rpc =
            body(&schedule.work(&request(&case("wire/retain-abort")["input"]["request"])));
        let abort = &mut rpc["action"]["Abort"];
        assert_eq!(abort["grant"], message["grant"]);
        assert_eq!(abort["operation"], fixture["input"]["before"]["pending"]);
        let proof = &mut abort["proof"];
        let input = &message["proof"];
        if input.is_null() {
            *proof = Json::Null;
        } else {
            for key in ["manifest", "checkpoint", "inventory"] {
                assert_eq!(proof["candidate"][key], input[key]);
            }
            for key in ["ownership_epoch", "admission", "unresolved"] {
                proof[key] = input[key].clone();
            }
        }
        assert_eq!(schedule.store.private(&rpc), Response::json(409, &fixture["expect"]), "{name}");
    }
}

#[test]
fn arbitrate_old_grant() {
    let mut schedule = prefix("retained-copy", "wire/retain-decide");
    let fixture = case("participants/arbitrate-old-grant");
    let rpc = schedule.choose(&request(&case("wire/retain-decide")["input"]["request"]));
    let message = &fixture["input"]["message"];
    let outgoing = &action(&rpc)["Publication"];
    assert_eq!(outgoing["grant"], message["grant"]);
    assert_eq!(outgoing["operation"], message["proof"]["operation"]);
    let manifest = &outgoing["step"]["Choose"]["manifest"];
    assert_eq!(
        gesta_state::v2::objects::digest(&serde_json::to_vec(manifest).unwrap()),
        message["proof"]["manifest"]
    );
    schedule.store.now = schedule.grant["expires_ms"].as_u64().unwrap();
    schedule.wire("wire/takeover", &json!({"client":"B"}));
    assert_eq!(schedule.grant, fixture["input"]["before"]["active"]);
    assert_eq!(schedule.store.send(&rpc), Response::json(409, &fixture["expect"]));
}

#[test]
fn after_expiry() {
    let fixture = case("wire/after-expiry");
    let before = &fixture["input"]["before"];
    let mut schedule = prefix("decision-crash", "wire/first-decide");
    assert_eq!(schedule.grant, before["active"]);
    schedule.store.now = before["now_ms"].as_u64().unwrap();
    check(&schedule.store.serve(&request(&fixture["input"]["request"])), &fixture["expect"]["ok"]);
}
