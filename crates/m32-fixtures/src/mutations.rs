use super::*;
use std::panic::catch_unwind;

#[test]
fn pinned_contracts() {
    validate(7);
    validate(8);
    validate(9);
}

fn reject(name: &str, target: &str, change: impl FnOnce(&mut Value)) {
    let mut c = load(9);
    let scenario = format!("scenarios/{name}");
    let target = if target.is_empty() { &scenario } else { target };
    let run = |c: &Corpus| replay::run(c, &c.cases[&scenario], &mut Coverage::default());
    run(&c);
    change(c.cases.get_mut(target).unwrap());
    assert!(catch_unwind(|| run(&c)).is_err(), "accepted mutation to {target}");
}
#[test]
fn replacement_readers_cannot_change_the_prior_or_release_evidence() {
    reject("reduce-update", "approval/replace-update", |v| {
        v["input"]["proposed"]["proposal"]["lookup"] = Value::Null;
    });
    reject("delete-first-crash", "steps/deleted-prior", |v| {
        v["expect"]["ok"]["current"] = "zyxwvutsrqponmlk".into();
    });
    reject("retained-copy", "steps/retain-evidence", |v| {
        v["expect"]["ok"]["reference"] = Value::Null;
    });
}

#[test]
fn readers_cannot_substitute_another_snapshot_or_journal() {
    reject("pinned-reader", "wire/read-during", |v| {
        v["expect"]["ok"]["body"]["dirty"]["generation"] = 0.into();
    });
    reject("cleanup-crash", "steps/gc-replay", |v| {
        v["expect"]["ok"]["remaining"] = 1.into();
    });
    reject("concurrent-journal", "steps/read-merged-root", |v| {
        v["expect"]["ok"] = Value::Null;
    });
    reject("partial-deployment", "steps/resume-header", |v| {
        v["expect"]["ok"]["obligations_root"] = Value::Null;
    });
}

#[test]
fn reused_key_resolves_only_to_the_new_claim() {
    reject("redeploy-after-abort", "steps/reuse-key", |v| {
        v["expect"]["ok"]["id"] = "00000000000000000000000000000006".into();
    });
    reject("redeploy-after-abort", "wire/fresh-reserve", |v| {
        v["expect"]["ok"]["body"]["declaration"]["key"]["type"] = "Cloudflare.Bucket".into();
    });
}

#[test]
fn ordinary_approval_survives_takeover() {
    reject("verification-crash", "steps/discover-verification-crash", |v| {
        v["expect"]["ok"]["resolution"] = Value::Null
    });
    reject("verification-crash", "wire/recover-prepared", |v| {
        v["expect"]["ok"]["body"]["resolution_root"] = Value::Null
    });
}

#[test]
fn every_recovery_page_and_record_is_required() {
    reject("partial-deployment", "steps/discover-partial-deployment", |v| {
        v["expect"]["ok"]["pages"]["journal"].as_array_mut().unwrap().pop();
    });
    reject("fresh-client-recovery", "steps/discover-fresh-client-recovery", |v| {
        v["expect"]["ok"]["intents"].as_object_mut().unwrap().clear();
    });
    reject("ownership-batch-crash", "steps/discover-ownership-batch-crash-2", |v| {
        v["expect"]["ok"]["progress"]["shadow"]["next_batch"] = 0.into();
    });
}

#[test]
fn discovery_is_not_transferable() {
    for (field, value) in [("client", json!("A")), ("writer_generation", json!(14))] {
        reject("freeze-crash", "steps/discover-freeze-crash", |v| {
            v["expect"]["ok"]["reader"][field] = value
        });
    }
    reject("freeze-crash", "", |v| {
        let s = steps(v);
        let i = pos(s, "wire/resume-plan");
        s[i]["client"] = "A".into();
    });
}

#[test]
fn same_total_does_not_authorize_reallocation() {
    reject("replay-after-takeover", "wire/changed-quote", |v| {
        v["expect"]["ok"] =
            json!({"status":200,"body":v["input"]["request"]["body"]["reservation"]});
    });
}

#[test]
fn admission_requires_the_matching_registry_receipt() {
    omit("confirmation-crash", "participants/bounds-first");
    reject("confirmation-crash", "participants/bounds-first-confirm", |v| {
        v["input"]["message"]["ack"]["plan_root"] = "0".repeat(64).into();
    });
    reject("bounds-fencing", "steps/dispatch-before-confirm", |v| {
        v["expect"] = json!({"ok":{"allowed":true}});
    });
}
fn steps(case: &mut Value) -> &mut Vec<Value> {
    case["input"]["steps"].as_array_mut().unwrap()
}
fn pos(steps: &[Value], name: &str) -> usize {
    steps.iter().position(|s| s["run"] == name).unwrap()
}
fn omit(scenario: &str, name: &str) {
    reject(scenario, "", |case| {
        let steps = steps(case);
        steps.remove(pos(steps, name));
    });
}
#[test]
fn identical_digest_cannot_cross_roles() {
    omit("decision-crash", "wire/put-first-deploy-race-affected");
}
#[test]
fn missing_upload_or_gate_receipt() {
    for name in [
        "wire/put-first-deploy-race-head",
        "participants/first-reopen",
        "participants/first-terminal",
    ] {
        omit("decision-crash", name);
    }
}
#[test]
fn lost_release_requires_confirmation() {
    omit("reduce-noop", "participants/reduce-noop-confirm");
}
#[test]
fn client_must_rediscover_inputs() {
    for name in
        ["partial-deployment", "lost-provider-outcome", "reduce-update", "replacement-create-crash"]
    {
        omit(name, &format!("steps/discover-{name}"));
    }
    omit("reduce-update", "wire/reduce-update-read-header");
    reject("reduce-update", "wire/reduce-update-read-resolution", |c| {
        c["input"]["request"]["body"]["root"] = "0".repeat(64).into()
    });
}
#[test]
fn earlier_writer_cannot_dispatch() {
    reject("fresh-client-recovery", "", |c| {
        let steps = steps(c);
        let i = pos(steps, "steps/dispatch-replacement-create");
        steps[i]["client"] = "A".into();
    });
    reject("renewal-expires", "wire/eligible-successor", |c| {
        c["expect"]["ok"]["body"]["grant"]["writer_generation"] = 14.into()
    });
}
#[test]
fn publication_clears_dirty_before_reopening() {
    reject("publication-ack-crash", "", |c| {
        let ss = steps(c);
        let obs = ss.remove(pos(ss, "steps/published-clean"));
        ss.insert(pos(ss, "participants/first-release"), obs);
    });
    reject("head-crash", "steps/read-fenced", |c| c["expect"] = json!({"ok":{}}));
}
#[test]
fn postconditions_are_derived() {
    for (k, v) in [
        ("creates", json!(2)),
        ("owner", Value::Null),
        ("receipt", Value::Null),
        ("reservations", json!(1)),
    ] {
        reject("decision-crash", "", |c| c["expect"]["ok"][k] = v);
    }
}
#[test]
fn cannot_recharge_released_id() {
    reject("release-after-reuse", "", |case| {
        let steps = steps(case);
        steps.insert(
            pos(steps, "participants/finish-release"),
            json!({"run":"participants/index-charge","client":"A"}),
        );
    });
}
#[test]
fn live_quota_not_standalone_setup() {
    for (n, k, bytes) in [
        ("opening-refusal", "free", 4096),
        ("capacity-refusal", "stage_free", 655360),
        ("partial-charge-refused", "index_free", 65536),
    ] {
        reject(n, "", |c| {
            c["input"]["initial"][k] = bytes.into();
            c["expect"]["ok"]["free_bytes"][k] = bytes.into();
        });
    }
}
#[test]
fn reserved_total_is_not_admission() {
    omit("decision-crash", "participants/bounds-first-confirm");
    reject("frozen-plan-underquote", "wire/reserve-short-cache", |c| {
        let q = &mut c["input"]["request"]["body"]["bounds"]["index"];
        q["cache"] = 2048.into();
        q["shadow"] = 30720.into();
    });
}
#[test]
fn quote_and_finality_are_semantic() {
    let c = load(8);
    let mut quote = c.cases["capacity/index-one-short"].clone();
    quote["input"]["available"] = (num(&quote["input"]["available"]) + 1).into();
    let mut proof = c.cases["approval/weak-absence"].clone();
    proof["expect"] = json!({"ok":"retry"});
    for case in [proof, quote, json!({"check":"unknown"})] {
        assert!(catch_unwind(|| classify(&c, &case, &mut Coverage::default())).is_err());
    }
}
