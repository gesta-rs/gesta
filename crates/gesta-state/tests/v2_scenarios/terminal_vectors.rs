use super::*;

const CASES: [(&str, &str); 8] = [
    ("first", "decision-crash"),
    ("cleanup", "ordinary-cleanup"),
    ("replacement", "replacement-before-create"),
    ("delete", "delete-last"),
    ("retain", "retained-copy"),
    ("local", "local-only"),
    ("partial", "partial-deployment"),
    ("shared", "pinned-reader"),
];

fn before_publication(name: &str, scenario: &str) -> Schedule {
    if name == "local" {
        return prefix(scenario, "wire/local-swap");
    }
    let decide = format!("wire/{name}-decide");
    let schedule = if matches!(name, "replacement" | "partial") {
        // Keep the original writer through the provider work. The standalone
        // inputs take over only after the registry has decided.
        let mut fixture = case(&format!("scenarios/{scenario}"));
        let input = &mut fixture["input"];
        let mut steps = input["steps"].take();
        let steps = steps.as_array_mut().unwrap();
        let crash = steps.iter().position(|s| s["fault"] == "restart").unwrap();
        let resume = if name == "partial" {
            let obligations =
                steps.iter().position(|s| s["run"] == "wire/recovery-obligations").unwrap();
            let observe = steps.iter().position(|s| s["provider"] == "observe").unwrap();
            steps.drain(obligations + 1..observe);
            obligations
        } else {
            steps.iter().position(|s| s["run"] == "steps/dispatch-replacement-create").unwrap()
        };
        steps.drain(crash..resume);
        let stop = steps.iter().position(|s| s["run"] == decide).unwrap();
        replay(scenario, &input["initial"], &steps[..stop])
    } else {
        prefix(scenario, &decide)
    };
    let decision = case(&decide);
    let reply = schedule.store.serve(&request(&decision["input"]["request"]));
    let actual = check(&reply, &decision["expect"]["ok"]);
    assert_eq!(actual, case(&format!("wire/{name}-resume"))["input"]["before"]["decision"]);
    schedule
}

#[test]
fn completed_reads_durable_receipt() {
    for (name, scenario) in CASES {
        let mut schedule = before_publication(name, scenario);
        let completed = case(&format!("wire/{name}-completed"));
        let before = &completed["input"]["before"];
        schedule.store.now = before["now_ms"].as_u64().unwrap();
        if name == "local" {
            schedule.wire("wire/local-swap", &Json::Null);
        } else {
            schedule.wire(&format!("wire/{name}-resume"), &Json::Null);
        }
        let store = &schedule.store;
        assert_eq!(schedules::active(&store.stage), before["active"]);
        assert_eq!(stored(&store.stage, "SELECT receipt FROM v2_results"), before["receipt"]);
        check(&store.serve(&request(&completed["input"]["request"])), &completed["expect"]["ok"]);
        if name != "local" {
            let lookup = case(&format!("steps/{name}-receipt"));
            let operation = lookup["input"]["operation"].as_str().unwrap();
            let stage = before["active"]["stage"].as_str().unwrap();
            let req =
                Request::new(Method::Get, format!("/v2/stages/{stage}/operations/{operation}"))
                    .header("authorization", "Bearer test")
                    .header(PROTOCOL_HEADER, "2");
            let reply = store.serve(&req);
            assert_eq!(reply.status, 200);
            assert_eq!(body(&reply)["receipt"], lookup["expect"]["ok"]);
        }
    }
}

fn resume_with_promotion(store: &Store, name: &str, req: &Request) -> Response {
    let mut rpc = store.begin(req);
    loop {
        let action = participants::action(&rpc);
        if let Some(message) = action.get("Promote") {
            let promote = case(&format!("participants/{name}-promote"));
            assert_eq!(message["grant"], promote["input"]["message"]["grant"]);
            assert_eq!(message["receipt"], promote["input"]["message"]["receipt"]);
            assert!(message["local_head"].is_null());
            let activate = store.send(&rpc);
            let grant = &participants::action(&activate)["Activate"]["grant"];
            assert_eq!(grant, &promote["expect"]["ok"]);
            let stage = case(&format!("participants/{name}-promote-stage"));
            assert_eq!(grant, &stage["input"]["message"]);
            let confirm = store.send(&activate);
            assert_eq!(participants::action(&confirm)["Confirm"]["grant"], stage["expect"]["ok"]);
            return store.send(&confirm);
        }
        rpc = store.send(&rpc);
    }
}

#[test]
fn successor_resumes_publication() {
    for (name, scenario) in CASES {
        let mut schedule = before_publication(name, scenario);
        let resume = case(&format!("wire/{name}-resume"));
        let before = &resume["input"]["before"];
        schedule.store.now = case("wire/takeover")["input"]["before"]["now_ms"].as_u64().unwrap();
        schedule.wire("wire/takeover", &json!({"client":"A"}));
        schedule.store.now = before["now_ms"].as_u64().unwrap();
        assert_eq!(schedule.grant, before["active"]);
        if name == "local" {
            let swap = schedule.command(&mut case("wire/local-swap"), &Json::Null);
            let promote = schedule.work(&swap);
            assert_eq!(participants::action(&promote)["Promote"]["receipt"], before["receipt"]);
        } else {
            assert_eq!(
                stored(&schedule.store.stage, "SELECT header FROM v2_operations"),
                before["header"]
            );
        }
        let store = &schedule.store;
        assert_eq!(
            scalar::<String>(&store.stage, "SELECT head FROM v2_writer_work"),
            before["head"]
        );
        let req = request(&resume["input"]["request"]);
        let reply = match name {
            "shared" | "cleanup" | "retain" | "delete" => resume_with_promotion(store, name, &req),
            _ => store.serve(&req),
        };
        check(&reply, &resume["expect"]["ok"]);
    }
}
