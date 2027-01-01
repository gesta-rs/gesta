use super::{participants::action, *};
use gesta_iac::{
    dispatch::{ResolutionMode, check_intent},
    ownership::{CleanupPolicy, Disposition},
    record::{RecordKey, Slot, Value, transport},
    seal::Key,
};

#[test]
fn another_operations_release_cannot_retire_a_copy() {
    for name in ["reduce-noop", "reduce-update"] {
        let stop = format!("participants/{name}-confirm");
        let mut schedule = prefix(name, &stop);
        let fixture = case(&format!("participants/{name}-foreign-release"));
        let input = &fixture["input"];
        let store = &schedule.store;
        assert_eq!(schedule.grant, input["before"]["active"]);
        assert_eq!(
            stored(&store.stage, "SELECT receipt FROM v2_reductions"),
            input["before"]["release"]
        );
        let mut rpc = body(schedule.next.as_ref().unwrap());
        rpc["action"]["ReleaseInstance"] = input["message"].clone();
        assert_eq!(store.private(&rpc), Response::json(409, &fixture["expect"]));
        assert_eq!(
            stored(&store.stage, "SELECT receipt FROM v2_reductions"),
            input["before"]["release"]
        );
        schedule.participant(&stop, &json!({"client":schedule.holder}));
    }
}

fn field(value: &Json) -> Value {
    match value {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(*b),
        Json::Number(n) => Value::Uint(n.as_u64().unwrap()),
        Json::String(s) => Value::Text(s.clone()),
        Json::Array(items) => Value::Array(items.iter().map(field).collect()),
        Json::Object(map) if map.len() == 1 && map.contains_key("$bytes") => {
            Value::Bytes(transport::decode(map["$bytes"].as_str().unwrap()).unwrap())
        }
        Json::Object(map) => Value::Map(map.iter().map(|(k, v)| (k.clone(), field(v))).collect()),
    }
}

impl Schedule {
    pub(super) fn approval(&mut self, path: &str, fixture: &Json) {
        let input = &fixture["input"];
        let p = &input["proposed"];
        let op = p["operation"].as_str().unwrap();
        let header = self.recover(op, "header", json!({}));
        let plan =
            self.recover(op, "plan", json!({"root":header["plan_root"],"after":null,"limit":1}));
        let entry = &plan["entries"][0];
        assert_eq!(entry["key"], p["dispatch"]);
        assert_eq!(entry["value"]["intent"], input["approved"]);
        assert_eq!(entry["value"]["resource"], p["resource"]);
        assert_eq!(entry["value"]["action"], p["maximum"]);
        let prior: String = scalar(
            &self.store.stage,
            "SELECT instance FROM v2_declarations WHERE status='published'",
        );
        assert_eq!(p["instance"], prior);
        let intent = self.recover(
            op,
            "intent",
            json!({"root":header["plan_root"],"dispatch":p["dispatch"]}),
        );
        assert_eq!(intent["entry"], *entry);
        let frame = transport::decode(intent["record"].as_str().unwrap()).unwrap();
        let stack: String = scalar(&self.store.index, "SELECT stack FROM v2_bindings");
        let key = Key::parse("ICEiIyQlJicoKSorLC0uLzAxMjM0NTY3ODk6Ozw9Pj8").unwrap();
        let bound = RecordKey::new(
            stack.parse().unwrap(),
            serde_json::from_value(header["stage"].clone()).unwrap(),
            "test-1",
            &key,
        )
        .unwrap();
        let slot = Slot::new(
            "approved_intent",
            serde_json::from_value(p["resource"].clone()).unwrap(),
            None,
        )
        .unwrap();
        let approved = bound.open(&frame, &slot).unwrap();
        let proposed = field(p);
        let mode = check_intent(&approved, proposed.map().unwrap()).unwrap();
        assert_eq!(
            mode,
            if path == "approval/replace-update" {
                ResolutionMode::Reduced
            } else {
                ResolutionMode::Satisfied
            }
        );
        assert_eq!(fixture["expect"]["ok"], true);
        let wire = if path == "approval/replace-update" {
            "wire/reduce-update-resolve"
        } else {
            "wire/reduce-noop-resolve"
        };
        let resolve = &case(wire)["input"]["request"]["body"];
        assert_eq!(resolve["plan_root"], header["plan_root"]);
        assert_eq!(resolve["resolution"]["action"], p["action"]);
        assert_eq!(resolve["resolution"]["instance"], prior);
    }
    pub(super) fn release_copy(&mut self, step: &Json, fixture: &Json) {
        let input = &fixture["input"];
        assert_eq!(step["client"], self.holder);
        let mut current = input["message"].clone();
        current["grant"] = self.grant.clone();
        let msg = &current;
        let ok = &fixture["expect"]["ok"];
        if input["action"] == "release_instance" {
            let mut call = case("wire/reduce-update-confirm-release");
            let fields = &mut call["input"]["request"]["body"];
            fields["root"] = msg["resolution_root"].clone();
            fields["instance"] = msg["instance"].clone();
            fields["operation"] = msg["operation"].clone();
            let token = self.grant["token"].as_u64().unwrap();
            let req = self.command(&mut call, &json!({"request_id":format!("ac{token:030x}")}));
            let rpc = self.work(&req);
            let mut message = action(&rpc)["ReleaseInstance"]["receipt"].take();
            assert_eq!(message.as_object_mut().unwrap().remove("state"), Some(json!("pending")));
            message["grant"] = self.grant.clone();
            assert_eq!(&message, msg);
            let reply = self.store.send(&rpc);
            let receipt = stored(&self.store.index, "SELECT receipt FROM v2_released_instances");
            assert_eq!(action(&reply)["ReleaseInstance"]["receipt"], receipt);
            assert_eq!(receipt, ok["receipt"]);
            assert_eq!(receipt["instance"], ok["released"]);
            self.check_owner(&ok["owner"]);
            assert_eq!(scalar::<i64>(&self.store.index, "SELECT count(*) FROM v2_copy_claims"), 0);
            assert_eq!(
                scalar::<i64>(
                    &self.store.stage,
                    "SELECT count(*) FROM v2_replacements WHERE confirmed=1"
                ),
                1
            );
            if step["drop_reply"] != true {
                self.next = Some(reply);
            }
        } else {
            let rpc = self.next.take().unwrap();
            assert_eq!(&action(&rpc)["ReleaseInstance"], msg);
            assert_eq!(self.store.send(&rpc), Response::json(200, &json!({"released":true})));
            assert_eq!(&stored(&self.store.stage, "SELECT receipt FROM v2_reductions"), ok);
            assert_eq!(scalar::<i64>(&self.store.stage, "SELECT count(*) FROM v2_replacements"), 0);
        }
    }
    pub(super) fn protection(&mut self, path: &str, fixture: &Json) {
        let owner = stored(
            &self.store.index,
            "SELECT claim FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)",
        );
        let input = &fixture["input"];
        if path.starts_with("registry/") {
            assert_eq!(owner["instances"][1]["id"], input["instance"]);
            let captured: CleanupPolicy =
                serde_json::from_value(input["captured"].clone()).unwrap();
            let disposition =
                captured.disposition(serde_json::from_value(input["effective"].clone()).unwrap());
            assert_eq!(json!(disposition), fixture["expect"]["ok"]);
            self.cleanup = Some(disposition);
        } else {
            assert_eq!(self.cleanup, Some(Disposition::Refuse));
            assert_eq!(fixture["expect"]["error"], "protected");
            assert_eq!(owner["resource"], input["resource"]);
            assert_eq!(owner["stage"], input["stage"]);
            assert_eq!(self.grant["stage"], input["stage"]);
            assert_eq!(
                scalar::<String>(
                    &self.store.stage,
                    "SELECT instance FROM v2_declarations WHERE status='published'"
                ),
                owner["instances"][0]["id"]
            );
            for db in [&self.store.index, &self.store.stage] {
                assert!(scalar::<bool>(
                    db,
                    "SELECT pending IS NULL AND reservations=0 FROM v2_writer_work"
                ));
            }
        }
    }
}
