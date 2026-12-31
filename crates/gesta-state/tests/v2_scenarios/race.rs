use super::*;
use gesta_iac::{
    Resource, Stack, StageBinding,
    record::{RecordKey, transport},
    registered::Snapshot,
    registry::ReadPin,
    seal::Key,
};

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq)]
struct Queue {
    delivery_delay: u64,
}
impl Resource for Queue {
    const TYPE: &'static str = "Cloudflare.Queue";
    type Attrs = Json;
}

impl Schedule {
    pub(super) fn unadmitted(&self, path: &str, step: &Json) {
        let fixture = case(path);
        let input = &fixture["input"];
        let lease = stored(&self.store.stage, "SELECT lease FROM v2_writers");
        assert_eq!(lease["fence"]["stage"], input["stage"]);
        let mut wire = case("wire/reserve-owner");
        let payload = &mut wire["input"]["request"]["body"];
        if path == "steps/stale-client" {
            assert_ne!(self.holder, step["client"]);
            assert_eq!(lease["phase"], "Ready");
            assert_eq!(schedules::active(&self.store.stage), self.grant);
            assert_ne!(
                input["operation"],
                scalar::<String>(&self.store.stage, "SELECT pending FROM v2_writer_work")
            );
            *payload = input.clone();
            // A never received a grant. Do not use B's token even for the refusal probe.
            let req = request(&wire["input"]["request"]);
            let reply = self.store.serve(&req);
            assert_eq!(reply.status, 400);
        } else {
            assert_eq!(lease["phase"], "Bound");
            let held = participants::action(&self.delayed["confirm"]);
            let grant = &held["Confirm"]["grant"];
            assert_ne!(grant["writer_generation"], lease["fence"]["writer_generation"]);
            payload["grant"] = grant.clone();
            for key in ["stage", "resource", "operation"] {
                payload[key] = input[key].clone();
            }
            let req = request(&wire["input"]["request"]);
            let reply = self.store.serve(&req);
            assert_eq!(reply, Response::json(409, &json!({"error":"stale_writer"})));
            assert!(scalar::<bool>(
                &self.store.stage,
                "SELECT pending IS NULL AND reservations=0 FROM v2_writer_work"
            ));
        }
        assert_eq!(fixture["expect"]["error"], "not_admitted");
    }

    pub(super) fn replan(&self, fixture: &Json) {
        let input = &fixture["input"];
        let lookup = Request::new(Method::Get, "/v2/lookup")
            .query("address", input["address"].as_str().unwrap())
            .header("authorization", "Bearer test")
            .header(PROTOCOL_HEADER, "2");
        let mut resolved = body(&self.store.serve(&lookup));
        let binding: StageBinding = serde_json::from_value(resolved["binding"].take()).unwrap();
        let membership = resolved["metadata"]["membership_generation"].as_u64().unwrap();
        let mut wire = case("wire/pin-before");
        let payload = &mut wire["input"]["request"]["body"];
        payload["filter"] = json!("planning");
        payload["revision"] = Json::Null;
        let mut pinned = body(&self.store.serve(&request(&wire["input"]["request"])));
        assert_eq!(pinned.as_object_mut().unwrap().remove("filter"), Some(json!("planning")));
        let pin: ReadPin = serde_json::from_value(pinned).unwrap();
        let get = |kind: &str, id: &str| {
            let req =
                Request::new(Method::Get, format!("/v2/stages/{}/{kind}/{id}", binding.stage()))
                    .query("pin", pin.id)
                    .header("authorization", "Bearer test")
                    .header(PROTOCOL_HEADER, "2");
            let reply = self.store.serve(&req);
            assert_eq!(reply.status, 200);
            body(&reply)
        };
        let head = get("pages", &pin.head)["page"].take();
        let root = head["roots"]["resources"].as_str().unwrap();
        let page = get("pages", root)["page"].take();
        let [entry] = page["entries"].as_array().unwrap().as_slice() else {
            panic!("expected one published queue")
        };
        let id = entry["key"].as_str().unwrap();
        let version = entry["value"]["version"].as_str().unwrap();
        let mut row = get("planning/declarations", id);
        assert_eq!(row["head"], pin.head);
        assert_eq!(row["declaration"]["key"], input["resource"]);
        let rows = [(
            serde_json::from_value(row["declaration"].take()).unwrap(),
            serde_json::from_value(row["owner"].take()).unwrap(),
        )];
        let key = Key::parse("ICEiIyQlJicoKSorLC0uLzAxMjM0NTY3ODk6Ozw9Pj8").unwrap();
        let key = RecordKey::new(binding.stack(), binding.stage(), "test-1", &key).unwrap();
        let snapshot =
            Snapshot::from_pinned(&binding, membership, &pin, &head, rows, &key, |digest| {
                if digest == root {
                    return Ok(transport::canonical(&page).unwrap());
                }
                assert_eq!(digest, version);
                Ok(transport::decode(get("versions", digest)["bytes"].as_str().unwrap()).unwrap())
            })
            .unwrap();
        let mut stack = Stack::new(binding.address().clone());
        let desired = Queue { delivery_delay: 0 };
        stack.add(input["resource"]["name"].as_str().unwrap(), desired.clone());
        let plan = snapshot.declarations().plan(snapshot.pin(), &stack).unwrap();
        let mut changes = Vec::new();
        for declaration in plan.declarations() {
            let current = declaration
                .existing
                .and_then(|resource| snapshot.resource(resource))
                .map(|record| {
                    let props = record.payload().unwrap()["current"].map().unwrap()["props"]
                        .bytes()
                        .unwrap();
                    serde_json::from_slice::<Queue>(props).unwrap()
                });
            if current.as_ref() != Some(&desired) {
                changes.push(declaration.path.to_string());
            }
        }
        assert_eq!(json!({"head":pin.head,"changes":changes}), fixture["expect"]["ok"]);
        let release = case("wire/unpin-before");
        assert_eq!(release["input"]["request"]["body"]["id"], json!(pin.id));
        check(&self.store.serve(&request(&release["input"]["request"])), &release["expect"]["ok"]);
    }
}
