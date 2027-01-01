//! Private v9 actions are not HTTP routes. Stop at the corresponding committed
//! continuation and compare its acknowledgement before delivering the next hop.
use super::*;

pub(super) fn action(rpc: &Response) -> Json {
    assert_eq!(rpc.status, 202, "{:?}", body(rpc));
    body(rpc)["action"].take()
}

impl Schedule {
    pub(super) fn work(&self, req: &Request) -> Response {
        let rpc = self.store.begin(req);
        assert_eq!(action(&rpc)["Work"]["body"]["grant"], self.grant);
        self.store.send(&rpc)
    }
    pub fn choose(&self, req: &Request) -> Response {
        let rpc = self.work(req);
        let choose = &action(&rpc)["Publication"];
        assert_eq!(choose["grant"], self.grant);
        let requested: Json = serde_json::from_slice(&req.body).unwrap();
        let manifest = &choose["step"]["Choose"]["manifest"];
        assert_eq!(
            gesta_state::v2::objects::digest(&serde_json::to_vec(manifest).unwrap()),
            requested["manifest"]
        );
        rpc
    }
    fn start(&self, kind: &str, message: &Json) -> Response {
        match kind {
            "admit_bounds" | "confirm_bounds" => {
                let mut admit = case("wire/admit-plan");
                let summary =
                    if kind == "confirm_bounds" { &message["ack"] } else { &message["summary"] };
                for key in ["operation", "capacity", "plan_root"] {
                    admit["input"]["request"]["body"][key] = summary[key].clone();
                }
                let token = self.grant["token"].as_u64().unwrap();
                let mut rpc=self.work(&self.command(&mut admit,&json!({"request_id":format!("fa{token:014x}{}",&summary["operation"].as_str().unwrap()[16..])})));
                if kind == "confirm_bounds" && rpc.status == 202 {
                    rpc = self.store.send(&rpc);
                    assert_eq!(
                        action(&rpc)["Capacity"]["message"]["ConfirmBounds"]["summary"]["plan_root"],
                        summary["plan_root"]
                    );
                }
                rpc
            }
            "install" => {
                // Resume is the public bridge to the private install, not a scheduled
                // wire retry. A successor presents a different grant and request id.
                let generation = self.grant["writer_generation"].as_u64().unwrap();
                let mut resume = case("wire/first-resume");
                for key in ["operation", "manifest"] {
                    resume["input"]["request"]["body"][key] = message["decision"][key].clone();
                }
                let operation = message["decision"]["operation"].as_str().unwrap();
                let req = self.command(
                    &mut resume,
                    &json!({"request_id":format!("ff{generation:014x}{}",&operation[16..])}),
                );
                let choose = self.choose(&req);
                self.store.send(&choose)
            }
            "bind" => {
                let mut input = case(if message["holder"] == "runner" {
                    "wire/initial-lease"
                } else {
                    "wire/takeover"
                })["input"]["request"]
                    .take();
                input["body"]["holder"] = message["holder"].clone();
                self.store.begin(&request(&input))
            }
            _ => panic!("missing continuation for {kind}"),
        }
    }

    pub fn participant(&mut self, path: &str, step: &Json) {
        let fixture = case(path);
        let input = &fixture["input"];
        let kind = input["action"].as_str().unwrap();
        let msg = &input["message"];
        let expected = &fixture["expect"]["ok"];
        if matches!(kind, "release_instance" | "confirm_instance_release") {
            self.release_copy(step, &fixture);
            return;
        }
        if matches!(
            kind,
            "extend_eligibility"
                | "extend_lease"
                | "retire_reservation"
                | "charge_capacity"
                | "confirm_capacity"
                | "release_capacity"
                | "finish_capacity_release"
        ) {
            self.lifecycle(path, step, &fixture);
            return;
        }
        if path == "participants/bounds-wrong-plan" {
            let original = self.next.as_ref().unwrap();
            let mut wrong = body(original);
            let mut ack = msg["ack"].clone();
            assert_eq!(ack.as_object_mut().unwrap().remove("admitted"), Some(json!(true)));
            wrong["action"]["Capacity"]["message"]["ConfirmBounds"]["summary"] = ack;
            let reply = self.store.private(&wrong);
            assert_eq!(reply, Response::json(409, &fixture["expect"]));
            assert_eq!(
                stored(&self.store.stage, "SELECT header FROM v2_operations")["phase"],
                "frozen"
            );
            return;
        }
        if path == "participants/bounds-before-accept" {
            assert!(self.next.is_none());
            assert_eq!(msg["grant"], self.grant);
            let mut summary = msg["ack"].clone();
            assert_eq!(summary.as_object_mut().unwrap().remove("admitted"), Some(json!(true)));
            let admit = self.start("admit_bounds", &json!({"summary":summary}));
            assert_eq!(action(&admit)["Capacity"]["message"], json!({"Admit":summary}));
            let receipt =
                scalar::<Option<Vec<u8>>>(&self.store.index, "SELECT summary FROM v2_capacity")
                    .map(|bytes| gesta_state::v2::objects::digest(&bytes));
            let locator: String = scalar(&self.store.index, "SELECT locator FROM v2_bindings");
            let confirmation = json!({"locator":locator,"action":{"Capacity":{"grant":self.grant,"message":{"ConfirmBounds":{"summary":summary,"receipt":receipt}}}}});
            assert_eq!(self.store.private(&confirmation), Response::json(409, &fixture["expect"]));
            let req = self.command(&mut case("wire/reserve-owner"), step);
            assert_eq!(
                self.store.serve(&req),
                Response::json(409, &json!({"error":"bounds_pending"}))
            );
            assert!(scalar::<bool>(&self.store.index, "SELECT summary IS NULL FROM v2_capacity"));
            assert_eq!(
                stored(&self.store.stage, "SELECT header FROM v2_operations")["phase"],
                "frozen"
            );
            return;
        }
        if matches!(
            path,
            "participants/early-flip" | "participants/batch-conflict" | "participants/batch-replay"
        ) {
            // A retry uses the successor's authority, never the original grant.
            let before = stored(&self.store.index, "SELECT state FROM v2_owner_transfers");
            assert_eq!(msg["manifest"], before["manifest"]);
            let private = if kind == "publish_owners" {
                json!({"Flip":msg["expected_batches"]})
            } else {
                let mut batch = msg.clone();
                batch["grant"] = self.grant.clone();
                json!({"Batch":batch})
            };
            let reply =
                self.store.publication_fixture(&self.grant, &msg["operation"], private, None);
            assert_eq!(stored(&self.store.index, "SELECT state FROM v2_owner_transfers"), before);
            if let Some(error) = fixture["expect"].get("error") {
                assert_eq!(reply, Response::json(409, &json!({"error":error})));
            } else {
                let cursor =
                    stored(&self.store.index, "SELECT reply FROM v2_owner_replies WHERE step='0'");
                assert_eq!(&cursor, expected);
                let fetch = &action(&reply)["Publication"]["step"]["Fetch"];
                assert_eq!(fetch["next_batch"], cursor["next_batch"]);
                self.next = Some(self.store.send(&reply));
            }
            return;
        }
        if path == "participants/early-promotion" {
            self.early_promotion(&fixture);
            return;
        }
        let rpc = if let Some(rpc) = self.next.take() {
            rpc
        } else if let Some(rpc) = self.delayed.remove(path) {
            if let Some(label) = step.get("hold") {
                self.hold(label, rpc);
                return;
            }
            rpc
        } else if let Some((prior, rpc)) = self.duplicate.take() {
            assert_eq!(prior, path);
            rpc
        } else {
            self.start(kind, msg)
        };
        if kind == "confirm_bounds" && rpc.status == 200 {
            // A committed confirmation resumes directly from the stage receipt.
            assert_eq!(&body(&rpc), expected);
            return;
        }
        assert_eq!(body(&rpc)["locator"].is_string(), input["to"] == "stage");
        let incoming = action(&rpc);
        if kind == "confirm_bounds" {
            assert_eq!(incoming["Capacity"]["grant"], self.grant);
            let mut ack = incoming["Capacity"]["message"]["ConfirmBounds"]["summary"].clone();
            assert!(ack.is_object());
            ack["admitted"] = json!(true);
            assert_eq!(ack, msg["ack"]);
        }
        let publication = &incoming["Publication"];
        let arg = &publication["step"];
        if !publication.is_null() {
            assert_eq!(publication["grant"], self.grant);
        }
        if kind == "stage_owners"
            && let Some(label) = step.get("hold")
        {
            self.hold(label, rpc.clone());
            self.next = Some(rpc);
            return;
        }
        let reply = self.store.send(&rpc);
        if let Some(error) = fixture["expect"].get("error") {
            assert_eq!(reply, Response::json(409, &json!({"error":error})));
            return;
        }
        let next = if reply.status == 202 { action(&reply) } else { Json::Null };
        let out = &next["Publication"]["step"];
        let actual = match kind {
            "bind" => {
                assert_eq!(&incoming["Bind"], msg);
                let admit = &next["Admit"];
                let mut binding = admit["fence"].clone();
                binding["head"] = admit["snapshot"]["head"].clone();
                binding["pending"] = admit["snapshot"]["pending"].clone();
                binding["token"] = admit["token"].clone();
                let lease = stored(&self.store.stage, "SELECT lease FROM v2_writers");
                binding["mode"] = json!(lease["phase"].as_str().unwrap().to_lowercase());
                binding
            }
            "admit" => {
                assert_eq!(incoming["Admit"]["token"], msg["token"]);
                next["Activate"]["grant"].clone()
            }
            "activate" => {
                assert_eq!(&incoming["Activate"]["grant"], msg);
                next["Confirm"]["grant"].clone()
            }
            "admit_bounds" => {
                assert_eq!(incoming["Capacity"]["message"]["Admit"], msg["summary"]);
                let confirmation = &next["Capacity"]["message"]["ConfirmBounds"];
                let stored: Vec<u8> =
                    scalar(&self.store.index, "SELECT summary FROM v2_capacity WHERE released=0");
                assert_eq!(confirmation["receipt"], gesta_state::v2::objects::digest(&stored));
                let mut ack = confirmation["summary"].clone();
                ack["admitted"] = json!(true);
                ack
            }
            "confirm_bounds" => {
                assert_eq!(reply.status, 200);
                body(&reply)
            }
            "arbitrate" if msg["choice"] == "abort" => {
                assert_eq!(incoming["Abort"], next["Abort"]);
                assert_eq!(incoming["Abort"]["grant"], self.grant);
                let committed = stored(&self.store.index, "SELECT proof FROM v2_abort_choices");
                assert_eq!(committed, next["Abort"]["proof"]);
                assert!(scalar::<bool>(
                    &self.store.index,
                    "SELECT NOT EXISTS(SELECT 1 FROM v2_decisions)"
                ));
                json!({"operation":committed["operation"],"phase":"aborting"})
            }
            "record_abort" => {
                assert_eq!(incoming["Abort"]["operation"], msg["receipt"]["operation"]);
                assert_eq!(incoming["Abort"]["grant"], msg["grant"]);
                assert_eq!(reply.status, 200);
                let recorded = body(&reply);
                assert_eq!(recorded, msg["receipt"]);
                let header = stored(&self.store.stage, "SELECT header FROM v2_operations");
                assert_eq!(header["operation"], recorded["operation"]);
                assert_eq!(header["phase"], recorded["phase"]);
                recorded
            }
            "arbitrate" => {
                assert_eq!(arg["Choose"]["resume"], false);
                assert_eq!(reply.status, 200);
                assert_eq!(
                    stored(&self.store.index, "SELECT manifest FROM v2_decisions"),
                    arg["Choose"]["manifest"]
                );
                assert!(scalar::<bool>(
                    &self.store.index,
                    "SELECT NOT EXISTS(SELECT 1 FROM v2_abort_choices)"
                ));
                body(&reply)
            }
            "install" => {
                assert_eq!(arg["Install"], msg["decision"]);
                out["Begin"].clone()
            }
            "begin_ownership" => {
                assert_eq!(arg["Begin"], msg["ack"]);
                let mut cursor = out["Fetch"].clone();
                assert_eq!(cursor["page"], msg["manifest"]["delta_root"]);
                for key in ["page", "ownership_epoch", "receipt"] {
                    cursor.as_object_mut().unwrap().remove(key);
                }
                cursor
            }
            "stage_owners" => {
                let mut batch = msg.clone();
                batch["grant"] = self.grant.clone();
                assert_eq!(arg["Batch"], batch);
                let bytes: Vec<u8> = self
                    .store
                    .index
                    .0
                    .query_row(
                        "SELECT reply FROM v2_owner_replies WHERE operation=?1 AND step=?2",
                        rusqlite::params![
                            msg["operation"].as_str().unwrap(),
                            msg["index"].to_string()
                        ],
                        |r| r.get(0),
                    )
                    .unwrap();
                let saved: Json = serde_json::from_slice(&bytes).unwrap();
                if saved["complete"] == true {
                    assert_eq!(out["Flip"], saved["next_batch"]);
                } else {
                    assert_eq!(out["Fetch"]["next_batch"], saved["next_batch"]);
                }
                saved
            }
            "publish_owners" => {
                assert_eq!(arg["Flip"], msg["expected_batches"]);
                out["Publish"]["ack"].clone()
            }
            "publish" => {
                assert_eq!(arg["Publish"]["ack"], msg["ack"]);
                assert_eq!(arg["Publish"]["sequence"], msg["gate_sequence"]);
                out["Reopen"].clone()
            }
            "open_gate" => {
                assert_eq!(arg["Reopen"], msg["ack"]);
                out["Finish"].clone()
            }
            "finish_publication" => {
                assert_eq!(arg["Finish"], msg["gate"]);
                if reply.status == 202 {
                    next["Promote"]["receipt"].clone()
                } else {
                    assert_eq!(reply.status, 200);
                    body(&reply)
                }
            }
            "promote" => {
                assert_eq!(incoming["Promote"]["receipt"], msg["receipt"]);
                assert_eq!(incoming["Promote"]["grant"], self.grant);
                next["Activate"]["grant"].clone()
            }
            _ => panic!("unmapped participant {kind}"),
        };
        assert_eq!(&actual, expected, "{path}");
        if let Some(label) = step.get("hold") {
            assert_eq!(label, "confirm");
            self.hold(label, reply);
        } else if step["drop_reply"] == true {
            // Retain only the original network request, never its lost acknowledgement.
            self.duplicate = Some((path.into(), rpc));
        } else if path.ends_with("-promote-stage") {
            let confirmed = self.store.send(&reply);
            let receipt = &incoming["Activate"]["receipt"];
            check(&confirmed, &json!({"status":200,"body":receipt}));
            self.grant = actual;
        } else if out.get("Fetch").is_some() {
            let mut page = self.store.send(&reply);
            if let Some(root) = action(&page)["Publication"]["step"].get("Expand") {
                assert_eq!(root, &msg["root_page"]);
                let fetch = self.store.send(&page);
                assert_eq!(
                    action(&fetch)["Publication"]["step"]["Fetch"]["page"],
                    root["children"][0]["page"]
                );
                page = self.store.send(&fetch);
            }
            self.next = Some(page);
        } else if reply.status == 202 && path != "participants/idle-bind" {
            self.next = Some(reply);
        }
    }
}
