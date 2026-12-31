//! Private v9 actions are not HTTP routes. Stop at the corresponding committed
//! continuation and compare its acknowledgement before delivering the next hop.
use super::*;

fn action(rpc: &Response) -> Json {
    assert_eq!(rpc.status, 202, "{:?}", body(rpc));
    body(rpc)["action"].take()
}

impl Schedule {
    fn work(&self, req: &Request) -> Response {
        let rpc = self.store.begin(req);
        assert_eq!(action(&rpc)["Work"]["body"]["grant"], self.grant);
        self.store.send(&rpc)
    }
    pub fn choose(&self, req: &Request) -> Response {
        let rpc = self.work(req);
        let choose = &action(&rpc)["Publication"];
        assert_eq!(choose["grant"], self.grant);
        assert_eq!(
            choose["step"]["Choose"]["manifest"],
            case("wire/first-prepare")["input"]["request"]["body"]["manifest"]
        );
        rpc
    }
    fn start(&self, kind: &str, message: &Json) -> Response {
        match kind {
            "admit_bounds" => self.work(&self.command(&mut case("wire/admit-plan"), &Json::Null)),
            "install" => {
                // Resume is the public bridge to the private install, not a scheduled
                // wire retry. A successor presents a different grant and request id.
                let generation = self.grant["writer_generation"].as_u64().unwrap();
                let req = self.command(
                    &mut case("wire/first-resume"),
                    &json!({"request_id":format!("ff{generation:030x}")}),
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
        if path == "participants/early-promotion" {
            // Production has no promotion RPC without a terminal receipt.
            self.boundaries.push(path.into());
            return;
        }
        let rpc = if let Some(rpc) = self.next.take() {
            rpc
        } else if let Some((prior, rpc)) = self.duplicate.take() {
            assert_eq!(prior, path);
            rpc
        } else {
            self.start(kind, msg)
        };
        assert_eq!(body(&rpc)["locator"].is_string(), input["to"] == "stage");
        let incoming = action(&rpc);
        let publication = &incoming["Publication"];
        let arg = &publication["step"];
        if !publication.is_null() {
            assert_eq!(publication["grant"], self.grant);
        }
        let reply = self.store.send(&rpc);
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
                let mut ack = next["Capacity"]["message"]["ConfirmBounds"].clone();
                // The ConfirmBounds variant encodes the positive admission bit.
                ack["admitted"] = json!(next["Capacity"]["message"].get("ConfirmBounds").is_some());
                ack
            }
            "confirm_bounds" => {
                assert_eq!(reply.status, 200);
                body(&reply)
            }
            "arbitrate" => {
                assert_eq!(arg["Choose"]["resume"], false);
                assert_eq!(reply.status, 200);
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
                let saved =
                    stored(&self.store.index, "SELECT reply FROM v2_owner_replies WHERE step='0'");
                assert_eq!(out["Flip"], saved["next_batch"]);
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
        } else if path == "participants/first-promote-stage" {
            let confirmed = self.store.send(&reply);
            check(&confirmed, &case("wire/first-resume")["expect"]["ok"]);
            self.grant = actual;
        } else if kind == "begin_ownership" {
            self.next = Some(self.store.send(&reply)); // Stage fetches the committed leaf.
        } else if reply.status == 202 && path != "participants/idle-bind" {
            self.next = Some(reply);
        }
    }
}
