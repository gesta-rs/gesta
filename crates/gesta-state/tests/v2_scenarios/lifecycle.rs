use super::{participants::action, *};

impl Schedule {
    pub(super) fn before_outage(&mut self, step: &Json) {
        // Queue the authenticated requests while the registry is reachable.
        // Deliver only the stage half when the registry goes offline.
        if step["target"] == "registry"
            && scalar::<bool>(
                &self.store.stage,
                "SELECT EXISTS(SELECT 1 FROM v2_capacity JOIN v2_operations USING(operation)
                 WHERE released=0 AND header IS NULL)",
            )
        {
            for (label, wire) in [
                ("participants/index-offline", "wire/inherit-capacity"),
                ("participants/stage-confirm-early", "wire/first-freeze"),
            ] {
                let req = self.command(&mut case(wire), &Json::Null);
                let rpc = self.store.begin(&req);
                assert_eq!(action(&rpc)["Work"]["body"]["grant"], self.grant);
                self.hold(&json!(label), rpc);
            }
        }
    }
    pub fn retire_request(&mut self, req: &Request, expected: Json) {
        let mut rpc = self.work(req);
        if action(&rpc).get("Abort").is_some() {
            let recorded = self.store.send(&rpc);
            assert_eq!(action(&recorded)["Abort"], action(&rpc)["Abort"]);
            rpc = self.store.send(&recorded);
        }
        assert_eq!(action(&rpc)["Retire"]["grant"], self.grant);
        assert!(self.retiring.replace((rpc, expected)).is_none());
    }

    fn retire(&mut self, step: &Json, msg: &Json, expected: &Json) {
        if self.retiring.is_none() {
            // After takeover recover with a new request, never reuse the old fence.
            let mut template = case("wire/abort-unused");
            let req = self
                .command(&mut template, &json!({"request_id":"ab000000000000000000000000000001"}));
            self.retire_request(&req, template["expect"]["ok"].take());
        }
        let (rpc, public) = self.retiring.take().unwrap();
        let ack = self.store.send(&rpc);
        let claim = &action(&ack)["Retired"]["claim"];
        assert_eq!(claim["resource"], msg["resource"]);
        assert_eq!(claim["operation"], msg["operation"]);
        assert_eq!(&stored(&self.store.index, "SELECT receipt FROM v2_unused_claims"), claim);
        let gone = scalar::<bool>(&self.store.index, "SELECT NOT EXISTS(SELECT 1 FROM v2_claims)");
        assert_eq!(
            json!({"operation":claim["operation"],"released":gone,"retired":claim["resource"]}),
            expected["ok"]
        );
        if step["drop_reply"] == true {
            let h = stored(&self.store.stage, "SELECT header FROM v2_operations");
            assert_eq!(h["phase"], public["body"]["phase"]);
            assert_eq!(h["operation"], public["body"]["operation"]);
        } else {
            check(&self.store.send(&ack), &public);
        }
    }

    pub fn lifecycle(&mut self, path: &str, step: &Json, fixture: &Json) {
        let msg = &fixture["input"]["message"];
        let kind = fixture["input"]["action"].as_str().unwrap();
        let expected = &fixture["expect"];
        if step["authority"] != "original" {
            assert_eq!(self.holder, step["client"]);
        }
        let stage = &self.store.stage;
        let index = &self.store.index;
        match kind {
            "retire_reservation" => self.retire(step, msg, expected),
            "extend_eligibility" => {
                let rpc = self.store.begin(&self.command(&mut case("wire/renew"), step));
                assert_eq!(action(&rpc)["ExtendLease"]["eligible"], expected["ok"]);
                assert_eq!(
                    scalar::<i64>(index, "SELECT deadline FROM v2_writers"),
                    msg["expires_ms"]
                );
                self.renewal = Some(rpc);
            }
            "extend_lease" => {
                let rpc = self.renewal.as_ref().unwrap();
                assert_eq!(action(rpc)["ExtendLease"]["eligible"], msg["eligible"]);
                let reply = if self.offline.as_deref() == Some("stage") {
                    gesta_state::v2::unavailable()
                } else {
                    self.store.send(rpc)
                };
                if let Some(err) = expected.get("error") {
                    assert_eq!(
                        reply,
                        Response::json(
                            if err == "authority_unavailable" { 503 } else { 409 },
                            expected
                        )
                    );
                } else {
                    assert_eq!(action(&reply)["Confirm"]["grant"], expected["ok"]);
                    let confirmed = self.store.send(&reply);
                    self.grant =
                        check(&confirmed, &case("wire/renew")["expect"]["ok"])["grant"].take();
                }
            }
            "charge_capacity" => {
                let rpc = if path == "participants/late-charge" {
                    self.charge.take().unwrap()
                } else if path == "participants/index-offline" {
                    self.store.send(&self.delayed.remove(path).unwrap())
                } else {
                    let req = self.command(&mut case("wire/inherit-capacity"), step);
                    self.work(&req)
                };
                let charge = &action(&rpc)["Capacity"]["message"]["Charge"];
                assert_eq!(charge["operation"], msg["charge"]["operation"]);
                assert_eq!(charge["quote"]["bounds"]["index"], msg["index"]);
                let reply = if self.offline.as_deref() == Some("registry") {
                    gesta_state::v2::unavailable()
                } else {
                    self.store.send(&rpc)
                };
                if let Some(err) = expected.get("error") {
                    let status = match err.as_str().unwrap() {
                        "capacity" => 507,
                        "authority_unavailable" => 503,
                        _ => 409,
                    };
                    assert_eq!(reply, Response::json(status, expected));
                    return;
                }
                assert_eq!(&action(&reply)["Capacity"]["message"]["Confirm"], charge);
                assert_eq!(stored(index, "SELECT quote FROM v2_capacity"), charge["quote"]);
                self.store.charge(&expected["ok"], false);
                if step["drop_reply"] != true {
                    self.next = Some(reply);
                }
                self.charge = Some(rpc);
            }
            "confirm_capacity" => {
                if path == "participants/stage-confirm-early" {
                    assert_eq!(self.offline.as_deref(), Some("registry"));
                    assert!(self.next.is_none());
                    assert_eq!(msg["grant"], self.grant);
                    assert_eq!(msg.get("ack"), Some(&Json::Null));
                    let freeze = self.delayed.remove(path).unwrap();
                    let args = &action(&freeze)["Work"]["body"];
                    let charge = stored(stage, "SELECT opening FROM v2_operations");
                    assert_eq!(args["operation"], charge["operation"]);
                    assert_eq!(args["capacity"], charge["requested_capacity"]);
                    let confirmation = json!({"locator":body(&freeze)["locator"],"action":{"Capacity":{"grant":self.grant,"message":{"Confirm":{"operation":charge["operation"],"quote":msg["ack"]}}}}});
                    assert_eq!(self.store.private(&confirmation), Response::json(409, expected));
                    assert_eq!(self.store.send(&freeze), Response::json(409, expected));
                    assert!(scalar::<bool>(stage, "SELECT header IS NULL FROM v2_operations"));
                    assert!(
                        stored(stage, "SELECT opening FROM v2_operations")["capacity"].is_null()
                    );
                    return;
                }
                let rpc = self.next.take().unwrap();
                let confirm = &action(&rpc)["Capacity"];
                assert_eq!(confirm["grant"], self.grant);
                assert_eq!(confirm["message"]["Confirm"]["operation"], msg["ack"]["operation"]);
                assert_eq!(
                    confirm["message"]["Confirm"]["quote"],
                    stored(stage, "SELECT quote FROM v2_capacity WHERE released=0")
                );
                self.store.charge(&msg["ack"], false);
                check(&self.store.send(&rpc), &case("wire/inherit-capacity")["expect"]["ok"]);
                self.store.charge(&expected["ok"], true);
            }
            "release_capacity" | "finish_capacity_release" => {
                let finishing = kind == "finish_capacity_release";
                let rpc = if finishing {
                    self.next.take().unwrap()
                } else {
                    let token = self.grant["token"].as_u64().unwrap();
                    self.work(&self.command(
                        &mut case("wire/abort-release"),
                        &json!({"request_id":format!("fb{token:030x}")}),
                    ))
                };
                let release = &action(&rpc)["ReleaseCapacity"];
                assert_eq!(release["grant"], self.grant);
                let input = if finishing { &msg["ack"] } else { msg };
                for key in ["operation", "id"] {
                    assert_eq!(release["release"][key], input[key]);
                }
                assert_eq!(release["grant"]["stage"], input["stage"]);
                if let Some(label) = step.get("hold") {
                    self.hold(label, rpc.clone());
                    if finishing {
                        self.next = Some(rpc);
                    }
                    return;
                }
                let reply = self.store.send(&rpc);
                for (label, held) in &self.delayed {
                    if held == &rpc {
                        self.delivered.insert(label.clone(), reply.clone());
                    }
                }
                let ack = &expected["ok"];
                for key in ["operation", "id", "stage"] {
                    assert_eq!(input[key], ack[key]);
                }
                if finishing {
                    check(&reply, &case("wire/abort-release")["expect"]["ok"]);
                    assert_eq!(
                        stored(stage, "SELECT header FROM v2_operations")["phase"],
                        ack["phase"]
                    );
                    assert_eq!(scalar::<i64>(stage, "SELECT released FROM v2_capacity"), 1);
                } else {
                    assert_eq!(&action(&reply)["ReleaseCapacity"], release);
                    assert_eq!(
                        scalar::<bool>(
                            index,
                            "SELECT EXISTS(SELECT 1 FROM v2_capacity WHERE released=1 UNION ALL SELECT 1 FROM v2_capacity_void)"
                        ),
                        ack["phase"] == "index_released"
                    );
                    if step["drop_reply"] != true {
                        self.next = Some(reply);
                    }
                }
            }
            _ => unreachable!(),
        }
    }
}

impl Store {
    pub fn charge(&self, expected: &Json, ready: bool) {
        let db = if ready { &self.stage } else { &self.index };
        let mut charge =
            stored(db, "SELECT quote FROM v2_capacity WHERE released=0")["reservation"].take();
        charge.as_object_mut().unwrap().remove("emergency_bytes");
        charge["stage"] =
            json!(scalar::<String>(db, "SELECT stage FROM v2_capacity WHERE released=0"));
        charge["operation"] =
            json!(scalar::<String>(db, "SELECT operation FROM v2_capacity WHERE released=0"));
        charge["phase"] = if ready {
            stored(db, "SELECT header FROM v2_operations")["phase"].take()
        } else {
            json!("both_charged")
        };
        assert_eq!(&charge, expected);
    }
}
