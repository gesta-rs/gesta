use super::{participants::action, *};
use gesta_state::v2::objects::digest;

impl Schedule {
    pub(super) fn check_dispatch_frozen(&mut self, checkpoint: &Json) {
        let dispatch: String = scalar(
            &self.store.stage,
            "SELECT dispatch FROM v2_dispatches JOIN v2_operations USING(operation)",
        );
        self.authorize(&json!({
            "input":{
                "operation":checkpoint["operation"], "dispatch":dispatch,
                "dirty_generation":checkpoint["dirty"]["generation"],
                "version":case("steps/dispatch-create")["input"]["version"]
            },
            "expect":{"error":"invalid_phase"}
        }));
    }

    fn check_frozen(&mut self, checkpoint: &Json) {
        self.check_dispatch_frozen(checkpoint);
        let mut changed = case("wire/first-checkpoint");
        let body = &mut changed["input"]["request"]["body"];
        body["operation"] = checkpoint["operation"].clone();
        body["expected_journal"] = checkpoint["journal_root"].clone();
        body["checkpoint"] = checkpoint.clone();
        body["checkpoint"]["result"] = if checkpoint["result"] == "maintenance" {
            json!("success")
        } else {
            json!("maintenance")
        };
        let req =
            self.command(&mut changed, &json!({"request_id":"fa000000000000000000000000000002"}));
        assert_eq!(
            self.store.serve(&req),
            Response::json(409, &json!({"error":"checkpoint_conflict"}))
        );
    }

    pub(super) fn freeze_choice(&mut self, path: &str, fixture: &Json) {
        let (wire, participant) = match path {
            "steps/first-freeze-decision" => ("wire/first-decide", "participants/first-arbitrate"),
            "steps/retain-freeze-decision" => {
                ("wire/retain-decide", "participants/retain-arbitrate")
            }
            "steps/freeze-no-effect" => {
                ("wire/retain-abort", "participants/retain-arbitrate-abort")
            }
            _ => unreachable!(),
        };
        let input = &fixture["input"];
        let op = input["operation"].as_str().unwrap();
        let req = self.command(&mut case(wire), &Json::Null);
        let abort = input["choice"] == "abort";
        let rpc = if abort { self.work(&req) } else { self.choose(&req) };
        let incoming = action(&rpc);
        let message = &incoming[if abort { "Abort" } else { "Publication" }];
        assert_eq!(message["grant"], self.grant);
        assert_eq!(message["operation"], op);

        // The continuation and the recoverable cursor must name the same
        // candidate. The cursor carries the verifier's final phase and hashes.
        let publication = self.recover(op, "publication", json!({"manifest":input["manifest"]}));
        let manifest = &publication["manifest"];
        let checkpoint = &publication["checkpoint"];
        let mut proof = publication["cursor"].clone();
        assert_eq!(proof["manifest"], input["manifest"]);
        assert_eq!(proof["checkpoint"], digest(&serde_json::to_vec(checkpoint).unwrap()));
        assert_eq!(proof["phase"], "verified");
        self.check_frozen(checkpoint);
        proof["admission"] = json!("closed");
        let coordinates =
            ["stage", "membership_generation", "ownership_epoch", "predecessor_head", "revision"];
        for field in coordinates {
            proof[field] = manifest[field].clone();
        }
        if abort {
            let absence = &message["proof"];
            assert_eq!(absence["applied"], false);
            assert_eq!(absence["admission"], proof["admission"]);
            assert_eq!(absence["unresolved"], 0);
            assert_eq!(absence["operation"], op);
            for field in coordinates {
                assert_eq!(absence[field], proof[field]);
            }
            for field in ["manifest", "checkpoint", "inventory"] {
                assert_eq!(absence["candidate"][field], proof[field]);
            }
            assert_eq!(absence["journal_root"], checkpoint["journal_root"]);
            proof["effects"] = json!("none");
            proof["journal_root"] = absence["journal_root"].clone();
            proof["unresolved"] = json!(self.store.stage.0.query_row(
                "SELECT count(*) FROM v2_journal WHERE operation=?1 AND
                 (unresolved_by IS NOT NULL OR json_extract(entry,'$.outcome') IN ('pending','unknown'))",
                [op], |r| r.get::<_, i64>(0),
            ).unwrap());
        } else {
            assert_eq!(message["step"]["Choose"]["resume"], false);
            assert_eq!(&message["step"]["Choose"]["manifest"], manifest);
        }
        assert_eq!(proof, fixture["expect"]["ok"]);
        assert_eq!(
            json!({"choice":input["choice"],"proof":proof,"grant":message["grant"]}),
            case(participant)["input"]["message"]
        );
        self.hold(&json!(participant), rpc);
    }

    pub(super) fn early_promotion(&self, fixture: &Json) {
        let index = &self.store.index;
        let before = &fixture["input"]["before"];
        assert_eq!(self.grant, fixture["input"]["message"]["grant"]);
        assert_eq!(self.grant, before["active"]);
        // Present the identity of the committed decision. It has the right
        // coordinates, but neither participant has a terminal receipt yet.
        let manifest = stored(index, "SELECT manifest FROM v2_decisions WHERE opened IS NULL");
        let receipt = json!({
            "manifest":digest(&serde_json::to_vec(&manifest).unwrap()),
            "stage":manifest["stage"],"operation":manifest["operation"],"revision":manifest["revision"]
        });
        let mut decision = receipt.clone();
        decision["gate_sequence"] = json!(scalar::<i64>(
            index,
            "SELECT sequence FROM v2_gates JOIN v2_decisions USING(stage,sequence)
             WHERE closed_by=operation AND opened IS NULL"
        ));
        decision["phase"] = json!("decided");
        assert_eq!(decision, before["decision"]);
        let reply = self.store.private(&json!({"locator":null,"action":{"Promote":{
            "grant":self.grant,"receipt":receipt,"local_head":null
        }}}));
        assert_eq!(reply, Response::json(409, &fixture["expect"]));
        for db in [index, &self.store.stage] {
            assert_eq!(schedules::active(db), self.grant);
            assert!(scalar::<bool>(db, "SELECT receipt IS NULL FROM v2_writer_work"));
        }
    }
}
