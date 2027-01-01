use super::*;
use gesta_iac::{
    StageBinding,
    capacity::FrozenPlan,
    dispatch::{JournalEntry, JournalReader, Recovery, Verdict, VerifiedJournal},
    record::{JournalIndex, RecordKey, Slot, transport},
    seal::Key,
};

impl Schedule {
    fn journal_proof(
        &self,
        op: &str,
        id: &str,
        verify: impl FnOnce(&VerifiedJournal<'_>, &RecordKey<'_>),
    ) {
        let addr: String = scalar(&self.store.index, "SELECT address FROM v2_bindings");
        let lookup = Request::new(Method::Get, "/v2/lookup")
            .header("authorization", "Bearer test")
            .header(PROTOCOL_HEADER, "2")
            .query("address", addr);
        let binding: StageBinding =
            serde_json::from_value(body(&self.store.serve(&lookup))["binding"].take()).unwrap();
        let secret = Key::parse("ICEiIyQlJicoKSorLC0uLzAxMjM0NTY3ODk6Ozw9Pj8").unwrap();
        let key = RecordKey::new(binding.stack(), binding.stage(), "test-1", &secret).unwrap();
        let h = self.recover(op, "header", json!({}));
        let root = h["plan_root"].as_str().unwrap();
        let page = self.recover(op, "plan", json!({"root":root,"after":null,"limit":16}));
        assert!(page["next"].is_null());
        let bytes =
            transport::canonical(&json!({"kind":"leaf","entries":page["entries"]})).unwrap();
        let plan = FrozenPlan::verify(binding.stage(), op.parse().unwrap(), root, |digest| {
            (root == digest).then_some(bytes.as_slice())
        })
        .unwrap();
        let intent = self.recover(op, "intent", json!({"root":root,"dispatch":id}));
        let resource = &intent["entry"]["value"]["resource"];
        let mut frame = self.recover(
            op,
            "journal",
            json!({"root":h["journal_root"],"dispatch":id,"resource":resource}),
        );
        let entry: JournalEntry = serde_json::from_value(frame["entry"].take()).unwrap();
        assert_eq!(entry.dispatch.to_string(), id);
        // SQL looks up the predecessor revision from the pinned head before accepting the journal.
        let reader = JournalReader {
            binding: &binding,
            key: &key,
            plan: &plan,
            predecessor: entry.predecessor,
            reservation: serde_json::from_value(h["capacity"].clone()).unwrap(),
        };
        let bytes = |value: &Json| transport::decode(value["record"].as_str().unwrap()).unwrap();
        let journal = reader.open(&entry, &bytes(&intent), &bytes(&frame), &[]).unwrap();
        verify(&journal, &key);
    }

    pub(super) fn observed_delete(&self, step: &Json) {
        let op = self.grant["operation"].as_str().unwrap();
        self.journal_proof(op, step["dispatch_id"].as_str().unwrap(), |journal, _| {
            let target = journal.correlation().unwrap();
            assert_eq!(target.instance.to_string(), step["instance"]);
            assert_eq!(target.action, "replace_delete_first");
            assert!(!target.lookup.is_empty() && !target.scope.is_empty());
            assert_eq!(
                target.check(&target, &Recovery::<()>::Deleted).unwrap(),
                Verdict::RecordDeleted
            );
            assert!(journal.settle(&target, Recovery::Deleted).unwrap().is_some());
        });
    }

    pub(super) fn absent(&self, fixture: &Json) {
        let input = &fixture["input"];
        assert_eq!(input["proof"], "absent");
        let id = input["dispatch"].as_str().unwrap();
        self.journal_proof(input["operation"].as_str().unwrap(), id, |journal, _| {
            let target = journal.correlation().unwrap();
            assert!(self.cloud.outstanding(id, &target.instance.to_string()));
            let proof = Recovery::Inconclusive;
            assert_eq!(target.check(&target, &proof).unwrap(), Verdict::Wait);
            assert!(journal.settle(&target, proof).unwrap().is_none());
            assert_eq!(
                fixture["expect"]["error"],
                gesta_iac::dispatch::Error::Inconclusive.to_string()
            );
        });
    }

    pub(super) fn emergency(&self, fixture: &Json) {
        let input = &fixture["input"];
        let ok = &fixture["expect"]["ok"];
        assert_eq!(input["reason"], "result_limit");
        let mut wire = case("wire/record-create-unknown");
        let request = &wire["input"]["request"]["body"];
        let op = request["operation"].as_str().unwrap();
        let id = input["dispatch"].as_str().unwrap();
        assert_eq!(request["dispatch"], id);
        self.journal_proof(op, id, |journal, key| {
            let e = journal.entry();
            assert_eq!(request["expected"], e.version);
            let evidence = journal.correlation().unwrap();
            let result = self.cloud.oversized(id, &evidence.instance.to_string());
            let sealed = journal.settle(&evidence, Recovery::Applied(result)).unwrap().unwrap();
            let mut index =
                JournalIndex::new(e.stage, e.operation, e.resource, e.dispatch, e.predecessor);
            index.outcome = Some("unknown".into());
            let slot = Slot::new("journal", e.resource, Some(&index)).unwrap();
            let unknown = key.open(&sealed, &slot).unwrap();
            let capacity = unknown.payload().unwrap()["capacity"].map().unwrap();
            assert_eq!(capacity["id"].text().unwrap(), input["reservation"]);
            assert!(sealed.len() as u64 <= capacity["emergency_bytes"].uint().unwrap());
            // Each seal has a fresh nonce. Compare authenticated contents before replaying the pinned version.
            let pinned = transport::decode(request["record"].as_str().unwrap()).unwrap();
            assert!(
                unknown.payload().unwrap() == key.open(&pinned, &slot).unwrap().payload().unwrap()
            );
        });
        let req = self.command(&mut wire, &Json::Null);
        let reply = self.store.serve(&req);
        assert_eq!(reply.status, 200);
        let dirty = self.store.dirty();
        let fenced = !dirty["root"].is_null()
            && scalar::<bool>(
                &self.store.stage,
                "SELECT json_extract(entry,'$.outcome')='unknown' AND started FROM v2_journal",
            );
        assert_eq!(json!({"version":body(&reply)["version"],"fenced":fenced}), *ok);
    }
}
