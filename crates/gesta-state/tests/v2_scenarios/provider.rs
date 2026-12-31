use super::*;
use std::collections::BTreeSet;

#[derive(Default)]
pub(super) struct Cloud {
    instances: BTreeSet<String>,
    permits: BTreeMap<String, Json>,
    sends: Vec<String>,
    deferred: BTreeMap<String, (String, String)>,
    applied: BTreeMap<String, String>,
    creates: u64,
    updates: u64,
    deletes: u64,
    sequence: u64,
    oversized: Option<String>,
}
impl Cloud {
    pub fn new(initial: &Json) -> Self {
        Self {
            instances: initial["instances"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|s| s.as_str().unwrap().into())
                .collect(),
            ..Self::default()
        }
    }
    fn create(&mut self, id: &str, instance: &str) {
        assert!(self.instances.insert(instance.into()));
        assert!(self.applied.insert(id.into(), instance.into()).is_none());
        self.creates += 1;
    }
    pub fn complete(&mut self, step: &Json) {
        let (id, instance) = self.deferred.remove(step["message"].as_str().unwrap()).unwrap();
        self.create(&id, &instance);
    }
    fn observe(&self, id: &str, instance: &str, step: &Json) {
        let live = self.instances.contains(instance);
        assert_eq!(step["expect"], if live { "present" } else { "absent" });
        let effect = self.applied.get(id).map(String::as_str);
        let proof = match effect {
            Some(copy) => {
                assert_eq!(copy, instance);
                if live { "applied" } else { "deleted" }
            }
            None if self.deferred.values().any(|(d, _)| d == id) => "absent",
            None => {
                assert!(!self.sends.iter().any(|d| d == id));
                "not_applied_final"
            }
        };
        assert_eq!(step["proof"], proof);
    }
    pub(super) fn outstanding(&self, id: &str, instance: &str) -> bool {
        self.deferred.values().any(|(d, i)| d == id && i == instance)
            && !self.instances.contains(instance)
    }
    pub(super) fn oversized(&self, id: &str, instance: &str) -> Vec<u8> {
        assert_eq!(self.oversized.as_deref(), Some(id));
        assert!(self.applied.get(id).is_some_and(|copy| copy == instance));
        vec![0; gesta_iac::record::MAX_FRAME + 1]
    }
    pub fn check(&self, expected: &Json) {
        assert!(self.deferred.is_empty() && self.permits.is_empty());
        for (name, n) in
            [("creates", self.creates), ("updates", self.updates), ("deletes", self.deletes)]
        {
            if let Some(count) = expected.get(name) {
                assert_eq!(count, n, "{name}");
            }
        }
        if let Some(ids) = expected.get("dispatches") {
            assert_eq!(*ids, json!(self.sends));
        }
        if let Some(ids) = expected.get("instances").or_else(|| expected.get("active_instances")) {
            assert_eq!(self.instances, serde_json::from_value(ids.clone()).unwrap());
        }
    }
}
impl Schedule {
    pub(super) fn authorize(&mut self, fixture: &Json) {
        let mut input = fixture["input"].clone();
        let id = input["dispatch"].as_str().unwrap().to_owned();
        let resource: String = self
            .store
            .stage
            .0
            .query_row(
                "SELECT resource FROM v2_dispatches WHERE operation=?1 AND dispatch=?2",
                rusqlite::params![input["operation"].as_str().unwrap(), &id],
                |r| r.get(0),
            )
            .unwrap();
        input["resource"] = json!(resource);
        input["grant"] = self.grant.clone();
        self.cloud.sequence += 1;
        let req = Request::new(
            Method::Post,
            format!("/v2/stages/{}/journal/admit", self.grant["stage"].as_str().unwrap()),
        )
        .header("authorization", "Bearer test")
        .header(PROTOCOL_HEADER, "2")
        .header(LEASE_HEADER, self.grant["token"].to_string())
        .header(REQUEST_HEADER, format!("ad{:030x}", self.cloud.sequence))
        .json(&input);
        let reply = self.store.serve(&req);
        if let Some(ok) = fixture["expect"].get("ok") {
            assert_eq!(reply, Response::json(200, ok));
            assert!(self.cloud.permits.insert(id, self.grant.clone()).is_none());
        } else {
            assert_eq!(reply, Response::json(409, &fixture["expect"]));
        }
    }
    pub(super) fn provider(&mut self, step: &Json) {
        assert_eq!(self.holder, step["client"]);
        assert_eq!(schedules::active(&self.store.stage), self.grant);
        let id = step.get("dispatch").unwrap_or(&step["dispatch_id"]).as_str().unwrap();
        let (instance,action,entry,started):(String,String,String,bool)=self.store.stage.0.query_row("SELECT d.instance,d.action,j.entry,j.started FROM v2_effective_dispatches d JOIN v2_journal j USING(operation,dispatch,resource) JOIN v2_operations USING(operation) WHERE d.dispatch=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
        assert_eq!(instance, step["instance"]);
        let entry: Json = serde_json::from_str(&entry).unwrap();
        assert_eq!(entry["dispatch"], id);
        let cloud = &mut self.cloud;
        if step["provider"] == "observe" {
            assert_eq!(
                entry["outcome"],
                if matches!(step["proof"].as_str(), Some("applied" | "absent")) {
                    "unknown"
                } else {
                    "pending"
                }
            );
            cloud.observe(id, &instance, step);
            if step["proof"] == "deleted" && action == "replace_delete_first" {
                self.observed_delete(step);
            }
            return;
        }
        assert!(started);
        assert_eq!(entry["outcome"], "pending");
        assert_eq!(step["provider"], action);
        assert_eq!(cloud.permits.remove(id).unwrap(), self.grant);
        assert!(!cloud.sends.iter().any(|d| d == id));
        cloud.sends.push(id.into());
        if step["result"] == "oversized" {
            assert!(cloud.oversized.replace(id.into()).is_none());
        }
        if step["result"] == "definitive_refusal" {
            return;
        }
        if let Some(label) = step["defer"].as_str() {
            assert_eq!(action, "create");
            assert!(cloud.deferred.insert(label.into(), (id.into(), instance)).is_none());
            return;
        }
        match action.as_str() {
            "create" | "create_replacement" | "replace_create_first" => {
                cloud.create(id, &instance);
                return;
            }
            "delete" | "cleanup" | "replace_delete_first" => {
                assert!(cloud.instances.remove(&instance));
                cloud.deletes += 1;
            }
            "update" => {
                assert!(cloud.instances.contains(&instance));
                cloud.updates += 1;
            }
            _ => panic!("unhandled provider operation {action}"),
        }
        assert!(cloud.applied.insert(id.into(), instance).is_none());
    }
}
