use crate::{
    Corpus, decode, digest,
    graph::{self, index, journal_entries},
    hash, num, text,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

fn pages(mut keys: impl ExactSizeIterator<Item = Value>, limit: usize) -> Value {
    let mut pages = Vec::new();
    let mut after = Value::Null;
    while keys.len() > 0 {
        let batch: Vec<_> = keys.by_ref().take(limit).collect();
        let next = if keys.len() == 0 { Value::Null } else { batch.last().unwrap().clone() };
        let mut page = json!({"after":after,"next":next});
        page["keys"] = Value::Array(batch);
        pages.push(page);
        after = next;
    }
    Value::Array(pages)
}

#[derive(Default)]
pub struct Staging {
    pub operation: Value,
    pub predecessor: Value,
    pub plan: Value,
    pub manifest: Value,
    pub resolution: Value,
    pub checkpoint: Value,
    pub obligations: Value,
    pub cursor: Value,
    pub journal: BTreeMap<String, Value>,
    pub intents: BTreeMap<String, Value>,
    pub evidence: BTreeMap<String, Value>,
    resolutions: BTreeMap<String, Value>,
    slots: BTreeSet<(String, String)>,
    headers: BTreeMap<String, Value>,
    recovered: BTreeSet<String>,
}
impl Staging {
    pub fn open(c: &Corpus, b: &Value) -> Self {
        let predecessor = &b["predecessor"];
        let slots = graph::seed(c, predecessor);
        let evidence = index(c, &c.objects[text(predecessor)]["roots"]["evidence"])
            .into_iter()
            .map(|(k, v)| (k, v["version"].clone()))
            .collect();
        Self {
            operation: b["operation"].clone(),
            predecessor: predecessor.clone(),
            slots,
            evidence,
            ..Default::default()
        }
    }
    fn require(&self, kind: &str, id: &Value) {
        if !id.is_null() {
            assert!(
                self.slots.contains(&(kind.to_owned(), text(id).to_owned())),
                "unstaged {kind}: {id}"
            )
        }
    }
    pub fn stage(&mut self, c: &Corpus, b: &Value, reply: &Value) {
        assert_eq!(b["operation"], self.operation);
        let kind = text(&b["kind"]);
        let id = text(&b["id"]);
        assert_eq!(reply["id"], id);
        if let Some(bytes) = b.get("bytes") {
            assert_eq!(c.versions[id], *bytes);
            assert_eq!(c.roles[id], kind);
            assert!(matches!(kind, "approved_intent" | "evidence" | "resource"));
        } else {
            let page = &b["object"];
            assert_eq!(digest(page), id);
            assert_eq!(page, &c.objects[id]);
            if kind == "head" {
                assert_eq!(page["stage"], c.objects[text(&self.predecessor)]["stage"]);
                for (role, root) in page["roots"].as_object().unwrap() {
                    self.require(if role == "evidence" { "evidence_index" } else { role }, root);
                }
            }
            if let Some(children) = page["children"].as_array() {
                for child in children {
                    self.require(kind, &child["page"]);
                }
            }
            if let Some(entries) = page["entries"].as_array() {
                for row in entries {
                    let v = &row["value"];
                    match kind {
                        "plan" => self.require("approved_intent", &v["intent"]["version"]),
                        "resources" => self.require("resource", &v["version"]),
                        "evidence_index" => self.require("evidence", &v["version"]),
                        _ => {}
                    }
                }
            }
        }
        self.slots.insert((kind.to_owned(), id.to_owned()));
    }
    pub fn freeze(&mut self, c: &Corpus, b: &Value) {
        self.plan = b["plan_root"].clone();
        self.require("plan", &self.plan);
        for (d, entry) in index(c, &self.plan) {
            let version = &entry["intent"]["version"];
            if c.version >= 9 {
                let intent = &c.opened[text(version)];
                assert_eq!(intent["operation"], self.operation);
                assert_eq!(intent["dispatch"], d);
                for field in ["resource", "action", "instance"] {
                    assert_eq!(intent[field], entry[field]);
                }
            }
            self.intents.insert(d, version.clone());
        }
    }
    fn update_resolution_root(&mut self) {
        if self.resolutions.is_empty() {
            self.resolution = Value::Null;
            return;
        }
        let entries =
            self.resolutions.iter().map(|(key, value)| json!({"key":key,"value":value})).collect();
        let mut leaf = json!({"kind":"leaf"});
        leaf["entries"] = Value::Array(entries);
        self.resolution = digest(&leaf).into();
    }
    fn planned_resolution(&self, c: &Corpus, d: &str, mode: &str) -> Value {
        let version = &self.intents[d];
        let intent = &c.opened[text(version)];
        json!({"intent":version,"action":intent["action"],"instance":intent["instance"],"mode":mode})
    }
    pub fn resolve(&mut self, c: &Corpus, b: &Value, r: &Value) {
        if c.version < 9 {
            self.resolution = r["root"].clone();
            return;
        }
        let d = text(&b["dispatch"]);
        let version = &self.intents[d];
        let intent = &c.opened[text(version)];
        assert_eq!(intent["action"], "replace_create_first");
        let action = text(&b["resolution"]["action"]);
        let mode = match action {
            "update" => "reduced",
            "noop" => "satisfied",
            _ => panic!("invalid replacement reduction {action}"),
        };
        let resolution = json!({
            "intent":version,"action":action,"instance":intent["prior_instance"],"mode":mode
        });
        assert_eq!(b["resolution"], resolution);
        assert!(self.resolutions.insert(d.to_owned(), resolution).is_none());
        self.update_resolution_root();
        assert_eq!(r["root"], self.resolution);
    }
    pub fn block(&mut self, c: &Corpus, entries: &Value) {
        if c.version < 9 {
            return;
        }
        for entry in entries.as_array().unwrap() {
            if entry["value"]["reason"] != "blocked" {
                continue;
            }
            let mut matches = self
                .intents
                .iter()
                .filter(|(_, version)| c.opened[text(version)]["resource"] == entry["key"]);
            let (d, _) = matches.next().unwrap();
            assert!(matches.next().is_none());
            assert!(!self.journal.contains_key(d));
            self.resolutions.insert(d.clone(), self.planned_resolution(c, d, "blocked"));
        }
        self.update_resolution_root();
    }
    pub fn retain(&mut self, c: &Corpus) {
        if c.version < 9 {
            return;
        }
        for (d, version) in &self.intents {
            if c.opened[text(version)]["action"] == "retain" {
                self.resolutions.insert(d.clone(), self.planned_resolution(c, d, "approved"));
            }
        }
        self.update_resolution_root();
    }
    pub fn record(&mut self, c: &Corpus, b: &Value, r: &Value, dirty: &Value, fresh: bool) {
        let d = text(&b["dispatch"]);
        assert_eq!(self.journal.get(d).unwrap_or(&Value::Null), &b["expected"]);
        let version = &r["version"];
        assert_eq!(hash(&decode(text(&b["record"]))), *version);
        let payload = &c.opened[text(version)];
        assert_eq!(payload["outcome"], b["outcome"]);
        assert_eq!(payload["dispatch"], d);
        assert_eq!(payload["operation"], self.operation);
        assert_eq!(payload["resource"], b["resource"]);
        if b["outcome"] == "pending" {
            assert_eq!(b["dirty_generation"], dirty["generation"]);
            assert!(index(c, &dirty["root"]).contains_key(text(&b["resource"])));
            if fresh {
                assert!(self.recovered.contains(text(&self.intents[d])));
            }
        }
        if c.version >= 9 {
            let intent = &c.opened[text(&self.intents[d])];
            assert_eq!(payload["resource"], intent["resource"]);
            if b["outcome"] == "pending" && !self.resolutions.contains_key(d) {
                self.resolutions.insert(d.to_owned(), self.planned_resolution(c, d, "approved"));
                self.update_resolution_root();
            }
            let resolution = &self.resolutions[d];
            assert_eq!(payload["action"], resolution["action"]);
            let instance = match text(&payload["action"]) {
                "delete" | "cleanup" | "replace_delete_first" => &payload["prior"]["instance"],
                _ => &payload["proposed"]["instance"],
            };
            assert_eq!(*instance, resolution["instance"]);
            if b["outcome"] == "failed" {
                self.resolutions.get_mut(d).unwrap()["mode"] = "refused".into();
                self.update_resolution_root();
            }
        }
        self.journal.insert(d.to_string(), version.clone());
    }
    pub fn checkpoint(&mut self, c: &Corpus, b: &Value, r: &Value, dirty: &Value) {
        let ck = &b["checkpoint"];
        self.checkpoint = digest(ck).into();
        assert_eq!(r["checkpoint"], self.checkpoint);
        assert_eq!(ck["dirty"], *dirty);
        assert_eq!(ck["predecessor_head"], self.predecessor);
        assert_eq!(ck["plan_root"], self.plan);
        assert_eq!(ck["obligations_root"], self.obligations);
        if c.version >= 9 || !self.resolution.is_null() {
            assert_eq!(ck.get("resolution_root"), Some(&self.resolution));
        }
        self.require("affected", &ck["affected"]);
        self.require("evidence_index", &ck["evidence_root"]);
        assert_eq!(self.journal, journal_entries(c, &ck["journal_root"]));
    }
    pub fn prepare(&mut self, b: &Value, r: &Value) {
        let m = &b["manifest"];
        assert_eq!(m["checkpoint"], self.checkpoint);
        self.manifest = digest(m).into();
        assert_eq!(r["manifest"], self.manifest);
        self.require("inventory", &m["inventory"]);
        self.require("head", &m["candidate_head"]);
        self.require("owner_delta", &m["delta_root"]);
        self.cursor = r.clone();
    }
    pub fn restart(&mut self) {
        self.headers.clear();
        self.recovered.clear();
    }
    pub fn discover(&mut self, c: &Corpus, stage: &Value, limit: u64) -> Value {
        assert!(limit > 0 && limit <= num(&c.limits["page_entries"]));
        assert_eq!(stage, &c.objects[text(&self.predecessor)]["stage"]);
        for (role, items) in [
            ("approved_intent", &self.intents),
            ("evidence", &self.evidence),
            ("journal", &self.journal),
        ] {
            for (key, id) in items {
                if role != "journal" {
                    self.require(role, id);
                }
                let opened = &c.opened[text(id)];
                assert!(opened.is_object());
                if role != "evidence" {
                    assert_eq!(opened["dispatch"], *key);
                    assert_eq!(opened["operation"], self.operation);
                }
                self.recovered.insert(text(id).into());
            }
        }
        let mut facts = json!({
            "operation":self.operation,"predecessor":self.predecessor,"plan":self.plan,
            "intents":self.intents,"evidence":self.evidence,"journal":self.journal,
            "resolution":self.resolution,"manifest":self.manifest
        });
        if c.version >= 9 {
            let limit = usize::try_from(limit).unwrap();
            let mut journal: Vec<_> = self
                .journal
                .iter()
                .map(|(d, id)| (text(&c.opened[text(id)]["resource"]), d))
                .collect();
            journal.sort_unstable();
            let mut scans = json!({});
            scans["journal"] = pages(journal.into_iter().map(|key| json!(key)), limit);
            for (role, records) in [
                ("plan", &self.intents),
                ("resolutions", &self.resolutions),
                ("obligations", &index(c, &self.obligations)),
                ("evidence", &self.evidence),
            ] {
                scans[role] = pages(records.keys().cloned().map(Value::String), limit);
            }
            facts["pages"] = scans;
        }
        facts
    }
    pub fn recover(
        &mut self,
        c: &Corpus,
        s: &Value,
        action: &str,
        b: &Value,
        r: &Value,
        release: &Value,
    ) {
        let client = text(&s["client"]);
        match action {
            "header" => {
                assert_eq!(r["operation"], self.operation);
                assert_eq!(r["plan_root"], self.plan);
                if c.version >= 9 || !release.is_null() {
                    assert_eq!(r.get("resolution_root"), Some(&self.resolution));
                }
                if s["drop_reply"] != true {
                    self.headers.insert(client.to_owned(), r.clone());
                }
            }
            "roots" => assert_eq!(
                r["evidence_root"],
                c.objects[text(&self.predecessor)]["roots"]["evidence"]
            ),
            "plan" | "resolutions" => {
                let role = if action == "plan" { "plan_root" } else { "resolution_root" };
                assert!(self.headers.contains_key(client), "missing header");
                assert_eq!(b["root"], self.headers[client][role]);
                if action == "resolutions" {
                    assert_eq!(r["releases"], json!([release]));
                    assert_eq!(r["entries"], c.objects[text(&self.resolution)]["entries"]);
                }
            }
            "intent" | "evidence" | "journal" if r.get("record").is_some() => {
                let id = hash(&decode(text(&r["record"])));
                let expected = match action {
                    "intent" => {
                        assert_eq!(b["root"], self.headers[client]["plan_root"]);
                        &self.intents[text(&b["dispatch"])]
                    }
                    "evidence" => {
                        let root = &b["root"];
                        let prior = &c.objects[text(&self.predecessor)]["roots"]["evidence"];
                        if root != prior {
                            assert_eq!(root, &c.objects[text(&self.checkpoint)]["evidence_root"]);
                        }
                        self.require("evidence_index", root);
                        assert_eq!(r["entry"]["key"], b["evidence"]);
                        assert_eq!(index(c, root)[text(&b["evidence"])], r["entry"]["value"]);
                        &r["entry"]["value"]["version"]
                    }
                    _ => &self.journal[text(&b["dispatch"])],
                };
                assert_eq!(id, *expected);
                if s["drop_reply"] != true {
                    self.recovered.insert(id);
                }
            }
            page if page.starts_with("journal?") => {
                assert_eq!(journal_entries(c, &b["root"]), self.journal);
                for row in r["entries"].as_array().unwrap() {
                    assert_eq!(self.journal[text(&row["dispatch"])], row["version"]);
                    assert_eq!(c.opened[text(&row["version"])]["outcome"], row["outcome"]);
                }
            }
            "obligations" => assert_eq!(b["root"], self.obligations),
            "publication" => assert_eq!(b["manifest"], self.manifest),
            other => panic!("unknown recovery action {other}"),
        }
    }
}
