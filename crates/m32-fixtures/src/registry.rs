use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::{digest, hash, raw, text};

pub(crate) struct Registry {
    pub sequence: u64,
    pub closed: bool,
    pub decision: Value,
    pub owners: BTreeMap<String, Value>,
    pub retired: BTreeSet<String>,
    pub dispositions: Vec<Value>,
    pub publications: u64,
    pub flipped: Value,
    pub epoch: Value,
    pub history: Vec<(Value, Value)>,
    pub front: Vec<String>,
    shadow: Value,
    offset: usize,
    cached: Vec<Value>,
    message_bytes: usize,
    leaf_bytes: usize,
    batch_bytes: usize,
    batch_entries: usize,
}

fn count(value: &Value) -> usize {
    value.as_u64().unwrap().try_into().unwrap()
}

// A new grant can retry a batch without changing its identity.
fn semantic(msg: &Value) -> Value {
    let mut fields = msg.as_object().unwrap().clone();
    fields.remove("grant");
    Value::Object(fields)
}

impl Registry {
    pub fn new(seed: &Value, limits: &Value) -> Self {
        let mut owners = BTreeMap::new();
        if let Some(initial) = seed.get("owners") {
            for (key, owner) in initial.as_object().unwrap() {
                owners.insert(key.clone(), owner.clone());
            }
        }
        let owner = &seed["owner"];
        if !owner.is_null() {
            owners.insert(text(&owner["resource"]).to_owned(), owner.clone());
        }
        Self {
            sequence: seed["gate_sequence"].as_u64().unwrap_or(0),
            closed: seed["gate"] == "closed",
            decision: seed["decision"].clone(),
            owners,
            retired: BTreeSet::new(),
            dispositions: Vec::new(),
            publications: 0,
            flipped: Value::Null,
            epoch: Value::Null,
            history: Vec::new(),
            front: seed.get("expected_leaf").into_iter().map(|v| text(v).to_owned()).collect(),
            shadow: seed["shadow"].clone(),
            offset: 0,
            cached: Vec::new(),
            message_bytes: count(&limits["owner_message_bytes"]),
            leaf_bytes: count(&limits["owner_leaf_bytes"]).min(count(&limits["owner_cache_bytes"])),
            batch_bytes: count(&limits["owner_batch_bytes"]),
            batch_entries: count(&limits["owner_batch_entries"]),
        }
    }

    pub fn decide(&mut self, decision: &Value) {
        if &self.decision == decision {
            return;
        }
        assert!(!self.closed && self.shadow.is_null());
        if decision["phase"] == "decided" {
            self.sequence = self.sequence.checked_add(1).unwrap();
            assert_eq!(decision["gate_sequence"], self.sequence);
            self.closed = true;
        }
        self.decision = decision.clone();
    }

    pub fn begin(&mut self, msg: &Value, decision: &Value) {
        let manifest = &msg["manifest"];
        let ack = &msg["ack"];
        assert_eq!(decision["manifest"], digest(manifest));
        assert_eq!(ack["manifest"], decision["manifest"]);
        assert_eq!(ack["installed"], manifest["candidate_head"]);
        assert!(self.closed && &self.decision == decision);
        assert_eq!(ack["gate_sequence"], self.sequence);
        self.history.clear();
        self.offset = 0;
        self.cached.clear();
        self.flipped = Value::Null;
        self.epoch = ack["ownership_epoch"].clone();
        self.shadow = json!({
            "root": manifest["delta_root"],
            "manifest": decision["manifest"],
            "operation": manifest["operation"],
        });
        self.front.clear();
        let root = text(&manifest["delta_root"]);
        let page = msg.get("root_page").unwrap();
        if page.is_null() {
            self.front.push(root.to_owned());
        } else {
            assert_eq!(digest(page), root);
            assert_eq!(page["kind"], "branch");
            for child in page["children"].as_array().unwrap() {
                self.front.push(text(&child["page"]).to_owned());
            }
        }
    }

    pub fn conflict(&self, msg: &Value) {
        assert_ne!(self.history[count(&msg["index"])].0, semantic(msg));
    }

    pub fn batch(&mut self, msg: &Value, result: &Value) {
        assert!(raw(msg).len() <= self.message_bytes);
        assert_eq!(msg["manifest"], self.shadow["manifest"]);
        assert_eq!(msg["operation"], self.shadow["operation"]);
        let index = count(&msg["index"]);
        if let Some((prior, ack)) = self.history.get(index) {
            assert_eq!(*prior, semantic(msg));
            assert_eq!(ack, result);
            return;
        }
        assert_eq!(index, self.history.len());
        assert_eq!(msg["leaf"], self.front[0]);
        assert_eq!(msg["offset"], self.offset);
        let entries = msg["entries"].as_array().unwrap();
        let limit = count(&msg["limit"]).min(self.batch_entries);
        let bytes = raw(&msg["entries"]).len();
        assert!(!entries.is_empty() && entries.len() <= limit && bytes <= self.batch_bytes);
        if self.offset == 0 {
            let mut leaf = json!({"kind": "leaf", "entries": msg["entries"]});
            leaf["entries"]
                .as_array_mut()
                .unwrap()
                .extend_from_slice(msg["suffix"].as_array().unwrap());
            let encoded = raw(&leaf);
            assert!(encoded.len() <= self.leaf_bytes);
            assert_eq!(hash(&encoded), self.front[0]);
            self.cached = std::mem::take(leaf["entries"].as_array_mut().unwrap());
        } else {
            assert!(msg.get("suffix").unwrap().is_null());
        }
        let end = self.offset + entries.len();
        assert_eq!(entries.as_slice(), &self.cached[self.offset..end]);
        if end < self.cached.len() && entries.len() < limit {
            // Extending a nonempty JSON array costs one comma plus the next row.
            assert!(bytes + 1 + raw(&self.cached[end]).len() > self.batch_bytes);
        }
        self.history.push((semantic(msg), result.clone()));
        if end == self.cached.len() {
            self.front.remove(0);
            self.offset = 0;
            self.cached.clear();
        } else {
            self.offset = end;
        }
        assert_eq!(result["offset"], self.offset);
        assert_eq!(result["next_batch"], self.history.len());
        assert_eq!(result["complete"], self.front.is_empty());
    }

    pub fn flip(&mut self, msg: &Value, ack: &Value) {
        assert!(self.front.is_empty());
        assert_eq!(msg["expected_batches"], self.history.len());
        assert_eq!(&ack["installed"], self.shadow.get("root").unwrap());
        if !self.flipped.is_null() {
            assert_eq!(&self.flipped, ack);
            return;
        }
        assert!(self.closed);
        let mut previous = None;
        for (batch, _) in &self.history {
            for row in batch["entries"].as_array().unwrap() {
                let key = text(&row["key"]);
                assert!(previous.is_none_or(|last| last < key));
                previous = Some(key);
                let change = &row["value"];
                assert_eq!(
                    self.owners.get(key).unwrap_or(&Value::Null),
                    change.get("before").unwrap()
                );
                let after = change.get("after").unwrap();
                if after.is_null() {
                    self.retired.insert(key.to_owned());
                    self.owners.remove(key).unwrap();
                } else {
                    assert_eq!(after["resource"], key);
                    self.owners.insert(key.to_owned(), after.clone());
                }
                let disposition = change.get("disposition").unwrap();
                if !disposition.is_null() {
                    self.dispositions.push(disposition.clone());
                }
            }
        }
        self.publications += 1;
        self.flipped = ack.clone();
    }

    pub fn reopen(&mut self, stage_ack: &Value, result: &Value) {
        let next = stage_ack["gate_sequence"].as_u64().unwrap().checked_add(1).unwrap();
        if self.closed {
            assert_eq!(stage_ack["gate_sequence"], self.sequence);
            self.sequence = next;
            self.closed = false;
            self.shadow = Value::Null;
        }
        assert_eq!(self.sequence, next);
        assert_eq!(result["gate_sequence"], self.sequence);
        assert_eq!(result["gate"], "open");
    }
}
