use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::{Corpus, decode, raw, text};

fn rows<'a>(c: &'a Corpus, root: &'a Value, mut page_seen: impl FnMut(&'a str)) -> Vec<&'a Value> {
    fn visit<'a>(
        c: &'a Corpus,
        root: &'a Value,
        page_seen: &mut impl FnMut(&'a str),
        entries: &mut Vec<&'a Value>,
    ) {
        let id = text(root);
        page_seen(id);
        let page = &c.objects[id];
        assert!(raw(page).len() <= 65536);
        match text(&page["kind"]) {
            "leaf" => {
                let leaf = page["entries"].as_array().unwrap();
                assert!(leaf.len() <= 256);
                entries.extend(leaf);
            }
            "branch" => {
                let children = page["children"].as_array().unwrap();
                assert!((1..=256).contains(&children.len()));
                for edge in children {
                    let start = entries.len();
                    visit(c, &edge["page"], page_seen, entries);
                    assert_eq!(edge["first"], entries[start]["key"]);
                }
            }
            kind => panic!("invalid page kind {kind}"),
        }
    }

    let mut entries = Vec::new();
    if !root.is_null() {
        visit(c, root, &mut page_seen, &mut entries);
        // Strict order across the whole traversal also checks the boundaries between leaves.
        assert!(entries.iter().map(|row| text(&row["key"])).is_sorted_by(|a, b| a < b));
    }
    entries
}

pub(crate) fn index(c: &Corpus, root: &Value) -> BTreeMap<String, Value> {
    rows(c, root, |_| {})
        .into_iter()
        .map(|row| (text(&row["key"]).to_owned(), row.get("value").unwrap().clone()))
        .collect()
}

pub(crate) fn journal_entries(c: &Corpus, root: &Value) -> BTreeMap<String, Value> {
    let mut journal = BTreeMap::new();
    for resource in rows(c, root, |_| {}) {
        for row in rows(c, resource.get("value").unwrap(), |_| {}) {
            journal
                .insert(text(&row["key"]).to_owned(), row["value"].get("version").unwrap().clone());
        }
    }
    journal
}

fn walk_head<'a>(c: &'a Corpus, head: &Value, evidence: bool, mut seen: impl FnMut(&str, &'a str)) {
    for (role, root) in c.objects[text(head)]["roots"].as_object().unwrap() {
        if role == "evidence" && !evidence {
            continue;
        }
        let (page_role, sealed_role) = match role.as_str() {
            "resources" => ("resources", Some("resource")),
            "evidence" => ("evidence_index", Some("evidence")),
            other => (other, None),
        };
        let entries = rows(c, root, |id| seen(page_role, id));
        if let Some(role) = sealed_role {
            for entry in entries {
                seen(role, text(&entry["value"]["version"]));
            }
        }
    }
}

pub(crate) fn closure(c: &Corpus, head: &Value) -> BTreeSet<String> {
    let mut reachable = BTreeSet::new();
    walk_head(c, head, true, |_, id| {
        reachable.insert(id.to_owned());
    });
    reachable
}

pub(crate) fn seed(c: &Corpus, head: &Value) -> BTreeSet<(String, String)> {
    let mut reachable = BTreeSet::from([("head".to_owned(), text(head).to_owned())]);
    walk_head(c, head, true, |role, id| {
        reachable.insert((role.to_owned(), id.to_owned()));
    });
    reachable
}

// The manifest inventories resource versions and index pages, excluding evidence.
fn inventory<'a>(c: &'a Corpus, head: &Value) -> (BTreeSet<&'a str>, BTreeSet<&'a str>) {
    let mut pages = BTreeSet::new();
    let mut versions = BTreeSet::new();
    walk_head(c, head, false, |role, id| {
        if role == "resource" {
            versions.insert(id);
        } else {
            pages.insert(id);
        }
    });
    (pages, versions)
}

fn opened<'a>(c: &'a Corpus, reference: &Value) -> &'a Value {
    let version = text(&reference["version"]);
    assert_eq!(reference["length"], decode(text(&c.versions[version])).len());
    c.opened.get(version).unwrap()
}

pub(crate) fn check_manifest(c: &Corpus, m: &Value) {
    let prev = &m["predecessor_head"];
    let candidate = &m["candidate_head"];
    let before = &c.objects[text(prev)];
    let head = &c.objects[text(candidate)];
    let ck = c.objects[text(&m["checkpoint"])].as_object().unwrap();
    assert!(raw(head).len() <= 4096 && raw(m).len() <= 4096);
    let head = head.as_object().unwrap();
    assert_eq!(ck["predecessor_head"], *prev);
    assert_eq!(ck["operation"], m["operation"]);
    assert_eq!(head["revision"], m["revision"]);
    assert_eq!(head["revision"], before["revision"].as_u64().unwrap() + 1);
    assert_eq!(
        head["deployment"],
        before["deployment"].as_u64().unwrap() + u64::from(ck["result"] == "success")
    );
    let roots = head["roots"].as_object().unwrap();
    assert_eq!(roots["availability"], ck["availability"]);

    let (old_pages, old_versions) = inventory(c, prev);
    let (mut pages, versions) = inventory(c, candidate);
    rows(c, m.get("delta_root").unwrap(), |id| {
        pages.insert(id);
    });
    let declared = &c.objects[text(&m["inventory"])];
    for (field, new, old) in [("pages", pages, old_pages), ("versions", versions, old_versions)] {
        let ids = declared[field].as_array().unwrap().iter().map(text);
        assert!(ids.eq(new.difference(&old).copied()), "inventory {field}");
    }

    let plan = index(c, &ck["plan_root"]);
    let resolved = index(c, &ck["resolution_root"]);
    assert!(plan.keys().eq(resolved.keys()));
    for (dispatch, entry) in &plan {
        let entry = entry.as_object().unwrap();
        let intent = &entry["intent"];
        let approval = opened(c, intent).as_object().unwrap();
        assert_eq!(approval["recorded_basis"], *prev);
        assert_eq!(approval["operation"], ck["operation"]);
        assert_eq!(approval["dispatch"], dispatch.as_str());
        assert_eq!(approval["resource"], entry["resource"]);
        assert_eq!(resolved[dispatch]["intent"], intent["version"]);
    }
    for (resource, root) in index(c, &ck["journal_root"]) {
        for (dispatch, slot) in index(c, &root) {
            let record = opened(c, &slot).as_object().unwrap();
            assert_eq!(record["resource"], resource);
            assert_eq!(record["dispatch"], dispatch);
            for key in ["stage", "operation", "resource", "dispatch", "predecessor", "outcome"] {
                assert_eq!(record[key], *slot.get(key).unwrap());
            }
            assert_eq!(record["action"], *resolved[&dispatch].get("action").unwrap());
        }
    }

    let mut copies = BTreeSet::new();
    for row in rows(c, &roots["resources"], |_| {}) {
        let resource = text(&row["key"]);
        let record = opened(c, &row["value"]).as_object().unwrap();
        assert_eq!(record["id"], resource);
        if record["kind"] == "provider" {
            let old = record["old"].as_array().unwrap();
            for copy in std::iter::once(&record["current"]).chain(old) {
                copies.insert((resource, text(&copy["instance"])));
            }
        }
    }
    for row in rows(c, &roots["evidence"], |_| {}) {
        let record = opened(c, &row["value"]).as_object().unwrap();
        assert_eq!(record["evidence"], row["key"]);
        assert_eq!(record["stage"], head["stage"]);
        assert!(copies.remove(&(text(&record["resource"]), text(&record["instance"]))));
    }
    assert!(copies.is_empty());
}
