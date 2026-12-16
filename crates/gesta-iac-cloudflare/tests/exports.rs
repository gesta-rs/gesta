//! The fake account's `exports` rules (`support/exports.rs`), checked on their own: the provider
//! suites trust them to refuse what Cloudflare refuses.

mod support;

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value as Json, json};
use support::exports::{Namespaces, Upload, code_exports};

fn live() -> Json {
    json!({ "type": "durable-object", "storage": "sqlite" })
}

fn tomb(state: &str, field: Option<(&str, &str)>) -> Json {
    let mut entry = json!({ "type": "durable-object", "state": state });
    if let Some((key, value)) = field {
        entry[key] = json!(value);
    }
    entry
}

/// The account, with ids counted from 1.
struct Account {
    namespaces: Namespaces,
    scripts: BTreeSet<String>,
    bindings: Vec<(String, Json)>,
    ids: u32,
}

impl Account {
    fn new() -> Self {
        Self {
            namespaces: Namespaces::default(),
            scripts: BTreeSet::new(),
            bindings: Vec::new(),
            ids: 0,
        }
    }

    /// Uploads `script` with code exporting `code` and the map `exports`: the answer's
    /// reconciliation, or each refusal's `scenario class`.
    fn upload(&mut self, script: &str, code: &[&str], exports: Json) -> Result<Json, Vec<String>> {
        let code: BTreeSet<String> = code.iter().map(|c| (*c).to_owned()).collect();
        let mut scripts = self.scripts.clone();
        scripts.insert(script.to_owned());
        let elsewhere: Vec<(String, Json)> =
            self.bindings.iter().filter(|(s, _)| s != script).cloned().collect();
        let up = Upload {
            script,
            code: &code,
            exports: &exports,
            elsewhere: &elsewhere,
            scripts: &scripts,
        };
        let mut ids = self.ids;
        let result = self.namespaces.reconcile(&up, || {
            ids += 1;
            format!("ns-{ids}")
        });
        match result {
            Ok((namespaces, answer)) => {
                self.namespaces = namespaces;
                self.scripts = scripts;
                self.ids = ids;
                Ok(answer)
            }
            Err(details) => Err(details
                .iter()
                .map(|d| {
                    format!("{} {}", d["scenario"].as_str().unwrap(), d["class"].as_str().unwrap())
                })
                .collect()),
        }
    }
}

fn names(answer: &Json, key: &str) -> Vec<String> {
    answer[key]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().map_or(v.to_string(), str::to_owned))
        .collect()
}

#[test]
fn code_exports_follow_lists_classes_and_star_exports() {
    let modules = BTreeMap::from([
        (
            "gesta-main.js".to_owned(),
            "export * from \"./index.js\";\nexport { default } from \"./index.js\";\n\
             export { CounterV2 as Counter } from \"./index.js\";\n"
                .to_owned(),
        ),
        (
            "index.js".to_owned(),
            "import x from\"./a.wasm\";export{Be as CounterV2,Je as default};export class Other {}\
             const exports = 1;"
                .to_owned(),
        ),
    ]);
    let all: Vec<String> = code_exports("gesta-main.js", &modules).into_iter().collect();
    assert_eq!(all, ["Counter", "CounterV2", "Other", "default"]);
    let inner: Vec<String> = code_exports("index.js", &modules).into_iter().collect();
    assert_eq!(inner, ["CounterV2", "Other", "default"]);
}

#[test]
fn entries_follow_the_field_table_and_name_classes_the_code_exports() {
    let mut cf = Account::new();
    let bad = json!({
        "A": { "type": "durable-object" },
        "B": tomb("deleted", Some(("storage", "sqlite"))),
        "C": tomb("renamed", None),
        "D": tomb("frozen", None),
    });
    assert_eq!(
        cf.upload("s", &["A"], bad).unwrap_err(),
        ["invalid_export A", "invalid_export B", "invalid_export C", "invalid_export D"]
    );
    assert_eq!(
        cf.upload("s", &[], json!({ "A": live() })).unwrap_err(),
        ["config_references_nonexistent_class A"]
    );
    let answer = cf.upload("s", &["A", "Other"], json!({ "A": live() })).unwrap();
    assert_eq!(names(&answer, "created"), ["A"]);

    // A provisioned class needs an entry, and its entry needs the class in code.
    assert_eq!(
        cf.upload("s", &["A"], json!({})).unwrap_err(),
        ["provisioned_class_missing_from_config A"]
    );
    assert_eq!(cf.upload("s", &[], json!({})).unwrap_err(), ["orphaned_provisioned_namespace A"]);
    assert_eq!(
        cf.upload("s", &[], json!({ "A": live() })).unwrap_err(),
        ["config_export_not_in_code A"]
    );
}

#[test]
fn a_rename_keeps_the_namespace_and_its_tombstone_becomes_removable() {
    let mut cf = Account::new();
    cf.upload("s", &["A"], json!({ "A": live() })).unwrap();
    let id = cf.namespaces.owned("s", "A").unwrap();

    // Occupied: B already has its own namespace.
    let mut occupied = Account::new();
    occupied.upload("s", &["A", "B"], json!({ "A": live(), "B": live() })).unwrap();
    let rename = json!({ "A": tomb("renamed", Some(("renamed_to", "B"))), "B": live() });
    assert_eq!(
        occupied.upload("s", &["A", "B"], rename.clone()).unwrap_err(),
        ["tombstone_renamed_to_occupied A"]
    );

    // With an alias, the old name is still in code: renamed, and an info says so.
    let answer = cf.upload("s", &["A", "B"], rename.clone()).unwrap();
    assert_eq!(answer["renamed"], json!([{ "from": "A", "to": "B" }]));
    assert_eq!(cf.namespaces.owned("s", "B"), Some(id.clone()));
    assert!(names(&answer, "info").iter().any(|i| i.contains("tombstone_class_still_in_code")));

    // Sent again with the alias still there: stale, but not removable.
    let answer = cf.upload("s", &["A", "B"], rename.clone()).unwrap();
    assert!(names(&answer, "renamed").is_empty());
    assert!(names(&answer, "removable_entries").is_empty());

    // Without the alias: removable.
    let answer = cf.upload("s", &["B"], rename).unwrap();
    assert_eq!(names(&answer, "removable_entries"), ["A"]);
    assert_eq!(cf.namespaces.owned("s", "B"), Some(id));
}

#[test]
fn a_delete_needs_the_class_out_of_code_and_unbound() {
    let mut cf = Account::new();
    cf.upload("s", &["C"], json!({ "C": live() })).unwrap();
    let delete = json!({ "C": tomb("deleted", None) });
    assert_eq!(
        cf.upload("s", &["C"], delete.clone()).unwrap_err(),
        ["tombstone_delete_class_still_in_code C"]
    );
    cf.bindings.push((
        "other".into(),
        json!({ "type": "durable_object_namespace", "name": "X", "class_name": "C", "script_name": "s" }),
    ));
    assert_eq!(
        cf.upload("s", &[], delete.clone()).unwrap_err(),
        ["tombstone_delete_blocked_by_external_bindings C"]
    );
    cf.bindings.clear();
    let answer = cf.upload("s", &[], delete.clone()).unwrap();
    assert_eq!(names(&answer, "deleted"), ["C"]);
    assert!(cf.namespaces.classes_of("s").is_empty());
    let answer = cf.upload("s", &[], delete).unwrap();
    assert_eq!(names(&answer, "removable_entries"), ["C"]);
}

#[test]
fn a_transfer_commits_only_once_the_target_expects_it() {
    let mut cf = Account::new();
    cf.upload("src", &["W"], json!({ "W": live() })).unwrap();
    let id = cf.namespaces.owned("src", "W").unwrap();
    cf.upload("dst", &[], json!({})).unwrap();
    let give = json!({ "W": tomb("transferred", Some(("transferred_to", "dst"))) });
    assert_eq!(
        cf.upload("src", &["W"], give.clone()).unwrap_err(),
        ["transferred_pending_not_found W"]
    );

    let mut expect = tomb("expecting-transfer", Some(("transfer_from", "src")));
    expect["storage"] = json!("sqlite");
    let expecting = json!({ "W": expect });
    let answer = cf.upload("dst", &["W"], expecting.clone()).unwrap();
    assert_eq!(answer["transfer_pending"], json!([{ "class": "W", "from": "src" }]));
    // Another target cannot expect the same class from the same source.
    assert_eq!(
        cf.upload("third", &["W"], expecting.clone()).unwrap_err(),
        ["phase_one_transfer_duplicate W"]
    );

    let answer = cf.upload("src", &[], give.clone()).unwrap();
    assert_eq!(answer["transferred"], json!([{ "class": "W", "to": "dst", "phase": "committed" }]));
    assert_eq!(cf.namespaces.owned("dst", "W"), Some(id.clone()));

    // Repeats on either side are stale.
    let answer = cf.upload("src", &[], give).unwrap();
    assert_eq!(names(&answer, "removable_entries"), ["W"]);
    let answer = cf.upload("dst", &["W"], expecting).unwrap();
    assert!(names(&answer, "transfer_pending").is_empty());
    let answer = cf.upload("dst", &["W"], json!({ "W": live() })).unwrap();
    assert!(names(&answer, "created").is_empty());
    assert_eq!(cf.namespaces.owned("dst", "W"), Some(id));
}

#[test]
fn a_target_that_stops_expecting_cancels_the_transfer() {
    let mut cf = Account::new();
    cf.upload("src", &["W"], json!({ "W": live() })).unwrap();
    let mut expect = tomb("expecting-transfer", Some(("transfer_from", "src")));
    expect["storage"] = json!("sqlite");
    cf.upload("dst", &["W"], json!({ "W": expect })).unwrap();
    cf.upload("dst", &[], json!({})).unwrap();
    assert!(cf.namespaces.pending.is_empty());
    let give = json!({ "W": tomb("transferred", Some(("transferred_to", "dst"))) });
    assert_eq!(cf.upload("src", &[], give).unwrap_err(), ["transferred_pending_not_found W"]);
}
