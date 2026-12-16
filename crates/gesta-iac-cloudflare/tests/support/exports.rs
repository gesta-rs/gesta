//! Durable Object namespaces, and an upload's `exports` map as Cloudflare applies it (its docs on
//! Durable Object migrations, and the answers wrangler renders):
//!
//! - namespaces belong to the account: a rename keeps one, a transfer gives it to another script,
//!   a delete removes it for good, and so does deleting the script that owns it;
//! - an upload compares the classes its code exports, its `exports` map and the namespaces its
//!   script owns; a class only in code is ignored;
//! - each entry has the fields its `state` requires and none it forbids;
//! - a refusal is code 100402 with one `meta.details` entry per class; an accepted upload answers
//!   `exports_reconciliation`;
//! - a tombstone is stale once applying it changes nothing, and removable when it is stale, no
//!   other script binds its class, and the code no longer exports it.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value as Json, json};

#[derive(Clone, Debug, PartialEq)]
pub struct Namespace {
    pub script: String,
    pub class: String,
    pub sqlite: bool,
    /// `script.class` it was made as. A rename or transfer keeps it, so it shows data survived.
    pub born: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Namespaces {
    /// By id.
    pub all: BTreeMap<String, Namespace>,
    /// Transfers a target expects: (target, class) → source.
    pub pending: BTreeMap<(String, String), String>,
    /// Committed transfers: (source, class) → target.
    pub moved: BTreeMap<(String, String), String>,
}

/// What reconciling an upload's `exports` needs to know besides the namespaces.
pub struct Upload<'a> {
    pub script: &'a str,
    /// The classes the uploaded code exports ([`code_exports`]).
    pub code: &'a BTreeSet<String>,
    /// The `exports` map, or `null`.
    pub exports: &'a Json,
    /// The Durable Object bindings of every other script: (script, binding).
    pub elsewhere: &'a [(String, Json)],
    /// Every script the account has.
    pub scripts: &'a BTreeSet<String>,
}

#[derive(Default)]
struct Answer {
    created: Vec<String>,
    deleted: Vec<String>,
    renamed: Vec<Json>,
    transferred: Vec<Json>,
    transfer_pending: Vec<Json>,
    info: Vec<Json>,
    removable: Vec<String>,
}

fn refusal(class: &str, scenario: &str, message: impl Into<String>) -> Json {
    json!({ "class": class, "scenario": scenario, "message": message.into() })
}

impl Namespaces {
    /// The id of the namespace `script` owns for `class`.
    pub fn owned(&self, script: &str, class: &str) -> Option<String> {
        self.all
            .iter()
            .find(|(_, n)| n.script == script && n.class == class)
            .map(|(id, _)| id.clone())
    }

    /// The classes `script` owns a namespace for.
    pub fn classes_of(&self, script: &str) -> BTreeSet<String> {
        self.all.values().filter(|n| n.script == script).map(|n| n.class.clone()).collect()
    }

    /// Deleting `script` deletes its namespaces and the transfers it expects.
    pub fn drop_script(&mut self, script: &str) {
        self.all.retain(|_, n| n.script != script);
        self.pending.retain(|(target, _), _| target != script);
    }

    /// Applies an upload's `exports` map: the namespaces afterwards and the answer's
    /// `exports_reconciliation`, or one refusal per class (`meta.details`).
    pub fn reconcile(
        &self,
        up: &Upload<'_>,
        mut new_id: impl FnMut() -> String,
    ) -> Result<(Self, Json), Vec<Json>> {
        let empty = serde_json::Map::new();
        let entries = up.exports.as_object().unwrap_or(&empty);
        let text = |entry: &Json, key: &str| -> String {
            entry.get(key).and_then(Json::as_str).unwrap_or_default().to_owned()
        };
        let state = |entry: &Json| match entry.get("state").and_then(Json::as_str) {
            Some(state) => state.to_owned(),
            None => "created".to_owned(),
        };
        let mut refused = Vec::new();
        for (class, entry) in entries {
            let state = state(entry);
            let (required, forbidden): (&[&str], &[&str]) = match state.as_str() {
                "created" => (&["storage"], &["renamed_to", "transferred_to", "transfer_from"]),
                "deleted" => (&[], &["storage", "renamed_to", "transferred_to", "transfer_from"]),
                "renamed" => (&["renamed_to"], &["storage", "transferred_to", "transfer_from"]),
                "transferred" => (&["transferred_to"], &["storage", "renamed_to", "transfer_from"]),
                "expecting-transfer" => {
                    (&["storage", "transfer_from"], &["renamed_to", "transferred_to"])
                }
                other => {
                    refused.push(refusal(
                        class,
                        "invalid_export",
                        format!("unknown state {other}"),
                    ));
                    continue;
                }
            };
            if entry["type"] != "durable-object" {
                refused.push(refusal(class, "invalid_export", "type must be durable-object"));
            }
            for field in required.iter().filter(|f| entry.get(**f).is_none()) {
                refused.push(refusal(class, "invalid_export", format!("{state} needs {field}")));
            }
            for field in forbidden.iter().filter(|f| entry.get(**f).is_some()) {
                refused.push(refusal(class, "invalid_export", format!("{state} forbids {field}")));
            }
        }
        if !refused.is_empty() {
            return Err(refused);
        }

        let script = up.script;
        let bound_elsewhere = |class: &str| -> Vec<String> {
            let bound = up.elsewhere.iter().filter(|(_, b)| {
                b["class_name"] == class && b["script_name"].as_str() == Some(script)
            });
            let scripts: BTreeSet<String> = bound.map(|(s, _)| s.clone()).collect();
            scripts.into_iter().collect()
        };
        let mut next = self.clone();
        let mut answer = Answer::default();
        let mut stale = BTreeSet::new();

        // Tombstones and pending transfers, against the namespaces as they were.
        for (class, entry) in entries {
            let state = state(entry);
            if state == "created" {
                continue;
            }
            match state.as_str() {
                "deleted" => {
                    let referencing = bound_elsewhere(class);
                    if up.code.contains(class) {
                        refused.push(refusal(
                            class,
                            "tombstone_delete_class_still_in_code",
                            "remove the class from code before deleting it",
                        ));
                    } else if !referencing.is_empty() {
                        let mut refusal = refusal(
                            class,
                            "tombstone_delete_blocked_by_external_bindings",
                            "other scripts bind this class",
                        );
                        refusal["referencing_scripts"] = json!(referencing);
                        refused.push(refusal);
                    } else if let Some(id) = self.owned(script, class) {
                        next.all.remove(&id);
                        answer.deleted.push(class.clone());
                    } else {
                        stale.insert(class.clone());
                    }
                }
                "renamed" => {
                    let to = text(entry, "renamed_to");
                    let live = entries.get(&to).is_some_and(|e| state_of(e) == "created");
                    if !live {
                        refused.push(refusal(
                            class,
                            "invalid_export",
                            format!("renamed_to {to} is not a live entry of this map"),
                        ));
                    } else if let Some(id) = self.owned(script, class) {
                        if self.owned(script, &to).is_some() {
                            refused.push(refusal(
                                class,
                                "tombstone_renamed_to_occupied",
                                format!("{to} already has a namespace"),
                            ));
                        } else if let Some(namespace) = next.all.get_mut(&id) {
                            namespace.class.clone_from(&to);
                            answer.renamed.push(json!({ "from": class, "to": to }));
                        }
                    } else {
                        stale.insert(class.clone());
                    }
                }
                "transferred" => {
                    let to = text(entry, "transferred_to");
                    match self.owned(script, class) {
                        None => {
                            stale.insert(class.clone());
                        }
                        Some(_) if !up.scripts.contains(&to) => refused.push(refusal(
                            class,
                            "transferred_target_missing",
                            format!("no script {to}"),
                        )),
                        Some(id) => match self.pending.get(&(to.clone(), class.clone())) {
                            None => refused.push(refusal(
                                class,
                                "transferred_pending_not_found",
                                format!("{to} does not expect {class}; deploy it first"),
                            )),
                            Some(from) if from != script => refused.push(refusal(
                                class,
                                "transferred_target_mismatch",
                                format!("{to} expects {class} from {from}"),
                            )),
                            Some(_) => {
                                if let Some(namespace) = next.all.get_mut(&id) {
                                    namespace.script.clone_from(&to);
                                }
                                next.pending.remove(&(to.clone(), class.clone()));
                                next.moved.insert((script.to_owned(), class.clone()), to.clone());
                                answer.transferred.push(
                                    json!({ "class": class, "to": to, "phase": "committed" }),
                                );
                            }
                        },
                    }
                }
                "expecting-transfer" => {
                    let from = text(entry, "transfer_from");
                    let key = (script.to_owned(), class.clone());
                    if self.owned(script, class).is_some() {
                        if self.moved.get(&(from.clone(), class.clone())).map(String::as_str)
                            == Some(script)
                        {
                            stale.insert(class.clone());
                        } else {
                            refused.push(refusal(
                                class,
                                "phase_one_transfer_target_class_provisioned",
                                format!("{script} already has a namespace for {class}"),
                            ));
                        }
                    } else if self.pending.get(&key) == Some(&from) {
                        answer.transfer_pending.push(json!({ "class": class, "from": from }));
                    } else if !up.scripts.contains(&from) {
                        refused.push(refusal(
                            class,
                            "phase_one_transfer_source_missing",
                            format!("no script {from}"),
                        ));
                    } else if self.owned(&from, class).is_none() {
                        refused.push(refusal(
                            class,
                            "phase_one_transfer_source_namespace_missing",
                            format!("{from} has no namespace for {class}"),
                        ));
                    } else if self
                        .pending
                        .iter()
                        .any(|((target, c), f)| c == class && *f == from && target != script)
                    {
                        refused.push(refusal(
                            class,
                            "phase_one_transfer_duplicate",
                            format!("another script already expects {class} from {from}"),
                        ));
                    } else {
                        next.pending.insert(key, from.clone());
                        answer.transfer_pending.push(json!({ "class": class, "from": from }));
                    }
                }
                _ => {}
            }
            if up.code.contains(class) && state != "expecting-transfer" {
                answer
                    .info
                    .push(json!({ "class": class, "scenario": "tombstone_class_still_in_code",
                                         "message": "the class is still exported by the code" }));
            }
        }

        // Live entries, against the namespaces the tombstones left.
        for (class, entry) in entries.iter().filter(|(_, e)| state(e) == "created") {
            let sqlite = text(entry, "storage") == "sqlite";
            let id = next.owned(script, class);
            if !up.code.contains(class) {
                let scenario = if id.is_some() {
                    "config_export_not_in_code"
                } else {
                    "config_references_nonexistent_class"
                };
                refused.push(refusal(class, scenario, "the code does not export this class"));
                continue;
            }
            match id {
                Some(id) if next.all.get(&id).is_some_and(|n| n.sqlite != sqlite) => {
                    refused.push(refusal(class, "storage_type_mismatch", "storage cannot change"));
                }
                Some(_) => {}
                None => {
                    // A live entry where a transfer was expected cancels it.
                    next.pending.remove(&(script.to_owned(), class.clone()));
                    next.all.insert(
                        new_id(),
                        Namespace {
                            script: script.to_owned(),
                            class: class.clone(),
                            sqlite,
                            born: format!("{script}.{class}"),
                        },
                    );
                    answer.created.push(class.clone());
                }
            }
        }

        // A namespace the map leaves out would be orphaned.
        for class in next.classes_of(script).iter().filter(|c| !entries.contains_key(*c)) {
            let scenario = if up.code.contains(class) {
                "provisioned_class_missing_from_config"
            } else {
                "orphaned_provisioned_namespace"
            };
            refused.push(refusal(class, scenario, "a provisioned class has no entry"));
        }
        if !refused.is_empty() {
            return Err(refused);
        }

        // A target that no longer expects a transfer cancels it.
        next.pending.retain(|(target, class), _| {
            target != script || entries.get(class).is_some_and(|e| state(e) == "expecting-transfer")
        });
        for class in &stale {
            answer.info.push(json!({ "class": class, "scenario": "stale_tombstone",
                                     "message": "applying this tombstone changes nothing" }));
            if !up.code.contains(class) && bound_elsewhere(class).is_empty() {
                answer.removable.push(class.clone());
            }
        }
        let reconciliation = json!({
            "created": answer.created,
            "updated": [],
            "deleted": answer.deleted,
            "renamed": answer.renamed,
            "transferred": answer.transferred,
            "transfer_pending": answer.transfer_pending,
            "warnings": [],
            "info": answer.info,
            "removable_entries": answer.removable,
        });
        Ok((next, reconciliation))
    }
}

fn state_of(entry: &Json) -> &str {
    entry.get("state").and_then(Json::as_str).unwrap_or("created")
}

/// The names `main` exports, following `export * from` into the other modules: `export class X`,
/// `export { a as B }` lists (with or without `from`) and `export default`.
pub fn code_exports(main: &str, modules: &BTreeMap<String, String>) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut todo = vec![(main.to_owned(), true)];
    while let Some((module, with_default)) = todo.pop() {
        if !seen.insert(module.clone()) {
            continue;
        }
        let Some(source) = modules.get(&module) else { continue };
        for (name, from) in exports_of(source) {
            match (name.as_str(), from) {
                ("*", Some(from)) => todo.push((from, false)),
                ("default", _) if !with_default => {}
                _ => {
                    names.insert(name);
                }
            }
        }
    }
    names
}

/// Each name `source` exports, with the module an `export … from` names (`"*"` for `export *`).
fn exports_of(source: &str) -> Vec<(String, Option<String>)> {
    let ident = |c: char| c.is_alphanumeric() || c == '_' || c == '$';
    let word = |s: &str| -> String { s.chars().take_while(|c| ident(*c)).collect() };
    let module_after = |rest: &str| -> Option<String> {
        let rest = rest.trim_start().strip_prefix("from")?.trim_start();
        let quote = rest.chars().next()?;
        let path = rest.get(1..)?.split(quote).next()?;
        Some(path.trim_start_matches("./").to_owned())
    };
    let mut found = Vec::new();
    let mut at = 0;
    while let Some(i) = source.get(at..).and_then(|s| s.find("export")) {
        let start = at + i;
        at = start + "export".len();
        let before = source.get(..start).and_then(|s| s.chars().last());
        let rest = source.get(at..).unwrap_or_default();
        if before.is_some_and(ident) || rest.chars().next().is_some_and(ident) {
            continue;
        }
        let rest = rest.trim_start();
        if let Some(list) = rest.strip_prefix('{') {
            let Some((list, after)) = list.split_once('}') else { continue };
            let from = module_after(after);
            for item in list.split(',').map(str::trim).filter(|i| !i.is_empty()) {
                let name = item.rsplit(" as ").next().unwrap_or(item).trim();
                found.push((name.to_owned(), from.clone()));
            }
        } else if let Some(after) = rest.strip_prefix('*') {
            if let Some(from) = module_after(after) {
                found.push(("*".to_owned(), Some(from)));
            }
        } else if rest.starts_with("default") {
            found.push(("default".to_owned(), None));
        } else {
            for keyword in ["class", "function", "const", "let", "var"] {
                if let Some(after) = rest.strip_prefix(keyword) {
                    let name = word(after.trim_start());
                    if !name.is_empty() && after.starts_with(char::is_whitespace) {
                        found.push((name, None));
                    }
                }
            }
        }
    }
    found
}
