//! The life of a Worker's Durable Object classes: renames, deletes and transfers, through the
//! upload's `exports` map.
//!
//! A change is declared once. Each deploy of the same program takes its next step, and the
//! Worker's attrs record which steps are done: tombstones (`class_records`) and the aliases its
//! code exports (`aliases`). [`plan`] computes one upload from the props and those attrs; the
//! provider's `diff`, `refuse`, `details` and `reconcile` all call it, so the plan shows what the
//! upload does.

use std::collections::{BTreeMap, BTreeSet};

use gesta_iac::{Detail, Handle, Input};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::worker::{WorkerScript, WorkerScriptAttrs};

/// The main module an upload that must export an old class name gets: it re-exports the built
/// main module and adds each alias.
pub const ALIAS_MODULE: &str = "gesta-main.js";

/// The error code of an upload whose `exports` map Cloudflare refused; its `meta.details` give
/// each class's reason.
pub const EXPORTS_REFUSED: u32 = 100_402;

/// A change to a Durable Object class beyond declaring it ([`WorkerScript::rename_class`],
/// [`WorkerScript::delete_class`], [`WorkerScript::transfer_class`],
/// [`WorkerScript::receive_class`]).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "change", rename_all = "snake_case")]
pub enum ClassChange {
    /// Rename `from` to `to`, keeping its objects. With `alias`, the code exports `to` under
    /// both names in between: three uploads, and no moment where a name the running code uses
    /// is missing.
    Rename {
        from: String,
        to: String,
        #[serde(default)]
        alias: bool,
    },
    /// Delete `class` and every object of it, for good.
    Delete { class: String },
    /// Give `class` and its objects to the Worker `to`.
    Transfer { class: String, to: Peer },
    /// Take `class` and its objects from the Worker `from`.
    Receive { class: String, from: Peer },
}

impl ClassChange {
    /// The class the change is about: a rename's old name.
    pub fn class(&self) -> &str {
        match self {
            Self::Rename { from, .. } => from,
            Self::Delete { class } | Self::Transfer { class, .. } | Self::Receive { class, .. } => {
                class
            }
        }
    }
}

/// Another Worker of the stack, as state held it before the run (recorded references: no
/// dependency, so two Workers can name each other).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Peer {
    pub fqn: String,
    /// Its recorded `name`.
    pub name: Input<Option<String>>,
    /// Its recorded `class_records`.
    pub records: Input<Option<BTreeMap<String, ClassRecord>>>,
}

impl Peer {
    pub fn of(handle: &Handle<WorkerScript>) -> Self {
        Self {
            fqn: handle.fqn().to_owned(),
            name: handle.recorded("name"),
            records: handle.recorded("class_records"),
        }
    }

    fn name(&self) -> Option<&str> {
        match &self.name {
            Input::Value(Some(name)) => Some(name),
            _ => None,
        }
    }

    fn record(&self, class: &str) -> Option<&ClassRecord> {
        match &self.records {
            Input::Value(Some(records)) => records.get(class),
            _ => None,
        }
    }

    /// The peer without what it recorded: props compare equal however far the peer got.
    pub(crate) fn blank(&self) -> Self {
        Self { fqn: self.fqn.clone(), name: Input::Value(None), records: Input::Value(None) }
    }
}

/// A class's entry that is not live: a tombstone, or a transfer this Worker expects.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ClassRecord {
    Renamed {
        to: String,
        #[serde(default)]
        removable: bool,
    },
    Deleted {
        #[serde(default)]
        removable: bool,
    },
    /// Given to the Worker named `to`; `committed` once its namespace belongs to `to`.
    Transferred {
        to: String,
        #[serde(default)]
        committed: bool,
        #[serde(default)]
        removable: bool,
    },
    /// Expected from the Worker named `from`.
    Expecting { from: String },
}

impl ClassRecord {
    /// Cloudflare reported the tombstone removable: no upload needs to send it again.
    pub fn removable(&self) -> bool {
        match self {
            Self::Renamed { removable, .. }
            | Self::Deleted { removable }
            | Self::Transferred { removable, .. } => *removable,
            Self::Expecting { .. } => false,
        }
    }

    fn set_removable(&mut self) {
        match self {
            Self::Renamed { removable, .. }
            | Self::Deleted { removable }
            | Self::Transferred { removable, .. } => *removable = true,
            Self::Expecting { .. } => {}
        }
    }

    /// Its entry in the `exports` map.
    fn entry(&self) -> Json {
        match self {
            Self::Renamed { to, .. } => {
                json!({ "type": "durable-object", "state": "renamed", "renamed_to": to })
            }
            Self::Deleted { .. } => json!({ "type": "durable-object", "state": "deleted" }),
            Self::Transferred { to, .. } => {
                json!({ "type": "durable-object", "state": "transferred", "transferred_to": to })
            }
            Self::Expecting { from } => json!({
                "type": "durable-object",
                "state": "expecting-transfer",
                "storage": "sqlite",
                "transfer_from": from,
            }),
        }
    }
}

fn live_entry() -> Json {
    json!({ "type": "durable-object", "storage": "sqlite" })
}

/// What one upload sends for the script's Durable Object classes, and what it leaves recorded.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ClassUpload {
    /// The `exports` map, by class.
    pub exports: BTreeMap<String, Json>,
    /// The live entries it sends, sorted.
    pub live: Vec<String>,
    /// Old name → new name: the code exports the new class under the old name too.
    pub aliases: BTreeMap<String, String>,
    /// Where the script's own bindings of a class point instead: the class, and the script
    /// hosting it if not this one.
    pub redirects: BTreeMap<String, (String, Option<String>)>,
    /// Classes the script's bindings may not name yet (a transfer it still expects).
    pub unbound: BTreeSet<String>,
    /// The records afterwards, before the answer marks any removable.
    pub records: BTreeMap<String, ClassRecord>,
    /// What the plan shows under the step.
    pub details: Vec<Detail>,
    /// It takes a step the records do not show yet, so it must be uploaded.
    pub due: bool,
    /// Why the upload must not happen.
    pub refused: Vec<String>,
}

impl ClassUpload {
    fn live(&mut self, class: &str) {
        self.exports.insert(class.to_owned(), live_entry());
        self.live.push(class.to_owned());
    }

    fn record(&mut self, class: &str, record: ClassRecord) {
        self.exports.insert(class.to_owned(), record.entry());
        if let ClassRecord::Transferred { to, .. } = &record {
            self.redirects.insert(class.to_owned(), (class.to_owned(), Some(to.clone())));
        }
        self.records.insert(class.to_owned(), record);
    }

    fn step(&mut self, text: String) {
        self.details.push(Detail::new(text));
        self.due = true;
    }

    /// A record whose change is still declared and was taken: sent until Cloudflare reports
    /// it removable, then kept (so the step is not taken again) and reported done.
    fn keep(&mut self, class: &str, record: &ClassRecord, label: &str) {
        if record.removable() {
            self.records.insert(class.to_owned(), record.clone());
            self.details.push(Detail::new(format!(
                "{label}: done; Cloudflare reports its tombstone removable, so its declaration can go"
            )));
        } else {
            self.record(class, record.clone());
        }
    }
}

/// The upload `news` needs, given what the Worker recorded (`attrs`; none for a create).
pub fn plan(news: &WorkerScript, attrs: Option<&WorkerScriptAttrs>) -> ClassUpload {
    let no_records = BTreeMap::new();
    let no_aliases = BTreeMap::new();
    let records = attrs.map_or(&no_records, |a| &a.class_records);
    let aliases = attrs.map_or(&no_aliases, |a| &a.aliases);
    let recorded_live: BTreeSet<&str> = attrs
        .map(|a| a.durable_object_classes.iter().map(String::as_str).collect())
        .unwrap_or_default();
    let me = attrs.map(|a| a.name.as_str());
    let script = me.unwrap_or("this script");
    let declared: BTreeSet<&str> = news.durable_object_classes.iter().map(String::as_str).collect();

    let mut up = ClassUpload::default();
    let mut changed = BTreeSet::new();
    // Declared classes this upload does not send live: a rename's new name before the rename.
    let mut held = BTreeSet::new();
    // Declared classes another line already explains (an old namespace, or a cancelled
    // transfer): not shown as new.
    let mut explained = BTreeSet::new();

    for change in &news.class_changes {
        let class = change.class();
        if !changed.insert(class) {
            up.refused.push(format!("class {class} has two changes; declare one"));
            continue;
        }
        let other = |record: &ClassRecord| {
            format!("class {class} already has a tombstone ({record:?}) from another change")
        };
        match change {
            ClassChange::Rename { from, to, alias } => {
                let label = format!("class {from} → {to}");
                explained.insert(to.as_str());
                if declared.contains(from.as_str()) {
                    up.refused.push(format!(
                        "{label}: {from} is still declared; declare {to} (its binding too) instead"
                    ));
                }
                match records.get(from) {
                    Some(record @ ClassRecord::Renamed { to: was, removable }) if was == to => {
                        if *alias && aliases.get(from) == Some(to) {
                            if !removable {
                                up.record(from, record.clone());
                            } else {
                                up.records.insert(from.clone(), record.clone());
                            }
                            up.step(format!("{label}: rename, step 3 of 3 (drop the alias)"));
                        } else {
                            up.keep(from, record, &label);
                        }
                    }
                    Some(record) => up.refused.push(other(record)),
                    None if !recorded_live.contains(from.as_str()) => {}
                    None if recorded_live.contains(to.as_str()) => up.refused.push(format!(
                        "{label}: {to} is a class of {script} already; Cloudflare refuses a \
                         rename onto it"
                    )),
                    None if *alias && aliases.get(from) != Some(to) => {
                        up.live(from);
                        up.aliases.insert(from.clone(), to.clone());
                        up.redirects.insert(to.clone(), (from.clone(), None));
                        held.insert(to.as_str());
                        up.step(format!("{label}: rename, step 1 of 3 (alias)"));
                    }
                    None => {
                        up.record(from, ClassRecord::Renamed { to: to.clone(), removable: false });
                        if *alias {
                            up.aliases.insert(from.clone(), to.clone());
                            up.step(format!("{label}: rename, step 2 of 3"));
                        } else {
                            up.step(format!("{label}: rename"));
                        }
                    }
                }
            }
            ClassChange::Delete { class } => {
                let label = format!("class {class}");
                if declared.contains(class.as_str()) {
                    up.refused.push(format!(
                        "{label}: delete_class and durable_object both declare it; keep one"
                    ));
                }
                match records.get(class) {
                    Some(record @ ClassRecord::Deleted { .. }) => up.keep(class, record, &label),
                    Some(record) => up.refused.push(other(record)),
                    None => {
                        up.record(class, ClassRecord::Deleted { removable: false });
                        up.details
                            .push(Detail::destroying(format!("{label}: delete, with its data")));
                        up.due = true;
                    }
                }
            }
            ClassChange::Transfer { class, to } => {
                let label = format!("class {class} → {}", to.fqn);
                match records.get(class) {
                    Some(record @ ClassRecord::Transferred { committed: true, .. }) => {
                        up.keep(class, record, &label);
                    }
                    Some(record @ ClassRecord::Transferred { committed: false, .. }) => {
                        up.record(class, record.clone());
                        up.step(format!("{label}: transfer, step 2 of 3 (commit)"));
                    }
                    Some(record) => up.refused.push(other(record)),
                    None if !recorded_live.contains(class.as_str())
                        && !declared.contains(class.as_str()) =>
                    {
                        up.refused.push(format!("{label}: {script} has no class {class}"));
                    }
                    None => {
                        let expected = matches!(
                            to.record(class),
                            Some(ClassRecord::Expecting { from }) if Some(from.as_str()) == me
                        );
                        match to.name().filter(|_| expected) {
                            Some(target) => {
                                let record = ClassRecord::Transferred {
                                    to: target.to_owned(),
                                    committed: false,
                                    removable: false,
                                };
                                up.record(class, record);
                                up.step(format!("{label}: transfer, step 2 of 3 (commit)"));
                            }
                            None => {
                                up.live(class);
                                up.details.push(Detail::new(format!(
                                    "{label}: transfer waits for {} to expect it",
                                    to.fqn
                                )));
                            }
                        }
                    }
                }
            }
            ClassChange::Receive { class, from } => {
                let label = format!("class {class} ← {}", from.fqn);
                explained.insert(class.as_str());
                match records.get(class) {
                    Some(ClassRecord::Expecting { from: source }) => {
                        let committed = matches!(
                            from.record(class),
                            Some(ClassRecord::Transferred { to, committed: true, .. })
                                if Some(to.as_str()) == me
                        );
                        if committed {
                            up.live(class);
                            up.step(format!("{label}: transfer, step 3 of 3 (bind it)"));
                        } else {
                            up.record(class, ClassRecord::Expecting { from: source.clone() });
                            up.unbound.insert(class.clone());
                            up.details.push(Detail::new(format!(
                                "{label}: transfer waits for {} to commit",
                                from.fqn
                            )));
                        }
                    }
                    Some(record) => up.refused.push(other(record)),
                    None if recorded_live.contains(class.as_str()) => up.live(class),
                    None => match from.name() {
                        Some(source) => {
                            up.record(class, ClassRecord::Expecting { from: source.to_owned() });
                            up.unbound.insert(class.clone());
                            up.step(format!("{label}: transfer, step 1 of 3 (expect it)"));
                        }
                        None => up.refused.push(format!(
                            "{label}: {} has not been deployed; deploy it first",
                            from.fqn
                        )),
                    },
                }
            }
        }
    }

    // Records no declared change covers.
    for (class, record) in records.iter().filter(|(c, _)| !changed.contains(c.as_str())) {
        match record {
            ClassRecord::Expecting { from } => {
                explained.insert(class.as_str());
                if declared.contains(class.as_str()) {
                    up.step(format!(
                        "class {class}: cancel the transfer from {from}; {class} starts empty"
                    ));
                } else {
                    up.step(format!("class {class}: cancel the transfer from {from}"));
                }
            }
            record if record.removable() => {}
            record => {
                if declared.contains(class.as_str()) {
                    up.refused.push(format!(
                        "class {class} has a tombstone ({record:?}); declaring it again would make \
                         it afresh, empty, under a name Cloudflare still tracks. Keep the change \
                         that made the tombstone, or name the class differently"
                    ));
                }
                up.record(class, record.clone());
            }
        }
    }

    // Declared classes, live.
    for class in &declared {
        if up.exports.contains_key(*class) || held.contains(class) {
            continue;
        }
        up.live(class);
        if attrs.is_some() && !recorded_live.contains(class) && !explained.contains(class) {
            up.details.push(Detail::new(format!("class {class}: new")));
        }
    }
    up.live.sort();
    up.live.dedup();

    // A class the last upload sent live, and this one neither keeps nor covers, loses its data.
    for class in recorded_live.iter().filter(|c| !up.exports.contains_key(**c)) {
        up.refused.push(format!(
            "removing Durable Object class {class} from script {script} would delete its data; \
             keep it, rename it (rename_class), transfer it (transfer_class), or delete it with \
             its data (delete_class)"
        ));
    }
    up
}

/// The text of [`ALIAS_MODULE`]: everything `main` exports, plus each alias.
pub fn alias_module(main: &str, aliases: &BTreeMap<String, String>) -> String {
    let main = format!("\"./{main}\"");
    let mut text = format!("export * from {main};\nexport {{ default }} from {main};\n");
    for (old, new) in aliases {
        text.push_str(&format!("export {{ {new} as {old} }} from {main};\n"));
    }
    text
}

/// Marks the records an upload's answer lists in `exports_reconciliation.removable_entries`.
pub fn mark_removable(records: &mut BTreeMap<String, ClassRecord>, answer: &Json) {
    let removable = answer
        .pointer("/exports_reconciliation/removable_entries")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(Json::as_str);
    for class in removable {
        if let Some(record) = records.get_mut(class) {
            record.set_removable();
        }
    }
}

/// Whether any transfer is recorded but not yet seen committed.
pub fn uncommitted(records: &BTreeMap<String, ClassRecord>) -> bool {
    records.values().any(|r| matches!(r, ClassRecord::Transferred { committed: false, .. }))
}

/// Marks each transfer committed whose class's namespace now belongs to its target, by the
/// account's namespace list.
pub fn mark_committed(records: &mut BTreeMap<String, ClassRecord>, namespaces: &[Json]) {
    for (class, record) in records.iter_mut() {
        if let ClassRecord::Transferred { to, committed, .. } = record {
            let moved = namespaces.iter().any(|n| {
                n.get("class").and_then(Json::as_str) == Some(class.as_str())
                    && n.get("script").and_then(Json::as_str) == Some(to.as_str())
            });
            *committed = *committed || moved;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Module;

    fn script(classes: &[&str], changes: Vec<ClassChange>) -> WorkerScript {
        let mut script =
            WorkerScript::new(Module::text("index.js", "export default {}"), "2026-11-01");
        for class in classes {
            script = script.durable_object(class.to_uppercase(), *class);
        }
        script.class_changes = changes;
        script
    }

    fn attrs(
        live: &[&str],
        records: &[(&str, ClassRecord)],
        aliases: &[(&str, &str)],
    ) -> WorkerScriptAttrs {
        let records: BTreeMap<&str, &ClassRecord> = records.iter().map(|(c, r)| (*c, r)).collect();
        let aliases: BTreeMap<&str, &str> = aliases.iter().copied().collect();
        serde_json::from_value(json!({
            "name": "me",
            "durable_object_classes": live,
            "class_records": records,
            "aliases": aliases,
        }))
        .unwrap()
    }

    fn peer(fqn: &str, name: Option<&str>, records: &[(&str, ClassRecord)]) -> Peer {
        let records: BTreeMap<String, ClassRecord> =
            records.iter().map(|(c, r)| ((*c).to_owned(), r.clone())).collect();
        Peer {
            fqn: fqn.into(),
            name: Input::Value(name.map(str::to_owned)),
            records: Input::Value(name.map(|_| records)),
        }
    }

    fn rename(alias: bool) -> ClassChange {
        ClassChange::Rename { from: "A".into(), to: "B".into(), alias }
    }

    fn renamed(removable: bool) -> ClassRecord {
        ClassRecord::Renamed { to: "B".into(), removable }
    }

    fn exports(up: &ClassUpload) -> Json {
        Json::Object(up.exports.clone().into_iter().collect())
    }

    fn texts(up: &ClassUpload) -> Vec<&str> {
        up.details.iter().map(|d| d.text.as_str()).collect()
    }

    const LIVE: &str = r#"{"type":"durable-object","storage":"sqlite"}"#;

    fn live() -> Json {
        serde_json::from_str(LIVE).unwrap()
    }

    fn tomb_renamed() -> Json {
        json!({ "type": "durable-object", "state": "renamed", "renamed_to": "B" })
    }

    #[test]
    fn an_aliased_rename_takes_three_uploads() {
        let news = script(&["B"], vec![rename(true)]);

        let up = plan(&news, Some(&attrs(&["A"], &[], &[])));
        assert_eq!(exports(&up), json!({ "A": live() }));
        assert_eq!(up.live, ["A"]);
        assert_eq!(up.aliases, BTreeMap::from([("A".into(), "B".into())]));
        assert_eq!(up.redirects.get("B"), Some(&("A".to_owned(), None)));
        assert_eq!(texts(&up), ["class A → B: rename, step 1 of 3 (alias)"]);
        assert!(up.due && up.refused.is_empty(), "{up:?}");

        let up = plan(&news, Some(&attrs(&["A"], &[], &[("A", "B")])));
        assert_eq!(exports(&up), json!({ "A": tomb_renamed(), "B": live() }));
        assert_eq!(up.live, ["B"]);
        assert_eq!(up.aliases.len(), 1);
        assert!(up.redirects.is_empty());
        assert_eq!(up.records, BTreeMap::from([("A".into(), renamed(false))]));
        assert_eq!(texts(&up), ["class A → B: rename, step 2 of 3"]);
        assert!(up.due && up.refused.is_empty(), "{up:?}");

        let up = plan(&news, Some(&attrs(&["B"], &[("A", renamed(false))], &[("A", "B")])));
        assert_eq!(exports(&up), json!({ "A": tomb_renamed(), "B": live() }));
        assert!(up.aliases.is_empty());
        assert_eq!(texts(&up), ["class A → B: rename, step 3 of 3 (drop the alias)"]);
        assert!(up.due);

        // Done: the tombstone is sent until removable, and no step is due.
        let up = plan(&news, Some(&attrs(&["B"], &[("A", renamed(false))], &[])));
        assert_eq!(exports(&up), json!({ "A": tomb_renamed(), "B": live() }));
        assert!(texts(&up).is_empty() && !up.due && up.refused.is_empty(), "{up:?}");

        let up = plan(&news, Some(&attrs(&["B"], &[("A", renamed(true))], &[])));
        assert_eq!(exports(&up), json!({ "B": live() }));
        assert_eq!(up.records, BTreeMap::from([("A".into(), renamed(true))]));
        assert_eq!(
            texts(&up),
            ["class A → B: done; Cloudflare reports its tombstone removable, so its declaration \
              can go"]
        );
        assert!(!up.due);

        // Once the declaration goes, so does the removable record; one not removable stays.
        let gone = script(&["B"], vec![]);
        let up = plan(&gone, Some(&attrs(&["B"], &[("A", renamed(true))], &[])));
        assert!(up.records.is_empty() && texts(&up).is_empty() && !up.due);
        let up = plan(&gone, Some(&attrs(&["B"], &[("A", renamed(false))], &[])));
        assert_eq!(exports(&up), json!({ "A": tomb_renamed(), "B": live() }));
        assert!(!up.due && up.refused.is_empty(), "{up:?}");
    }

    #[test]
    fn a_plain_rename_takes_one_upload() {
        let up = plan(&script(&["B"], vec![rename(false)]), Some(&attrs(&["A"], &[], &[])));
        assert_eq!(exports(&up), json!({ "A": tomb_renamed(), "B": live() }));
        assert!(up.aliases.is_empty());
        assert_eq!(texts(&up), ["class A → B: rename"]);
        assert!(up.due);
    }

    #[test]
    fn a_delete_destroys_once_and_is_then_kept_as_a_tombstone() {
        let delete = || vec![ClassChange::Delete { class: "C".into() }];
        let up = plan(&script(&["A"], delete()), Some(&attrs(&["A", "C"], &[], &[])));
        assert_eq!(
            exports(&up),
            json!({ "A": live(), "C": { "type": "durable-object", "state": "deleted" } })
        );
        assert_eq!(up.details, [Detail::destroying("class C: delete, with its data")]);
        assert!(up.due);

        let deleted = ClassRecord::Deleted { removable: false };
        let up = plan(&script(&["A"], delete()), Some(&attrs(&["A"], &[("C", deleted)], &[])));
        assert!(up.details.is_empty() && !up.due && up.exports.contains_key("C"));
    }

    #[test]
    fn a_transfer_commits_once_the_target_expects_it_and_the_target_binds_after() {
        let expecting = ClassRecord::Expecting { from: "me".into() };
        let give = |target: Peer| vec![ClassChange::Transfer { class: "W".into(), to: target }];

        let up = plan(
            &script(&["W"], give(peer("shop", Some("t"), &[]))),
            Some(&attrs(&["W"], &[], &[])),
        );
        assert_eq!(exports(&up), json!({ "W": live() }));
        assert_eq!(texts(&up), ["class W → shop: transfer waits for shop to expect it"]);
        assert!(!up.due);

        let target = peer("shop", Some("t"), &[("W", expecting)]);
        let up = plan(&script(&["W"], give(target)), Some(&attrs(&["W"], &[], &[])));
        assert_eq!(
            exports(&up),
            json!({ "W": { "type": "durable-object", "state": "transferred", "transferred_to": "t" } })
        );
        assert_eq!(up.redirects.get("W"), Some(&("W".to_owned(), Some("t".to_owned()))));
        assert!(up.live.is_empty());
        assert_eq!(texts(&up), ["class W → shop: transfer, step 2 of 3 (commit)"]);
        assert!(up.due);

        // The target: expect, wait, bind.
        let take = |source: Peer| vec![ClassChange::Receive { class: "W".into(), from: source }];
        let up = plan(&script(&["W"], take(peer("api", None, &[]))), Some(&attrs(&[], &[], &[])));
        assert!(up.refused.iter().any(|r| r.contains("deploy it first")), "{up:?}");

        let up = plan(&script(&["W"], take(peer("api", Some("s"), &[]))), None);
        let entry = json!({ "type": "durable-object", "state": "expecting-transfer",
                            "storage": "sqlite", "transfer_from": "s" });
        assert_eq!(exports(&up), json!({ "W": entry }));
        assert!(up.unbound.contains("W") && up.live.is_empty());
        assert_eq!(texts(&up), ["class W ← api: transfer, step 1 of 3 (expect it)"]);
        assert!(up.due);

        let expects = ClassRecord::Expecting { from: "s".into() };
        let source = peer("api", Some("s"), &[]);
        let up =
            plan(&script(&["W"], take(source)), Some(&attrs(&[], &[("W", expects.clone())], &[])));
        assert_eq!(exports(&up), json!({ "W": entry }));
        assert_eq!(texts(&up), ["class W ← api: transfer waits for api to commit"]);
        assert!(!up.due && up.unbound.contains("W"));

        let committed =
            ClassRecord::Transferred { to: "me".into(), committed: true, removable: false };
        let source = peer("api", Some("s"), &[("W", committed)]);
        let up = plan(&script(&["W"], take(source)), Some(&attrs(&[], &[("W", expects)], &[])));
        assert_eq!(exports(&up), json!({ "W": live() }));
        assert!(up.records.is_empty() && up.unbound.is_empty());
        assert_eq!(texts(&up), ["class W ← api: transfer, step 3 of 3 (bind it)"]);
        assert!(up.due);
    }

    #[test]
    fn dropping_an_expected_transfer_cancels_it() {
        let expects = ClassRecord::Expecting { from: "s".into() };
        let up = plan(&script(&[], vec![]), Some(&attrs(&[], &[("W", expects.clone())], &[])));
        assert!(up.exports.is_empty() && up.records.is_empty());
        assert_eq!(texts(&up), ["class W: cancel the transfer from s"]);
        assert!(up.due);

        let up = plan(&script(&["W"], vec![]), Some(&attrs(&[], &[("W", expects)], &[])));
        assert_eq!(exports(&up), json!({ "W": live() }));
        assert_eq!(texts(&up), ["class W: cancel the transfer from s; W starts empty"]);
    }

    #[test]
    fn a_tombstone_of_a_transfer_points_the_bindings_at_the_target() {
        let given = ClassRecord::Transferred { to: "t".into(), committed: true, removable: false };
        let up = plan(&script(&[], vec![]), Some(&attrs(&[], &[("W", given)], &[])));
        assert!(up.exports.contains_key("W") && !up.due);
        assert_eq!(up.redirects.get("W"), Some(&("W".to_owned(), Some("t".to_owned()))));
    }

    #[test]
    fn a_new_class_shows_on_an_update_only() {
        let up = plan(&script(&["A", "N"], vec![]), Some(&attrs(&["A"], &[], &[])));
        assert_eq!(texts(&up), ["class N: new"]);
        assert!(!up.due);
        assert!(plan(&script(&["A"], vec![]), None).details.is_empty());
    }

    #[test]
    fn changes_that_would_lose_or_confuse_data_are_refused() {
        let refused = |news: WorkerScript, attrs: WorkerScriptAttrs| {
            plan(&news, Some(&attrs)).refused.join("; ")
        };

        let dropped = refused(script(&["A"], vec![]), attrs(&["A", "C"], &[], &[]));
        assert!(
            dropped
                .contains("removing Durable Object class C from script me would delete its data"),
            "{dropped}"
        );

        let deleted = ClassRecord::Deleted { removable: false };
        let again = refused(script(&["C"], vec![]), attrs(&[], &[("C", deleted)], &[]));
        assert!(again.contains("class C has a tombstone"), "{again}");

        let both = refused(
            script(&["C"], vec![ClassChange::Delete { class: "C".into() }]),
            attrs(&["C"], &[], &[]),
        );
        assert!(both.contains("delete_class and durable_object both declare it"), "{both}");

        let occupied = refused(script(&["B"], vec![rename(false)]), attrs(&["A", "B"], &[], &[]));
        assert!(occupied.contains("Cloudflare refuses a rename onto it"), "{occupied}");

        let kept = refused(script(&["A", "B"], vec![rename(false)]), attrs(&["A"], &[], &[]));
        assert!(kept.contains("A is still declared"), "{kept}");

        let twice = vec![
            ClassChange::Delete { class: "C".into() },
            ClassChange::Delete { class: "C".into() },
        ];
        let twice = refused(script(&[], twice), attrs(&["C"], &[], &[]));
        assert!(twice.contains("class C has two changes"), "{twice}");
    }

    #[test]
    fn the_alias_module_reexports_the_main_module() {
        let aliases = BTreeMap::from([("Counter".to_owned(), "CounterV2".to_owned())]);
        assert_eq!(
            alias_module("index.js", &aliases),
            "export * from \"./index.js\";\nexport { default } from \"./index.js\";\n\
             export { CounterV2 as Counter } from \"./index.js\";\n"
        );
    }

    #[test]
    fn the_answer_marks_tombstones_removable_and_the_namespace_list_commits_transfers() {
        let mut records = BTreeMap::from([
            ("A".to_owned(), renamed(false)),
            (
                "W".to_owned(),
                ClassRecord::Transferred { to: "t".into(), committed: false, removable: false },
            ),
        ]);
        mark_removable(
            &mut records,
            &json!({ "exports_reconciliation": { "removable_entries": ["A"] } }),
        );
        assert_eq!(records.get("A"), Some(&renamed(true)));
        assert!(uncommitted(&records));
        mark_committed(&mut records, &[json!({ "class": "W", "script": "elsewhere" })]);
        assert!(uncommitted(&records));
        mark_committed(&mut records, &[json!({ "class": "W", "script": "t" })]);
        assert!(!uncommitted(&records));
    }
}
