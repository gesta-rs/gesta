//! Sealing at ingress: what a command's sealed values need before its transaction, the keyed
//! view its fingerprint is computed over, sealing each plain value into a box, and the backstop
//! that refuses a plain value anywhere a commit stores or sends.
//!
//! Plaintext exists only here and in reveals. Nothing in this module quotes a value in an error.

use std::collections::{BTreeMap, BTreeSet};

use gesta_core::sealed::{self, Form, SEALED, Sentinel, Subject};
use gesta_core::{Json, SealedError, canonical_json};

use crate::HostError;
use crate::vault::{DataKey, Entropy};

/// What a command's plain sealed values need: the named subjects whose keys must be fetched
/// before its transaction, and whether the object seals under its own subject.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SealPlan {
    named: BTreeSet<String>,
    own: bool,
}

impl SealPlan {
    /// The named subjects to fetch keys for, as `s:{subject}`, each once.
    pub fn named(&self) -> impl Iterator<Item = &str> {
        self.named.iter().map(String::as_str)
    }

    /// Whether a value is sealed under the object's own subject.
    pub fn own(&self) -> bool {
        self.own
    }

    /// Whether anything is sealed at all.
    pub fn seals(&self) -> bool {
        self.own || !self.named.is_empty()
    }
}

/// Check what a client sent and list what sealing it needs. A client sends only the `plain`
/// form, under `s:` subjects and `own`. Boxes, `o:` subjects and the `forgotten` form are the
/// object's to write: a box a client read and sent back would land in an object its subject
/// never wrote to, where a view's reveal hook could open it for a caller it trusts. A box moves
/// only where the model's own code (a policy, a saga) carries it.
pub fn plan(value: &Json, max_subjects: usize) -> Result<SealPlan, HostError> {
    plan_with(value, max_subjects, false)
}

/// [`plan`] for a value bound for stored history from inside the model: a rewrite's replacement
/// ([`gesta_core::Rewrite`]). Its boxes stay as they are, under any subject, since a replacement
/// may carry them over from the events it reads. Its plain values are as a client's.
pub fn plan_stored(value: &Json, max_subjects: usize) -> Result<SealPlan, HostError> {
    plan_with(value, max_subjects, true)
}

fn plan_with(value: &Json, max_subjects: usize, boxes: bool) -> Result<SealPlan, HostError> {
    let mut plan = SealPlan::default();
    sealed::visit(value, &mut |json: &Json| -> Result<(), HostError> {
        let found = read(json)?;
        let object = matches!(Subject::parse(found.to)?, Subject::Object(_));
        if object && !(boxes && matches!(found.form, Form::Box(_))) {
            return Err(SealedError::Malformed("`o:` subjects are written by the object").into());
        }
        match found.form {
            Form::Forgotten => {
                Err(SealedError::Malformed("a forgotten value is only ever read").into())
            }
            Form::Box(_) if boxes && found.to != "own" => Ok(()),
            Form::Box(_) => Err(SealedError::Malformed(
                "a box is written by the object: send the value as `plain`",
            )
            .into()),
            Form::Plain(_) if found.to == "own" => {
                plan.own = true;
                Ok(())
            }
            Form::Plain(_) => {
                plan.named.insert(found.to.to_owned());
                Ok(())
            }
        }
    })?;
    if plan.named.len() > max_subjects {
        return Err(HostError::TooManySubjects { subjects: plan.named.len(), limit: max_subjects });
    }
    Ok(plan)
}

fn read(json: &Json) -> Result<Sentinel<'_>, HostError> {
    match sealed::sentinel(json) {
        Some(found) => Ok(found?),
        None => Err(HostError::corrupt("a visited value is not a sentinel")),
    }
}

/// The plan of a value that seals nothing: a command from inside the model.
pub(crate) static NO_PLAN: SealPlan = SealPlan { named: BTreeSet::new(), own: false };

/// The data keys a command seals under, by its `to`: `s:{subject}` or `own`. For a rewrite, also
/// the named subjects found forgotten: a value sealed under one gets a key made for it alone.
#[derive(Clone, Default)]
pub struct SealKeys {
    keys: BTreeMap<String, DataKey>,
    forgotten: BTreeSet<String>,
}

/// No keys: what a command that seals nothing, or only under its own subject, is handed.
pub(crate) static NO_KEYS: SealKeys =
    SealKeys { keys: BTreeMap::new(), forgotten: BTreeSet::new() };

impl SealKeys {
    pub fn insert(&mut self, to: impl Into<String>, key: DataKey) {
        self.keys.insert(to.into(), key);
    }

    /// Record that `to`'s key object answered it forgotten.
    pub fn forgotten(&mut self, to: impl Into<String>) {
        self.forgotten.insert(to.into());
    }

    /// Whether `to`'s key, or that it was forgotten, is in hand.
    pub fn has(&self, to: &str) -> bool {
        self.keys.contains_key(to) || self.forgotten.contains(to)
    }

    pub(crate) fn is_forgotten(&self, to: &str) -> bool {
        self.forgotten.contains(to) && !self.keys.contains_key(to)
    }

    /// `to`'s key, if it is in hand.
    pub(crate) fn held(&self, to: &str) -> Option<&DataKey> {
        self.keys.get(to)
    }

    fn get(&self, to: &str) -> Result<&DataKey, HostError> {
        self.keys
            .get(to)
            .ok_or_else(|| HostError::VaultUnavailable(format!("the key of {to} was not fetched")))
    }
}

/// `value` with each plain value replaced by an HMAC of its canonical JSON under its subject's
/// key: what a command's fingerprint is computed over. Without the key it cannot be recomputed,
/// so a receipt cannot confirm a guessed value once its subject is forgotten.
pub fn fingerprint_view(value: &Json, keys: &SealKeys) -> Result<Json, HostError> {
    let mut view = value.clone();
    sealed::visit_mut(&mut view, &mut |json: &mut Json| -> Result<(), HostError> {
        let found = read(json)?;
        if let Form::Plain(plain) = found.form {
            let hmac = keys.get(found.to)?.fingerprint(canonical_json(plain).as_bytes());
            let to = found.to.to_owned();
            *json = serde_json::json!({ SEALED: { "to": to, "hmac": hmac } });
        }
        Ok(())
    })?;
    Ok(view)
}

/// Where a command's values are sealed: its model, the object it reaches and its id. Each value's
/// place in the command completes its site ([`Entropy::fill`]).
#[derive(Clone, Copy, Debug)]
pub struct Site<'a> {
    pub model: &'a str,
    pub object: &'a str,
    pub command_id: &'a str,
}

/// Seal each plain value in `value` into a box under its subject's key. `own` becomes
/// `o:{object}`. Boxes are left as they are. Runs once per command: stored bytes never change.
pub fn seal(
    value: &mut Json,
    site: &Site<'_>,
    keys: &SealKeys,
    entropy: &dyn Entropy,
) -> Result<(), HostError> {
    let mut n = 0usize;
    sealed::visit_mut(value, &mut |json: &mut Json| -> Result<(), HostError> {
        let found = read(json)?;
        let Form::Plain(plain) = found.form else { return Ok(()) };
        let key = keys.get(found.to)?;
        let to = if found.to == "own" { format!("o:{}", site.object) } else { found.to.to_owned() };
        let place = format!("{}\0{}\0{n}", site.object, site.command_id);
        n += 1;
        let boxed = key.seal(site.model, &to, canonical_json(plain).as_bytes(), entropy, &place)?;
        *json = serde_json::json!({ SEALED: { "to": to, "box": boxed } });
        Ok(())
    })
}

/// The backstop: refuse a value `object` would store or send as `what` if it holds a plain sealed value,
/// or a sentinel too malformed to tell. `text` is the value as stored; only text that names
/// the sentinel is walked. A string that names it and parses as JSON (a projection's SQL
/// parameter) is read as the JSON it holds.
pub fn check_stored(object: &str, what: &str, text: &str, value: &Json) -> Result<(), HostError> {
    if text.contains(SEALED) && holds_plain(value) {
        return Err(HostError::Unsealed { what: format!("{object} {what}") });
    }
    Ok(())
}

fn holds_plain(value: &Json) -> bool {
    match value {
        Json::Object(object) if object.contains_key(SEALED) => !matches!(
            sealed::sentinel(value),
            Some(Ok(Sentinel { form: Form::Box(_) | Form::Forgotten, .. }))
        ),
        Json::Object(object) => object.values().any(holds_plain),
        Json::Array(items) => items.iter().any(holds_plain),
        Json::String(text) if text.contains(SEALED) => {
            serde_json::from_str::<Json>(text).is_ok_and(|inner| holds_plain(&inner))
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use sha2::{Digest, Sha256};

    /// Bytes from the label alone, as memory's entropy derives them.
    struct Labelled;

    impl Entropy for Labelled {
        fn fill(&self, label: &str, out: &mut [u8]) -> Result<(), String> {
            let digest = Sha256::digest(label.as_bytes());
            for (b, d) in out.iter_mut().zip(digest.iter().cycle()) {
                *b = *d;
            }
            Ok(())
        }
    }

    fn plain(to: &str, value: Json) -> Json {
        json!({"$gesta:sealed": {"to": to, "plain": value}})
    }

    fn key(to: &str) -> DataKey {
        DataKey::generate("Bank", to, &Labelled).unwrap()
    }

    fn keys() -> SealKeys {
        let mut keys = SealKeys::default();
        keys.insert("s:x", key("s:x"));
        keys.insert("s:y", key("s:y"));
        keys.insert("own", key("o:Bank.agg:Account/a-1"));
        keys
    }

    const SITE: Site<'static> =
        Site { model: "Bank", object: "Bank.agg:Account/a-1", command_id: "c-1" };

    #[test]
    fn a_plan_lists_the_named_subjects_to_fetch_and_whether_the_object_seals_its_own() {
        let doc = json!({
            "a": plain("s:x", json!("Ada")),
            "b": [plain("own", json!(1)), plain("s:y", json!(2)), plain("s:x", json!(3))],
        });
        let planned = plan(&doc, 16).unwrap();
        assert_eq!(planned.named().collect::<Vec<_>>(), ["s:x", "s:y"]);
        assert!(planned.own());
        assert!(planned.seals());
        assert!(!plan(&json!({"n": 1}), 16).unwrap().seals());
    }

    /// A rewrite's replacement may carry boxes over from stored history, under any subject.
    /// Its plain values are planned as a client's are.
    #[test]
    fn a_stored_values_plan_lets_its_boxes_through_and_lists_its_plain_values() {
        let doc = json!({
            "kept": {"$gesta:sealed": {"to": "s:z", "box": "v1.A.A"}},
            "own": {"$gesta:sealed": {"to": "o:Bank.agg:Account/a-2", "box": "v1.A.A"}},
            "new": [plain("own", json!(1)), plain("s:y", json!(2))],
        });
        let planned = plan_stored(&doc, 16).unwrap();
        assert_eq!(planned.named().collect::<Vec<_>>(), ["s:y"]);
        assert!(planned.own());
        assert!(
            !plan_stored(&json!({"$gesta:sealed": {"to": "s:z", "box": "v1.A.A"}}), 16)
                .unwrap()
                .seals()
        );
        let refused = [
            json!([{"$gesta:sealed": {"to": "o:Bank.agg:Account/a-2", "plain": "secret"}}]),
            json!({"$gesta:sealed": {"to": "own", "box": "v1.secret.secret"}}),
            json!({"$gesta:sealed": {"to": "s:x", "forgotten": true}}),
        ];
        for doc in refused {
            let error = plan_stored(&doc, 16).unwrap_err();
            assert_eq!(error.status(), 400, "{doc}: {error}");
            assert!(!error.to_string().contains("secret"), "{error}");
        }
    }

    /// A key made to seal under a forgotten subject is not the key that was forgotten, even
    /// where bytes come from labels.
    #[test]
    fn a_discarded_key_is_never_the_subjects_own() {
        let discarded = DataKey::discarded("Bank", "s:x", "here", &Labelled).unwrap();
        let other = DataKey::discarded("Bank", "s:x", "there", &Labelled).unwrap();
        let boxed = discarded.seal("Bank", "s:x", b"\"v\"", &Labelled, "site").unwrap();
        assert!(key("s:x").open("Bank", "s:x", &boxed).is_err());
        assert!(other.open("Bank", "s:x", &boxed).is_err());
        assert!(discarded.open("Bank", "s:x", &boxed).is_ok());
    }

    #[test]
    fn a_plan_refuses_what_a_client_may_not_send_without_quoting_it() {
        let refused = [
            json!({"$gesta:sealed": {"to": "s:x", "plain": "secret", "box": "v1.A.A"}}),
            json!({"v": {"$gesta:sealed": {"to": "s:no spaces", "plain": "secret"}}}),
            json!([{"$gesta:sealed": {"to": "o:Bank.agg:Account/a-2", "plain": "secret"}}]),
            json!({"$gesta:sealed": {"to": "o:Bank.agg:Account/a-2", "box": "v1.A.A"}}),
            json!({"c": {"$gesta:sealed": {"to": "s:z", "box": "v1.secret.secret"}}}),
            json!({"$gesta:sealed": {"to": "own", "box": "v1.secret.secret"}}),
            json!({"$gesta:sealed": {"to": "s:x", "forgotten": true}}),
        ];
        for doc in refused {
            let error = plan(&doc, 16).unwrap_err();
            assert_eq!(error.status(), 400, "{doc}: {error}");
            assert!(!error.to_string().contains("secret"), "{error}");
        }
        let many: Vec<Json> = (0..17).map(|n| plain(&format!("s:p{n}"), json!(n))).collect();
        assert_eq!(
            plan(&Json::Array(many.clone()), 16).unwrap_err(),
            HostError::TooManySubjects { subjects: 17, limit: 16 }
        );
        assert!(plan(&Json::Array(many[..16].to_vec()), 16).is_ok());
    }

    #[test]
    fn the_fingerprint_view_replaces_each_plain_value_with_a_hmac_under_its_subjects_key() {
        let doc = |name: &str| json!({"n": 1, "who": plain("s:x", json!(name)), "me": plain("own", json!(2))});
        let view = fingerprint_view(&doc("Ada"), &keys()).unwrap();
        assert_eq!(view, fingerprint_view(&doc("Ada"), &keys()).unwrap());
        assert_ne!(view, fingerprint_view(&doc("Bob"), &keys()).unwrap());
        assert!(!view.to_string().contains("Ada"), "{view}");
        assert_eq!(view["n"], 1);
        // Under another key, the same plaintext gives another view.
        let mut other = keys();
        other.insert("s:x", DataKey::generate("Bank", "s:other", &Labelled).unwrap());
        assert_ne!(view, fingerprint_view(&doc("Ada"), &other).unwrap());
        // A key that was never fetched is the platform's error, not the caller's.
        let missing = fingerprint_view(&json!(plain("s:q", json!(1))), &keys()).unwrap_err();
        assert_eq!(missing.status(), 503);
    }

    #[test]
    fn sealing_turns_every_plain_value_into_a_box_that_opens_only_under_its_subject() {
        let mut doc = json!({
            "who": plain("s:x", json!({"name": "Ada", "age": 36})),
            "memo": plain("own", json!("lunch")),
            "kept": {"$gesta:sealed": {"to": "s:z", "box": "v1.AAAA.AAAA"}},
        });
        seal(&mut doc, &SITE, &keys(), &Labelled).unwrap();
        assert!(!doc.to_string().contains("Ada") && !doc.to_string().contains("lunch"), "{doc}");
        assert_eq!(doc["kept"], json!({"$gesta:sealed": {"to": "s:z", "box": "v1.AAAA.AAAA"}}));

        let who = doc["who"]["$gesta:sealed"].clone();
        assert_eq!(who["to"], "s:x");
        let opened = key("s:x").open("Bank", "s:x", who["box"].as_str().unwrap()).unwrap();
        assert_eq!(opened, br#"{"age":36,"name":"Ada"}"#);

        // `own` becomes the object's subject, so a copy anywhere names where its key lives.
        let memo = doc["memo"]["$gesta:sealed"].clone();
        assert_eq!(memo["to"], "o:Bank.agg:Account/a-1");
        let own = key("o:Bank.agg:Account/a-1");
        let opened = own.open("Bank", "o:Bank.agg:Account/a-1", memo["box"].as_str().unwrap());
        assert_eq!(opened.unwrap(), br#""lunch""#);

        // Each value has its own site, so two equal values seal to different boxes.
        let mut twice = json!([plain("s:x", json!(1)), plain("s:x", json!(1))]);
        seal(&mut twice, &SITE, &keys(), &Labelled).unwrap();
        assert_ne!(twice[0], twice[1]);
        // The same command seals alike every time under memory's entropy.
        let mut again = json!([plain("s:x", json!(1)), plain("s:x", json!(1))]);
        seal(&mut again, &SITE, &keys(), &Labelled).unwrap();
        assert_eq!(twice, again);
    }

    #[test]
    fn a_stored_value_holding_a_plain_or_malformed_sentinel_is_refused() {
        let check = |value: Json| {
            let text = value.to_string();
            check_stored("Bank.agg:Account/a-1", "event", &text, &value)
        };
        assert_eq!(check(json!({"n": 1})), Ok(()));
        assert_eq!(check(json!({"v": {"$gesta:sealed": {"to": "s:x", "box": "v1.A.A"}}})), Ok(()));
        assert_eq!(check(json!({"$gesta:sealed": {"to": "s:x", "forgotten": true}})), Ok(()));
        // A sentinel written as text (a projection's SQL parameter) is read as what it holds.
        let boxed = json!({"$gesta:sealed": {"to": "s:x", "box": "v1.A.A"}}).to_string();
        assert_eq!(check(json!({"params": [boxed]})), Ok(()));
        assert_eq!(check(json!({"doc": "mentions $gesta:sealed in prose"})), Ok(()));
        for bad in [
            json!({"v": [plain("s:x", json!("Ada"))]}),
            json!({"$gesta:sealed": {"to": "s:x"}}),
            json!({"params": [plain("own", json!("Ada")).to_string()]}),
        ] {
            let error = check(bad).unwrap_err();
            assert_eq!(error, HostError::Unsealed { what: "Bank.agg:Account/a-1 event".into() });
            assert_eq!(error.status(), 500);
            assert!(!error.to_string().contains("Ada"));
        }
    }
}
