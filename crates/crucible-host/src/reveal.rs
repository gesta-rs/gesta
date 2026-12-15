//! Reveals: what sealed values hold, as their subjects' holders open them.
//!
//! A reveal groups values by subject and asks each subject's holder once: the key object for
//! `s:{subject}`, the aggregate for `o:{object}`. The holder opens the boxes with the key it
//! holds ([`crate::Object::reveal`]) and answers what each holds. It never makes a key and never
//! reads the sealing cache, so a forget is seen at once. The caller never sees a key.

use std::collections::BTreeMap;

use crucible_core::sealed::{self, Form, SEALED, Subject};
use crucible_core::{Address, Json, Model, ObjectKind};
use serde::{Deserialize, Serialize};

use crate::KeyAnswer;
use crate::vault::{Roots, VaultError};

/// What a sealed value holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", content = "value", rename_all = "snake_case")]
pub enum Revealed<T> {
    Value(T),
    /// Its subject was forgotten: the value is gone for good.
    Forgotten,
}

/// Why a sealed value could not be revealed. Messages never hold a value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(tag = "error", content = "detail", rename_all = "snake_case")]
pub enum RevealError {
    /// The box does not open under its subject's key: altered, moved from another subject, or
    /// not a value crucible sealed.
    #[error("the sealed value was altered, or is not one crucible sealed")]
    Tampered,
    /// The key is wrapped by a root the vault does not hold (by its id).
    #[error("the key is wrapped by root {0}, which the vault does not hold")]
    UnknownRoot(String),
    /// The subject's holder could not be asked.
    #[error("the key's holder could not be asked: {0}")]
    Unavailable(String),
}

/// One value's answer.
pub type Answer = Result<Revealed<Json>, RevealError>;

/// A subject's holder, and the boxes a reveal asks it to open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holder {
    pub address: Address,
    pub to: String,
    pub boxes: Vec<String>,
}

#[derive(Debug)]
enum Slot {
    Done(Answer),
    Ask { holder: usize, index: usize },
}

/// A reveal of several values: the holders to ask, once each ([`plan`]).
#[derive(Debug)]
pub struct RevealPlan {
    slots: Vec<Slot>,
    holders: Vec<Holder>,
}

impl RevealPlan {
    pub fn holders(&self) -> &[Holder] {
        &self.holders
    }

    /// Each value's answer, in the order planned, from each holder's answer in
    /// [`RevealPlan::holders`] order (or why it could not be asked).
    pub fn finish(self, answers: Vec<Result<Vec<Answer>, RevealError>>) -> Vec<Answer> {
        let unasked = || Err(RevealError::Unavailable("not asked".into()));
        self.slots
            .into_iter()
            .map(|slot| match slot {
                Slot::Done(answer) => answer,
                Slot::Ask { holder, index } => match answers.get(holder) {
                    Some(Ok(opened)) => opened.get(index).cloned().unwrap_or_else(unasked),
                    Some(Err(error)) => Err(error.clone()),
                    None => unasked(),
                },
            })
            .collect()
    }
}

/// The object holding the key of `to`, if it is one of `model`'s: a key object for
/// `s:{subject}`, an aggregate instance for `o:{object}`.
pub fn holder(model: &Model, to: &str) -> Option<Address> {
    let address = match Subject::parse(to).ok()? {
        Subject::Named(subject) => Address::key(subject),
        Subject::Object(name) => model.parse_object_name(name)?,
        Subject::Own => return None,
    };
    let held = matches!(address.kind, ObjectKind::Key | ObjectKind::Aggregate);
    (held && model.contains(&address)).then_some(address)
}

/// Plan a reveal of `values`, each a sealed value's wire form. A `forgotten` value answers
/// forgotten; anything but a box under a subject of `model` answers [`RevealError::Tampered`].
pub fn plan(model: &Model, values: &[Json]) -> RevealPlan {
    let mut holders: Vec<Holder> = Vec::new();
    let mut by_subject: BTreeMap<String, usize> = BTreeMap::new();
    let slots = values
        .iter()
        .map(|value| {
            let Some(Ok(sentinel)) = sealed::sentinel(value) else {
                return Slot::Done(Err(RevealError::Tampered));
            };
            let boxed = match sentinel.form {
                Form::Box(boxed) => boxed,
                Form::Forgotten => return Slot::Done(Ok(Revealed::Forgotten)),
                Form::Plain(_) => return Slot::Done(Err(RevealError::Tampered)),
            };
            let Some(address) = holder(model, sentinel.to) else {
                return Slot::Done(Err(RevealError::Tampered));
            };
            let at = *by_subject.entry(sentinel.to.to_owned()).or_insert_with(|| {
                holders.push(Holder { address, to: sentinel.to.to_owned(), boxes: Vec::new() });
                holders.len() - 1
            });
            let Some(holder) = holders.get_mut(at) else {
                return Slot::Done(Err(RevealError::Unavailable("no holder".into())));
            };
            holder.boxes.push(boxed.to_owned());
            Slot::Ask { holder: at, index: holder.boxes.len() - 1 }
        })
        .collect();
    RevealPlan { slots, holders }
}

/// Open `boxes`, sealed under `to`, with what its holder keeps (`answer`): run by the holder.
/// A key never made (`Absent`) means no box crucible sealed names it: tampered.
pub fn open(
    model: &str,
    to: &str,
    answer: &KeyAnswer,
    roots: &Roots,
    boxes: &[String],
) -> Vec<Answer> {
    let key = match answer {
        KeyAnswer::Forgotten => return vec![Ok(Revealed::Forgotten); boxes.len()],
        KeyAnswer::Absent => return vec![Err(RevealError::Tampered); boxes.len()],
        KeyAnswer::Key(wrapped) => match roots.unwrap(wrapped, model, to) {
            Ok(key) => key,
            Err(VaultError::UnknownRoot(id)) => {
                return vec![Err(RevealError::UnknownRoot(id)); boxes.len()];
            }
            Err(_) => return vec![Err(RevealError::Tampered); boxes.len()],
        },
    };
    boxes
        .iter()
        .map(|boxed| {
            let bytes = key.open(model, to, boxed).map_err(|_| RevealError::Tampered)?;
            serde_json::from_slice(&bytes).map(Revealed::Value).map_err(|_| RevealError::Tampered)
        })
        .collect()
}

/// Every sealed value in `value`, in document order: what a revealed view read asks for.
pub fn sentinels(value: &Json) -> Vec<Json> {
    let mut found = Vec::new();
    let _ = sealed::visit::<()>(value, &mut |sentinel| {
        found.push(sentinel.clone());
        Ok(())
    });
    found
}

/// A value that failed to reveal in [`substitute`], by its subject.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("a value sealed under {to} could not be revealed: {error}")]
pub struct RevealFailure {
    pub to: String,
    pub error: RevealError,
}

/// Replace each sealed value in `value` with what `answers` (in [`sentinels`] order) says it
/// holds: its plaintext, or the `forgotten` form. Stops at the first that failed.
pub fn substitute(value: &mut Json, answers: Vec<Answer>) -> Result<(), RevealFailure> {
    let mut answers = answers.into_iter();
    sealed::visit_mut(value, &mut |sentinel: &mut Json| {
        let to = sealed::sentinel(sentinel)
            .and_then(Result::ok)
            .map_or_else(String::new, |s| s.to.to_owned());
        match answers.next() {
            Some(Ok(Revealed::Value(plain))) => *sentinel = plain,
            Some(Ok(Revealed::Forgotten)) => {
                *sentinel = serde_json::json!({ SEALED: { "to": to, "forgotten": true } });
            }
            Some(Err(error)) => return Err(RevealFailure { to, error }),
            None => {
                let error = RevealError::Unavailable("not asked".into());
                return Err(RevealFailure { to, error });
            }
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vault::{DataKey, Entropy, RootKey};
    use std::cell::Cell;

    struct Counter(Cell<u8>);

    impl Entropy for Counter {
        fn fill(&self, _: &str, out: &mut [u8]) -> Result<(), String> {
            for byte in out.iter_mut() {
                *byte = self.0.get();
                self.0.set(self.0.get().wrapping_add(1));
            }
            Ok(())
        }
    }

    fn root(seed: u8) -> RootKey {
        RootKey::from_bytes([seed; 32])
    }

    #[test]
    fn a_key_under_a_root_the_vault_no_longer_holds_reports_that_roots_id() {
        let entropy = Counter(Cell::new(1));
        let key = DataKey::generate("Bank", "s:x", &entropy).unwrap();
        let wrapped = Roots::new(root(1), vec![]).wrap(&key, "Bank", "s:x", &entropy).unwrap();
        let boxed = key.seal("Bank", "s:x", b"\"hi\"", &entropy, "site").unwrap();
        let answer = KeyAnswer::Key(wrapped);
        let boxes = [boxed];

        let rotated = Roots::new(root(2), vec![]);
        let unknown = open("Bank", "s:x", &answer, &rotated, &boxes);
        assert_eq!(unknown, vec![Err(RevealError::UnknownRoot(root(1).id().to_owned()))]);
        // Kept as an older root, it still unwraps.
        let kept = Roots::new(root(2), vec![root(1)]);
        assert_eq!(
            open("Bank", "s:x", &answer, &kept, &boxes),
            vec![Ok(Revealed::Value("hi".into()))]
        );
        // A key wrapped for another subject does not unwrap for this one.
        assert_eq!(open("Bank", "s:y", &answer, &kept, &boxes), vec![Err(RevealError::Tampered)]);
    }

    #[test]
    fn a_revealed_state_holds_plaintext_and_forgotten_values_in_place() {
        let boxed = |to: &str| serde_json::json!({ SEALED: { "to": to, "box": "v1.a.b" } });
        let mut state = serde_json::json!({
            "holder": boxed("s:a"),
            "memos": [boxed("s:b"), { "text": boxed("s:a") }],
            "plain": 7,
        });
        let found = sentinels(&state);
        assert_eq!(found, vec![boxed("s:a"), boxed("s:b"), boxed("s:a")]);
        let answers = vec![
            Ok(Revealed::Value("Ada".into())),
            Ok(Revealed::Forgotten),
            Ok(Revealed::Value(serde_json::json!({ "n": 1 }))),
        ];
        substitute(&mut state, answers).unwrap();
        assert_eq!(
            state,
            serde_json::json!({
                "holder": "Ada",
                "memos": [{ SEALED: { "to": "s:b", "forgotten": true } }, { "text": { "n": 1 } }],
                "plain": 7,
            })
        );
        let mut again = serde_json::json!([boxed("s:c")]);
        let failed = substitute(&mut again, vec![Err(RevealError::Tampered)]).unwrap_err();
        assert_eq!(failed, RevealFailure { to: "s:c".into(), error: RevealError::Tampered });
    }
}
