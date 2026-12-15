//! Sealed values: a value of a command sealed under a subject's key when it reaches its aggregate,
//! and carried everywhere after that as a box no domain code can open.
//!
//! On the wire a sealed value is a sentinel object with one key, [`SEALED`]:
//!
//! - `{"$crucible:sealed": {"to": "s:owner-17", "plain": …}}`: a client's value, before ingress;
//! - `{"$crucible:sealed": {"to": "s:owner-17", "box": "v1.…"}}`: every copy after ingress;
//! - `{"$crucible:sealed": {"to": "s:owner-17", "forgotten": true}}`: a revealed read of a value
//!   whose subject was forgotten.
//!
//! `to` is `s:{subject}` for a named subject, `own` for the aggregate a command reaches (ingress
//! replaces it with `o:{object}`, that aggregate's object name).

use std::fmt;
use std::marker::PhantomData;

use serde::de::{self, DeserializeOwned};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::Binding;
use crate::address::MAX_OBJECT_NAME_LEN;
use crate::bindings::StoreSecret;
use crate::json::Json;

/// The sentinel's one key.
pub const SEALED: &str = "$crucible:sealed";

/// The longest named subject, in bytes.
pub const MAX_SUBJECT_LEN: usize = 128;

/// A sealed value is malformed, or names a subject it may not. Messages never quote a value.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SealedError {
    #[error("malformed sealed value: {0}")]
    Malformed(&'static str),
    #[error("a subject is 1 to {MAX_SUBJECT_LEN} bytes of A-Z, a-z, 0-9, '.', '_', ':' and '-'")]
    BadSubject,
}

/// Check a named subject: 1 to [`MAX_SUBJECT_LEN`] bytes of `[A-Za-z0-9._:-]`.
pub fn check_subject(subject: &str) -> Result<(), SealedError> {
    let ok = (1..=MAX_SUBJECT_LEN).contains(&subject.len())
        && subject.bytes().all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b));
    if ok { Ok(()) } else { Err(SealedError::BadSubject) }
}

/// Whose key seals a value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subject<'a> {
    /// A named subject, such as a person's or a tenant's id: `s:{subject}`.
    Named(&'a str),
    /// The aggregate the command reaches, before ingress names it: `own`.
    Own,
    /// An aggregate's own subject, by its object name: `o:{object}`.
    Object(&'a str),
}

impl<'a> Subject<'a> {
    /// Read a sentinel's `to`.
    pub fn parse(to: &'a str) -> Result<Self, SealedError> {
        if to == "own" {
            return Ok(Self::Own);
        }
        if let Some(subject) = to.strip_prefix("s:") {
            check_subject(subject)?;
            return Ok(Self::Named(subject));
        }
        if let Some(object) = to.strip_prefix("o:")
            && (1..=MAX_OBJECT_NAME_LEN).contains(&object.len())
        {
            return Ok(Self::Object(object));
        }
        Err(SealedError::Malformed("`to` is `own`, `s:{subject}` or `o:{object}`"))
    }
}

/// A sentinel's form.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Form<'a> {
    Plain(&'a Json),
    Box(&'a str),
    Forgotten,
}

/// A sentinel, read from JSON.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sentinel<'a> {
    pub to: &'a str,
    pub form: Form<'a>,
}

/// Read `json` as a sentinel: `None` if it is not one, an error if it is one but malformed.
pub fn sentinel(json: &Json) -> Option<Result<Sentinel<'_>, SealedError>> {
    let object = json.as_object()?;
    let inner = object.get(SEALED)?;
    Some(read_sentinel(object.len(), inner))
}

fn read_sentinel(keys: usize, inner: &Json) -> Result<Sentinel<'_>, SealedError> {
    if keys != 1 {
        return Err(SealedError::Malformed("a sentinel has one key"));
    }
    let inner = inner.as_object().ok_or(SealedError::Malformed("a sentinel holds an object"))?;
    let to = inner
        .get("to")
        .and_then(Json::as_str)
        .ok_or(SealedError::Malformed("a sentinel names its subject in `to`"))?;
    Subject::parse(to)?;
    if inner.len() != 2 {
        return Err(SealedError::Malformed(
            "a sentinel has `to` and one of `plain`, `box`, `forgotten`",
        ));
    }
    let form = if let Some(plain) = inner.get("plain") {
        Form::Plain(plain)
    } else if let Some(sealed) = inner.get("box") {
        Form::Box(sealed.as_str().ok_or(SealedError::Malformed("a box is a string"))?)
    } else if inner.get("forgotten") == Some(&Json::Bool(true)) {
        Form::Forgotten
    } else {
        return Err(SealedError::Malformed(
            "a sentinel has `to` and one of `plain`, `box`, `forgotten`",
        ));
    };
    Ok(Sentinel { to, form })
}

/// Call `f` on every sentinel in `json`, without entering it; stop at the first error.
pub fn visit<E>(json: &Json, f: &mut impl FnMut(&Json) -> Result<(), E>) -> Result<(), E> {
    match json {
        Json::Object(object) if object.contains_key(SEALED) => f(json),
        Json::Object(object) => object.values().try_for_each(|v| visit(v, f)),
        Json::Array(items) => items.iter().try_for_each(|v| visit(v, f)),
        _ => Ok(()),
    }
}

/// Call `f` on every sentinel in `json`, without entering it.
pub fn visit_mut<E>(
    json: &mut Json,
    f: &mut impl FnMut(&mut Json) -> Result<(), E>,
) -> Result<(), E> {
    match json {
        Json::Object(object) if object.contains_key(SEALED) => f(json),
        Json::Object(object) => object.values_mut().try_for_each(|v| visit_mut(v, f)),
        Json::Array(items) => items.iter_mut().try_for_each(|v| visit_mut(v, f)),
        _ => Ok(()),
    }
}

/// The root keys a model's data keys are wrapped by ([`crate::ModelBuilder::vault`]): one that
/// wraps new keys, and older ones that still unwrap keys they wrapped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Vault {
    root: &'static str,
    older: Vec<&'static str>,
}

impl Vault {
    /// The root key bound as `binding` wraps every new data key.
    pub fn root(binding: Binding<StoreSecret>) -> Self {
        Self { root: binding.name(), older: Vec::new() }
    }

    /// Roots that wrapped keys before the current one: they unwrap, and never wrap.
    pub fn older(mut self, bindings: impl IntoIterator<Item = Binding<StoreSecret>>) -> Self {
        self.older.extend(bindings.into_iter().map(|b| b.name()));
        self
    }

    pub fn root_binding(&self) -> &'static str {
        self.root
    }

    pub fn older_bindings(&self) -> &[&'static str] {
        &self.older
    }
}

enum State<T> {
    Plain(T),
    Boxed(String),
    Forgotten,
}

/// A value sealed under a subject's key. Domain code reads its [`subject`](Self::subject), never
/// its value: once a command reaches its aggregate, only a box is left.
pub struct Sealed<T> {
    to: String,
    state: State<T>,
    _value: PhantomData<fn() -> T>,
}

impl<T> Sealed<T> {
    /// `value`, to be sealed under the named `subject` (an opaque id, never personal data: it is
    /// stored in plain text beside every box).
    pub fn to(subject: impl Into<String>, value: T) -> Self {
        Self {
            to: format!("s:{}", subject.into()),
            state: State::Plain(value),
            _value: PhantomData,
        }
    }

    /// `value`, to be sealed under the aggregate the command reaches.
    pub fn own(value: T) -> Self {
        Self { to: "own".into(), state: State::Plain(value), _value: PhantomData }
    }

    /// A value of `subject` that was forgotten, as a revealed read shows it.
    pub fn forgotten(subject: impl Into<String>) -> Self {
        Self { to: format!("s:{}", subject.into()), state: State::Forgotten, _value: PhantomData }
    }

    /// A value of an aggregate's own subject that was forgotten ([`crate::Cx::forget_self`]), as
    /// a story expects it.
    pub fn forgotten_own() -> Self {
        Self { to: "own".into(), state: State::Forgotten, _value: PhantomData }
    }

    /// Whose key seals it.
    pub fn subject(&self) -> Subject<'_> {
        // Every constructor and the deserializer check `to`.
        Subject::parse(&self.to).unwrap_or(Subject::Own)
    }

    /// Whether it is a client's value, not yet sealed.
    pub fn is_plain(&self) -> bool {
        matches!(self.state, State::Plain(_))
    }
}

impl<T: Clone> Clone for Sealed<T> {
    fn clone(&self) -> Self {
        let state = match &self.state {
            State::Plain(v) => State::Plain(v.clone()),
            State::Boxed(b) => State::Boxed(b.clone()),
            State::Forgotten => State::Forgotten,
        };
        Self { to: self.to.clone(), state, _value: PhantomData }
    }
}

impl<T: PartialEq> PartialEq for Sealed<T> {
    fn eq(&self, other: &Self) -> bool {
        self.to == other.to
            && match (&self.state, &other.state) {
                (State::Plain(a), State::Plain(b)) => a == b,
                (State::Boxed(a), State::Boxed(b)) => a == b,
                (State::Forgotten, State::Forgotten) => true,
                _ => false,
            }
    }
}

impl<T: Eq> Eq for Sealed<T> {}

impl<T> fmt::Debug for Sealed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let form = match self.state {
            State::Plain(_) => "plain",
            State::Boxed(_) => "box",
            State::Forgotten => "forgotten",
        };
        f.debug_struct("Sealed").field("to", &self.to).field("form", &form).finish()
    }
}

#[derive(Serialize)]
struct Out<'a, T> {
    #[serde(rename = "$crucible:sealed")]
    inner: OutInner<'a, T>,
}

#[derive(Serialize)]
struct OutInner<'a, T> {
    to: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    plain: Option<&'a T>,
    #[serde(rename = "box", skip_serializing_if = "Option::is_none")]
    boxed: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    forgotten: Option<bool>,
}

impl<T: Serialize> Serialize for Sealed<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let (plain, boxed, forgotten) = match &self.state {
            State::Plain(v) => (Some(v), None, None),
            State::Boxed(b) => (None, Some(b.as_str()), None),
            State::Forgotten => (None, None, Some(true)),
        };
        Out { inner: OutInner { to: &self.to, plain, boxed, forgotten } }.serialize(serializer)
    }
}

impl<'de, T: DeserializeOwned> Deserialize<'de> for Sealed<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let json = Json::deserialize(deserializer)?;
        let read = sentinel(&json)
            .ok_or(SealedError::Malformed("a sealed value is a `$crucible:sealed` sentinel"))
            .and_then(|r| r)
            .map_err(de::Error::custom)?;
        let state = match read.form {
            // Decoding errors quote values, so they are not passed on.
            Form::Plain(plain) => State::Plain(
                T::deserialize(plain)
                    .map_err(|_| de::Error::custom("a plain sealed value does not decode"))?,
            ),
            Form::Box(b) => State::Boxed(b.to_owned()),
            Form::Forgotten => State::Forgotten,
        };
        Ok(Self { to: read.to.to_owned(), state, _value: PhantomData })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_value_sealed_to_a_named_subject_is_a_plain_sentinel_until_ingress() {
        let sealed = Sealed::to("owner-17", "Ada Lovelace".to_owned());
        assert_eq!(
            serde_json::to_value(&sealed).unwrap(),
            json!({"$crucible:sealed": {"to": "s:owner-17", "plain": "Ada Lovelace"}})
        );
        assert_eq!(sealed.subject(), Subject::Named("owner-17"));
        assert!(sealed.is_plain());
    }

    #[test]
    fn a_value_sealed_to_its_own_aggregate_names_own_until_ingress_names_the_object() {
        let sealed = Sealed::own(42u32);
        assert_eq!(
            serde_json::to_value(&sealed).unwrap(),
            json!({"$crucible:sealed": {"to": "own", "plain": 42}})
        );
        assert_eq!(sealed.subject(), Subject::Own);
    }

    #[test]
    fn a_boxed_value_reads_back_and_shows_only_its_subject() {
        let stored = json!({"$crucible:sealed": {"to": "o:Bank.agg:Account/a-1", "box": "v1.n.c"}});
        let sealed: Sealed<String> = serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(sealed.subject(), Subject::Object("Bank.agg:Account/a-1"));
        assert!(!sealed.is_plain());
        assert_eq!(serde_json::to_value(&sealed).unwrap(), stored);
    }

    #[test]
    fn a_forgotten_value_has_a_form_of_its_own() {
        let sealed = Sealed::<String>::forgotten("owner-17");
        assert_eq!(
            serde_json::to_value(&sealed).unwrap(),
            json!({"$crucible:sealed": {"to": "s:owner-17", "forgotten": true}})
        );
    }

    #[test]
    fn debug_never_shows_a_plain_value() {
        let shown = format!("{:?}", Sealed::to("owner-17", "Ada Lovelace".to_owned()));
        assert!(!shown.contains("Ada"), "{shown}");
        assert!(shown.contains("s:owner-17"), "{shown}");
    }

    #[test]
    fn subjects_are_short_ids_of_a_safe_alphabet() {
        assert!(check_subject("owner-17").is_ok());
        assert!(check_subject("tenant:acme.eu_1").is_ok());
        assert!(check_subject(&"a".repeat(MAX_SUBJECT_LEN)).is_ok());
        for bad in ["", "has space", "ünïcode", "a/b", &"a".repeat(MAX_SUBJECT_LEN + 1)] {
            assert!(check_subject(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_sentinel_is_read_from_json_and_its_errors_never_quote_a_value() {
        let plain = json!({"$crucible:sealed": {"to": "s:owner-17", "plain": {"name": "Ada"}}});
        let read = sentinel(&plain).unwrap().unwrap();
        assert_eq!(read.to, "s:owner-17");
        assert_eq!(read.form, Form::Plain(&json!({"name": "Ada"})));

        let boxed = json!({"$crucible:sealed": {"to": "own", "box": "v1.n.c"}});
        assert_eq!(sentinel(&boxed).unwrap().unwrap().form, Form::Box("v1.n.c"));

        // Not a sentinel at all.
        assert!(sentinel(&json!({"name": "Ada"})).is_none());
        assert!(sentinel(&json!("Ada")).is_none());

        // Malformed: an extra key, two forms, no form, a bad `to`. None quotes the plain value.
        for bad in [
            json!({"$crucible:sealed": {"to": "s:x", "plain": "Ada"}, "other": 1}),
            json!({"$crucible:sealed": {"to": "s:x", "plain": "Ada", "box": "v1.n.c"}}),
            json!({"$crucible:sealed": {"to": "s:x"}}),
            json!({"$crucible:sealed": {"to": "x:Ada", "plain": "Ada"}}),
            json!({"$crucible:sealed": {"to": "s:has space", "plain": "Ada"}}),
            json!({"$crucible:sealed": {"plain": "Ada"}}),
        ] {
            let error = sentinel(&bad).unwrap().unwrap_err().to_string();
            assert!(!error.contains("Ada"), "{error}");
        }
    }

    #[test]
    fn every_sentinel_in_a_document_is_visited_once_and_not_entered() {
        let mut doc = json!({
            "a": {"$crucible:sealed": {"to": "s:x", "plain": {"$crucible:sealed": "inner"}}},
            "list": [1, {"$crucible:sealed": {"to": "own", "plain": 2}}, {"b": "c"}],
        });
        let mut seen = Vec::new();
        visit_mut(&mut doc, &mut |s: &mut Json| -> Result<(), ()> {
            seen.push(s.clone());
            *s = json!("visited");
            Ok(())
        })
        .unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(doc, json!({"a": "visited", "list": [1, "visited", {"b": "c"}]}));
    }

    #[test]
    fn a_read_only_visit_sees_the_same_sentinels_and_stops_at_the_first_error() {
        let doc = json!({
            "a": {"$crucible:sealed": {"to": "s:x", "plain": {"$crucible:sealed": "inner"}}},
            "list": [1, {"$crucible:sealed": {"to": "own", "plain": 2}}],
        });
        let mut seen = 0;
        visit(&doc, &mut |_: &Json| -> Result<(), ()> {
            seen += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, 2);
        let mut calls = 0;
        let stopped = visit(&doc, &mut |_: &Json| {
            calls += 1;
            Err("stop")
        });
        assert_eq!((stopped, calls), (Err("stop"), 1));
    }
}
