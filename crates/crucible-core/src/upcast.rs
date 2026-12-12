//! Upcasters: reading events stored by older code.
//!
//! Events are stored forever, but their types change. Each event kind has a revision
//! ([`crate::Event::rev`]), stored with every event. When a kind's shape changes, its revision is
//! bumped and an upcaster is added that turns a payload of the old revision into one of the next:
//!
//! ```ignore
//! #[derive(Event, Serialize, Deserialize)]
//! #[serde(tag = "type")]
//! enum AccountEvent {
//!     // Revision 1 had no currency.
//!     #[event(rev = 2, upcast = [opened_v1])]
//!     Opened { owner: String, currency: String },
//! }
//!
//! fn opened_v1(mut payload: Json) -> Result<Json, String> {
//!     // Return an error rather than panic on a payload that is not an object.
//!     let fields = payload.as_object_mut().ok_or("Opened is not an object")?;
//!     fields.insert("currency".into(), "EUR".into());
//!     Ok(payload)
//! }
//! ```
//!
//! Storage is never rewritten: every read of an event (refold, delivery, history, archives) runs
//! the upcasters from its stored revision to the current one. A model refuses to build unless every
//! revision of every kind has a path to the current one, and an event stored by newer code than is
//! running is refused rather than misread.

use std::{borrow::Cow, collections::BTreeMap, fmt};

use crate::{Json, KitError};

/// Turns a payload stored at revision `from` of event kind `kind` into one of revision `from + 1`.
#[derive(Clone, Copy)]
pub struct Upcaster {
    pub kind: &'static str,
    pub from: u32,
    pub up: fn(Json) -> Result<Json, String>,
}

impl fmt::Debug for Upcaster {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Upcaster({} {} → {})", self.kind, self.from, self.from.saturating_add(1))
    }
}

/// `payload`, stored at revision `rev` of `kind`, brought up to the latest revision `upcasters`
/// reach, with that revision. Borrows when nothing applies (the common case).
pub fn upcast<'a>(
    upcasters: &[Upcaster],
    aggregate: &str,
    kind: &str,
    rev: u32,
    payload: &'a Json,
) -> Result<(u32, Cow<'a, Json>), KitError> {
    let mut current = (rev, Cow::Borrowed(payload));
    while let Some(upcaster) = upcasters.iter().find(|u| u.kind == kind && u.from == current.0) {
        let up = (upcaster.up)(current.1.into_owned()).map_err(|error| KitError::Upcast {
            aggregate: aggregate.to_string(),
            kind: kind.to_string(),
            from: upcaster.from,
            error,
        })?;
        current = (upcaster.from + 1, Cow::Owned(up));
    }
    Ok(current)
}

/// Problems with an event type's upcasters, given the current revision of each kind (`revisions`;
/// empty if the type does not list them, in which case only the upcasters themselves are checked).
pub(crate) fn check(revisions: &[(&str, u32)], upcasters: &[Upcaster]) -> Vec<String> {
    let mut problems = Vec::new();
    let mut by_kind: BTreeMap<&str, Vec<u32>> = BTreeMap::new();
    for upcaster in upcasters {
        let froms = by_kind.entry(upcaster.kind).or_default();
        if froms.contains(&upcaster.from) {
            problems
                .push(format!("{} has two upcasters from rev {}", upcaster.kind, upcaster.from));
        }
        froms.push(upcaster.from);
    }
    let missing = |problems: &mut Vec<String>, kind: &str, froms: &[u32], to: u32| {
        for from in 1..to {
            if !froms.contains(&from) {
                problems.push(format!(
                    "{kind} has no upcaster from rev {from}, so events stored at rev {from} cannot be read"
                ));
            }
        }
    };
    if revisions.is_empty() {
        for (kind, froms) in &by_kind {
            let highest = froms.iter().copied().max().unwrap_or(0);
            missing(&mut problems, kind, froms, highest);
        }
    } else {
        for (kind, rev) in revisions {
            if *rev == 0 {
                problems.push(format!("{kind} is at rev 0 (revisions start at 1)"));
            }
            let froms = by_kind.get(kind).map(Vec::as_slice).unwrap_or_default();
            missing(&mut problems, kind, froms, *rev);
            for from in froms.iter().filter(|from| **from >= *rev) {
                problems
                    .push(format!("{kind} is at rev {rev} but has an upcaster from rev {from}"));
            }
        }
        for kind in by_kind.keys() {
            if !revisions.iter().any(|(known, _)| known == kind) {
                problems.push(format!("upcaster for {kind}, which is not a kind of this event"));
            }
        }
    }
    for upcaster in upcasters.iter().filter(|u| u.from == 0) {
        problems
            .push(format!("{} has an upcaster from rev 0 (revisions start at 1)", upcaster.kind));
    }
    problems
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn add_currency(mut payload: Json) -> Result<Json, String> {
        payload["currency"] = "EUR".into();
        Ok(payload)
    }

    fn rename_owner(mut payload: Json) -> Result<Json, String> {
        let owner = payload.get("name").cloned().ok_or("no name")?;
        payload["owner"] = owner;
        Ok(payload)
    }

    const CHAIN: &[Upcaster] = &[
        Upcaster { kind: "Opened", from: 2, up: add_currency },
        Upcaster { kind: "Opened", from: 1, up: rename_owner },
    ];

    #[test]
    fn upcasters_chain_from_the_stored_revision() {
        let v1 = json!({"type": "Opened", "name": "ann"});
        let (rev, payload) = upcast(CHAIN, "Account", "Opened", 1, &v1).unwrap();
        assert_eq!(rev, 3);
        assert_eq!(payload["owner"], "ann");
        assert_eq!(payload["currency"], "EUR");
        // Already current, or another kind: borrowed as is.
        let v3 = json!({"type": "Opened", "owner": "bo", "currency": "USD"});
        let (rev, payload) = upcast(CHAIN, "Account", "Opened", 3, &v3).unwrap();
        assert!(matches!(payload, Cow::Borrowed(_)) && rev == 3);
        let other = upcast(CHAIN, "Account", "Closed", 1, &v3).unwrap();
        assert_eq!(other.0, 1);
        // A failing upcaster says which step failed.
        let error = upcast(CHAIN, "Account", "Opened", 1, &json!({})).unwrap_err();
        assert_eq!(
            error,
            KitError::Upcast {
                aggregate: "Account".into(),
                kind: "Opened".into(),
                from: 1,
                error: "no name".into()
            }
        );
    }

    #[test]
    fn every_revision_needs_a_path_to_the_current_one() {
        assert!(check(&[("Opened", 3), ("Closed", 1)], CHAIN).is_empty());
        assert!(check(&[], CHAIN).is_empty(), "contiguous from 1");
        let gap = check(&[("Opened", 4)], CHAIN);
        assert_eq!(
            gap,
            ["Opened has no upcaster from rev 3, so events stored at rev 3 cannot be read"]
        );
        let only_two = &CHAIN[..1];
        assert_eq!(check(&[], only_two).len(), 1, "rev 1 has no path");
        assert_eq!(
            check(&[("Opened", 2)], CHAIN),
            ["Opened is at rev 2 but has an upcaster from rev 2"]
        );
        assert_eq!(
            check(&[("Closed", 1)], CHAIN),
            ["upcaster for Opened, which is not a kind of this event"]
        );
        let twice = [CHAIN[1], CHAIN[1], CHAIN[0]];
        assert_eq!(check(&[("Opened", 3)], &twice), ["Opened has two upcasters from rev 1"]);
    }
}
