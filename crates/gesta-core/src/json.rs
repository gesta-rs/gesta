use std::fmt::Write as _;

use sha2::{Digest, Sha256};

use crate::{CommandIdError, Context};

/// JSON is the boundary between typed domain code and hosts.
pub type Json = serde_json::Value;

/// Serialises `value` with object keys sorted and no whitespace.
///
/// Fingerprints must not depend on `serde_json::Map` ordering, which changes if any crate in the
/// build enables serde_json's `preserve_order` feature.
pub fn canonical_json(value: &Json) -> String {
    let mut out = String::new();
    write_canonical(value, &mut out);
    out
}

fn write_canonical(value: &Json, out: &mut String) {
    match value {
        Json::Null => out.push_str("null"),
        Json::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Json::Number(n) => {
            let _ = write!(out, "{n}");
        }
        Json::String(s) => write_string(s, out),
        Json::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(item, out);
            }
            out.push(']');
        }
        Json::Object(map) => {
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_by(|a, b| a.0.cmp(b.0));
            out.push('{');
            for (i, (key, item)) in entries.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_string(key, out);
                out.push(':');
                write_canonical(item, out);
            }
            out.push('}');
        }
    }
}

fn write_string(s: &str, out: &mut String) {
    // serde_json's string escaping is canonical (it never fails for a &str).
    out.push_str(&serde_json::to_string(s).unwrap_or_default());
}

fn digest(parts: &[&[u8]]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        // Length-prefix each part so ("ab", "c") and ("a", "bc") differ.
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    let mut hex = String::with_capacity(64);
    for byte in hasher.finalize().iter() {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// Fingerprint of a command, used to tell a resend (same id, same command) from a reused id.
///
/// It covers everything `decide` sees except the clock and the version: the context too, so a
/// command id reused by a different actor is refused instead of handing over the first actor's
/// receipt.
pub fn fingerprint(aggregate: &str, command: &str, payload: &Json, context: &Context) -> String {
    let context: serde_json::Map<String, Json> = context.clone().into_iter().collect();
    digest(&[
        aggregate.as_bytes(),
        command.as_bytes(),
        canonical_json(payload).as_bytes(),
        canonical_json(&Json::Object(context)).as_bytes(),
    ])
}

/// Fingerprint of a rewrite run's input: what the run keeps to tell its own input from other
/// input, in place of the input ([`crate::Plan::kept`]). It is not keyed, so it can confirm a
/// guessed input.
pub fn input_fingerprint(input: &Json) -> String {
    digest(&[b"$run-input", canonical_json(input).as_bytes()])
}

/// Command ids starting with this are derived by the framework (policy effects) and refused from
/// callers, so a caller can never claim one first and suppress the effect.
pub const RESERVED_ID_PREFIX: &str = "~";

/// The longest command id a caller may send, in bytes.
pub const MAX_COMMAND_ID_LEN: usize = 128;

/// Checks a command id supplied by a caller (an API client, an import, a test).
///
/// Ids must be 1..=128 bytes of printable ASCII without spaces (UUIDs, ULIDs and the like), and
/// must not start with [`RESERVED_ID_PREFIX`].
pub fn check_command_id(id: &str) -> Result<(), CommandIdError> {
    if id.is_empty() {
        return Err(CommandIdError::Empty);
    }
    if id.len() > MAX_COMMAND_ID_LEN {
        return Err(CommandIdError::TooLong(id.len()));
    }
    if !id.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(CommandIdError::BadCharacter);
    }
    if id.starts_with(RESERVED_ID_PREFIX) {
        return Err(CommandIdError::Reserved);
    }
    Ok(())
}

/// A command id in the reserved namespace, derived from `parts`.
pub(crate) fn reserved_id(parts: &[&str]) -> String {
    format!("{RESERVED_ID_PREFIX}{}", derive_id(parts))
}

/// A deterministic 32-hex-character id derived from `parts`.
///
/// Policies use it for the command ids they send, so redelivering the same event re-sends the
/// *same* command id and the target aggregate dedupes it: at-least-once becomes effectively-once.
pub fn derive_id(parts: &[&str]) -> String {
    let bytes: Vec<&[u8]> = parts.iter().map(|p| p.as_bytes()).collect();
    let mut id = digest(&bytes);
    id.truncate(32);
    id
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn canonical_json_sorts_keys_recursively() {
        let v = json!({"b": 1, "a": {"z": [true, null], "y": "q\"uote"}});
        assert_eq!(canonical_json(&v), r#"{"a":{"y":"q\"uote","z":[true,null]},"b":1}"#);
    }

    #[test]
    fn fingerprints_ignore_key_order_but_not_values() {
        let none = Context::new();
        let a = fingerprint("Account", "Deposit", &json!({"amount": 5, "memo": "x"}), &none);
        let b = fingerprint("Account", "Deposit", &json!({"memo": "x", "amount": 5}), &none);
        let c = fingerprint("Account", "Deposit", &json!({"memo": "x", "amount": 6}), &none);
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert_eq!(a.len(), 64);
        let ann = Context::from([("actor".to_string(), json!("ann"))]);
        let d = fingerprint("Account", "Deposit", &json!({"amount": 5, "memo": "x"}), &ann);
        assert_ne!(a, d);
    }

    #[test]
    fn derived_ids_are_stable_and_unambiguous() {
        assert_eq!(derive_id(&["p", "1"]), derive_id(&["p", "1"]));
        assert_ne!(derive_id(&["ab", "c"]), derive_id(&["a", "bc"]));
        assert_eq!(derive_id(&["x"]).len(), 32);
    }
}
