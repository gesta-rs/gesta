use std::collections::HashSet;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use ciborium::Value as Cbor;
use serde_json::{Map, Value, json};

use crate::{Corpus, decode, hash, raw, text};

fn check_order(value: &Cbor) {
    match value {
        Cbor::Map(entries) => {
            // For text keys, encoded length increases with UTF-8 length. Equal-length
            // keys share a header, so byte order breaks ties. Strict order excludes duplicates.
            let mut previous = None;
            for (key, child) in entries {
                let key = key.as_text().unwrap();
                let order = (key.len(), key);
                assert!(previous.is_none_or(|prev| prev < order), "noncanonical CBOR map");
                previous = Some(order);
                check_order(child);
            }
        }
        Cbor::Array(items) => items.iter().for_each(check_order),
        _ => {}
    }
}

fn frame(data: &[u8]) -> Cbor {
    assert_eq!(&data[..4], b"GST3");
    let body = &data[8..];
    assert_eq!(u32::from_be_bytes(data[4..8].try_into().unwrap()) as usize, body.len());
    let value: Cbor = ciborium::from_reader(body).unwrap();
    check_order(&value);
    let mut encoded = Vec::with_capacity(body.len());
    ciborium::into_writer(&value, &mut encoded).unwrap();
    assert_eq!(encoded, body, "noncanonical CBOR frame");
    value
}

fn project(value: Cbor) -> Value {
    match value {
        Cbor::Bytes(bytes) => json!({"$bytes": URL_SAFE_NO_PAD.encode(bytes)}),
        Cbor::Map(entries) => Value::Object(
            entries
                .into_iter()
                .map(|(key, child)| (key.into_text().unwrap(), project(child)))
                .collect(),
        ),
        Cbor::Array(items) => Value::Array(items.into_iter().map(project).collect()),
        Cbor::Text(s) => Value::String(s),
        Cbor::Integer(n) => serde_json::to_value(i128::from(n)).unwrap(),
        Cbor::Bool(b) => Value::Bool(b),
        Cbor::Float(f) => Value::Number(serde_json::Number::from_f64(f).unwrap()),
        Cbor::Null => Value::Null,
        _ => panic!("unsupported CBOR value"),
    }
}

fn bytes<'a>(outer: &'a Cbor, field: &str) -> &'a [u8] {
    outer
        .as_map()
        .unwrap()
        .iter()
        .find(|(k, _)| k.as_text() == Some(field))
        .unwrap()
        .1
        .as_bytes()
        .unwrap()
}

pub(crate) fn open_records(c: &Corpus) -> Value {
    let mut opened = Map::new();
    let mut nonces = HashSet::new();
    for (name, case) in &c.cases {
        let input = &case["input"];
        let expected = &case["expect"];
        let error = expected.get("error").map(text);
        match text(&case["check"]) {
            "decode" | "roundtrip" if expected.get("ok").is_some() => {
                assert_eq!(project(frame(&decode(text(input)))), expected["ok"], "{name}");
                continue;
            }
            "open" if matches!(error, None | Some("unauthentic" | "journal_identity")) => {}
            _ => continue,
        }

        let data = decode(text(&input["record"]));
        let outer = frame(&data);
        let context = &input["context"];
        let key: [u8; 32] = decode(text(&input["key"])).try_into().unwrap();
        let nonce: [u8; 24] = bytes(&outer, "nonce").try_into().unwrap();
        let cipher = XChaCha20Poly1305::new(&key.into());
        let sealed = Payload { msg: bytes(&outer, "ciphertext"), aad: &raw(context) };
        let Ok(plain) = cipher.decrypt(&XNonce::from(nonce), sealed) else {
            assert_eq!(error, Some("unauthentic"), "{name}");
            continue;
        };

        let mut record = project(frame(&plain));
        let payload = record["payload"].take();
        let context = context.as_array().unwrap();
        assert_eq!(context[4], *record.get("kind").unwrap(), "{name}");
        let fields = payload.as_object().unwrap();
        let identity = fields.get("resource").unwrap_or_else(|| &payload["id"]);
        assert_eq!(&context[5], identity, "{name}");
        if let Some(index) = input.get("index")
            && index.as_object().unwrap().iter().any(|(k, v)| fields[k] != *v)
        {
            assert_eq!(error, Some("journal_identity"), "{name}");
            continue;
        }
        assert_eq!(expected["ok"], URL_SAFE_NO_PAD.encode(plain), "{name}");
        assert!(nonces.insert((key, nonce)), "reused key and nonce: {name}");
        opened.insert(hash(&data), payload);
    }
    let versions = c.versions.as_object().unwrap();
    assert_eq!(opened.len(), versions.len());
    assert!(versions.keys().all(|id| opened.contains_key(id)));
    Value::Object(opened)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[should_panic(expected = "noncanonical CBOR map")]
    fn rejects_reordered_keys_even_when_projection_matches() {
        let mut corpus = crate::load(7);
        let input = &mut corpus.cases.get_mut("identity/applied").unwrap()["input"];
        let mut data = decode(text(input));
        let mut record = frame(&data);
        let Cbor::Map(entries) = &mut record else { panic!("expected record map") };
        entries.swap(0, 1);
        data.truncate(8);
        ciborium::into_writer(&record, &mut data).unwrap();
        *input = Value::String(URL_SAFE_NO_PAD.encode(data));
        open_records(&corpus);
    }
}
