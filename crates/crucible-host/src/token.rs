//! Read-your-writes tokens.
//!
//! An accepted command's receipt carries a [`Token`]: every view key its events were sent to,
//! with the last position in the command's stream sent there. A read of a view key "after" a token
//! waits until that key has applied those positions. Keys the token does not mention were not sent
//! anything by the command, so a read of them never waits: listing the keys, rather than only the
//! stream version, is what keeps every wait finite.

use std::collections::BTreeMap;

use crucible_core::{Address, Message, ObjectKind, Outgoing, StreamId};
use serde::{Deserialize, Serialize};

/// Prefix of encoded tokens (also their format version).
const PREFIX: &str = "ct1.";

/// The longest encoded token [`Token::decode`] accepts. Tokens travel in URLs, and Cloudflare
/// refuses URLs over 16 KiB anyway; the cap holds for every other way in too.
pub const MAX_TOKEN_LEN: usize = 16 * 1024;

/// The most marks [`Token::decode`] accepts. A read checks the marks for its key each time the
/// key applies a delivery, so a forged token must not make that check arbitrarily long.
pub const MAX_MARKS: usize = 512;

/// One view key a command reached: it must have applied `source` up to `seq`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Mark {
    pub view: String,
    pub key: String,
    pub source: StreamId,
    pub seq: u64,
}

/// What view keys must have applied to reflect one or more commands. Opaque to clients when
/// encoded ([`Token::encode`]); merge tokens to wait for several commands at once.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Token {
    /// (view, key, source) → seq.
    marks: BTreeMap<(String, String, StreamId), u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("malformed consistency token: {0}")]
pub struct TokenError(&'static str);

impl Token {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.marks.is_empty()
    }

    /// The view keys a commit's outbox sends events to.
    pub fn of_outbox(outbox: &[Outgoing]) -> Self {
        let mut token = Self::new();
        for outgoing in outbox {
            let Some(target) = outgoing.target.object() else { continue };
            if let (ObjectKind::View, Message::Event { source, event }) =
                (target.kind, &outgoing.message)
            {
                token.add(Mark {
                    view: target.name.clone(),
                    key: target.key.clone(),
                    source: source.clone(),
                    seq: event.seq,
                });
            }
        }
        token
    }

    pub fn add(&mut self, mark: Mark) {
        let seq = self.marks.entry((mark.view, mark.key, mark.source)).or_insert(0);
        *seq = (*seq).max(mark.seq);
    }

    /// Wait for both.
    pub fn merge(&mut self, other: &Token) {
        for mark in other.marks() {
            self.add(mark);
        }
    }

    pub fn marks(&self) -> impl Iterator<Item = Mark> + '_ {
        self.marks.iter().map(|((view, key, source), seq)| Mark {
            view: view.clone(),
            key: key.clone(),
            source: source.clone(),
            seq: *seq,
        })
    }

    /// What the view key at `target` must have applied: (source, seq) pairs. Empty if the token
    /// never reached it, or `target` is not a view.
    pub fn marks_for(&self, target: &Address) -> Vec<(StreamId, u64)> {
        if target.kind != ObjectKind::View {
            return Vec::new();
        }
        self.marks
            .iter()
            .filter(|((view, key, _), _)| *view == target.name && *key == target.key)
            .map(|((_, _, source), seq)| (source.clone(), *seq))
            .collect()
    }

    /// `ct1.` + base64url of a JSON array of `[view, key, source, seq]`; empty for an empty token.
    pub fn encode(&self) -> String {
        if self.is_empty() {
            return String::new();
        }
        let rows: Vec<(&str, &str, String, u64)> = self
            .marks
            .iter()
            .map(|((view, key, source), seq)| {
                (view.as_str(), key.as_str(), source.to_string(), *seq)
            })
            .collect();
        // Serialising strings and integers cannot fail.
        let json = serde_json::to_vec(&rows).unwrap_or_default();
        format!("{PREFIX}{}", base64url::encode(&json))
    }

    /// Read an encoded token; refuses one longer than [`MAX_TOKEN_LEN`] or with more than
    /// [`MAX_MARKS`] marks (a commit reaching that many view keys, or a merge of that many, needs
    /// several reads).
    pub fn decode(text: &str) -> Result<Self, TokenError> {
        if text.is_empty() {
            return Ok(Self::new());
        }
        if text.len() > MAX_TOKEN_LEN {
            return Err(TokenError("too long"));
        }
        let body = text.strip_prefix(PREFIX).ok_or(TokenError("unknown format"))?;
        let json = base64url::decode(body).ok_or(TokenError("not base64url"))?;
        let rows: Vec<(String, String, String, u64)> =
            serde_json::from_slice(&json).map_err(|_| TokenError("not a list of marks"))?;
        if rows.len() > MAX_MARKS {
            return Err(TokenError("too many marks"));
        }
        let mut token = Self::new();
        for (view, key, source, seq) in rows {
            let source = StreamId::parse(&source).ok_or(TokenError("bad stream"))?;
            token.add(Mark { view, key, source, seq });
        }
        Ok(token)
    }
}

/// Unpadded base64url (RFC 4648 §5), enough for tokens.
mod base64url {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

    pub fn encode(bytes: &[u8]) -> String {
        let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
        for chunk in bytes.chunks(3) {
            let b = [chunk.first(), chunk.get(1), chunk.get(2)].map(|b| b.copied().unwrap_or(0));
            let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
            let sextets = chunk.len() + 1;
            for i in 0..sextets {
                let index = (n >> (18 - 6 * i)) & 0x3f;
                if let Some(&c) = ALPHABET.get(index as usize) {
                    out.push(char::from(c));
                }
            }
        }
        out
    }

    pub fn decode(text: &str) -> Option<Vec<u8>> {
        let mut out = Vec::with_capacity(text.len() * 3 / 4);
        let (mut acc, mut bits) = (0u32, 0u32);
        for c in text.bytes() {
            let value = ALPHABET.iter().position(|&a| a == c)? as u32;
            acc = (acc << 6) | value;
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                out.push((acc >> bits) as u8);
                acc &= (1 << bits) - 1;
            }
        }
        // Leftover bits must be zero padding (and fewer than a byte).
        (acc == 0).then_some(out)
    }

    #[cfg(test)]
    mod tests {
        #[test]
        fn round_trips() {
            for len in 0..40 {
                let bytes: Vec<u8> = (0..len).map(|i| (i * 37 + 11) as u8).collect();
                let text = super::encode(&bytes);
                assert!(!text.contains('='));
                assert_eq!(super::decode(&text).unwrap(), bytes, "{len}");
            }
            assert_eq!(super::encode(b"foobar"), "Zm9vYmFy");
            assert_eq!(super::encode(b"fo"), "Zm8");
            assert_eq!(super::decode("Zm9"), None, "non-zero leftover bits");
            assert_eq!(super::decode("Zm*"), None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mark(view: &str, key: &str, id: &str, seq: u64) -> Mark {
        Mark { view: view.into(), key: key.into(), source: StreamId::new("Account", id), seq }
    }

    #[test]
    fn tokens_list_view_keys_and_merge_by_maximum() {
        let mut token = Token::new();
        assert_eq!(token.encode(), "");
        token.add(mark("Summary", "a/1", "a/1", 3));
        token.add(mark("Summary", "a/1", "a/1", 2));
        let mut other = Token::new();
        other.add(mark("Summary", "a/1", "a/1", 5));
        other.add(mark("Totals", "all", "a/1", 4));
        token.merge(&other);

        let decoded = Token::decode(&token.encode()).unwrap();
        assert_eq!(decoded, token);
        assert!(token.encode().starts_with("ct1."));
        assert_eq!(
            decoded.marks_for(&Address::view("Summary", "a/1")),
            [(StreamId::new("Account", "a/1"), 5)]
        );
        assert!(decoded.marks_for(&Address::view("Summary", "b")).is_empty(), "never reached");
        assert!(decoded.marks_for(&Address::aggregate("Summary", "a/1")).is_empty());
        assert_eq!(Token::decode("").unwrap(), Token::new());
        assert!(Token::decode("ct2.xx").is_err());
        assert!(Token::decode("ct1.!!").is_err());
        assert!(Token::decode("ct1.e30").is_err(), "{{}} is not a list");
    }

    #[test]
    fn oversized_tokens_are_refused() {
        // The shortest marks there are: with them the mark cap binds before the length cap.
        let token_of = |marks: usize| {
            let mut token = Token::new();
            for i in 0..marks {
                let source = StreamId::new("A", i.to_string());
                token.add(Mark { view: String::new(), key: String::new(), source, seq: 1 });
            }
            token.encode()
        };
        let most = token_of(MAX_MARKS);
        assert!(most.len() <= MAX_TOKEN_LEN, "{} bytes", most.len());
        assert_eq!(Token::decode(&most).unwrap().marks().count(), MAX_MARKS);
        assert_eq!(Token::decode(&token_of(MAX_MARKS + 1)).unwrap_err().0, "too many marks");
        let long = format!("{PREFIX}{}", "A".repeat(MAX_TOKEN_LEN));
        assert_eq!(Token::decode(&long).unwrap_err().0, "too long");
    }
}
