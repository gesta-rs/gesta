//! Read-your-writes tokens.
//!
//! An accepted command's receipt carries a [`Token`]: every view key its events were sent to,
//! with the last position in the command's stream sent there. A read of a view key "after" a token
//! waits until that key has applied those positions. Keys the token does not mention were not sent
//! anything by the command, so a read of them never waits: listing the keys, rather than only the
//! stream version, is what keeps every wait finite.
//!
//! A token also carries the causal stamp of what it was made from ([`gesta_core::hlc`]). A
//! client that sends its next command with the token (to any aggregate) has that command's events
//! stamped after the first command's, however far apart the two objects' clocks are.
//!
//! A rewrite's receipt carries rewrite marks instead: each view key the rewrite reached, with the
//! rewrite's id. A read of the key after it waits until the key's pass has folded that rewrite.
//!
//! It lists the projections the command's events were sent to as well. A read never waits on
//! them; a command sent after the token, by a client or by a saga hearing the command's outcome,
//! carries them as causes ([`Token::causes`]), so its effects reach each database after them.
//!
//! An encoded token is capped ([`MAX_MARKS`], [`MAX_TOKEN_LEN`]). A command whose events reach
//! more view keys than fit, or a merge of that many, encodes as its stamp alone,
//! [overflowed](Token::overflowed): it still orders the next command, but a read after it cannot
//! tell whether a view key has caught up, so it answers at once, not caught up.

use std::collections::{BTreeMap, BTreeSet};

use gesta_core::{Address, Message, ObjectKind, Outgoing, StreamId};

use crate::HostError;
use serde::{Deserialize, Serialize};

mod signing;
pub use signing::TokenKeys;

/// Prefix of encoded tokens (also their format version): marks and a causal stamp.
const PREFIX: &str = "ct2.";
/// The first format, marks only. Still read.
const PREFIX_V1: &str = "ct1.";

/// The longest encoded token [`Token::decode`] accepts. Tokens travel in URLs, and Cloudflare
/// refuses URLs over 16 KiB anyway; the cap holds for every other way in too. A token whose
/// marks encode longer is encoded [overflowed](Token::overflowed).
pub const MAX_TOKEN_LEN: usize = 16 * 1024;

/// The most marks [`Token::decode`] accepts. A read checks the marks for its key each time the
/// key applies a delivery, so a merge must not make that check arbitrarily long. A token
/// with more is encoded [overflowed](Token::overflowed).
pub const MAX_MARKS: usize = 512;

/// The most streams one read of a projection after a token asks ([`Token::projection_read`]).
/// Each is a call to the stream's object, even for a valid credential. A merge of more
/// receipts than this is read in parts.
pub const MAX_PROJECTED_STREAMS: usize = 32;

/// What a read of one projection after a token asks ([`Token::projection_read`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectionRead {
    /// Each stream's object: has the projection delivered it through `seq`?
    Ask(Vec<(StreamId, u64)>),
    /// The token [overflowed](Token::overflowed): it names no stream, so the read cannot tell
    /// and answers at once, not caught up.
    Overflowed,
}

/// One view key a command reached: it must have applied `source` up to `seq`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Mark {
    pub view: String,
    pub key: String,
    pub source: StreamId,
    pub seq: u64,
}

/// What view keys must have applied to reflect one or more commands. Opaque to clients when
/// encoded ([`Token::encode`]). Use [`crate::Domain::merge_tokens`] to wait for several
/// commands at once. Editing claims discards the signature.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Token {
    credential: Option<String>,
    /// (view, key, source) → seq. Always empty when `overflowed`.
    marks: BTreeMap<(String, String, StreamId), u64>,
    /// (projection, source) → seq: what each projection's database was sent. Always empty when
    /// `overflowed`.
    projections: BTreeMap<(String, StreamId), u64>,
    /// (view, key, source, rewrite): rewrites each key must have folded. Always empty when
    /// `overflowed`.
    rewrites: BTreeSet<(String, String, StreamId, String)>,
    /// Causal stamp of the latest command it reflects (0: none).
    hlc: u64,
    /// Some marks did not fit, so it lists none ([`Token::overflowed`]).
    overflowed: bool,
}

/// The encoded form of the current format.
#[derive(Serialize, Deserialize)]
struct Encoded {
    #[serde(rename = "h", default)]
    hlc: u64,
    #[serde(rename = "m", default)]
    marks: Vec<(String, String, String, u64)>,
    /// Added within `ct2`: a decoder that predates it ignores the field.
    #[serde(rename = "p", default, skip_serializing_if = "Vec::is_empty")]
    projections: Vec<(String, String, u64)>,
    /// Added within `ct2`, as `p` was.
    #[serde(rename = "w", default, skip_serializing_if = "Vec::is_empty")]
    rewrites: Vec<(String, String, String, String)>,
    #[serde(rename = "o", default, skip_serializing_if = "std::ops::Not::not")]
    overflowed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("malformed consistency token: {0}")]
pub struct TokenError(&'static str);

impl Token {
    pub fn new() -> Self {
        Self::default()
    }

    /// No marks, no stamp, not overflowed: reading after it never waits, sending with it orders
    /// nothing.
    pub fn is_empty(&self) -> bool {
        self.credential.is_none() && self.len() == 0 && self.hlc == 0 && !self.overflowed
    }

    /// How many marks it lists, of view keys, projections and rewrites together: what
    /// [`MAX_MARKS`] caps.
    pub fn len(&self) -> usize {
        self.marks.len().saturating_add(self.projections.len()).saturating_add(self.rewrites.len())
    }

    /// Whether the token lost its marks because they did not fit an encoded token: past
    /// [`MAX_MARKS`] marks, or past [`MAX_TOKEN_LEN`] encoded. It keeps its stamp, so it still
    /// orders the next command. A read after it cannot tell whether a view key caught up, so it
    /// answers at once, not caught up. Merging keeps the flag.
    pub fn overflowed(&self) -> bool {
        self.overflowed
    }

    /// The causal stamp of the latest command the token reflects (0 if it has none).
    pub fn hlc(&self) -> u64 {
        self.hlc
    }

    /// The same marks, reflecting a command stamped `hlc` too.
    pub fn with_hlc(mut self, hlc: u64) -> Self {
        self.credential = None;
        self.hlc = self.hlc.max(hlc);
        self
    }

    /// The view keys and projections a commit's outbox sends events to.
    pub fn of_outbox(outbox: &[Outgoing]) -> Self {
        let mut token = Self::new();
        for outgoing in outbox {
            match (outgoing.target.object(), &outgoing.message) {
                (Some(target), Message::Event { source, event, .. })
                    if target.kind.folds_view() =>
                {
                    // A reader knows a split view's key, not its partitions.
                    let key = target.viewed();
                    token.add(Mark {
                        view: key.name,
                        key: key.key,
                        source: source.clone(),
                        seq: event.seq,
                    });
                }
                (_, Message::Project { projection, source, seq, .. }) => {
                    token.add_projection(projection, source, *seq);
                }
                (_, Message::Sink { projection, source, event }) => {
                    token.add_projection(projection, source, event.seq);
                }
                _ => {}
            }
        }
        token
    }

    /// What `projection` must have delivered of each source: the highest seq per stream.
    pub fn projections_for(&self, projection: &str) -> Vec<(StreamId, u64)> {
        self.projections
            .iter()
            .filter(|((name, _), _)| name == projection)
            .map(|((_, source), seq)| (source.clone(), *seq))
            .collect()
    }

    /// What a read of `projection` after this token asks: each stream it names for it, at most
    /// [`MAX_PROJECTED_STREAMS`] (more is [`HostError::TooManyStreams`], `400`), or nothing it
    /// can tell, for an overflowed token. Every platform's read starts here.
    pub fn projection_read(&self, projection: &str) -> Result<ProjectionRead, HostError> {
        if self.overflowed {
            return Ok(ProjectionRead::Overflowed);
        }
        let streams = self.projections_for(projection);
        if streams.len() > MAX_PROJECTED_STREAMS {
            return Err(HostError::TooManyStreams {
                projection: projection.to_string(),
                streams: streams.len(),
                limit: MAX_PROJECTED_STREAMS,
            });
        }
        Ok(ProjectionRead::Ask(streams))
    }

    /// Also order what follows after event `seq` of `source` reached `projection`'s database.
    /// Does nothing to an [overflowed](Token::overflowed) token.
    pub fn add_projection(&mut self, projection: &str, source: &StreamId, seq: u64) {
        self.credential = None;
        if self.overflowed {
            return;
        }
        let at = self.projections.entry((projection.to_string(), source.clone())).or_insert(0);
        *at = (*at).max(seq);
    }

    /// Also wait for `mark`. Does nothing to an [overflowed](Token::overflowed) token. A token
    /// may hold more marks than fit an encoded one: [`Token::encode`] flags it.
    pub fn add(&mut self, mark: Mark) {
        self.credential = None;
        if self.overflowed {
            return;
        }
        let seq = self.marks.entry((mark.view, mark.key, mark.source)).or_insert(0);
        *seq = (*seq).max(mark.seq);
    }

    /// Also wait until the view key `view`/`key` has folded rewrite `rewrite` of `source`.
    /// Does nothing to an [overflowed](Token::overflowed) token.
    pub fn add_rewrite(&mut self, view: &str, key: &str, source: &StreamId, rewrite: &str) {
        self.credential = None;
        if self.overflowed {
            return;
        }
        self.rewrites.insert((view.into(), key.into(), source.clone(), rewrite.into()));
    }

    /// Combine internal claims. Clients use [`crate::Domain::merge_tokens`] instead.
    pub(crate) fn merge(&mut self, other: &Token) {
        self.credential = None;
        if other.overflowed {
            self.overflowed = true;
            self.marks.clear();
            self.projections.clear();
            self.rewrites.clear();
        }
        for (view, key, source, rewrite) in &other.rewrites {
            self.add_rewrite(view, key, source, rewrite);
        }
        for mark in other.marks() {
            self.add(mark);
        }
        for ((projection, source), seq) in &other.projections {
            self.add_projection(projection, source, *seq);
        }
        self.hlc = self.hlc.max(other.hlc);
    }

    /// The token's marks as causes ([`gesta_core::Mark`]), for a command sent after it: what
    /// its deliveries must wait for. Each carries the token's stamp.
    pub fn causes(&self) -> Vec<gesta_core::Mark> {
        let views = self.marks.iter().map(|((view, key, source), seq)| {
            (gesta_core::Mark::view_target(view, key), source, seq)
        });
        let projections = self.projections.iter().map(|((projection, source), seq)| {
            (gesta_core::Mark::projection_target(projection), source, seq)
        });
        views
            .chain(projections)
            .map(|(target, source, seq)| gesta_core::Mark {
                target,
                source: source.clone(),
                seq: *seq,
                hlc: self.hlc,
            })
            .collect()
    }

    /// Its view-key marks. Its projection marks are only ever passed on, as
    /// [causes](Token::causes).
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

    /// The rewrites the view key at `target` must have folded: (source, rewrite) pairs.
    pub fn rewrites_for(&self, target: &Address) -> Vec<(StreamId, String)> {
        if target.kind != ObjectKind::View {
            return Vec::new();
        }
        self.rewrites
            .iter()
            .filter(|(view, key, _, _)| *view == target.name && *key == target.key)
            .map(|(_, _, source, rewrite)| (source.clone(), rewrite.clone()))
            .collect()
    }

    /// Forward the original credential. Locally constructed claims encode for storage
    /// only and cannot be used as a credential.
    pub fn encode(&self) -> String {
        self.credential.clone().unwrap_or_else(|| self.encode_claims(MAX_TOKEN_LEN).0)
    }

    /// `ct2.` + base64url of `{"h": stamp, "m": [[view, key, source, seq], …], "p":
    /// [[projection, source, seq], …], "w": [[view, key, source, rewrite], …]}`; empty for an
    /// empty token. Never what [`Token::decode`]
    /// refuses: when the marks do not fit ([`MAX_MARKS`] of both kinds together,
    /// [`MAX_TOKEN_LEN`]), it encodes `{"h": stamp, "m": [], "o": true}`, which decodes
    /// [overflowed](Token::overflowed).
    fn encode_claims(&self, limit: usize) -> (String, bool) {
        if self.is_empty() {
            return (String::new(), false);
        }
        if !self.overflowed && self.len() <= MAX_MARKS {
            let marks = self
                .marks
                .iter()
                .map(|((view, key, source), seq)| {
                    (view.clone(), key.clone(), source.to_string(), *seq)
                })
                .collect();
            let projections = self
                .projections
                .iter()
                .map(|((projection, source), seq)| (projection.clone(), source.to_string(), *seq))
                .collect();
            let rewrites = self
                .rewrites
                .iter()
                .map(|(view, key, source, rewrite)| {
                    (view.clone(), key.clone(), source.to_string(), rewrite.clone())
                })
                .collect();
            let text = Self::write(&Encoded {
                hlc: self.hlc,
                marks,
                projections,
                rewrites,
                overflowed: false,
            });
            if text.len() <= limit {
                return (text, false);
            }
        }
        (
            Self::write(&Encoded {
                hlc: self.hlc,
                marks: Vec::new(),
                projections: Vec::new(),
                rewrites: Vec::new(),
                overflowed: true,
            }),
            true,
        )
    }

    fn write(encoded: &Encoded) -> String {
        // Serialising strings, integers and booleans cannot fail.
        let json = serde_json::to_vec(encoded).unwrap_or_default();
        format!("{PREFIX}{}", base64url::encode(&json))
    }

    /// Retain untrusted wire bytes without parsing claims. Only for forwarding to
    /// [`TokenKeys::verify`]. Use [`Self::decode`] to inspect a receipt.
    pub fn credential(text: &str) -> Result<Self, TokenError> {
        if text.len() > MAX_TOKEN_LEN {
            return Err(TokenError("too long"));
        }
        Ok(Self { credential: (!text.is_empty()).then(|| text.to_owned()), ..Self::new() })
    }

    /// Inspect a receipt, preserving its exact bytes. This does not authenticate it.
    pub fn decode(text: &str) -> Result<Self, TokenError> {
        if text.starts_with("ct3.") {
            let envelope =
                signing::Envelope::parse(text).map_err(|_| TokenError("invalid credential"))?;
            let mut token = Self::decode_body(envelope.body, false)?;
            token.credential = Some(text.to_owned());
            return Ok(token);
        }
        let token = Self::stored(text)?;
        // A nonempty unsigned envelope must not normalize to the no-dependency sentinel.
        if !text.is_empty() && token.is_empty() {
            return Self::credential(text);
        }
        Ok(token)
    }

    fn stored(text: &str) -> Result<Self, TokenError> {
        if text.is_empty() {
            return Ok(Self::new());
        }
        if text.len() > MAX_TOKEN_LEN {
            return Err(TokenError("too long"));
        }
        let (body, v1) = match (text.strip_prefix(PREFIX), text.strip_prefix(PREFIX_V1)) {
            (Some(body), _) => (body, false),
            (None, Some(body)) => (body, true),
            (None, None) => return Err(TokenError("unknown format")),
        };
        Self::decode_body(body, v1)
    }

    fn decode_body(body: &str, v1: bool) -> Result<Self, TokenError> {
        let json = base64url::decode(body).ok_or(TokenError("not base64url"))?;
        let encoded = if v1 {
            let marks =
                serde_json::from_slice(&json).map_err(|_| TokenError("not a list of marks"))?;
            Encoded {
                hlc: 0,
                marks,
                projections: Vec::new(),
                rewrites: Vec::new(),
                overflowed: false,
            }
        } else {
            serde_json::from_slice(&json).map_err(|_| TokenError("not a token"))?
        };
        let count = encoded.marks.len().saturating_add(encoded.projections.len());
        if count.saturating_add(encoded.rewrites.len()) > MAX_MARKS {
            return Err(TokenError("too many marks"));
        }
        let mut token = Self { hlc: encoded.hlc, overflowed: encoded.overflowed, ..Self::new() };
        for (view, key, source, seq) in encoded.marks {
            let source = StreamId::parse(&source).ok_or(TokenError("bad stream"))?;
            token.add(Mark { view, key, source, seq });
        }
        for (projection, source, seq) in encoded.projections {
            let source = StreamId::parse(&source).ok_or(TokenError("bad stream"))?;
            token.add_projection(&projection, &source, seq);
        }
        for (view, key, source, rewrite) in encoded.rewrites {
            let source = StreamId::parse(&source).ok_or(TokenError("bad stream"))?;
            token.add_rewrite(&view, &key, &source, &rewrite);
        }
        Ok(token)
    }
}

/// Unpadded base64url (RFC 4648 §5), enough for tokens.
pub(crate) mod base64url {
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
        (bits < 6 && acc == 0).then_some(out)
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
        assert!(token.encode().starts_with("ct2."));
        assert_eq!(
            decoded.marks_for(&Address::view("Summary", "a/1")),
            [(StreamId::new("Account", "a/1"), 5)]
        );
        assert!(decoded.marks_for(&Address::view("Summary", "b")).is_empty(), "never reached");
        assert!(decoded.marks_for(&Address::aggregate("Summary", "a/1")).is_empty());
        assert_eq!(Token::decode("").unwrap(), Token::new());
        assert!(Token::decode("ct3.xx").is_err());
        assert!(Token::decode("ct2.!!").is_err());
        assert!(Token::decode("ct1.e30").is_err(), "{{}} is not a list");
        let string = format!("{PREFIX}{}", base64url::encode(br#""x""#));
        assert!(Token::decode(&string).is_err(), "a string is not a token");
    }

    #[test]
    fn tokens_carry_the_latest_stamp() {
        let stamped = Token::new().with_hlc(42);
        assert!(!stamped.is_empty());
        assert_eq!(Token::decode(&stamped.encode()).unwrap().hlc(), 42);
        let mut merged = Token::new().with_hlc(7);
        merged.add(mark("Summary", "a/1", "a/1", 3));
        merged.merge(&stamped);
        assert_eq!(merged.hlc(), 42);
        assert_eq!(Token::decode(&merged.encode()).unwrap(), merged);
        // Tokens in the first format (marks only) still read.
        let v1 =
            format!("{PREFIX_V1}{}", base64url::encode(br#"[["Summary","a/1","Account/a/1",3]]"#));
        let old = Token::decode(&v1).unwrap();
        assert_eq!(old.hlc(), 0);
        assert_eq!(old.marks().count(), 1);
    }

    /// Stamped 9, with a mark from source `A/{i}` for each `i` in `sources`, each with a key of
    /// `key_len` bytes. With empty keys these are the shortest marks there are, so the mark cap
    /// binds before the length cap.
    fn token_of(sources: std::ops::Range<usize>, key_len: usize) -> Token {
        let mut token = Token::new().with_hlc(9);
        for i in sources {
            let source = StreamId::new("A", i.to_string());
            token.add(Mark { view: String::new(), key: "k".repeat(key_len), source, seq: 1 });
        }
        token
    }

    #[test]
    fn a_projection_read_asks_at_most_32_streams_and_none_of_an_overflowed_token() {
        let projected = |streams: usize| {
            let mut token = Token::new();
            for i in 0..streams {
                token.add_projection("P", &StreamId::new("A", i.to_string()), 1);
                token.add_projection("Q", &StreamId::new("A", i.to_string()), 1);
            }
            token
        };
        let most = projected(MAX_PROJECTED_STREAMS).projection_read("P").unwrap();
        assert!(matches!(most, ProjectionRead::Ask(streams) if streams.len() == 32));
        let refused = projected(MAX_PROJECTED_STREAMS + 1).projection_read("P").unwrap_err();
        assert!(matches!(refused, HostError::TooManyStreams { streams: 33, limit: 32, .. }));
        assert_eq!(refused.status(), 400);
        // Only the projection read counts: another's streams are not asked.
        assert_eq!(projected(0).projection_read("P").unwrap(), ProjectionRead::Ask(Vec::new()));
        let overflowed = Token::decode(&token_of(0..MAX_MARKS + 1, 0).encode()).unwrap();
        assert_eq!(overflowed.projection_read("P").unwrap(), ProjectionRead::Overflowed);
    }

    #[test]
    fn tokens_whose_marks_do_not_fit_encode_their_stamp_flagged() {
        // At the mark cap every mark is kept.
        let most = Token::decode(&token_of(0..MAX_MARKS, 0).encode()).unwrap();
        assert_eq!((most.marks().count(), most.overflowed()), (MAX_MARKS, false));

        // At the length cap too: the one key that encodes to exactly MAX_TOKEN_LEN.
        let unflagged_len = |key_len: usize| {
            let marks = vec![(String::new(), "k".repeat(key_len), "A/0".into(), 1)];
            Token::write(&Encoded {
                hlc: 9,
                marks,
                projections: Vec::new(),
                rewrites: Vec::new(),
                overflowed: false,
            })
            .len()
        };
        let longest = (MAX_TOKEN_LEN * 3 / 4 - 64..MAX_TOKEN_LEN * 3 / 4)
            .find(|key_len| unflagged_len(*key_len) == MAX_TOKEN_LEN)
            .unwrap();
        let text = token_of(0..1, longest).encode();
        assert_eq!(text.len(), MAX_TOKEN_LEN);
        assert!(!Token::decode(&text).unwrap().overflowed());

        // One mark more, or one byte more: the stamp alone, flagged, and it still decodes.
        for over in [token_of(0..MAX_MARKS + 1, 0), token_of(0..1, longest + 1)] {
            assert!(!over.overflowed(), "only its encoding is flagged");
            let text = over.encode();
            let decoded = Token::decode(&text).unwrap();
            assert!(decoded.overflowed() && !decoded.is_empty(), "{decoded:?}");
            assert_eq!((decoded.marks().count(), decoded.hlc()), (0, 9));
            assert_eq!(decoded.encode(), text, "a flagged token round-trips");
        }
    }

    #[test]
    fn merging_keeps_the_flag_and_the_latest_stamp() {
        let flagged = Token::decode(&token_of(0..MAX_MARKS + 1, 0).encode()).unwrap();
        let mut plain = Token::new().with_hlc(42);
        plain.add(mark("Summary", "a/1", "a/1", 3));
        let mut into_plain = plain.clone();
        into_plain.merge(&flagged);
        let mut into_flagged = flagged.clone();
        into_flagged.merge(&plain);
        for mut merged in [into_plain, into_flagged] {
            assert!(merged.overflowed(), "{merged:?}");
            assert_eq!((merged.marks().count(), merged.hlc()), (0, 42));
            merged.add(mark("Summary", "a/2", "a/2", 1));
            assert_eq!(merged.marks().count(), 0, "a flagged token takes no marks");
            assert_eq!(Token::decode(&merged.encode()).unwrap(), merged);
        }

        // Two tokens that fit, whose merge does not: the merge encodes flagged.
        let mut both = token_of(0..MAX_MARKS, 0);
        both.merge(&token_of(MAX_MARKS..MAX_MARKS + 1, 0));
        assert!(Token::decode(&both.encode()).unwrap().overflowed());
    }

    #[test]
    fn tokens_pass_projections_on_as_causes_and_never_wait_on_them() {
        let source = StreamId::new("Account", "a/1");
        let mut token = Token::new().with_hlc(7);
        token.add(mark("Summary", "a/1", "a/1", 3));
        token.add_projection("Accounts", &source, 2);
        token.add_projection("Accounts", &source, 1);
        let decoded = Token::decode(&token.encode()).unwrap();
        assert_eq!(decoded, token);
        assert_eq!(
            (decoded.len(), decoded.marks().count()),
            (2, 1),
            "reads see the view key alone"
        );

        let causes = decoded.causes();
        let cause = |target: &str, seq| gesta_core::Mark {
            target: target.into(),
            source: source.clone(),
            seq,
            hlc: 7,
        };
        assert_eq!(causes, [cause("view:Summary/a/1", 3), cause("projection:Accounts", 2)]);

        let mut merged = Token::new();
        merged.add_projection("Accounts", &source, 5);
        merged.merge(&decoded);
        assert_eq!(
            merged.causes().last(),
            Some(&gesta_core::Mark { hlc: 7, ..cause("projection:Accounts", 5) })
        );

        // A token with no projections encodes as before: decoders that predate `p` read it.
        let plain = mark("Summary", "a/1", "a/1", 3);
        let mut views_only = Token::new();
        views_only.add(plain);
        let json = base64url::decode(views_only.encode().trim_start_matches(PREFIX)).unwrap();
        assert!(!String::from_utf8(json).unwrap().contains("\"p\""));

        // Projection marks count toward the cap.
        let mut full = token_of(0..MAX_MARKS, 0);
        full.add_projection("Accounts", &source, 1);
        assert!(Token::decode(&full.encode()).unwrap().overflowed());
        let forged = Token::write(&Encoded {
            hlc: 0,
            marks: (0..MAX_MARKS)
                .map(|i| (String::new(), String::new(), format!("A/{i}"), 1))
                .collect(),
            projections: vec![("Accounts".into(), "A/0".into(), 1)],
            rewrites: Vec::new(),
            overflowed: false,
        });
        assert_eq!(Token::decode(&forged).unwrap_err().0, "too many marks");
    }

    #[test]
    fn forged_oversized_tokens_are_refused() {
        let marks = (0..=MAX_MARKS).map(|i| (String::new(), String::new(), format!("A/{i}"), 1));
        let forged = Token::write(&Encoded {
            hlc: 0,
            marks: marks.collect(),
            projections: Vec::new(),
            rewrites: Vec::new(),
            overflowed: false,
        });
        assert!(forged.len() <= MAX_TOKEN_LEN, "{} bytes", forged.len());
        assert_eq!(Token::decode(&forged).unwrap_err().0, "too many marks");
        let long = format!("{PREFIX}{}", "A".repeat(MAX_TOKEN_LEN));
        assert_eq!(Token::decode(&long).unwrap_err().0, "too long");
        // Marks forged into a flagged token are dropped: it lists none.
        let marks = vec![("Summary".into(), "a/1".into(), "Account/a/1".into(), 3)];
        let flagged = Token::write(&Encoded {
            hlc: 5,
            marks,
            projections: Vec::new(),
            rewrites: Vec::new(),
            overflowed: true,
        });
        let decoded = Token::decode(&flagged).unwrap();
        assert_eq!((decoded.overflowed(), decoded.marks().count(), decoded.hlc()), (true, 0, 5));
    }
    #[test]
    fn tokens_carry_rewrite_marks_that_count_toward_the_cap_and_are_no_causes() {
        let source = StreamId::new("Account", "a/1");
        let summary = Address::view("Summary", "a/1");
        let mut token = Token::new().with_hlc(7);
        token.add_rewrite("Summary", "a/1", &source, "seal-1");
        token.add_rewrite("Summary", "a/1", &source, "seal-1");
        token.add_rewrite("Totals", "all", &source, "seal-1");
        assert_eq!(token.len(), 2);
        let decoded = Token::decode(&token.encode()).unwrap();
        assert_eq!(decoded, token);
        assert_eq!(decoded.rewrites_for(&summary), [(source.clone(), "seal-1".to_string())]);
        assert!(decoded.marks_for(&summary).is_empty());
        assert!(decoded.causes().is_empty(), "a rewrite orders no command");

        let mut merged = Token::new();
        merged.add_rewrite("Summary", "a/1", &source, "seal-2");
        merged.merge(&decoded);
        assert_eq!(merged.rewrites_for(&summary).len(), 2);

        let mut full = token_of(0..MAX_MARKS - 1, 0);
        full.add_rewrite("Summary", "a/1", &source, "seal-1");
        assert!(!Token::decode(&full.encode()).unwrap().overflowed());
        full.add_rewrite("Totals", "all", &source, "seal-1");
        let over = Token::decode(&full.encode()).unwrap();
        assert!(over.overflowed());
        assert!(over.rewrites_for(&summary).is_empty());

        let forged = Token::write(&Encoded {
            hlc: 0,
            marks: (0..MAX_MARKS)
                .map(|i| (String::new(), String::new(), format!("A/{i}"), 1))
                .collect(),
            projections: Vec::new(),
            rewrites: vec![("Summary".into(), "a/1".into(), "A/0".into(), "seal-1".into())],
            overflowed: false,
        });
        assert_eq!(Token::decode(&forged).unwrap_err().0, "too many marks");

        // A token without rewrite marks encodes as before.
        let json =
            base64url::decode(token_of(0..1, 0).encode().trim_start_matches(PREFIX)).unwrap();
        assert!(!String::from_utf8(json).unwrap().contains("\"w\""));
    }
}
