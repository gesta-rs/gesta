//! The crypto behind sealed values: data keys, the root keys that wrap them, boxes and keyed
//! fingerprints.
//!
//! - A **data key** is 32 random bytes, one per subject. HMAC-SHA-256 derives two subkeys from it:
//!   one seals values, one keys fingerprints.
//! - A **box** is `v1.{nonce}.{ciphertext}` (base64url): XChaCha20-Poly1305 under the sealing
//!   subkey, with a random 24-byte nonce and associated data `gesta-sealed-v1\0{model}\0{to}`.
//!   It opens only under its model and subject.
//! - A **root key** wraps data keys at rest. Its id is the first 8 bytes of
//!   SHA-256(`gesta-root-id\0` ‖ root), in hex; a wrap records it, so older roots still unwrap.
//!
//! Randomness comes from the platform through [`Entropy`]: this crate makes none of its own.

use std::collections::BTreeMap;
use std::fmt;

use gesta_core::Millis;

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::token::base64url;

/// Random bytes from the platform: `crypto.getRandomValues` on Cloudflare, a seeded generator in
/// memory.
pub trait Entropy {
    /// Fill `out` with random bytes. `label` says what they are for: `gesta-key|{model}|{to}`
    /// for a data key, `gesta-wrap|…|{root}` for a wrap's nonce, `gesta-box|…|{site}` for a
    /// box's nonce, where a site names the object, the command and the value's place in it
    /// (`|` stands for a zero byte).
    ///
    /// A platform ignores the label and returns fresh random bytes. Memory derives the bytes from
    /// its seed and the label, so every schedule of a scenario seals alike and the explorer can
    /// compare them; that is safe only because nothing it seals leaves the test.
    fn fill(&self, label: &str, out: &mut [u8]) -> Result<(), String>;
}

/// A box or a key did not open, or could not be made. Messages never hold a key or a value.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum VaultError {
    /// It fails under its key: changed, moved to another subject or model, or not a box.
    #[error("the sealed value does not open: changed, or moved from another subject")]
    Tampered,
    /// Its key was wrapped by a root this Worker does not hold.
    #[error("the key was wrapped by root {0}, which this Worker does not hold")]
    UnknownRoot(String),
    /// A root key's text is not 32 bytes of base64url.
    #[error("{0}")]
    Malformed(&'static str),
    /// The platform could not make random bytes.
    #[error("cannot make random bytes: {0}")]
    Entropy(String),
}

const BOX_VERSION: &str = "v1";
const SEAL_LABEL: &[u8] = b"gesta-seal-v1";
const FINGERPRINT_LABEL: &[u8] = b"gesta-fingerprint-v1";

fn random<const N: usize>(
    entropy: &dyn Entropy,
    label: &[&str],
) -> Result<Zeroizing<[u8; N]>, VaultError> {
    let mut bytes = Zeroizing::new([0u8; N]);
    entropy.fill(&label.join("\0"), bytes.as_mut_slice()).map_err(VaultError::Entropy)?;
    Ok(bytes)
}

/// HMAC-SHA-256 under a 32-byte key. RFC 2104 pads a key shorter than the block (64 bytes) with
/// zeros, so building from the padded block is the standard construction, and cannot fail.
fn hmac(key: &[u8; 32], parts: &[&[u8]]) -> [u8; 32] {
    let mut block = Zeroizing::new([0u8; 64]);
    for (b, k) in block.iter_mut().zip(key) {
        *b = *k;
    }
    let mut mac = <Hmac<Sha256> as hmac::KeyInit>::new(&(*block).into());
    for part in parts {
        mac.update(part);
    }
    mac.finalize().into_bytes().into()
}

fn aead(key: &[u8; 32]) -> XChaCha20Poly1305 {
    XChaCha20Poly1305::new(&(*key).into())
}

fn encrypt(
    key: &[u8; 32],
    plaintext: &[u8],
    aad: &[u8],
    entropy: &dyn Entropy,
    label: &[&str],
) -> Result<String, VaultError> {
    let nonce = random::<24>(entropy, label)?;
    let ciphertext = aead(key)
        .encrypt(&XNonce::from(*nonce), Payload { msg: plaintext, aad })
        .map_err(|_| VaultError::Tampered)?;
    Ok(format!(
        "{BOX_VERSION}.{}.{}",
        base64url::encode(nonce.as_slice()),
        base64url::encode(&ciphertext)
    ))
}

fn decrypt(key: &[u8; 32], sealed: &str, aad: &[u8]) -> Result<Vec<u8>, VaultError> {
    let mut parts = sealed.split('.');
    let (Some(BOX_VERSION), Some(nonce), Some(ciphertext), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(VaultError::Tampered);
    };
    let nonce: [u8; 24] =
        base64url::decode(nonce).and_then(|n| n.try_into().ok()).ok_or(VaultError::Tampered)?;
    let ciphertext = base64url::decode(ciphertext).ok_or(VaultError::Tampered)?;
    aead(key)
        .decrypt(&XNonce::from(nonce), Payload { msg: &ciphertext, aad })
        .map_err(|_| VaultError::Tampered)
}

fn join(parts: &[&str]) -> Vec<u8> {
    parts.join("\0").into_bytes()
}

/// A subject's data key, wiped from memory when dropped.
#[derive(Clone)]
pub struct DataKey(Zeroizing<[u8; 32]>);

impl DataKey {
    /// A new random key for `to` in `model`.
    pub fn generate(model: &str, to: &str, entropy: &dyn Entropy) -> Result<Self, VaultError> {
        Ok(Self(random::<32>(entropy, &["gesta-key", model, to])?))
    }

    /// A key for sealing under `to` after `to` was forgotten, at `place`: used once and never
    /// stored, so what it seals never opens. Its label differs from [`DataKey::generate`]'s, so a
    /// platform that derives bytes from labels (memory) never makes the forgotten key again.
    pub fn discarded(
        model: &str,
        to: &str,
        place: &str,
        entropy: &dyn Entropy,
    ) -> Result<Self, VaultError> {
        Ok(Self(random::<32>(entropy, &["gesta-discarded", model, to, place])?))
    }

    fn subkey(&self, label: &[u8]) -> Zeroizing<[u8; 32]> {
        Zeroizing::new(hmac(&self.0, &[label]))
    }

    /// Seal `plaintext` for `to` in `model`: a box. `site` names where the value is sealed
    /// ([`Entropy::fill`]).
    pub fn seal(
        &self,
        model: &str,
        to: &str,
        plaintext: &[u8],
        entropy: &dyn Entropy,
        site: &str,
    ) -> Result<String, VaultError> {
        let aad = join(&["gesta-sealed-v1", model, to]);
        let label = ["gesta-box", model, to, site];
        encrypt(&self.subkey(SEAL_LABEL), plaintext, &aad, entropy, &label)
    }

    /// Open a box sealed for `to` in `model`.
    pub fn open(&self, model: &str, to: &str, sealed: &str) -> Result<Vec<u8>, VaultError> {
        let aad = join(&["gesta-sealed-v1", model, to]);
        decrypt(&self.subkey(SEAL_LABEL), sealed, &aad)
    }

    /// A fingerprint of `bytes` keyed by this key: 64 hex digits. Without the key it cannot be
    /// recomputed, so it cannot confirm a guessed value once the key is forgotten.
    pub fn fingerprint(&self, bytes: &[u8]) -> String {
        let mac = hmac(&self.subkey(FINGERPRINT_LABEL), &[bytes]);
        mac.iter().map(|b| format!("{b:02x}")).collect()
    }
}

impl fmt::Debug for DataKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DataKey(..)")
    }
}

/// A root key, which wraps data keys at rest.
pub struct RootKey {
    id: String,
    key: Zeroizing<[u8; 32]>,
}

impl RootKey {
    /// A root from its 32 bytes.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        let digest = Sha256::new().chain_update(b"gesta-root-id\0").chain_update(bytes).finalize();
        let id = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
        Self { id, key: Zeroizing::new(bytes) }
    }

    /// A root written as 32 bytes of base64url, with or without padding.
    pub fn parse(text: &str) -> Result<Self, VaultError> {
        let malformed =
            VaultError::Malformed("a root key is 32 bytes of base64url (43 characters)");
        let bytes = Zeroizing::new(
            base64url::decode(text.trim().trim_end_matches('=')).ok_or(malformed.clone())?,
        );
        let bytes: [u8; 32] = bytes.as_slice().try_into().map_err(|_| malformed)?;
        Ok(Self::from_bytes(bytes))
    }

    /// Its id: 16 hex digits, safe to store and print.
    pub fn id(&self) -> &str {
        &self.id
    }
}

impl fmt::Debug for RootKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RootKey({})", self.id)
    }
}

/// A data key wrapped by a root, as a key row stores it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wrapped {
    /// The id of the root that wrapped it.
    pub root: String,
    /// The wrapped key: `v1.{nonce}.{ciphertext}`.
    pub wrapped: String,
}

/// The roots a Worker holds: one that wraps new keys, and older ones that still unwrap.
#[derive(Debug)]
pub struct Roots {
    active: RootKey,
    older: Vec<RootKey>,
}

impl Roots {
    pub fn new(active: RootKey, older: Vec<RootKey>) -> Self {
        Self { active, older }
    }

    /// The id of the root that wraps new keys.
    pub fn active_id(&self) -> &str {
        self.active.id()
    }

    /// Roots retained for unwrapping, in binding order.
    pub fn older(&self) -> &[RootKey] {
        &self.older
    }

    fn aad(model: &str, to: &str, root: &str) -> Vec<u8> {
        join(&["gesta-key-v1", model, to, root])
    }

    /// Wrap `key`, the data key of `to` in `model`, under the active root.
    pub fn wrap(
        &self,
        key: &DataKey,
        model: &str,
        to: &str,
        entropy: &dyn Entropy,
    ) -> Result<Wrapped, VaultError> {
        let root = self.active.id();
        let aad = Self::aad(model, to, root);
        let label = ["gesta-wrap", model, to, root];
        let wrapped = encrypt(&self.active.key, key.0.as_slice(), &aad, entropy, &label)?;
        Ok(Wrapped { root: root.to_owned(), wrapped })
    }

    /// Unwrap the data key of `to` in `model`, under the root its wrap names.
    pub fn unwrap(&self, wrapped: &Wrapped, model: &str, to: &str) -> Result<DataKey, VaultError> {
        let root = std::iter::once(&self.active)
            .chain(&self.older)
            .find(|r| r.id() == wrapped.root)
            .ok_or_else(|| VaultError::UnknownRoot(wrapped.root.clone()))?;
        let bytes =
            Zeroizing::new(decrypt(&root.key, &wrapped.wrapped, &Self::aad(model, to, root.id()))?);
        let bytes: [u8; 32] = bytes.as_slice().try_into().map_err(|_| VaultError::Tampered)?;
        Ok(DataKey(Zeroizing::new(bytes)))
    }
}

/// Most keys a [`KeyCache`] holds.
pub const KEY_CACHE_CAPACITY: usize = 1_000;

/// Unwrapped named-subject keys, kept per isolate for sealing only, each for `window`
/// milliseconds after it was fetched ([`crate::Limits::key_cache`]). A reveal never reads it.
/// At `capacity`, the key fetched longest ago goes first.
pub struct KeyCache {
    keys: BTreeMap<String, (DataKey, Millis)>,
    window: Millis,
    capacity: usize,
}

impl KeyCache {
    pub fn new(window: Millis, capacity: usize) -> Self {
        Self { keys: BTreeMap::new(), window, capacity }
    }

    /// The key of `to`, if it was fetched less than the window ago.
    pub fn get(&mut self, to: &str, now: Millis) -> Option<DataKey> {
        let (key, at) = self.keys.get(to)?;
        if now.saturating_sub(*at) < self.window && now >= *at {
            return Some(key.clone());
        }
        self.keys.remove(to);
        None
    }

    pub fn put(&mut self, to: &str, key: DataKey, now: Millis) {
        if self.window == 0 || self.capacity == 0 {
            return;
        }
        if !self.keys.contains_key(to) && self.keys.len() >= self.capacity {
            let oldest = self.keys.iter().min_by_key(|(_, (_, at))| *at).map(|(to, _)| to.clone());
            if let Some(oldest) = oldest {
                self.keys.remove(&oldest);
            }
        }
        self.keys.insert(to.to_owned(), (key, now));
    }
}

/// A model's vault with its root keys loaded, and the platform's randomness: what an object
/// seals and unwraps with. Platforms build one per isolate, before the first transaction.
pub struct Unlocked {
    roots: Roots,
    entropy: Box<dyn Entropy>,
}

impl Unlocked {
    pub fn new(roots: Roots, entropy: Box<dyn Entropy>) -> Self {
        Self { roots, entropy }
    }

    pub fn roots(&self) -> &Roots {
        &self.roots
    }

    pub fn entropy(&self) -> &dyn Entropy {
        self.entropy.as_ref()
    }
}

impl fmt::Debug for Unlocked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Unlocked").field("roots", &self.roots).finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::cell::Cell;

    /// Deterministic bytes: a counter, so every fill differs.
    struct Counter(Cell<u8>);

    impl Entropy for Counter {
        fn fill(&self, _: &str, out: &mut [u8]) -> Result<(), String> {
            for b in out.iter_mut() {
                *b = self.0.get();
                self.0.set(self.0.get().wrapping_add(1));
            }
            Ok(())
        }
    }

    struct Broken;

    impl Entropy for Broken {
        fn fill(&self, _: &str, _: &mut [u8]) -> Result<(), String> {
            Err("no randomness here".into())
        }
    }

    fn entropy() -> Counter {
        Counter(Cell::new(7))
    }

    fn key() -> DataKey {
        DataKey::generate("Bank", "s:x", &entropy()).unwrap()
    }

    #[test]
    fn a_box_opens_under_its_key_model_and_subject() {
        let key = key();
        let sealed = key.seal("Bank", "s:owner-17", b"\"Ada\"", &entropy(), "c-1").unwrap();
        assert!(sealed.starts_with("v1."), "{sealed}");
        assert!(!sealed.contains("Ada"));
        assert_eq!(key.open("Bank", "s:owner-17", &sealed).unwrap(), b"\"Ada\"");
    }

    #[test]
    fn a_box_moved_to_another_subject_or_model_or_changed_is_tampered() {
        let key = key();
        let sealed = key.seal("Bank", "s:owner-17", b"\"Ada\"", &entropy(), "c-1").unwrap();
        assert_eq!(key.open("Bank", "s:owner-18", &sealed), Err(VaultError::Tampered));
        assert_eq!(key.open("Shop", "s:owner-17", &sealed), Err(VaultError::Tampered));
        let mut changed = sealed.clone().into_bytes();
        let last = changed.len() - 1;
        changed[last] = if changed[last] == b'A' { b'B' } else { b'A' };
        let changed = String::from_utf8(changed).unwrap();
        assert_eq!(key.open("Bank", "s:owner-17", &changed), Err(VaultError::Tampered));
        for junk in ["", "v1", "v1.x", "v2.AAAA.AAAA", "v1.!!.AAAA"] {
            assert_eq!(key.open("Bank", "s:owner-17", junk), Err(VaultError::Tampered), "{junk}");
        }
        // Under another key it does not open either.
        let other = DataKey::generate("Bank", "s:x", &Counter(Cell::new(99))).unwrap();
        assert_eq!(other.open("Bank", "s:owner-17", &sealed), Err(VaultError::Tampered));
    }

    #[test]
    fn every_seal_takes_a_fresh_nonce() {
        let key = key();
        let entropy = entropy();
        let a = key.seal("Bank", "s:x", b"1", &entropy, "c-1").unwrap();
        let b = key.seal("Bank", "s:x", b"1", &entropy, "c-1").unwrap();
        assert_ne!(a, b);
        assert_eq!(
            DataKey::generate("Bank", "s:x", &Broken).err(),
            Some(VaultError::Entropy("no randomness here".into()))
        );
        assert_eq!(
            key.seal("Bank", "s:x", b"1", &Broken, "c-1"),
            Err(VaultError::Entropy("no randomness here".into()))
        );
    }

    #[test]
    fn a_root_is_known_by_an_id_derived_from_it() {
        let bytes = [3u8; 32];
        let root = RootKey::from_bytes(bytes);
        let digest = Sha256::new().chain_update(b"gesta-root-id\0").chain_update(bytes).finalize();
        let expected: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
        assert_eq!(root.id(), expected);
        assert_eq!(root.id().len(), 16);
        // Its text form is 32 bytes of base64url.
        let parsed = RootKey::parse(&base64url::encode(&bytes)).unwrap();
        assert_eq!(parsed.id(), root.id());
        for bad in ["", "short", &base64url::encode(&[1u8; 31])] {
            assert!(RootKey::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_data_key_is_wrapped_by_the_active_root_and_older_roots_still_unwrap() {
        let old = RootKey::from_bytes([1u8; 32]);
        let new = RootKey::from_bytes([2u8; 32]);
        let key = key();
        let sealed = key.seal("Bank", "s:x", b"42", &entropy(), "c-1").unwrap();

        let before = Roots::new(RootKey::from_bytes([1u8; 32]), Vec::new());
        let wrapped = before.wrap(&key, "Bank", "s:x", &entropy()).unwrap();
        assert_eq!(wrapped.root, old.id());

        // A new active root keeps the old one for unwrapping, and wraps new keys itself.
        let after = Roots::new(new, vec![old]);
        let unwrapped = after.unwrap(&wrapped, "Bank", "s:x").unwrap();
        assert_eq!(unwrapped.open("Bank", "s:x", &sealed).unwrap(), b"42");
        assert_eq!(after.wrap(&key, "Bank", "s:x", &entropy()).unwrap().root, after.active_id());

        // A root the Worker does not hold is named; a wrap moved to another subject is tampered.
        let without = Roots::new(RootKey::from_bytes([2u8; 32]), Vec::new());
        assert_eq!(
            without.unwrap(&wrapped, "Bank", "s:x").err(),
            Some(VaultError::UnknownRoot(RootKey::from_bytes([1u8; 32]).id().to_owned()))
        );
        assert_eq!(before.unwrap(&wrapped, "Bank", "s:y").err(), Some(VaultError::Tampered));
    }

    #[test]
    fn fingerprints_are_keyed_by_the_data_key() {
        let a = key();
        let b = DataKey::generate("Bank", "s:x", &Counter(Cell::new(200))).unwrap();
        let plain = br#"{"name":"Ada"}"#;
        assert_eq!(a.fingerprint(plain), a.fingerprint(plain));
        assert_ne!(a.fingerprint(plain), a.fingerprint(br#"{"name":"Bob"}"#));
        assert_ne!(a.fingerprint(plain), b.fingerprint(plain));
        let unkeyed: String = Sha256::digest(plain).iter().map(|b| format!("{b:02x}")).collect();
        assert_ne!(a.fingerprint(plain), unkeyed);
        assert_eq!(a.fingerprint(plain).len(), 64);
    }

    #[test]
    fn hmac_from_the_padded_block_is_the_standard_construction() {
        let key = [0x0bu8; 32];
        let standard = <Hmac<Sha256> as hmac::KeyInit>::new_from_slice(&key)
            .unwrap()
            .chain_update(b"Hi There")
            .finalize()
            .into_bytes();
        assert_eq!(hmac(&key, &[b"Hi ", b"There"]).as_slice(), standard.as_slice());
    }

    #[test]
    fn every_request_for_random_bytes_says_what_they_are_for() {
        struct Recorder(std::cell::RefCell<Vec<String>>);
        impl Entropy for Recorder {
            fn fill(&self, label: &str, out: &mut [u8]) -> Result<(), String> {
                self.0.borrow_mut().push(label.replace('\0', "|"));
                out.fill(1);
                Ok(())
            }
        }
        let recorder = Recorder(Default::default());
        let key = DataKey::generate("Bank", "s:owner-17", &recorder).unwrap();
        key.seal("Bank", "s:owner-17", b"1", &recorder, "Bank.agg:Account/a-1|c-1|0").unwrap();
        Roots::new(RootKey::from_bytes([2u8; 32]), Vec::new())
            .wrap(&key, "Bank", "s:owner-17", &recorder)
            .unwrap();
        let root = RootKey::from_bytes([2u8; 32]).id().to_owned();
        assert_eq!(
            recorder.0.into_inner(),
            [
                "gesta-key|Bank|s:owner-17".to_owned(),
                "gesta-box|Bank|s:owner-17|Bank.agg:Account/a-1|c-1|0".to_owned(),
                format!("gesta-wrap|Bank|s:owner-17|{root}"),
            ]
        );
    }

    #[test]
    fn the_key_cache_keeps_a_key_for_its_window_and_its_oldest_go_first() {
        let fill = |seed: u8| DataKey::generate("Bank", "s:x", &Counter(Cell::new(seed))).unwrap();
        let same = |a: &DataKey, b: &DataKey| a.fingerprint(b"probe") == b.fingerprint(b"probe");
        let mut cache = KeyCache::new(60_000, 2);
        cache.put("s:a", fill(1), 1_000);
        assert!(same(&cache.get("s:a", 60_999).unwrap(), &fill(1)));
        assert!(cache.get("s:a", 61_000).is_none(), "kept past its window");
        assert!(cache.get("s:a", 1_000).is_none(), "an expired key is dropped");
        cache.put("s:a", fill(1), 2_000);
        cache.put("s:b", fill(2), 3_000);
        cache.put("s:c", fill(3), 4_000);
        assert!(cache.get("s:a", 4_000).is_none(), "the oldest goes first");
        assert!(cache.get("s:b", 4_000).is_some() && cache.get("s:c", 4_000).is_some());
        let mut off = KeyCache::new(0, 1_000);
        off.put("s:a", fill(1), 1_000);
        assert!(off.get("s:a", 1_000).is_none(), "a zero window caches nothing");
    }

    #[test]
    fn keys_never_show_their_bytes() {
        assert_eq!(format!("{:?}", key()), "DataKey(..)");
        let root = RootKey::from_bytes([5u8; 32]);
        assert_eq!(format!("{root:?}"), format!("RootKey({})", root.id()));
    }
}
