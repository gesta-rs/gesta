//! The in-memory archive (R2's stand-in): segments by key, with seeded faults.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
};

use crucible_host::{Archive, ArchiveError, archive::sha256};

/// Seeded fault injection for the archive.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ArchiveFaults {
    /// Probability that a write fails before storing anything.
    pub fail_put: f64,
    /// Probability that a write stores the segment but its answer is lost (so it is retried).
    pub lose_put: f64,
    /// Probability that a read fails.
    pub fail_get: f64,
    /// Probability that a read returns the bytes with one digit changed (still valid JSON).
    pub corrupt_get: f64,
    pub seed: u64,
}

#[derive(Default)]
pub(crate) struct MemoryArchive {
    segments: RefCell<BTreeMap<String, Vec<u8>>>,
    faults: Cell<ArchiveFaults>,
    rng: Cell<u64>,
    /// Writes that stored something.
    writes: Cell<u64>,
}

impl MemoryArchive {
    pub(crate) fn set_faults(&self, faults: ArchiveFaults) {
        self.faults.set(faults);
        self.rng.set(faults.seed);
    }

    pub(crate) fn keys(&self) -> Vec<String> {
        self.segments.borrow().keys().cloned().collect()
    }

    /// The keys of segments whose bytes hold `needle`.
    pub(crate) fn find(&self, needle: &[u8]) -> Vec<String> {
        let segments = self.segments.borrow();
        let holds = |bytes: &Vec<u8>| bytes.windows(needle.len().max(1)).any(|w| w == needle);
        segments.iter().filter(|(_, bytes)| holds(bytes)).map(|(key, _)| key.clone()).collect()
    }

    pub(crate) fn remove(&self, key: &str) -> bool {
        self.segments.borrow_mut().remove(key).is_some()
    }

    pub(crate) fn writes(&self) -> u64 {
        self.writes.get()
    }

    fn roll(&self, probability: f64) -> bool {
        if probability <= 0.0 {
            return false;
        }
        let state = self.rng.get().wrapping_add(0x9E37_79B9_7F4A_7C15);
        self.rng.set(state);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        ((z >> 11) as f64 / (1u64 << 53) as f64) < probability
    }
}

impl Archive for MemoryArchive {
    async fn put(&self, key: &str, bytes: Vec<u8>, checksum: [u8; 32]) -> Result<(), ArchiveError> {
        let faults = self.faults.get();
        if self.roll(faults.fail_put) {
            return Err(ArchiveError("injected fault: write failed".into()));
        }
        // As R2 does with a checksum: refuse bytes that do not match it.
        if sha256(&bytes) != checksum {
            return Err(ArchiveError(format!("{key}: checksum does not match the bytes")));
        }
        self.segments.borrow_mut().insert(key.to_string(), bytes);
        self.writes.set(self.writes.get() + 1);
        if self.roll(faults.lose_put) {
            return Err(ArchiveError("injected fault: write's answer lost".into()));
        }
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ArchiveError> {
        let faults = self.faults.get();
        if self.roll(faults.fail_get) {
            return Err(ArchiveError("injected fault: read failed".into()));
        }
        let mut bytes = self.segments.borrow().get(key).cloned();
        if let Some(bytes) = &mut bytes
            && self.roll(faults.corrupt_get)
            && let Some(digit) = bytes.iter().rposition(u8::is_ascii_digit)
            && let Some(byte) = bytes.get_mut(digit)
        {
            *byte = if *byte == b'9' { b'0' } else { *byte + 1 };
        }
        Ok(bytes)
    }
}
