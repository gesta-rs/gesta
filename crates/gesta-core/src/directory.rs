//! The directory: one tree of objects per aggregate type that lists every instance, so a backfill
//! run can reach instances nothing else would wake.
//!
//! A node is named by a path, a prefix of the instance's hash ([`hash_of`]): the root is `""`,
//! its children `"0"` to `"f"`, theirs `"00"` to `"ff"`. Nodes above the listing depth always
//! have 16 children; an instance is listed at the node of the listing depth, and a node there
//! that grows past its leaf size splits into 16 children by the next digit.

use serde::{Deserialize, Serialize};

/// Hex digits, in order: a node's children.
pub const DIGITS: &[u8; 16] = b"0123456789abcdef";

/// The directory's shape. The defaults are the production values: changing them once nodes
/// exist would strand every listing. Tests shrink them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shape {
    /// The depth at which instances are listed. Nodes above it always have 16 children.
    pub depth: usize,
    /// Instances a node lists before it splits.
    pub leaf: u64,
}

impl Default for Shape {
    fn default() -> Self {
        Self { depth: 2, leaf: 256 }
    }
}

impl Shape {
    /// Where an instance is listed first: its hash's first `depth` digits.
    pub fn leaf_path(&self, hash: &str) -> String {
        hash.chars().take(self.depth).collect()
    }

    /// Whether the node at `path` always has 16 children (it is above the listing depth).
    pub fn is_inner(&self, path: &str) -> bool {
        path.len() < self.depth
    }
}

/// The most digits a path has: a node this deep never splits.
pub const MAX_DEPTH: usize = 8;

/// The children of the node at `path`.
pub fn children(path: &str) -> impl Iterator<Item = String> + '_ {
    DIGITS.iter().map(move |digit| format!("{path}{}", char::from(*digit)))
}

/// The child of the node at `path` that lists the instance with `hash`, if `path` is not the
/// whole hash.
pub fn child_for(path: &str, hash: &str) -> Option<String> {
    hash.get(..path.len().saturating_add(1))
        .filter(|child| child.len() > path.len())
        .map(String::from)
}

/// An instance's hash: FNV-1a over the UTF-8 bytes of `{aggregate}/{id}`, mixed with murmur3's
/// finalizer, as 8 lowercase hex digits.
pub fn hash_of(aggregate: &str, id: &str) -> String {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in aggregate.bytes().chain(std::iter::once(b'/')).chain(id.bytes()) {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85eb_ca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2_ae35);
    hash ^= hash >> 16;
    format!("{hash:08x}")
}

/// Which of `parts` partitions of a split view takes the events of `{aggregate}/{id}`
/// ([`crate::ViewBuilder::split`]): always the same one, so its order and the partition's inbox
/// hold.
pub fn partition_of(stream: &crate::StreamId, parts: u32) -> u32 {
    // Eight hex digits always parse.
    let hash = u32::from_str_radix(&hash_of(&stream.aggregate, &stream.id), 16).unwrap_or(0);
    hash.checked_rem(parts).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sources_spread_over_any_number_of_partitions() {
        for parts in [2u32, 3, 4, 7, 8, 16, 60, 64] {
            let mut counts = vec![0u32; parts as usize];
            for n in 0..6_400 {
                let stream = crate::StreamId::new("Account", format!("a-{n}"));
                counts[partition_of(&stream, parts) as usize] += 1;
            }
            let even = 6_400 / parts;
            let (min, max) = (*counts.iter().min().unwrap(), *counts.iter().max().unwrap());
            assert!(
                min * 2 >= even && max <= even * 2,
                "{parts} parts: {min} to {max}, even {even}"
            );
        }
        assert_eq!(partition_of(&crate::StreamId::new("Account", "a-1"), 0), 0);
    }

    #[test]
    fn hashes_are_eight_hex_digits_and_spread_instances_over_the_leaves() {
        assert_eq!(hash_of("Account", "a-1"), hash_of("Account", "a-1"));
        assert_ne!(hash_of("Account", "a-1"), hash_of("Account", "a-2"));
        assert_ne!(hash_of("Account", "a-1"), hash_of("Accoun", "ta-1"));
        let shape = Shape::default();
        let mut leaves = std::collections::BTreeMap::<String, u32>::new();
        for n in 0..25_600 {
            let hash = hash_of("Account", &format!("a-{n}"));
            assert_eq!(hash.len(), 8);
            assert!(hash.bytes().all(|b| DIGITS.contains(&b)));
            *leaves.entry(shape.leaf_path(&hash)).or_default() += 1;
        }
        // 256 leaves, about 100 each.
        assert_eq!(leaves.len(), 256);
        assert!(leaves.values().all(|n| (50..=160).contains(n)), "{leaves:?}");
    }

    #[test]
    fn the_tree_has_sixteen_children_per_node_down_to_the_listing_depth() {
        let shape = Shape::default();
        assert!(shape.is_inner("") && shape.is_inner("3") && !shape.is_inner("3f"));
        assert_eq!(children("3").collect::<Vec<_>>().len(), 16);
        assert_eq!(children("3").next().as_deref(), Some("30"));
        assert_eq!(child_for("3f", "3f2a0000").as_deref(), Some("3f2"));
        assert_eq!(child_for("3f2a0000", "3f2a0000"), None);
        assert_eq!(Shape { depth: 0, leaf: 2 }.leaf_path("3f2a0000"), "");
    }
}
