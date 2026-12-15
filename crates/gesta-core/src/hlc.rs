//! Hybrid logical clock stamps: a causal order for events across objects and machines.
//!
//! Every event gets a stamp, and every message carries one. An object stamps a commit after
//! everything it has seen: its own last stamp, the stamp the command carries (the event that
//! caused it, or the receipt a client passes back) and its wall clock. So **a cause always has a
//! smaller stamp than its effect**, however far apart the machines' clocks are, while stamps stay
//! close to wall-clock time. Unrelated events may be stamped in either order; only causal order is
//! promised.
//!
//! A stamp is milliseconds since the Unix epoch, shifted left by [`LOGICAL_BITS`], plus a counter
//! in the low bits. When more than 1,024 stamps are needed in one millisecond the counter carries
//! into the millisecond part, which only means the stamp runs slightly ahead of the wall clock.
//! Ten bits rather than the customary sixteen keep every stamp below 2^53 (until the year 2248):
//! Durable Object SQLite hands integers to JavaScript as doubles, which are exact only that far.

use crate::Millis;

/// Bits of a stamp below its millisecond part.
pub const LOGICAL_BITS: u32 = 10;

/// The stamp for wall-clock time `millis`, with a zero counter.
pub fn from_millis(millis: Millis) -> u64 {
    millis.saturating_mul(1 << LOGICAL_BITS)
}

/// The millisecond part of `stamp`.
pub fn millis(stamp: u64) -> Millis {
    stamp >> LOGICAL_BITS
}

/// The first stamp of a commit at wall-clock time `now`, by an object whose last stamp is `own`,
/// for a command that carries `incoming` (0 when it carries none).
pub fn next(now: Millis, own: u64, incoming: u64) -> u64 {
    from_millis(now).max(own.saturating_add(1)).max(incoming.saturating_add(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stamp_follows_everything_it_saw() {
        let now = 1_700_000_000_000;
        // The wall clock alone.
        assert_eq!(next(now, 0, 0), from_millis(now));
        // A clock behind its own last stamp still moves forward.
        let own = from_millis(now + 5_000);
        assert_eq!(next(now, own, 0), own + 1);
        // A cause stamped on a machine whose clock runs ahead.
        let incoming = from_millis(now + 60_000) + 7;
        assert_eq!(next(now, own, incoming), incoming + 1);
        assert_eq!(millis(next(now, own, incoming)), now + 60_000);
    }

    #[test]
    fn stamps_stay_exact_as_javascript_doubles() {
        // Year 2200, in milliseconds.
        let stamp = from_millis(7_258_118_400_000) + (1 << LOGICAL_BITS) - 1;
        assert!(stamp < (1 << 53), "{stamp}");
        assert_eq!(stamp as f64 as u64, stamp);
    }
}
