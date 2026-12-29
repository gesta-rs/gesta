//! A local workerd probe, not a request context. Completed facts from concurrent calls can
//! interleave. No callbacks, JS handles, raw identifiers or protocol values enter the buffer.

use std::{cell::RefCell, time::Duration};

use gesta_core::Millis;
use gesta_host::observe::{Declared, Fact, Lane, Operation, Outcome, Scope};

// A cold bank can finish more than 1,300 facts before workerd services another probe.
const CAPACITY: usize = 4096;
thread_local! {
    static FACTS: RefCell<(Vec<Fact>, u64)> = const { RefCell::new((Vec::new(), 0)) };
}

/// Drain this isolate's completed observations and the number omitted since the last take.
/// Only for isolated local fixtures. Do not forward this buffer or expose it through a route.
pub fn take_local_observations() -> (Vec<Fact>, u64) {
    FACTS.take()
}

pub(crate) fn emit(fact: Fact) {
    FACTS.with_borrow_mut(|(facts, lost)| {
        if facts.len() == CAPACITY || facts.try_reserve(1).is_err() {
            *lost = lost.saturating_add(1);
        } else {
            facts.push(fact);
        }
    });
}

// Workers freeze the platform clock between I/O boundaries. This is not CPU time.
pub(crate) fn now() -> Millis {
    worker::Date::now().as_millis()
}

pub(crate) fn elapsed(start: Millis) -> Duration {
    Duration::from_millis(now().saturating_sub(start))
}

pub(crate) fn operation(
    operation: Operation,
    target: Option<Declared>,
) -> Scope<impl FnOnce(Outcome)> {
    let start = now();
    Scope::begin(move |outcome| {
        emit(Fact::Operation { operation, target, outcome, elapsed: elapsed(start) });
    })
}

pub(crate) fn send(lane: Lane, entries: usize) -> Scope<impl FnOnce(Outcome)> {
    let start = now();
    Scope::begin(move |outcome| {
        emit(Fact::Send { lane, entries, elapsed: elapsed(start), outcome });
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturation_preserves_the_prefix_and_resets_losses_on_take() {
        for i in 0..CAPACITY + 2 {
            emit(Fact::Remaining(i as u64));
        }
        let (facts, lost) = take_local_observations();
        assert_eq!(lost, 2);
        assert!(facts.into_iter().eq((0..CAPACITY as u64).map(Fact::Remaining)));
        emit(Fact::StorageRefused);
        assert_eq!(take_local_observations(), (vec![Fact::StorageRefused], 0));
    }
}
