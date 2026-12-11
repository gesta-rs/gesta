//! Wake-ups for reads waiting on an object's deliveries (a view read after a token).

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
};

/// Counts applied deliveries and wakes the reads waiting for the next one.
///
/// Holds one waker per read currently waiting: a wait that ends any other way (its timeout,
/// say) removes its waker when dropped, so reads that time out leave nothing behind.
#[derive(Default)]
pub(crate) struct Deliveries {
    applied: Cell<u64>,
    slots: Cell<u64>,
    waiting: RefCell<BTreeMap<u64, Waker>>,
}

impl Deliveries {
    /// A delivery was applied: wake every waiting read.
    pub(crate) fn applied(&self) {
        self.applied.set(self.applied.get().wrapping_add(1));
        // Taken out before waking, so a waker that polls at once finds the map free.
        let waiting = std::mem::take(&mut *self.waiting.borrow_mut());
        for waker in waiting.into_values() {
            waker.wake();
        }
    }

    /// Resolves once a delivery is applied after this call.
    pub(crate) fn next(&self) -> Next<'_> {
        Next { deliveries: self, seen: self.applied.get(), slot: None }
    }

    #[cfg(test)]
    fn waiting(&self) -> usize {
        self.waiting.borrow().len()
    }
}

/// See [`Deliveries::next`].
pub(crate) struct Next<'a> {
    deliveries: &'a Deliveries,
    seen: u64,
    /// This wait's entry in `waiting`, once it has polled.
    slot: Option<u64>,
}

impl Future for Next<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let deliveries = this.deliveries;
        if deliveries.applied.get() != this.seen {
            return Poll::Ready(());
        }
        let slot = *this.slot.get_or_insert_with(|| {
            let slot = deliveries.slots.get();
            deliveries.slots.set(slot.wrapping_add(1));
            slot
        });
        // Replaces this wait's previous waker, if any.
        deliveries.waiting.borrow_mut().insert(slot, cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for Next<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot {
            self.deliveries.waiting.borrow_mut().remove(&slot);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        pin::pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::Wake,
    };

    use super::*;

    #[derive(Default)]
    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn poll(next: Pin<&mut Next<'_>>, count: &Arc<Count>) -> Poll<()> {
        let waker = Waker::from(count.clone());
        next.poll(&mut Context::from_waker(&waker))
    }

    #[test]
    fn an_applied_delivery_wakes_the_wait() {
        let deliveries = Deliveries::default();
        let count = Arc::new(Count::default());
        let mut next = pin!(deliveries.next());
        assert_eq!(poll(next.as_mut(), &count), Poll::Pending);
        deliveries.applied();
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        assert_eq!(poll(next.as_mut(), &count), Poll::Ready(()));
        assert_eq!(deliveries.waiting(), 0);
    }

    #[test]
    fn a_wait_keeps_one_waker_and_takes_it_away_when_dropped() {
        let deliveries = Deliveries::default();
        let count = Arc::new(Count::default());
        for _ in 0..1_000 {
            // A read that times out: polled (maybe more than once), then dropped.
            let mut next = pin!(deliveries.next());
            for _ in 0..3 {
                assert_eq!(poll(next.as_mut(), &count), Poll::Pending);
            }
            assert_eq!(deliveries.waiting(), 1);
        }
        assert_eq!(deliveries.waiting(), 0);
        deliveries.applied();
        assert_eq!(count.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn waits_begun_after_a_delivery_wait_for_the_next() {
        let deliveries = Deliveries::default();
        deliveries.applied();
        let count = Arc::new(Count::default());
        let mut next = pin!(deliveries.next());
        assert_eq!(poll(next.as_mut(), &count), Poll::Pending);
    }
}
