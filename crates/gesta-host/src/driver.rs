//! Execution of one single-writer object. Only synchronous transactions exclude other calls.
//! Release storage before any external effect. A pending call may have committed even if its
//! answer is lost. Resume from the database, never from a previous instance's continuation.
//!
//! The host owns durable alarm registration. Commit it with the SQL or guarantee independent
//! rediscovery of the object and its next job after interruption. `None` never cancels a wake.
//! A fired wake stays recoverable until the pass succeeds or hands off to another wake.

use gesta_core::Millis;

use crate::{
    Applied, DeadLetter, DrainPlan, DrainSummary, HostError, LaneReport, LocalStep, Object, SqlConn,
};

pub mod continuation;
pub mod decisions;
pub mod delivery;
pub mod erasure;
pub mod history;
pub mod vault;
pub mod watch;

/// Delay for a failed storage pass, independent of the attempt count of any lane.
pub const DRAIN_RETRY_MS: Millis = 5_000;

/// Combine independently scheduled work. An absent deadline cannot cancel another one.
pub fn earliest(a: Option<Millis>, b: Option<Millis>) -> Option<Millis> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        _ => a.or(b),
    }
}

/// A late wake, including one during the last background call, needs a new pass. Do not
/// postpone a replacement already installed by an interleaving request.
pub fn handoff(now: Millis, pending: Option<Millis>, again: bool, failed: bool) -> Option<Millis> {
    let at = if again {
        now
    } else if failed {
        now.saturating_add(DRAIN_RETRY_MS)
    } else {
        return None;
    };
    pending.is_none_or(|due| due > at).then_some(at)
}

/// Result published only once the storage transaction and wake obligation have committed.
pub struct Committed<T> {
    pub value: T,
    pub wrote: bool,
    pub armed: Option<Millis>,
}

impl<T> Committed<T> {
    /// A read can write too. Planning a push or doing maintenance must not recurse here.
    pub fn publish(self, notify: impl FnOnce()) -> T {
        if self.wrote {
            notify();
        }
        self.value
    }
}

/// Roll back before scheduling a staged refold. A failed scheduling transaction has its own
/// rollback and must not be reported as a successfully scheduled refold.
pub fn after_rollback<T>(
    error: HostError,
    schedule: impl FnOnce() -> Result<(), HostError>,
) -> Result<T, HostError> {
    if matches!(error, HostError::Refolding { .. }) {
        schedule()?;
    }
    Err(error)
}

/// A handle bound to one address, never a lock held across an await. Run the callback once
/// inside storage, rolling back errors and panics. Publish committed writes before returning.
/// Use the scheduling clock here, not the object's skewed command clock or its causal stamp.
pub trait Store {
    type Error: From<HostError>;
    fn now(&self) -> Millis;
    fn transaction<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, Self::Error>;
}

/// One local step, including a separate transaction for a failed timer or saga outcome.
pub enum Local {
    Ran(LocalStep),
    Failed(Option<DeadLetter>),
}

pub fn local<S: Store>(
    store: &mut S,
    lane: String,
    into_host: impl FnOnce(S::Error) -> HostError,
) -> Result<Local, S::Error> {
    let at = store.now();
    let step = lane.clone();
    match store.transaction(move |db, object| object.run_local(db, &step, at)) {
        Ok(step) => Ok(Local::Ran(step)),
        Err(error) => {
            let error = into_host(error);
            let now = store.now();
            store
                .transaction(move |db, object| object.local_failed(db, &lane, &error, now))
                .map(Local::Failed)
        }
    }
}

/// The work after delivery. A pass visits each family even when an earlier one is busy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Job {
    Local,
    Decisions,
    Refold,
    Discover,
    Merge,
    Archive,
    Rewrite,
    Compact,
    Garbage,
    Followers,
    Watch,
}

impl Job {
    #[doc(hidden)]
    pub fn span(self) -> &'static str {
        match self {
            Self::Local => "gesta.local",
            Self::Decisions => "gesta.decision.recovery",
            Self::Refold => "gesta.refold",
            Self::Discover => "gesta.backfill",
            Self::Merge => "gesta.merge",
            Self::Archive => "gesta.archive",
            Self::Rewrite => "gesta.rewrite",
            Self::Compact => "gesta.compaction",
            Self::Garbage => "gesta.garbage",
            Self::Followers => "gesta.follower.send",
            Self::Watch => "gesta.watch.replay",
        }
    }
}

/// I/O and observations for one alarm. Delivery can run independent lanes concurrently, but
/// returns their reports in plan order. `None` from completion or `false` from a job means the
/// instance was interrupted and its supervisor has taken responsibility for the wake.
#[allow(async_fn_in_trait)]
pub trait Alarm: Store {
    /// Only a timed lap needs the additional clock read after completion.
    fn observing(&self) -> bool {
        false
    }
    fn lap(&mut self, _elapsed: std::time::Duration, _outcome: crate::observe::Outcome) {}
    /// Wrap one plan, its concurrent sends and source completion in a platform scope.
    async fn drain(&mut self, at: Millis) -> Result<(Option<DrainSummary>, Millis), Self::Error> {
        drain(self, at).await
    }
    async fn deliver(&mut self, plan: &DrainPlan) -> Vec<LaneReport>;
    fn complete(
        &mut self,
        _plan: &DrainPlan,
        reports: Vec<LaneReport>,
        now: Millis,
    ) -> Result<Option<DrainSummary>, Self::Error> {
        self.transaction(move |db, object| object.complete_drain(db, &reports, now)).map(Some)
    }
    fn observed(&mut self, summary: DrainSummary);
    async fn background(&mut self, job: Job) -> Result<bool, Self::Error>;
}

/// One lap of [`run`], including the completion clock used for the pass budget.
pub async fn drain<A: Alarm + ?Sized>(
    host: &mut A,
    at: Millis,
) -> Result<(Option<DrainSummary>, Millis), A::Error> {
    let plan = host.transaction(move |db, object| object.plan_drain(db, at))?;
    let reports = host.deliver(&plan).await;
    let finished = host.now();
    host.complete(&plan, reports, finished).map(|summary| (summary, finished))
}

/// At most `rounds` productive drain laps within `budget` milliseconds. Always do the first
/// completion, even with no due lanes: it also releases parked events and rearms retries.
pub async fn run<A: Alarm>(host: &mut A, rounds: usize, budget: Millis) -> Result<usize, A::Error> {
    let started = host.now();
    let mut delivered = 0;
    for _ in 0..rounds.max(1) {
        let at = host.now();
        let result = host.drain(at).await;
        if host.observing() {
            use crate::observe::Outcome;
            let elapsed = std::time::Duration::from_millis(host.now().saturating_sub(at));
            host.lap(
                elapsed,
                match &result {
                    Ok((Some(_), _)) => Outcome::Succeeded,
                    Ok((None, _)) => Outcome::Cancelled,
                    Err(_) => Outcome::Failed,
                },
            );
        }
        let (Some(summary), finished) = result? else { return Ok(delivered) };
        let more = summary.remaining > 0 && summary.retrying == 0 && summary.delivered > 0;
        delivered += summary.delivered;
        host.observed(summary);
        if !more || finished.saturating_sub(started) >= budget {
            break;
        }
    }
    use Job::*;
    for job in [
        Local, Decisions, Refold, Discover, Merge, Archive, Rewrite, Compact, Garbage, Followers,
        Watch,
    ] {
        if !host.background(job).await? {
            break;
        }
    }
    Ok(delivered)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wake_during_last_await_is_handed_off_even_on_success() {
        assert_eq!(handoff(20, Some(50), true, false), Some(20));
        assert_eq!(handoff(20, None, true, true), Some(20));
        assert_eq!(handoff(20, Some(25), false, true), None);
        assert_eq!(handoff(20, None, false, true), Some(5020));
        assert_eq!(handoff(20, None, false, false), None);
    }
}
