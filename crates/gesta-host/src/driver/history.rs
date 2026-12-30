//! History jobs alternate one transaction with one archive operation or source pull.
//! Only the explorer keeps a continuation across turns. A new alarm starts from SQL.

use gesta_core::Millis;

use super::Job;
use super::continuation::{Continuation as C, DISCOVER, Fetched, GARBAGE, MERGE, REFOLD};
use crate::observe::Outcome;
use crate::{
    Applied, Archive, ArchiveError, DiscoverStep, HostError, MergeStep, Object, PullAnswer,
    RefoldStep, SegmentPlan, SegmentRef, SqlConn,
};

/// One transaction. A read failure is recorded only after the failed fold has rolled back.
pub enum Transaction {
    Refold(Option<Fetched>),
    RefoldFailed,
    Discover(Option<Fetched>),
    Merge(Option<PullAnswer>),
    PullFailed,
    Archive,
    Seal(SegmentRef, bool),
    Garbage,
    Collect(String, bool),
}

/// `more` ends a page. If the runner has budget, it can start another one immediately.
/// Discovery can keep a fetched segment even across that boundary.
pub struct Progress {
    pub next: Option<C>,
    pub more: bool,
}

impl Progress {
    const DONE: Self = Self { next: None, more: false };
    const MORE: Self = Self { next: None, more: true };

    fn resume(next: C) -> Self {
        Self { next: Some(next), more: false }
    }

    /// An alarm can plan again on `More`. The explorer instead publishes just `next`
    /// and chooses among the enabled jobs again.
    pub fn advance(self, job: &str) -> Result<Option<Action>, HostError> {
        match self.next {
            Some(next) => Action::resume(next).map(Some),
            None if self.more => Action::start(job).map(Some),
            None => Ok(None),
        }
    }
}

/// A page may suspend for I/O. Always let the first call apply its answer, even after
/// the elapsed budget expires. A repeated fetch still consumes a page on a frozen clock.
pub struct Pages {
    left: usize,
    after_call: bool,
}

impl Pages {
    pub fn new(limit: usize) -> Self {
        Self { left: limit.max(1), after_call: false }
    }

    pub fn advance(
        &mut self,
        job: &str,
        progress: Progress,
        time_left: impl FnOnce() -> bool,
    ) -> Result<Option<Action>, HostError> {
        if progress.more || self.after_call {
            self.left = self.left.saturating_sub(1);
            if self.left == 0 || !time_left() {
                return Ok(None);
            }
        }
        self.after_call = matches!(
            progress.next,
            Some(
                C::RefoldFold(..)
                    | C::DiscoverRoute(..)
                    | C::MergeApply(_)
                    | C::ArchiveSeal(..)
                    | C::GarbageCollect(..)
            )
        );
        progress.advance(job)
    }
}

fn map<T>(applied: Applied<T>, f: impl FnOnce(T) -> Progress) -> Applied<Progress> {
    Applied { value: f(applied.value), alarm: applied.alarm }
}

fn page(fetched: &Option<Fetched>) -> Option<(&SegmentRef, Option<&[u8]>)> {
    fetched.as_ref().map(|(segment, bytes)| (segment, bytes.as_deref()))
}

impl Transaction {
    pub fn run(
        self,
        db: &dyn SqlConn,
        object: &Object,
        now: Millis,
    ) -> Result<Applied<Progress>, HostError> {
        use Progress as P;
        // These turns consume the answer of an actual call. The other turns mark
        // activity only after the object has checked the job and its deadline.
        match &self {
            Self::RefoldFailed => object.job_step(Job::Refold, Outcome::Retrying),
            Self::PullFailed => object.job_step(Job::Merge, Outcome::Retrying),
            Self::Seal(_, false) => object.job_step(Job::Archive, Outcome::Retrying),
            Self::Collect(_, true) => object.job_step(Job::Garbage, Outcome::Succeeded),
            Self::Collect(_, false) => object.job_step(Job::Garbage, Outcome::Retrying),
            _ => {}
        }
        Ok(match self {
            Self::Refold(fetched) => {
                map(object.refold(db, page(&fetched), now)?, |step| match step {
                    RefoldStep::Fetch(segment) => P::resume(C::RefoldFetch(segment)),
                    RefoldStep::More => P::MORE,
                    RefoldStep::Idle | RefoldStep::Done => P::DONE,
                })
            }
            Self::RefoldFailed => map(object.refold_failed(db, now)?, |()| P::DONE),
            Self::Discover(fetched) => {
                map(object.discover(db, page(&fetched), now)?, |step| match step {
                    DiscoverStep::Fetch(segment) => P::resume(C::DiscoverFetch(segment)),
                    DiscoverStep::More => P {
                        next: fetched.map(|(segment, bytes)| C::DiscoverRoute(segment, bytes)),
                        more: true,
                    },
                    DiscoverStep::Idle | DiscoverStep::Done | DiscoverStep::Waiting => P::DONE,
                })
            }
            Self::Merge(answer) => {
                map(object.merge(db, answer.as_ref(), now)?, |step| match step {
                    MergeStep::Pull(request) => P::resume(C::MergePull(request)),
                    MergeStep::More => P::MORE,
                    MergeStep::Idle | MergeStep::Done => P::DONE,
                })
            }
            Self::PullFailed => map(object.pull_failed(db, now)?, |()| P::DONE),
            Self::Archive => map(object.plan_archive(db, now)?, |plan| {
                plan.map_or(P::DONE, |plan| P::resume(C::ArchivePut(plan)))
            }),
            Self::Seal(segment, true) => map(object.seal_segment(db, &segment, now)?, |()| P::MORE),
            Self::Seal(_, false) => map(object.archive_failed(db, now)?, |()| P::DONE),
            Self::Garbage => map(object.plan_garbage(db, now)?, |key| {
                key.map_or(P::DONE, |key| P::resume(C::GarbageDelete(key)))
            }),
            Self::Collect(key, true) => map(object.collected(db, &key)?, |()| P::MORE),
            Self::Collect(key, false) => map(object.garbage_failed(db, &key, now)?, |()| P::MORE),
        })
    }

    /// An unreadable segment is a job failure. Infrastructure errors fail the whole pass.
    pub fn recover_refold(error: HostError) -> Result<Self, HostError> {
        match error {
            HostError::Archive(_) => Ok(Self::RefoldFailed),
            other => Err(other),
        }
    }
}

/// An effect is complete when the adapter supplies its answer, not when it sends the call.
/// A failed pull has no answer to cache, so it goes directly to the retry transaction.
pub fn pulled<E>(
    answer: Option<PullAnswer>,
    retry: impl FnOnce(Transaction) -> Result<Progress, E>,
) -> Result<Progress, E> {
    match answer {
        Some(answer) => Ok(Progress::resume(C::MergeApply(answer))),
        None => retry(Transaction::PullFailed),
    }
}

/// Execute the archive call without a database borrow. The caller may log an error, but
/// only the job decides whether it means a missing page, a retry, or a failed write.
pub enum ArchiveCall {
    Refold(SegmentRef),
    Discover(SegmentRef),
    Put(SegmentPlan),
    Delete(String),
}

impl ArchiveCall {
    pub async fn execute(
        self,
        archive: Option<&impl Archive>,
        mut report: impl FnMut(&ArchiveError),
    ) -> Progress {
        let next = match self {
            Self::Refold(segment) => {
                let result = read(archive, &segment).await.inspect_err(&mut report);
                C::RefoldFold(segment, result.map_err(|error| error.to_string()))
            }
            Self::Discover(segment) => {
                let result = read(archive, &segment).await.inspect_err(&mut report);
                C::DiscoverRoute(segment, result.unwrap_or(None))
            }
            Self::Put(plan) => {
                let checksum = plan.sha256();
                let result = match archive {
                    Some(archive) => archive.put(&plan.segment.key, plan.bytes, checksum).await,
                    None => Err(unbound()),
                };
                C::ArchiveSeal(plan.segment, result.inspect_err(report).is_ok())
            }
            Self::Delete(key) => {
                let result = match archive {
                    Some(archive) => archive.delete(&key).await,
                    None => Err(unbound()),
                };
                C::GarbageCollect(key, result.inspect_err(report).is_ok())
            }
        };
        Progress::resume(next)
    }
}

fn unbound() -> ArchiveError {
    ArchiveError("archived history, but no archive bound".into())
}

async fn read(
    archive: Option<&impl Archive>,
    segment: &SegmentRef,
) -> Result<Option<Vec<u8>>, ArchiveError> {
    archive.ok_or_else(unbound)?.get(&segment.key).await
}

/// The action to run at a continuation boundary. Non-history jobs stay with their driver.
pub enum Action {
    Tx(Transaction),
    Archive(ArchiveCall),
    Pull(crate::PullRequest),
}

impl Action {
    pub fn start(job: &str) -> Result<Self, HostError> {
        Ok(Self::Tx(match job {
            REFOLD => Transaction::Refold(None),
            DISCOVER => Transaction::Discover(None),
            MERGE => Transaction::Merge(None),
            GARBAGE => Transaction::Garbage,
            "archive" => Transaction::Archive,
            _ => return Err(HostError::corrupt("unknown history job")),
        }))
    }

    pub fn resume(next: C) -> Result<Self, HostError> {
        use Transaction as Tx;
        Ok(match next {
            C::RefoldFetch(segment) => Self::Archive(ArchiveCall::Refold(segment)),
            C::RefoldFold(segment, Ok(bytes)) => Self::Tx(Tx::Refold(Some((segment, bytes)))),
            C::RefoldFold(_, Err(_)) => Self::Tx(Tx::RefoldFailed),
            C::DiscoverFetch(segment) => Self::Archive(ArchiveCall::Discover(segment)),
            C::DiscoverRoute(segment, bytes) => Self::Tx(Tx::Discover(Some((segment, bytes)))),
            C::MergePull(request) => Self::Pull(request),
            C::MergeApply(answer) => Self::Tx(Tx::Merge(Some(answer))),
            C::ArchivePut(plan) => Self::Archive(ArchiveCall::Put(plan)),
            C::ArchiveSeal(segment, written) => Self::Tx(Tx::Seal(segment, written)),
            C::GarbageDelete(key) => Self::Archive(ArchiveCall::Delete(key)),
            C::GarbageCollect(key, deleted) => Self::Tx(Tx::Collect(key, deleted)),
            _ => return Err(HostError::corrupt("non-history continuation in a history job")),
        })
    }
}
