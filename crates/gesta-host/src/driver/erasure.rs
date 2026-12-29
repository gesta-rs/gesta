//! A rewrite publishes a generation only after its put. A compaction removes a page only
//! after its keeper answers. Losing either answer leaves the current SQL job authoritative.

use std::mem;

use gesta_core::Millis;

use crate::observe::Outcome;

use super::{
    Store,
    continuation::{Continuation, Fetched},
};
use crate::{
    Applied, CompactStep, HostError, Object, RemovedPage, RewriteStep, SealKeys, SqlConn,
    compaction::KeepError,
};

/// Kept through registration retries. A key request can reuse the segment already read.
#[derive(Clone, Default)]
pub struct RewriteInput {
    keys: SealKeys,
    fetched: Option<Fetched>,
}

impl RewriteInput {
    pub fn apply(
        &self,
        db: &dyn SqlConn,
        object: &Object,
        now: Millis,
    ) -> Result<Applied<RewriteStep>, HostError> {
        let page = self.fetched.as_ref().map(|(segment, bytes)| (segment, bytes.as_deref()));
        object.rewrite_step(db, page, &self.keys, now)
    }
}

/// Calls made by the two jobs. An outer error interrupts the pass (including a simulated
/// crash). Only a known rollback or a returned call failure can start a recovery transaction.
#[allow(async_fn_in_trait)]
pub trait Runner: Store {
    fn rolled_back(error: Self::Error) -> Result<HostError, Self::Error>;

    fn tx<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn SqlConn, &Object, Millis) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, Self::Error> {
        let at = self.now();
        self.transaction(move |db, object| work(db, object, at))
    }

    /// Run with key registration enabled and return ownership of the inputs after commit.
    async fn rewrite_tx(
        &mut self,
        input: RewriteInput,
    ) -> Result<(RewriteStep, RewriteInput), Self::Error>;
    async fn keys(&mut self, subjects: &[String]) -> Result<SealKeys, Self::Error>;
    async fn get(&mut self, key: &str) -> Result<Result<Option<Vec<u8>>, String>, Self::Error>;
    async fn put(
        &mut self,
        key: &str,
        bytes: Vec<u8>,
        sha256: [u8; 32],
    ) -> Result<bool, Self::Error>;
    async fn keep(&mut self, page: &RemovedPage) -> Result<Result<(), KeepError>, Self::Error>;
}

#[derive(Clone, Copy)]
pub enum Job {
    Rewrite,
    Compact,
}

// Keep the next call inline rather than allocating once per transition.
#[allow(clippy::large_enum_variant)]
enum Progress {
    Next(Continuation),
    More,
    Done,
}

impl Job {
    /// Give each job one page even when an earlier job spent the elapsed budget. The page
    /// count also bounds a pass whose clock stands still. Cache keys only within this pass.
    pub async fn run<R: Runner>(
        self,
        runner: &mut R,
        pages: usize,
        mut time_left: impl FnMut() -> bool,
    ) -> Result<(), R::Error> {
        let mut keys = SealKeys::default();
        for page in 0..pages.max(1) {
            if page != 0 && !time_left() {
                break;
            }
            let mut next = None;
            let mut asked = false;
            loop {
                match self.advance(runner, next, &mut keys, asked).await? {
                    Progress::Next(step) => {
                        asked |= matches!(step, Continuation::RewriteKeys(..));
                        next = Some(step);
                    }
                    Progress::More => break,
                    Progress::Done => return Ok(()),
                }
            }
        }
        Ok(())
    }

    /// The explorer yields at each call and at each page boundary. It retains only the
    /// continuation, not the ordinary runner's key cache, between scheduling choices.
    pub async fn step<R: Runner>(
        self,
        runner: &mut R,
        next: Option<Continuation>,
    ) -> Result<Option<Continuation>, R::Error> {
        let asked = matches!(next, Some(Continuation::RewriteWith(..)));
        let mut keys = SealKeys::default();
        Ok(match self.advance(runner, next, &mut keys, asked).await? {
            Progress::Next(step) => Some(step),
            Progress::More | Progress::Done => None,
        })
    }

    async fn advance<R: Runner>(
        self,
        runner: &mut R,
        next: Option<Continuation>,
        keys: &mut SealKeys,
        asked: bool,
    ) -> Result<Progress, R::Error> {
        use Continuation::*;
        use Progress::*;
        Ok(match next {
            None => match self {
                Self::Rewrite => return rewrite(runner, keys, None, asked).await,
                Self::Compact => return compact(runner, None),
            },
            Some(RewriteKeys(subjects, fetched)) => match runner.keys(&subjects).await {
                Ok(given) => Next(RewriteWith(given, fetched)),
                Err(error) => match R::rolled_back(error)? {
                    error @ HostError::VaultUnavailable(_) => return rewrite_error(runner, error),
                    other => return Err(other.into()),
                },
            },
            Some(RewriteFetch(segment)) => match runner.get(&segment.key).await? {
                Ok(bytes) => Next(RewriteWith(mem::take(keys), Some((segment, bytes)))),
                Err(problem) => return rewrite_error(runner, HostError::Archive(problem)),
            },
            Some(RewriteWith(given, fetched)) => {
                *keys = given;
                return rewrite(runner, keys, fetched, asked).await;
            }
            Some(RewritePut(mut put)) => {
                // Swap needs the checksum, notices and changes, not a copy of the upload.
                let checksum = put.sha256();
                let bytes = mem::take(&mut put.bytes);
                let written = runner.put(&put.segment.key, bytes, checksum).await?;
                Next(RewriteSwap(put, written))
            }
            Some(RewriteSwap(put, true)) => {
                runner.tx(move |db, object, now| object.rewrite_swap(db, &put, now))?;
                More
            }
            Some(RewriteSwap(_, false)) => {
                runner.tx(retry_rewrite)?;
                Done
            }
            Some(CompactFetch(segment)) => {
                let read = runner.get(&segment.key).await?;
                Next(CompactWith(segment, read))
            }
            Some(CompactWith(segment, Ok(bytes))) => {
                return compact(runner, Some((segment, bytes)));
            }
            Some(CompactWith(_, Err(problem))) => return compact_later(runner, problem, None),
            Some(CompactKeep(page)) => {
                let kept = runner.keep(&page).await?;
                Next(CompactRemove(page, kept))
            }
            Some(CompactRemove(page, Ok(()))) => {
                match runner.tx(move |db, object, now| object.compact_removed(db, &page, now))? {
                    CompactStep::Done => Done,
                    _ => More,
                }
            }
            Some(CompactRemove(page, Err(KeepError(problem)))) => {
                return compact_later(runner, problem, Some(page));
            }
            Some(_) => return Err(HostError::Corrupt("not an erasure continuation".into()).into()),
        })
    }
}

async fn rewrite<R: Runner>(
    runner: &mut R,
    keys: &mut SealKeys,
    fetched: Option<Fetched>,
    asked: bool,
) -> Result<Progress, R::Error> {
    let input = RewriteInput { keys: mem::take(keys), fetched };
    let (step, input) = match runner.rewrite_tx(input).await {
        Ok(answer) => answer,
        Err(error) => return rewrite_error(runner, R::rolled_back(error)?),
    };
    *keys = input.keys;
    Ok(match step {
        RewriteStep::Idle | RewriteStep::Done => Progress::Done,
        RewriteStep::More => Progress::More,
        RewriteStep::Keys(_) if asked => Progress::Done,
        RewriteStep::Keys(subjects) => {
            Progress::Next(Continuation::RewriteKeys(subjects, input.fetched))
        }
        RewriteStep::Fetch(_) if input.fetched.is_some() => Progress::More,
        RewriteStep::Fetch(segment) => Progress::Next(Continuation::RewriteFetch(segment)),
        RewriteStep::Put(put) => Progress::Next(Continuation::RewritePut(put)),
    })
}

fn retry_rewrite(db: &dyn SqlConn, object: &Object, now: Millis) -> Result<Applied<()>, HostError> {
    object.job_step(super::Job::Rewrite, Outcome::Retrying);
    object.rewrite_retry_later(db, now)
}

fn rewrite_error<R: Runner>(runner: &mut R, error: HostError) -> Result<Progress, R::Error> {
    match error {
        HostError::Archive(_) | HostError::VaultUnavailable(_) => {
            runner.tx(retry_rewrite)?;
        }
        HostError::Panicked(panic) => {
            runner.tx(move |db, object, now| {
                object.job_step(super::Job::Rewrite, Outcome::Failed);
                object.rewrite_panicked(db, &panic, now)
            })?;
        }
        error => return Err(error.into()),
    }
    Ok(Progress::Done)
}

fn compact<R: Runner>(runner: &mut R, fetched: Option<Fetched>) -> Result<Progress, R::Error> {
    let read = fetched.is_some();
    let step = runner.tx(move |db, object, now| {
        let page = fetched.as_ref().map(|(segment, bytes)| (segment, bytes.as_deref()));
        object.compact_step(db, page, now)
    });
    Ok(match step {
        Ok(CompactStep::Idle | CompactStep::Done) => Progress::Done,
        Ok(CompactStep::More) => Progress::More,
        Ok(CompactStep::Fetch(_)) if read => Progress::More,
        Ok(CompactStep::Fetch(segment)) => Progress::Next(Continuation::CompactFetch(segment)),
        Ok(CompactStep::Keep(page)) => Progress::Next(Continuation::CompactKeep(page)),
        Err(error) => {
            let error = R::rolled_back(error)?;
            runner.tx(move |db, object, now| object.compact_failed(db, &error, now))?;
            Progress::Done
        }
    })
}

fn compact_later<R: Runner>(
    runner: &mut R,
    problem: String,
    page: Option<RemovedPage>,
) -> Result<Progress, R::Error> {
    runner
        .tx(move |db, object, now| object.compact_retry_later(db, &problem, page.as_ref(), now))?;
    Ok(Progress::Done)
}
