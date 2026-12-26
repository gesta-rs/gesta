//! Volatile work between transactions. A restart reconstructs it from the durable job.

use crate::{
    PullAnswer, PullRequest, RemovedPage, SealKeys, SegmentPlan, SegmentRef, compaction::KeepError,
};

/// The rest of a background job that spans steps: a fetch the refold asked for, a segment
/// planned or written and not yet sealed.
pub enum Continuation {
    /// Read the segment the refold asked for.
    RefoldFetch(SegmentRef),
    /// Fold the segment read (`None`: not in the archive), or back off if the read failed.
    RefoldFold(SegmentRef, Result<Option<Vec<u8>>, String>),
    /// Read the segment discovery asked for.
    DiscoverFetch(SegmentRef),
    /// Route pages of the segment read (`None`: missing or unreadable, which discovery waits
    /// out), kept while discovery has more to read.
    DiscoverRoute(SegmentRef, Option<Vec<u8>>),
    /// Write the planned segment.
    ArchivePut(SegmentPlan),
    /// Seal the segment if it was written, else back off.
    ArchiveSeal(SegmentRef, bool),
    /// Fetch the keys a rewrite's next page seals under (the segment it read, if any, kept).
    RewriteKeys(Vec<String>, Option<Fetched>),
    /// Read the segment a rewrite asked for.
    RewriteFetch(SegmentRef),
    /// Take the rewrite's next step with the keys and the segment fetched.
    RewriteWith(SealKeys, Option<Fetched>),
    /// Write a segment's next generation.
    RewritePut(crate::SegmentPut),
    /// Swap the new generation in if it was written, else back off.
    RewriteSwap(crate::SegmentPut, bool),
    /// Read the segment a compaction is about to remove.
    CompactFetch(SegmentRef),
    /// Take the compaction's next step with the segment read, or back off if the read failed.
    CompactWith(SegmentRef, Result<Option<Vec<u8>>, String>),
    /// Hand a page to the keeper.
    CompactKeep(RemovedPage),
    /// Remove the page if the keeper took it, else back off.
    CompactRemove(RemovedPage, Result<(), KeepError>),
    /// Delete a key queued as garbage from the archive.
    GarbageDelete(String),
    /// Remove the key's row if the delete succeeded, else back off.
    GarbageCollect(String, bool),
    /// Ask the source for the history the merge asked for.
    MergePull(PullRequest),
    /// Merge on, with the source's answer.
    MergeApply(PullAnswer),
    /// Prepare the attempt's participant at this index (a call from the primary).
    DecidePrepare(crate::DecisionPlan, usize),
    /// Commit the attempt if every participant prepared, else abort it.
    DecideFinish(crate::DecisionPlan, bool),
    /// Ask the primary for the outcome of the attempt this participant holds an intent for.
    AskPrimary { primary: String, tx: String },
    /// Apply what the primary answered.
    AskAnswer { tx: String, verdict: crate::Verdict },
}

/// A segment read from the archive for a step: `None` if the archive has nothing at its key.
pub type Fetched = (SegmentRef, Option<Vec<u8>>);

/// The background jobs' names, as the host stores them.
pub const REFOLD: &str = "refold";
pub const DISCOVER: &str = "discover";
pub const MERGE: &str = "merge";
pub const RELEASE: &str = "release";
pub const GARBAGE: &str = "garbage";
pub const REWRITE: &str = "rewrite";
pub const COMPACT: &str = "compact";
/// The order an alarm runs background jobs in: decisions, refold, discover, merge, archive, then
/// a rewrite (which waits for a pending segment to seal), then a compaction (which waits for the
/// rewrite).
pub fn job_rank(job: &str) -> u8 {
    match job {
        super::decisions::DECIDE => 0,
        super::decisions::ASK => 1,
        REFOLD => 2,
        DISCOVER => 3,
        MERGE => 4,
        REWRITE => 6,
        COMPACT => 7,
        _ => 5,
    }
}

impl Continuation {
    pub fn job(&self) -> &'static str {
        match self {
            Self::RefoldFetch(_) | Self::RefoldFold(..) => REFOLD,
            Self::DiscoverFetch(_) | Self::DiscoverRoute(..) => DISCOVER,
            Self::ArchivePut(_) | Self::ArchiveSeal(..) => "archive",
            Self::GarbageDelete(_) | Self::GarbageCollect(..) => GARBAGE,
            Self::RewriteKeys(..)
            | Self::RewriteFetch(_)
            | Self::RewriteWith(..)
            | Self::RewritePut(_)
            | Self::RewriteSwap(..) => REWRITE,
            Self::CompactFetch(_)
            | Self::CompactWith(..)
            | Self::CompactKeep(_)
            | Self::CompactRemove(..) => COMPACT,
            Self::DecidePrepare(..) | Self::DecideFinish(..) => super::decisions::DECIDE,
            Self::AskPrimary { .. } | Self::AskAnswer { .. } => super::decisions::ASK,
            Self::MergePull(_) | Self::MergeApply(_) => MERGE,
        }
    }
}
