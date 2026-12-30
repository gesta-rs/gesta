//! Each archive call and addressed pull runs between committed object turns.

use std::time::Instant;

use gesta_core::{Address, Millis};
use gesta_host::{
    Applied, Archive, HistoryEntry, HistoryPage, HostError, Object, PullAnswer, PullRequest,
    PullStep, RemovedPage, RewriteStep, SealKeys, SegmentRef, SqlConn,
    compaction::{self, KeepError},
    driver::{
        Job, Store,
        continuation::{Continuation, DISCOVER, GARBAGE, MERGE, REFOLD},
        erasure::{self, RewriteInput},
        history::{self, Action, Progress, Transaction},
    },
};
use tokio::time::timeout;

use crate::{CALL_TIMEOUT, Native, PASS_BUDGET, Pass, barrier, failure, now};

const UNBOUND: &str = "archived history, but no archive bound";

impl Native {
    pub(crate) async fn trace_activity<T>(
        &self,
        name: &'static str,
        work: impl Future<Output = T>,
        succeeded: impl FnOnce(&T) -> bool,
    ) -> T {
        #[cfg(feature = "telemetry")]
        if self.telemetry.enabled() {
            use gesta_host::observe::Outcome;
            let span = self.telemetry.activity(name);
            let result = span.during(work).await;
            span.outcome(if succeeded(&result) { Outcome::Succeeded } else { Outcome::Failed });
            return result;
        }
        #[cfg(not(feature = "telemetry"))]
        let _ = (name, succeeded);
        work.await
    }

    async fn fetch_segment(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let archive = self.resources.archive().ok_or_else(|| UNBOUND.to_owned())?;
        self.trace_activity("gesta.archive.get", archive.get(key), Result::is_ok)
            .await
            .map_err(|error| error.to_string())
    }

    pub(crate) async fn history(
        &self,
        name: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<HistoryEntry>, HostError> {
        let page = self.read_tx(name, |db, object| object.history_page(db, after, limit))?;
        let segment = match page {
            HistoryPage::Local(entries) => return Ok(entries),
            HistoryPage::Archived(segment) => segment,
        };
        let bytes = self.fetch_segment(&segment.key).await.map_err(HostError::Archive)?;
        self.read_tx(name, |db, object| {
            read_fetched(db, object, after, limit, &segment, bytes.as_deref())
        })
    }

    async fn pull(&self, request: &PullRequest) -> Result<PullAnswer, HostError> {
        let source = Address::aggregate(&request.source.aggregate, &request.source.id);
        let name = self.model.object_name(&source);
        let step = self.read_tx(&name, |db, object| object.pull(db, request, None))?;
        let segment = match step {
            PullStep::Answer(answer) => return Ok(answer),
            PullStep::Fetch(segment) => segment,
        };
        let bytes = self.fetch_segment(&segment.key).await.map_err(HostError::Archive)?;
        self.read_tx(&name, |db, object| {
            check_generation(db, object, request.after, &segment)?;
            match object.pull(db, request, Some((&segment, bytes.as_deref())))? {
                PullStep::Answer(answer) => Ok(answer),
                PullStep::Fetch(_) => {
                    Err(HostError::Archive("pull requested a second fetch".into()))
                }
            }
        })
    }
}

fn read_fetched(
    db: &dyn SqlConn,
    object: &Object,
    after: u64,
    limit: usize,
    segment: &SegmentRef,
    bytes: Option<&[u8]>,
) -> Result<Vec<HistoryEntry>, HostError> {
    check_generation(db, object, after, segment)?;
    object.read_segment(segment, bytes, after, limit)
}

// A rewrite can replace the segment during I/O. The old bytes still pass their own
// checksum, but must never be paired with the new rewrite count in a pull answer.
fn check_generation(
    db: &dyn SqlConn,
    object: &Object,
    after: u64,
    fetched: &SegmentRef,
) -> Result<(), HostError> {
    match object.history_page(db, after, 1)? {
        HistoryPage::Archived(current) if &current == fetched => Ok(()),
        _ => Err(HostError::Archive("history changed during archive read".into())),
    }
}

impl Pass {
    fn history_tx(&mut self, tx: Transaction) -> Result<Progress, HostError> {
        let folding = matches!(tx, Transaction::Refold(_));
        match self.transaction(move |db, object| tx.run(db, object, now())) {
            Err(error) if folding => {
                let retry = Transaction::recover_refold(error)?;
                self.transaction(move |db, object| retry.run(db, object, now()))
            }
            other => other,
        }
    }

    pub(crate) async fn history(&mut self, job: Job) -> Result<(), HostError> {
        let started = Instant::now();
        let time_left = || started.elapsed() < PASS_BUDGET;
        let limit = self.host.limits.refold_pages;
        let job = match job {
            Job::Refold => REFOLD,
            Job::Discover => DISCOVER,
            Job::Merge => MERGE,
            Job::Archive => "archive",
            Job::Garbage => GARBAGE,
            Job::Rewrite | Job::Compact => {
                let job =
                    if job == Job::Rewrite { erasure::Job::Rewrite } else { erasure::Job::Compact };
                let mut runner = Erasure { pass: self, uploaded: false };
                return job.run(&mut runner, limit, time_left).await;
            }
            _ => return Err(failure("non-history job passed to history driver")),
        };
        let mut pages = history::Pages::new(limit);
        let mut action = Action::start(job)?;
        loop {
            let progress = match action {
                Action::Tx(tx) => self.history_tx(tx)?,
                Action::Archive(call) => {
                    let name = match &call {
                        history::ArchiveCall::Refold(_) | history::ArchiveCall::Discover(_) => {
                            "gesta.archive.get"
                        }
                        history::ArchiveCall::Put(_) => "gesta.archive.put",
                        history::ArchiveCall::Delete(_) => "gesta.archive.delete",
                    };
                    let work = call.execute(self.host.resources.archive(), |_| {
                        eprintln!("{job}: archive operation failed");
                    });
                    let progress = self
                        .host
                        .trace_activity(name, work, |step| {
                            matches!(
                                step.next,
                                Some(
                                    Continuation::RefoldFold(_, Ok(Some(_)))
                                        | Continuation::DiscoverRoute(_, Some(_))
                                        | Continuation::ArchiveSeal(_, true)
                                        | Continuation::GarbageCollect(_, true)
                                )
                            )
                        })
                        .await;
                    if matches!(progress.next, Some(Continuation::ArchiveSeal(_, true))) {
                        barrier("archive-put");
                    }
                    progress
                }
                Action::Pull(request) => {
                    let answer = match self
                        .host
                        .trace_activity("gesta.merge.pull", self.host.pull(&request), Result::is_ok)
                        .await
                    {
                        Ok(answer) => Some(answer),
                        Err(
                            HostError::Archive(_)
                            | HostError::Rewriting { .. }
                            | HostError::UnknownTarget { .. }
                            | HostError::UnknownObject(_)
                            | HostError::Answered { retryable: true, .. },
                        ) => None,
                        Err(error) => return Err(error),
                    };
                    history::pulled(answer, |tx| self.history_tx(tx))?
                }
            };
            let Some(next) = pages.advance(job, progress, time_left)? else { return Ok(()) };
            action = next;
        }
    }
}

struct Erasure<'a> {
    pass: &'a mut Pass,
    uploaded: bool,
}

impl Store for Erasure<'_> {
    type Error = HostError;

    fn now(&self) -> Millis {
        now()
    }

    fn transaction<T: 'static>(
        &mut self,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<Applied<T>, HostError> + 'static,
    ) -> Result<T, HostError> {
        let result = self.pass.transaction(work)?;
        // The transaction following a successful rewrite put is the generation swap.
        if std::mem::take(&mut self.uploaded) {
            barrier("rewrite-swapped");
        }
        Ok(result)
    }
}

impl erasure::Runner for Erasure<'_> {
    fn rolled_back(error: HostError) -> Result<HostError, HostError> {
        match error {
            HostError::Unreachable { .. } | HostError::Sql(_) => Err(error),
            other => Ok(other),
        }
    }

    async fn rewrite_tx(
        &mut self,
        input: RewriteInput,
    ) -> Result<(RewriteStep, RewriteInput), HostError> {
        let at = now();
        let step =
            self.pass.host.registered(&self.pass.name, |db, object| input.apply(db, object, at))?;
        Ok((step, input))
    }

    async fn keys(&mut self, subjects: &[String]) -> Result<SealKeys, HostError> {
        self.pass.host.rewrite_keys(subjects)
    }

    async fn get(&mut self, key: &str) -> Result<Result<Option<Vec<u8>>, String>, HostError> {
        Ok(self.pass.host.fetch_segment(key).await)
    }

    async fn put(
        &mut self,
        key: &str,
        bytes: Vec<u8>,
        sha256: [u8; 32],
    ) -> Result<bool, HostError> {
        self.uploaded = match self.pass.host.resources.archive() {
            Some(archive) => self
                .pass
                .host
                .trace_activity("gesta.archive.put", archive.put(key, bytes, sha256), Result::is_ok)
                .await
                .is_ok(),
            None => false,
        };
        Ok(self.uploaded)
    }

    async fn keep(&mut self, page: &RemovedPage) -> Result<Result<(), KeepError>, HostError> {
        let host = &self.pass.host;
        let work = timeout(CALL_TIMEOUT, compaction::keep(&host.handlers, &host.model, page));
        let kept = host
            .trace_activity("gesta.compaction.keep", work, |kept| matches!(kept, Ok(Ok(()))))
            .await
            .unwrap_or_else(|_| Err(KeepError("keeper timed out".into())));
        if kept.is_ok() && !page.events.is_empty() {
            barrier("keeper-kept");
        }
        Ok(kept)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gesta_conformance::fixture::{Credit, Ledger};
    use gesta_core::{Model, SendMeta, bindings::Binding};
    use gesta_host::Limits;
    use gesta_sqlite::SqliteConn;
    use serde_json::json;

    #[test]
    fn a_valid_old_segment_cannot_be_returned_after_a_generation_swap() {
        let model = Model::builder("History")
            .aggregate::<Ledger>(|a| a.handles::<Credit>())
            .archive(Binding::new("ARCHIVE"))
            .build()
            .unwrap();
        let object = Object::new(model.into(), Address::aggregate("Ledger", "a"))
            .unwrap()
            .with_limits(Limits { archive_keep: 0, segment_rows: 2, ..Limits::default() });
        let db = SqliteConn::open_in_memory().unwrap();
        let meta = SendMeta { command_id: "record".into(), ..SendMeta::default() };
        let credit = |amount| json!({"type":"Credited", "amount":amount, "mirror":false});
        object.record(&db, &[credit(3), credit(7)], &meta, 1).unwrap();
        let plan = object.plan_archive(&db, 1).unwrap().value.unwrap();
        object.seal_segment(&db, &plan.segment, 1).unwrap();
        let read = |bytes| read_fetched(&db, &object, 1, 1, &plan.segment, bytes);
        let page = read(Some(&plan.bytes)).unwrap();
        assert_eq!(page[0].event.payload, credit(7));
        assert!(matches!(read(None), Err(HostError::Archive(_))));
        assert!(matches!(read(Some(b"corrupt")), Err(HostError::Archive(_))));

        // The old bytes still exist until garbage collection. Simulate the committed
        // change of generation between planning that read and receiving its answer.
        let next = gesta_host::archive::next_generation(&plan.segment.key);
        db.exec("UPDATE gesta_segments SET key = ?1", &[next.as_str().into()]).unwrap();
        assert!(matches!(read(Some(&plan.bytes)), Err(HostError::Archive(_))));
    }
}
