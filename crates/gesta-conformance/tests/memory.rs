//! The conformance suite against `gesta-memory`, calm and under injected faults.

use std::sync::Arc;

use gesta_conformance::{Failure, Harness, WatchReply, failure, fixture, run_all};
use gesta_core::{Address, Millis};
use gesta_host::{
    CommandRequest, CommandResponse, DeadLetter, DecideRequest, Domain, ReadAfter, RunStatus,
    Snapshot, Token, Touched,
    watch::{Cursor, Mode, Watch},
};
use gesta_memory::{Faults, JournalEntry, Limits, Memory, MemoryError, Watcher};

struct InMemory {
    memory: Memory,
}

impl InMemory {
    fn new(faults: Faults) -> Self {
        let model = fixture::model().unwrap_or_else(|errors| panic!("invalid fixture: {errors:?}"));
        let memory = Memory::shared(Arc::new(model));
        memory.set_faults(faults);
        // The conformance Worker's limits (`worker/wrangler.toml`): retries come quickly, so
        // the clock a settle moves through backoff stays well inside the sagas' deadlines.
        let limits =
            Limits { max_attempts: 50, base_backoff: 20, max_backoff: 500, ..Limits::default() };
        memory.set_limits(limits).unwrap();
        Self { memory }
    }
}

impl Domain for InMemory {
    type Error = MemoryError;

    async fn command(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, MemoryError> {
        self.memory.command(target, request).await
    }

    async fn decision(&self, request: &DecideRequest) -> Result<CommandResponse, MemoryError> {
        Domain::decision(&self.memory, request).await
    }

    async fn read(&self, target: &Address) -> Result<Snapshot, MemoryError> {
        Domain::read(&self.memory, target).await
    }

    async fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, MemoryError> {
        Domain::read_after(&self.memory, target, token).await
    }

    async fn reveal(
        &self,
        sealed: &[gesta_core::Json],
    ) -> Result<Vec<gesta_host::reveal::Answer>, MemoryError> {
        Domain::reveal(&self.memory, sealed).await
    }

    async fn forget(&self, subject: &str) -> Result<(), MemoryError> {
        Domain::forget(&self.memory, subject).await
    }

    async fn rewrite_history(
        &self,
        target: &Address,
        request: &gesta_host::RewriteRequest,
    ) -> Result<gesta_host::RewriteResponse, MemoryError> {
        Domain::rewrite_history(&self.memory, target, request).await
    }
}

impl Watch for InMemory {
    type Error = MemoryError;
    type Watcher<'a> = Watcher<'a>;

    async fn watch(
        &self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Watcher<'_>, MemoryError> {
        self.memory.watch(target, mode, cursor, after)
    }
}

impl Harness for InMemory {
    async fn send_on_watch(&self, target: &Address, text: &str) -> Result<WatchReply, Failure> {
        let mut watcher = self.memory.watch(target, Mode::State, None, None).map_err(failure)?;
        watcher.next_frame().map_err(failure)?;
        Ok(match watcher.message(text) {
            Some(reply) => WatchReply::Text(reply),
            None => WatchReply::Closed(watcher.closed().map_or(0, |(code, _)| code)),
        })
    }

    async fn read_revealed(&self, target: &Address) -> Result<Snapshot, Failure> {
        self.memory.read_revealed(target).map_err(|e| failure(MemoryError::from(e)))
    }

    async fn settle(&self) -> Result<(), String> {
        self.memory.settle().map(|_| ()).map_err(|e| e.to_string())
    }

    async fn wait(&self, millis: Millis) -> Result<(), String> {
        self.memory.advance(millis);
        self.settle().await
    }

    async fn dead_at(&self, target: &Address) -> Result<Vec<DeadLetter>, Failure> {
        self.memory.dead_letters(target).map_err(failure)
    }

    async fn backfill(&self, target: &str) -> Result<RunStatus, Failure> {
        self.memory.backfill(target).map_err(failure)
    }

    async fn backfill_status(&self, target: &str) -> Result<RunStatus, Failure> {
        self.memory.backfill_status(target).map_err(failure)
    }

    /// Memory reaches objects by name only: touching one by name stands in for its id.
    async fn touch(&self, targets: &[Address]) -> Result<Touched, Failure> {
        let mut touched = Touched::default();
        for target in targets {
            if self.memory.touch(target).map_err(failure)? {
                touched.touched += 1;
            } else {
                touched.missing += 1;
            }
        }
        Ok(touched)
    }

    async fn dead_letters(&self) -> Result<Vec<String>, String> {
        Ok(self
            .memory
            .journal()
            .into_iter()
            .filter_map(|entry| match entry {
                JournalEntry::DeadLettered { from, dead } => Some(format!(
                    "{from} -> {} after {} attempts: {}",
                    dead.target, dead.attempts, dead.error
                )),
                _ => None,
            })
            .collect())
    }

    fn run_id(&self) -> String {
        "mem".into()
    }
}

fn check(driver: &InMemory) {
    let report = pollster::block_on(run_all(driver));
    println!("{report}");
    assert!(report.passed(), "conformance failures:\n{report}");
    assert_eq!(report.results.len(), 41);
    assert_eq!(driver.memory.pending().unwrap(), 0, "outboxes must drain");
}

#[test]
fn memory_conforms() {
    check(&InMemory::new(Faults::default()));
}

#[test]
fn memory_conforms_under_faults() {
    for seed in [1, 2, 3, 99] {
        check(&InMemory::new(Faults { fail_delivery: 0.35, lose_ack: 0.35, seed }));
    }
}
