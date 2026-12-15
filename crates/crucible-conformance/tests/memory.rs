//! The conformance suite against `crucible-memory`, calm and under injected faults.

use std::sync::Arc;

use crucible_conformance::{Failure, Harness, failure, fixture, run_all};
use crucible_core::{Address, Millis};
use crucible_host::{
    CommandRequest, CommandResponse, DeadLetter, DecideRequest, Domain, ReadAfter, RunStatus,
    Snapshot, Token, Touched,
};
use crucible_memory::{Faults, JournalEntry, Limits, Memory, MemoryError};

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
        sealed: &[crucible_core::Json],
    ) -> Result<Vec<crucible_host::reveal::Answer>, MemoryError> {
        Domain::reveal(&self.memory, sealed).await
    }

    async fn forget(&self, subject: &str) -> Result<(), MemoryError> {
        Domain::forget(&self.memory, subject).await
    }
}

impl Harness for InMemory {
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
    assert_eq!(report.results.len(), 30);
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
