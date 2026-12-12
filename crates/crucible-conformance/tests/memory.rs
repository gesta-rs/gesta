//! The conformance suite against `crucible-memory`, calm and under injected faults.

use std::sync::Arc;

use crucible_conformance::{Driver, Failure, fixture, run_all};
use crucible_core::Address;
use crucible_host::{
    CommandRequest, CommandResponse, HostError, ReadAfter, RunStatus, Snapshot, Token, Touched,
};
use crucible_memory::{Faults, JournalEntry, Limits, Memory};

struct InMemory {
    memory: Memory,
}

impl InMemory {
    fn new(faults: Faults) -> Self {
        let model = fixture::model().unwrap_or_else(|errors| panic!("invalid fixture: {errors:?}"));
        let memory = Memory::shared(Arc::new(model));
        memory.set_faults(faults);
        memory.set_limits(Limits { max_attempts: 50, ..Limits::default() }).unwrap();
        Self { memory }
    }
}

/// An object's error as the platforms answer it: its status and message.
fn failure(error: HostError) -> Failure {
    Failure { status: error.status(), error: error.to_string() }
}

impl Driver for InMemory {
    async fn send(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, Failure> {
        self.memory.send(target, request).map_err(failure)
    }

    async fn read(&self, target: &Address) -> Result<Snapshot, Failure> {
        self.memory.read(target).map_err(failure)
    }

    async fn read_after(&self, target: &Address, token: &str) -> Result<ReadAfter, String> {
        let token = Token::decode(token).map_err(|e| e.to_string())?;
        self.memory.read_after(target, &token).map_err(|e| e.to_string())
    }

    async fn settle(&self) -> Result<(), String> {
        self.memory.settle().map(|_| ()).map_err(|e| e.to_string())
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
    assert_eq!(report.results.len(), 15);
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
