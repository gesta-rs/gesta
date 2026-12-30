//! The conformance suite against `gesta-memory`, calm and under injected faults.

use std::sync::Arc;

use gesta_conformance::{
    Failure, Harness, Rollback, WatchReply, failure, fixture, run_all, run_rollback,
};
use gesta_core::{Address, Json, Millis, StreamId};
use gesta_host::{
    CommandRequest, CommandResponse, DeadLetter, DecideRequest, Domain, ProjectionStatus,
    ReadAfter, RunStatus, Snapshot, Token, Touched,
    fetch::HttpHandler,
    handlers::Handlers,
    watch::{Cursor, Mode, Watch},
};
use gesta_memory::{FakeEndpoint, Faults, JournalEntry, Limits, Memory, MemoryError, Watcher};

struct InMemory {
    memory: Memory,
    /// The recorder `Recorded`'s handler posts to.
    recorder: FakeEndpoint,
}

impl InMemory {
    fn new(faults: Faults) -> Self {
        let model = fixture::model().unwrap_or_else(|errors| panic!("invalid fixture: {errors:?}"));
        let recorder = FakeEndpoint::new();
        let handler =
            HttpHandler::<_, fixture::Recorded>::new(recorder.clone(), fixture::RECORDER_URL);
        let handlers = Handlers::new()
            .with::<fixture::Ledger, _>(handler)
            .keeper::<fixture::till::CashUp, _>(fixture::till::Drawer(recorder.clone()));
        let memory = Memory::shared(Arc::new(model)).with_handlers(handlers).unwrap();
        memory.set_faults(faults);
        // The conformance Worker's limits (`worker/wrangler.toml`): retries come quickly, so
        // the clock a settle moves through backoff stays well inside the sagas' deadlines.
        let limits = Limits {
            max_attempts: 50,
            base_backoff: 20,
            max_backoff: 500,
            projection_outage: 40,
            ..Limits::default()
        };
        memory.set_limits(limits).unwrap();
        Self { memory, recorder }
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

    async fn merge_tokens(&self, left: &Token, right: &Token) -> Result<Token, MemoryError> {
        self.memory.merge_tokens(left, right).await
    }

    async fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, MemoryError> {
        Domain::read_after(&self.memory, target, token).await
    }

    async fn projected(
        &self,
        projection: &str,
        token: &Token,
    ) -> Result<gesta_host::CaughtUp, MemoryError> {
        Domain::projected(&self.memory, projection, token).await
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

    async fn compact_history(
        &self,
        target: &Address,
    ) -> Result<gesta_host::Compacted, MemoryError> {
        Domain::compact_history(&self.memory, target).await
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

    async fn recorded(&self, stream: &StreamId) -> Result<Vec<u64>, Failure> {
        Ok(self.recorder.held(&stream.to_string()))
    }

    async fn refuse(&self, key: &str, refused: bool) -> Result<(), Failure> {
        if refused {
            self.recorder.refuse(key);
        } else {
            self.recorder.accept(key);
        }
        Ok(())
    }

    async fn recorder_down(&self, _: &StreamId, down: bool) -> Result<(), Failure> {
        // Each memory suite owns its recorder. The scenarios run one at a time.
        if down {
            self.recorder.take_down();
        } else {
            self.recorder.bring_up();
        }
        Ok(())
    }

    async fn projection_status(&self, projection: &str) -> Result<ProjectionStatus, Failure> {
        self.memory.projection_status(projection).map_err(|e| failure(MemoryError::from(e)))
    }

    async fn balances(&self, ledger: &str) -> Result<Option<Json>, Failure> {
        let sql = format!(
            "SELECT credited, debited, entries FROM {} WHERE ledger = $1",
            fixture::BALANCES_TABLE
        );
        let rows = self.memory.query(fixture::PG.name(), &sql, [ledger.into()]).map_err(failure)?;
        Ok(rows.into_iter().next())
    }

    async fn resume(
        &self,
        projection: &str,
        stream: &StreamId,
        replay: bool,
    ) -> Result<(), Failure> {
        let resumed = if replay {
            self.memory.replay(projection, stream)
        } else {
            self.memory.skip(projection, stream)
        };
        resumed.map_err(|e| failure(MemoryError::from(e)))
    }

    async fn wait(&self, millis: Millis) -> Result<(), String> {
        self.memory.advance(millis);
        self.memory.settle_for(0).map(|_| ()).map_err(|e| e.to_string())
    }

    async fn dead_at(&self, target: &Address) -> Result<Vec<DeadLetter>, Failure> {
        self.memory.dead_letters(target).map_err(failure)
    }

    async fn drain(&self, target: &Address) -> Result<(), String> {
        self.settle().await?;
        let dead = self.dead_at(target).await?;
        if !dead.is_empty() {
            return Err(format!("{target} dead-lettered {dead:?}"));
        }
        Ok(())
    }

    async fn rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<RunStatus, Failure> {
        self.memory.rewrite_run(rewrite, run, input).map_err(failure)
    }

    async fn rewrite_run_status(&self, rewrite: &str, run: &str) -> Result<RunStatus, Failure> {
        self.memory.rewrite_run_status(rewrite, run).map_err(failure)
    }

    async fn close_rewrite_run(&self, rewrite: &str, run: &str) -> Result<RunStatus, Failure> {
        self.memory.close_rewrite_run(rewrite, run).map_err(failure)
    }

    async fn backfill(&self, target: &str) -> Result<RunStatus, Failure> {
        self.memory.backfill(target).map_err(failure)
    }

    async fn backfill_status(&self, target: &str) -> Result<RunStatus, Failure> {
        self.memory.backfill_status(target).map_err(failure)
    }

    async fn compaction_status(
        &self,
        target: &Address,
    ) -> Result<gesta_host::CompactionStatus, Failure> {
        self.memory.compaction_status(target).map_err(|e| failure(MemoryError::from(e)))
    }

    async fn hot_status(&self, target: &Address) -> Result<gesta_host::follow::HotStatus, Failure> {
        self.memory.hot_status(target).map_err(|e| failure(MemoryError::from(e)))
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
    assert_eq!(driver.memory.pending().unwrap(), 0, "outboxes must drain");
}

/// The postgres build's test server, held for the test (Docker).
#[cfg(feature = "postgres")]
fn server() -> gesta_memory::postgres::Held {
    gesta_memory::postgres::hold().unwrap_or_else(|error| panic!("{error}"))
}

/// Without the postgres build, no server to hold.
#[cfg(not(feature = "postgres"))]
struct NoServer;

#[cfg(not(feature = "postgres"))]
fn server() -> NoServer {
    NoServer
}

/// Only the virtual scheduler can hold the run before its first delivery.
#[test]
fn a_rewrite_cannot_close_while_it_is_walking_the_directory() {
    let driver = InMemory::new(Faults::default());
    pollster::block_on(async {
        let started = driver.rewrite_run("DropNotes", "early", &Json::Null).await.unwrap();
        assert_eq!(started.state, gesta_host::RunState::Rewriting);
        let error = driver.close_rewrite_run("DropNotes", "early").await.unwrap_err();
        assert_eq!(error.status, 409);
        assert_eq!(driver.rewrite_run_status("DropNotes", "early").await.unwrap(), started);
    });
}

/// A view added, rolled back and added again, calm and under faults.
#[test]
fn a_rewrite_waits_for_a_view_that_a_rollback_removed() {
    let _server = server();
    for seed in 0..4 {
        let faults = if seed == 0 { 0.0 } else { 0.35 };
        let faults = Faults { fail_delivery: faults, lose_ack: faults, seed, ..Faults::default() };
        let driver = InMemory::new(faults);
        for (phase, model) in [
            (Rollback::Fed, fixture::model()),
            (Rollback::Refused, fixture::rolled_back()),
            (Rollback::Erased, fixture::model()),
        ] {
            driver.memory.upgrade(model.unwrap());
            pollster::block_on(run_rollback(&driver, phase))
                .unwrap_or_else(|error| panic!("{phase:?}, seed {seed}: {error}"));
        }
        assert_eq!(pollster::block_on(driver.dead_letters()).unwrap(), Vec::<String>::new());
    }
}

#[test]
fn memory_conforms() {
    let _server = server();
    check(&InMemory::new(Faults::default()));
}

#[test]
fn recording_preserves_conformance_under_the_same_faults() {
    let _server = server();
    let faults = Faults { fail_delivery: 0.35, lose_ack: 0.35, seed: 1, ..Faults::default() };
    let control = InMemory::new(faults);
    check(&control);
    let InMemory { memory, recorder } = InMemory::new(faults);
    let observed = InMemory { memory: memory.with_observations(), recorder };
    check(&observed);
    assert_eq!(observed.memory.now(), control.memory.now());
    assert_eq!(observed.memory.steps(), control.memory.steps());
    assert!(observed.memory.journal() == control.memory.journal(), "recording changed the journal");
    assert!(
        observed.recorder.entries() == control.recorder.entries(),
        "recording changed the endpoint"
    );
}

#[test]
fn memory_conforms_under_faults() {
    let _server = server();
    for seed in [1, 2, 3, 99] {
        check(&InMemory::new(Faults {
            fail_delivery: 0.35,
            lose_ack: 0.35,
            seed,
            ..Faults::default()
        }));
    }
}
