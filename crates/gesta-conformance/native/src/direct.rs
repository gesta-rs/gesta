//! Conformance over the local client. Waiting observes the scheduler, never drives an alarm.

use std::{cell::RefCell, collections::BTreeSet, path::Path, time::Duration};

use gesta_conformance::{
    Failure, Harness, Rollback, WatchReply, failure, fixture, run_all, run_rollback,
};
use gesta_core::{Address, Aggregate, Json, Millis, StreamId};
use gesta_host::{
    CommandRequest, CommandResponse, Compacted, CompactionStatus, DeadLetter, DecideRequest,
    Domain, HostError, ProjectionStatus, ReadAfter, Resume, RewriteRequest, RewriteResponse,
    RunStatus, Snapshot, Token, Touched,
    follow::HotStatus,
    reveal,
    watch::{Cursor, Mode, Watch, Watcher},
};
use gesta_native::Native;
use tokio::{
    task::LocalSet,
    time::{sleep, timeout},
};

use super::Fixture;

struct Direct {
    fixture: Fixture,
    senders: RefCell<BTreeSet<Address>>,
    run: String,
}

impl Direct {
    fn host(&self) -> &Native {
        &self.fixture.host
    }

    async fn wait_for_outbox(&self, target: &Address) -> Result<(), String> {
        for _ in 0..self.patience() {
            if self.host().pending(target).await.map_err(failure)? == 0 {
                return Ok(());
            }
            self.settle().await?;
        }
        Err(format!("{target}'s outbox never drained"))
    }
}

impl Domain for Direct {
    type Error = HostError;

    async fn command(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, HostError> {
        let response = self.host().command(target, request).await?;
        let mut senders = self.senders.borrow_mut();
        if target.name == fixture::Ledger::NAME {
            senders.extend(fixture::senders(&target.key));
        } else if target.name == fixture::till::Till::NAME {
            senders.insert(target.clone());
        }
        if request.command == "Transfer"
            && let Some(key) = request.payload.get("key").and_then(Json::as_str)
        {
            senders.insert(fixture::saga(key));
        }
        Ok(response)
    }

    async fn decision(&self, request: &DecideRequest) -> Result<CommandResponse, HostError> {
        let response = self.host().decision(request).await?;
        for key in ["from", "to"] {
            if let Some(id) = request.payload.get(key).and_then(Json::as_str) {
                self.senders.borrow_mut().extend(fixture::senders(id));
            }
        }
        Ok(response)
    }

    async fn read(&self, target: &Address) -> Result<Snapshot, HostError> {
        self.host().read(target).await
    }

    async fn merge_tokens(&self, left: &Token, right: &Token) -> Result<Token, HostError> {
        self.host().merge_tokens(left, right).await
    }

    async fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, HostError> {
        self.host().read_after(target, token).await
    }

    async fn projected(
        &self,
        name: &str,
        token: &Token,
    ) -> Result<gesta_host::CaughtUp, HostError> {
        self.host().projected(name, token).await
    }

    async fn reveal(&self, sealed: &[Json]) -> Result<Vec<reveal::Answer>, HostError> {
        self.host().reveal(sealed).await
    }

    async fn forget(&self, subject: &str) -> Result<(), HostError> {
        self.host().forget(subject).await
    }

    async fn compact_history(&self, target: &Address) -> Result<Compacted, HostError> {
        self.host().compact_history(target).await
    }

    async fn rewrite_history(
        &self,
        target: &Address,
        request: &RewriteRequest,
    ) -> Result<RewriteResponse, HostError> {
        self.host().rewrite_history(target, request).await
    }
}

impl Watch for Direct {
    type Error = HostError;
    type Watcher<'a> = <Native as Watch>::Watcher<'a>;

    async fn watch(
        &self,
        target: &Address,
        mode: Mode,
        cursor: Option<Cursor>,
        after: Option<&Token>,
    ) -> Result<Self::Watcher<'_>, HostError> {
        self.host().watch(target, mode, cursor, after).await
    }
}

fn internal(error: impl ToString) -> Failure {
    Failure { status: 500, error: error.to_string() }
}

impl Harness for Direct {
    async fn send_on_watch(&self, target: &Address, text: &str) -> Result<WatchReply, Failure> {
        let mut watcher = self.watch(target, Mode::State, None, None).await.map_err(failure)?;
        watcher.next().await.ok_or_else(|| internal("no initial watch frame"))?.map_err(failure)?;
        match watcher.message(text) {
            Some(reply) => Ok(WatchReply::Text(reply)),
            None => watcher
                .closed()
                .map(|(code, _)| WatchReply::Closed(code))
                .ok_or_else(|| internal("watch neither replied nor closed")),
        }
    }

    async fn read_revealed(&self, target: &Address) -> Result<Snapshot, Failure> {
        let mut snapshot = self.read(target).await.map_err(failure)?;
        let answers = self.reveal(&reveal::sentinels(&snapshot.state)).await.map_err(failure)?;
        reveal::substitute(&mut snapshot.state, answers).map_err(internal)?;
        Ok(snapshot)
    }

    async fn settle(&self) -> Result<(), String> {
        self.wait(25).await
    }

    async fn wait(&self, millis: Millis) -> Result<(), String> {
        sleep(Duration::from_millis(millis)).await;
        Ok(())
    }

    fn patience(&self) -> u32 {
        if cfg!(feature = "faults") { 1600 } else { 400 }
    }

    async fn recorded(&self, stream: &StreamId) -> Result<Vec<u64>, Failure> {
        self.fixture.recorder.held(&stream.to_string()).map_err(internal)
    }

    async fn refuse(&self, key: &str, refused: bool) -> Result<(), Failure> {
        self.fixture.recorder.refuse(key, refused).map_err(internal)
    }

    async fn recorder_down(&self, stream: &StreamId, down: bool) -> Result<(), Failure> {
        self.fixture.recorder.down(&stream.to_string(), down).map_err(internal)
    }

    async fn projection_status(&self, name: &str) -> Result<ProjectionStatus, Failure> {
        self.host().projection_status(name).await.map_err(failure)
    }

    async fn resume(&self, name: &str, stream: &StreamId, replay: bool) -> Result<(), Failure> {
        let action = if replay { Resume::Replay } else { Resume::Skip };
        self.host().resume(name, stream, action).await.map(|_| ()).map_err(failure)
    }

    #[cfg(feature = "postgres")]
    async fn balances(&self, ledger: &str) -> Result<Option<Json>, Failure> {
        self.fixture.balances(ledger).await.map_err(failure)
    }

    #[cfg(not(feature = "postgres"))]
    async fn balances(&self, _: &str) -> Result<Option<Json>, Failure> {
        Err(Failure { status: 404, error: "PG not bound".into() })
    }

    async fn dead_at(&self, target: &Address) -> Result<Vec<DeadLetter>, Failure> {
        self.host().dead_letters(target).await.map_err(failure)
    }

    async fn drain(&self, target: &Address) -> Result<(), String> {
        self.wait_for_outbox(target).await?;
        let dead = self.dead_at(target).await?;
        if !dead.is_empty() {
            return Err(format!("{target} dead-lettered {dead:?}"));
        }
        Ok(())
    }

    async fn dead_letters(&self) -> Result<Vec<String>, String> {
        let mut found = Vec::new();
        let senders = self.senders.take();
        for sender in &senders {
            self.wait_for_outbox(sender).await?;
            for dead in self.dead_at(sender).await? {
                found.push(format!(
                    "{sender} -> {} after {} attempts: {}",
                    dead.target, dead.attempts, dead.error
                ));
            }
        }
        self.senders.replace(senders);
        Ok(found)
    }

    async fn rewrite_run(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<RunStatus, Failure> {
        self.host().rewrite_run(rewrite, run, input).await.map_err(failure)
    }

    async fn rewrite_run_status(&self, rewrite: &str, run: &str) -> Result<RunStatus, Failure> {
        self.host().rewrite_run_status(rewrite, run).await.map_err(failure)
    }

    async fn close_rewrite_run(&self, rewrite: &str, run: &str) -> Result<RunStatus, Failure> {
        self.host().close_rewrite_run(rewrite, run).await.map_err(failure)
    }

    async fn backfill(&self, target: &str) -> Result<RunStatus, Failure> {
        self.host().backfill(target).await.map_err(failure)
    }

    async fn backfill_status(&self, target: &str) -> Result<RunStatus, Failure> {
        self.host().backfill_status(target).await.map_err(failure)
    }

    async fn compaction_status(&self, target: &Address) -> Result<CompactionStatus, Failure> {
        self.host().compaction_status(target).await.map_err(failure)
    }

    async fn hot_status(&self, target: &Address) -> Result<HotStatus, Failure> {
        self.host().hot_status(target).await.map_err(failure)
    }

    async fn touch(&self, targets: &[Address]) -> Result<Touched, Failure> {
        let ids = targets
            .iter()
            .map(|target| self.host().id_of(target))
            .collect::<Result<Vec<_>, _>>()
            .map_err(failure)?;
        self.host().touch(&ids).await.map_err(failure)
    }

    fn run_id(&self) -> String {
        self.run.clone()
    }
}

// Each phase owns its LocalSet so all connections, tasks and the stage lock drop before reopen.
async fn exercise(dir: &Path, phase: Option<Rollback>) {
    LocalSet::new().run_until(async {
            let fixture = Fixture::open(&dir.join("stage"), None, phase == Some(Rollback::Refused)).unwrap();
        let scheduler = fixture.host.start();
        let driver = Direct {
            fixture,
            senders: RefCell::default(),
            run: dir.file_name().unwrap().to_string_lossy().to_ascii_lowercase(),
        };
        let suite = async {
            if let Some(phase) = phase {
                run_rollback(&driver, phase).await.unwrap_or_else(|e| panic!("{phase:?}: {e}"));
                assert!(driver.dead_letters().await.unwrap().is_empty());
            } else {
                let report = run_all(&driver).await;
                println!("{report}");
                assert!(report.passed(), "conformance failures:\n{report}");
            }
        };
        tokio::select! {
            result = scheduler => panic!("native scheduler exited: {result:?}"),
            result = timeout(Duration::from_secs(240), suite) => result.expect("native suite timed out"),
        }
    }).await;
}

#[tokio::test]
async fn native_conforms() {
    let dir = tempfile::Builder::new().prefix("native").tempdir().unwrap();
    exercise(dir.path(), None).await;
}

#[tokio::test]
async fn a_rewrite_waits_for_a_removed_consumer_across_restarts() {
    let dir = tempfile::Builder::new().prefix("native").tempdir().unwrap();
    for phase in [Rollback::Fed, Rollback::Refused, Rollback::Erased] {
        exercise(dir.path(), Some(phase)).await;
    }
}
