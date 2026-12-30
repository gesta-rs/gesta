use std::time::Duration;

use gesta_core::{
    Aggregate, Combine, Command, Cx, Envelope, Event, Handles, Keys, Model, SendMeta, StreamId,
    View, ViewOf,
};
use gesta_host::{
    CommandResponse, Domain, Limits, TokenKeys,
    handlers::Handlers,
    observe::{EntryClass, Fact, Operation, Outcome},
    watch::{Frame, REAUTHORIZE, Watch, Watcher as _},
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::*;
use crate::{Config, Stage};

struct Meter;

#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = u64, rejection = ())]
struct Tick(u64);

impl Handles<Tick> for Meter {
    fn decide(_: &u64, command: &Tick, _: &Cx<'_>) -> Result<Vec<Tick>, ()> {
        Ok(vec![command.clone()])
    }

    fn reply(state: &u64, _: &[Tick]) -> u64 {
        *state
    }
}

impl Event for Tick {
    fn kind(&self) -> &'static str {
        "Tick"
    }
}

impl Aggregate for Meter {
    const NAME: &'static str = "Meter";
    type State = u64;
    type Event = Tick;

    fn initial() -> u64 {
        0
    }
    fn evolve(state: &mut u64, event: &Tick) {
        *state += event.0;
    }
}

struct Total;

impl View for Total {
    const NAME: &'static str = "Total";
    type State = u64;
    fn initial(_: &str) -> u64 {
        0
    }
}

impl ViewOf<Meter> for Total {
    fn keys(_: &Envelope<Tick>) -> Keys {
        Keys::one("all")
    }
    fn evolve(state: &mut u64, event: &Envelope<Tick>) {
        *state += event.event.0;
    }
}

impl Combine for Total {
    fn combine(_: &str, parts: &[u64]) -> u64 {
        parts.iter().sum()
    }
}

fn host(temp: &tempfile::TempDir) -> Native {
    let model = Arc::new(
        Model::builder("Test")
            .aggregate::<Meter>(|a| a.handles::<Tick>())
            .view::<Total>(|v| v.of::<Meter>().unordered().split(2).relays(1))
            .build()
            .unwrap(),
    );
    open_model(temp, model)
}

fn open_model(temp: &tempfile::TempDir, model: Arc<Model>) -> Native {
    let host = Stage::lock(&temp.path().join("stage"), &model)
        .unwrap()
        .open(Config {
            model,
            tokens: TokenKeys::for_tests(),
            vault: None,
            limits: Limits {
                watch_page_rows: 1,
                directory: gesta_core::directory::Shape { depth: 0, leaf: 256 },
                ..Limits::default()
            },
            read_wait: 100,
            watch_age: 60_000,
            handlers: Handlers::new(),
            resources: Default::default(),
        })
        .unwrap();
    host.activate().unwrap();
    host
}

async fn next(watcher: &mut Watcher) -> Frame {
    tokio::time::timeout(Duration::from_secs(10), watcher.next()).await.unwrap().unwrap().unwrap()
}

#[tokio::test]
async fn observation_panics_preserve_receipt_wake_and_notifications() {
    use crate::observe::Fault;
    for fault in [Fault::Begin, Fault::Commit, Fault::Close] {
        let temp = tempfile::tempdir().unwrap();
        let host = host(&temp);
        let target = Address::aggregate("Meter", "a");
        let stream = StreamId::new("Meter", "a");
        let meta = SendMeta { command_id: "record".into(), ..Default::default() };
        let mut watcher = host.watch(&target, Mode::Events, None, None).await.unwrap();
        assert_eq!(next(&mut watcher).await, Frame::Live { position: 0 });
        let changed = host.changed.notified();
        host.telemetry.fault.set(Some(fault));
        host.telemetry.capture();
        for duplicate in [false, true] {
            let response = host.record(&stream, vec![json!(7)], meta.clone()).await.unwrap();
            assert!(
                matches!(response, CommandResponse::Accepted { receipt } if receipt.duplicate == duplicate)
            );
            assert!(!host.telemetry.enabled());
        }
        assert!(futures_util::poll!(Box::pin(changed)).is_ready());
        let name = host.model.object_name(&target);
        let slot = host.slot(&name).unwrap();
        assert!(crate::storage::registration(&slot.db).unwrap().0.is_some());
        assert_eq!(host.read(&target).await.unwrap().version, 1);
        host.watch_step(&name).await.unwrap();
        assert_eq!(next(&mut watcher).await.cursor(), Some(Cursor::Events(1)));
    }
}

fn ordered(temp: &tempfile::TempDir) -> Native {
    let model = Model::builder("Test")
        .aggregate::<Meter>(|a| a.handles::<Tick>())
        .view::<Total>(|v| v.of::<Meter>().keyed_by_source())
        .build()
        .unwrap();
    open_model(temp, Arc::new(model))
}

#[tokio::test]
async fn rolled_back_completion_observes_sends_but_not_source_progress() {
    let temp = tempfile::tempdir().unwrap();
    let host = ordered(&temp);
    let source = Address::aggregate("Meter", "all");
    let view = Address::view("Total", "all");
    let name = host.model.object_name(&source);
    let mut pass = crate::Pass::claim(host.clone(), name.clone(), crate::now(), None);
    host.telemetry.capture();
    let meta = SendMeta { command_id: "tick".into(), ..Default::default() };
    let CommandResponse::Accepted { receipt } =
        host.record(&StreamId::new("Meter", "all"), vec![json!(7)], meta).await.unwrap()
    else {
        panic!()
    };
    let token = Token::decode(&receipt.token).unwrap();
    {
        let mut waiting = Box::pin(host.read_after(&view, &token));
        assert!(futures_util::poll!(&mut waiting).is_pending());
    }
    assert!(!host.read_after(&view, &token).await.unwrap().caught_up);
    let before = host.pending(&source).await.unwrap();
    let slot = host.slot(&name).unwrap();
    let db = slot.db.connection();
    db.execute_batch("CREATE TEMP TRIGGER fail_ack BEFORE DELETE ON gesta_outbox BEGIN SELECT RAISE(ABORT,'failed ack'); END").unwrap();
    let error = Box::pin(gesta_host::driver::run(&mut pass, 1, 100)).await.unwrap_err();
    assert!(error.to_string().contains("failed ack"));
    assert_eq!(host.pending(&source).await.unwrap(), before);
    // One expired waiter and one cancelled waiter, both for the same token.
    let facts = host.telemetry.take();
    assert_eq!(
        facts.iter().filter(|f| matches!(f, Fact::WaitExpired(Operation::ReadAfter))).count(),
        1
    );
    assert!(facts.iter().any(|f| matches!(
        f,
        Fact::Operation { operation: Operation::ReadAfter, outcome: Outcome::NotCaughtUp, .. }
    )));
    assert!(facts.iter().any(|f| matches!(
        f,
        Fact::Operation { operation: Operation::Record, outcome: Outcome::Accepted, .. }
    )));
    assert_eq!(
        facts
            .iter()
            .filter(|f| matches!(
                f,
                Fact::Operation {
                    operation: Operation::ReadAfter,
                    outcome: Outcome::Cancelled,
                    ..
                }
            ))
            .count(),
        1
    );
    assert!(facts.iter().any(|f| matches!(f, Fact::Send { outcome: Outcome::Succeeded, .. })));
    assert!(!facts.iter().any(|f| matches!(f, Fact::Entries { .. } | Fact::Remaining(_))));
    db.execute_batch("DROP TRIGGER fail_ack").unwrap();
    let delivered = Box::pin(gesta_host::driver::run(&mut pass, 1, 100)).await.unwrap();
    assert!(delivered > 0);
    let read = host.read_after(&view, &token).await.unwrap();
    assert!(read.caught_up);
    assert_eq!(read.snapshot.state, json!(7));
    let facts = host.telemetry.take();
    assert!(facts.contains(&Fact::Entries { class: EntryClass::Delivered, count: delivered }));
    assert!(facts.contains(&Fact::Remaining(host.pending(&source).await.unwrap())));
    assert!(facts.iter().any(|f| matches!(
        f,
        Fact::Operation { operation: Operation::ReadAfter, outcome: Outcome::CaughtUp, .. }
    )));
}

#[tokio::test]
async fn a_cancelled_handshake_never_opens_a_socket_or_starts_replay() {
    let temp = tempfile::tempdir().unwrap();
    let host = ordered(&temp);
    let meta = SendMeta { command_id: "tick".into(), ..Default::default() };
    let CommandResponse::Accepted { receipt } =
        host.record(&StreamId::new("Meter", "all"), vec![json!(7)], meta).await.unwrap()
    else {
        panic!()
    };
    let token = Token::decode(&receipt.token).unwrap();
    let view = Address::view("Total", "all");
    host.telemetry.capture();
    {
        let mut opening = Box::pin(host.watch(&view, Mode::State, None, Some(&token)));
        assert!(futures_util::poll!(&mut opening).is_pending());
    }
    let facts = host.telemetry.take();
    assert_eq!(
        facts
            .iter()
            .filter(|fact| matches!(
                fact,
                Fact::Operation { operation: Operation::Watch, outcome: Outcome::Cancelled, .. }
            ))
            .count(),
        1
    );
    assert!(
        !facts.iter().any(|fact| matches!(fact, Fact::WatchReplay { .. } | Fact::WatchClose(_)))
    );
    assert_eq!(host.watches.slots.available_permits(), MAX_WATCHERS);
}

#[tokio::test]
async fn replay_ends_once_at_live_or_cancellation_not_on_each_page() {
    let temp = tempfile::tempdir().unwrap();
    let host = host(&temp);
    let target = Address::aggregate("Meter", "a");
    let name = host.model.object_name(&target);
    let meta = SendMeta { command_id: "tick".into(), ..Default::default() };
    host.record(&StreamId::new("Meter", "a"), vec![json!(3), json!(7)], meta).await.unwrap();
    for outcome in [Outcome::Cancelled, Outcome::Succeeded] {
        host.telemetry.capture();
        let mut watcher = host.watch(&target, Mode::Events, None, None).await.unwrap();
        assert_eq!(next(&mut watcher).await.cursor(), Some(Cursor::Events(1)));
        let facts = host.telemetry.take();
        assert!(facts.iter().any(|fact| matches!(
            fact,
            Fact::Operation { operation: Operation::Watch, outcome: Outcome::Accepted, .. }
        )));
        assert!(
            !facts
                .iter()
                .any(|fact| matches!(fact, Fact::WatchReplay { .. } | Fact::WatchClose(_)))
        );
        if outcome == Outcome::Succeeded {
            host.watch_step(&name).await.unwrap();
            assert_eq!(next(&mut watcher).await.cursor(), Some(Cursor::Events(2)));
            assert_eq!(next(&mut watcher).await, Frame::Live { position: 2 });
            host.watch_step(&name).await.unwrap();
        }
        drop(watcher);
        let facts = host.telemetry.take();
        let mut lifecycle = facts
            .iter()
            .filter(|fact| matches!(fact, Fact::WatchReplay { .. } | Fact::WatchClose(_)));
        assert!(
            matches!(lifecycle.next(), Some(Fact::WatchReplay { outcome: actual, .. }) if *actual == outcome)
        );
        assert_eq!(lifecycle.next(), Some(&Fact::WatchClose(CloseReason::Client)));
        assert_eq!(lifecycle.next(), None);
    }
}

#[tokio::test]
async fn losing_a_queued_page_resumes_from_the_received_cursor() {
    let temp = tempfile::tempdir().unwrap();
    let host = host(&temp);
    let target = Address::aggregate("Meter", "a");
    let name = host.model.object_name(&target);
    let mut watcher = host.watch(&target, Mode::Events, None, None).await.unwrap();
    assert_eq!(next(&mut watcher).await, Frame::Live { position: 0 });
    assert!(!host.stage.allocated(&name).unwrap());
    let meta = SendMeta { command_id: "record".into(), ..Default::default() };
    host.record(&StreamId::new("Meter", "a"), vec![json!(3), json!(7)], meta).await.unwrap();
    host.watch_step(&name).await.unwrap();
    assert_eq!(next(&mut watcher).await.cursor(), Some(Cursor::Events(1)));
    watcher.disconnect();
    assert_eq!(watcher.cursor(), Some(Cursor::Events(1)));
    assert_eq!(next(&mut watcher).await.cursor(), Some(Cursor::Events(2)));
    assert_eq!(next(&mut watcher).await, Frame::Live { position: 2 });
}

#[tokio::test]
async fn a_partition_reaches_an_already_joined_relay_without_a_root_read() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let temp = tempfile::tempdir().unwrap();
            let host = host(&temp);
            host.telemetry.capture();
            let mut driver = host.start();
            let target = Address::view("Total", "all");
            let mut watcher = host.watch(&target, Mode::State, None, None).await.unwrap();
            assert!(matches!(next(&mut watcher).await, Frame::State { version: 0, .. }));
            let meta = SendMeta { command_id: "tick".into(), ..Default::default() };
            host.record(&StreamId::new("Meter", "a"), vec![json!(7)], meta).await.unwrap();
            let frame = tokio::select! {
                result = &mut driver => panic!("scheduler stopped: {result:?}"),
                frame = next(&mut watcher) => frame,
            };
            assert!(matches!(frame, Frame::State { state, .. } if state == json!(7)));
            let facts = host.telemetry.take();
            assert!(
                facts
                    .iter()
                    .filter(|fact| matches!(
                        fact,
                        Fact::Progress {
                            job: gesta_host::driver::Job::Followers,
                            outcome: Outcome::Succeeded,
                            items: Some(1),
                            ..
                        }
                    ))
                    .count()
                    >= 2
            );
            assert!(!facts.iter().any(|fact| matches!(fact, Fact::WatchReplay { .. })));
            driver.abort();
        })
        .await;
}

#[tokio::test]
async fn an_idle_relay_expires_without_a_file_and_is_forgotten_after_restart() {
    let temp = tempfile::tempdir().unwrap();
    let target = Address::view("Total", "all");
    {
        let host = host(&temp);
        host.telemetry.capture();
        let mut sub = host.open_watch(&target, Mode::State, None, None).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), sub.inbox.recv()).await.unwrap().is_ok()
        );
        assert_eq!(host.hot_status(&target).await.unwrap().relays, [0]);
        // Move just this attachment's deadline, without relying on wall-clock sleeps.
        host.watches
            .groups
            .borrow_mut()
            .get_mut(&sub.name)
            .unwrap()
            .sockets
            .get_mut(&sub.id)
            .unwrap()
            .socket
            .deadline = 1;
        host.watch_step(&sub.name).await.unwrap();
        let close = tokio::time::timeout(Duration::from_secs(1), sub.inbox.recv()).await.unwrap();
        assert!(matches!(close, Err((REAUTHORIZE, _))));
        assert!(!host.stage.allocated(&sub.name).unwrap());
        drop(sub);
        let facts = host.telemetry.take();
        let mut closes = facts.iter().filter(|fact| matches!(fact, Fact::WatchClose(_)));
        assert_eq!(closes.next(), Some(&Fact::WatchClose(CloseReason::Reauthorize)));
        assert_eq!(closes.next(), None);
    }
    let reopened = host(&temp);
    reopened.follow_step(&reopened.model.object_name(&target)).await.unwrap();
    assert!(reopened.hot_status(&target).await.unwrap().relays.is_empty());
}
