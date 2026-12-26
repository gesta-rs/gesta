use std::time::Duration;

use gesta_core::{
    Aggregate, Combine, Command, Cx, Envelope, Event, Handles, Keys, Model, SendMeta, StreamId,
    View, ViewOf,
};
use gesta_host::{
    Limits, TokenKeys,
    handlers::Handlers,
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
    }
    let reopened = host(&temp);
    reopened.follow_step(&reopened.model.object_name(&target)).await.unwrap();
    assert!(reopened.hot_status(&target).await.unwrap().relays.is_empty());
}
