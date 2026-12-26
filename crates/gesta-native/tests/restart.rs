//! Real process death, including the interval between a SQLite commit and publication.
use std::{path::Path, sync::Arc, time::Duration};

use gesta_conformance::fixture::{Credit, Later, Ledger, Mirror, mirror_of};
use gesta_core::{Address, Model};
use gesta_host::{Domain, DomainExt, HostError, TokenKeys, handlers::Handlers};
use gesta_native::{Config, Native, Stage};
use serde_json::json;
use tokio::{
    task::LocalSet,
    time::{sleep, timeout},
};

fn open(dir: &Path) -> Result<Native, HostError> {
    let model = Arc::new(
        Model::builder("Restart")
            .aggregate::<Ledger>(|a| a.handles::<Credit>().handles::<Later>())
            .policy::<Mirror>(|p| p.of::<Ledger>().sends::<Ledger, Credit>())
            .build()
            .unwrap(),
    );
    let host = Stage::lock(dir, &model)?.open(Config {
        model,
        tokens: TokenKeys::for_tests(),
        vault: None,
        limits: Default::default(),
        read_wait: 500,
        watch_age: 60_000,
        handlers: Handlers::new(),
        resources: Default::default(),
    })?;
    host.activate()?;
    Ok(host)
}

fn address(id: &str) -> Address {
    Address::aggregate("Ledger", id)
}

#[cfg(feature = "test-hooks")]
async fn paid(host: &Native, id: &str) {
    wait_for_payment(host, id, Duration::from_secs(8)).await;
}

async fn wait_for_payment(host: &Native, id: &str, budget: Duration) {
    let observer = address(&mirror_of(id));
    timeout(budget, async {
        loop {
            let snapshot = host.read(&observer).await.unwrap();
            if snapshot.version > 0 {
                assert_eq!(snapshot.version, 1);
                assert_eq!(snapshot.state, json!({"balance":7}));
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the source must be scheduled without a caller");
}

#[test]
fn stage_refuses_a_second_owner_and_missing_files() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("data");
    let host = open(&path).unwrap();
    assert!(open(&path).is_err());
    let resource = Stage::lock(&path.join("other"), host.model()).unwrap();
    let store = resource.store("ledger", "CREATE TABLE entries(id TEXT)").unwrap();
    drop(resource);
    assert!(Stage::lock(&path.join("other"), host.model()).is_err());
    drop(store);
    let owner = Stage::lock(&path.join("other"), host.model()).unwrap();
    assert!(owner.existing_store("ledger").is_ok());
    drop(host);
    std::fs::remove_file(path.join("stage.sqlite")).unwrap();
    assert!(open(&path).is_err());
}

#[tokio::test(flavor = "current_thread")]
async fn misses_are_not_allocations_and_eviction_does_not_cancel_timers() {
    LocalSet::new()
        .run_until(async {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("data");
            let host = open(&path).unwrap();
            let id = "../a/你好";
            let opaque = host.id_of(&address(id)).unwrap();
            assert_eq!(host.read(&address(id)).await.unwrap().version, 0);
            assert_eq!(host.touch(std::slice::from_ref(&opaque)).await.unwrap().missing, 1);
            assert!(host.names().unwrap().is_empty());
            host.send::<Ledger, Later>(id, &Later { delay: 10 }, "later").await.unwrap();
            for n in 0..132 {
                host.send::<Ledger, Later>(&format!("cold{n}"), &Later { delay: 600_000 }, "later")
                    .await
                    .unwrap();
            }
            let runner = host.start();
            // The mirror competes with the initial directory work for all 132 cold writers.
            wait_for_payment(&host, id, Duration::from_secs(60)).await;
            runner.abort();
            let _ = runner.await;
            drop(host);
            std::fs::remove_file(
                path.join("object").join(&opaque[..2]).join(format!("{opaque}.sqlite")),
            )
            .unwrap();
            assert!(open(&path).is_err());
        })
        .await
}

#[cfg(feature = "test-hooks")]
mod kills {
    use super::*;
    use gesta_host::{
        Sent,
        watch::{Cursor, Frame, Mode, Watch, Watcher},
    };
    use std::{
        io::{BufRead, BufReader},
        process::{Child, Command, Stdio},
        sync::mpsc,
    };
    struct Victim(Child);
    impl Drop for Victim {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    #[test]
    #[ignore = "only launched by the parent"]
    fn victim() {
        let path = std::env::var_os("GESTA_VICTIM").unwrap();
        let point = std::env::var("GESTA_TEST_BARRIER").unwrap();
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(
            LocalSet::new().run_until(async {
                let host = open(Path::new(&path)).unwrap();
                let runner = host.start();
                if point.starts_with("watch-") {
                    host.send::<Ledger, Credit>(
                        "source",
                        &Credit { amount: 3, mirror: false, of: None },
                        "first",
                    )
                    .await
                    .unwrap();
                    let _socket =
                        host.watch(&address("source"), Mode::Events, None, None).await.unwrap();
                    host.send::<Ledger, Credit>(
                        "source",
                        &Credit { amount: 5, mirror: false, of: None },
                        "second",
                    )
                    .await
                    .unwrap();
                } else {
                    host.send::<Ledger, Later>("source", &Later { delay: 0 }, "later")
                        .await
                        .unwrap();
                }
                runner.await.unwrap().unwrap();
            }),
        );
    }

    fn kill_at(path: &Path, point: &str) {
        let mut child = Victim(
            Command::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", "kills::victim", "--nocapture"])
                .env("GESTA_VICTIM", path)
                .env("GESTA_TEST_BARRIER", point)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let pipe = child.0.stdout.take().unwrap();
        let (send, recv) = mpsc::channel();
        let expected = format!("barrier {point}");
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(pipe).lines().map_while(Result::ok) {
                if line == expected {
                    let _ = send.send(());
                    break;
                }
            }
        });
        recv.recv_timeout(Duration::from_secs(15))
            .unwrap_or_else(|error| panic!("barrier {point}: {error}"));
        child.0.kill().unwrap();
        assert!(!child.0.wait().unwrap().success());
        reader.join().unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn hard_kills_preserve_committed_work_and_discard_uncommitted_turns() {
        for point in [
            "activated",
            "reserved",
            "created",
            "published",
            "before-commit",
            "committed",
            "claimed",
            "target-applied",
            "before-handoff",
            "handed-off",
        ] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("stage");
            kill_at(&path, point);
            LocalSet::new()
                .run_until(async {
                    let host = open(&path).unwrap();
                    let runner = host.start();
                    let committed = matches!(
                        point,
                        "committed"
                            | "claimed"
                            | "target-applied"
                            | "before-handoff"
                            | "handed-off"
                    );
                    if committed {
                        paid(&host, "source").await;
                    }
                    let Sent::Accepted { receipt, .. } = host
                        .send::<Ledger, Later>("source", &Later { delay: 0 }, "later")
                        .await
                        .unwrap()
                    else {
                        panic!("not accepted")
                    };
                    assert_eq!(receipt.duplicate, committed, "{point}");
                    assert_eq!(receipt.version, 0);
                    paid(&host, "source").await;
                    assert_eq!(host.read(&address("source")).await.unwrap().version, 1);
                    runner.abort();
                    let _ = runner.await;
                })
                .await;
        }
    }
    #[tokio::test(flavor = "current_thread")]
    async fn lost_watch_queues_resume_from_the_client_cursor() {
        for point in ["watch-send", "watch-replay", "watch-live"] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("stage");
            kill_at(&path, point);
            let host = open(&path).unwrap();
            let last = u64::from(point == "watch-live");
            let mut watch = host
                .watch(&address("source"), Mode::Events, Some(Cursor::Events(last)), None)
                .await
                .unwrap();
            let next =
                timeout(Duration::from_secs(2), watch.next()).await.unwrap().unwrap().unwrap();
            assert!(matches!(next, Frame::Events { .. }));
            assert_eq!(watch.cursor(), Some(Cursor::Events(last + 1)));
        }
    }
}

#[cfg(feature = "test-hooks")]
#[tokio::test(flavor = "current_thread")]
#[ignore = "cold recovery measurements on the local filesystem"]
async fn recovery_cost() {
    let counts = match std::env::var("GESTA_RECOVERY_OBJECTS") {
        Ok(n) => vec![n.parse().unwrap()],
        Err(_) => vec![1, 100, 1000],
    };
    for count in counts {
        assert!(count > 0);
        for due in [false, true] {
            LocalSet::new().run_until(cost::measure(count, due)).await;
        }
    }
}

#[cfg(feature = "test-hooks")]
mod cost {
    use super::*;
    use futures_util::FutureExt;
    use gesta_native::now;
    use std::{cell::Cell, time::Instant};

    thread_local! {
        static OPENS: Cell<usize> = const { Cell::new(0) };
        static PEAK: Cell<usize> = const { Cell::new(0) };
        static FIRST: Cell<Option<(Instant, u64, String)>> = const { Cell::new(None) };
    }

    fn opened() {
        OPENS.set(OPENS.get() + 1);
        // Sample while the database is still open. Exclude read_dir's own descriptor.
        let descriptors = std::fs::read_dir("/dev/fd").unwrap().count() - 1;
        PEAK.set(PEAK.get().max(descriptors));
    }

    fn written(name: &str) {
        let address = Address::parse("Restart", name).unwrap();
        if address.key.ends_with("~mirror") {
            FIRST.set(Some((Instant::now(), now(), address.key)));
            Native::on_object_write(None);
        }
    }

    // A new command also requests immediate driver work. Wait until its pass hands
    // off to the persisted timer, not an earlier wake or an in-flight claim.
    async fn timers(host: &Native, count: usize, earliest: u64) {
        timeout(Duration::from_secs(8 + count as u64), async {
            loop {
                if let (entries, Some(next), 0) = host.recovery_index()
                    && entries == count
                    && next >= earliest
                {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("scheduler did not hand off to the timers")
    }

    async fn hot(host: &Native, path: &Path) {
        let credit = Credit { amount: 1, mirror: false, of: None };
        host.send::<Ledger, Credit>("hot", &credit, "warm").await.unwrap();
        host.send::<Ledger, Later>("probe", &Later { delay: 350 }, "probe").await.unwrap();
        // Read the actual timer stamp before yielding. The alarm may point at
        // unrelated directory work rather than the deadline being measured.
        let id = host.id_of(&address("probe")).unwrap();
        let file = path.join("object").join(&id[..2]).join(format!("{id}.sqlite"));
        let deadline: u64 =
            rusqlite::Connection::open_with_flags(file, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap()
                .query_row("SELECT max(next_at) FROM gesta_outbox", [], |row| row.get(0))
                .unwrap();
        assert!(deadline > now());
        let mut writes = 0;
        let mut worst = Duration::ZERO;
        let (_, at, key) = timeout(Duration::from_secs(8), async {
            loop {
                let id = writes.to_string();
                let start = Instant::now();
                let accepted = host
                    .send::<Ledger, Credit>("hot", &credit, &id)
                    .into_future()
                    .now_or_never()
                    .expect("local credit must complete in one executor poll")
                    .unwrap();
                worst = worst.max(start.elapsed());
                assert!(matches!(accepted, gesta_host::Sent::Accepted { .. }));
                writes += 1;
                tokio::task::yield_now().await;
                if let Some(effect) = FIRST.take() {
                    break effect;
                }
            }
        })
        .await
        .expect("hot writes starved the timer");
        assert_eq!(key, mirror_of("probe"));
        assert!(at >= deadline);
        paid(host, "probe").await;
        println!("hot_writes={writes} max_sync_write={worst:?} late_ms={}", at - deadline);
    }

    pub(super) async fn measure(count: usize, due: bool) {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("stage");
        let host = open(&path).unwrap();
        let earliest = now() + 600_000;
        for n in 0..count {
            host.send::<Ledger, Later>(
                &n.to_string(),
                &Later { delay: if due { 0 } else { 600_000 } },
                "later",
            )
            .await
            .unwrap();
        }
        if !due {
            let runner = host.start();
            timers(&host, count, earliest).await;
            runner.abort();
            let _ = runner.await;
        }
        // A settled Ledger also registers with shared directory objects. Count
        // their files and bytes rather than treating each stream as one file.
        let files = host.names().unwrap().len();
        drop(host);
        let bytes: u64 = std::fs::read_dir(path.join("object"))
            .unwrap()
            .flat_map(|dir| std::fs::read_dir(dir.unwrap().path()).unwrap())
            .map(|f| f.unwrap().metadata().unwrap().len())
            .sum();

        OPENS.set(0);
        PEAK.set(0);
        FIRST.set(None);
        Stage::on_object_open(Some(opened));
        let started = Instant::now();
        let host = open(&path).unwrap();
        let ready = started.elapsed();
        let (entries, next, running) = host.recovery_index();
        assert_eq!(running, 0);
        let opens = OPENS.get();
        let peak = PEAK.get();
        assert_eq!(opens, files);
        assert_eq!(entries, count);
        assert_eq!(next.unwrap() <= now(), due);
        Native::on_object_write(Some(written));
        let runner = host.start();
        if due {
            Stage::on_object_open(None);
            let (when, _, key) = timeout(Duration::from_secs(8 + count as u64), async {
                loop {
                    if let Some(effect) = FIRST.take() {
                        break effect;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("no overdue effect");
            paid(&host, key.strip_suffix("~mirror").unwrap()).await;
            println!("first_overdue_commit={:?}", when.duration_since(started));
        } else {
            // Cover two one-second wall-clock rechecks with no incoming requests.
            sleep(Duration::from_millis(2200)).await;
            Stage::on_object_open(None);
            assert!(!runner.is_finished());
            assert_eq!(host.recovery_index(), (entries, next, 0));
            assert_eq!(OPENS.get(), opens);
            println!("idle_2200ms_opens={}", OPENS.get() - opens);
            hot(&host, &path).await;
        }
        runner.abort();
        let _ = runner.await;
        println!(
            "ledgers={count} due={due} object_opens={opens} peak_fds={peak} \
             index_entries={entries} ready={ready:?} bytes/file={} bytes/ledger={}",
            bytes / files as u64,
            bytes / count as u64
        );
    }
}
