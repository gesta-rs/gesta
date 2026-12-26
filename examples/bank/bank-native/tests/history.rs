//! Kill a real bank at history boundaries. The parent owns the client and the stage directory.
#![cfg(all(feature = "test-hooks", not(feature = "postgres")))]

use std::{
    fs::Permissions, os::unix::fs::PermissionsExt, path::Path, process::Stdio, time::Duration,
};

use bank_domain::{Account, AccountSummary, BringForward, Deposit, Open, WELCOME_BONUS};
use gesta_client::{
    Cursor, DomainExt, Frame, Http, HttpWatcher, Mode, Sent, Watch, WatchExt, Watcher,
};
use gesta_core::{Address, DROPPED_KIND, StoredEvent, StreamId};
use gesta_host::archive::{generation, next_generation};
use rusqlite::{Connection, OpenFlags};
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, BufReader, Lines},
    process::{Child, ChildStdout, Command},
    time::{sleep, timeout},
};

const KEY: &str = "history-test-only";
const ID: &str = "history";
const WAIT: Duration = Duration::from_secs(90);

fn stage() -> tempfile::TempDir {
    let temp = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
        .unwrap();
    std::fs::copy(env!("CARGO_BIN_EXE_bank-native"), temp.path().join("bank-native")).unwrap();
    temp
}

struct Bank {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
    http: Http,
    recorder: Http,
}

impl Bank {
    async fn start(dir: &Path, listen: &str, barrier: &str) -> Self {
        let mut child = Command::new(dir.join("bank-native"))
            .env_clear()
            .env("BANK_ACCESS_KEY", KEY)
            .env("BANK_TOKEN_KEY", "A".repeat(43))
            .env("BANK_VAULT_ROOT", format!("{}A", "B".repeat(42)))
            .env("BANK_VAULT_OLDER", format!("{}A", "C".repeat(42)))
            .env("GESTA_ADMIN", "1")
            .env("BANK_ARCHIVE_KEEP", "2")
            .env("BANK_SEGMENT_ROWS", "2")
            .env("GESTA_TEST_BARRIER", barrier)
            .args(["serve", "--data"])
            .arg(dir.join("stage"))
            .args(["--listen", listen, "--recorder", "127.0.0.1:0"])
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let ready = lines.next_line().await.unwrap().expect("bank exited before READY");
        let mut words = ready.split_whitespace();
        assert_eq!(words.next(), Some("READY"));
        let http = Http::new(words.next().unwrap()).bearer(KEY);
        let recorder = Http::new(words.next().unwrap()).bearer(KEY);
        Self { child, lines, http, recorder }
    }

    async fn barrier(&mut self, point: &str) {
        let line = timeout(Duration::from_secs(30), self.lines.next_line())
            .await
            .unwrap_or_else(|_| panic!("waiting for {point}"))
            .unwrap()
            .expect("bank exited before barrier");
        assert_eq!(line, format!("barrier {point}"));
    }

    async fn kill(mut self) {
        self.child.kill().await.unwrap();
    }

    // The request may return before the scheduler hits the barrier, or die in flight.
    async fn interrupt(mut self, point: &str, request: impl Future) {
        tokio::select! {
            _ = self.barrier(point) => (),
            _ = request => self.barrier(point).await,
        }
        self.kill().await;
    }

    async fn restart(self, dir: &Path, next: &str) -> Self {
        let listen = self.http.url().strip_prefix("http://").unwrap().to_owned();
        self.kill().await;
        Self::start(dir, &listen, next).await
    }

    async fn open(&self) {
        let open = Open { owner: ID.into(), holder: None };
        let sent = self.http.send::<Account, Open>(ID, &open, "open").await.unwrap();
        assert!(matches!(sent, Sent::Accepted { .. }));
        self.wait_feed(2).await;
    }

    async fn wait_feed(&self, count: usize) {
        let start = tokio::time::Instant::now();
        loop {
            let rows: Vec<Value> =
                self.recorder.get("/entries?stream=Account/history").await.unwrap();
            if rows.len() == count {
                return;
            }
            assert!(start.elapsed() < Duration::from_secs(30), "feed: {} of {count}", rows.len());
            sleep(Duration::from_millis(20)).await;
        }
    }
}

async fn deposit(http: &Http, seq: u64) {
    let deposit = Deposit { amount: seq, note: None };
    let sent = http.send::<Account, Deposit>(ID, &deposit, format!("dep-{seq}")).await.unwrap();
    assert!(matches!(sent, Sent::Accepted { .. }));
}

async fn history(http: &Http) -> Result<Vec<StoredEvent>, gesta_client::Error> {
    let mut events = Vec::new();
    let mut after = 0;
    loop {
        let page = http.events(&StreamId::new("Account", ID), after, 100).await?;
        let Some(last) = page.last() else { return Ok(events) };
        after = last.seq;
        events.extend(page);
    }
}

// Observe cleanup without waking the source or a consumer through its admin routes.
fn archive(dir: &Path, flags: OpenFlags) -> Connection {
    database(dir, "archive:ARCHIVE", flags)
}

fn database(dir: &Path, name: &str, flags: OpenFlags) -> Connection {
    let dir = dir.join("stage");
    let catalog =
        Connection::open_with_flags(dir.join("stage.sqlite"), OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let (kind, id): (String, String) = catalog
        .query_row("SELECT kind,id FROM native_files WHERE name=?1", [name], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    Connection::open_with_flags(dir.join(kind).join(&id[..2]).join(format!("{id}.sqlite")), flags)
        .unwrap()
}

// A blob can be present while the source still serves unsealed rows from SQLite.
async fn sealed_events(dir: &Path, count: usize) -> Vec<String> {
    let db = database(dir, "Bank.agg:Account/history", OpenFlags::SQLITE_OPEN_READ_ONLY);
    loop {
        let keys = {
            let mut stmt =
                db.prepare("SELECT key FROM gesta_segments WHERE sealed=1 ORDER BY first").unwrap();
            stmt.query_map([], |row| row.get(0)).unwrap().collect::<Result<Vec<_>, _>>().unwrap()
        };
        if keys.len() >= count {
            return keys;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

fn keys(dir: &Path) -> Vec<String> {
    let db = archive(dir, OpenFlags::SQLITE_OPEN_READ_ONLY);
    let mut stmt = db.prepare("SELECT key FROM segments ORDER BY key").unwrap();
    stmt.query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap()
}

async fn wait_keys(dir: &Path, ready: impl Fn(&[String]) -> bool) -> Vec<String> {
    let start = tokio::time::Instant::now();
    loop {
        let found = keys(dir);
        assert!(start.elapsed() < Duration::from_secs(30), "archive keys: {found:?}");
        if ready(&found) {
            return found;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn archive_put_recovers_and_missing_segments_cannot_be_skipped() {
    timeout(WAIT, async {
        let temp = stage();
        let dir = temp.path();
        let bank = Bank::start(dir, "127.0.0.1:0", "archive-put").await;
        bank.open().await;
        deposit(&bank.http, 3).await;
        let http = bank.http.clone();
        bank.interrupt("archive-put", deposit(&http, 4)).await;
        let pending = keys(dir);
        assert_eq!(pending.len(), 1);
        let bank = Bank::start(dir, "127.0.0.1:0", "").await;
        bank.wait_feed(4).await;
        let sealed = sealed_events(dir, 1).await;
        let events = history(&bank.http).await.unwrap();
        assert_eq!(events.iter().map(|e| e.seq).collect::<Vec<_>>(), [1, 2, 3, 4]);
        assert_eq!(events[3].payload["amount"], 4);
        assert!(keys(dir).contains(&pending[0]));
        bank.kill().await;

        let db = archive(dir, OpenFlags::SQLITE_OPEN_READ_WRITE);
        let key = &sealed[0];
        assert_eq!(db.execute("UPDATE segments SET key='missing' WHERE key=?", [key]).unwrap(), 1);
        let bank = Bank::start(dir, "127.0.0.1:0", "").await;
        let error = history(&bank.http).await.unwrap_err();
        assert!(matches!(error, gesta_client::Error::Status { status: 500..=599, .. }), "{error}");
        bank.kill().await;
        db.execute("UPDATE segments SET key=? WHERE key='missing'", [key]).unwrap();
        let bank = Bank::start(dir, "127.0.0.1:0", "").await;
        assert_eq!(history(&bank.http).await.unwrap(), events);
        bank.kill().await;
    })
    .await
    .expect("archive recovery timed out");
}

async fn erased(bank: &Bank) {
    bank.wait_feed(0).await;
    while !bank.http.get::<Vec<Value>>("/accounts?id=history").await.unwrap().is_empty() {
        sleep(Duration::from_millis(20)).await;
    }
    while !bank.http.view::<AccountSummary>(ID).await.is_ok_and(|s| s.state.balance == 0) {
        sleep(Duration::from_millis(20)).await;
    }
    let events = history(&bank.http).await.unwrap();
    assert!(events.iter().all(|event| event.kind == DROPPED_KIND));
}

async fn rewrite(crash: bool) -> Vec<String> {
    let temp = stage();
    let dir = temp.path();
    let barrier = if crash { "rewrite-swapped" } else { "" };
    let mut bank = Bank::start(dir, "127.0.0.1:0", barrier).await;
    bank.open().await;
    for seq in 3..=6 {
        deposit(&bank.http, seq).await;
    }
    bank.wait_feed(6).await;
    let original = wait_keys(dir, |keys| keys.iter().any(|k| k.contains("/inbox-"))).await;
    while bank.http.view::<AccountSummary>(ID).await.unwrap().state.balance != WELCOME_BONUS + 18 {
        sleep(Duration::from_millis(20)).await;
    }
    let http = bank.http.clone();
    let delete = async { http.delete::<Account>(ID, "delete").await.unwrap() };
    if crash {
        bank.interrupt(barrier, delete).await;
        let swapped = keys(dir);
        assert!(
            original.iter().any(|k| swapped.contains(k) && swapped.contains(&next_generation(k)))
        );
        bank = Bank::start(dir, "127.0.0.1:0", "").await;
    } else {
        delete.await;
    }
    erased(&bank).await;
    let keys = wait_keys(dir, |keys| {
        keys.iter().any(|k| generation(k) == 1) && original.iter().all(|k| !keys.contains(k))
    })
    .await;
    bank.kill().await;
    keys
}

#[tokio::test]
async fn swapped_generation_survives_and_old_segments_are_collected() {
    timeout(WAIT, async {
        let control = rewrite(false).await;
        assert_eq!(rewrite(true).await, control);
    })
    .await
    .expect("rewrite recovery timed out");
}

#[tokio::test]
async fn keeper_retry_preserves_the_page_and_delete_recalls_it() {
    timeout(WAIT, async {
        let temp = stage();
        let dir = temp.path();
        let bank = Bank::start(dir, "127.0.0.1:0", "keeper-kept").await;
        bank.open().await;
        for seq in 3..=6 {
            deposit(&bank.http, seq).await;
        }
        bank.wait_feed(6).await;
        let events = history(&bank.http).await.unwrap();
        let http = bank.http.clone();
        bank.interrupt("keeper-kept", async { http.compact::<BringForward>(ID).await.unwrap() })
            .await;
        let first: Vec<u8> = archive(dir, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .query_row(
                "SELECT bytes FROM pages WHERE stream='Account/history' AND first=1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let page: Vec<StoredEvent> = serde_json::from_slice(&first).unwrap();
        assert!(!page.is_empty() && events.starts_with(&page));
        let bank = Bank::start(dir, "127.0.0.1:0", "").await;
        loop {
            let status =
                bank.http.compaction_status(&Address::aggregate("Account", ID)).await.unwrap();
            if !status.removing {
                assert_eq!((status.floor, status.removed), (6, 6));
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        let kept = "/accounts/history/compacted";
        assert_eq!(bank.http.get::<Vec<StoredEvent>>(kept).await.unwrap(), events);
        assert_eq!(bank.http.state::<Account>(ID).await.unwrap().state.balance, WELCOME_BONUS + 18);
        bank.http.delete::<Account>(ID, "delete").await.unwrap();
        erased(&bank).await;
        while !bank.http.get::<Vec<Value>>(kept).await.unwrap().is_empty() {
            sleep(Duration::from_millis(20)).await;
        }
        bank.kill().await;
    })
    .await
    .expect("keeper recovery timed out");
}

async fn receive(watcher: &mut HttpWatcher, from: u64, through: u64) {
    let mut next = from;
    while next <= through {
        match watcher.next().await.unwrap().unwrap() {
            Frame::Events { entries } => {
                for entry in entries {
                    assert_eq!((entry.position, entry.event.seq), (next, next));
                    if next > 2 {
                        assert_eq!(entry.event.payload["amount"], next);
                    }
                    next += 1;
                }
            }
            Frame::Live { position } => assert_eq!(position, next - 1),
            frame => panic!("unexpected frame {frame:?}"),
        }
    }
    assert_eq!(watcher.cursor(), Some(Cursor::Events(through)));
}

#[tokio::test]
async fn retained_watcher_reconnects_even_if_the_archive_fetch_is_killed() {
    timeout(WAIT, async {
        let temp = stage();
        let dir = temp.path();
        let bank = Bank::start(dir, "127.0.0.1:0", "").await;
        bank.open().await;
        let mut watcher = bank.http.watch_events::<Account>(ID).await.unwrap();
        receive(&mut watcher, 1, 2).await;
        assert!(matches!(watcher.next().await.unwrap().unwrap(), Frame::Live { position: 2 }));
        let cursor = watcher.cursor();
        let mut bank = bank.restart(dir, "watch-fetch").await;
        for seq in 3..=6 {
            deposit(&bank.http, seq).await;
        }
        wait_keys(dir, |keys| keys.iter().filter(|k| k.contains("/events-")).count() == 2).await;
        sealed_events(dir, 2).await;
        let listen = bank.http.url().strip_prefix("http://").unwrap().to_owned();
        let bank = {
            let resumed = receive(&mut watcher, 3, 6);
            tokio::pin!(resumed);
            tokio::select! {
                _ = bank.barrier("watch-fetch") => (),
                _ = &mut resumed => panic!("replayed before the fetch completed"),
            }
            bank.kill().await;
            let bank = Bank::start(dir, &listen, "").await;
            resumed.await;
            bank
        };
        let mut restored = bank
            .http
            .watch(&Address::aggregate("Account", ID), Mode::Events, cursor, None)
            .await
            .unwrap();
        receive(&mut restored, 3, 6).await;
        deposit(&bank.http, 7).await;
        receive(&mut watcher, 7, 7).await;
        receive(&mut restored, 7, 7).await;
        bank.kill().await;
    })
    .await
    .expect("watch recovery timed out");
}
