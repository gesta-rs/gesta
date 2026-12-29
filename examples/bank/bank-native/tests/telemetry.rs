//! Physical bank effects and unprocessed OTLP exports, from the same executable run.
#![cfg(all(feature = "telemetry", feature = "test-hooks", not(feature = "postgres"), unix))]

#[path = "telemetry/receiver.rs"]
mod receiver;
#[path = "telemetry/signals.rs"]
mod signals;

use std::{
    fs::{self, Permissions},
    os::unix::fs::PermissionsExt,
    process::Stdio,
    time::Duration,
};

use bank_domain::{
    Account, AccountEvent, Deposit, Feed, Open, PAYMENT_TIMEOUT, Pay, Payments, Rejection,
    WELCOME_BONUS,
};
use gesta_client::{DomainExt, Http, Sent, Token};
use gesta_core::{Address, Event, StoredEvent, StreamId};
use receiver::Receiver;
use rusqlite::{Connection, OpenFlags};
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    time::{sleep, timeout},
};

const PAYER: &str = "canary-payer";
const KEY: &str = "canary-bank-token";
const WAIT: Duration = Duration::from_secs(15);

// Never include the HTTP error, receipt or a rejected payload in test output.
#[track_caller]
fn ok<T, E>(result: Result<T, E>) -> T {
    result.ok().expect("bank request failed")
}

async fn until(what: &str, mut ready: impl AsyncFnMut() -> bool) {
    timeout(WAIT, async {
        while !ready().await {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

// Concurrent cold stages contend for full-sync SQLite writes. Keep those stalls out
// of the transport deadlines under test, including the scripted single outage.
static STAGE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Bank {
    child: Child,
    _guard: tokio::sync::MutexGuard<'static, ()>,
    stderr: tokio::task::JoinHandle<Vec<u8>>,
    dir: tempfile::TempDir,
    http: Http,
    recorder: Http,
}

impl Bank {
    async fn start(endpoint: String, sampler: &str) -> Self {
        let guard = STAGE.lock().await;
        let dir = tempfile::Builder::new()
            .permissions(Permissions::from_mode(0o700))
            .tempdir_in("/tmp")
            .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_bank-native"))
            .env_clear()
            .env("BANK_ACCESS_KEY", KEY)
            .env("BANK_TOKEN_KEY", "A".repeat(43))
            .env("BANK_VAULT_ROOT", format!("{}A", "B".repeat(42)))
            .env("BANK_VAULT_OLDER", format!("{}A", "C".repeat(42)))
            .env("GESTA_ADMIN", "1")
            .env("GESTA_PROJECTION_OUTAGE_MS", "0")
            .env("BANK_TEST_FEED_FAULT", dir.path())
            .env("BANK_TELEMETRY", "1")
            .env("OTEL_SERVICE_NAME", "bank-witness")
            .env("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment.name=test")
            .env("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint)
            .env("OTEL_TRACES_SAMPLER", sampler)
            .args(["serve", "--data"])
            .arg(dir.path().join("stage"))
            .args(["--listen", "127.0.0.1:0", "--recorder", "127.0.0.1:0"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut errors = child.stderr.take().unwrap();
        let stderr = tokio::spawn(async move {
            let mut bytes = Vec::new();
            errors.read_to_end(&mut bytes).await.unwrap();
            bytes
        });
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let ready = timeout(WAIT, lines.next_line()).await.unwrap().unwrap().expect("no READY");
        let mut words = ready.split_whitespace();
        assert!(words.next() == Some("READY"));
        let mut client = || {
            let url = words.next().unwrap();
            assert!(url.starts_with("http://127.0.0.1:"));
            Http::new(url).timeout(Duration::from_secs(8)).bearer(KEY)
        };
        Self { child, stderr, dir, http: client(), recorder: client(), _guard: guard }
    }

    async fn stop(mut self) -> Vec<u8> {
        let sent = Command::new("/bin/kill")
            .arg("-TERM")
            .arg(self.child.id().unwrap().to_string())
            .stderr(Stdio::null())
            .status()
            .await
            .unwrap();
        assert!(sent.success());
        // The process gets one ten-second flush budget, not one per provider.
        let status = timeout(Duration::from_secs(11), self.child.wait())
            .await
            .expect("shutdown exceeded deadline")
            .unwrap();
        assert!(status.success(), "bank did not exit cleanly");
        let stderr = self.stderr.await.unwrap();
        signals::private(&stderr, &[]);
        stderr
    }

    async fn open(&self) {
        let open = Open { owner: "canary-owner".into(), holder: None };
        let result = ok(self.http.send::<Account, Open>(PAYER, &open, "canary-open").await);
        assert!(matches!(result, Sent::Accepted { .. }));
        until("welcome bonus", async || self.balance().await == WELCOME_BONUS).await;
    }

    async fn balance(&self) -> u64 {
        ok(self.http.state::<Account>(PAYER).await).state.balance
    }

    async fn deposit(&self, amount: u64) -> Sent<Deposit> {
        let deposit = Deposit { amount, note: None };
        ok(self.http.send::<Account, Deposit>(PAYER, &deposit, "canary-deposit").await)
    }

    async fn history(&self) -> Vec<StoredEvent> {
        ok(self.http.events(&StreamId::new("Account", PAYER), 0, 100).await)
    }

    async fn entries(&self) -> Vec<Value> {
        ok(self.recorder.get(&format!("/entries?stream=Account/{PAYER}")).await)
    }

    async fn acknowledged(&self) {
        let payer = Address::aggregate("Account", PAYER);
        until("source acknowledgement", async || {
            let status = ok(self.http.projection_status("Feed").await);
            assert!(status.lanes.is_empty(), "Feed stopped");
            status.unavailable == 0 && ok(self.http.pending(&payer).await) == 0
        })
        .await;
        assert!(ok(self.http.dead_letters(&payer).await).is_empty());
    }

    fn payer_db(&self) -> Connection {
        let dir = self.dir.path().join("stage");
        let catalog =
            Connection::open_with_flags(dir.join("stage.sqlite"), OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        let (kind, id): (String, String) = ok(catalog.query_row(
            "SELECT kind,id FROM native_files WHERE name=?1",
            [format!("Bank.agg:Account/{PAYER}")],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ));
        ok(Connection::open_with_flags(
            dir.join(kind).join(&id[..2]).join(format!("{id}.sqlite")),
            OpenFlags::SQLITE_OPEN_READ_WRITE,
        ))
    }
}

fn check_feed(rows: &[Value], events: &[StoredEvent]) {
    assert_eq!(rows.len(), events.len());
    for (row, event) in rows.iter().zip(events) {
        assert!(row["key"] == format!("Feed/Account/{PAYER}/{}", event.seq));
        assert!(row["seq"] == event.seq && row["kind"] == event.kind);
    }
}

#[tokio::test]
async fn refund_during_feed_outage_survives_lost_acceptance() {
    let receiver = Receiver::start();
    let bank = Bank::start(receiver.endpoint(), "always_on").await;
    bank.open().await;
    bank.acknowledged().await;
    let Sent::Accepted { receipt, .. } = bank.deposit(100).await else {
        panic!("deposit rejected")
    };
    let token = ok(Token::decode(&receipt.token));
    assert!(ok(bank.http.handled::<Feed>(&token).await).caught_up);
    bank.acknowledged().await;
    check_feed(&bank.entries().await, &bank.history().await);
    let initial = bank.balance().await;
    assert_eq!(initial, WELCOME_BONUS + 100);

    let script = bank.dir.path();
    fs::write(script.join("armed"), format!("Account/{PAYER}")).unwrap();
    let pay = Pay { to: "canary-unopened".into(), amount: 30, memo: None };
    let Sent::Accepted { reply, .. } =
        ok(bank.http.send::<Account, Pay>(PAYER, &pay, "canary-pay").await)
    else {
        panic!("payment rejected")
    };
    let payment = reply.payment;
    let unavailable = || fs::metadata(script.join("unavailable")).map_or(0, |m| m.len());
    timeout(Duration::from_millis(PAYMENT_TIMEOUT) + WAIT, async {
        loop {
            let lines = ok(bank.http.view::<Payments>(&payment).await).state;
            if lines.len() >= 3 && unavailable() > 0 {
                assert!(lines.iter().map(|line| line.event.kind()).eq([
                    "PaymentRequested",
                    "Debited",
                    "Refunded"
                ]));
                assert!(matches!(lines[2].event, AccountEvent::Refunded { amount: 30, .. }));
                assert_eq!(bank.balance().await, initial);
                break;
            }
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("missing refund or 503 while Feed unavailable");
    until("Feed outage", async || ok(bank.http.projection_status("Feed").await).unavailable == 1)
        .await;
    let history = bank.history().await;
    assert!(history.iter().map(|e| e.kind.as_str()).eq([
        "Opened",
        "Deposited",
        "Deposited",
        "PaymentRequested",
        "Debited",
        "Refunded",
    ]));
    let debit = history[4].seq;
    check_feed(&bank.entries().await, &history[..5]);
    fs::rename(script.join("down"), script.join("restored")).unwrap();
    bank.acknowledged().await;
    check_feed(&bank.entries().await, &history);
    let arrivals: Vec<u64> =
        ok(bank.recorder.get(&format!("/arrivals?stream=Account/{PAYER}")).await);
    assert_eq!(arrivals.iter().filter(|&&seq| seq == debit).count(), 2);
    let failures = unavailable() + 1;
    bank.stop().await;
    let records = receiver.finish();
    signals::check_export(&records, &[&payment, &receipt.token]);
    signals::outage(&records, failures);
}

#[tokio::test]
async fn duplicate_reuse_rejection_and_sql_rollback_do_not_append() {
    let receiver = Receiver::start();
    let bank = Bank::start(receiver.endpoint(), "always_on").await;
    bank.open().await;
    bank.acknowledged().await;
    let db = bank.payer_db();
    ok(db.execute_batch("CREATE TRIGGER abort_append AFTER INSERT ON gesta_events BEGIN SELECT RAISE(ABORT,'canary-database-error'); END"));
    let deposit = Deposit { amount: 100, note: None };
    let failed = bank.http.send::<Account, Deposit>(PAYER, &deposit, "canary-deposit").await;
    assert!(matches!(failed, Err(gesta_client::Error::Status { status: 500..=599, .. })));
    ok(db.execute_batch("DROP TRIGGER abort_append"));
    drop(db);
    assert_eq!(bank.balance().await, WELCOME_BONUS);
    assert!(
        matches!(bank.deposit(100).await, Sent::Accepted { receipt, .. } if !receipt.duplicate)
    );
    assert!(matches!(bank.deposit(100).await, Sent::Accepted { receipt, .. } if receipt.duplicate));
    assert!(matches!(bank.deposit(101).await, Sent::CommandIdReused));
    let invalid = Deposit { amount: 0, note: None };
    let rejected = ok(bank.http.send::<Account, Deposit>(PAYER, &invalid, "canary-reject").await);
    assert!(matches!(rejected, Sent::Rejected(Rejection::InvalidAmount)));
    let invalid =
        bank.http.get::<Value>("/view/AccountSummary/canary-path?after=canary-query").await;
    assert!(matches!(invalid, Err(gesta_client::Error::Status { status: 400..=499, .. })));
    bank.acknowledged().await;
    assert_eq!(bank.balance().await, WELCOME_BONUS + 100);
    let history = bank.history().await;
    assert_eq!(history.len(), 3);
    check_feed(&bank.entries().await, &history);
    bank.stop().await;
    let records = receiver.finish();
    signals::check_export(&records, &[]);
    signals::commands(&records);
}

#[tokio::test]
async fn zero_sampling_preserves_counters() {
    let receiver = Receiver::start();
    let bank = Bank::start(receiver.endpoint(), "always_off").await;
    bank.open().await;
    bank.acknowledged().await;
    assert_eq!(bank.history().await.len(), 2);
    bank.stop().await;
    let records = receiver.finish();
    signals::check_export(&records, &[]);
    assert!(records.spans.is_empty());
    assert_eq!(signals::counter(&records, "gesta.event.appended", &[]), 2);
    assert_eq!(signals::commands_with(&records, "accepted"), 1);
}

#[tokio::test]
async fn exporter_waiting_for_an_answer_does_not_block_writer_or_shutdown() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bank = Bank::start(format!("http://{}", listener.local_addr().unwrap()), "always_on").await;
    bank.open().await;
    bank.acknowledged().await;
    // Leave this connection and the listener open without ever sending an answer.
    let (socket, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
    assert!(timeout(WAIT, socket.peek(&mut [0])).await.unwrap().unwrap() > 0);
    timeout(Duration::from_secs(3), async {
        assert!(matches!(bank.deposit(100).await, Sent::Accepted { .. }));
        assert_eq!(bank.balance().await, WELCOME_BONUS + 100);
    })
    .await
    .expect("writer stalled with the exporter");
    bank.acknowledged().await;
    check_feed(&bank.entries().await, &bank.history().await);
    let diagnostics = bank.stop().await;
    let diagnostics = ok(std::str::from_utf8(&diagnostics));
    let trace = diagnostics
        .lines()
        .find(|line| line.starts_with("telemetry: signal=trace "))
        .expect("missing trace diagnostics");
    for field in ["export_failed=", "failed_batches="] {
        let value = trace.split_whitespace().find_map(|part| part.strip_prefix(field));
        assert!(
            value.and_then(|v| v.parse::<u64>().ok()).is_some_and(|n| n > 0),
            "abandoned trace export not accounted for"
        );
    }
}
