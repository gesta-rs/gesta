//! What the client sends and how it reads answers, against a stand-in server that records one
//! request and answers it as told.

use crucible_client::{AFTER, Domain, DomainError, DomainExt, Error, Http, Sent};
use crucible_core::{Address, Aggregate, Command, Context, Cx, Event, Handles, StreamId};
use crucible_host::{Mark, Token};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Opened;

impl Event for Opened {
    fn kind(&self) -> &'static str {
        "Opened"
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Open {
    owner: String,
}

impl Command for Open {
    const NAME: &'static str = "Open";
    type Reply = u64;
    type Rejection = String;
}

struct Account;

impl Aggregate for Account {
    const NAME: &'static str = "Account";
    type State = ();
    type Event = Opened;

    fn initial() {}
    fn evolve(_: &mut (), _: &Opened) {}
}

impl Handles<Open> for Account {
    fn decide(_: &(), _: &Open, _: &Cx<'_>) -> Result<Vec<Opened>, String> {
        Ok(vec![Opened])
    }

    fn reply(_: &(), _: &[Opened]) -> u64 {
        1
    }
}

/// A request as the server read it: its head (request line and headers, lowercased names) and
/// body.
struct Recorded {
    head: String,
    body: String,
}

impl Recorded {
    fn line(&self) -> &str {
        self.head.lines().next().unwrap_or_default()
    }

    fn header(&self, name: &str) -> Option<String> {
        self.head.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            (key.trim().eq_ignore_ascii_case(name)).then(|| value.trim().to_string())
        })
    }
}

/// Serve one request with `status` and `body`; the handle yields what was asked.
async fn serve_once(status: u16, body: &str) -> (Http, JoinHandle<Recorded>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let answer = format!(
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
         connection: close\r\n\r\n{body}",
        body.len()
    );
    let handle = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut read = Vec::new();
        let mut buffer = [0u8; 4096];
        let (head, length) = loop {
            let n = socket.read(&mut buffer).await.unwrap();
            read.extend_from_slice(&buffer[..n]);
            let text = String::from_utf8_lossy(&read).to_string();
            if let Some(end) = text.find("\r\n\r\n") {
                let head = text[..end].to_string();
                let length = head
                    .lines()
                    .find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        key.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().ok())?
                    })
                    .unwrap_or(0usize);
                break (head, length);
            }
        };
        while read.len() < head.len() + 4 + length {
            let n = socket.read(&mut buffer).await.unwrap();
            read.extend_from_slice(&buffer[..n]);
        }
        let body = String::from_utf8_lossy(&read[head.len() + 4..]).to_string();
        socket.write_all(answer.as_bytes()).await.unwrap();
        Recorded { head, body }
    });
    (Http::new(url), handle)
}

#[tokio::test]
async fn a_command_sends_its_ids_and_the_token_it_follows() {
    let (http, server) =
        serve_once(422, r#"{"outcome":"rejected","rejection":"already open"}"#).await;
    let mut token = Token::new().with_hlc(77);
    token.add(Mark {
        view: "Summary".into(),
        key: "acc/1".into(),
        source: StreamId::new("Account", "acc/0"),
        seq: 3,
    });
    let open = Open { owner: "ann".into() };
    let sent = http
        .send::<Account, Open>("acc/1", &open, "open-1")
        .correlation("signup-9")
        .after(&token)
        .await
        .unwrap();
    assert!(matches!(sent, Sent::Rejected(ref r) if r == "already open"), "{sent:?}");

    let asked = server.await.unwrap();
    assert_eq!(asked.line(), "POST /cmd/Account/acc%2F1/Open HTTP/1.1");
    assert_eq!(asked.header("idempotency-key").as_deref(), Some("open-1"));
    assert_eq!(asked.header("x-correlation-id").as_deref(), Some("signup-9"));
    let after = Token::decode(&asked.header(AFTER).unwrap()).unwrap();
    assert_eq!(after.hlc(), 77);
    assert_eq!(after.marks().collect::<Vec<_>>(), token.marks().collect::<Vec<_>>());
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&asked.body).unwrap(),
        json!({"owner": "ann"})
    );
}

#[tokio::test]
async fn a_command_after_nothing_sends_no_token() {
    let (http, server) =
        serve_once(409, r#"{"outcome":"command_id_reused","command_id":"open-1"}"#).await;
    let open = Open { owner: "ann".into() };
    let sent = http.send::<Account, Open>("a", &open, "open-1").await.unwrap();
    assert!(matches!(sent, Sent::CommandIdReused), "{sent:?}");
    let asked = server.await.unwrap();
    assert_eq!(asked.header(AFTER), None);
    assert_eq!(asked.header("x-correlation-id").as_deref(), Some("open-1"), "defaults to the id");
}

#[tokio::test]
async fn an_error_answer_keeps_its_status_and_when_to_retry() {
    let (http, _server) =
        serve_once(507, r#"{"error":"storage is full","retryable":true,"defer":30000}"#).await;
    let open = Open { owner: "ann".into() };
    let error = http.send::<Account, Open>("a", &open, "open-1").await.unwrap_err();
    assert_eq!((error.status(), error.retryable(), error.defer()), (507, true, Some(30_000)));
    assert!(error.to_string().contains("storage is full"), "{error}");

    // A 409 that is not a command response is a version conflict: an error.
    let (http, _server) = serve_once(409, r#"{"error":"version conflict","retryable":true}"#).await;
    let error = http.send::<Account, Open>("a", &open, "open-2").await.unwrap_err();
    assert_eq!(error.status(), 409);
}

#[tokio::test]
async fn a_read_after_a_token_that_ran_out_is_not_caught_up() {
    let (http, server) = serve_once(202, r#"{"version":4,"state":{"n":4}}"#).await;
    let token = Token::new().with_hlc(5);
    let read = http.read_after(&Address::view("Summary", "a b"), &token).await.unwrap();
    assert!(!read.caught_up);
    assert_eq!(read.snapshot.state, json!({"n": 4}));
    let asked = server.await.unwrap();
    assert_eq!(asked.line(), format!("GET /view/Summary/a%20b?after={} HTTP/1.1", token.encode()));
}

#[tokio::test]
async fn aggregates_and_sagas_are_read_through_the_admin_route() {
    let (http, server) =
        serve_once(200, r#"{"version":2,"state":{"phase":"done"},"finished":true}"#).await;
    let read = http.read(&Address::new(crucible_core::ObjectKind::Saga, "Move", "k/1")).await;
    assert!(read.unwrap().finished);
    assert_eq!(server.await.unwrap().line(), "GET /_crucible/read/saga/Move/k%2F1 HTTP/1.1");
}

#[tokio::test]
async fn a_context_is_refused_before_sending() {
    let http = Http::new("http://127.0.0.1:9");
    let open = Open { owner: "ann".into() };
    let mut context = Context::new();
    context.insert("actor".into(), json!("ann"));
    let error =
        http.send::<Account, Open>("a", &open, "open-1").context(context).await.unwrap_err();
    assert!(matches!(error, Error::Request(_)), "{error:?}");
}
