//! What the client sends and how it reads answers, against a stand-in server that records one
//! request and answers it as told.

use gesta_client::{AFTER, Domain, DomainError, DomainExt, Error, Http, Sent};
use gesta_core::{
    Address, Aggregate, Command, Context, Cx, Event, Handles, Rewrite, Rewritten, SendMeta, Stored,
    StreamId,
};
use gesta_host::{
    CommandRequest, DecideRequest, RewriteProgress, RewriteReceipt, RewriteResponse, RunState,
    Token, TokenKeys,
};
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

/// Keeps every event: enough to name a rewrite of `Account`.
struct Scrub;

impl Rewrite for Scrub {
    const NAME: &'static str = "Scrub";
    type Of = Account;
    type Input = String;

    fn rewrite(_: &Stored<'_, Account>, _: &String) -> Rewritten<Opened> {
        Rewritten::Keep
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
    let (http, handle) = serve(vec![(status, body.to_string())]).await;
    (http, tokio::spawn(async move { handle.await.unwrap().remove(0) }))
}

/// Serve one request per answer, in order, each on its own connection; the handle yields what
/// was asked.
async fn serve(answers: Vec<(u16, String)>) -> (Http, JoinHandle<Vec<Recorded>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handle = tokio::spawn(async move {
        let mut asked = Vec::new();
        for (status, body) in answers {
            asked.push(answer_one(&listener, status, &body).await);
        }
        asked
    });
    (Http::new(url), handle)
}

async fn answer_one(listener: &TcpListener, status: u16, body: &str) -> Recorded {
    let answer = format!(
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
         connection: close\r\n\r\n{body}",
        body.len()
    );
    {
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
    }
}

/// A rewrite mark would be lost if the client rebuilt the token from command causes.
fn signed(rewrite_id: &str) -> Token {
    let stream = StreamId::new("Account", "acc/0");
    let mut claims = Token::new().with_hlc(77);
    claims.add_rewrite("Summary", "acc/1", &stream, rewrite_id);
    let receipt = RewriteReceipt {
        stream,
        rewrite_id: rewrite_id.into(),
        changed: 1,
        token: claims.encode(),
    };
    let response =
        TokenKeys::for_tests().sign_rewrite("Bank", RewriteResponse::Done { receipt }).unwrap();
    let RewriteResponse::Done { receipt } = response else { unreachable!() };
    Token::decode(&receipt.token).unwrap()
}

#[tokio::test]
async fn a_command_sends_its_ids_and_the_token_it_follows() {
    let (http, server) =
        serve_once(422, r#"{"outcome":"rejected","rejection":"already open"}"#).await;
    let token = signed("scrub-1");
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
    assert_eq!(asked.header(AFTER).unwrap(), token.encode());
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&asked.body).unwrap(),
        json!({"owner": "ann"})
    );
}

#[tokio::test]
async fn repeated_after_uses_the_authenticated_merge_result() {
    let left = signed("one");
    let right = signed("two");
    let merged = TokenKeys::for_tests().merge("Bank", &left, &right).unwrap();
    let (http, server) = serve(vec![
        (200, json!({ "token": merged.encode() }).to_string()),
        (422, r#"{"outcome":"rejected","rejection":"already open"}"#.into()),
    ])
    .await;
    let open = Open { owner: "ann".into() };
    http.bearer("client")
        .send::<Account, Open>("a", &open, "open-1")
        .after(&left)
        .after(&right)
        .await
        .unwrap();
    let asked = server.await.unwrap();
    assert_eq!(asked[0].line(), "POST /_gesta/tokens/merge HTTP/1.1");
    assert_eq!(asked[0].header("authorization").as_deref(), Some("Bearer client"));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&asked[0].body).unwrap(),
        json!({ "left": left.encode(), "right": right.encode() })
    );
    assert_eq!(asked[1].header(AFTER).unwrap(), merged.encode());
}

#[tokio::test]
async fn a_failed_merge_does_not_send_the_command() {
    let (http, server) = serve_once(400, r#"{"error":"invalid token"}"#).await;
    let open = Open { owner: "ann".into() };
    let error = http
        .send::<Account, Open>("a", &open, "open-1")
        .after(&signed("one"))
        .after(&signed("two"))
        .await
        .unwrap_err();
    assert_eq!(error.status(), 400);
    assert_eq!(server.await.unwrap().line(), "POST /_gesta/tokens/merge HTTP/1.1");
}

#[tokio::test]
async fn raw_causes_cannot_be_sent_or_silently_dropped() {
    let http = Http::new("http://127.0.0.1:9");
    let mut meta = SendMeta {
        command_id: "id".into(),
        after: signed("one").encode(),
        hlc: 7,
        ..SendMeta::default()
    };
    let request = CommandRequest { command: "Open".into(), payload: json!({}), meta: meta.clone() };
    let error = http.command(&Address::aggregate("Account", "a"), &request).await.unwrap_err();
    assert!(matches!(error, Error::Request(_)));
    meta.hlc = 0;
    meta.marks.push(gesta_core::Mark {
        target: "projection:Feed".into(),
        source: StreamId::new("Account", "acc/0"),
        seq: 7,
        hlc: 7,
    });
    let request = DecideRequest { decision: "Move".into(), payload: json!({}), meta };
    let error = http.decision(&request).await.unwrap_err();
    assert!(matches!(error, Error::Request(_)));
}

#[tokio::test]
async fn a_credential_cannot_disappear_into_a_url_fragment_or_whitespace() {
    let http = Http::new("http://127.0.0.1:9");
    let token = Token::credential("#fragment").unwrap();
    let error = http.read_after(&Address::view("Summary", "a"), &token).await.unwrap_err();
    assert!(matches!(error, Error::Request(_)));
    let request = DecideRequest {
        decision: "Move".into(),
        payload: json!({}),
        meta: SendMeta { command_id: "id".into(), after: " ".into(), ..SendMeta::default() },
    };
    let error = http.decision(&request).await.unwrap_err();
    assert!(matches!(error, Error::Request(_)));
}

#[tokio::test]
async fn a_refused_read_does_not_print_the_token() {
    let (http, server) = serve_once(400, r#"{"error":"invalid token"}"#).await;
    let token = signed("private");
    let error = http.projected("Feed", &token).await.unwrap_err();
    assert_eq!(error.status(), 400);
    assert!(!error.to_string().contains("ct3."));
    server.await.unwrap();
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
    let token = signed("scrub-1");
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
    let read = http.read(&Address::new(gesta_core::ObjectKind::Saga, "Move", "k/1")).await;
    assert!(read.unwrap().finished);
    assert_eq!(server.await.unwrap().line(), "GET /_gesta/read/saga/Move/k%2F1 HTTP/1.1");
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

fn accepted() -> String {
    let progress = RewriteProgress {
        rewrite_id: "scrub-1".into(),
        state: "running".into(),
        cursor: 4,
        through: 9,
        changed: 2,
    };
    serde_json::to_string(&RewriteResponse::Accepted { progress }).unwrap()
}

/// A rewrite still running answers `202`; the typed call sends the same request again until
/// the rewrite is done.
#[tokio::test]
async fn a_rewrite_is_sent_again_with_its_id_until_it_is_done() {
    let done = r#"{"outcome":"done","receipt":{"stream":{"aggregate":"Account","id":"acc/1"},
        "rewrite_id":"scrub-1","changed":2}}"#;
    let (http, server) = serve(vec![(202, accepted()), (200, done.into())]).await;
    let answer = http.rewrite::<Scrub>("acc/1", &"ann".to_string(), "scrub-1").await.unwrap();
    assert!(matches!(answer, RewriteResponse::Done { ref receipt } if receipt.changed == 2));
    let asked = server.await.unwrap();
    assert_eq!(asked.len(), 2);
    for request in &asked {
        assert_eq!(request.line(), "POST /rewrite/Account/acc%2F1/Scrub HTTP/1.1");
        assert_eq!(request.header("idempotency-key").as_deref(), Some("scrub-1"));
        assert_eq!(serde_json::from_str::<serde_json::Value>(&request.body).unwrap(), json!("ann"));
    }
}

/// `no_wait` answers what the first request answered.
#[tokio::test]
async fn a_rewrite_sent_without_waiting_answers_its_progress() {
    let (http, server) = serve(vec![(202, accepted())]).await;
    let answer =
        http.rewrite::<Scrub>("acc/1", &"ann".to_string(), "scrub-1").no_wait().await.unwrap();
    assert!(matches!(answer, RewriteResponse::Accepted { ref progress } if progress.cursor == 4));
    assert_eq!(server.await.unwrap().len(), 1);
}

/// A delete names no rewrite and sends no input; a failed rewrite answers `422` with its
/// error, and a reused id `409`.
#[tokio::test]
async fn a_delete_and_the_outcomes_a_rewrite_can_end_with() {
    let failed = r#"{"outcome":"failed","error":"no key","changed":1}"#;
    let reused = r#"{"outcome":"rewrite_id_reused","id":"d-1"}"#;
    let (http, server) = serve(vec![(422, failed.into()), (409, reused.into())]).await;
    let answer = http.delete::<Account>("acc/1", "d-1").await.unwrap();
    assert_eq!(answer, RewriteResponse::Failed { error: "no key".into(), changed: 1 });
    let answer = http.delete::<Account>("acc/1", "d-1").await.unwrap();
    assert_eq!(answer, RewriteResponse::RewriteIdReused { id: "d-1".into() });
    let asked = server.await.unwrap();
    assert_eq!(asked[0].line(), "POST /delete/Account/acc%2F1 HTTP/1.1");
    assert_eq!(asked[0].header("idempotency-key").as_deref(), Some("d-1"));
}

/// A rewrite run starts with its input as the body and is read back, both named by `?run=`. A
/// run name outside 1 to 64 of `[a-z0-9-]` is refused before anything is sent.
#[tokio::test]
async fn a_rewrite_run_starts_with_its_input_and_is_read_by_its_name() {
    let status = r#"{"target":"rewrite:Scrub.r-1","state":"rewriting","plan":null,"began":5,
        "finished":null,"passes":[],"late":0,"joined":{"sources":0,"events":0}}"#;
    let (http, server) = serve(vec![(202, status.into()), (200, status.into())]).await;
    let started = http.rewrite_run("Scrub", "r-1", &json!("ann")).await.unwrap();
    assert_eq!(started.state, RunState::Rewriting);
    assert_eq!(http.rewrite_run_status("Scrub", "r-1").await.unwrap(), started);
    for run in ["a&b=c", "R1", ""] {
        let refused = http.rewrite_run("Scrub", run, &json!("ann")).await.unwrap_err();
        assert!(matches!(refused, Error::Request(_)), "{run:?}: {refused:?}");
    }
    let asked = server.await.unwrap();
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[0].line(), "POST /_gesta/rewrite/Scrub?run=r-1 HTTP/1.1");
    assert_eq!(serde_json::from_str::<serde_json::Value>(&asked[0].body).unwrap(), json!("ann"));
    assert_eq!(asked[1].line(), "GET /_gesta/rewrite/Scrub?run=r-1 HTTP/1.1");
}

#[tokio::test]
async fn closing_a_run_takes_no_input_and_keeps_the_original_failures_on_retry() {
    let mut status = json!({
        "target": "rewrite:Scrub.r-1", "state": "closing", "plan": null, "began": 5,
        "finished": 9, "late": 0, "joined": {"sources": 0, "events": 0},
        "passes": [{"pass": 1, "began": 5, "finished": 9,
            "counts": {"sources": 3, "events": 2, "failed": 1}}],
        "failures": [{"id": "a", "error": "cannot scrub"}]
    });
    let closing = status.to_string();
    status["state"] = json!("closed");
    status["closed_at"] = json!(12);
    let (http, server) = serve(vec![(202, closing), (200, status.to_string())]).await;
    let mut first = http.close_rewrite_run("Scrub", "r-1").await.unwrap();
    assert_eq!((first.state, first.closed_at), (RunState::Closing, None));
    let closed = http.close_rewrite_run("Scrub", "r-1").await.unwrap();
    assert_eq!(closed.state, RunState::Closed);
    assert_eq!((closed.finished, closed.closed_at), (Some(9), Some(12)));
    assert_eq!(closed.passes[0].counts.failed, 1);
    assert_eq!(closed.failures[0].id, "a");
    first.state = RunState::Closed;
    first.closed_at = Some(12);
    assert_eq!(closed, first);
    for request in server.await.unwrap() {
        assert_eq!(request.line(), "POST /_gesta/rewrite/Scrub/close?run=r-1 HTTP/1.1");
        assert!(request.body.is_empty());
    }
}

#[tokio::test]
async fn close_refuses_malformed_names_and_reports_an_unfinished_run() {
    let (http, server) = serve_once(409, r#"{"error":"run not complete","retryable":false}"#).await;
    for (rewrite, run) in [("Scrub", ""), ("Scrub", "a&b"), ("Bad.Name", "r-1")] {
        let error = http.close_rewrite_run(rewrite, run).await.unwrap_err();
        assert!(matches!(error, Error::Request(_)), "{error}");
    }
    let error = http.close_rewrite_run("Scrub", "r-1").await.unwrap_err();
    assert_eq!((error.status(), error.retryable()), (409, false));
    assert!(error.to_string().contains("run not complete"));
    assert_eq!(server.await.unwrap().line(), "POST /_gesta/rewrite/Scrub/close?run=r-1 HTTP/1.1");
}

/// `202` is a store not caught up: its answer names the stopped streams.
#[tokio::test]
async fn a_projection_read_after_a_token_answers_whether_it_caught_up() {
    let answers = vec![
        (
            200,
            r#"{"caught_up":true,"skipped":[{"stream":{"aggregate":"Account","id":"a"},"seq":2}]}"#
                .into(),
        ),
        (202, r#"{"caught_up":false,"stopped":[{"aggregate":"Account","id":"b"}]}"#.into()),
    ];
    let (http, server) = serve(answers).await;
    let token = signed("scrub-1");
    let done = http.projected("Feed", &token).await.unwrap();
    assert!(done.caught_up);
    assert_eq!((done.skipped[0].stream.to_string(), done.skipped[0].seq), ("Account/a".into(), 2));
    let waiting = http.projected("Feed", &token).await.unwrap();
    assert!(!waiting.caught_up);
    assert_eq!(waiting.stopped, [StreamId::new("Account", "b")]);
    let asked = server.await.unwrap();
    assert_eq!(asked[0].line(), format!("GET /projection/Feed?after={} HTTP/1.1", token.encode()));
}

#[tokio::test]
async fn a_projections_status_is_read_and_its_stopped_lanes_replayed_or_skipped() {
    let status = r#"{"projection":"Feed","stopped":1,"open":0,"lanes":[{"stream":{"aggregate":"Account","id":"a b"},
        "lane":"sink:Feed","state":"stopped","seq":2,"error":"refused","since":7}]}"#;
    let resumed = r#"{"lane":"sink:Feed","change":"resumed"}"#;
    let answers = vec![(200, status.into()), (200, resumed.into()), (200, resumed.into())];
    let (http, server) = serve(answers).await;
    let read = http.projection_status("Feed").await.unwrap();
    assert_eq!((read.stopped, read.lanes[0].seq), (1, Some(2)));
    assert_eq!(read.unavailable, 0);
    assert!(read.outages.is_empty());
    let stream = StreamId::new("Account", "a b");
    http.replay("Feed", &stream).await.unwrap();
    http.skip("Feed", &stream).await.unwrap();
    let asked = server.await.unwrap();
    assert_eq!(asked[0].line(), "GET /_gesta/projection/Feed HTTP/1.1");
    assert_eq!(
        asked[1].line(),
        "POST /_gesta/projection/Feed/stopped?stream=Account%2Fa%20b&action=replay HTTP/1.1"
    );
    assert_eq!(
        asked[2].line(),
        "POST /_gesta/projection/Feed/stopped?stream=Account%2Fa%20b&action=skip HTTP/1.1"
    );
}

#[tokio::test]
async fn projection_status_can_report_a_stop_and_an_outage_on_the_same_lane() {
    let status = r#"{"projection":"Feed","stopped":1,"open":0,"unavailable":1,
        "lanes":[{"stream":{"aggregate":"Account","id":"a"},"lane":"sink:Feed",
            "state":"stopped","seq":2,"error":"refused","since":7}],
        "outages":[{"stream":{"aggregate":"Account","id":"a"},"lane":"sink:Feed","since":3}]}"#;
    let (http, _server) = serve_once(200, status).await;
    let read = http.projection_status("Feed").await.unwrap();
    assert_eq!((read.stopped, read.unavailable), (1, 1));
    assert_eq!(read.outages[0].stream, read.lanes[0].stream);
    assert_eq!(read.outages[0].lane, read.lanes[0].lane);
    assert_eq!((read.outages[0].since, read.lanes[0].since), (3, 7));
}
