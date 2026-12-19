//! How a watch reconnects and ends, against a stand-in server that plays one script step per
//! connection and records each upgrade request.

use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use gesta_client::{DomainError, Frame, Http, Mode, Watch, Watcher};
use gesta_core::{Address, StreamId};
use gesta_host::{RewriteReceipt, RewriteResponse, Token, TokenKeys};
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tokio_tungstenite::tungstenite::{
    Message,
    handshake::server::{Request, Response},
    protocol::{CloseFrame, frame::coding::CloseCode},
};

/// What the server does with one connection.
enum Step {
    /// Accept the upgrade, send these frames, then close with this code (`None`: drop the
    /// connection without a close frame).
    Serve(Vec<Frame>, Option<u16>),
    /// Refuse the upgrade with this status and body, and `Retry-After` in seconds if given.
    Refuse(u16, &'static str, Option<u64>),
    /// As `Refuse`, with the body sent 50 ms after the head, as workerd can send it.
    RefuseLate(u16, &'static str, Option<u64>),
}

/// An upgrade request as the server read it: its path and query, and its authorization.
#[derive(Debug, Clone)]
struct Asked {
    uri: String,
    authorization: Option<String>,
}

fn state(version: u64) -> Frame {
    Frame::State {
        rev: 1,
        version,
        rewrites: 0,
        state: json!({ "n": version }),
        merging: false,
        caught_up: None,
    }
}

async fn serve(steps: Vec<Step>) -> (Http, JoinHandle<Vec<Asked>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = Http::new(format!("http://{}", listener.local_addr().unwrap())).bearer("key-1");
    let handle = tokio::spawn(async move {
        let mut asked = Vec::new();
        for step in steps {
            let (stream, _) = listener.accept().await.unwrap();
            match step {
                Step::Serve(frames, close) => asked.push(accept(stream, frames, close).await),
                Step::Refuse(status, body, retry) => {
                    asked.push(refuse(stream, status, body, retry, false).await)
                }
                Step::RefuseLate(status, body, retry) => {
                    asked.push(refuse(stream, status, body, retry, true).await)
                }
            }
        }
        asked
    });
    (http, handle)
}

async fn accept(stream: TcpStream, frames: Vec<Frame>, close: Option<u16>) -> Asked {
    let mut asked = None;
    let record = |request: &Request, response: Response| {
        let authorization = request.headers().get("authorization");
        asked = Some(Asked {
            uri: request.uri().to_string(),
            authorization: authorization.map(|value| value.to_str().unwrap().to_string()),
        });
        Ok(response)
    };
    let mut socket = tokio_tungstenite::accept_hdr_async(stream, record).await.unwrap();
    for frame in frames {
        socket.send(Message::text(serde_json::to_string(&frame).unwrap())).await.unwrap();
    }
    match close {
        Some(code) => {
            let frame = CloseFrame { code: CloseCode::from(code), reason: "bye".into() };
            socket.close(Some(frame)).await.unwrap();
            // Read until the client answers the close.
            while let Some(Ok(_)) = socket.next().await {}
        }
        None => drop(socket),
    }
    asked.unwrap()
}

async fn refuse(
    mut stream: TcpStream,
    status: u16,
    body: &str,
    retry: Option<u64>,
    late: bool,
) -> Asked {
    let mut read = Vec::new();
    let mut buffer = [0u8; 4096];
    let head = loop {
        let n = stream.read(&mut buffer).await.unwrap();
        read.extend_from_slice(&buffer[..n]);
        let text = String::from_utf8_lossy(&read).to_string();
        if let Some(end) = text.find("\r\n\r\n") {
            break text[..end].to_string();
        }
    };
    let retry = retry.map(|seconds| format!("retry-after: {seconds}\r\n")).unwrap_or_default();
    let head_out = format!(
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\n{retry}content-length: {}\r\n\
         connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head_out.as_bytes()).await.unwrap();
    if late {
        stream.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stream.write_all(body.as_bytes()).await.unwrap();
    let uri = head.lines().next().unwrap().split(' ').nth(1).unwrap().to_string();
    let authorization = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("authorization").then(|| value.trim().to_string())
    });
    Asked { uri, authorization }
}

/// Every frame the watch returns until it ends, each within 10 s.
async fn drain<W: Watcher>(watcher: &mut W) -> Vec<Result<Frame, String>> {
    let mut seen = Vec::new();
    loop {
        let next = tokio::time::timeout(Duration::from_secs(10), watcher.next()).await;
        match next.expect("a frame or the end within 10 s") {
            Some(Ok(frame)) => seen.push(Ok(frame)),
            Some(Err(error)) => seen.push(Err(format!("{} {error}", error.status()))),
            None => return seen,
        }
    }
}

fn versions(seen: &[Result<Frame, String>]) -> Vec<Result<u64, String>> {
    seen.iter()
        .map(|item| match item {
            Ok(Frame::State { version, .. }) => Ok(*version),
            Ok(other) => Err(format!("{other:?}")),
            Err(error) => Err(error.clone()),
        })
        .collect()
}

#[tokio::test]
async fn a_watch_resumes_from_its_cursor_after_4001_and_a_dropped_socket_and_drops_repeats() {
    let (http, server) = serve(vec![
        Step::Serve(vec![state(1), state(2)], Some(4001)),
        // A repeat of what the watch has, then more; then the connection drops.
        Step::Serve(vec![state(2), state(3)], None),
        Step::Serve(vec![state(4)], Some(1000)),
    ])
    .await;
    let stream = StreamId::new("Ledger", "a/b");
    let mut claims = Token::new();
    claims.add_rewrite("Totals", "a/b", &stream, "scrub");
    let receipt =
        RewriteReceipt { stream, rewrite_id: "scrub".into(), changed: 1, token: claims.encode() };
    let response =
        TokenKeys::for_tests().sign_rewrite("Bank", RewriteResponse::Done { receipt }).unwrap();
    let RewriteResponse::Done { receipt } = response else { unreachable!() };
    let token = Token::decode(&receipt.token).unwrap();
    let target = Address::view("Totals", "a/b");
    let mut watcher = http.watch(&target, Mode::State, None, Some(&token)).await.unwrap();
    let mut seen = Vec::new();
    for _ in 0..3 {
        seen.push(watcher.next().await.unwrap().map_err(|e| e.to_string()));
    }
    // The second socket is open, and the watch says how the first one closed.
    assert_eq!(watcher.closed().map(|(code, _)| code), Some(4001));
    seen.extend(drain(&mut watcher).await);
    assert_eq!(versions(&seen), vec![Ok(1), Ok(2), Ok(3), Ok(4)]);
    assert_eq!(watcher.closed().map(|(code, _)| code), Some(1000));

    let asked = server.await.unwrap();
    let uris: Vec<&str> = asked.iter().map(|asked| asked.uri.as_str()).collect();
    let after = format!("&after={}", receipt.token);
    assert_eq!(
        uris,
        vec![
            format!("/watch/view/Totals/a%2Fb?mode=state{after}").as_str(),
            "/watch/view/Totals/a%2Fb?mode=state&cursor=1.2.0",
            "/watch/view/Totals/a%2Fb?mode=state&cursor=1.3.0",
        ]
    );
    assert!(asked.iter().all(|asked| asked.authorization.as_deref() == Some("Bearer key-1")));
}

#[tokio::test]
async fn a_503_on_reconnect_waits_its_retry_after_and_a_refusal_ends_the_watch() {
    let busy = r#"{"error":"too many watchers","retryable":true,"defer":1000}"#;
    let (http, server) = serve(vec![
        Step::Serve(vec![state(1)], Some(1011)),
        Step::Refuse(503, busy, Some(1)),
        Step::Serve(vec![state(2)], Some(4001)),
        Step::Refuse(403, r#"{"error":"cannot watch"}"#, None),
    ])
    .await;
    let target = Address::aggregate("Account", "a-1");
    let mut watcher = http.watch(&target, Mode::State, None, None).await.unwrap();
    let started = Instant::now();
    let seen = drain(&mut watcher).await;
    let elapsed = started.elapsed();
    assert_eq!(
        versions(&seen),
        vec![
            Ok(1),
            Ok(2),
            Err("403 403: /watch/aggregate/Account/a-1?mode=state: cannot watch".into())
        ]
    );
    assert!(elapsed >= Duration::from_millis(1_000), "the 503 waited only {elapsed:?}");
    assert!(watcher.next().await.is_none(), "a refused watch stays ended");
    assert_eq!(server.await.unwrap().len(), 4);
}

#[tokio::test]
async fn a_refused_first_upgrade_is_an_error_with_its_status_and_message() {
    let (http, server) = serve(vec![Step::Refuse(400, r#"{"error":"bad cursor"}"#, None)]).await;
    let target = Address::view("Totals", "a");
    let refused = http.watch(&target, Mode::Events, None, None).await.unwrap_err();
    assert_eq!(refused.status(), 400);
    assert!(refused.to_string().ends_with("bad cursor"), "{refused}");
    assert!(!refused.to_string().contains("127.0.0.1"), "the host stays out: {refused}");
    server.await.unwrap();
}

/// tungstenite keeps only the body bytes that came with the head. A 503 stays retryable, and
/// keeps its defer, whatever reached the client of its body.
#[tokio::test]
async fn a_503_whose_body_comes_after_its_head_is_still_retryable() {
    let busy = r#"{"error":"has 200 watchers, its most","retryable":true,"defer":1000}"#;
    let (http, server) = serve(vec![Step::RefuseLate(503, busy, Some(1))]).await;
    let target = Address::view("Totals", "a");
    let refused = http.watch(&target, Mode::State, None, None).await.unwrap_err();
    let seen = (refused.status(), refused.retryable(), refused.defer());
    assert_eq!(seen, (503, true, Some(1_000)), "{refused}");
    server.await.unwrap();
}

#[tokio::test]
async fn a_close_outside_the_reconnect_codes_ends_the_watch() {
    let (http, server) = serve(vec![Step::Serve(vec![state(1)], Some(1003))]).await;
    let mut watcher =
        http.watch(&Address::view("Totals", "a"), Mode::State, None, None).await.unwrap();
    assert_eq!(versions(&drain(&mut watcher).await), vec![Ok(1)]);
    assert_eq!(watcher.closed().map(|(code, _)| code), Some(1003));
    assert_eq!(server.await.unwrap().len(), 1);
}
