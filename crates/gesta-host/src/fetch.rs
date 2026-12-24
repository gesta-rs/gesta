//! HTTP for handler projections: [`Fetch`], the one call a handler needs, implemented by each
//! platform (the Worker's `fetch` in `gesta-cloudflare`, `FakeEndpoint` in `gesta-memory`); and
//! [`HttpHandler`], the built-in handler that POSTs each batch as JSON.
//!
//! A handler written against [`Fetch`] runs the same in stories and in a Worker, so it can live
//! in a domain crate: it needs no tokio.

use std::{future::Future, marker::PhantomData};

use gesta_core::{Aggregate, DELETE_REWRITE, Envelope, Event, Handler, Recalled};
use serde_json::{Value as Json, json};

use crate::compaction::Recall;
use crate::handlers::{Entry, HandlerOf, RecallHandlerOf, RewriteEntry, SinkError};

/// A POST of a JSON body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRequest {
    pub url: String,
    /// Names in lower case.
    pub headers: Vec<(String, String)>,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub body: String,
}

/// How a handler reaches an HTTP endpoint.
pub trait Fetch: 'static {
    /// POST `request`. `Err` when no answer came: a network failure, a timeout.
    fn post(&self, request: HttpRequest) -> impl Future<Output = Result<HttpResponse, String>>;
}

/// The built-in handler of projection `H`: POSTs each batch to `url` as JSON.
///
/// ```json
/// {"projection": "Feed", "entries": [{"key": "Feed/Account/a-1/7", "stream": "Account/a-1",
///   "seq": 7, "kind": "Deposited", "rev": 2, "event": {...},
///   "meta": {"at": 1765000000000, "hlc": 1807…, "command_id": "…", "correlation_id": "…"}}]}
/// ```
///
/// A rewrite batch sends `"rewrites": [{key, rewrite, old, new}]`, `new` `null` for an event
/// dropped or deleted. A recall sends `"recall": {stream, rewrite, through, name, input}`: rewrite
/// `name` ran with `input`, or a delete did (`$delete`, `null`), on a stream that no longer holds
/// its events through `through`. A 2xx is written; 408, 429, a 5xx or no answer is
/// [`SinkError::Unavailable`] (no attempt counted); any other status is
/// [`SinkError::Refused`]. Entries come again after an error: the endpoint dedupes by `key`.
pub struct HttpHandler<F, H> {
    fetch: F,
    url: String,
    key: Option<String>,
    of: PhantomData<fn() -> H>,
}

impl<F: Fetch, H: Handler> HttpHandler<F, H> {
    pub fn new(fetch: F, url: impl Into<String>) -> Self {
        Self { fetch, url: url.into(), key: None, of: PhantomData }
    }

    /// Send `Authorization: Bearer {key}`.
    pub fn bearer(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    async fn send(&self, body: Json) -> Result<(), SinkError> {
        let mut headers = vec![("content-type".to_string(), "application/json".to_string())];
        if let Some(key) = &self.key {
            headers.push(("authorization".into(), format!("Bearer {key}")));
        }
        let request = HttpRequest { url: self.url.clone(), headers, body: body.to_string() };
        match self.fetch.post(request).await {
            Ok(response) => answered(response.status),
            Err(error) => {
                Err(SinkError::Unavailable(format!("the endpoint did not answer: {error}")))
            }
        }
    }
}

/// What an endpoint's status means for a batch: a 2xx is written; 408, 429 and a 5xx ask to
/// wait; anything else refuses it.
pub fn answered(status: u16) -> Result<(), SinkError> {
    match status {
        200..=299 => Ok(()),
        408 | 429 | 500..=599 => {
            Err(SinkError::Unavailable(format!("the endpoint answered {status}")))
        }
        _ => Err(SinkError::Refused(format!("the endpoint answered {status}"))),
    }
}

/// One entry as the endpoint reads it.
fn entry<E: Event>(key: &str, envelope: &Envelope<E>) -> Result<Json, SinkError> {
    let event = serde_json::to_value(&envelope.event).map_err(|error| {
        let (seq, stream) = (envelope.seq, &envelope.stream);
        SinkError::Refused(format!("event {seq} of {stream} does not encode: {error}"))
    })?;
    Ok(json!({
        "key": key,
        "stream": envelope.stream.to_string(),
        "seq": envelope.seq,
        "kind": envelope.event.kind(),
        "rev": envelope.event.rev(),
        "event": event,
        "meta": {
            "at": envelope.at,
            "hlc": envelope.hlc,
            "command_id": envelope.command_id,
            "correlation_id": envelope.correlation_id,
        },
    }))
}

impl<A: Aggregate, F: Fetch, H: Handler> HandlerOf<A> for HttpHandler<F, H> {
    type For = H;

    async fn write(&self, batch: &[Entry<A::Event>]) -> Result<(), SinkError> {
        let entries: Vec<Json> =
            batch.iter().map(|e| entry(&e.key, &e.envelope)).collect::<Result<_, _>>()?;
        self.send(json!({ "projection": H::NAME, "entries": entries })).await
    }

    async fn rewrite(&self, batch: &[RewriteEntry<A::Event>]) -> Result<(), SinkError> {
        let mut rewrites = Vec::with_capacity(batch.len());
        for item in batch {
            let new = item.new.as_ref().map(|new| entry(&item.key, new)).transpose()?;
            rewrites.push(json!({
                "key": item.key,
                "rewrite": item.rewrite,
                "old": entry(&item.key, &item.old)?,
                "new": new,
            }));
        }
        self.send(json!({ "projection": H::NAME, "rewrites": rewrites })).await
    }
}

impl<A: Aggregate, F: Fetch, H: Handler> RecallHandlerOf<A> for HttpHandler<F, H> {
    async fn recall(&self, recall: &Recall<'_>) -> Result<(), SinkError> {
        let (name, input) = match recall.what {
            Recalled::Delete => (DELETE_REWRITE, &Json::Null),
            Recalled::Rewrite { name, input } => (name, input),
        };
        let recall = json!({
            "stream": recall.stream.to_string(),
            "rewrite": recall.rewrite,
            "through": recall.through,
            "name": name,
            "input": input,
        });
        self.send(json!({ "projection": H::NAME, "recall": recall })).await
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc};

    use gesta_core::{Envelope, Event, StreamId};
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use super::*;
    use crate::projections::ready;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Added {
        n: i64,
    }

    impl Event for Added {
        fn kind(&self) -> &'static str {
            "Added"
        }
    }

    struct Tally;

    impl Aggregate for Tally {
        const NAME: &'static str = "Tally";
        type State = i64;
        type Event = Added;
        fn initial() -> i64 {
            0
        }
        fn evolve(state: &mut i64, event: &Added) {
            *state += event.n;
        }
    }

    struct Feed;

    impl Handler for Feed {
        const NAME: &'static str = "Feed";
    }

    /// What a [`Scripted`] fetch was sent, and the answers it has left (`Err`: no answer).
    #[derive(Default)]
    struct Script {
        sent: Vec<HttpRequest>,
        answers: Vec<Result<u16, String>>,
    }

    /// Records what it is sent, and answers each POST as scripted.
    #[derive(Clone, Default)]
    struct Scripted(Rc<RefCell<Script>>);

    impl Fetch for Scripted {
        async fn post(&self, request: HttpRequest) -> Result<HttpResponse, String> {
            let mut script = self.0.borrow_mut();
            script.sent.push(request);
            let status = script.answers.remove(0)?;
            Ok(HttpResponse { status, body: String::new() })
        }
    }

    fn scripted(answers: Vec<Result<u16, String>>) -> Scripted {
        let fetch = Scripted::default();
        fetch.0.borrow_mut().answers = answers;
        fetch
    }

    fn envelope(seq: u64, n: i64) -> Envelope<Added> {
        Envelope {
            stream: StreamId::new("Tally", "a"),
            seq,
            at: 1_000 + seq,
            hlc: 7_000 + seq,
            command_id: format!("c-{seq}"),
            correlation_id: format!("r-{seq}"),
            event: Added { n },
        }
    }

    fn entry(seq: u64, n: i64) -> Entry<Added> {
        Entry { key: format!("Feed/Tally/a/{seq}"), envelope: envelope(seq, n) }
    }

    fn write(
        handler: &HttpHandler<Scripted, Feed>,
        batch: &[Entry<Added>],
    ) -> Result<(), SinkError> {
        ready(HandlerOf::<Tally>::write(handler, batch)).unwrap()
    }

    #[test]
    fn a_batch_is_posted_as_json_with_each_entrys_key_and_the_bearer_key() {
        let fetch = scripted(vec![Ok(200)]);
        let handler =
            HttpHandler::<_, Feed>::new(fetch.clone(), "https://store.test/in").bearer("k1");
        write(&handler, &[entry(1, 5), entry(2, -3)]).unwrap();
        let sent = fetch.0.borrow().sent.clone();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].url, "https://store.test/in");
        assert!(sent[0].headers.contains(&("authorization".into(), "Bearer k1".into())));
        assert!(sent[0].headers.contains(&("content-type".into(), "application/json".into())));
        let body: Json = serde_json::from_str(&sent[0].body).unwrap();
        assert_eq!(
            body,
            json!({"projection": "Feed", "entries": [
                {"key": "Feed/Tally/a/1", "stream": "Tally/a", "seq": 1, "kind": "Added", "rev": 1,
                 "event": {"n": 5},
                 "meta": {"at": 1001, "hlc": 7001, "command_id": "c-1", "correlation_id": "r-1"}},
                {"key": "Feed/Tally/a/2", "stream": "Tally/a", "seq": 2, "kind": "Added", "rev": 1,
                 "event": {"n": -3},
                 "meta": {"at": 1002, "hlc": 7002, "command_id": "c-2", "correlation_id": "r-2"}}
            ]})
        );
    }

    #[test]
    fn a_handler_without_a_key_sends_no_authorization() {
        let fetch = scripted(vec![Ok(204)]);
        let handler = HttpHandler::<_, Feed>::new(fetch.clone(), "https://store.test/in");
        write(&handler, &[entry(1, 5)]).unwrap();
        assert!(fetch.0.borrow().sent[0].headers.iter().all(|(name, _)| name != "authorization"));
    }

    #[test]
    fn twos_are_written_waits_and_silence_are_unavailable_and_the_rest_refused() {
        for status in [200, 201, 204, 299] {
            assert_eq!(answered(status), Ok(()), "{status}");
        }
        for status in [408, 429, 500, 502, 503, 599] {
            assert!(matches!(answered(status), Err(SinkError::Unavailable(_))), "{status}");
        }
        for status in [301, 400, 401, 403, 404, 409, 413, 422] {
            assert!(matches!(answered(status), Err(SinkError::Refused(_))), "{status}");
        }
        let fetch = scripted(vec![Err("connection reset".into()), Ok(422), Ok(503)]);
        let handler = HttpHandler::<_, Feed>::new(fetch, "https://store.test/in").bearer("k1");
        let silent = write(&handler, &[entry(1, 5)]).unwrap_err();
        assert!(matches!(&silent, SinkError::Unavailable(e) if e.contains("connection reset")));
        assert!(matches!(write(&handler, &[entry(1, 5)]), Err(SinkError::Refused(_))));
        let busy = write(&handler, &[entry(1, 5)]).unwrap_err();
        // An error never shows the key it was sent with.
        assert!(matches!(&busy, SinkError::Unavailable(e) if !e.contains("k1")), "{busy:?}");
    }

    #[test]
    fn a_rewrite_batch_posts_each_old_and_new_version_and_a_drop_as_null() {
        let fetch = scripted(vec![Ok(200)]);
        let handler = HttpHandler::<_, Feed>::new(fetch.clone(), "https://store.test/in");
        let batch = [
            RewriteEntry {
                key: "Feed/Tally/a/1".into(),
                rewrite: "r-1".into(),
                old: envelope(1, 5),
                new: Some(envelope(1, 0)),
            },
            RewriteEntry {
                key: "Feed/Tally/a/2".into(),
                rewrite: "r-1".into(),
                old: envelope(2, -3),
                new: None,
            },
        ];
        ready(HandlerOf::<Tally>::rewrite(&handler, &batch)).unwrap().unwrap();
        let body: Json = serde_json::from_str(&fetch.0.borrow().sent[0].body).unwrap();
        assert_eq!(body["projection"], "Feed");
        let rewrites = body["rewrites"].as_array().unwrap();
        assert_eq!(rewrites.len(), 2);
        assert_eq!(
            (&rewrites[0]["key"], &rewrites[0]["rewrite"]),
            (&json!("Feed/Tally/a/1"), &json!("r-1"))
        );
        assert_eq!(
            (&rewrites[0]["old"]["event"], &rewrites[0]["new"]["event"]),
            (&json!({"n": 5}), &json!({"n": 0}))
        );
        assert_eq!(rewrites[1]["old"]["seq"], 2);
        assert_eq!(rewrites[1]["new"], Json::Null);
        assert!(body.get("entries").is_none());
    }

    #[test]
    fn a_recall_posts_the_rewrite_and_a_delete_by_its_reserved_name() {
        let fetch = scripted(vec![Ok(200), Ok(200)]);
        let handler = HttpHandler::<_, Feed>::new(fetch.clone(), "https://store.test/in");
        let (stream, input) = (StreamId::new("Tally", "a"), json!({"word": "x"}));
        for what in [Recalled::Rewrite { name: "Relabel", input: &input }, Recalled::Delete] {
            let recall = Recall { stream: &stream, rewrite: "r-1", through: 7, what };
            ready(RecallHandlerOf::<Tally>::recall(&handler, &recall)).unwrap().unwrap();
        }
        let sent: Vec<Json> =
            fetch.0.borrow().sent.iter().map(|r| serde_json::from_str(&r.body).unwrap()).collect();
        let recall = |name: &str, input: Json| {
            json!({"projection": "Feed", "recall": {"stream": "Tally/a", "rewrite": "r-1",
                   "through": 7, "name": name, "input": input}})
        };
        assert_eq!(sent, [recall("Relabel", input), recall("$delete", Json::Null)]);
    }
}
