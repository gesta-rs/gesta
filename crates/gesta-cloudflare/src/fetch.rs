//! The Worker's [`Fetch`]: what handlers (`gesta_host::fetch::HttpHandler`) POST through.

use std::{pin::pin, time::Duration};

use futures_util::future::{Either, select};
use gesta_host::fetch::{Fetch, HttpRequest, HttpResponse};
use worker::{Delay, Headers, Method, Request, RequestInit, wasm_bindgen::JsValue};

/// How long [`WorkerFetch`] waits for an answer unless told otherwise.
pub const FETCH_TIMEOUT: Duration = Duration::from_secs(30);

/// [`Fetch`] through the runtime's `fetch`, each POST bounded by a timeout. An error never
/// shows the request's URL.
///
/// ```ignore
/// let feed = HttpHandler::<_, Feed>::new(WorkerFetch::new(), url).bearer(key);
/// ```
#[derive(Debug, Clone, Copy)]
pub struct WorkerFetch {
    timeout: Duration,
}

impl Default for WorkerFetch {
    fn default() -> Self {
        Self { timeout: FETCH_TIMEOUT }
    }
}

impl WorkerFetch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Wait at most `timeout` for each answer, body included.
    pub fn timeout(self, timeout: Duration) -> Self {
        Self { timeout }
    }
}

impl Fetch for WorkerFetch {
    async fn post(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        let hide = |error: worker::Error| error.to_string().replace(&request.url, "<url>");
        let headers = Headers::new();
        for (name, value) in &request.headers {
            headers.set(name, value).map_err(|_| format!("header {name} is not valid"))?;
        }
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_headers(headers)
            .with_body(Some(JsValue::from_str(&request.body)));
        let call = async {
            let sent = Request::new_with_init(&request.url, &init)?;
            let mut response = worker::Fetch::Request(sent).send().await?;
            let status = response.status_code();
            let body = response.text().await?;
            Ok(HttpResponse { status, body })
        };
        match select(pin!(call), pin!(Delay::from(self.timeout))).await {
            Either::Left((answer, _)) => answer.map_err(hide),
            Either::Right(((), _)) => Err(format!("no answer in {} ms", self.timeout.as_millis())),
        }
    }
}
