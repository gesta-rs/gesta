use gesta_host::{
    HostError,
    fetch::{Fetch, HttpRequest, HttpResponse},
};

use crate::{CALL_TIMEOUT, failure};

const MAX_RESPONSE: usize = 1024 * 1024;

/// A handler gets one answer or an error. Only the outbox decides to retry.
#[derive(Clone)]
pub struct NativeFetch(reqwest::Client);

impl NativeFetch {
    pub fn new() -> Result<Self, HostError> {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .timeout(CALL_TIMEOUT)
            .build()
            .map(Self)
            .map_err(failure)
    }
}

impl Fetch for NativeFetch {
    async fn post(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        let url = url::Url::parse(&request.url).map_err(|_| "invalid handler URL")?;
        if !url.username().is_empty() || url.password().is_some() {
            return Err("handler credentials must be in headers, not URLs".into());
        }
        let mut post = self.0.post(url);
        for (name, value) in request.headers {
            post = post.header(name, value);
        }
        let mut response =
            post.body(request.body).send().await.map_err(|e| e.without_url().to_string())?;
        let status = response.status().as_u16();
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|e| e.without_url().to_string())? {
            if chunk.len() > MAX_RESPONSE - body.len() {
                return Err("handler response exceeds 1 MiB".into());
            }
            body.extend_from_slice(&chunk);
        }
        let body = String::from_utf8(body).map_err(|_| "handler response is not UTF-8")?;
        Ok(HttpResponse { status, body })
    }
}
