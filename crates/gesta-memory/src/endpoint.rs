//! An HTTP endpoint in memory, for [`gesta_host::fetch::HttpHandler`] in stories: it keeps each
//! entry once by its key, records every arrival, and fails, loses answers and applies part of a
//! batch as its [`EndpointFaults`] say.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use gesta_core::Json;
use gesta_host::fetch::{Fetch, HttpRequest, HttpResponse};

/// How often a [`FakeEndpoint`] misbehaves, each roll drawn from `seed`.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct EndpointFaults {
    /// Probability that a POST answers 503 and applies nothing.
    pub fail: f64,
    /// Probability that a POST applies its batch, then its answer is lost.
    pub lose: f64,
    /// Probability that a POST applies the first half of its entries, then answers 503.
    pub partial: f64,
    pub seed: u64,
}

/// An endpoint that stores what [`gesta_host::fetch::HttpHandler`] POSTs: each entry once by
/// its key, the latest version kept. Clones share the store.
#[derive(Clone, Default)]
pub struct FakeEndpoint(Rc<RefCell<Store>>);

#[derive(Default)]
struct Store {
    /// Each entry by key, as last written.
    entries: BTreeMap<String, Json>,
    /// Keys in the order they first arrived.
    order: Vec<String>,
    /// Every entry's `(stream, seq)` as it arrived, repeats included.
    arrivals: Vec<(String, u64)>,
    rewrites: Vec<Json>,
    requests: Vec<HttpRequest>,
    refused: BTreeSet<String>,
    down: bool,
    faults: EndpointFaults,
    rng: u64,
}

impl FakeEndpoint {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_faults(self, faults: EndpointFaults) -> Self {
        {
            let mut store = self.0.borrow_mut();
            store.faults = faults;
            store.rng = faults.seed;
        }
        self
    }

    /// The seqs of `stream`'s entries the endpoint holds (`stream` as `{aggregate}/{id}`), in
    /// the order they first arrived.
    pub fn held(&self, stream: &str) -> Vec<u64> {
        let store = self.0.borrow();
        store
            .order
            .iter()
            .filter_map(|key| store.entries.get(key))
            .filter(|entry| entry.get("stream").and_then(Json::as_str) == Some(stream))
            .filter_map(|entry| entry.get("seq").and_then(Json::as_u64))
            .collect()
    }

    /// Every arrival of `stream`'s entries, repeats included, in order.
    pub fn arrivals(&self, stream: &str) -> Vec<u64> {
        let store = self.0.borrow();
        store.arrivals.iter().filter(|(s, _)| s == stream).map(|(_, seq)| *seq).collect()
    }

    /// Each entry held, by key.
    pub fn entries(&self) -> BTreeMap<String, Json> {
        self.0.borrow().entries.clone()
    }

    /// Every rewrite it was sent, in order.
    pub fn rewrites(&self) -> Vec<Json> {
        self.0.borrow().rewrites.clone()
    }

    /// Every request it was sent, answered or not.
    pub fn requests(&self) -> Vec<HttpRequest> {
        self.0.borrow().requests.clone()
    }

    /// Answer 422 to any batch holding the entry `key`, until [`FakeEndpoint::accept`].
    pub fn refuse(&self, key: &str) {
        self.0.borrow_mut().refused.insert(key.to_string());
    }

    pub fn accept(&self, key: &str) {
        self.0.borrow_mut().refused.remove(key);
    }

    /// Answer nothing at all, until [`FakeEndpoint::bring_up`].
    pub fn take_down(&self) {
        self.0.borrow_mut().down = true;
    }

    pub fn bring_up(&self) {
        self.0.borrow_mut().down = false;
    }
}

impl Store {
    fn roll(&mut self, probability: f64) -> bool {
        if probability <= 0.0 {
            return false;
        }
        self.rng = self.rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        ((z >> 11) as f64 / (1u64 << 53) as f64) < probability
    }

    fn write(&mut self, entry: &Json) {
        let Some(key) = entry.get("key").and_then(Json::as_str) else { return };
        let stream = entry.get("stream").and_then(Json::as_str).unwrap_or_default();
        let seq = entry.get("seq").and_then(Json::as_u64).unwrap_or_default();
        self.arrivals.push((stream.to_string(), seq));
        if !self.entries.contains_key(key) && !self.order.iter().any(|k| k == key) {
            self.order.push(key.to_string());
        }
        self.entries.insert(key.to_string(), entry.clone());
    }

    fn rewrite(&mut self, rewrite: &Json) {
        self.rewrites.push(rewrite.clone());
        let Some(key) = rewrite.get("key").and_then(Json::as_str) else { return };
        match rewrite.get("new") {
            Some(new) if !new.is_null() => {
                self.entries.insert(key.to_string(), new.clone());
            }
            _ => {
                self.entries.remove(key);
            }
        }
    }

    fn post(&mut self, request: HttpRequest) -> Result<HttpResponse, String> {
        let answer = |status: u16| Ok(HttpResponse { status, body: String::new() });
        let body: Json = serde_json::from_str(&request.body).map_err(|e| e.to_string())?;
        self.requests.push(request);
        if self.down {
            return Err("the endpoint is down".into());
        }
        let entries = body.get("entries").and_then(Json::as_array).cloned().unwrap_or_default();
        let rewrites = body.get("rewrites").and_then(Json::as_array).cloned().unwrap_or_default();
        let refused = entries.iter().chain(&rewrites).any(|item| {
            item.get("key").and_then(Json::as_str).is_some_and(|key| self.refused.contains(key))
        });
        if refused {
            return answer(422);
        }
        let faults = self.faults;
        if self.roll(faults.fail) {
            return answer(503);
        }
        if self.roll(faults.partial) {
            for entry in entries.iter().take(entries.len() / 2) {
                self.write(entry);
            }
            return answer(503);
        }
        for entry in &entries {
            self.write(entry);
        }
        for rewrite in &rewrites {
            self.rewrite(rewrite);
        }
        if self.roll(faults.lose) {
            return Err("injected fault: the answer was lost".into());
        }
        answer(200)
    }
}

impl Fetch for FakeEndpoint {
    async fn post(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        self.0.borrow_mut().post(request)
    }
}
