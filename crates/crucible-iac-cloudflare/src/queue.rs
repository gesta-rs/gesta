//! Queues and their Worker consumers.

use std::time::Duration;

use crucible_iac::{Cx, Diff, Handle, Input, Prior, Provider, ProviderError, Resource};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::api::{Api, ApiError, Request, set};
use crate::worker::WorkerScript;

/// The longest queue name crucible derives.
pub const MAX_QUEUE_NAME: usize = 63;

/// Queue settings. A setting left `None` is Cloudflare's to choose: a new queue takes Cloudflare's
/// default, and an existing queue keeps the value it has.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueSettings {
    /// Seconds before a sent message can be delivered (Cloudflare's default: 0).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_delay: Option<u32>,
    /// Seconds an undelivered message is kept (Cloudflare's default: 345600, four days; at most
    /// 86400 on the Workers Free plan).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_retention_period: Option<u32>,
}

/// A queue. Its name is derived (with an instance suffix) unless fixed with [`Queue::named`];
/// names are unique per account.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Queue {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default)]
    pub settings: QueueSettings,
}

impl Queue {
    pub fn named(name: impl Into<String>) -> Self {
        Self { name: Some(name.into()), settings: QueueSettings::default() }
    }

    #[must_use]
    pub fn settings(mut self, settings: QueueSettings) -> Self {
        self.settings = settings;
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueAttrs {
    pub id: String,
    /// What Worker bindings name.
    pub name: String,
}

impl Resource for Queue {
    const TYPE: &'static str = "Cloudflare.Queue";
    type Attrs = QueueAttrs;
}

/// Creates, updates (settings) and deletes [`Queue`]s.
#[derive(Clone, Debug)]
pub struct Queues {
    pub api: Api,
}

/// A queue as the API reports it. Every answer that describes a queue (get, list, create, edit)
/// carries its `settings`.
struct Observed {
    attrs: QueueAttrs,
    settings: Option<Json>,
}

fn observed(json: &Json) -> Option<Observed> {
    Some(Observed {
        attrs: QueueAttrs {
            id: json.get("queue_id").and_then(Json::as_str)?.to_owned(),
            name: json.get("queue_name").and_then(Json::as_str)?.to_owned(),
        },
        settings: json.get("settings").cloned(),
    })
}

/// The `PATCH` body that gives a queue reporting `reported` the settings `wanted` sets, or `None`
/// when it already has every one of them. Settings `wanted` leaves unset are neither compared nor
/// sent.
fn settings_patch(wanted: &QueueSettings, reported: Option<&Json>) -> Option<Json> {
    let Json::Object(wanted) = json!(wanted) else { return None };
    let differs =
        wanted.iter().any(|(field, value)| reported.and_then(|r| r.get(field)) != Some(value));
    differs.then(|| json!({ "settings": wanted }))
}

impl Queues {
    async fn by_id(&self, id: &str) -> Result<Option<Observed>, ApiError> {
        match self.api.call(&Request::get(format!("/queues/{id}"))).await {
            Ok(found) => Ok(observed(&found)),
            Err(e) if e.is_not_found() || e.has_code(11000) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The list endpoint has no name filter, so this reads every page.
    async fn by_name(&self, name: &str) -> Result<Option<Observed>, ApiError> {
        let found = self.api.list(&Request::get("/queues")).await?;
        Ok(found.iter().filter_map(observed).find(|q| q.attrs.name == name))
    }
}

impl Provider<Queue> for Queues {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "name"];

    fn diff(&self, news: &Queue, olds: &Queue, _attrs: Option<&QueueAttrs>) -> Diff {
        if news.name != olds.name {
            // A changed name never collides with the old one.
            Diff::Replace { delete_first: false }
        } else {
            Diff::of(news, olds)
        }
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &Queue,
        prior: Option<Prior<'_, Queue>>,
    ) -> Result<QueueAttrs, ProviderError> {
        let name = news.name.clone().unwrap_or_else(|| cx.physical_name(MAX_QUEUE_NAME));
        // Observe: by the recorded id, else by name (an interrupted create recorded no id).
        let mut found = None;
        if let Some(prior) = &prior {
            found = self.by_id(&prior.attrs.id).await?;
        }
        if found.is_none() {
            found = self.by_name(&name).await?;
        }
        // Ensure it exists.
        let queue = match found {
            Some(queue) => queue,
            None => {
                match self.api.call(&Request::post("/queues", json!({ "queue_name": name }))).await
                {
                    Ok(created) => observed(&created).ok_or_else(|| {
                        ProviderError::new(format!("creating queue {name}: no queue_id"))
                    })?,
                    // An earlier attempt may have created it after all.
                    Err(e) => self.by_name(&name).await?.ok_or(e)?,
                }
            }
        };
        // Sync the settings it reports, however it was found: a run that stopped between the
        // create and this `PATCH` resumes with a queue found by name and still at the defaults.
        if let Some(body) = settings_patch(&news.settings, queue.settings.as_ref()) {
            self.api.call(&Request::patch(format!("/queues/{}", queue.attrs.id), body)).await?;
        }
        Ok(queue.attrs)
    }

    async fn delete(
        &self,
        cx: &Cx,
        props: &Queue,
        attrs: Option<&QueueAttrs>,
    ) -> Result<(), ProviderError> {
        let id = match attrs {
            Some(attrs) => attrs.id.clone(),
            None => {
                let name = props.name.clone().unwrap_or_else(|| cx.physical_name(MAX_QUEUE_NAME));
                match self.by_name(&name).await? {
                    Some(found) => found.attrs.id,
                    None => return Ok(()),
                }
            }
        };
        let mut attempt = 0;
        loop {
            match self.api.call(&Request::delete(format!("/queues/{id}"))).await {
                Ok(_) => return Ok(()),
                Err(e) if e.is_not_found() || e.has_code(11000) => return Ok(()),
                // A Worker that bound it was just deleted, and that takes a moment to settle.
                Err(e) if e.mentions("in use") && attempt < 6 => {
                    attempt += 1;
                    self.api.pause(Duration::from_secs(2)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
}

/// How a consumer takes messages; `None` means Cloudflare's default.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerSettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_wait_time_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_delay: Option<u32>,
}

/// A Worker consuming a queue. A queue takes one Worker consumer, and the script needs a
/// `queue` handler.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueueConsumer {
    /// The queue's id.
    pub queue: Input<String>,
    /// The script's name.
    pub script: Input<String>,
    #[serde(default)]
    pub settings: ConsumerSettings,
    /// Where messages go after `max_retries` (a queue name).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_letter_queue: Option<Input<String>>,
}

impl QueueConsumer {
    pub fn new(queue: &Handle<Queue>, script: &Handle<WorkerScript>) -> Self {
        Self {
            queue: queue.output("id"),
            script: script.output("name"),
            settings: ConsumerSettings::default(),
            dead_letter_queue: None,
        }
    }

    #[must_use]
    pub fn settings(mut self, settings: ConsumerSettings) -> Self {
        self.settings = settings;
        self
    }

    #[must_use]
    pub fn dead_letter_queue(mut self, queue: &Handle<Queue>) -> Self {
        self.dead_letter_queue = Some(queue.output("name"));
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueConsumerAttrs {
    pub id: String,
    pub queue_id: String,
    pub script: String,
}

impl Resource for QueueConsumer {
    const TYPE: &'static str = "Cloudflare.QueueConsumer";
    type Attrs = QueueConsumerAttrs;
}

/// Creates, updates and deletes [`QueueConsumer`]s.
#[derive(Clone, Debug)]
pub struct QueueConsumers {
    pub api: Api,
}

struct Found {
    id: String,
    script: Option<String>,
}

fn found_of(json: &Json) -> Option<Found> {
    if json.get("type").and_then(Json::as_str).is_some_and(|t| t != "worker") {
        return None;
    }
    Some(Found {
        id: json.get("consumer_id").and_then(Json::as_str)?.to_owned(),
        script: json
            .get("script_name")
            .or_else(|| json.get("script"))
            .and_then(Json::as_str)
            .map(str::to_owned),
    })
}

impl QueueConsumers {
    /// The queue's Worker consumer, if it has one.
    async fn existing(&self, queue_id: &str) -> Result<Option<Found>, ApiError> {
        match self.api.list(&Request::get(format!("/queues/{queue_id}/consumers"))).await {
            Ok(found) => Ok(found.iter().find_map(found_of)),
            Err(e) if e.is_not_found() || e.has_code(11000) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Wait until a deleted consumer is gone, so deleting its script next does not race it.
    async fn await_gone(&self, queue_id: &str, id: &str) -> Result<(), ApiError> {
        let request = Request::get(format!("/queues/{queue_id}/consumers/{id}"));
        for _ in 0..30 {
            match self.api.call(&request).await {
                Err(e) if e.is_not_found() || e.has_code(11000) => return Ok(()),
                Err(e) => return Err(e),
                Ok(_) => self.api.pause(Duration::from_secs(1)).await,
            }
        }
        Ok(())
    }
}

fn consumer_body(news: &QueueConsumer, script: &str) -> Result<Json, ProviderError> {
    let mut body = json!({ "script_name": script, "type": "worker", "settings": news.settings });
    if let Some(dlq) = &news.dead_letter_queue {
        set(&mut body, "dead_letter_queue", json!(dlq.get()?));
    }
    Ok(body)
}

impl Provider<QueueConsumer> for QueueConsumers {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "queue_id", "script"];

    fn diff(
        &self,
        news: &QueueConsumer,
        olds: &QueueConsumer,
        _attrs: Option<&QueueConsumerAttrs>,
    ) -> Diff {
        // Cloudflare cannot move a consumer to another queue or script, and a queue takes one
        // Worker consumer. A queue or script not known yet (it is being replaced) may well be a
        // different one: plan the replace that would need, deleting first.
        if news.queue.reference().is_some() || news.script.reference().is_some() {
            return Diff::Replace { delete_first: true };
        }
        if news.queue != olds.queue {
            // A different queue: the new consumer can exist alongside the old one.
            return Diff::Replace { delete_first: false };
        }
        if news.script != olds.script {
            return Diff::Replace { delete_first: true };
        }
        Diff::of(news, olds)
    }

    async fn reconcile(
        &self,
        _cx: &Cx,
        news: &QueueConsumer,
        prior: Option<Prior<'_, QueueConsumer>>,
    ) -> Result<QueueConsumerAttrs, ProviderError> {
        let queue_id = news.queue.get()?.clone();
        let script = news.script.get()?.clone();
        let base = format!("/queues/{queue_id}/consumers");
        let body = consumer_body(news, &script)?;
        let attrs = |id: String| QueueConsumerAttrs {
            id,
            queue_id: queue_id.clone(),
            script: script.clone(),
        };

        let existing = match prior.as_ref().filter(|p| p.attrs.queue_id == queue_id) {
            Some(prior) => {
                Some(Found { id: prior.attrs.id.clone(), script: Some(prior.attrs.script.clone()) })
            }
            None => self.existing(&queue_id).await?,
        };
        if let Some(found) = existing {
            if found.script.as_deref().is_some_and(|s| s != script) {
                return Err(ProviderError::new(format!(
                    "queue {queue_id} already has a Worker consumer ({}); a queue takes one",
                    found.script.unwrap_or_default()
                )));
            }
            match self.api.call(&Request::put(format!("{base}/{}", found.id), body.clone())).await {
                Ok(_) => return Ok(attrs(found.id)),
                // Gone since it was recorded: create it again below.
                Err(e) if e.is_not_found() => {}
                Err(e) => return Err(e.into()),
            }
        }
        let mut attempt = 0;
        loop {
            match self.api.call(&Request::post(base.clone(), body.clone())).await {
                Ok(created) => {
                    let found = found_of(&created).ok_or_else(|| {
                        ProviderError::new(format!(
                            "creating consumer on queue {queue_id}: no consumer_id"
                        ))
                    })?;
                    return Ok(attrs(found.id));
                }
                // The script's queue handler, or the queue, is not visible yet.
                Err(e) if (e.has_code(11001) || e.has_code(11000)) && attempt < 15 => {
                    attempt += 1;
                    self.api.pause(Duration::from_secs(2)).await;
                }
                // An earlier attempt may have created it after all.
                Err(e) => {
                    return match self.existing(&queue_id).await? {
                        Some(found) if found.script.as_deref() == Some(script.as_str()) => {
                            Ok(attrs(found.id))
                        }
                        _ => Err(e.into()),
                    };
                }
            }
        }
    }

    async fn delete(
        &self,
        _cx: &Cx,
        props: &QueueConsumer,
        attrs: Option<&QueueConsumerAttrs>,
    ) -> Result<(), ProviderError> {
        let (queue_id, id) = match attrs {
            Some(attrs) => (attrs.queue_id.clone(), attrs.id.clone()),
            None => {
                let queue_id = props.queue.get()?.clone();
                let script = props.script.get()?.clone();
                match self.existing(&queue_id).await? {
                    Some(found) if found.script.as_deref() == Some(script.as_str()) => {
                        (queue_id, found.id)
                    }
                    _ => return Ok(()),
                }
            }
        };
        match self.api.call(&Request::delete(format!("/queues/{queue_id}/consumers/{id}"))).await {
            Ok(_) => {}
            Err(e) if e.is_not_found() || e.has_code(11000) => return Ok(()),
            Err(e) => return Err(e.into()),
        }
        self.await_gone(&queue_id, &id).await?;
        Ok(())
    }
}
