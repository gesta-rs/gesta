//! Queues and their Worker consumers.

use std::time::Duration;

use crucible_iac::{
    Cx, Diff, Evidence, Handle, Input, Listed, Observed, Owner, Prior, Provider, ProviderError,
    Resource, Scope,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::api::{Api, ApiError, Request, set};
use crate::worker::{WorkerScript, tagged_scripts};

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

/// A queue as the account reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueAttrs {
    pub id: String,
    pub name: String,
    /// The settings it reports, the ones the props leave alone included.
    #[serde(default)]
    pub settings: QueueSettings,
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
/// The queue a get, list or create answer describes.
fn queue_attrs(json: &Json) -> Option<QueueAttrs> {
    Some(QueueAttrs {
        id: json.get("queue_id").and_then(Json::as_str)?.to_owned(),
        name: json.get("queue_name").and_then(Json::as_str)?.to_owned(),
        settings: json
            .get("settings")
            .and_then(|s| serde_json::from_value(s.clone()).ok())
            .unwrap_or_default(),
    })
}

/// The body that sets each setting `wanted` gives and `reported` lacks, if any.
fn settings_patch(wanted: &QueueSettings, reported: &QueueSettings) -> Option<Json> {
    let differs = |w: Option<u32>, r: Option<u32>| w.is_some() && w != r;
    let differs = differs(wanted.delivery_delay, reported.delivery_delay)
        || differs(wanted.message_retention_period, reported.message_retention_period);
    differs.then(|| json!({ "settings": wanted }))
}

impl Queues {
    async fn by_id(&self, id: &str) -> Result<Option<QueueAttrs>, ApiError> {
        match self.api.call(&Request::get(format!("/queues/{id}"))).await {
            Ok(found) => Ok(queue_attrs(&found)),
            Err(e) if e.is_not_found() || e.has_code(11000) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The list endpoint has no name filter, so this reads every page.
    async fn by_name(&self, name: &str) -> Result<Option<QueueAttrs>, ApiError> {
        let found = self.api.list(&Request::get("/queues")).await?;
        Ok(found.iter().filter_map(queue_attrs).find(|q| q.name == name))
    }

    /// Create the queue `name`. A create that fails may have succeeded (its answer lost), or met
    /// a queue someone else just made: either way the listing says which is there.
    async fn create(
        &self,
        cx: &Cx,
        news: &Queue,
        name: &str,
        what: &str,
    ) -> Result<QueueAttrs, ProviderError> {
        let error =
            match self.api.call(&Request::post("/queues", json!({ "queue_name": name }))).await {
                Ok(created) => {
                    return queue_attrs(&created).ok_or_else(|| {
                        ProviderError::new(format!("creating {what}: no queue_id"))
                    });
                }
                Err(error) => error,
            };
        let Some(found) = self.by_name(name).await? else { return Err(error.into()) };
        let owner = if error.may_have_taken_effect() || news.name.is_none() {
            Owner::Ours
        } else {
            Owner::Unmarked
        };
        cx.claim(what, &owner)?;
        Ok(found)
    }
}

impl Provider<Queue> for Queues {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "name"];

    /// Queues under a name of the stage's shape: queues keep no marker.
    async fn list(&self, scope: &Scope<'_>) -> Result<Vec<Listed<Queue>>, ProviderError> {
        let found = self.api.list(&Request::get("/queues")).await?;
        Ok(found
            .iter()
            .filter_map(queue_attrs)
            .filter(|q| scope.derived(&q.name))
            .map(|q| Listed::new(Queue::named(&q.name), q, Evidence::Name))
            .collect())
    }

    /// Found by its recorded id or by a name derived from its instance id, the queue is this
    /// stage's. One under a fixed name carries no marker, so without a record it is
    /// [`Owner::Unmarked`].
    async fn read(
        &self,
        cx: &Cx,
        props: &Queue,
        attrs: Option<&QueueAttrs>,
    ) -> Result<Observed<QueueAttrs>, ProviderError> {
        let derived = props.name.is_none();
        if attrs.is_none() && derived && cx.fresh() {
            return Ok(Observed::Gone);
        }
        if let Some(attrs) = attrs
            && let Some(found) = self.by_id(&attrs.id).await?
        {
            return Ok(Observed::Found { attrs: found, owner: Owner::Ours });
        }
        let name = props.name.clone().unwrap_or_else(|| cx.physical_name(MAX_QUEUE_NAME));
        let owner = if derived { Owner::Ours } else { Owner::Unmarked };
        Ok(match self.by_name(&name).await? {
            Some(attrs) => Observed::Found { attrs, owner },
            None => Observed::Gone,
        })
    }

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
        let what = format!("queue {name}");
        let recorded = prior.as_ref().map(|p| &p.attrs.settings);
        let mut queue = match self.read(cx, news, prior.as_ref().map(|p| p.attrs)).await? {
            Observed::Found { attrs, owner } => {
                cx.claim(&what, &owner)?;
                attrs
            }
            Observed::Gone => self.create(cx, news, &name, &what).await?,
        };
        // Sync the settings it reports, however it was found: a run that stopped between the
        // create and this `PATCH` resumes with a queue found by name and still at the defaults.
        // A setting the props leave alone keeps the value the last deploy recorded, so one
        // changed outside crucible is set back.
        let wanted = QueueSettings {
            delivery_delay: news
                .settings
                .delivery_delay
                .or(recorded.and_then(|r| r.delivery_delay)),
            message_retention_period: news
                .settings
                .message_retention_period
                .or(recorded.and_then(|r| r.message_retention_period)),
        };
        if let Some(body) = settings_patch(&wanted, &queue.settings) {
            self.api.call(&Request::patch(format!("/queues/{}", queue.id), body)).await?;
            queue.settings.delivery_delay = wanted.delivery_delay.or(queue.settings.delivery_delay);
            queue.settings.message_retention_period =
                wanted.message_retention_period.or(queue.settings.message_retention_period);
        }
        Ok(queue)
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
                    Some(found) => found.id,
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

/// A queue's Worker consumer as the account reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueConsumerAttrs {
    pub id: String,
    pub queue_id: String,
    pub script: String,
    #[serde(default)]
    pub settings: ConsumerSettings,
    /// The dead-letter queue's name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_letter_queue: Option<String>,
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

/// The Worker consumer a listing or an answer describes on `queue_id`.
fn consumer_attrs(queue_id: &str, json: &Json) -> Option<QueueConsumerAttrs> {
    if json.get("type").and_then(Json::as_str).is_some_and(|t| t != "worker") {
        return None;
    }
    let text = |key: &str| json.get(key).and_then(Json::as_str).filter(|s| !s.is_empty());
    Some(QueueConsumerAttrs {
        id: text("consumer_id")?.to_owned(),
        queue_id: queue_id.to_owned(),
        script: text("script_name").or_else(|| text("script")).unwrap_or_default().to_owned(),
        settings: json
            .get("settings")
            .and_then(|s| serde_json::from_value(s.clone()).ok())
            .unwrap_or_default(),
        dead_letter_queue: text("dead_letter_queue").map(str::to_owned),
    })
}

impl QueueConsumers {
    /// The queue's Worker consumers: none if the queue is gone.
    async fn listed(&self, queue_id: &str) -> Result<Vec<QueueConsumerAttrs>, ApiError> {
        match self.api.list(&Request::get(format!("/queues/{queue_id}/consumers"))).await {
            Ok(found) => Ok(found.iter().filter_map(|c| consumer_attrs(queue_id, c)).collect()),
            Err(e) if e.is_not_found() || e.has_code(11000) => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }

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
    /// Before the Worker it runs and the queue it drains.
    const NUKE_RANK: Option<u8> = Some(0);

    /// Consumers of the stage's queues (by name shape), and consumers whose script is one of
    /// the stage's Workers (by tags). The queue list carries each queue's consumers; a queue
    /// that leaves them out is asked.
    async fn list(&self, scope: &Scope<'_>) -> Result<Vec<Listed<QueueConsumer>>, ProviderError> {
        let scripts: Vec<String> = tagged_scripts(&self.api, scope)
            .await?
            .iter()
            .filter_map(|s| Some(s.get("id")?.as_str()?.to_owned()))
            .collect();
        let mut found = Vec::new();
        for queue in self.api.list(&Request::get("/queues")).await? {
            let Some(attrs) = queue_attrs(&queue) else { continue };
            let consumers = match queue.get("consumers").and_then(Json::as_array) {
                Some(listed) => {
                    listed.iter().filter_map(|c| consumer_attrs(&attrs.id, c)).collect()
                }
                None => self.listed(&attrs.id).await?,
            };
            for consumer in consumers {
                let evidence = if scripts.contains(&consumer.script) {
                    Evidence::Tags
                } else if scope.derived(&attrs.name) {
                    Evidence::Name
                } else {
                    continue;
                };
                let props = QueueConsumer {
                    queue: Input::Value(consumer.queue_id.clone()),
                    script: Input::Value(consumer.script.clone()),
                    settings: consumer.settings.clone(),
                    dead_letter_queue: consumer.dead_letter_queue.clone().map(Input::Value),
                };
                found.push(Listed::new(props, consumer, evidence));
            }
        }
        Ok(found)
    }

    /// The consumer by its recorded id, or the one that joins the queue to the script its props
    /// name: this stage's either way. A queue not known yet (it is being created) has none.
    async fn read(
        &self,
        _cx: &Cx,
        props: &QueueConsumer,
        attrs: Option<&QueueConsumerAttrs>,
    ) -> Result<Observed<QueueConsumerAttrs>, ProviderError> {
        let queue_id = match (attrs, props.queue.get()) {
            (Some(attrs), _) => attrs.queue_id.clone(),
            (None, Ok(queue_id)) => queue_id.clone(),
            (None, Err(_)) => return Ok(Observed::Gone),
        };
        let consumers = self.listed(&queue_id).await?;
        let by_id = attrs.and_then(|a| consumers.iter().find(|c| c.id == a.id));
        let joining = || {
            let script = props.script.get().ok()?;
            consumers.iter().find(|c| c.script == *script)
        };
        Ok(match by_id.or_else(joining) {
            Some(found) => Observed::Found { attrs: found.clone(), owner: Owner::Ours },
            None => Observed::Gone,
        })
    }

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
        cx: &Cx,
        news: &QueueConsumer,
        prior: Option<Prior<'_, QueueConsumer>>,
    ) -> Result<QueueConsumerAttrs, ProviderError> {
        let queue_id = news.queue.get()?.clone();
        let script = news.script.get()?.clone();
        let base = format!("/queues/{queue_id}/consumers");
        let body = consumer_body(news, &script)?;
        let answered = |answer: &Json| {
            consumer_attrs(&queue_id, answer).ok_or_else(|| {
                ProviderError::new(format!("the consumer on queue {queue_id}: no consumer_id"))
            })
        };

        let recorded = prior.as_ref().map(|p| p.attrs).filter(|a| a.queue_id == queue_id);
        if let Observed::Found { attrs, owner } = self.read(cx, news, recorded).await? {
            cx.claim(&format!("the consumer on queue {queue_id}"), &owner)?;
            match self.api.call(&Request::put(format!("{base}/{}", attrs.id), body.clone())).await {
                Ok(answer) => return answered(&answer),
                // Gone since it was read: create it again below.
                Err(e) if e.is_not_found() => {}
                Err(e) => return Err(e.into()),
            }
        }
        let mut attempt = 0;
        loop {
            match self.api.call(&Request::post(base.clone(), body.clone())).await {
                Ok(created) => return answered(&created),
                // The script's queue handler, or the queue, is not visible yet.
                Err(e) if (e.has_code(11001) || e.has_code(11000)) && attempt < 15 => {
                    attempt += 1;
                    self.api.pause(Duration::from_secs(2)).await;
                }
                // An earlier attempt may have created it after all; or the queue has another
                // Worker's consumer, and takes only one.
                Err(e) => {
                    let consumers = self.listed(&queue_id).await?;
                    if let Some(found) = consumers.iter().find(|c| c.script == script) {
                        return Ok(found.clone());
                    }
                    return Err(match consumers.first() {
                        Some(other) => ProviderError::new(format!(
                            "queue {queue_id} already has a Worker consumer ({}); a queue takes one",
                            other.script
                        )),
                        None => e.into(),
                    });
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
                match self.listed(&queue_id).await?.into_iter().find(|c| c.script == script) {
                    Some(found) => (queue_id, found.id),
                    None => return Ok(()),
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
