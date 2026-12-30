//! A fake Cloudflare account behind the [`Transport`] seam, with the rules the providers rely on
//! (seen on the real API, or documented by Alchemy's providers):
//!
//! - names are unique per account (D1, queues); a queue takes one Worker consumer;
//! - a new queue has Cloudflare's default settings unless its create sets some; every answer that
//!   describes a queue (get, list, create, edit) reports them, and an edit changes only those it
//!   sends;
//! - an upload must bind D1 databases and queues that exist; its `exports` map follows
//!   [`exports`]' rules, and each Durable Object binding names a class its script (or the script
//!   in `script_name`) owns once the map is applied;
//! - secrets an upload leaves out are kept until deleted; a script's settings report its bindings
//!   (secrets by name only, D1 databases by `id`, Durable Object namespaces with their
//!   `namespace_id`), compatibility date and flags, tags and observability, and the script list
//!   its etag, which every upload changes;
//! - a script with a queue consumer cannot be deleted (10064), nor can a queue or database
//!   something still uses;
//! - a database's `/query` runs migrations: it records each in `d1_migrations` and refuses to
//!   record one twice (the SQL itself is not run);
//! - an account has at most one Secrets Store, deleted only when it holds no secrets; secret names
//!   are unique in a store, at most 100 secrets per account; values are written and never read
//!   back; a created or edited secret is `pending` until it has been read once, and an upload
//!   binding a secret that is not `active` is refused;
//! - a database's `d1_migrations` cannot be read before something creates it;
//! - KV titles are unique per account (10014), present and at most 512 characters (10019,
//!   10010); a rename keeps the id and the keys and answers nothing; an unknown id is 10013; an
//!   upload binding an unknown namespace is refused (10041);
//! - zones are reached outside the account's path, and a listing holds only the account's zones;
//! - a route's pattern includes its zone's name and breaks no wildcard rule (10022), is unique in
//!   its zone (10020), and names a script that exists (10019); `PUT` replaces both fields; an
//!   unknown id is 10009 to a write and 10007 to a read;
//! - a custom domain's hostname is in a zone of the account and has no DNS record of its own
//!   (100117); a hostname takes one Worker (100116 unless `override_existing_origin`), which
//!   exists (10007); attaching makes the hostname's DNS record, detaching removes it; an attach
//!   of the same hostname and Worker answers the same id, and so does a move; an unknown id is
//!   100114.
//!
//! As the account does (M24, live): a namespace is deleted while a Worker binds it, and a
//! deleted Worker takes its routes and its custom domains with it.
//!
//! Tests change it out-of-band through its fields, as someone with the dashboard would.
//!
//! Faults can be injected at any request: before it takes effect, or after (the answer is lost).
#![allow(dead_code)]

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use gesta_iac::seal::{Key, StateKey};
use gesta_iac::{
    Drift, Engine, Error, Lock, MemoryStore, Plan, PlanOptions, Report, Stack, StageId, StateStore,
    StoreError,
};

pub mod exports;
pub mod script;
// Not every suite uses the shared script.
use futures_util::future::LocalBoxFuture;
use gesta_iac_cloudflare::{
    Api, Base, Body, Method, Request, Response, Retry, Transport, providers,
};
#[allow(unused_imports)]
pub use script::*;
use serde_json::{Value as Json, json};

pub use exports::{Namespace, Namespaces};

/// A Worker: what the Workers API holds of it (`id`, `tags`, `observability`, `workers_dev`), and
/// the version it serves. One made by `POST /workers/workers` has no version yet.
#[derive(Clone, Debug, PartialEq)]
pub struct Script {
    /// The Worker's id: a new one each time a Worker is made under the name.
    pub id: String,
    /// The id of the version it serves, and how many versions it has had.
    pub version: Option<String>,
    pub number: u64,
    pub main: String,
    pub modules: BTreeMap<String, String>,
    pub bindings: Vec<Json>,
    /// The last upload's `exports` map, or `null`.
    pub exports: Json,
    pub secrets: BTreeSet<String>,
    pub workers_dev: bool,
    /// Whether each version has a preview URL on workers.dev.
    pub previews: bool,
    pub tags: Vec<String>,
    pub compatibility_date: String,
    pub compatibility_flags: Vec<String>,
    pub observability: bool,
    /// Worker-level observability fields other than `enabled`.
    pub observability_fields: Json,
    pub etag: String,
}

impl Script {
    /// An unmarked Worker already exporting traces to an account destination.
    pub fn exporting() -> Self {
        let mut worker = Self::outside(&[]);
        worker.observability_fields = json!({
            "logs": {"enabled": false},
            "traces": {"enabled": true, "destinations": ["outside-sink"], "head_sampling_rate": 0.25, "persist": false}
        });
        worker
    }

    /// A script uploaded outside gesta: one module, no bindings, tagged with `tags`.
    pub fn outside(tags: &[&str]) -> Self {
        Self {
            id: "worker-outside".into(),
            version: Some("version-outside".into()),
            number: 1,
            main: "index.js".into(),
            modules: BTreeMap::from([("index.js".into(), "export default {}".into())]),
            bindings: Vec::new(),
            exports: Json::Null,
            secrets: BTreeSet::new(),
            workers_dev: false,
            previews: false,
            tags: tags.iter().map(|t| (*t).to_owned()).collect(),
            compatibility_date: "2025-01-01".into(),
            compatibility_flags: Vec::new(),
            observability: true,
            observability_fields: json!({}),
            etag: "etag-outside".into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Queue {
    pub name: String,
    pub settings: Json,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Consumer {
    pub queue: String,
    pub script: String,
    pub settings: Json,
}

/// A secret in the account's Secrets Store.
#[derive(Clone, Debug, PartialEq)]
pub struct StoreSecret {
    pub store: String,
    pub name: String,
    pub value: String,
    pub scopes: Vec<String>,
    pub status: &'static str,
    pub comment: String,
}

/// A Hyperdrive config: its name, its origin as sent (the password included, which the API
/// never returns) and its caching as Cloudflare holds it.
#[derive(Clone, Debug, PartialEq)]
pub struct HyperdriveConfig {
    pub name: String,
    pub origin: Json,
    pub caching: Json,
}

/// A Postgres database the fake's Hyperdrive reaches, with the only credentials it accepts.
#[derive(Clone, Debug, PartialEq)]
pub struct PgOrigin {
    pub user: String,
    pub password: String,
    pub database: String,
}

/// A KV namespace: its title and its keys. A new one holds two keys, as if a Worker had written
/// to it.
#[derive(Clone, Debug, PartialEq)]
pub struct KvNamespace {
    pub title: String,
    pub keys: BTreeSet<String>,
}

/// A zone: its name, and the account it belongs to.
#[derive(Clone, Debug, PartialEq)]
pub struct Zone {
    pub name: String,
    pub account: &'static str,
}

/// The fake's account, as zones name it.
pub const ACCOUNT: &str = "acct";

/// Zone id → zone. The account has three (so a listing takes two pages), one under another;
/// a fourth belongs to another account, and nothing here may reach it.
#[derive(Debug)]
pub struct Zones(pub BTreeMap<String, Zone>);

impl Default for Zones {
    fn default() -> Self {
        let zone =
            |id: &str, name: &str, account| (id.to_owned(), Zone { name: name.into(), account });
        Self(BTreeMap::from([
            zone("zone-com", "example.com", ACCOUNT),
            zone("zone-eu", "eu.example.com", ACCOUNT),
            zone("zone-org", "example.org", ACCOUNT),
            zone("zone-net", "elsewhere.net", "another"),
        ]))
    }
}

/// A route: a pattern in a zone, and the script it sends requests to (none: Workers are off
/// for the pattern).
#[derive(Clone, Debug, PartialEq)]
pub struct Route {
    pub zone: String,
    pub pattern: String,
    pub script: Option<String>,
}

/// A custom domain: a hostname in a zone, served by a Worker.
#[derive(Clone, Debug, PartialEq)]
pub struct Domain {
    pub zone: String,
    pub hostname: String,
    pub service: String,
}

/// Something done to the account just before a request, as if someone got in between a
/// provider's read and its write.
#[derive(Default)]
pub struct Interference(RefCell<Option<Planned>>);

/// A request's prefix, and what happens to the account just before the next request with it.
type Planned = (String, Box<dyn FnOnce(&Cloudflare)>);

impl std::fmt::Debug for Interference {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.borrow().is_some() { "Interference(armed)" } else { "Interference" })
    }
}

/// The real account's limit while Secrets Store is in beta.
pub const MAX_STORE_SECRETS: usize = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum When {
    Before,
    After,
}

#[derive(Debug, Default)]
pub struct Cloudflare {
    pub scripts: RefCell<BTreeMap<String, Script>>,
    /// Simulate a Worker response without evidence of the capture settings.
    pub omit_observability: Cell<bool>,
    /// Count replacements even when the submitted values happen to match.
    pub observability_patches: Cell<usize>,
    /// Durable Object namespaces, and transfers pending and committed.
    pub namespaces: RefCell<Namespaces>,
    /// id → (name, location hint)
    pub databases: RefCell<BTreeMap<String, (String, Option<String>)>>,
    pub queues: RefCell<BTreeMap<String, Queue>>,
    pub consumers: RefCell<BTreeMap<String, Consumer>>,
    /// database id → names recorded in its `d1_migrations`, in order
    pub migrations: RefCell<BTreeMap<String, Vec<String>>>,
    /// R2 bucket name → its object keys. A new bucket holds three objects, as if a Worker had
    /// written to it, so deleting it takes `force_destroy`.
    pub buckets: RefCell<BTreeMap<String, BTreeSet<String>>>,
    /// R2 bucket name → the location it was placed in (`WNAM` unless its create hinted another).
    pub bucket_locations: RefCell<BTreeMap<String, String>>,
    /// Databases whose `d1_migrations` table exists.
    pub migration_tables: RefCell<BTreeSet<String>>,
    /// Bucket deletes that find an object a late writer just put there (an archiving alarm
    /// outliving its Worker), counting down.
    pub late_writes: Cell<u32>,
    /// Secrets Store id → name (one per account).
    pub stores: RefCell<BTreeMap<String, String>>,
    /// Secret id → secret.
    pub store_secrets: RefCell<BTreeMap<String, StoreSecret>>,
    /// Hyperdrive config id → config.
    pub hyperdrives: RefCell<BTreeMap<String, HyperdriveConfig>>,
    /// Hosts whose credentials the fake checks when a config is made or updated. Any other host
    /// takes any credentials, except one ending `.invalid`, which does not resolve.
    pub pg_origins: RefCell<BTreeMap<String, PgOrigin>>,
    /// KV namespace id → namespace.
    pub kv: RefCell<BTreeMap<String, KvNamespace>>,
    /// Uploads binding a KV namespace that are refused (10041) as if a namespace just made
    /// were not visible yet, counting down.
    pub kv_lag: Cell<u32>,
    /// Deletes of a Worker that are refused (10064) as if a queue consumer just removed were
    /// still detaching, counting down.
    pub detaching: Cell<u32>,
    pub zones: RefCell<Zones>,
    /// Route id → route.
    pub routes: RefCell<BTreeMap<String, Route>>,
    /// Custom domain id → domain.
    pub domains: RefCell<BTreeMap<String, Domain>>,
    /// Hostname → what made its DNS record: `custom domain`, or whoever a test says.
    pub dns: RefCell<BTreeMap<String, String>>,
    /// Attaches of a free hostname that are refused (100116) as if a detach had not settled,
    /// counting down.
    pub detach_lag: Cell<u32>,
    /// Writes naming a script that are refused as if a Worker just uploaded were not visible
    /// yet (10019 for a route, 10007 for a custom domain), counting down.
    pub script_lag: Cell<u32>,
    interference: Interference,
    next_id: Cell<u32>,
    /// Requests received, in order: `"PUT /workers/scripts/x"`.
    pub requests: RefCell<Vec<String>>,
    /// Fail the request with this index (0-based, counting every request).
    fault: Cell<Option<(usize, When)>>,
    /// A fault for the next request whose line starts with this.
    fault_on: RefCell<Option<(String, When)>>,
    /// Answer the next this-many requests with 429.
    pub throttle: Cell<u32>,
    pub slept: RefCell<Vec<Duration>>,
}

/// A refused request: its status, and the envelope's one error (with `meta`, if any).
#[derive(Debug)]
pub struct Refusal {
    status: u16,
    code: u32,
    message: String,
    meta: Option<Json>,
}

fn refusal(status: u16, code: u32, message: impl Into<String>) -> Refusal {
    Refusal { status, code, message: message.into(), meta: None }
}

type Answer = Result<Json, Refusal>;

fn not_found(code: u32, what: &str) -> Answer {
    Err(refusal(404, code, format!("{what} not found")))
}

fn bad(code: u32, message: impl Into<String>) -> Answer {
    Err(refusal(400, code, message.into()))
}

/// A name without the 8-character instance suffix gesta adds.
pub fn base(name: &str) -> String {
    match name.rsplit_once('-') {
        Some((head, suffix)) if suffix.len() == 8 => head.to_owned(),
        _ => name.to_owned(),
    }
}

impl Cloudflare {
    pub fn fail(&self, request: usize, when: When) {
        self.fault.set(Some((request, when)));
    }

    /// Fail the next request whose line (`"POST /workers/workers/x/versions"`) starts with
    /// `request`.
    pub fn fail_on(&self, request: &str, when: When) {
        *self.fault_on.borrow_mut() = Some((request.to_owned(), when));
    }

    pub fn calm(&self) {
        self.fault.set(None);
        *self.fault_on.borrow_mut() = None;
    }

    pub fn request_count(&self) -> usize {
        self.requests.borrow().len()
    }

    fn id(&self, prefix: &str) -> String {
        self.next_id.set(self.next_id.get() + 1);
        format!("{prefix}-{}", self.next_id.get())
    }

    /// The full name of the script whose name without its instance suffix is `base`.
    pub fn script_named(&self, base_name: &str) -> String {
        self.scripts.borrow().keys().find(|n| base(n) == base_name).cloned().unwrap()
    }

    /// The id of the database whose name without its instance suffix is `base`.
    pub fn database_named(&self, base_name: &str) -> String {
        let databases = self.databases.borrow();
        databases.iter().find(|(_, (n, _))| base(n) == base_name).map(|(id, _)| id.clone()).unwrap()
    }

    /// The id of the queue whose name without its instance suffix is `base`.
    pub fn queue_named(&self, base_name: &str) -> String {
        let queues = self.queues.borrow();
        queues.iter().find(|(_, q)| base(&q.name) == base_name).map(|(id, _)| id.clone()).unwrap()
    }

    /// The full name of the bucket whose name without its instance suffix is `base`.
    pub fn bucket_named(&self, base_name: &str) -> String {
        self.buckets.borrow().keys().find(|n| base(n) == base_name).cloned().unwrap()
    }

    /// The id of the store secret whose name without its instance suffix is `base`.
    pub fn secret_named(&self, base_name: &str) -> String {
        let secrets = self.store_secrets.borrow();
        secrets.iter().find(|(_, s)| base(&s.name) == base_name).map(|(id, _)| id.clone()).unwrap()
    }

    /// The classes `script` owns a Durable Object namespace for.
    pub fn classes_of(&self, script: &str) -> BTreeSet<String> {
        self.namespaces.borrow().classes_of(script)
    }

    /// The id of the namespace `script` owns for `class`.
    pub fn namespace_of(&self, script: &str, class: &str) -> Option<String> {
        self.namespaces.borrow().owned(script, class)
    }

    /// A SQLite namespace for `class`, owned by `script`, made outside gesta. Its id.
    pub fn add_namespace(&self, script: &str, class: &str) -> String {
        let id = self.id("ns");
        let born = format!("{script}.{class}");
        let namespace =
            Namespace { script: script.into(), class: class.into(), sqlite: true, born };
        self.namespaces.borrow_mut().all.insert(id.clone(), namespace);
        id
    }

    /// The id of the Hyperdrive config whose name without its instance suffix is `base`.
    pub fn hyperdrive_named(&self, base_name: &str) -> String {
        let configs = self.hyperdrives.borrow();
        configs.iter().find(|(_, c)| base(&c.name) == base_name).map(|(id, _)| id.clone()).unwrap()
    }

    /// A Postgres database at `host` that accepts only these credentials.
    pub fn add_pg_origin(&self, host: &str, user: &str, password: &str, database: &str) {
        self.pg_origins.borrow_mut().insert(
            host.into(),
            PgOrigin { user: user.into(), password: password.into(), database: database.into() },
        );
    }

    /// What Hyperdrive's test connection to `origin` answers: one of its documented codes.
    fn connect(&self, origin: &Json) -> Result<(), Refusal> {
        let text = |key: &str| origin[key].as_str().unwrap_or_default().to_owned();
        let host = text("host");
        if host.ends_with(".invalid") {
            return Err(refusal(400, 2008, "Bad hostname"));
        }
        let Some(known) = self.pg_origins.borrow().get(&host).cloned() else { return Ok(()) };
        if text("user") != known.user || text("password") != known.password {
            return Err(refusal(400, 2013, "Invalid database credentials"));
        }
        if text("database") != known.database {
            return Err(refusal(400, 2014, "The specified database name does not exist"));
        }
        Ok(())
    }

    /// A bucket made outside gesta, holding no objects.
    pub fn add_bucket(&self, name: &str) {
        self.buckets.borrow_mut().insert(name.into(), BTreeSet::new());
        self.bucket_locations.borrow_mut().insert(name.into(), "ENAM".into());
    }

    /// A database made outside gesta. Its id.
    pub fn add_database(&self, name: &str) -> String {
        let id = self.id("d1");
        self.databases.borrow_mut().insert(id.clone(), (name.into(), None));
        id
    }

    /// A queue made outside gesta, with Cloudflare's default settings. Its id.
    pub fn add_queue(&self, name: &str) -> String {
        let id = self.id("q");
        let settings = json!({
            "delivery_delay": 0,
            "delivery_paused": false,
            "message_retention_period": 345_600,
        });
        self.queues.borrow_mut().insert(id.clone(), Queue { name: name.into(), settings });
        id
    }

    /// The account's Secrets Store, made outside gesta. Its id.
    pub fn add_store(&self, name: &str) -> String {
        let id = self.id("store");
        self.stores.borrow_mut().insert(id.clone(), name.into());
        id
    }

    /// An active secret in `store`, made outside gesta with `comment`. Its id.
    pub fn add_secret(&self, store: &str, name: &str, comment: &str) -> String {
        let id = self.id("secret");
        self.store_secrets.borrow_mut().insert(
            id.clone(),
            StoreSecret {
                store: store.into(),
                name: name.into(),
                value: "theirs".into(),
                scopes: vec!["workers".into()],
                status: "active",
                comment: comment.into(),
            },
        );
        id
    }

    /// Run `act` on the account just before the next request whose line (`"PUT /workers/…"`)
    /// starts with `request`.
    pub fn before(&self, request: &str, act: impl FnOnce(&Cloudflare) + 'static) {
        *self.interference.0.borrow_mut() = Some((request.to_owned(), Box::new(act)));
    }

    fn interfere(&self, line: &str) {
        let armed =
            self.interference.0.borrow().as_ref().is_some_and(|(at, _)| line.starts_with(at));
        if armed && let Some((_, act)) = self.interference.0.borrow_mut().take() {
            act(self);
        }
    }

    /// Delete Worker `name` as the dashboard would: its routes and its hostnames go with it.
    pub fn delete_script(&self, name: &str) {
        let request = Request::delete(format!("/workers/scripts/{name}"));
        assert!(self.handle(&request).is_ok(), "no Worker {name} to delete");
    }

    /// The id of the KV namespace whose title without its instance suffix is `base`.
    pub fn kv_named(&self, base_name: &str) -> String {
        let kv = self.kv.borrow();
        kv.iter().find(|(_, n)| base(&n.title) == base_name).map(|(id, _)| id.clone()).unwrap()
    }

    /// A KV namespace made outside gesta, holding one key. Its id.
    pub fn add_kv(&self, title: &str) -> String {
        let id = self.id("kv");
        let namespace =
            KvNamespace { title: title.into(), keys: BTreeSet::from(["theirs".into()]) };
        self.kv.borrow_mut().insert(id.clone(), namespace);
        id
    }

    /// The id of the account's zone `name`.
    pub fn zone_id(&self, name: &str) -> String {
        let zones = self.zones.borrow();
        zones.0.iter().find(|(_, z)| z.name == name).map(|(id, _)| id.clone()).unwrap()
    }

    /// A route made outside gesta in the zone `zone`. Its id.
    pub fn add_route(&self, zone: &str, pattern: &str, script: Option<&str>) -> String {
        let id = self.id("route");
        let route = Route {
            zone: self.zone_id(zone),
            pattern: pattern.into(),
            script: script.map(str::to_owned),
        };
        self.routes.borrow_mut().insert(id.clone(), route);
        id
    }

    /// The id of the route under `pattern`, in whichever zone.
    pub fn route_at(&self, pattern: &str) -> Option<String> {
        let routes = self.routes.borrow();
        routes.iter().find(|(_, r)| r.pattern == pattern).map(|(id, _)| id.clone())
    }

    /// A custom domain attached outside gesta, with its DNS record. Its id.
    pub fn add_domain(&self, hostname: &str, service: &str) -> String {
        let id = self.id("domain");
        let zone = self.zone_holding(hostname).unwrap();
        let domain = Domain { zone, hostname: hostname.into(), service: service.into() };
        self.domains.borrow_mut().insert(id.clone(), domain);
        self.dns.borrow_mut().insert(hostname.into(), "custom domain".into());
        id
    }

    /// The id of the custom domain at `hostname`.
    pub fn domain_at(&self, hostname: &str) -> Option<String> {
        let domains = self.domains.borrow();
        domains.iter().find(|(_, d)| d.hostname == hostname).map(|(id, _)| id.clone())
    }

    /// The id of the account's zone `host` is in: the longest whose name it is or ends with at
    /// a dot.
    fn zone_holding(&self, host: &str) -> Option<String> {
        let zones = self.zones.borrow();
        zones
            .0
            .iter()
            .filter(|(_, z)| z.account == ACCOUNT)
            .filter(|(_, z)| host == z.name || host.ends_with(&format!(".{}", z.name)))
            .max_by_key(|(_, z)| z.name.len())
            .map(|(id, _)| id.clone())
    }

    /// The account's contents with ids and instance suffixes left out: equal for two runs that
    /// built the same infrastructure.
    pub fn shape(&self) -> Vec<String> {
        let databases = self.databases.borrow();
        let queues = self.queues.borrow();
        let mut shape = Vec::new();
        for (name, script) in self.scripts.borrow().iter() {
            let bindings: Vec<String> = script
                .bindings
                .iter()
                .map(|b| {
                    let name = b["name"].as_str().unwrap_or_default();
                    match b["type"].as_str().unwrap_or_default() {
                        "d1" => {
                            let id = b["database_id"].as_str().unwrap_or_default();
                            format!(
                                "{name}->d1 {}",
                                databases.get(id).map_or("?".into(), |d| base(&d.0))
                            )
                        }
                        "queue" => format!(
                            "{name}->queue {}",
                            base(b["queue_name"].as_str().unwrap_or_default())
                        ),
                        "r2_bucket" => format!(
                            "{name}->r2 {}",
                            base(b["bucket_name"].as_str().unwrap_or_default())
                        ),
                        "durable_object_namespace" => {
                            let class = b["class_name"].as_str().unwrap_or_default();
                            match b["script_name"].as_str() {
                                Some(host) => format!("{name}->do {}.{class}", base(host)),
                                None => format!("{name}->do {class}"),
                            }
                        }
                        "plain_text" => {
                            format!("{name}={}", b["text"].as_str().unwrap_or_default())
                        }
                        "secrets_store_secret" => format!(
                            "{name}->store-secret {}",
                            base(b["secret_name"].as_str().unwrap_or_default())
                        ),
                        "hyperdrive" => {
                            let id = b["id"].as_str().unwrap_or_default();
                            let configs = self.hyperdrives.borrow();
                            format!(
                                "{name}->hyperdrive {}",
                                configs.get(id).map_or("?".into(), |c| base(&c.name))
                            )
                        }
                        "kv_namespace" => {
                            let id = b["namespace_id"].as_str().unwrap_or_default();
                            let kv = self.kv.borrow();
                            format!(
                                "{name}->kv {}",
                                kv.get(id).map_or("?".into(), |n| base(&n.title))
                            )
                        }
                        other => format!("{name}:{other}"),
                    }
                })
                .collect();
            let main = script.modules.get(&script.main).map_or(0, String::len);
            // Instance ids depend on how many plans a run took, so the instance tag is left out.
            let tags: Vec<&str> = script
                .tags
                .iter()
                .map(String::as_str)
                .filter(|t| !t.starts_with("gesta:instance:"))
                .collect();
            shape.push(format!(
                "script {} main={main}b classes={:?} bindings={bindings:?} secrets={:?} workers_dev={} \
                 tags={tags:?}",
                base(name),
                self.classes_of(name),
                script.secrets,
                script.workers_dev
            ));
        }
        // A namespace by where it is and what it was made as: equal ids are not (runs order
        // their requests differently), but a rename or transfer that kept the data shows.
        let namespaces = self.namespaces.borrow();
        for namespace in namespaces.all.values() {
            let (born_script, born_class) =
                namespace.born.rsplit_once('.').unwrap_or((&namespace.born, ""));
            shape.push(format!(
                "namespace {}.{} sqlite={} born {}.{born_class}",
                base(&namespace.script),
                namespace.class,
                namespace.sqlite,
                base(born_script)
            ));
        }
        for ((target, class), source) in &namespaces.pending {
            shape.push(format!("pending {}.{class} <- {}", base(target), base(source)));
        }
        let migrations = self.migrations.borrow();
        for (id, (name, hint)) in databases.iter() {
            let applied = migrations.get(id).cloned().unwrap_or_default();
            shape.push(format!("d1 {} hint={hint:?} migrations={applied:?}", base(name)));
        }
        for queue in queues.values() {
            shape.push(format!("queue {} {}", base(&queue.name), queue.settings));
        }
        for (name, objects) in self.buckets.borrow().iter() {
            shape.push(format!("r2 {} objects={}", base(name), objects.len()));
        }
        let stores = self.stores.borrow();
        for name in stores.values() {
            shape.push(format!("store {}", base(name)));
        }
        for secret in self.store_secrets.borrow().values() {
            let store = stores.get(&secret.store).map_or("?".into(), |name| base(name));
            shape.push(format!(
                "store-secret {} in {store} scopes={:?} value={} comment={:?}",
                base(&secret.name),
                secret.scopes,
                secret.value,
                secret.comment
            ));
        }
        for config in self.hyperdrives.borrow().values() {
            shape.push(format!(
                "hyperdrive {} origin={} caching={}",
                base(&config.name),
                config.origin,
                config.caching
            ));
        }
        for consumer in self.consumers.borrow().values() {
            let queue = queues.get(&consumer.queue).map_or("?".into(), |q| base(&q.name));
            shape.push(format!(
                "consumer {queue} <- {} {}",
                base(&consumer.script),
                consumer.settings
            ));
        }
        for namespace in self.kv.borrow().values() {
            shape.push(format!("kv {} keys={}", base(&namespace.title), namespace.keys.len()));
        }
        let zones = self.zones.borrow();
        let zone = |id: &str| zones.0.get(id).map_or("?".to_owned(), |z| z.name.clone());
        for route in self.routes.borrow().values() {
            let script = route.script.as_deref().map_or("nothing".into(), base);
            shape.push(format!("route {} in {} -> {script}", route.pattern, zone(&route.zone)));
        }
        for domain in self.domains.borrow().values() {
            shape.push(format!(
                "domain {} in {} -> {}",
                domain.hostname,
                zone(&domain.zone),
                base(&domain.service)
            ));
        }
        for (hostname, made_by) in self.dns.borrow().iter() {
            shape.push(format!("dns {hostname} ({made_by})"));
        }
        shape.sort();
        shape
    }

    fn handle(&self, request: &Request) -> Answer {
        let segments: Vec<&str> = request.path.trim_start_matches('/').split('/').collect();
        let body = match &request.body {
            Body::Json(json) => json.clone(),
            _ => Json::Null,
        };
        // Zones are not under an account: a request for one that is sent under the account's
        // path (or the other way round) reaches nothing.
        if (segments.first() == Some(&"zones")) != (request.base == Base::Zones) {
            return Err(refusal(404, 7003, format!("could not route to {}", request.path)));
        }
        match (request.method, segments.as_slice()) {
            (Method::Get, ["workers", "subdomain"]) => Ok(json!({ "subdomain": "acme" })),
            (Method::Get, ["workers", "scripts"]) => Ok(Json::Array(
                self.scripts
                    .borrow()
                    .iter()
                    .map(|(name, s)| {
                        json!({ "id": name, "etag": s.etag, "tag": format!("tag-{name}"), "tags": s.tags })
                    })
                    .collect(),
            )),
            (Method::Get, ["workers", "durable_objects", "namespaces"]) => Ok(Json::Array(
                self.namespaces
                    .borrow()
                    .all
                    .iter()
                    .map(|(id, n)| {
                        json!({ "id": id, "name": format!("{}_{}", n.script, n.class),
                                "script": n.script, "class": n.class, "use_sqlite": n.sqlite })
                    })
                    .collect(),
            )),
            (Method::Get, ["workers", "scripts", name, "settings"]) => {
                match self.scripts.borrow().get(*name) {
                    Some(script) => Ok(settings_json(name, script, &self.namespaces.borrow())),
                    None => not_found(10007, "script"),
                }
            }
            (Method::Get, ["workers", "scripts", name, "subdomain"]) => {
                match self.scripts.borrow().get(*name) {
                    Some(script) => {
                        Ok(json!({ "enabled": script.workers_dev, "previews_enabled": false }))
                    }
                    None => not_found(10007, "script"),
                }
            }
            (Method::Put, ["workers", "scripts", name]) => self.upload(name, request),
            (Method::Delete, ["workers", "scripts", name]) => self.delete_worker(name),
            (Method::Get, ["workers", "scripts", name, "deployments"]) => {
                match self.scripts.borrow().get(*name) {
                    Some(script) => Ok(json!({ "deployments": deployments_json(script) })),
                    None => not_found(10007, "script"),
                }
            }
            (Method::Get, ["workers", "workers"]) => Ok(Json::Array(
                self.scripts.borrow().iter().map(|(name, s)| self.worker_json(name, s)).collect(),
            )),
            (Method::Post, ["workers", "workers"]) => {
                let name = body["name"].as_str().unwrap_or_default().to_owned();
                if name.is_empty() {
                    return bad(10021, "a Worker needs a name");
                }
                if self.scripts.borrow().contains_key(&name) {
                    // (M24.1, live: 409.)
                    return Err(refusal(409, 10040, "a Worker with this name already exists"));
                }
                let mut script = Script {
                    id: format!("worker-{}", self.request_count()),
                    version: None,
                    number: 0,
                    main: String::new(),
                    modules: BTreeMap::new(),
                    bindings: Vec::new(),
                    exports: Json::Null,
                    secrets: BTreeSet::new(),
                    workers_dev: false,
                    previews: false,
                    tags: Vec::new(),
                    compatibility_date: String::new(),
                    compatibility_flags: Vec::new(),
                    observability: true,
                    observability_fields: json!({}),
                    etag: format!("etag-{}", self.request_count()),
                };
                patch_worker(&mut script, &body);
                let answer = self.worker_json(&name, &script);
                self.scripts.borrow_mut().insert(name, script);
                Ok(answer)
            }
            (Method::Get, ["workers", "workers", key]) => {
                match self.worker_named(key).and_then(|n| {
                    self.scripts.borrow().get(&n).map(|script| self.worker_json(&n, script))
                }) {
                    Some(worker) => Ok(worker),
                    None => not_found(10007, "Worker"),
                }
            }
            // A merge: what the body leaves out stays (M24.1, live).
            (Method::Patch, ["workers", "workers", key]) => {
                let Some(name) = self.worker_named(key) else {
                    return not_found(10007, "Worker");
                };
                let mut scripts = self.scripts.borrow_mut();
                let Some(script) = scripts.get_mut(&name) else {
                    return not_found(10007, "Worker");
                };
                if body.get("observability").is_some() {
                    self.observability_patches.update(|count| count + 1);
                }
                patch_worker(script, &body);
                Ok(self.worker_json(&name, script))
            }
            (Method::Delete, ["workers", "workers", key]) => match self.worker_named(key) {
                Some(name) => self.delete_worker(&name),
                None => not_found(10007, "Worker"),
            },
            (Method::Post, ["workers", "workers", key, "versions"]) => {
                let Some(name) = self.worker_named(key) else {
                    return not_found(10007, "Worker");
                };
                self.version(&name, request, &body)
            }
            (Method::Get, ["workers", "workers", key, "versions", version]) => {
                let Some(name) = self.worker_named(key) else {
                    return not_found(10007, "Worker");
                };
                let scripts = self.scripts.borrow();
                // Only the version it serves is kept.
                match scripts.get(&name).filter(|s| {
                    s.version.as_deref().is_some_and(|v| v == *version || *version == "latest")
                }) {
                    Some(script) => Ok(version_json(&name, script, &self.namespaces.borrow())),
                    // (M24.1, live: a Worker with no version answers 10222 for its latest.)
                    None if *version == "latest" && scripts.contains_key(&name) => {
                        not_found(10222, "version")
                    }
                    None => not_found(10007, "version"),
                }
            }
            (Method::Post, ["workers", "scripts", name, "subdomain"]) => {
                let mut scripts = self.scripts.borrow_mut();
                let Some(script) = scripts.get_mut(*name) else {
                    return not_found(10007, "script");
                };
                script.workers_dev = body["enabled"].as_bool().unwrap_or(false);
                Ok(json!({ "enabled": script.workers_dev }))
            }
            (Method::Delete, ["workers", "scripts", name, "secrets", secret]) => {
                let mut scripts = self.scripts.borrow_mut();
                let Some(script) = scripts.get_mut(*name) else {
                    return not_found(10007, "script");
                };
                if !script.secrets.remove(*secret) {
                    return not_found(10056, "secret");
                }
                Ok(Json::Null)
            }
            (Method::Get, ["hyperdrive", "configs"]) => Ok(Json::Array(
                self.hyperdrives.borrow().iter().map(|(id, c)| hyperdrive_json(id, c)).collect(),
            )),
            (Method::Post, ["hyperdrive", "configs"]) => {
                let name = body["name"].as_str().unwrap_or_default().to_owned();
                if self.hyperdrives.borrow().values().any(|c| c.name == name) {
                    return bad(2017, "A Hyperdrive config with the given name already exists");
                }
                let config = hyperdrive_of(&name, &body);
                self.connect(&config.origin)?;
                let id = self.id("hd");
                let answer = hyperdrive_json(&id, &config);
                self.hyperdrives.borrow_mut().insert(id, config);
                Ok(answer)
            }
            (Method::Get, ["hyperdrive", "configs", id]) => {
                match self.hyperdrives.borrow().get(*id) {
                    Some(config) => Ok(hyperdrive_json(id, config)),
                    None => not_found(2006, "Hyperdrive config"),
                }
            }
            (Method::Put, ["hyperdrive", "configs", id]) => {
                if !self.hyperdrives.borrow().contains_key(*id) {
                    return not_found(2006, "Hyperdrive config");
                }
                let name = body["name"].as_str().unwrap_or_default().to_owned();
                if self.hyperdrives.borrow().iter().any(|(other, c)| other != id && c.name == name) {
                    return bad(2017, "A Hyperdrive config with the given name already exists");
                }
                let config = hyperdrive_of(&name, &body);
                self.connect(&config.origin)?;
                let answer = hyperdrive_json(id, &config);
                self.hyperdrives.borrow_mut().insert((*id).to_owned(), config);
                Ok(answer)
            }
            (Method::Delete, ["hyperdrive", "configs", id]) => {
                if !self.hyperdrives.borrow().contains_key(*id) {
                    return not_found(2006, "Hyperdrive config");
                }
                // The account deletes a config a Worker is still bound to (M16, day 2).
                self.hyperdrives.borrow_mut().remove(*id);
                Ok(Json::Null)
            }
            (Method::Get, ["d1", "database"]) => {
                let filter =
                    request.query.iter().find(|(k, _)| k == "name").map(|(_, v)| v.clone());
                let all: Vec<Json> = self
                    .databases
                    .borrow()
                    .iter()
                    .filter(|(_, (name, _))| {
                        filter.as_ref().is_none_or(|f| name.contains(f.as_str()))
                    })
                    .map(|(id, (name, _))| json!({ "uuid": id, "name": name }))
                    .collect();
                Ok(Json::Array(all))
            }
            (Method::Post, ["d1", "database"]) => {
                let name = body["name"].as_str().unwrap_or_default().to_owned();
                if self.databases.borrow().values().any(|(n, _)| *n == name) {
                    return bad(7502, "a database with that name already exists");
                }
                let id = self.id("d1");
                let hint = body["primary_location_hint"].as_str().map(str::to_owned);
                self.databases.borrow_mut().insert(id.clone(), (name.clone(), hint));
                Ok(json!({ "uuid": id, "name": name }))
            }
            (Method::Get, ["d1", "database", id]) => match self.databases.borrow().get(*id) {
                Some((name, _)) => {
                    Ok(json!({ "uuid": id, "name": name, "jurisdiction": "default", "num_tables": 2 }))
                }
                None => not_found(7404, "database"),
            },
            (Method::Delete, ["d1", "database", id]) => {
                if !self.databases.borrow().contains_key(*id) {
                    return not_found(7404, "database");
                }
                if self.bound(|b| b["type"] == "d1" && b["database_id"] == *id) {
                    return bad(7500, "database is in use by a worker binding");
                }
                self.databases.borrow_mut().remove(*id);
                self.migrations.borrow_mut().remove(*id);
                self.migration_tables.borrow_mut().remove(*id);
                Ok(Json::Null)
            }
            (Method::Post, ["d1", "database", id, "query"]) => {
                if !self.databases.borrow().contains_key(*id) {
                    return not_found(7404, "database");
                }
                let sql = body["sql"].as_str().unwrap_or_default();
                let mut migrations = self.migrations.borrow_mut();
                let applied = migrations.entry((*id).to_owned()).or_default();
                const RECORD: &str = "INSERT INTO d1_migrations (name) values ('";
                let table = self.migration_tables.borrow().contains(*id);
                let results: Vec<Json> =
                    if sql.starts_with("CREATE TABLE IF NOT EXISTS d1_migrations") {
                        self.migration_tables.borrow_mut().insert((*id).to_owned());
                        Vec::new()
                    } else if !table {
                        return bad(7500, "no such table: d1_migrations: SQLITE_ERROR");
                    } else if sql.starts_with("SELECT name FROM d1_migrations") {
                        applied.iter().map(|name| json!({ "name": name })).collect()
                    } else if let Some(at) = sql.find(RECORD) {
                        let rest = &sql[at + RECORD.len()..];
                        let name = rest[..rest.find('\'').unwrap_or(rest.len())].to_owned();
                        if applied.contains(&name) {
                            return bad(
                                7500,
                                "UNIQUE constraint failed: d1_migrations.name: SQLITE_CONSTRAINT",
                            );
                        }
                        applied.push(name);
                        Vec::new()
                    } else {
                        return bad(7500, format!("the fake runs only migrations, not {sql:.40}"));
                    };
                Ok(json!([{ "results": results, "success": true, "meta": {} }]))
            }
            // The list carries each queue's consumers, as Cloudflare's does.
            (Method::Get, ["queues"]) => {
                let consumers = self.consumers.borrow();
                let all: Vec<Json> = self
                    .queues
                    .borrow()
                    .iter()
                    .map(|(id, q)| {
                        let mut queue = queue_json(id, q);
                        queue["consumers"] = consumers
                            .iter()
                            .filter(|(_, c)| c.queue == *id)
                            .map(|(cid, c)| consumer_json(cid, c))
                            .collect();
                        queue
                    })
                    .collect();
                Ok(Json::Array(all))
            }
            (Method::Post, ["queues"]) => {
                let name = body["queue_name"].as_str().unwrap_or_default().to_owned();
                if self.queues.borrow().values().any(|q| q.name == name) {
                    return bad(11009, "queue name already taken");
                }
                let id = self.id("q");
                let mut settings = json!({
                    "delivery_delay": 0,
                    "delivery_paused": false,
                    "message_retention_period": 345_600,
                });
                merge(&mut settings, &body["settings"]);
                let queue = Queue { name, settings };
                let answer = queue_json(&id, &queue);
                self.queues.borrow_mut().insert(id, queue);
                Ok(answer)
            }
            (Method::Get, ["queues", id]) => match self.queues.borrow().get(*id) {
                Some(q) => Ok(queue_json(id, q)),
                None => not_found(11000, "queue"),
            },
            (Method::Patch, ["queues", id]) => {
                let mut queues = self.queues.borrow_mut();
                let Some(queue) = queues.get_mut(*id) else { return not_found(11000, "queue") };
                merge(&mut queue.settings, &body["settings"]);
                Ok(queue_json(id, queue))
            }
            (Method::Delete, ["queues", id]) => {
                let Some(name) = self.queues.borrow().get(*id).map(|q| q.name.clone()) else {
                    return not_found(11000, "queue");
                };
                if self.bound(|b| b["type"] == "queue" && b["queue_name"] == name.as_str()) {
                    return bad(11005, "queue is in use by a worker binding");
                }
                if self.consumers.borrow().values().any(|c| c.queue == *id) {
                    return bad(11006, "queue is in use by a consumer");
                }
                self.queues.borrow_mut().remove(*id);
                Ok(Json::Null)
            }
            (Method::Get, ["queues", queue, "consumers"]) => {
                if !self.queues.borrow().contains_key(*queue) {
                    return not_found(11000, "queue");
                }
                Ok(Json::Array(
                    self.consumers
                        .borrow()
                        .iter()
                        .filter(|(_, c)| c.queue == *queue)
                        .map(|(id, c)| consumer_json(id, c))
                        .collect(),
                ))
            }
            (Method::Post, ["queues", queue, "consumers"]) => {
                if !self.queues.borrow().contains_key(*queue) {
                    return not_found(11000, "queue");
                }
                let script = body["script_name"].as_str().unwrap_or_default().to_owned();
                if !self.scripts.borrow().contains_key(&script) {
                    return bad(11001, "the script has no queue handler");
                }
                if self.consumers.borrow().values().any(|c| c.queue == *queue) {
                    return bad(11004, "this queue already has a consumer");
                }
                let id = self.id("c");
                let consumer = Consumer {
                    queue: (*queue).to_owned(),
                    script,
                    settings: body["settings"].clone(),
                };
                let answer = consumer_json(&id, &consumer);
                self.consumers.borrow_mut().insert(id, consumer);
                Ok(answer)
            }
            (Method::Get, ["queues", _, "consumers", id]) => match self.consumers.borrow().get(*id)
            {
                Some(c) => Ok(consumer_json(id, c)),
                None => not_found(11010, "consumer"),
            },
            (Method::Put, ["queues", _, "consumers", id]) => {
                let mut consumers = self.consumers.borrow_mut();
                let Some(consumer) = consumers.get_mut(*id) else {
                    return not_found(11010, "consumer");
                };
                // Like the real API, a different script_name is ignored.
                consumer.settings = body["settings"].clone();
                Ok(consumer_json(id, consumer))
            }
            (Method::Delete, ["queues", _, "consumers", id]) => {
                match self.consumers.borrow_mut().remove(*id) {
                    Some(_) => Ok(Json::Null),
                    None => not_found(11010, "consumer"),
                }
            }
            // Two buckets a page, by name, after the cursor (the last name of the page before).
            (Method::Get, ["r2", "buckets"]) => {
                let query = |key: &str| request.query.iter().find(|(k, _)| k == key).map(|(_, v)| v);
                let contains = query("name_contains").cloned().unwrap_or_default();
                let after = query("cursor").cloned().unwrap_or_default();
                let names: Vec<String> = self
                    .buckets
                    .borrow()
                    .keys()
                    .filter(|n| n.contains(contains.as_str()) && n.as_str() > after.as_str())
                    .cloned()
                    .collect();
                let page: Vec<Json> = names
                    .iter()
                    .take(2)
                    .map(|name| {
                        let location = self.bucket_locations.borrow().get(name).cloned().unwrap_or_default();
                        json!({ "name": name, "creation_date": "2026-12-13T00:00:00Z",
                                "location": location, "storage_class": "Standard" })
                    })
                    .collect();
                let cursor = if names.len() > 2 { names.get(1).cloned().unwrap_or_default() } else { String::new() };
                Ok(json!({ "$cursor": cursor, "$result": { "buckets": page } }))
            }
            (Method::Get, ["r2", "buckets", name]) => match self.buckets.borrow().get(*name) {
                Some(_) => Ok(json!({
                    "name": name,
                    "creation_date": "2026-12-13T00:00:00Z",
                    "location": self.bucket_locations.borrow().get(*name).cloned().unwrap_or_default(),
                    "storage_class": "Standard",
                })),
                None => not_found(10006, "bucket"),
            },
            (Method::Post, ["r2", "buckets"]) => {
                let name = body["name"].as_str().unwrap_or_default().to_owned();
                let mut buckets = self.buckets.borrow_mut();
                if buckets.contains_key(&name) {
                    return Err(refusal(409, 10004, "the bucket already exists, and you own it"));
                }
                let objects = (1..=3).map(|i| format!("seed/{i}.jsonl")).collect();
                buckets.insert(name.clone(), objects);
                let location = body["locationHint"].as_str().unwrap_or("wnam").to_uppercase();
                self.bucket_locations.borrow_mut().insert(name.clone(), location);
                Ok(json!({ "name": name }))
            }
            (Method::Delete, ["r2", "buckets", name]) => {
                let mut buckets = self.buckets.borrow_mut();
                if let Some(objects) = buckets.get_mut(*name)
                    && self.late_writes.get() > 0
                {
                    self.late_writes.set(self.late_writes.get() - 1);
                    objects.insert(format!("late/{}.jsonl", self.late_writes.get()));
                }
                match buckets.get(*name) {
                    None => not_found(10006, "bucket"),
                    Some(objects) if !objects.is_empty() => {
                        Err(refusal(409, 10008, "the bucket you tried to delete is not empty"))
                    }
                    Some(_) => {
                        buckets.remove(*name);
                        Ok(Json::Null)
                    }
                }
            }
            // Two objects a listing, like every list here, so emptying takes several rounds.
            (Method::Get, ["r2", "buckets", name, "objects"]) => {
                match self.buckets.borrow().get(*name) {
                    Some(objects) => Ok(Json::Array(
                        objects.iter().take(2).map(|key| json!({ "key": key })).collect(),
                    )),
                    None => not_found(10006, "bucket"),
                }
            }
            (Method::Delete, ["r2", "buckets", name, "objects"]) => {
                let mut buckets = self.buckets.borrow_mut();
                let Some(objects) = buckets.get_mut(*name) else {
                    return not_found(10006, "bucket");
                };
                for key in body.as_array().into_iter().flatten().filter_map(Json::as_str) {
                    objects.remove(key);
                }
                Ok(Json::Null)
            }
            (Method::Get, ["secrets_store", "stores"]) => Ok(Json::Array(
                self.stores.borrow().iter().map(|(id, name)| store_json(id, name)).collect(),
            )),
            (Method::Post, ["secrets_store", "stores"]) => {
                if !self.stores.borrow().is_empty() {
                    return Err(refusal(409, 1001, "maximum number of stores exceeded"));
                }
                let name = body["name"].as_str().unwrap_or_default().to_owned();
                let id = self.id("store");
                self.stores.borrow_mut().insert(id.clone(), name.clone());
                Ok(store_json(&id, &name))
            }
            (Method::Delete, ["secrets_store", "stores", id]) => {
                if !self.stores.borrow().contains_key(*id) {
                    return not_found(1002, "store");
                }
                if self.store_secrets.borrow().values().any(|s| s.store == *id) {
                    return Err(refusal(409, 1003, "store_not_empty"));
                }
                self.stores.borrow_mut().remove(*id);
                Ok(Json::Null)
            }
            (Method::Get, ["secrets_store", "stores", store, "secrets"]) => {
                if !self.stores.borrow().contains_key(*store) {
                    return not_found(1002, "store");
                }
                let search = request.query.iter().find(|(k, _)| k == "search").map(|(_, v)| v);
                Ok(Json::Array(
                    self.store_secrets
                        .borrow()
                        .iter()
                        .filter(|(_, s)| s.store == *store)
                        .filter(|(_, s)| search.is_none_or(|text| s.name.contains(text.as_str())))
                        .map(|(id, s)| secret_json(id, s))
                        .collect(),
                ))
            }
            (Method::Post, ["secrets_store", "stores", store, "secrets"]) => {
                if !self.stores.borrow().contains_key(*store) {
                    return not_found(1002, "store");
                }
                let mut created = Vec::new();
                for secret in body.as_array().into_iter().flatten() {
                    let name = secret["name"].as_str().unwrap_or_default().to_owned();
                    let mut secrets = self.store_secrets.borrow_mut();
                    if secrets.values().any(|s| s.store == *store && s.name == name) {
                        return Err(refusal(409, 1004, "secret name already exists"));
                    }
                    if secrets.len() >= MAX_STORE_SECRETS {
                        return bad(1005, "maximum number of secrets exceeded");
                    }
                    let id = self.id("secret");
                    let secret = StoreSecret {
                        store: (*store).to_owned(),
                        name,
                        value: secret["value"].as_str().unwrap_or_default().to_owned(),
                        scopes: scopes_of(&secret["scopes"]),
                        status: "pending",
                        comment: secret["comment"].as_str().unwrap_or_default().to_owned(),
                    };
                    created.push(secret_json(&id, &secret));
                    secrets.insert(id, secret);
                }
                // A list answer, unpaged.
                Ok(json!({ "$all": created }))
            }
            (Method::Get, ["secrets_store", "stores", store, "secrets", id]) => {
                let mut secrets = self.store_secrets.borrow_mut();
                match secrets.get_mut(*id).filter(|s| s.store == *store) {
                    Some(secret) => {
                        let answer = secret_json(id, secret);
                        secret.status = "active";
                        Ok(answer)
                    }
                    None => not_found(1006, "secret"),
                }
            }
            (Method::Patch, ["secrets_store", "stores", store, "secrets", id]) => {
                let mut secrets = self.store_secrets.borrow_mut();
                let Some(secret) = secrets.get_mut(*id).filter(|s| s.store == *store) else {
                    return not_found(1006, "secret");
                };
                if let Some(value) = body["value"].as_str() {
                    secret.value = value.to_owned();
                }
                if body["scopes"].is_array() {
                    secret.scopes = scopes_of(&body["scopes"]);
                }
                if let Some(comment) = body["comment"].as_str() {
                    secret.comment = comment.to_owned();
                }
                secret.status = "pending";
                Ok(secret_json(id, secret))
            }
            (Method::Delete, ["secrets_store", "stores", store, "secrets", id]) => {
                let mut secrets = self.store_secrets.borrow_mut();
                if secrets.get(*id).is_none_or(|s| s.store != *store) {
                    return not_found(1006, "secret");
                }
                secrets.remove(*id);
                Ok(Json::Null)
            }
            (Method::Get, ["storage", "kv", "namespaces"]) => Ok(Json::Array(
                self.kv.borrow().iter().map(|(id, n)| kv_json(id, n)).collect(),
            )),
            (Method::Post, ["storage", "kv", "namespaces"]) => {
                let title = kv_title(&body)?;
                if self.kv.borrow().values().any(|n| n.title == title) {
                    return bad(10014, "a namespace with this account ID and title already exists");
                }
                let id = self.id("kv");
                let keys = (1..=2).map(|i| format!("seed/{i}")).collect();
                let namespace = KvNamespace { title, keys };
                let answer = kv_json(&id, &namespace);
                self.kv.borrow_mut().insert(id, namespace);
                Ok(answer)
            }
            (Method::Get, ["storage", "kv", "namespaces", id]) => match self.kv.borrow().get(*id) {
                Some(namespace) => Ok(kv_json(id, namespace)),
                None => not_found(10013, "namespace"),
            },
            // A rename: the id and the keys stay. It answers nothing.
            (Method::Put, ["storage", "kv", "namespaces", id]) => {
                let title = kv_title(&body)?;
                let mut kv = self.kv.borrow_mut();
                if !kv.contains_key(*id) {
                    return not_found(10013, "namespace");
                }
                if kv.iter().any(|(other, n)| other != id && n.title == title) {
                    return bad(10014, "a namespace with this account ID and title already exists");
                }
                if let Some(namespace) = kv.get_mut(*id) {
                    namespace.title = title;
                }
                Ok(Json::Null)
            }
            (Method::Delete, ["storage", "kv", "namespaces", id]) => {
                if !self.kv.borrow().contains_key(*id) {
                    return not_found(10013, "namespace");
                }
                // The account deletes a namespace a Worker is still bound to (M24, live).
                self.kv.borrow_mut().remove(*id);
                Ok(Json::Null)
            }
            // The transport filters a listing to the account, as `Http` does.
            (Method::Get, ["zones"]) => {
                let name = request.query.iter().find(|(k, _)| k == "name").map(|(_, v)| v.clone());
                let zones = self.zones.borrow();
                Ok(Json::Array(
                    zones
                        .0
                        .iter()
                        .filter(|(_, z)| z.account == ACCOUNT)
                        .filter(|(_, z)| name.as_ref().is_none_or(|n| *n == z.name))
                        .map(|(id, z)| {
                            json!({ "id": id, "name": z.name, "status": "active",
                                    "account": { "id": "(the account's)" } })
                        })
                        .collect(),
                ))
            }
            (Method::Get, ["zones", zone, "workers", "routes"]) => {
                self.own_zone(zone)?;
                Ok(Json::Array(
                    self.routes
                        .borrow()
                        .iter()
                        .filter(|(_, r)| r.zone == *zone)
                        .map(|(id, r)| route_json(id, r))
                        .collect(),
                ))
            }
            (Method::Post, ["zones", zone, "workers", "routes"]) => {
                let route = self.route_of(zone, None, &body)?;
                let id = self.id("route");
                let answer = route_json(&id, &route);
                self.routes.borrow_mut().insert(id, route);
                Ok(answer)
            }
            (Method::Get, ["zones", zone, "workers", "routes", id]) => {
                self.own_zone(zone)?;
                match self.routes.borrow().get(*id).filter(|r| r.zone == *zone) {
                    Some(route) => Ok(route_json(id, route)),
                    // The account's answer to a read, where a write says 10009 (M24, live).
                    None => not_found(10007, "route"),
                }
            }
            (Method::Put, ["zones", zone, "workers", "routes", id]) => {
                self.own_zone(zone)?;
                if self.routes.borrow().get(*id).is_none_or(|r| r.zone != *zone) {
                    return not_found(10009, "route");
                }
                let route = self.route_of(zone, Some(id), &body)?;
                let answer = route_json(id, &route);
                self.routes.borrow_mut().insert((*id).to_owned(), route);
                Ok(answer)
            }
            (Method::Delete, ["zones", zone, "workers", "routes", id]) => {
                self.own_zone(zone)?;
                let mut routes = self.routes.borrow_mut();
                if routes.get(*id).is_none_or(|r| r.zone != *zone) {
                    return not_found(10009, "route");
                }
                routes.remove(*id);
                Ok(json!({ "id": id }))
            }
            (Method::Get, ["workers", "domains"]) => {
                let query = |key: &str| request.query.iter().find(|(k, _)| k == key).map(|(_, v)| v);
                let zones = self.zones.borrow();
                Ok(Json::Array(
                    self.domains
                        .borrow()
                        .iter()
                        .filter(|(_, d)| query("hostname").is_none_or(|h| *h == d.hostname))
                        .filter(|(_, d)| query("service").is_none_or(|s| *s == d.service))
                        .filter(|(_, d)| query("zone_id").is_none_or(|z| *z == d.zone))
                        .map(|(id, d)| domain_json(id, d, &zones))
                        .collect(),
                ))
            }
            (Method::Get, ["workers", "domains", id]) => match self.domains.borrow().get(*id) {
                Some(domain) => Ok(domain_json(id, domain, &self.zones.borrow())),
                None => not_found(100_114, "domain"),
            },
            (Method::Put, ["workers", "domains"]) => self.attach(&body),
            (Method::Delete, ["workers", "domains", id]) => {
                let Some(domain) = self.domains.borrow_mut().remove(*id) else {
                    return not_found(100_114, "domain");
                };
                self.dns.borrow_mut().remove(&domain.hostname);
                Ok(Json::Null)
            }
            _ => Err(refusal(404, 7000, format!("no route for {} {}", request.method, request.path))),
        }
    }

    /// Refuses a zone that is not the account's.
    fn own_zone(&self, zone: &str) -> Result<(), Refusal> {
        match self.zones.borrow().0.get(zone) {
            Some(found) if found.account == ACCOUNT => Ok(()),
            _ => Err(refusal(403, 9109, "unauthorized to access requested resource")),
        }
    }

    /// The route a create or an update of route `id` in `zone` describes, if the zone takes it.
    fn route_of(&self, zone: &str, id: Option<&str>, body: &Json) -> Result<Route, Refusal> {
        self.own_zone(zone)?;
        let pattern = body["pattern"].as_str().unwrap_or_default().to_owned();
        let name = self.zones.borrow().0.get(zone).map(|z| z.name.clone()).unwrap_or_default();
        let bare = pattern
            .strip_prefix("https://")
            .or_else(|| pattern.strip_prefix("http://"))
            .unwrap_or(&pattern);
        let (host, path) = bare.split_at(bare.find('/').unwrap_or(bare.len()));
        let in_zone = host.strip_prefix('*').unwrap_or(host).ends_with(&name);
        let wild_inside =
            host.chars().skip(1).any(|c| c == '*') || path.chars().rev().skip(1).any(|c| c == '*');
        if host.is_empty() || !in_zone || wild_inside || bare.contains('?') {
            return Err(refusal(400, 10022, format!("invalid route pattern for zone {name}")));
        }
        let taken = |(other, r): (&String, &Route)| {
            r.zone == zone && r.pattern == pattern && Some(other.as_str()) != id
        };
        if self.routes.borrow().iter().any(taken) {
            return Err(refusal(409, 10020, "a route with the same pattern already exists"));
        }
        let script = body["script"].as_str().map(str::to_owned);
        if let Some(script) = &script {
            let lagging = self.script_lag.get() > 0;
            if lagging {
                self.script_lag.set(self.script_lag.get() - 1);
            }
            if lagging || !self.scripts.borrow().contains_key(script) {
                let message = "cannot configure a route for a Worker which does not exist";
                return Err(refusal(400, 10019, message));
            }
        }
        Ok(Route { zone: zone.to_owned(), pattern, script })
    }

    /// `PUT /workers/domains`: attach a hostname to a Worker.
    fn attach(&self, body: &Json) -> Answer {
        let hostname = body["hostname"].as_str().unwrap_or_default().to_owned();
        let service = body["service"].as_str().unwrap_or_default().to_owned();
        let lagging = self.script_lag.get() > 0;
        if lagging {
            self.script_lag.set(self.script_lag.get() - 1);
        }
        if lagging || !self.scripts.borrow().contains_key(&service) {
            return Err(refusal(404, 10007, "this Worker does not exist on your account"));
        }
        let Some(zone) = self.zone_holding(&hostname).filter(|_| !hostname.contains('*')) else {
            return bad(100_115, "the hostname is not in a zone of this account");
        };
        if body["zone_id"].as_str().is_some_and(|sent| sent != zone) {
            return bad(100_115, "the hostname does not belong to that zone");
        }
        let held = self.domain_at(&hostname);
        let zones = self.zones.borrow();
        if let Some(id) = &held {
            let mut domains = self.domains.borrow_mut();
            if domains.get(id).is_some_and(|d| d.service == service) {
                return Ok(domain_json(id, &domains[id], &zones));
            }
            if !body["override_existing_origin"].as_bool().unwrap_or(false) {
                return Err(refusal(
                    409,
                    100_116,
                    "hostname already has externally managed origin",
                ));
            }
            // A move keeps the attachment's id, as the account does (M24, live).
            if let Some(domain) = domains.get_mut(id) {
                domain.service = service;
            }
            return Ok(domain_json(id, &domains[id], &zones));
        } else {
            if self.detach_lag.get() > 0 {
                self.detach_lag.set(self.detach_lag.get() - 1);
                return Err(refusal(
                    409,
                    100_116,
                    "hostname already has externally managed origin",
                ));
            }
            if self.dns.borrow().contains_key(&hostname) {
                return Err(refusal(
                    409,
                    100_117,
                    "hostname already has externally managed DNS records",
                ));
            }
        }
        let id = self.id("domain");
        let domain = Domain { zone, hostname: hostname.clone(), service };
        let answer = domain_json(&id, &domain, &zones);
        self.domains.borrow_mut().insert(id, domain);
        self.dns.borrow_mut().insert(hostname, "custom domain".into());
        Ok(answer)
    }

    fn bound(&self, matches: impl Fn(&Json) -> bool) -> bool {
        self.scripts.borrow().values().any(|s| s.bindings.iter().any(&matches))
    }

    /// The name of the Worker `key` names, by name or by id.
    fn worker_named(&self, key: &str) -> Option<String> {
        let scripts = self.scripts.borrow();
        if scripts.contains_key(key) {
            return Some(key.to_owned());
        }
        scripts.iter().find(|(_, s)| s.id == key).map(|(name, _)| name.clone())
    }

    /// Deletes a Worker with its versions and its Durable Object namespaces, as either API does
    /// with `force`.
    fn delete_worker(&self, name: &str) -> Answer {
        if !self.scripts.borrow().contains_key(name) {
            return not_found(10007, "script");
        }
        let detaching = self.detaching.get() > 0;
        if detaching {
            self.detaching.set(self.detaching.get() - 1);
        }
        if detaching || self.consumers.borrow().values().any(|c| c.script == name) {
            // (M24.1, live: 403 from the Workers API too.)
            return Err(refusal(403, 10064, "script is a queue consumer"));
        }
        // The account deletes a Worker's routes and detaches its hostnames with it
        // (M24, live, with `force`).
        self.routes.borrow_mut().retain(|_, r| r.script.as_deref() != Some(name));
        let mut dns = self.dns.borrow_mut();
        self.domains.borrow_mut().retain(|_, d| {
            let kept = d.service != name;
            if !kept {
                dns.remove(&d.hostname);
            }
            kept
        });
        drop(dns);
        self.scripts.borrow_mut().remove(name);
        self.namespaces.borrow_mut().drop_script(name);
        Ok(Json::Null)
    }

    /// The scripts API's upload: it makes the Worker if there is none, sets its tags and
    /// observability, and keeps the secrets it leaves out.
    fn upload(&self, name: &str, request: &Request) -> Answer {
        let Body::Multipart(parts) = &request.body else { return bad(10021, "expected multipart") };
        let Some(metadata) = parts.iter().find(|p| p.name == "metadata") else {
            return bad(10021, "no metadata part");
        };
        let metadata: Json = serde_json::from_slice(&metadata.bytes)
            .map_err(|e| refusal(400, 10021, e.to_string()))?;
        let modules: BTreeMap<String, String> = parts
            .iter()
            .filter(|p| p.name != "metadata")
            .map(|p| (p.name.clone(), String::from_utf8_lossy(&p.bytes).into_owned()))
            .collect();
        self.install(name, &metadata, modules, false)
    }

    /// The Workers API's version: JSON, its modules as base64. The Worker must exist. Its
    /// bindings are the whole set, so a secret it leaves out is dropped (M24.1, live). Only
    /// `deploy=true` is modelled: a version that is not deployed is not reconciled (M24.1, live),
    /// and gesta never posts one.
    fn version(&self, name: &str, request: &Request, body: &Json) -> Answer {
        if !request.query.iter().any(|(key, value)| key == "deploy" && value == "true") {
            return bad(10021, "the fake account takes a version only with deploy=true");
        }
        let mut modules = BTreeMap::new();
        for module in body["modules"].as_array().into_iter().flatten() {
            use base64::Engine as _;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(module["content_base64"].as_str().unwrap_or_default())
                .map_err(|e| refusal(400, 10021, format!("content_base64: {e}")))?;
            modules.insert(
                module["name"].as_str().unwrap_or_default().to_owned(),
                String::from_utf8_lossy(&bytes).into_owned(),
            );
        }
        self.install(name, body, modules, true)
    }

    /// Checks an upload's bindings, applies its `exports` map and stores it as the version the
    /// Worker serves. `versioned` is the Workers API's way; otherwise the scripts API's.
    fn install(
        &self,
        name: &str,
        metadata: &Json,
        modules: BTreeMap<String, String>,
        versioned: bool,
    ) -> Answer {
        let main = metadata["main_module"].as_str().unwrap_or_default().to_owned();
        if !modules.contains_key(&main) {
            return bad(10021, format!("main module {main} is not among the parts"));
        }
        let bindings = metadata["bindings"].as_array().cloned().unwrap_or_default();
        let mut secrets = BTreeSet::new();
        for binding in &bindings {
            match binding["type"].as_str().unwrap_or_default() {
                "d1" if !self
                    .databases
                    .borrow()
                    .contains_key(binding["database_id"].as_str().unwrap_or_default()) =>
                {
                    return bad(10181, "D1 database binding: database not found");
                }
                "queue"
                    if !self
                        .queues
                        .borrow()
                        .values()
                        .any(|q| binding["queue_name"] == q.name.as_str()) =>
                {
                    return bad(10181, "queue binding: queue not found");
                }
                "r2_bucket"
                    if !self
                        .buckets
                        .borrow()
                        .contains_key(binding["bucket_name"].as_str().unwrap_or_default()) =>
                {
                    return bad(10085, "R2 bucket binding: bucket not found");
                }
                "kv_namespace" => {
                    let lagging = self.kv_lag.get() > 0;
                    if lagging {
                        self.kv_lag.set(self.kv_lag.get() - 1);
                    }
                    let id = binding["namespace_id"].as_str().unwrap_or_default();
                    if lagging || !self.kv.borrow().contains_key(id) {
                        // Not "not found": the code is what says so.
                        return bad(10041, "KV namespace binding: the namespace is not valid");
                    }
                }
                "secret_text" => {
                    secrets.insert(binding["name"].as_str().unwrap_or_default().to_owned());
                }
                "hyperdrive"
                    if !self
                        .hyperdrives
                        .borrow()
                        .contains_key(binding["id"].as_str().unwrap_or_default()) =>
                {
                    return bad(10181, "Hyperdrive binding: config not found");
                }
                "secrets_store_secret"
                    if !self.store_secrets.borrow().values().any(|s| {
                        binding["store_id"] == s.store.as_str()
                            && binding["secret_name"] == s.name.as_str()
                            && s.status == "active"
                    }) =>
                {
                    return bad(10021, "Secrets Store binding: secret not found");
                }
                _ => {}
            }
        }
        let (namespaces, reconciliation) = self.reconcile(name, &main, &modules, metadata)?;
        // Each Durable Object binding names a class its host owns once the map is applied.
        for binding in bindings.iter().filter(|b| b["type"] == "durable_object_namespace") {
            let class = binding["class_name"].as_str().unwrap_or_default();
            let host = binding["script_name"].as_str().unwrap_or(name);
            if namespaces.owned(host, class).is_none() {
                return bad(10061, format!("{host} has no Durable Object namespace for {class}"));
            }
        }
        let namespaces_now = namespaces.clone();
        *self.namespaces.borrow_mut() = namespaces;
        let mut scripts = self.scripts.borrow_mut();
        let existing = scripts.get(name);
        if !versioned {
            // Secrets the scripts upload leaves out are kept.
            secrets.extend(existing.map(|s| s.secrets.clone()).unwrap_or_default());
        }
        let workers_dev = existing.is_some_and(|s| s.workers_dev);
        let strings = |field: &str| -> Vec<String> {
            metadata[field]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Json::as_str)
                .map(str::to_owned)
                .collect()
        };
        let etag = format!("etag-{}", self.request_count());
        let version = format!("version-{}", self.request_count());
        // The Worker holds its tags and observability: a version changes neither.
        let (tags, observability, observability_fields) = match existing.filter(|_| versioned) {
            Some(worker) => {
                (worker.tags.clone(), worker.observability, worker.observability_fields.clone())
            }
            None => {
                let (enabled, fields) = observability_of(&metadata["observability"]);
                (strings("tags"), enabled, fields)
            }
        };
        let script = Script {
            id: existing
                .map_or_else(|| format!("worker-{}", self.request_count()), |s| s.id.clone()),
            version: Some(version.clone()),
            number: existing.map_or(0, |s| s.number) + 1,
            main,
            modules,
            bindings: bindings.clone(),
            exports: metadata["exports"].clone(),
            secrets,
            workers_dev,
            // A version leaves a Worker's preview URLs as they are.
            previews: existing.is_some_and(|s| s.previews),
            tags,
            compatibility_date: metadata["compatibility_date"].as_str().unwrap_or_default().into(),
            compatibility_flags: strings("compatibility_flags"),
            observability,
            observability_fields,
            etag: etag.clone(),
        };
        let mut answer = if versioned {
            version_json(name, &script, &namespaces_now)
        } else {
            json!({ "id": name, "etag": etag })
        };
        scripts.insert(name.to_owned(), script);
        if let Some(reconciliation) = reconciliation {
            answer["exports_reconciliation"] = reconciliation;
        }
        Ok(answer)
    }

    /// Applies an upload's `exports` map ([`exports`]): the namespaces afterwards, and the
    /// answer's `exports_reconciliation` if the upload sent a map.
    fn reconcile(
        &self,
        name: &str,
        main: &str,
        modules: &BTreeMap<String, String>,
        metadata: &Json,
    ) -> Result<(Namespaces, Option<Json>), Refusal> {
        let code = exports::code_exports(main, modules);
        let scripts = self.scripts.borrow();
        let elsewhere: Vec<(String, Json)> = scripts
            .iter()
            .filter(|(other, _)| *other != name)
            .flat_map(|(other, s)| s.bindings.iter().map(move |b| (other.clone(), b.clone())))
            .filter(|(_, b)| b["type"] == "durable_object_namespace")
            .collect();
        let mut all: BTreeSet<String> = scripts.keys().cloned().collect();
        all.insert(name.to_owned());
        let upload = exports::Upload {
            script: name,
            code: &code,
            exports: &metadata["exports"],
            elsewhere: &elsewhere,
            scripts: &all,
        };
        match self.namespaces.borrow().reconcile(&upload, || self.id("ns")) {
            Ok((namespaces, answer)) => {
                Ok((namespaces, metadata.get("exports").is_some().then_some(answer)))
            }
            Err(details) => Err(Refusal {
                status: 400,
                code: 100_402,
                message: "Durable Object exports reconciliation failed".into(),
                meta: Some(json!({ "details": details })),
            }),
        }
    }
}

/// A script's settings as the API reports them: secrets by name only, D1 databases by `id`, and
/// Durable Object namespaces with their `namespace_id` (and `script_name`, if the upload gave one).
fn settings_json(name: &str, script: &Script, namespaces: &Namespaces) -> Json {
    let mut bindings: Vec<Json> = script
        .bindings
        .iter()
        .filter(|b| b["type"] != "secret_text")
        .map(|b| match b["type"].as_str().unwrap_or_default() {
            "d1" => json!({ "type": "d1", "name": b["name"], "id": b["database_id"] }),
            "durable_object_namespace" => {
                let class = b["class_name"].as_str().unwrap_or_default();
                let host = b["script_name"].as_str().unwrap_or(name);
                let mut binding = json!({
                    "type": "durable_object_namespace",
                    "name": b["name"],
                    "class_name": class,
                    "namespace_id": namespaces.owned(host, class),
                });
                if let Some(host) = b["script_name"].as_str() {
                    binding["script_name"] = json!(host);
                }
                binding
            }
            _ => b.clone(),
        })
        .collect();
    bindings.extend(script.secrets.iter().map(|s| json!({ "type": "secret_text", "name": s })));
    json!({
        "bindings": bindings,
        "compatibility_date": script.compatibility_date,
        "compatibility_flags": script.compatibility_flags,
        "tags": script.tags,
        "observability": observability_json(script),
        "usage_model": "standard",
        "logpush": false,
        "tail_consumers": [],
    })
}

fn observability_of(value: &Json) -> (bool, Json) {
    let mut fields = value.as_object().cloned().unwrap_or_default();
    let enabled = fields.remove("enabled").and_then(|v| v.as_bool()).unwrap_or(true);
    (enabled, Json::Object(fields))
}

fn observability_json(script: &Script) -> Json {
    let mut settings = json!({"enabled": script.observability, "head_sampling_rate": 1});
    merge(&mut settings, &script.observability_fields);
    settings
}

impl Cloudflare {
    fn worker_json(&self, name: &str, script: &Script) -> Json {
        let mut worker = json!({
            "id": script.id,
            "name": name,
            "tags": script.tags,
            "subdomain": { "enabled": script.workers_dev, "previews_enabled": script.previews },
            "logpush": false,
            "tail_consumers": [],
        });
        if !self.omit_observability.get() {
            worker["observability"] = observability_json(script);
        }
        worker
    }
}

/// What a create or a `PATCH` of a Worker sets: only what the body holds.
fn patch_worker(script: &mut Script, body: &Json) {
    if let Some(tags) = body["tags"].as_array() {
        script.tags = tags.iter().filter_map(Json::as_str).map(str::to_owned).collect();
    }
    // PATCH merges top-level keys, but replaces the entire nested object.
    if let Some(settings) = body.get("observability") {
        (script.observability, script.observability_fields) = observability_of(settings);
    }
    if let Some(enabled) = body["subdomain"]["enabled"].as_bool() {
        script.workers_dev = enabled;
    }
    if let Some(enabled) = body["subdomain"]["previews_enabled"].as_bool() {
        script.previews = enabled;
    }
}

/// The version a Worker serves, as a version read reports it: its bindings as the settings
/// spell them, and no flags as `null` (M24.1, live).
fn version_json(name: &str, script: &Script, namespaces: &Namespaces) -> Json {
    let settings = settings_json(name, script, namespaces);
    let flags = match script.compatibility_flags.as_slice() {
        [] => Json::Null,
        flags => json!(flags),
    };
    json!({
        "id": script.version,
        "number": script.number,
        "source": "api",
        "main_module": script.main,
        "bindings": settings["bindings"],
        "compatibility_date": script.compatibility_date,
        "compatibility_flags": flags,
        "exports": script.exports,
    })
}

/// A Worker's deployments, the active one first: one, at 100%, once it has a version.
fn deployments_json(script: &Script) -> Vec<Json> {
    let version = script.version.iter();
    version
        .map(|id| {
            json!({
                "id": format!("deployment-{id}"),
                "strategy": "percentage",
                "versions": [{ "version_id": id, "percentage": 100 }],
            })
        })
        .collect()
}

/// A config as a create or update body describes it. Caching is held as Cloudflare holds it:
/// off carries nothing, on carries its defaults where the body left them out.
fn hyperdrive_of(name: &str, body: &Json) -> HyperdriveConfig {
    let caching = &body["caching"];
    let caching = if caching["disabled"].as_bool().unwrap_or(false) {
        json!({ "disabled": true })
    } else {
        json!({
            "disabled": false,
            "max_age": caching["max_age"].as_u64().unwrap_or(60),
            "stale_while_revalidate": caching["stale_while_revalidate"].as_u64().unwrap_or(15),
        })
    };
    HyperdriveConfig { name: name.into(), origin: body["origin"].clone(), caching }
}

/// A config as the API reports it: never its password.
fn hyperdrive_json(id: &str, config: &HyperdriveConfig) -> Json {
    let mut origin = config.origin.clone();
    if let Some(origin) = origin.as_object_mut() {
        origin.remove("password");
    }
    json!({
        "id": id,
        "name": config.name,
        "origin": origin,
        "caching": config.caching,
        "created_on": "2026-12-18T00:00:00Z",
        "modified_on": "2026-12-18T00:00:00Z",
    })
}

fn kv_json(id: &str, namespace: &KvNamespace) -> Json {
    json!({ "id": id, "title": namespace.title, "supports_url_encoding": true })
}

/// The title a create or a rename sends, if KV takes it.
fn kv_title(body: &Json) -> Result<String, Refusal> {
    let title = body["title"].as_str().unwrap_or_default();
    if title.is_empty() {
        return Err(refusal(400, 10019, "a namespace must have a title"));
    }
    if title.chars().count() > 512 {
        return Err(refusal(400, 10010, "the title is too long"));
    }
    Ok(title.to_owned())
}

fn route_json(id: &str, route: &Route) -> Json {
    let mut json = json!({ "id": id, "pattern": route.pattern });
    if let Some(script) = &route.script {
        json["script"] = json!(script);
    }
    json
}

fn domain_json(id: &str, domain: &Domain, zones: &Zones) -> Json {
    let zone_name = zones.0.get(&domain.zone).map(|z| z.name.clone()).unwrap_or_default();
    json!({ "id": id, "hostname": domain.hostname, "service": domain.service,
            "zone_id": domain.zone, "zone_name": zone_name, "environment": "production",
            "cert_id": format!("cert-{}", domain.hostname) })
}

fn store_json(id: &str, name: &str) -> Json {
    json!({ "id": id, "name": name, "account_id": "acct", "created": "", "modified": "" })
}

/// A secret as the API describes it: never with its value.
fn secret_json(id: &str, secret: &StoreSecret) -> Json {
    json!({ "id": id, "name": secret.name, "store_id": secret.store, "scopes": secret.scopes,
            "status": secret.status, "comment": secret.comment, "created": "", "modified": "" })
}

fn scopes_of(scopes: &Json) -> Vec<String> {
    scopes.as_array().into_iter().flatten().filter_map(Json::as_str).map(str::to_owned).collect()
}

fn queue_json(id: &str, queue: &Queue) -> Json {
    json!({ "queue_id": id, "queue_name": queue.name, "settings": queue.settings })
}

/// Sets each field of `fields` (an object, or nothing) in `settings`.
fn merge(settings: &mut Json, fields: &Json) {
    for (field, value) in fields.as_object().into_iter().flatten() {
        settings[field] = value.clone();
    }
}

fn consumer_json(id: &str, consumer: &Consumer) -> Json {
    json!({ "consumer_id": id, "script_name": consumer.script, "type": "worker", "settings": consumer.settings })
}

/// Pages list answers two items at a time, so every list walks pages.
fn paged(request: &Request, items: Vec<Json>) -> Json {
    let page: usize = request
        .query
        .iter()
        .find(|(k, _)| k == "page")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(1);
    let total_pages = items.len().div_ceil(2).max(1);
    let slice: Vec<Json> = items.into_iter().skip((page - 1) * 2).take(2).collect();
    json!({ "success": true, "errors": [], "result": slice,
            "result_info": { "page": page, "per_page": 2, "total_pages": total_pages } })
}

/// The transport: a shared handle on the fake account.
#[derive(Clone)]
pub struct Fake(pub std::rc::Rc<Cloudflare>);

impl Transport for Fake {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        let cloud = &self.0;
        let index = cloud.request_count();
        cloud.requests.borrow_mut().push(format!("{} {}", request.method, request.path));
        let line = format!("{} {}", request.method, request.path);
        let named = cloud.fault_on.borrow().as_ref().is_some_and(|(at, _)| line.starts_with(at));
        let named =
            if named { cloud.fault_on.borrow_mut().take().map(|(_, when)| when) } else { None };
        let fault =
            cloud.fault.get().filter(|(at, _)| *at == index).map(|(_, when)| when).or(named);
        let answer = if cloud.throttle.get() > 0 {
            cloud.throttle.set(cloud.throttle.get() - 1);
            Ok(Response {
                status: 429,
                body: Json::Null,
                retry_after: Some(Duration::from_secs(1)),
            })
        } else if fault == Some(When::Before) {
            Err("connection refused".to_owned())
        } else {
            cloud.interfere(&format!("{} {}", request.method, request.path));
            let answer = cloud.handle(request);
            if fault == Some(When::After) {
                Err("connection reset (the request took effect)".to_owned())
            } else {
                Ok(match answer {
                    Ok(Json::Array(items)) => {
                        Response { status: 200, body: paged(request, items), retry_after: None }
                    }
                    Ok(Json::Object(mut all)) if all.contains_key("$cursor") => Response {
                        status: 200,
                        body: json!({ "success": true, "errors": [], "result": all.remove("$result"),
                                      "result_info": { "cursor": all.remove("$cursor"), "per_page": 2 } }),
                        retry_after: None,
                    },
                    Ok(Json::Object(mut all)) if all.contains_key("$all") => Response {
                        status: 200,
                        body: json!({ "success": true, "errors": [], "result": all.remove("$all") }),
                        retry_after: None,
                    },
                    Ok(result) => Response {
                        status: 200,
                        body: json!({ "success": true, "errors": [], "result": result }),
                        retry_after: None,
                    },
                    Err(Refusal { status, code, message, meta }) => {
                        let mut error = json!({ "code": code, "message": message });
                        if let Some(meta) = meta {
                            error["meta"] = meta;
                        }
                        Response {
                            status,
                            body: json!({ "success": false, "errors": [error], "result": null }),
                            retry_after: None,
                        }
                    }
                })
            }
        };
        Box::pin(async move { answer })
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'static, ()> {
        self.0.slept.borrow_mut().push(duration);
        Box::pin(async {})
    }
}

/// A store that fails every write after the first `writes`, as if the process died.
pub struct Crashing<'a> {
    pub inner: &'a MemoryStore,
    writes_left: Cell<usize>,
}

impl<'a> Crashing<'a> {
    pub fn after(inner: &'a MemoryStore, writes: usize) -> Self {
        Self { inner, writes_left: Cell::new(writes) }
    }

    pub fn writes_left(&self) -> usize {
        self.writes_left.get()
    }

    fn write(&self) -> Result<(), StoreError> {
        match self.writes_left.get() {
            0 => Err(StoreError::Io { at: "memory".into(), message: "crashed".into() }),
            n => {
                self.writes_left.set(n - 1);
                Ok(())
            }
        }
    }
}

impl StateStore for Crashing<'_> {
    async fn lock(&self, stage: &StageId, holder: &str) -> Result<Lock<'_>, StoreError> {
        self.inner.lock(stage, holder).await
    }
    async fn list(&self, stage: &StageId) -> Result<BTreeMap<String, Vec<u8>>, StoreError> {
        self.inner.list(stage).await
    }
    async fn put(&self, stage: &StageId, fqn: &str, row: &[u8]) -> Result<(), StoreError> {
        self.write()?;
        self.inner.put(stage, fqn, row).await
    }
    async fn delete(&self, stage: &StageId, fqn: &str) -> Result<(), StoreError> {
        self.write()?;
        self.inner.delete(stage, fqn).await
    }
    async fn keyring(&self, stage: &StageId) -> Result<Option<Vec<u8>>, StoreError> {
        self.inner.keyring(stage).await
    }
    async fn put_keyring(&self, stage: &StageId, keyring: &[u8]) -> Result<(), StoreError> {
        self.write()?;
        self.inner.put_keyring(stage, keyring).await
    }
    async fn outputs(&self, stage: &StageId) -> Result<Option<Vec<u8>>, StoreError> {
        self.inner.outputs(stage).await
    }
    async fn put_outputs(&self, stage: &StageId, record: &[u8]) -> Result<(), StoreError> {
        self.write()?;
        self.inner.put_outputs(stage, record).await
    }
    async fn delete_outputs(&self, stage: &StageId) -> Result<(), StoreError> {
        self.write()?;
        self.inner.delete_outputs(stage).await
    }
    async fn moved(&self, stage: &StageId) -> Result<Option<String>, StoreError> {
        self.inner.moved(stage).await
    }
    async fn set_moved(&self, stage: &StageId, to: Option<&str>) -> Result<(), StoreError> {
        self.write()?;
        self.inner.set_moved(stage, to).await
    }
    async fn migrated(&self, stage: &StageId, from: &str) -> Result<(), StoreError> {
        self.write()?;
        self.inner.migrated(stage, from).await
    }
    async fn force_unlock(&self, stage: &StageId) -> Result<Option<String>, StoreError> {
        self.inner.force_unlock(stage).await
    }
}

pub fn stage() -> StageId {
    StageId::new("app", "test").unwrap()
}

/// A fake account, a state store and deterministic instance ids.
#[derive(Default)]
pub struct World {
    pub cloud: std::rc::Rc<Cloudflare>,
    pub store: MemoryStore,
    ids: std::rc::Rc<Cell<u64>>,
    /// The state key every engine made here opens the stage with: a sealed world.
    pub key: Option<Key>,
}

impl World {
    /// A world with no state on `cloud`, as if another world's state were lost.
    pub fn on(cloud: std::rc::Rc<Cloudflare>) -> Self {
        Self { cloud, ..Self::default() }
    }

    /// A world whose state is sealed with a random key.
    pub fn sealed() -> Self {
        Self { key: Some(Key::generate().unwrap()), ..Self::default() }
    }

    /// The API, without retries: tests inject every failure themselves.
    pub fn api(&self) -> Api {
        Api::with_retry(Fake(self.cloud.clone()), Retry::none())
    }

    pub fn engine_on<S: StateStore>(&self, store: S, api: &Api) -> Engine<S> {
        let ids = self.ids.clone();
        let engine = Engine::new(store, providers(api)).with_instance_ids(move |_| {
            ids.set(ids.get() + 1);
            // Eight characters, like real suffixes, so `base` strips them.
            format!("i{:07}", ids.get())
        });
        match &self.key {
            Some(key) => engine.with_state_key(StateKey::new(key.clone())),
            None => engine,
        }
    }

    pub fn engine(&self) -> Engine<&MemoryStore> {
        self.engine_on(&self.store, &self.api())
    }

    /// What `drift` reports for the stage.
    pub fn drift(&self) -> Drift {
        pollster::block_on(self.engine().drift(&stage(), &[])).unwrap()
    }
}

/// The detail lines of the step for `fqn`.
pub fn details<'a>(plan: &'a Plan, fqn: &str) -> Vec<&'a str> {
    let step = plan.steps().iter().find(|s| s.fqn == fqn).unwrap();
    step.details.iter().map(|d| d.text.as_str()).collect()
}

/// Plan and apply `program` (or a destroy) on `engine`.
pub fn run<S: StateStore>(
    engine: &Engine<S>,
    program: Option<&dyn Fn(&mut Stack)>,
) -> Result<(Plan, Report), Error> {
    run_with(engine, program, PlanOptions::default())
}

/// [`run`], planning with `options` (`--refresh`, `--adopt`).
pub fn run_with<S: StateStore>(
    engine: &Engine<S>,
    program: Option<&dyn Fn(&mut Stack)>,
    options: PlanOptions,
) -> Result<(Plan, Report), Error> {
    pollster::block_on(async {
        let session = engine.open(&stage()).await?;
        let plan = match program {
            Some(program) => {
                let mut stack = session.stack().await;
                program(&mut stack);
                session.plan_with_options(&stack, &[], options).await?
            }
            None => session.plan_destroy().await?,
        };
        let report = session.apply(&plan).await?;
        Ok((plan, report))
    })
}
