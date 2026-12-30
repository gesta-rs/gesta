//! Code the Infrastructure pages include.
//!
//! The Cloudflare programs are planned against a [`MemoryStore`] with the real providers: planning
//! sends no requests, so no account is needed. Everything that applies runs against a small fake
//! cloud defined here, through the same engine and command line a real deploy uses.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::process::ExitCode;
use std::rc::Rc;

use gesta_iac::seal::{Key, KeyWrapper, StateKey};
use gesta_iac::secrets::{Command, DotEnv, SecretSource};
use gesta_iac::{
    Cli, Cx, Diff, Engine, GeneratedSecret, Input, LocalFileStore, Lock, MemoryStore, Observed,
    Owner, Prior, Provider, ProviderError, Providers, Removal, Resource, ResourceState, Secret,
    Stack, StageAddress, StateStore, Status, StoreError,
};
use gesta_iac_cloudflare::{
    Api, D1Database, Module, Queue, QueueConsumer, R2Bucket, WorkerScript, providers, render_dev,
    write_dev,
};
use gesta_sqlite_migrations::Migration;
use pollster::FutureExt as _;
use serde::{Deserialize, Serialize};
use serde_json::json;

// ---- a Cloudflare program ------------------------------------------------------------------

// ANCHOR: schema
const SCHEMA: Migration =
    Migration { name: "0001_orders.sql", sql: "CREATE TABLE orders (id TEXT PRIMARY KEY);" };
// ANCHOR_END: schema

const WORKER_JS: &str = "export class Carts { async fetch() { return new Response('cart') } }
export default { async fetch() { return new Response('hi') }, async queue() {} }";

// ANCHOR: program
fn shop(stack: &mut Stack) {
    let orders = stack.add("orders", D1Database::default().migrations(&[SCHEMA]));
    let emails = stack.add("emails", Queue::default());
    let uploads = stack.add("uploads", R2Bucket::default());
    let worker = WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01")
        .durable_object("CARTS", "Carts")
        .d1("DB", &orders)
        .queue("EMAILS", &emails)
        .r2("UPLOADS", &uploads)
        .var("GREETING", "hello")
        .workers_dev(true);
    let api = stack.add("api", worker);
    stack.add("email-sender", QueueConsumer::new(&emails, &api));
    stack.output("url", api.output::<String>("url"));
}
// ANCHOR_END: program

mod binary {
    use super::*;

    // ANCHOR: main
    #[tokio::main(flavor = "current_thread")]
    async fn main() -> ExitCode {
        gesta_iac_cloudflare::run("shop", shop).await
    }
    // ANCHOR_END: main

    #[test]
    fn the_program_is_a_binary_main() {
        let _: fn() -> ExitCode = main;
    }
}

mod binary_with_secrets {
    use super::*;

    // ANCHOR: runner
    #[tokio::main(flavor = "current_thread")]
    async fn main() -> ExitCode {
        gesta_iac_cloudflare::Runner::new("shop").secrets(sources).run(shop).await
    }
    // ANCHOR_END: runner

    #[test]
    fn a_runner_with_secret_sources_is_a_binary_main() {
        let _: fn() -> ExitCode = main;
    }
}

mod binary_with_remote_state {
    use super::*;

    // ANCHOR: remote-runner
    use gesta_iac::StoreChoice;

    #[tokio::main(flavor = "current_thread")]
    async fn main() -> ExitCode {
        gesta_iac_cloudflare::Runner::new("shop")
            .secrets(sources)
            .backend(gesta_state_client::UrlStore)
            .backend(gesta_state_cloudflare::Opener::default())
            .state(StoreChoice::named("cloudflare", None))
            .run(shop)
            .await
    }
    // ANCHOR_END: remote-runner

    #[test]
    fn a_runner_with_remote_state_is_a_binary_main() {
        let _: fn() -> ExitCode = main;
        assert_eq!("cloudflare".parse::<StoreChoice>(), Ok(StoreChoice::named("cloudflare", None)));
    }
}

fn dev() -> StageAddress {
    StageAddress::in_default("shop", "dev").unwrap()
}

#[test]
fn a_program_declares_resources_and_the_references_between_them() {
    let mut stack = Stack::new(dev());
    shop(&mut stack);
    assert!(stack.errors().is_empty(), "{:?}", stack.errors());

    // ANCHOR: graph
    let upstream: Vec<(&str, Vec<&str>)> = stack
        .resources()
        .iter()
        .map(|r| (r.fqn.as_str(), r.upstream.iter().map(String::as_str).collect()))
        .collect();
    assert_eq!(
        upstream,
        [
            ("orders", vec![]),
            ("emails", vec![]),
            ("uploads", vec![]),
            ("api", vec!["emails", "orders", "uploads"]),
            ("email-sender", vec!["api", "emails"]),
        ]
    );
    // ANCHOR_END: graph

    // A reference is a JSON sentinel in the props until the engine resolves it.
    let api = &stack.resources()[3];
    assert_eq!(
        api.props["bindings"][1],
        json!({ "type": "d1", "name": "DB",
                "database_id": { "$gesta:ref": { "target": "Cloudflare.D1Database=orders",
                    "fqn": "orders", "path": ["id"] } } })
    );
}

#[test]
fn a_first_plan_creates_everything_and_needs_no_account() {
    // Planning only diffs: no provider call, so the API needs no token here.
    let engine = Engine::new(MemoryStore::new(), providers(&Api::from_env()));
    let session = engine.open(&dev()).block_on().unwrap();
    let mut stack = session.stack().block_on();
    shop(&mut stack);
    let plan = session.plan(&stack).block_on().unwrap();
    assert_eq!(
        plan.to_string(),
        "\
Plan for default/shop/dev:
  + create                     orders        Cloudflare.D1Database
  + create                     emails        Cloudflare.Queue
  + create                     uploads       Cloudflare.R2Bucket
  + create                     api           Cloudflare.WorkerScript
  + create                     email-sender  Cloudflare.QueueConsumer
5 to create, 0 to update, 0 to replace, 0 to delete, 0 unchanged.
"
    );
}

#[test]
fn mistakes_are_reported_together_when_planning() {
    let mut elsewhere = Stack::new(dev());
    let foreign = elsewhere.add("elsewhere", Queue::default());
    let engine = Engine::new(MemoryStore::new(), providers(&Api::from_env()));
    let session = engine.open(&dev()).block_on().unwrap();
    let mut stack = session.stack().block_on();
    stack.add("bad id", Queue::default());
    stack.add("emails", Queue::default());
    stack.add("emails", Queue::default());
    let api =
        stack.add("api", WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01"));
    stack.add("sender", QueueConsumer::new(&foreign, &api));
    let error = session.plan(&stack).block_on().unwrap_err().to_string();
    assert_eq!(
        error,
        "\
the stack is invalid:
  - invalid resource id \"bad id\": may only contain ASCII letters, digits, '-' and '_'
  - resource \"emails\" is declared twice at Cloudflare.Queue=emails
  - sender references \"elsewhere\" from another evaluation"
    );
}

// ---- a resource and its provider, in a fake cloud ------------------------------------------

/// Something in the fake cloud: a bucket, or a site or trigger on a bucket.
#[derive(Clone, Debug)]
struct Thing {
    kind: &'static str,
    name: String,
    bucket: Option<String>,
    setting: String,
}

/// A fake cloud. Like a real one, it refuses to delete a bucket something still uses, so an
/// engine that ordered work wrongly would fail here.
#[derive(Default)]
struct Cloud {
    things: RefCell<BTreeMap<String, Thing>>,
    next_id: Cell<u32>,
    /// What took effect, in order: `"create bucket photos"`.
    log: RefCell<Vec<String>>,
    /// Resources whose next call fails before it takes effect.
    failing: RefCell<BTreeSet<String>>,
}

impl Cloud {
    fn fail_next(&self, fqn: &str) {
        self.failing.borrow_mut().insert(fqn.to_owned());
    }

    fn check(&self, cx: &Cx) -> Result<(), ProviderError> {
        if self.failing.borrow_mut().remove(cx.fqn()) {
            return Err(ProviderError::new("the cloud is unavailable"));
        }
        Ok(())
    }

    /// The thing with `id` if it exists, else the one called `name`.
    fn find(&self, id: Option<&str>, name: &str) -> Option<String> {
        let things = self.things.borrow();
        id.filter(|id| things.contains_key(*id))
            .map(str::to_owned)
            .or_else(|| things.iter().find(|(_, t)| t.name == name).map(|(id, _)| id.clone()))
    }

    fn thing(&self, id: &str) -> Option<Thing> {
        self.things.borrow().get(id).cloned()
    }

    fn create(&self, cx: &Cx, thing: Thing) -> Result<String, ProviderError> {
        if let Some(bucket) = &thing.bucket
            && self.thing(bucket).is_none()
        {
            return Err(ProviderError::new(format!("no bucket {bucket}")));
        }
        self.next_id.set(self.next_id.get() + 1);
        let id = format!("{}{}", &thing.kind[..1], self.next_id.get());
        self.log.borrow_mut().push(format!("create {} {}", thing.kind, cx.fqn()));
        self.things.borrow_mut().insert(id.clone(), thing);
        Ok(id)
    }

    fn update(&self, cx: &Cx, id: &str, bucket: Option<String>, setting: &str) {
        if let Some(thing) = self.things.borrow_mut().get_mut(id) {
            thing.bucket = bucket;
            thing.setting = setting.to_owned();
            self.log.borrow_mut().push(format!("update {} {}", thing.kind, cx.fqn()));
        }
    }

    fn delete(&self, cx: &Cx, id: Option<&str>, name: &str) -> Result<(), ProviderError> {
        let Some(id) = self.find(id, name) else { return Ok(()) };
        if let Some((_, user)) =
            self.things.borrow().iter().find(|(_, t)| t.bucket.as_deref() == Some(id.as_str()))
        {
            return Err(ProviderError::new(format!("{name} is in use by {}", user.name)));
        }
        if let Some(thing) = self.things.borrow_mut().remove(&id) {
            self.log.borrow_mut().push(format!("delete {} {}", thing.kind, cx.fqn()));
        }
        Ok(())
    }

    fn take_log(&self) -> Vec<String> {
        std::mem::take(&mut *self.log.borrow_mut())
    }
}

// ANCHOR: resource
/// A storage bucket. The type is its props: what a program declares.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Bucket {
    region: String,
    /// A fixed name; by default one is derived from the stack, stage and id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
}

/// What the cloud reports once a bucket exists.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct BucketAttrs {
    id: String,
    name: String,
}

impl Resource for Bucket {
    const TYPE: &'static str = "Example.Bucket";
    type Attrs = BucketAttrs;
}
// ANCHOR_END: resource

impl Bucket {
    fn new(region: &str) -> Self {
        Self { region: region.into(), name: None }
    }
}

// ANCHOR: provider
struct Buckets(Rc<Cloud>);

impl Provider<Bucket> for Buckets {
    // An update never changes these, so plans can resolve references to them.
    const STABLE_ATTRS: &'static [&'static str] = &["id", "name"];

    fn diff(&self, news: &Bucket, olds: &Bucket, _attrs: Option<&BucketAttrs>) -> Diff {
        if news.region == olds.region && news.name == olds.name {
            return Diff::of(news, olds);
        }
        // A bucket cannot move. A fixed name cannot be held twice, so that copy goes first.
        Diff::Replace { delete_first: news.name.is_some() && news.name == olds.name }
    }

    /// Find the bucket without changing anything: by its recorded id, else by its name.
    async fn read(
        &self,
        cx: &Cx,
        props: &Bucket,
        attrs: Option<&BucketAttrs>,
    ) -> Result<Observed<BucketAttrs>, ProviderError> {
        // A name derived from a new instance id cannot be taken yet: no need to ask.
        if attrs.is_none() && props.name.is_none() && cx.fresh() {
            return Ok(Observed::Gone);
        }
        self.0.check(cx)?;
        let name = props.name.clone().unwrap_or_else(|| cx.physical_name(63));
        let Some(id) = self.0.find(attrs.map(|a| a.id.as_str()), &name) else {
            return Ok(Observed::Gone);
        };
        // The recorded bucket, or a derived name, is this stage's. A bucket found under a fixed
        // name carries no marker of whose it is.
        let ours = attrs.is_some_and(|a| a.id == id) || props.name.is_none();
        let owner = if ours { Owner::Ours } else { Owner::Unmarked };
        Ok(Observed::Found { attrs: BucketAttrs { id, name }, owner })
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &Bucket,
        prior: Option<Prior<'_, Bucket>>,
    ) -> Result<BucketAttrs, ProviderError> {
        self.0.check(cx)?;
        let name = news.name.clone().unwrap_or_else(|| cx.physical_name(63));
        // Observe: the recorded bucket, else one under this name, which must be this stage's
        // (an interrupted run's) unless the deploy adopts.
        let id = match self.read(cx, news, prior.map(|p| p.attrs)).await? {
            Observed::Found { attrs, owner } => {
                cx.claim(&format!("bucket {name}"), &owner)?;
                attrs.id
            }
            // Ensure it exists.
            Observed::Gone => {
                let bucket = Thing {
                    kind: "bucket",
                    name: name.clone(),
                    bucket: None,
                    setting: news.region.clone(),
                };
                self.0.create(cx, bucket)?
            }
        };
        // Sync: a region cannot change in place (the diff plans a replace instead).
        Ok(BucketAttrs { id, name })
    }

    async fn delete(
        &self,
        cx: &Cx,
        props: &Bucket,
        attrs: Option<&BucketAttrs>,
    ) -> Result<(), ProviderError> {
        self.0.check(cx)?;
        let name = props.name.clone().unwrap_or_else(|| cx.physical_name(63));
        // A bucket that is already gone is success.
        self.0.delete(cx, attrs.map(|a| a.id.as_str()), &name)
    }
}
// ANCHOR_END: provider

/// A site served from a bucket. It can switch buckets in place.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Site {
    bucket: Input<String>,
    title: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct SiteAttrs {
    id: String,
    url: String,
    title: String,
}

impl Resource for Site {
    const TYPE: &'static str = "Example.Site";
    type Attrs = SiteAttrs;
}

struct Sites(Rc<Cloud>);

impl Provider<Site> for Sites {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "url"];

    async fn read(
        &self,
        cx: &Cx,
        _props: &Site,
        attrs: Option<&SiteAttrs>,
    ) -> Result<Observed<SiteAttrs>, ProviderError> {
        let name = cx.physical_name(63);
        Ok(match self.0.find(attrs.map(|a| a.id.as_str()), &name) {
            Some(id) if attrs.is_some() || !cx.fresh() => {
                let url = format!("https://{name}.example");
                let title = self.0.thing(&id).map(|t| t.setting).unwrap_or_default();
                Observed::Found { attrs: SiteAttrs { id, url, title }, owner: Owner::Ours }
            }
            _ => Observed::Gone,
        })
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &Site,
        prior: Option<Prior<'_, Site>>,
    ) -> Result<SiteAttrs, ProviderError> {
        self.0.check(cx)?;
        let bucket = news.bucket.get()?.clone();
        let name = cx.physical_name(63);
        let id = match self.0.find(prior.map(|p| p.attrs.id.as_str()), &name) {
            Some(id) => {
                self.0.update(cx, &id, Some(bucket), &news.title);
                id
            }
            None => {
                let site = Thing {
                    kind: "site",
                    name: name.clone(),
                    bucket: Some(bucket),
                    setting: news.title.clone(),
                };
                self.0.create(cx, site)?
            }
        };
        Ok(SiteAttrs { id, url: format!("https://{name}.example"), title: news.title.clone() })
    }

    async fn delete(
        &self,
        cx: &Cx,
        _props: &Site,
        attrs: Option<&SiteAttrs>,
    ) -> Result<(), ProviderError> {
        self.0.check(cx)?;
        self.0.delete(cx, attrs.map(|a| a.id.as_str()), &cx.physical_name(63))
    }
}

/// Fires on uploads to one bucket. The cloud cannot move a trigger to another bucket.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Trigger {
    bucket: Input<String>,
    event: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct TriggerAttrs {
    id: String,
}

impl Resource for Trigger {
    const TYPE: &'static str = "Example.Trigger";
    type Attrs = TriggerAttrs;
}

struct Triggers(Rc<Cloud>);

impl Provider<Trigger> for Triggers {
    async fn read(
        &self,
        cx: &Cx,
        _props: &Trigger,
        attrs: Option<&TriggerAttrs>,
    ) -> Result<Observed<TriggerAttrs>, ProviderError> {
        let name = cx.physical_name(63);
        Ok(match self.0.find(attrs.map(|a| a.id.as_str()), &name) {
            Some(id) if attrs.is_some() || !cx.fresh() => {
                Observed::Found { attrs: TriggerAttrs { id }, owner: Owner::Ours }
            }
            _ => Observed::Gone,
        })
    }

    fn diff(&self, news: &Trigger, olds: &Trigger, _attrs: Option<&TriggerAttrs>) -> Diff {
        match &news.bucket {
            // Not known yet: this provider leaves the decision to the apply.
            Input::Ref(_) => Diff::of(news, olds),
            bucket if *bucket != olds.bucket => Diff::Replace { delete_first: false },
            _ => Diff::of(news, olds),
        }
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &Trigger,
        prior: Option<Prior<'_, Trigger>>,
    ) -> Result<TriggerAttrs, ProviderError> {
        self.0.check(cx)?;
        let bucket = news.bucket.get()?.clone();
        let name = cx.physical_name(63);
        let id = match self.0.find(prior.map(|p| p.attrs.id.as_str()), &name) {
            Some(id) => {
                if self.0.thing(&id).and_then(|t| t.bucket).as_deref() != Some(bucket.as_str()) {
                    return Err(ProviderError::new("a trigger cannot move to another bucket"));
                }
                self.0.update(cx, &id, Some(bucket), &news.event);
                id
            }
            None => {
                let trigger = Thing {
                    kind: "trigger",
                    name,
                    bucket: Some(bucket),
                    setting: news.event.clone(),
                };
                self.0.create(cx, trigger)?
            }
        };
        Ok(TriggerAttrs { id })
    }

    async fn delete(
        &self,
        cx: &Cx,
        _props: &Trigger,
        attrs: Option<&TriggerAttrs>,
    ) -> Result<(), ProviderError> {
        self.0.check(cx)?;
        self.0.delete(cx, attrs.map(|a| a.id.as_str()), &cx.physical_name(63))
    }
}

/// The fake cloud, a state store, and instance ids `i0001`, `i0002`, … shared by every engine.
#[derive(Default)]
struct World {
    cloud: Rc<Cloud>,
    store: MemoryStore,
    ids: Rc<Cell<u32>>,
}

impl World {
    // ANCHOR: providers
    fn providers(&self) -> Providers {
        Providers::new()
            .with::<Bucket>(Buckets(self.cloud.clone()))
            .with::<Site>(Sites(self.cloud.clone()))
            .with::<Trigger>(Triggers(self.cloud.clone()))
    }
    // ANCHOR_END: providers

    fn engine_on<S: StateStore>(&self, store: S) -> Engine<S> {
        let ids = self.ids.clone();
        Engine::new(store, self.providers()).with_instance_ids(move |_| {
            ids.set(ids.get() + 1);
            format!("i{:04}", ids.get())
        })
    }

    /// Run the command line (`args`, with `--stage dev`) for `program`, answering `y`.
    async fn cli(&self, program: &dyn Fn(&mut Stack), args: &str) -> (u8, String) {
        self.cli_on(&self.store, program, args).await
    }

    async fn cli_on<S: StateStore>(
        &self,
        store: S,
        program: &dyn Fn(&mut Stack),
        args: &str,
    ) -> (u8, String) {
        let engine = self.engine_on(store);
        let cli = Cli::new("shop", &engine, program);
        let args: Vec<String> =
            args.split_whitespace().chain(["--stage", "dev"]).map(str::to_owned).collect();
        let mut input = std::io::Cursor::new(b"y\n".to_vec());
        let mut out = Vec::new();
        let code = cli.run(&args, |_| None, &mut input, &mut out).await;
        (code, String::from_utf8(out).unwrap())
    }

    fn row(&self, fqn: &str) -> ResourceState {
        let rows = self.engine_on(&self.store).read(&dev()).block_on().unwrap();
        rows.into_iter().find(|r| r.fqn == fqn).unwrap()
    }
}

// ---- plan and apply ------------------------------------------------------------------------

// ANCHOR: v1
fn v1(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("eu"));
    stack.add("site", Site { bucket: photos.output("id"), title: "Shop".into() });
    stack.add("logs", Bucket::new("eu"));
    stack.add("archive", Bucket { name: Some("shop-archive".into()), ..Bucket::new("eu") });
    stack.add("assets", Bucket::new("eu"));
}
// ANCHOR_END: v1

// ANCHOR: v2
fn v2(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("us")); // moves: a replace
    stack.add("site", Site { bucket: photos.output("id"), title: "Shop".into() });
    // logs is gone: a delete
    stack.add("archive", Bucket { name: Some("shop-archive".into()), ..Bucket::new("us") });
    stack.add("assets", Bucket::new("eu")); // unchanged
    stack.add("cache", Bucket::new("eu")); // new: a create
}
// ANCHOR_END: v2

#[tokio::test]
async fn a_plan_shows_every_kind_of_change() {
    let world = World::default();
    let (code, _) = world.cli(&v1, "deploy --yes").await;
    assert_eq!(code, 0);
    let (code, out) = world.cli(&v1, "deploy").await;
    assert_eq!(
        (code, out.as_str()),
        (0, "Plan for default/shop/dev:\n  No changes (5 unchanged).\n")
    );

    let (code, out) = world.cli(&v2, "plan").await;
    assert_eq!(code, 0, "{out}");
    assert_eq!(
        out,
        "\
Plan for default/shop/dev:
  ± replace                    photos   Example.Bucket
  ~ update                     site     Example.Site  (known after apply: photos.id)
  ± replace (delete first)     archive  Example.Bucket
  + create                     cache    Example.Bucket
  - delete                     logs     Example.Bucket
1 to create, 1 to update, 2 to replace, 1 to delete, 1 unchanged.
"
    );
}

#[tokio::test]
async fn a_deploy_applies_in_dependency_order_and_deletes_last() {
    let world = World::default();
    world.cli(&v1, "deploy --yes").await;
    world.cloud.take_log();

    let (code, out) = world.cli(&v2, "deploy --yes").await;
    assert_eq!(code, 0, "{out}");
    assert!(
        out.ends_with(
            "\
  ± replace                    photos   done
  ~ update                     site     done
  ± replace (delete first)     archive  done
  + create                     cache    done
  - delete                     logs     done
  - delete 1 old copy          photos   done
6 done, 0 failed, 0 blocked, 0 deferred.
"
        ),
        "{out}"
    );
    let log = world.cloud.take_log();
    let at = |entry: &str| log.iter().position(|l| l == entry).unwrap_or_else(|| panic!("{log:?}"));
    // The new photos bucket exists before the site moves to it; the old one goes after.
    assert!(at("create bucket photos") < at("update site site"));
    assert!(at("update site site") < at("delete bucket photos"));
    // A fixed name: the old archive is deleted before the new one is made.
    assert!(at("delete bucket archive") < at("create bucket archive"));
    // Deletes come last.
    assert!(at("create bucket cache") < at("delete bucket logs"));
}

fn uploads_on(region: &'static str) -> impl Fn(&mut Stack) {
    move |stack: &mut Stack| {
        let photos = stack.add("photos", Bucket::new(region));
        stack.add("on-upload", Trigger { bucket: photos.output("id"), event: "put".into() });
    }
}

#[tokio::test]
async fn the_plan_is_a_ceiling() {
    let world = World::default();
    world.cli(&uploads_on("eu"), "deploy --yes").await;

    // The trigger's provider cannot see the new bucket's id, so it plans an update. Once the id
    // is known, the trigger needs a replace: more than planned, so it is not done.
    let (code, out) = world.cli(&uploads_on("us"), "deploy --yes").await;
    assert_eq!(code, 1, "{out}");
    assert_eq!(
        out,
        "\
Plan for default/shop/dev:
  ± replace                    photos     Example.Bucket
  ~ update                     on-upload  Example.Trigger  (known after apply: photos.id)
0 to create, 1 to update, 1 to replace, 0 to delete, 0 unchanged.
  ± replace                    photos     done
  ~ update                     on-upload  NOT DONE: it would replace, which the plan did not show; plan again to review it
  - delete 1 old copy          photos     deferred (an earlier step failed)
1 done, 0 failed, 0 blocked, 1 deferred, 1 need a new plan.
"
    );

    // The next plan knows the id, and shows the replace for approval.
    let (code, out) = world.cli(&uploads_on("us"), "plan").await;
    assert_eq!(code, 0, "{out}");
    assert_eq!(
        out,
        "\
Plan for default/shop/dev:
  ± replace                    on-upload  Example.Trigger
  - delete 1 old copy          photos     Example.Bucket
0 to create, 0 to update, 1 to replace, 0 to delete, 1 with old copies to delete, 1 unchanged.
"
    );
    let (code, _) = world.cli(&uploads_on("us"), "deploy --yes").await;
    assert_eq!(code, 0);
}

#[tokio::test]
async fn a_failure_blocks_what_depends_on_it_and_defers_deletes() {
    let world = World::default();
    world.cli(&v1, "deploy --yes").await;

    world.cloud.fail_next("photos");
    let (code, out) = world.cli(&v2, "deploy --yes").await;
    assert_eq!(code, 1, "{out}");
    assert!(
        out.ends_with(
            "\
  ± replace                    photos   FAILED: the cloud is unavailable
  ~ update                     site     blocked by photos
  ± replace (delete first)     archive  done
  + create                     cache    done
  - delete                     logs     deferred (an earlier step failed)
  - delete 1 old copy          photos   deferred (an earlier step failed)
2 done, 1 failed, 1 blocked, 2 deferred.
"
        ),
        "{out}"
    );

    // The next run picks up where this one stopped.
    let (code, out) = world.cli(&v2, "plan").await;
    assert_eq!(code, 0, "{out}");
    assert_eq!(
        out,
        "\
Plan for default/shop/dev:
  ± replace                    photos   Example.Bucket  (resuming: left Replacing)
  ~ update                     site     Example.Site  (known after apply: photos.id)
  - delete                     logs     Example.Bucket
  - delete 1 old copy          photos   Example.Bucket
0 to create, 1 to update, 1 to replace, 1 to delete, 1 with old copies to delete, 3 unchanged.
"
    );
    let (code, out) = world.cli(&v2, "deploy --yes").await;
    assert_eq!(code, 0, "{out}");
}

// ---- state ---------------------------------------------------------------------------------

/// A fresh directory under the system's temporary directory, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let nanos =
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("gesta-docs-{name}-{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn state_is_one_file_per_resource() {
    let dir = TempDir::new("state");
    let world = World::default();
    let store = LocalFileStore::new(dir.0.join(".gesta/state"));
    let nested = |stack: &mut Stack| {
        let photos = stack.add("photos", Bucket::new("eu"));
        stack.add("web/site", Site { bucket: photos.output("id"), title: "Shop".into() });
    };
    let (code, out) = world.cli_on(&store, &nested, "deploy --yes").await;
    assert_eq!(code, 0, "{out}");

    let stage_dir = dir.0.join(".gesta/state/shop/dev");
    let mut files: Vec<String> = std::fs::read_dir(&stage_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    assert_eq!(files, [".outputs.json", "photos.json", "web.site.json"]);
    assert_eq!(
        std::fs::read_to_string(stage_dir.join("web.site.json")).unwrap(),
        r#"{
  "format": 2,
  "fqn": "web/site",
  "resource_type": "Example.Site",
  "instance_id": "i0002",
  "status": "created",
  "props": {
    "bucket": "b1",
    "title": "Shop"
  },
  "attrs": {
    "id": "s2",
    "title": "Shop",
    "url": "https://shop-dev-web-site-i0002.example"
  },
  "upstream": [
    "photos"
  ]
}"#
    );
}

/// A store whose writes fail after the first `writes`, as if the process died there.
struct Crashing<'a> {
    inner: &'a MemoryStore,
    writes: Cell<usize>,
}

impl Crashing<'_> {
    fn write(&self) -> Result<(), StoreError> {
        match self.writes.get() {
            0 => Err(StoreError::Io { at: "memory".into(), message: "the process died".into() }),
            n => {
                self.writes.set(n - 1);
                Ok(())
            }
        }
    }
}

impl StateStore for Crashing<'_> {
    async fn lock(&self, stage: &StageAddress, holder: &str) -> Result<Lock<'_>, StoreError> {
        self.inner.lock(stage, holder).await
    }
    async fn list(&self, stage: &StageAddress) -> Result<BTreeMap<String, Vec<u8>>, StoreError> {
        self.inner.list(stage).await
    }
    async fn put(&self, stage: &StageAddress, fqn: &str, row: &[u8]) -> Result<(), StoreError> {
        self.write()?;
        self.inner.put(stage, fqn, row).await
    }
    async fn delete(&self, stage: &StageAddress, fqn: &str) -> Result<(), StoreError> {
        self.write()?;
        self.inner.delete(stage, fqn).await
    }
    async fn keyring(&self, stage: &StageAddress) -> Result<Option<Vec<u8>>, StoreError> {
        self.inner.keyring(stage).await
    }
    async fn put_keyring(&self, stage: &StageAddress, keyring: &[u8]) -> Result<(), StoreError> {
        self.write()?;
        self.inner.put_keyring(stage, keyring).await
    }
    async fn outputs(&self, stage: &StageAddress) -> Result<Option<Vec<u8>>, StoreError> {
        self.inner.outputs(stage).await
    }
    async fn put_outputs(&self, stage: &StageAddress, record: &[u8]) -> Result<(), StoreError> {
        self.write()?;
        self.inner.put_outputs(stage, record).await
    }
    async fn delete_outputs(&self, stage: &StageAddress) -> Result<(), StoreError> {
        self.write()?;
        self.inner.delete_outputs(stage).await
    }
    async fn moved(&self, stage: &StageAddress) -> Result<Option<String>, StoreError> {
        self.inner.moved(stage).await
    }
    async fn set_moved(&self, stage: &StageAddress, to: Option<&str>) -> Result<(), StoreError> {
        self.write()?;
        self.inner.set_moved(stage, to).await
    }
    async fn migrated(&self, stage: &StageAddress, from: &str) -> Result<(), StoreError> {
        self.write()?;
        self.inner.migrated(stage, from).await
    }
    async fn force_unlock(&self, stage: &StageAddress) -> Result<Option<String>, StoreError> {
        self.inner.force_unlock(stage).await
    }
}

#[tokio::test]
async fn an_interrupted_deploy_resumes_without_duplicating() {
    let world = World::default();
    let program = |stack: &mut Stack| {
        stack.add("photos", Bucket::new("eu"));
    };
    // ANCHOR: crash
    // The `creating` row is written, the bucket is made, and the process dies before it can
    // record `created`.
    let crashing = Crashing { inner: &world.store, writes: Cell::new(1) };
    let (code, out) = world.cli_on(&crashing, &program, "deploy --yes").await;
    assert_eq!(code, 1, "{out}");
    let row = world.row("photos");
    assert_eq!((row.status, row.attrs), (Status::Creating, None));

    // The next run resumes with the same instance id, so the provider finds the bucket by its
    // name instead of making a second one.
    let (code, out) = world.cli(&program, "deploy --yes").await;
    assert_eq!(code, 0, "{out}");
    assert!(out.contains(
        "+ create                     photos  Example.Bucket  (resuming: left Creating)"
    ));
    assert_eq!(world.row("photos").instance_id, row.instance_id);
    assert_eq!(world.cloud.take_log(), ["create bucket photos"]);
    // ANCHOR_END: crash
}

#[tokio::test]
async fn a_lock_left_by_a_dead_run_is_removed_with_unlock() {
    let dir = TempDir::new("lock");
    let world = World::default();
    let store = LocalFileStore::new(dir.0.join(".gesta/state"));
    // A run that died holding the lock.
    std::mem::forget(world.engine_on(&store).open(&dev()).block_on().unwrap());

    let (code, out) = world.cli_on(&store, &v1, "plan").await;
    assert_eq!(code, 1, "{out}");
    assert!(out.starts_with("error: default/shop/dev is locked by process "), "{out}");
    assert!(
        out.ends_with(
            "/.gesta/state/shop/dev/.lock); if that run is no longer running, unlock it\n"
        ),
        "{out}"
    );

    let (code, out) = world.cli_on(&store, &v1, "unlock").await;
    assert_eq!(code, 0, "{out}");
    assert!(out.starts_with("Unlocked default/shop/dev, held by process "), "{out}");
    assert_eq!(world.cli_on(&store, &v1, "plan").await.0, 0);
}

#[test]
fn secrets_are_kept_as_a_name_and_a_hash() {
    // ANCHOR: secret
    let key = Secret::new("API_KEY", "a-long-random-value-0123456789");
    let worker =
        WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01").secret("API_KEY", key);
    let props = serde_json::to_string(&worker).unwrap();
    assert!(props.contains(r#""secret":{"name":"API_KEY","sha256":""#));
    assert!(!props.contains("a-long-random-value"));
    // ANCHOR_END: secret
}

// ---- secret sources ------------------------------------------------------------------------

// ANCHOR: sources
fn sources(stage: &StageAddress) -> Vec<Box<dyn SecretSource>> {
    vec![
        DotEnv::file(format!(".env.{}", stage.stage())).optional().into(),
        Command::new("op", ["read", "op://shop/{key}/credential"])
            .keys(["API_KEY", "STRIPE_KEY"])
            .into(),
    ]
}
// ANCHOR_END: sources

#[test]
fn sources_are_built_per_stage() {
    let described: Vec<String> = sources(&dev()).iter().map(|s| s.describe()).collect();
    assert_eq!(
        described,
        ["dotenv .env.dev", "command op read op://shop/{key}/credential (for API_KEY, STRIPE_KEY)"]
    );
}

// ---- sealed state --------------------------------------------------------------------------

mod key_services {
    use super::*;

    // ANCHOR: key-services
    fn keys(stage: &StageAddress) -> Vec<Box<dyn KeyWrapper>> {
        vec![Keeper::new(format!("gesta-{}", stage.stage())).into()]
    }

    #[tokio::main(flavor = "current_thread")]
    async fn main() -> ExitCode {
        gesta_iac_cloudflare::Runner::new("shop").key_wrappers(keys).run(shop).await
    }
    // ANCHOR_END: key-services

    // ANCHOR: keeper
    use gesta_iac::http::{self, Http, Request};
    use gesta_iac::kms::{Encrypted, KeyService, ServiceError, Zeroizing};
    use gesta_iac::seal::Context;
    use gesta_iac::secrets::{LocalBoxFuture, setting};

    /// A key of our own key server, which answers `POST /keys/{key}/encrypt` and `/decrypt`. It
    /// answers 422 to a ciphertext that another key made or that was changed.
    struct Keeper {
        key: String,
        url: Option<String>,
        token: Option<String>,
    }

    impl Keeper {
        fn new(key: impl Into<String>) -> Self {
            Self { key: key.into(), url: None, token: None }
        }
    }
    // ANCHOR_END: keeper

    // ANCHOR: keeper-ask
    impl Keeper {
        async fn ask(
            &self,
            action: &str,
            context: &Context<'_>,
            bytes: &[u8],
        ) -> Result<Vec<u8>, ServiceError> {
            let (Some(url), Some(token)) = (&self.url, &self.token) else {
                return Err(ServiceError::Unavailable("set KEEPER_URL and KEEPER_TOKEN".into()));
            };
            let send = async {
                // Keeper's own policy says who may use a key for which stage.
                let stage =
                    [("stack", context.stage.stack_name()), ("stage", context.stage.stage())];
                let url = http::url(url, &["keys", &self.key, action], &stage)?;
                let request = Request::post(url, json!(bytes).to_string()).bearer(token);
                Http::new()?.send(&request, |answer| answer.status() >= 500).await
            };
            let answer = send.await.map_err(ServiceError::Unavailable)?;
            // Only a refusal's body may be quoted: a 200 can hold the plaintext.
            let refusal = || answer.error(&String::from_utf8_lossy(answer.body()));
            match answer.status() {
                200 => answer.json().map_err(ServiceError::Unavailable),
                422 => Err(ServiceError::Refused(refusal())),
                _ => Err(ServiceError::Unavailable(refusal())),
            }
        }
    }
    // ANCHOR_END: keeper-ask

    // ANCHOR: keeper-service
    impl KeyService for Keeper {
        fn service(&self) -> &'static str {
            "keeper"
        }

        fn describe(&self) -> String {
            format!("Keeper key {}", self.key)
        }

        fn key(&self) -> Option<String> {
            Some(self.key.clone())
        }

        fn prepare(&mut self, secrets: &dyn Fn(&str) -> Option<String>) {
            self.url = setting(secrets, "KEEPER_URL");
            self.token = secrets("KEEPER_TOKEN");
        }

        fn encrypt<'a>(
            &'a self,
            plaintext: &'a [u8],
            context: &'a Context<'a>,
        ) -> LocalBoxFuture<'a, Result<Encrypted, ServiceError>> {
            Box::pin(async move {
                Ok(Encrypted::new(&self.key, self.ask("encrypt", context, plaintext).await?))
            })
        }

        fn decrypt<'a>(
            &'a self,
            encrypted: &'a Encrypted,
            context: &'a Context<'a>,
        ) -> LocalBoxFuture<'a, Result<Option<Zeroizing<Vec<u8>>>, ServiceError>> {
            Box::pin(async move {
                let plaintext = self.ask("decrypt", context, &encrypted.ciphertext).await?;
                Ok(Some(Zeroizing::new(plaintext)))
            })
        }
    }
    // ANCHOR_END: keeper-service

    use fake_http::{Reply, Seen, Server};
    use gesta_iac::kms::Kms;

    #[test]
    fn a_runner_with_a_key_service_is_a_binary_main() {
        let _: fn() -> ExitCode = main;
        assert_eq!(keys(&dev())[0].describe(), "Keeper key gesta-dev");
    }

    /// Keeper itself: a ciphertext is the key's name, then the plaintext with its bits flipped.
    fn keeper(request: &Seen) -> Reply {
        if request.bearer() != Some("a-keeper-token") {
            return Reply::text(403, "text/plain", "this token may not use the key");
        }
        let path: Vec<&str> = request.path.split('/').collect();
        let bytes: Vec<u8> = serde_json::from_str(&request.body).unwrap();
        let flipped = |bytes: &[u8]| bytes.iter().map(|b| !b).collect::<Vec<u8>>();
        match path[..] {
            ["", "keys", key, "encrypt"] => {
                Reply::json(200, json!([key.as_bytes(), &flipped(&bytes)].concat()))
            }
            ["", "keys", key, "decrypt"] => match bytes.strip_prefix(key.as_bytes()) {
                Some(sealed) => Reply::json(200, json!(flipped(sealed))),
                None => Reply::text(422, "text/plain", "not a ciphertext of this key"),
            },
            _ => Reply::json(404, json!(null)),
        }
    }

    /// The engine a run makes: its key reads the run's sources before it is asked for anything.
    fn engine(key: &str, vars: &[(&str, &str)]) -> Engine<MemoryStore> {
        let mut key = Kms::new(Keeper::new(key));
        key.prepare(&|name| {
            vars.iter().find(|(var, _)| *var == name).map(|(_, value)| (*value).to_owned())
        });
        Engine::new(MemoryStore::new(), providers(&Api::from_env())).with_state_key(key)
    }

    #[tokio::test]
    async fn a_key_service_of_one_s_own_seals_a_stage_and_opens_it_again() {
        let server = Server::start(keeper);
        let vars = [("KEEPER_URL", server.url()), ("KEEPER_TOKEN", "a-keeper-token")];
        let first = engine("gesta-dev", &vars);
        assert_eq!(first.open(&dev()).await.unwrap().sealing(), gesta_iac::Sealing::SealedNow);
        let keyring = first.store().keyring(&dev()).await.unwrap().unwrap();

        let open = async |engine: Engine<MemoryStore>| {
            engine.store().put_keyring(&dev(), &keyring).await.unwrap();
            engine.open(&dev()).await.map(|session| session.sealing()).map_err(|e| e.to_string())
        };
        assert_eq!(open(engine("gesta-dev", &vars)).await, Ok(gesta_iac::Sealing::Sealed));
        let seen = server.seen();
        assert!(seen.iter().all(|r| r.query["stack"] == "shop" && r.query["stage"] == "dev"));

        // Another key passes over the wrapping: Keeper is not asked.
        let asked = server.seen().len();
        let error = open(engine("gesta-prod", &vars)).await.unwrap_err();
        assert!(error.contains("default/shop/dev, which holds keeper:"), "{error}");
        assert_eq!(server.seen().len(), asked);

        // A Keeper that lost the key, a token it does not know, and no token at all.
        let lost =
            Server::start(|_| Reply::text(422, "text/plain", "not a ciphertext of this key"));
        let elsewhere = [("KEEPER_URL", lost.url()), vars[1]];
        let error = open(engine("gesta-dev", &elsewhere)).await.unwrap_err();
        assert!(error.contains("422 Unprocessable"), "{error}");
        assert!(error.contains("not a ciphertext of this key"), "{error}");
        let strange = [vars[0], ("KEEPER_TOKEN", "another-token")];
        let error = open(engine("gesta-dev", &strange)).await.unwrap_err();
        assert!(error.contains("this token may not use the key"), "{error}");
        let error = open(engine("gesta-dev", &vars[..1])).await.unwrap_err();
        assert!(error.contains("set KEEPER_URL and KEEPER_TOKEN"), "{error}");
    }
}

/// An engine whose stages are sealed with `key`, as a library uses one without the command line.
fn sealed_engine(key: &str) -> Result<Engine<MemoryStore>, gesta_iac::seal::SealError> {
    // ANCHOR: state-key
    let engine = Engine::new(MemoryStore::new(), providers(&Api::from_env()))
        .with_state_key(StateKey::new(Key::parse(key)?));
    // ANCHOR_END: state-key
    Ok(engine)
}

#[test]
fn an_engine_with_a_state_key_seals_what_it_writes() {
    let key = Key::generate().unwrap().encode();
    let engine = sealed_engine(&key).unwrap();
    let session = engine.open(&dev()).block_on().unwrap();
    assert_eq!(session.sealing(), gesta_iac::Sealing::SealedNow);
    drop(session);
    assert!(engine.store().keyring(&dev()).block_on().unwrap().is_some());
    // Another key opens nothing.
    let other = Key::generate().unwrap().encode();
    let wrong = sealed_engine(&other).unwrap();
    let keyring = engine.store().keyring(&dev()).block_on().unwrap().unwrap();
    wrong.store().put_keyring(&dev(), &keyring).block_on().unwrap();
    let error = wrong.open(&dev()).block_on().unwrap_err().to_string();
    assert!(error.contains("does not open the keyring of default/shop/dev"), "{error}");
}

// ANCHOR: stack-secret
fn with_api_key(stack: &mut Stack) {
    let api = WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01");
    match stack.secret("API_KEY") {
        Ok(key) => {
            stack.add("api", api.secret("API_KEY", key));
        }
        Err(e) => stack.error(e.to_string()),
    }
}
// ANCHOR_END: stack-secret

#[tokio::test]
async fn a_secret_comes_from_the_first_source_that_holds_it() {
    let dir = std::env::temp_dir().join(format!("gesta-docs-secrets-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join(".env");
    std::fs::write(&file, "API_KEY=from-the-file-0123456789\n").unwrap();
    let from_file =
        move |_: &StageAddress| -> Vec<Box<dyn SecretSource>> { vec![DotEnv::file(&file).into()] };
    let engine = Engine::new(MemoryStore::new(), providers(&Api::from_env()));
    async fn plan(cli: Cli<'_, MemoryStore>) -> (u8, String) {
        let mut out = Vec::new();
        let args = ["plan", "--stage", "dev"].map(str::to_owned);
        let code = cli.run(&args, |_| None, &mut std::io::empty(), &mut out).await;
        (code, String::from_utf8(out).unwrap())
    }

    let (code, out) = plan(Cli::new("shop", &engine, &with_api_key).secrets(&from_file)).await;
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("+ create                     api"), "{out}");

    let (code, out) = plan(Cli::new("shop", &engine, &with_api_key)).await;
    assert_eq!(code, 1);
    assert!(out.ends_with("  - no secret source holds API_KEY (tried: env)\n"), "{out}");
    std::fs::remove_dir_all(&dir).unwrap();
}

// ANCHOR: generated-secret
fn with_generated_key(stack: &mut Stack) {
    let key = stack.generated_secret("api-key", GeneratedSecret::bytes(32));
    stack.output_secret("api_key", &key);
    let api = WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01");
    stack.add("api", api.secret("API_KEY", key));
}
// ANCHOR_END: generated-secret

#[tokio::test]
async fn a_generated_secret_is_planned_without_its_value_and_needs_sealed_state() {
    async fn plan(engine: &Engine<MemoryStore>, key: Option<String>) -> (u8, String) {
        let cli = Cli::new("shop", engine, &with_generated_key);
        let env = move |name: &str| key.clone().filter(|_| name == "GESTA_STATE_KEY");
        let mut out = Vec::new();
        let args = ["plan", "--stage", "dev"].map(str::to_owned);
        let code = cli.run(&args, env, &mut std::io::empty(), &mut out).await;
        (code, String::from_utf8(out).unwrap())
    }

    let sealed = Engine::new(MemoryStore::new(), providers(&Api::from_env()));
    let (code, out) = plan(&sealed, Some(Key::generate().unwrap().encode())).await;
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("+ create                     api-key  Gesta.GeneratedSecret"), "{out}");
    assert!(out.contains("+ create                     api      Cloudflare.WorkerScript"), "{out}");

    let plain = Engine::new(MemoryStore::new(), providers(&Api::from_env()));
    let (code, out) = plan(&plain, None).await;
    assert_eq!(code, 1);
    assert!(out.contains("generated secret \"api-key\" needs sealed state"), "{out}");
    assert!(out.contains("secret output \"api_key\" needs sealed state"), "{out}");
}

// ---- protecting resources ------------------------------------------------------------------

// ANCHOR: protect
fn protected(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("eu"));
    stack.protect(&photos);
    stack.add("logs", Bucket::new("eu"));
}
// ANCHOR_END: protect

#[tokio::test]
async fn a_protected_resource_is_never_deleted_or_replaced() {
    let world = World::default();
    let (code, out) = world.cli(&protected, "plan").await;
    assert_eq!(code, 0);
    // A new resource is simply created; state records it as protected.
    assert_eq!(
        out,
        "\
Plan for default/shop/dev:
  + create                     photos  Example.Bucket
  + create                     logs    Example.Bucket
2 to create, 0 to update, 0 to replace, 0 to delete, 0 unchanged.
"
    );
    let (code, _) = world.cli(&protected, "deploy --yes").await;
    assert_eq!(code, 0);
    assert_eq!(world.row("photos").removal, Removal::Protect);

    // Destroy refuses, and deletes nothing at all.
    let (code, out) = world.cli(&protected, "destroy --yes").await;
    assert_eq!(code, 1);
    assert_eq!(
        out,
        "error: the stack is invalid:\n  - \"photos\" is protected, and would be destroyed; to \
         delete it, unprotect it first (deploy it without `protect`, or run `unprotect`)\n"
    );

    // So does dropping its declaration, and a change that needs a replace.
    let only_logs = |stack: &mut Stack| {
        stack.add("logs", Bucket::new("eu"));
    };
    let (code, out) = world.cli(&only_logs, "deploy --yes").await;
    assert_eq!(code, 1);
    assert!(out.contains("\"photos\" is protected, and is no longer declared"), "{out}");
    let moved = |stack: &mut Stack| {
        let photos = stack.add("photos", Bucket::new("us"));
        stack.protect(&photos);
        stack.add("logs", Bucket::new("eu"));
    };
    let (code, out) = world.cli(&moved, "plan").await;
    assert_eq!(code, 1);
    assert!(
        out.contains(
            "\"photos\" is protected, and its change needs a replace, which deletes its current copy"
        ),
        "{out}"
    );
    // Dropping `protect` in the same deploy does not help: state still says protected.
    let moved_unprotected = |stack: &mut Stack| {
        stack.add("photos", Bucket::new("us"));
        stack.add("logs", Bucket::new("eu"));
    };
    let (code, out) = world.cli(&moved_unprotected, "plan").await;
    assert_eq!(code, 1);
    assert!(out.contains("\"photos\" is protected, and its change needs a replace"), "{out}");
    assert_eq!(world.cloud.things.borrow().len(), 2);
}

#[tokio::test]
async fn protection_is_lifted_by_a_deploy_without_it_or_by_unprotect() {
    let world = World::default();
    world.cli(&protected, "deploy --yes").await;
    world.cloud.take_log();

    // A deploy without `protect` lifts it, and calls no provider.
    let unprotected = |stack: &mut Stack| {
        stack.add("photos", Bucket::new("eu"));
        stack.add("logs", Bucket::new("eu"));
    };
    let (code, out) = world.cli(&unprotected, "deploy --yes").await;
    assert_eq!(code, 0, "{out}");
    assert!(
        out.starts_with(
            "Plan for default/shop/dev:\n    unprotect                  photos  Example.Bucket\n"
        ),
        "{out}"
    );
    assert!(world.cloud.take_log().is_empty());

    // `unprotect ID` lifts it in state, for destroy or for a resource no longer declared.
    let (code, out) = world.cli(&protected, "plan").await;
    assert_eq!(code, 0);
    assert_eq!(
        out,
        "\
Plan for default/shop/dev:
    protect                    photos  Example.Bucket
0 to create, 0 to update, 0 to replace, 0 to delete, 2 unchanged.
"
    );
    world.cli(&protected, "deploy --yes").await;
    let (code, out) = world.cli(&protected, "unprotect photos").await;
    assert_eq!(code, 0, "{out}");
    assert_eq!(
        out,
        "Let plans delete or replace photos in default/shop/dev? [y/N] Unprotected photos in default/shop/dev. \
         A deploy that protects it again will.\n"
    );
    let (code, out) = world.cli(&protected, "destroy --yes").await;
    assert_eq!(code, 0, "{out}");
    assert!(world.cloud.things.borrow().is_empty());
}

fn history(stack: &mut Stack) {
    // Production history is never deleted with its bucket; other stages' may be.
    let disposable = stack.stage().stage() != "prod";
    let archive = stack.add("archive", R2Bucket::default().force_destroy(disposable));
    stack.protect(&archive);
}

#[test]
fn production_history_is_protected_and_never_force_destroyed() {
    for (stage, force_destroy) in [("prod", false), ("dev", true)] {
        let mut stack = Stack::new(StageAddress::in_default("shop", stage).unwrap());
        history(&mut stack);
        let archive = &stack.resources()[0];
        assert_eq!(archive.removal, Removal::Protect);
        let props: R2Bucket = serde_json::from_value(archive.props.clone()).unwrap();
        assert_eq!(props.force_destroy, force_destroy, "{stage}");
    }
}

// ---- local dev -----------------------------------------------------------------------------

fn keyed(stack: &mut Stack) {
    let mut worker = WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01");
    match Secret::env("SHOP_API_KEY") {
        Ok(key) => worker = worker.secret("API_KEY", key),
        // Locally the Worker may run without it.
        Err(_) if stack.is_dev() => {}
        Err(e) => stack.error(e.to_string()),
    }
    stack.add("api", worker.workers_dev(true));
}

#[test]
fn a_deploy_needs_the_secret_and_dev_does_not() {
    // SHOP_API_KEY is not set in the test's environment.
    let mut deployed = Stack::new(dev());
    keyed(&mut deployed);
    assert_eq!(
        deployed.errors(),
        ["the environment variable SHOP_API_KEY is not set (it holds a secret)"]
    );
    let mut local = Stack::for_dev(dev());
    keyed(&mut local);
    assert!(local.errors().is_empty());
}

#[test]
fn secrets_with_a_value_go_to_dev_vars() {
    let mut stack = Stack::for_dev(dev());
    let worker = WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01")
        .secret("API_KEY", Secret::new("API_KEY", "local-only-key"));
    stack.add("api", worker);
    let rendered = render_dev(&stack, None, std::path::Path::new("/tmp/dev")).unwrap();
    assert_eq!(rendered.dev_vars, [("API_KEY".to_owned(), "local-only-key".to_owned())]);
    assert!(rendered.config.get("vars").is_none());
}

#[test]
fn dev_renders_the_stack_as_wrangler_config() {
    let mut stack = Stack::for_dev(dev());
    shop(&mut stack);
    let dir = std::path::Path::new("/work/shop/.gesta/dev/dev");
    let rendered = render_dev(&stack, None, dir).unwrap();
    assert_eq!(
        rendered.config,
        json!({
            "name": "shop-dev-api",
            "main": "/work/shop/.gesta/dev/dev/worker/index.js",
            "compatibility_date": "2026-11-01",
            "durable_objects": { "bindings": [{ "name": "CARTS", "class_name": "Carts" }] },
            "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Carts"] }],
            "d1_databases": [{
                "binding": "DB",
                "database_name": "shop-dev-orders",
                "database_id": "shop-dev-orders",
                "migrations_dir": "/work/shop/.gesta/dev/dev/migrations/orders",
            }],
            "queues": {
                "producers": [{ "binding": "EMAILS", "queue": "shop-dev-emails" }],
                "consumers": [{ "queue": "shop-dev-emails" }],
            },
            "r2_buckets": [{ "binding": "UPLOADS", "bucket_name": "shop-dev-uploads" }],
            "vars": { "GREETING": "hello" },
        })
    );
    assert_eq!(rendered.migrations[0].0, "DB");
    assert!(rendered.dev_vars.is_empty());
}

#[test]
fn dev_writes_its_files_under_gesta_dev() {
    let root = TempDir::new("dev");
    let dir = root.0.join(".gesta/dev/dev");
    let mut stack = Stack::for_dev(dev());
    shop(&mut stack);
    let rendered = render_dev(&stack, None, &dir).unwrap();
    let config = write_dev(&rendered, &dev(), &dir).unwrap();
    assert_eq!(config, dir.join("wrangler.jsonc"));
    let mut files = Vec::new();
    let mut dirs = vec![dir.clone()];
    while let Some(next) = dirs.pop() {
        for entry in std::fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                files.push(path.strip_prefix(&dir).unwrap().display().to_string());
            }
        }
    }
    files.sort();
    assert_eq!(files, ["migrations/orders/0001_orders.sql", "worker/index.js", "wrangler.jsonc"]);
    let text = std::fs::read_to_string(&config).unwrap();
    assert!(text.starts_with(
        "// Generated by gesta from stack shop, stage dev. Changes are overwritten.\n{"
    ));

    // A secret with a value goes to `.dev.vars`, readable only by its owner.
    let mut stack = Stack::for_dev(dev());
    let worker = WorkerScript::new(Module::text("index.js", WORKER_JS), "2026-11-01")
        .secret("API_KEY", Secret::new("API_KEY", "local-only-key"));
    stack.add("api", worker);
    let rendered = render_dev(&stack, None, &dir).unwrap();
    write_dev(&rendered, &dev(), &dir).unwrap();
    let vars = dir.join(".dev.vars");
    assert_eq!(std::fs::read_to_string(&vars).unwrap(), "API_KEY=\"local-only-key\"\n");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&vars).unwrap().permissions().mode() & 0o777, 0o600);
    }
}

// ---- drift, adoption, retain and nuke ------------------------------------------------------

impl Cloud {
    /// The thing of `kind` whose name contains `text`.
    fn named(&self, kind: &str, text: &str) -> Option<String> {
        let things = self.things.borrow();
        things
            .iter()
            .find(|(_, t)| t.kind == kind && t.name.contains(text))
            .map(|(id, _)| id.clone())
    }
}

#[tokio::test]
async fn drift_finds_what_changed_and_a_refreshed_deploy_repairs_it() {
    let world = World::default();
    world.cli(&v1, "deploy --yes").await;
    // Outside gesta, someone renames the site and deletes the logs bucket.
    let site = world.cloud.named("site", "site").unwrap();
    world.cloud.things.borrow_mut().get_mut(&site).unwrap().setting = "Old shop".into();
    let logs = world.cloud.named("bucket", "logs").unwrap();
    world.cloud.things.borrow_mut().remove(&logs);

    let (code, out) = world.cli(&v1, "drift").await;
    assert_eq!(code, 2);
    assert_eq!(
        out,
        "\
Drift for default/shop/dev:
  in sync  archive  Example.Bucket
  in sync  assets   Example.Bucket
  missing  logs     Example.Bucket
  in sync  photos   Example.Bucket
  drifted  site     Example.Site    title: \"Shop\" → \"Old shop\"
1 drifted, 1 missing, 3 in sync. Repair with deploy --refresh.
"
    );

    // A plan trusts state; a refreshed plan reads first.
    let (_, out) = world.cli(&v1, "plan").await;
    assert_eq!(out, "Plan for default/shop/dev:\n  No changes (5 unchanged).\n");
    let (code, out) = world.cli(&v1, "deploy --refresh --yes").await;
    assert_eq!(code, 0, "{out}");
    assert_eq!(
        out,
        "\
Plan for default/shop/dev:
  Refreshed 5 resources: 1 drifted, 1 missing.
  ~ update                     site     Example.Site  (drifted: title)
  + create                     logs     Example.Bucket  (missing)
1 to create, 1 to update, 0 to replace, 0 to delete, 3 unchanged.
  ~ update                     site     done
  + create                     logs     done
2 done, 0 failed, 0 blocked, 0 deferred.
"
    );
    // The bucket is made again under the name it had: its instance id is kept.
    assert!(world.cloud.named("bucket", "shop-dev-logs-i0003").is_some());
    let (code, out) = world.cli(&v1, "drift").await;
    assert_eq!((code, out.ends_with("\n5 in sync.\n")), (0, true), "{out}");
}

// ANCHOR: fixed-name
fn archive(stack: &mut Stack) {
    stack.add("archive", Bucket { name: Some("shop-archive".into()), ..Bucket::new("eu") });
}
// ANCHOR_END: fixed-name

#[tokio::test]
async fn a_resource_under_a_fixed_name_is_taken_over_only_with_adopt() {
    let world = World::default();
    // A bucket made outside gesta, under the name the program declares.
    world.cloud.things.borrow_mut().insert(
        "b-outside".into(),
        Thing { kind: "bucket", name: "shop-archive".into(), bucket: None, setting: "eu".into() },
    );
    let (code, out) = world.cli(&archive, "deploy --yes").await;
    assert_eq!(code, 1);
    assert_eq!(
        out,
        "error: the stack is invalid:\n  - \"archive\": a Example.Bucket already exists under its \
         name and is not this stage's: it has no gesta markers; deploy with --adopt to take it \
         over\n"
    );
    let (code, out) = world.cli(&archive, "deploy --adopt --yes").await;
    assert_eq!(code, 0, "{out}");
    assert_eq!(
        out,
        "\
Plan for default/shop/dev:
  ~ adopt                      archive  Example.Bucket  (--adopt: it has no gesta markers)
0 to create, 0 to update, 0 to replace, 0 to delete, 1 to adopt, 0 unchanged.
  ~ adopt                      archive  done
1 done, 0 failed, 0 blocked, 0 deferred.
"
    );
    // The row records the bucket that was there; nothing new was made.
    assert_eq!(world.row("archive").attrs.unwrap()["id"], "b-outside");
    assert_eq!(world.cloud.things.borrow().len(), 1);
}

// ANCHOR: retain
fn retained(stack: &mut Stack) {
    let archive =
        stack.add("archive", Bucket { name: Some("shop-archive".into()), ..Bucket::new("eu") });
    stack.retain(&archive);
    stack.add("logs", Bucket::new("eu"));
}
// ANCHOR_END: retain

#[tokio::test]
async fn a_retained_resource_is_forgotten_never_deleted() {
    let world = World::default();
    world.cli(&retained, "deploy --yes").await;
    assert_eq!(world.row("archive").removal, Removal::Retain);
    let (code, out) = world.cli(&retained, "destroy --yes").await;
    assert_eq!(code, 0, "{out}");
    assert_eq!(
        out,
        "\
Destroy for default/shop/dev:
  - forget                     archive  Example.Bucket
  - delete                     logs     Example.Bucket
0 to create, 0 to update, 0 to replace, 1 to delete, 1 to forget, 0 unchanged.
  - forget                     archive  done
  - delete                     logs     done
2 done, 0 failed, 0 blocked, 0 deferred.
"
    );
    let left: Vec<String> = world.cloud.things.borrow().values().map(|t| t.name.clone()).collect();
    assert_eq!(left, ["shop-archive"]);
}

#[tokio::test]
async fn state_forget_removes_one_row_and_leaves_the_resource() {
    let world = World::default();
    world.cli(&v1, "deploy --yes").await;
    world.cloud.take_log();
    let (code, out) = world.cli(&v1, "state forget assets --yes").await;
    assert_eq!(
        (code, out.as_str()),
        (0, "Forgot assets in default/shop/dev. Its resources are still in the cloud.\n")
    );
    assert!(world.cloud.take_log().is_empty());
    assert!(world.cloud.named("bucket", "assets").is_some());
}

// ANCHOR: nuke-program
fn guarded(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("eu"));
    stack.protect(&photos);
    stack.add("site", Site { bucket: photos.output("id"), title: "Shop".into() });
    let archive =
        stack.add("archive", Bucket { name: Some("shop-archive".into()), ..Bucket::new("eu") });
    stack.retain(&archive);
    stack.add("logs", Bucket::new("eu"));
}
// ANCHOR_END: nuke-program

#[tokio::test]
async fn nuke_lists_what_the_stage_made_and_deletes_it_with_yes() {
    let world = World::default();
    world.cli(&guarded, "deploy --yes").await;
    let listing = "\
Nuke for default/shop/dev (state: 4 rows):
  - delete  shop-dev-logs-i0004    Example.Bucket  state
  - delete  site                   Example.Site    state
    keep    shop-archive           Example.Bucket  state: retained
    keep    shop-dev-photos-i0001  Example.Bucket  state: protected
";
    let (code, out) = world.cli(&guarded, "nuke").await;
    assert_eq!(code, 0);
    assert_eq!(
        out,
        format!(
            "{listing}Dry run: nothing was deleted. Run again with --yes to delete 2 resources.\n"
        )
    );
    let (code, out) = world.cli(&guarded, "nuke --yes").await;
    assert_eq!(code, 0);
    assert_eq!(out, format!("{listing}Deleted 2 resources and removed 2 rows.\n"));
    let left: Vec<String> = world.cloud.things.borrow().values().map(|t| t.name.clone()).collect();
    assert_eq!(left, ["shop-dev-photos-i0001", "shop-archive"]);
    // What it kept, it keeps: a rerun finds it and deletes nothing.
    let (_, out) = world.cli(&guarded, "nuke").await;
    assert!(out.ends_with("Nothing to delete.\n"), "{out}");
}

// ---- Durable Object classes ----------------------------------------------------------------

mod classes {
    use gesta_iac::{Detail, Input, Provider, Stack, StageAddress};
    use gesta_iac_cloudflare::{
        Api, ClassChange, Module, WorkerScript, WorkerScriptAttrs, WorkerScripts,
    };
    use serde_json::json;

    const COUNTER_JS: &str = "export class Counter {}\nexport default {}\n";
    const TALLY_JS: &str = "export class Tally {}\nexport default {}\n";

    // ANCHOR: before-rename
    fn counting(stack: &mut Stack) {
        let api = WorkerScript::new(Module::text("index.js", COUNTER_JS), "2026-11-01")
            .durable_object("COUNTER", "Counter");
        stack.add("api", api);
    }
    // ANCHOR_END: before-rename

    // ANCHOR: rename
    fn renamed(stack: &mut Stack) {
        let api = WorkerScript::new(Module::text("index.js", TALLY_JS), "2026-11-01")
            .durable_object("COUNTER", "Tally")
            .rename_class_aliased("Counter", "Tally");
        stack.add("api", api);
    }
    // ANCHOR_END: rename

    // ANCHOR: delete
    fn without_legacy(stack: &mut Stack) {
        let api = WorkerScript::new(Module::text("index.js", COUNTER_JS), "2026-11-01")
            .durable_object("COUNTER", "Counter")
            .delete_class("Legacy");
        stack.add("api", api);
    }
    // ANCHOR_END: delete

    const WIDGET_JS: &str = "export class Widget {}\nexport default {}\n";

    // ANCHOR: transfer
    fn moving(stack: &mut Stack) {
        let shop = stack.handle::<WorkerScript>("shop");
        let api = WorkerScript::new(Module::text("index.js", WIDGET_JS), "2026-11-01")
            .durable_object("WIDGET", "Widget")
            .transfer_class("Widget", &shop);
        let api = stack.add("api", api);
        let shop = WorkerScript::new(Module::text("index.js", WIDGET_JS), "2026-11-01")
            .receive_class("WIDGET", "Widget", &api);
        stack.add("shop", shop);
    }
    // ANCHOR_END: transfer

    fn declared(program: fn(&mut Stack), id: &str) -> WorkerScript {
        let mut stack = Stack::new(StageAddress::in_default("shop", "dev").unwrap());
        program(&mut stack);
        assert!(stack.errors().is_empty(), "{:?}", stack.errors());
        let resource = stack.resources().iter().find(|r| r.fqn == id).unwrap();
        serde_json::from_value(resource.props.clone()).unwrap()
    }

    /// The Worker as a deploy recorded it.
    fn recorded(attrs: serde_json::Value) -> WorkerScriptAttrs {
        let mut attrs = attrs;
        attrs["name"] = json!("shop-dev-api-a1b2c3d4");
        serde_json::from_value(attrs).unwrap()
    }

    fn texts(details: Vec<Detail>) -> Vec<String> {
        details.into_iter().map(|d| d.text).collect()
    }

    #[test]
    fn a_rename_takes_the_next_step_at_each_deploy_of_one_program() {
        let provider = WorkerScripts { api: Api::from_env() };
        let (olds, news) = (declared(counting, "api"), declared(renamed, "api"));
        let renamed_record = json!({ "state": "renamed", "to": "Tally", "removable": false });
        let steps = [
            (json!({ "durable_object_classes": ["Counter"] }), "rename, step 1 of 3 (alias)"),
            (
                json!({ "durable_object_classes": ["Counter"], "aliases": { "Counter": "Tally" } }),
                "rename, step 2 of 3",
            ),
            (
                json!({ "durable_object_classes": ["Tally"],
                        "class_records": { "Counter": renamed_record },
                        "aliases": { "Counter": "Tally" } }),
                "rename, step 3 of 3 (drop the alias)",
            ),
        ];
        for (attrs, step) in steps {
            let attrs = recorded(attrs);
            assert_eq!(
                texts(provider.details(&news, Some(&olds), Some(&attrs))),
                [format!("class Counter → Tally: {step}")]
            );
        }
        let done = recorded(json!({
            "durable_object_classes": ["Tally"],
            "class_records": { "Counter": { "state": "renamed", "to": "Tally", "removable": true } },
        }));
        assert_eq!(
            texts(provider.details(&news, Some(&news), Some(&done))),
            ["class Counter → Tally: done; Cloudflare reports its tombstone removable, so its \
              declaration can go"]
        );
    }

    #[test]
    fn a_class_delete_is_marked_as_deleting_data() {
        let provider = WorkerScripts { api: Api::from_env() };
        let news = declared(without_legacy, "api");
        let attrs = recorded(json!({ "durable_object_classes": ["Counter", "Legacy"] }));
        assert_eq!(
            provider.details(&news, Some(&news), Some(&attrs)),
            [Detail::destroying("class Legacy: delete, with its data")]
        );
    }

    #[test]
    fn dropping_a_class_is_refused() {
        let provider = WorkerScripts { api: Api::from_env() };
        let news = declared(counting, "api");
        let attrs = recorded(json!({ "durable_object_classes": ["Counter", "Legacy"] }));
        let refusal = provider.refuse(&news, &news, Some(&attrs)).unwrap();
        assert!(
            refusal.starts_with(
                "removing Durable Object class Legacy from script shop-dev-api-a1b2c3d4 would \
                 delete its data; keep it, rename it (rename_class), transfer it \
                 (transfer_class), or delete it with its data (delete_class)"
            ),
            "{refusal}"
        );
    }

    #[test]
    fn a_transfer_names_its_peer_without_depending_on_it() {
        let mut stack = Stack::new(StageAddress::in_default("shop", "dev").unwrap());
        moving(&mut stack);
        assert!(stack.errors().is_empty(), "{:?}", stack.errors());
        // Neither waits for the other: each reads the other as state held it before the run.
        assert!(stack.resources().iter().all(|r| r.upstream.is_empty()));
        let api = declared(moving, "api");
        let [ClassChange::Transfer { class, to }] = api.class_changes.as_slice() else {
            panic!("{:?}", api.class_changes);
        };
        assert_eq!((class.as_str(), to.fqn.as_str()), ("Widget", "shop"));
        assert!(matches!(&to.name, Input::Ref(r) if r.recorded && r.path == ["name"]));
    }
}
