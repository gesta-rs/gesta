//! A fake cloud with three resource types, idempotent providers, fault injection, and a state
//! store that crashes after a set number of writes.
//!
//! The cloud enforces the orderings a real one would: a function or trigger needs its bucket to
//! exist, a bucket in use cannot be deleted, and a trigger cannot move to another bucket. An engine
//! that orders work wrongly, or updates what must be replaced, fails here.
#![allow(dead_code)]

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use crucible_iac::seal::{Key, StateKey};
use crucible_iac::{
    Cx, Diff, Engine, Error, Input, Lock, MemoryStore, Plan, Prior, Provider, ProviderError,
    Providers, Report, Resource, ResourceState, Stack, StageId, StateStore, Status, StoreError,
};
use serde::{Deserialize, Serialize};

// ---- resources ----------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Bucket {
    pub region: String,
    /// A fixed cloud name. Two copies cannot share it, so a region change deletes first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
}

impl Bucket {
    pub fn new(region: &str) -> Self {
        Self { region: region.into(), name: None, tags: Vec::new() }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BucketAttrs {
    pub id: String,
    pub name: String,
    pub url: String,
}

impl Resource for Bucket {
    const TYPE: &'static str = "Fake.Bucket";
    type Attrs = BucketAttrs;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Function {
    /// The bucket's id.
    pub bucket: Input<String>,
    pub memory: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FunctionAttrs {
    pub id: String,
    pub name: String,
    pub bucket: String,
}

impl Resource for Function {
    const TYPE: &'static str = "Fake.Function";
    type Attrs = FunctionAttrs;
}

/// Fires on events in one bucket. The cloud has no way to move a trigger to another bucket.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Trigger {
    /// The bucket's id.
    pub bucket: Input<String>,
    pub event: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TriggerAttrs {
    pub id: String,
    pub bucket: String,
}

impl Resource for Trigger {
    const TYPE: &'static str = "Fake.Trigger";
    type Attrs = TriggerAttrs;
}

// ---- the cloud ----------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub struct CloudBucket {
    pub name: String,
    pub region: String,
    pub tags: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CloudFunction {
    pub name: String,
    pub bucket: String,
    pub memory: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CloudTrigger {
    pub name: String,
    pub bucket: String,
    pub event: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Reconcile,
    Delete,
}

/// When an injected fault strikes: before the call takes effect, or after (the call took
/// effect but its answer was lost, like a timeout).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum When {
    Before,
    After,
}

#[derive(Debug, Default)]
pub struct Cloud {
    pub buckets: RefCell<BTreeMap<String, CloudBucket>>,
    pub functions: RefCell<BTreeMap<String, CloudFunction>>,
    pub triggers: RefCell<BTreeMap<String, CloudTrigger>>,
    next_id: Cell<u64>,
    /// Calls that took effect, in order: `"create bucket photos"`.
    pub log: RefCell<Vec<String>>,
    /// Provider calls made, in order (whether or not they took effect): `(op, fqn)`.
    pub calls: RefCell<Vec<(Op, String)>>,
    faults: RefCell<Vec<(Op, String, When)>>,
    in_flight: Cell<usize>,
    pub max_in_flight: Cell<usize>,
}

impl Cloud {
    pub fn fail(&self, op: Op, fqn: &str, when: When) {
        self.faults.borrow_mut().push((op, fqn.to_owned(), when));
    }

    fn fault(&self, op: Op, fqn: &str, when: When) -> Result<(), ProviderError> {
        let mut faults = self.faults.borrow_mut();
        match faults.iter().position(|(o, f, w)| *o == op && f == fqn && *w == when) {
            Some(i) => {
                faults.remove(i);
                Err(ProviderError::new(format!("injected {op:?} fault ({when:?}) on {fqn}")))
            }
            None => Ok(()),
        }
    }

    fn id(&self, prefix: &str) -> String {
        let n = self.next_id.get() + 1;
        self.next_id.set(n);
        format!("{prefix}-{n}")
    }

    fn record(&self, entry: String) {
        self.log.borrow_mut().push(entry);
    }

    /// The cloud's contents without ids or instance-derived names: equal for two runs that built
    /// the same infrastructure.
    pub fn shape(&self) -> Vec<String> {
        let buckets = self.buckets.borrow();
        let mut shape: Vec<String> =
            buckets.values().map(|b| format!("bucket {} {:?}", b.region, b.tags)).collect();
        shape.extend(self.functions.borrow().values().map(|f| {
            let region = buckets.get(&f.bucket).map_or("?", |b| b.region.as_str());
            format!("function {} -> bucket in {region}", f.memory)
        }));
        shape.extend(self.triggers.borrow().values().map(|t| {
            let region = buckets.get(&t.bucket).map_or("?", |b| b.region.as_str());
            format!("trigger {} -> bucket in {region}", t.event)
        }));
        shape.sort();
        shape
    }

    /// Marks a provider call in flight for the concurrency checks, and yields once so that
    /// concurrent calls interleave.
    async fn call(&self, op: Op, fqn: &str) {
        self.calls.borrow_mut().push((op, fqn.to_owned()));
        self.in_flight.set(self.in_flight.get() + 1);
        self.max_in_flight.set(self.max_in_flight.get().max(self.in_flight.get()));
        YieldNow(false).await;
        self.in_flight.set(self.in_flight.get() - 1);
    }
}

struct YieldNow(bool);

impl Future for YieldNow {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

const MAX_NAME: usize = 40;

pub struct Buckets(pub Rc<Cloud>);

impl Provider<Bucket> for Buckets {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "name", "url"];

    fn diff(&self, news: &Bucket, olds: &Bucket, _attrs: Option<&BucketAttrs>) -> Diff {
        if news.name != olds.name {
            Diff::Replace { delete_first: false }
        } else if news.region != olds.region {
            Diff::Replace { delete_first: news.name.is_some() }
        } else {
            Diff::of(news, olds)
        }
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &Bucket,
        prior: Option<Prior<'_, Bucket>>,
    ) -> Result<BucketAttrs, ProviderError> {
        let cloud = &self.0;
        cloud.call(Op::Reconcile, cx.fqn()).await;
        cloud.fault(Op::Reconcile, cx.fqn(), When::Before)?;
        let name = news.name.clone().unwrap_or_else(|| cx.physical_name(MAX_NAME));
        let id = {
            let mut buckets = cloud.buckets.borrow_mut();
            let found = prior
                .map(|p| p.attrs.id.clone())
                .filter(|id| buckets.contains_key(id))
                .or_else(|| buckets.iter().find(|(_, b)| b.name == name).map(|(id, _)| id.clone()));
            match found.and_then(|id| buckets.get_mut(&id).map(|b| (id, b))) {
                Some((id, bucket)) => {
                    if bucket.region != news.region {
                        return Err(ProviderError::new(format!(
                            "bucket {name} is in {}, and buckets cannot move",
                            bucket.region
                        )));
                    }
                    bucket.tags = news.tags.clone();
                    cloud.record(format!("update bucket {}", cx.fqn()));
                    id
                }
                None => {
                    let id = cloud.id("b");
                    buckets.insert(
                        id.clone(),
                        CloudBucket {
                            name: name.clone(),
                            region: news.region.clone(),
                            tags: news.tags.clone(),
                        },
                    );
                    cloud.record(format!("create bucket {}", cx.fqn()));
                    id
                }
            }
        };
        cloud.fault(Op::Reconcile, cx.fqn(), When::After)?;
        Ok(BucketAttrs { id, url: format!("https://{name}.example"), name })
    }

    async fn delete(
        &self,
        cx: &Cx,
        props: &Bucket,
        attrs: Option<&BucketAttrs>,
    ) -> Result<(), ProviderError> {
        let cloud = &self.0;
        cloud.call(Op::Delete, cx.fqn()).await;
        cloud.fault(Op::Delete, cx.fqn(), When::Before)?;
        let name = props.name.clone().unwrap_or_else(|| cx.physical_name(MAX_NAME));
        let found = {
            let buckets = cloud.buckets.borrow();
            attrs
                .map(|a| a.id.clone())
                .filter(|id| buckets.contains_key(id))
                .or_else(|| buckets.iter().find(|(_, b)| b.name == name).map(|(id, _)| id.clone()))
        };
        if let Some(id) = found {
            if let Some(user) = cloud.functions.borrow().values().find(|f| f.bucket == id) {
                return Err(ProviderError::new(format!(
                    "bucket {name} is in use by function {}",
                    user.name
                )));
            }
            if let Some(user) = cloud.triggers.borrow().values().find(|t| t.bucket == id) {
                return Err(ProviderError::new(format!(
                    "bucket {name} is in use by trigger {}",
                    user.name
                )));
            }
            cloud.buckets.borrow_mut().remove(&id);
            cloud.record(format!("delete bucket {}", cx.fqn()));
        }
        cloud.fault(Op::Delete, cx.fqn(), When::After)
    }
}

pub struct Functions(pub Rc<Cloud>);

impl Provider<Function> for Functions {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "name"];

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &Function,
        prior: Option<Prior<'_, Function>>,
    ) -> Result<FunctionAttrs, ProviderError> {
        let cloud = &self.0;
        cloud.call(Op::Reconcile, cx.fqn()).await;
        cloud.fault(Op::Reconcile, cx.fqn(), When::Before)?;
        let bucket = news.bucket.get()?.clone();
        if !cloud.buckets.borrow().contains_key(&bucket) {
            return Err(ProviderError::new(format!("no such bucket {bucket}")));
        }
        let name = cx.physical_name(MAX_NAME);
        let id = {
            let mut functions = cloud.functions.borrow_mut();
            let found =
                prior.map(|p| p.attrs.id.clone()).filter(|id| functions.contains_key(id)).or_else(
                    || functions.iter().find(|(_, f)| f.name == name).map(|(id, _)| id.clone()),
                );
            match found.and_then(|id| functions.get_mut(&id).map(|f| (id, f))) {
                Some((id, function)) => {
                    function.bucket = bucket.clone();
                    function.memory = news.memory;
                    cloud.record(format!("update function {}", cx.fqn()));
                    id
                }
                None => {
                    let id = cloud.id("f");
                    functions.insert(
                        id.clone(),
                        CloudFunction {
                            name: name.clone(),
                            bucket: bucket.clone(),
                            memory: news.memory,
                        },
                    );
                    cloud.record(format!("create function {}", cx.fqn()));
                    id
                }
            }
        };
        cloud.fault(Op::Reconcile, cx.fqn(), When::After)?;
        Ok(FunctionAttrs { id, name, bucket })
    }

    async fn delete(
        &self,
        cx: &Cx,
        _props: &Function,
        attrs: Option<&FunctionAttrs>,
    ) -> Result<(), ProviderError> {
        let cloud = &self.0;
        cloud.call(Op::Delete, cx.fqn()).await;
        cloud.fault(Op::Delete, cx.fqn(), When::Before)?;
        let name = cx.physical_name(MAX_NAME);
        let mut functions = cloud.functions.borrow_mut();
        let found = attrs
            .map(|a| a.id.clone())
            .filter(|id| functions.contains_key(id))
            .or_else(|| functions.iter().find(|(_, f)| f.name == name).map(|(id, _)| id.clone()));
        if let Some(id) = found {
            functions.remove(&id);
            cloud.record(format!("delete function {}", cx.fqn()));
        }
        drop(functions);
        cloud.fault(Op::Delete, cx.fqn(), When::After)
    }
}

/// How the trigger provider's diff treats a bucket id it cannot see yet.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Unknowns {
    /// Gives up and lets the default diff call it an update (Alchemy's
    /// `if (!isResolved(news)) return undefined`).
    #[default]
    Update,
    /// Assumes the bucket changes, so the plan shows the replace (Alchemy's queue consumer).
    Replace,
}

pub struct Triggers {
    pub cloud: Rc<Cloud>,
    pub unknowns: Unknowns,
}

impl Provider<Trigger> for Triggers {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "bucket"];

    fn diff(&self, news: &Trigger, olds: &Trigger, _attrs: Option<&TriggerAttrs>) -> Diff {
        match (&news.bucket, self.unknowns) {
            (Input::Ref(_), Unknowns::Replace) => Diff::Replace { delete_first: true },
            (Input::Ref(_), Unknowns::Update) => Diff::of(news, olds),
            (bucket, _) if *bucket != olds.bucket => Diff::Replace { delete_first: false },
            _ => Diff::of(news, olds),
        }
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &Trigger,
        prior: Option<Prior<'_, Trigger>>,
    ) -> Result<TriggerAttrs, ProviderError> {
        let cloud = &self.cloud;
        cloud.call(Op::Reconcile, cx.fqn()).await;
        cloud.fault(Op::Reconcile, cx.fqn(), When::Before)?;
        let bucket = news.bucket.get()?.clone();
        if !cloud.buckets.borrow().contains_key(&bucket) {
            return Err(ProviderError::new(format!("no such bucket {bucket}")));
        }
        let name = cx.physical_name(MAX_NAME);
        let id = {
            let mut triggers = cloud.triggers.borrow_mut();
            let found =
                prior.map(|p| p.attrs.id.clone()).filter(|id| triggers.contains_key(id)).or_else(
                    || triggers.iter().find(|(_, t)| t.name == name).map(|(id, _)| id.clone()),
                );
            match found.and_then(|id| triggers.get_mut(&id).map(|t| (id, t))) {
                Some((id, trigger)) => {
                    if trigger.bucket != bucket {
                        return Err(ProviderError::new(format!(
                            "trigger {name} is on bucket {}, and triggers cannot move",
                            trigger.bucket
                        )));
                    }
                    trigger.event = news.event.clone();
                    cloud.record(format!("update trigger {}", cx.fqn()));
                    id
                }
                None => {
                    let id = cloud.id("t");
                    triggers.insert(
                        id.clone(),
                        CloudTrigger {
                            name: name.clone(),
                            bucket: bucket.clone(),
                            event: news.event.clone(),
                        },
                    );
                    cloud.record(format!("create trigger {}", cx.fqn()));
                    id
                }
            }
        };
        cloud.fault(Op::Reconcile, cx.fqn(), When::After)?;
        Ok(TriggerAttrs { id, bucket })
    }

    async fn delete(
        &self,
        cx: &Cx,
        _props: &Trigger,
        attrs: Option<&TriggerAttrs>,
    ) -> Result<(), ProviderError> {
        let cloud = &self.cloud;
        cloud.call(Op::Delete, cx.fqn()).await;
        cloud.fault(Op::Delete, cx.fqn(), When::Before)?;
        let name = cx.physical_name(MAX_NAME);
        let mut triggers = cloud.triggers.borrow_mut();
        let found = attrs
            .map(|a| a.id.clone())
            .filter(|id| triggers.contains_key(id))
            .or_else(|| triggers.iter().find(|(_, t)| t.name == name).map(|(id, _)| id.clone()));
        if let Some(id) = found {
            triggers.remove(&id);
            cloud.record(format!("delete trigger {}", cx.fqn()));
        }
        drop(triggers);
        cloud.fault(Op::Delete, cx.fqn(), When::After)
    }
}

// ---- stores -------------------------------------------------------------------------------

/// A store that fails every write after the first `writes` of them, as if the process died.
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
    fn lock(&self, stage: &StageId, holder: &str) -> Result<Lock<'_>, StoreError> {
        self.inner.lock(stage, holder)
    }
    fn list(&self, stage: &StageId) -> Result<BTreeMap<String, Vec<u8>>, StoreError> {
        self.inner.list(stage)
    }
    fn put(&self, stage: &StageId, fqn: &str, row: &[u8]) -> Result<(), StoreError> {
        self.write()?;
        self.inner.put(stage, fqn, row)
    }
    fn delete(&self, stage: &StageId, fqn: &str) -> Result<(), StoreError> {
        self.write()?;
        self.inner.delete(stage, fqn)
    }
    fn keyring(&self, stage: &StageId) -> Result<Option<Vec<u8>>, StoreError> {
        self.inner.keyring(stage)
    }
    fn put_keyring(&self, stage: &StageId, keyring: &[u8]) -> Result<(), StoreError> {
        self.write()?;
        self.inner.put_keyring(stage, keyring)
    }
    fn force_unlock(&self, stage: &StageId) -> Result<bool, StoreError> {
        self.inner.force_unlock(stage)
    }
}

/// A fresh directory under the system temp dir, removed on drop (even when a test panics).
pub struct TempDir(std::path::PathBuf);

impl TempDir {
    pub fn new(name: &str) -> Self {
        let nanos =
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        Self(
            std::env::temp_dir()
                .join(format!("crucible-iac-{name}-{}-{nanos}", std::process::id())),
        )
    }
}

impl std::ops::Deref for TempDir {
    type Target = std::path::Path;
    fn deref(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// ---- driving the engine -------------------------------------------------------------------

pub fn stage() -> StageId {
    StageId::new("app", "test").unwrap()
}

/// A cloud, a state store, and deterministic instance ids shared by every engine made here.
#[derive(Default)]
pub struct World {
    pub cloud: Rc<Cloud>,
    pub store: MemoryStore,
    ids: Rc<Cell<u64>>,
    /// How the trigger provider plans a bucket id it cannot see yet.
    pub unknowns: Cell<Unknowns>,
    /// The state key every engine made here opens the stage with: a sealed world.
    pub key: Option<Key>,
}

impl World {
    /// A world whose state is sealed with a random key.
    pub fn sealed() -> Self {
        Self { key: Some(Key::generate().unwrap()), ..Self::default() }
    }

    /// A plain world and a sealed one, for suites that must pass on both.
    pub fn both() -> [Self; 2] {
        [Self::default(), Self::sealed()]
    }

    pub fn providers(&self) -> Providers {
        Providers::new()
            .with::<Bucket>(Buckets(self.cloud.clone()))
            .with::<Function>(Functions(self.cloud.clone()))
            .with::<Trigger>(Triggers { cloud: self.cloud.clone(), unknowns: self.unknowns.get() })
    }

    pub fn engine_on<S: StateStore>(&self, store: S) -> Engine<S> {
        let ids = self.ids.clone();
        let engine = Engine::new(store, self.providers()).with_instance_ids(move |_| {
            ids.set(ids.get() + 1);
            format!("i{:04}", ids.get())
        });
        match &self.key {
            Some(key) => engine.with_state_key(StateKey::new(key.clone())),
            None => engine,
        }
    }

    pub fn engine(&self) -> Engine<&MemoryStore> {
        self.engine_on(&self.store)
    }

    pub fn rows(&self) -> Vec<ResourceState> {
        self.engine().read(&stage()).unwrap()
    }

    /// Write `row` behind the engine's back, as plaintext JSON.
    pub fn put_row(&self, row: &ResourceState) {
        self.store.put(&stage(), &row.fqn, &serde_json::to_vec(row).unwrap()).unwrap();
    }

    pub fn row(&self, fqn: &str) -> ResourceState {
        self.rows().into_iter().find(|r| r.fqn == fqn).unwrap_or_else(|| panic!("no row for {fqn}"))
    }

    pub fn log(&self) -> Vec<String> {
        self.cloud.log.borrow().clone()
    }

    pub fn take_log(&self) -> Vec<String> {
        std::mem::take(&mut *self.cloud.log.borrow_mut())
    }
}

/// Plan and apply `program` (or a destroy, with `None`) on `engine`.
pub fn run<S: StateStore>(
    engine: &Engine<S>,
    program: Option<&dyn Fn(&mut Stack)>,
) -> Result<(Plan, Report), Error> {
    let session = engine.open(&stage())?;
    let plan = match program {
        Some(program) => {
            let mut stack = session.stack();
            program(&mut stack);
            session.plan(&stack)?
        }
        None => session.plan_destroy()?,
    };
    let report = pollster::block_on(session.apply(&plan))?;
    Ok((plan, report))
}

pub fn deploy(world: &World, program: &dyn Fn(&mut Stack)) -> (Plan, Report) {
    run(&world.engine(), Some(program)).unwrap()
}

/// Every row settled (`created`/`updated`, no old copies), and nothing left to do.
pub fn assert_settled(world: &World, program: Option<&dyn Fn(&mut Stack)>) {
    for row in world.rows() {
        assert!(
            matches!(row.status, Status::Created | Status::Updated) && row.old.is_empty(),
            "unsettled row: {row:#?}"
        );
    }
    let engine = world.engine();
    let session = engine.open(&stage()).unwrap();
    let plan = match program {
        Some(program) => {
            let mut stack = session.stack();
            program(&mut stack);
            session.plan(&stack).unwrap()
        }
        None => session.plan_destroy().unwrap(),
    };
    if program.is_some() {
        assert!(!plan.has_changes(), "expected no changes, got:\n{plan}");
    } else {
        assert!(plan.steps().is_empty(), "expected empty state, got:\n{plan}");
    }
}
