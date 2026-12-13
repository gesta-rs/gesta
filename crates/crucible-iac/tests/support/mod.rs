//! A fake cloud with three resource types, idempotent providers, fault injection, and a state
//! store that crashes after a set number of writes.
//!
//! The cloud enforces the orderings a real one would: a function or trigger needs its bucket to
//! exist, a bucket in use cannot be deleted, and a trigger cannot move to another bucket. An engine
//! that orders work wrongly, or updates what must be replaced, fails here.
#![allow(dead_code)]

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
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
pub struct Crashing<'a, S = MemoryStore> {
    pub inner: &'a S,
    writes_left: Rc<Cell<usize>>,
}

impl<'a, S> Crashing<'a, S> {
    pub fn after(inner: &'a S, writes: usize) -> Self {
        Self { inner, writes_left: Rc::new(Cell::new(writes)) }
    }

    /// A store that crashes with others: `writes` counts the writes to all of them.
    pub fn sharing(inner: &'a S, writes: &Rc<Cell<usize>>) -> Self {
        Self { inner, writes_left: writes.clone() }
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

impl<S: StateStore> StateStore for Crashing<'_, S> {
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
    async fn history(
        &self,
        stage: &StageId,
        before: Option<u64>,
        limit: usize,
    ) -> Result<Option<crucible_iac::History>, StoreError> {
        self.inner.history(stage, before, limit).await
    }
    async fn reseal_entry(
        &self,
        stage: &StageId,
        seq: u64,
        bytes: &[u8],
    ) -> Result<(), StoreError> {
        self.write()?;
        self.inner.reseal_entry(stage, seq, bytes).await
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
pub struct World<S = MemoryStore> {
    pub cloud: Rc<Cloud>,
    pub store: S,
    ids: Rc<Cell<u64>>,
    /// How the trigger provider plans a bucket id it cannot see yet.
    pub unknowns: Cell<Unknowns>,
    /// The state key every engine made here opens the stage with: a sealed world.
    pub key: Option<Key>,
}

impl Default for World<MemoryStore> {
    fn default() -> Self {
        Self::on(MemoryStore::new())
    }
}

impl World<MemoryStore> {
    /// A world whose state is sealed with a random key.
    pub fn sealed() -> Self {
        Self::sealed_on(MemoryStore::new())
    }

    /// A plain world and a sealed one, for suites that must pass on both.
    pub fn both() -> [Self; 2] {
        [Self::default(), Self::sealed()]
    }
}

impl<S> World<S> {
    /// A plain world whose state lives in `store`.
    pub fn on(store: S) -> Self {
        Self {
            cloud: Rc::default(),
            store,
            ids: Rc::default(),
            unknowns: Cell::default(),
            key: None,
        }
    }

    /// A world sealed with a random key, whose state lives in `store`.
    pub fn sealed_on(store: S) -> Self {
        Self { key: Some(Key::generate().unwrap()), ..Self::on(store) }
    }

    pub fn providers(&self) -> Providers {
        Providers::new()
            .with::<Bucket>(Buckets(self.cloud.clone()))
            .with::<Function>(Functions(self.cloud.clone()))
            .with::<Trigger>(Triggers { cloud: self.cloud.clone(), unknowns: self.unknowns.get() })
    }

    pub fn engine_on<T: StateStore>(&self, store: T) -> Engine<T> {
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

    pub fn log(&self) -> Vec<String> {
        self.cloud.log.borrow().clone()
    }

    pub fn take_log(&self) -> Vec<String> {
        std::mem::take(&mut *self.cloud.log.borrow_mut())
    }
}

impl<S: StateStore> World<S> {
    pub fn engine(&self) -> Engine<&S> {
        self.engine_on(&self.store)
    }

    pub fn rows(&self) -> Vec<ResourceState> {
        pollster::block_on(self.engine().read(&stage())).unwrap()
    }

    /// Write `row` behind the engine's back, as plaintext JSON.
    pub fn put_row(&self, row: &ResourceState) {
        pollster::block_on(self.store.put(&stage(), &row.fqn, &serde_json::to_vec(row).unwrap()))
            .unwrap();
    }

    pub fn row(&self, fqn: &str) -> ResourceState {
        self.rows().into_iter().find(|r| r.fqn == fqn).unwrap_or_else(|| panic!("no row for {fqn}"))
    }
}

/// Plan and apply `program` (or a destroy, with `None`) on `engine`.
pub fn run<S: StateStore>(
    engine: &Engine<S>,
    program: Option<&dyn Fn(&mut Stack)>,
) -> Result<(Plan, Report), Error> {
    pollster::block_on(async {
        let session = engine.open(&stage()).await?;
        let plan = match program {
            Some(program) => {
                let mut stack = session.stack().await;
                program(&mut stack);
                session.plan(&stack).await?
            }
            None => session.plan_destroy().await?,
        };
        let report = session.apply(&plan).await?;
        Ok((plan, report))
    })
}

pub fn deploy<S: StateStore>(world: &World<S>, program: &dyn Fn(&mut Stack)) -> (Plan, Report) {
    run(&world.engine(), Some(program)).unwrap()
}

/// Every row settled (`created`/`updated`, no old copies), and nothing left to do.
pub fn assert_settled<S: StateStore>(world: &World<S>, program: Option<&dyn Fn(&mut Stack)>) {
    for row in world.rows() {
        assert!(
            matches!(row.status, Status::Created | Status::Updated) && row.old.is_empty(),
            "unsettled row: {row:#?}"
        );
    }
    let engine = world.engine();
    let plan = pollster::block_on(async {
        let session = engine.open(&stage()).await.unwrap();
        match program {
            Some(program) => {
                let mut stack = session.stack().await;
                program(&mut stack);
                session.plan(&stack).await.unwrap()
            }
            None => session.plan_destroy().await.unwrap(),
        }
    });
    if program.is_some() {
        assert!(!plan.has_changes(), "expected no changes, got:\n{plan}");
    } else {
        assert!(plan.steps().is_empty(), "expected empty state, got:\n{plan}");
    }
}

// ---- the script and its suites ------------------------------------------------------------

pub fn v1(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("eu"));
    stack.add("thumbs", Function { bucket: photos.output("id"), memory: 128 });
    stack.add("logs", Bucket::new("us"));
    stack.output("photos_url", photos.output::<String>("url"));
}

/// photos moves region (create-first replace), thumbs grows (update), logs goes (orphan delete),
/// archive appears (create, with a fixed name).
pub fn v2(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("us"));
    stack.add("thumbs", Function { bucket: photos.output("id"), memory: 256 });
    stack.add("archive", Bucket { name: Some("archive".into()), ..Bucket::new("eu") });
}

/// archive moves region: a fixed name cannot exist twice, so it is replaced delete-first.
pub fn v3(stack: &mut Stack) {
    let photos = stack.add("photos", Bucket::new("us"));
    stack.add("thumbs", Function { bucket: photos.output("id"), memory: 256 });
    stack.add("archive", Bucket { name: Some("archive".into()), ..Bucket::new("us") });
}

pub type Program = Option<fn(&mut Stack)>;

/// Deploy v1, v2, v3, then destroy.
pub const SCRIPT: [Program; 4] = [Some(v1), Some(v2), Some(v3), None];

pub fn program(p: &Program) -> Option<&dyn Fn(&mut Stack)> {
    p.as_ref().map(|f| f as &dyn Fn(&mut Stack))
}

/// The cloud's shape after each step of [`SCRIPT`], without crashes or faults.
pub fn reference_shapes() -> Vec<Vec<String>> {
    let world = World::default();
    SCRIPT
        .iter()
        .map(|p| {
            let (_, report) = run(&world.engine(), program(p)).unwrap();
            assert!(report.succeeded(), "{report:#?}");
            world.cloud.shape()
        })
        .collect()
}

/// Everything a stage holds: rows, keyring and outputs record.
pub type Held = (BTreeMap<String, Vec<u8>>, Option<Vec<u8>>, Option<Vec<u8>>);

pub fn held(store: &impl StateStore) -> Held {
    let stage = stage();
    pollster::block_on(async {
        (
            store.list(&stage).await.unwrap(),
            store.keyring(&stage).await.unwrap(),
            store.outputs(&stage).await.unwrap(),
        )
    })
}

pub fn moved_to(store: &impl StateStore) -> Option<String> {
    pollster::block_on(store.moved(&stage())).unwrap()
}

/// Whether a run opens the stage in `store`. Refused only as moved; an empty, unmarked store
/// is not tried, since opening it with a key would seal it.
fn opens<S, T: StateStore>(world: &World<S>, store: &T) -> bool {
    if held(store) == (BTreeMap::new(), None, None) && moved_to(store).is_none() {
        return false;
    }
    let engine = world.engine_on(store);
    let opened = pollster::block_on(async {
        let session = engine.open(&stage()).await?;
        session.close().await
    });
    assert!(opened.is_ok() || matches!(opened, Err(StoreError::Moved { .. })), "{opened:?}");
    opened.is_ok()
}

/// Deploy v1 to a sealed world from `source`, then migrate it to a store from `target`,
/// crashing after each write of the migrate, to either store, and running it again. Every run
/// ends where an uncrashed migrate does; after every crash the state is whole in one store,
/// and a run opens at most one of them, only a whole one. Returns the crashes.
pub fn every_crash_while_migrating_converges_in<A: StateStore, B: StateStore>(
    source: impl Fn() -> World<A>,
    from: &str,
    target: impl Fn() -> B,
    to: &str,
) -> usize {
    for writes in 0.. {
        let world = source();
        assert!(world.key.is_some(), "migrate a sealed stage: its keyring moves too");
        deploy(&world, &v1);
        let original = held(&world.store);
        // An uncrashed migrate leaves the source its keyring and its marker.
        let moved_out = (BTreeMap::new(), original.1.clone(), None);
        let target = target();
        let budget = Rc::new(Cell::new(writes));
        let (crashing_source, crashing_target) =
            (Crashing::sharing(&world.store, &budget), Crashing::sharing(&target, &budget));
        let crashed = pollster::block_on(crucible_iac::migrate(
            &crashing_source,
            from,
            &crashing_target,
            to,
            &stage(),
        ));
        if crashed.is_ok() {
            assert!(held(&target) == original && held(&world.store) == moved_out);
            return writes;
        }
        let at = format!("a crash after {writes} writes");
        let whole = held(&world.store) == original || held(&target) == original;
        assert!(whole, "{at} lost the state");
        let (from_opens, to_opens) = (opens(&world, &world.store), opens(&world, &target));
        assert!(!(from_opens && to_opens), "{at}: both stores open");
        assert!(!from_opens || held(&world.store) == original, "{at}: a partial source opens");
        assert!(!to_opens || held(&target) == original, "{at}: a partial target opens");
        pollster::block_on(crucible_iac::migrate(&world.store, from, &target, to, &stage()))
            .unwrap_or_else(|e| panic!("{at}, then: {e}"));
        assert!(held(&target) == original, "{at}: the target");
        assert!(held(&world.store) == moved_out, "{at}: the source");
        assert_eq!(moved_to(&target), None, "{at}");
        assert_eq!(moved_to(&world.store).as_deref(), Some(to), "{at}");
        // The stage carries on in the target.
        let (_, report) = run(&world.engine_on(&target), Some(&v2)).unwrap();
        assert!(report.succeeded(), "{at}: {report:#?}");
    }
    unreachable!()
}

/// Crash the store at every write of every step of [`SCRIPT`], restart, and finish the script.
/// Every recovery must converge to exactly what an uncrashed run builds. Returns the crashes.
pub fn every_crash_point_recovers_in<S: StateStore>(new_world: impl Fn() -> World<S>) -> usize {
    let shapes = reference_shapes();
    let mut crashes = 0;
    for (i, step) in SCRIPT.iter().enumerate() {
        for writes in 0.. {
            let world = new_world();
            for earlier in &SCRIPT[..i] {
                run(&world.engine(), program(earlier)).unwrap();
            }
            let crashed =
                run(&world.engine_on(Crashing::after(&world.store, writes)), program(step));
            match crashed {
                Ok((_, report)) => {
                    assert!(report.succeeded(), "{report:#?}");
                    break; // the step needs fewer writes than allowed: every point is covered
                }
                Err(Error::Store(StoreError::Io { .. })) => crashes += 1,
                Err(e) => panic!("step {i}, crash after {writes} writes: {e}"),
            }
            let (_, report) = run(&world.engine(), program(step)).unwrap();
            let at = format!("step {i}, crash after {writes} writes");
            assert!(report.succeeded(), "{at}: {report:#?}");
            assert_eq!(world.cloud.shape(), shapes[i], "{at}");
            assert_settled(&world, program(step));
            for later in &SCRIPT[i + 1..] {
                let (_, report) = run(&world.engine(), program(later)).unwrap();
                assert!(report.succeeded(), "{at}, later step: {report:#?}");
            }
            assert!(world.cloud.shape().is_empty(), "{at}: leaked {:?}", world.cloud.shape());
        }
    }
    crashes
}

/// Fail every provider call of every step of [`SCRIPT`], before it takes effect and after, then
/// rerun: each must converge like an unfaulted run. Returns the faults.
pub fn every_provider_failure_recovers_in<S: StateStore>(
    new_world: impl Fn() -> World<S>,
) -> usize {
    let shapes = reference_shapes();
    let mut faults = 0;
    for (i, step) in SCRIPT.iter().enumerate() {
        let calls: BTreeSet<(String, bool)> = {
            let world = new_world();
            for earlier in &SCRIPT[..i] {
                run(&world.engine(), program(earlier)).unwrap();
            }
            world.cloud.calls.borrow_mut().clear();
            run(&world.engine(), program(step)).unwrap();
            let calls = world.cloud.calls.borrow();
            calls.iter().map(|(op, fqn)| (fqn.clone(), *op == Op::Delete)).collect()
        };
        for (fqn, is_delete) in &calls {
            let op = if *is_delete { Op::Delete } else { Op::Reconcile };
            for when in [When::Before, When::After] {
                let at = format!("step {i}, {op:?} {fqn} failing {when:?}");
                let world = new_world();
                for earlier in &SCRIPT[..i] {
                    run(&world.engine(), program(earlier)).unwrap();
                }
                world.cloud.fail(op, fqn, when);
                let (_, report) = run(&world.engine(), program(step)).unwrap();
                assert!(!report.succeeded(), "{at}: the fault did not strike");
                faults += 1;
                let (_, report) = run(&world.engine(), program(step)).unwrap();
                assert!(report.succeeded(), "{at}: {report:#?}");
                assert_eq!(world.cloud.shape(), shapes[i], "{at}");
                assert_settled(&world, program(step));
                for later in &SCRIPT[i + 1..] {
                    run(&world.engine(), program(later)).unwrap();
                }
                assert!(world.cloud.shape().is_empty(), "{at}: leaked");
            }
        }
    }
    faults
}
