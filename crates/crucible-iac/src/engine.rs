//! The engine and its sessions: one locked stage at a time.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value as Json;

use crate::apply::{Report, apply};
use crate::input::{pick, resolve};
use crate::names::{StageId, new_instance_id};
use crate::plan::{Plan, plan};
use crate::resource::Providers;
use crate::seal::{
    KeyWrapper, Keyring, OpenKeyring, SealError, Sealing, finish_stage, open_stage, read_stage,
};
use crate::stack::Stack;
use crate::state::{Codec, Lock, ResourceState, StateStore, StoreError};

/// Concurrent provider calls by default.
pub const DEFAULT_CONCURRENCY: usize = 8;

/// Why a plan or apply could not run (as opposed to a step failing, which is in the [`Report`]).
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the stack is invalid:\n  - {}", .0.join("\n  - "))]
    Invalid(Vec<String>),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Secret(#[from] crate::secret::SecretError),
    #[error(transparent)]
    Seal(#[from] SealError),
    #[error("this plan is for {plan}, but the session is for {session}")]
    WrongStage { plan: String, session: String },
    #[error("the state changed since this plan was made; plan again")]
    StalePlan,
}

/// Plans and applies stacks against a [`StateStore`] with a set of [`Providers`].
pub struct Engine<S> {
    store: S,
    providers: Providers,
    concurrency: usize,
    new_id: Box<dyn Fn(&str) -> String>,
    keys: Vec<Box<dyn KeyWrapper>>,
}

impl<S: StateStore> Engine<S> {
    pub fn new(store: S, providers: Providers) -> Self {
        Self {
            store,
            providers,
            concurrency: DEFAULT_CONCURRENCY,
            new_id: Box::new(new_instance_id),
            keys: Vec::new(),
        }
    }

    /// Open stages with `key` too. A plaintext stage opened with a key is sealed, under every
    /// key the engine has; a sealed stage opens with any key its keyring holds. See
    /// [`crate::seal`].
    pub fn with_state_key(mut self, key: impl KeyWrapper + 'static) -> Self {
        self.keys.push(Box::new(key));
        self
    }

    fn wrappers<'k>(&'k self, keys: &[&'k dyn KeyWrapper]) -> Vec<&'k dyn KeyWrapper> {
        self.keys.iter().map(|k| &**k as &dyn KeyWrapper).chain(keys.iter().copied()).collect()
    }

    /// At most `n` provider calls at once (at least 1).
    pub fn with_concurrency(mut self, n: usize) -> Self {
        self.concurrency = n.max(1);
        self
    }

    /// Replace instance id generation (given the resource's fqn), e.g. with a counter in tests.
    /// Ids must be unique and stable once written: they name cloud resources.
    pub fn with_instance_ids(mut self, new_id: impl Fn(&str) -> String + 'static) -> Self {
        self.new_id = Box::new(new_id);
        self
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// Lock `stage` for this session. Fails with [`StoreError::Locked`] while another session
    /// (here or in another process) holds it. With the engine's keys, an empty stage is sealed,
    /// a plaintext stage with rows is refused (see [`Engine::seal`]), and a sealing or rotation
    /// a crash interrupted is finished. Every row must open, or nothing is written and the error
    /// names the row.
    pub fn open(&self, stage: &StageId) -> Result<Session<'_, S>, StoreError> {
        self.open_with(stage, &[])
    }

    /// [`Engine::open`] with `keys` as well as the engine's own.
    pub fn open_with(
        &self,
        stage: &StageId,
        keys: &[&dyn KeyWrapper],
    ) -> Result<Session<'_, S>, StoreError> {
        self.lock_and_open(stage, keys, false)
    }

    fn lock_and_open(
        &self,
        stage: &StageId,
        keys: &[&dyn KeyWrapper],
        seal: bool,
    ) -> Result<Session<'_, S>, StoreError> {
        let since =
            SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or_default();
        let holder = format!("process {} (since unix time {since})", std::process::id());
        let lock = self.store.lock(stage, &holder)?;
        let (keyring, sealing) = open_stage(&self.store, stage, &self.wrappers(keys), seal)?;
        let codec = Codec::new(stage, keyring.as_ref().map(OpenKeyring::sealer));
        Ok(Session { engine: self, stage: stage.clone(), codec, keyring, sealing, _lock: lock })
    }

    /// [`Engine::open`], sealing the stage first if it holds plaintext rows. `open` seals only
    /// an empty stage, and refuses a plaintext one with rows when it has keys: that is also what a
    /// sealed stage looks like after someone removed its keyring and replaced its rows.
    pub fn seal(&self, stage: &StageId) -> Result<Session<'_, S>, StoreError> {
        self.seal_with(stage, &[])
    }

    /// [`Engine::seal`] with `keys` as well as the engine's own.
    pub fn seal_with(
        &self,
        stage: &StageId,
        keys: &[&dyn KeyWrapper],
    ) -> Result<Session<'_, S>, StoreError> {
        self.lock_and_open(stage, keys, true)
    }

    /// The stage's rows, sorted by fqn, opened with the engine's keys, without taking the lock or
    /// writing anything.
    pub fn read(&self, stage: &StageId) -> Result<Vec<ResourceState>, StoreError> {
        read_stage(&self.store, stage, &self.wrappers(&[]))
    }
}

/// A locked stage: plan, apply and inspect it. Dropping the session releases the lock.
pub struct Session<'e, S> {
    engine: &'e Engine<S>,
    stage: StageId,
    codec: Codec,
    keyring: Option<OpenKeyring>,
    sealing: Sealing,
    _lock: Lock<'e>,
}

impl<S> std::fmt::Debug for Session<'_, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session").field("stage", &self.stage).finish_non_exhaustive()
    }
}

impl<S: StateStore> Session<'_, S> {
    pub fn stage(&self) -> &StageId {
        &self.stage
    }

    /// An empty stack for this session's stage, for the program to fill in. It knows whether the
    /// stage is sealed, and the values of the generated secrets in its state
    /// ([`Stack::generated_secret`]).
    pub fn stack(&self) -> Stack {
        match self.rows() {
            Ok(rows) => Stack::from_state(self.stage.clone(), self.keyring.is_some(), &rows),
            Err(e) => {
                let mut stack = Stack::new(self.stage.clone());
                stack.error(format!("cannot read the state of {}: {e}", self.stage));
                stack
            }
        }
    }

    /// What opening the stage did about sealing.
    pub fn sealing(&self) -> Sealing {
        self.sealing
    }

    /// The stage's keyring, if its state is sealed.
    pub fn keyring(&self) -> Option<&Keyring> {
        self.keyring.as_ref().map(OpenKeyring::keyring)
    }

    fn open_keyring(&self) -> Result<OpenKeyring, Error> {
        let not_sealed = || {
            SealError::Refused(format!("the state of {} is not sealed; seal it first", self.stage))
        };
        Ok(self.keyring.clone().ok_or_else(not_sealed)?)
    }

    /// Write `ring` as the stage's keyring, and seal and open with it from now on.
    fn keep(&mut self, ring: OpenKeyring) -> Result<(), Error> {
        self.engine.store.put_keyring(&self.stage, &ring.keyring().to_bytes()?)?;
        self.codec = Codec::new(&self.stage, Some(ring.sealer()));
        self.keyring = Some(ring);
        Ok(())
    }

    /// Wrap the data key under `keys` too (`state rekey --add`). One keyring write.
    pub fn add_keys(&mut self, keys: &[&dyn KeyWrapper]) -> Result<(), Error> {
        let mut ring = self.open_keyring()?;
        ring.add(keys)?;
        self.keep(ring)
    }

    /// Wrap the data key under `keys` only, so no other key opens the stage (`state rekey`).
    /// One keyring write.
    pub fn rekey(&mut self, keys: &[&dyn KeyWrapper]) -> Result<(), Error> {
        let mut ring = self.open_keyring()?;
        ring.replace(keys)?;
        self.keep(ring)
    }

    /// Drop the key with wrapper id `id` (`state rekey --remove`); refused for the last one.
    /// One keyring write.
    pub fn remove_key(&mut self, id: &str) -> Result<(), Error> {
        let mut ring = self.open_keyring()?;
        ring.remove(id)?;
        self.keep(ring)
    }

    /// Seal every row under a new data key and drop the old one (`state rekey
    /// --rotate-data-key`). The new key is wrapped by the same keys as the old, so the engine's
    /// keys and `keys` must open every one of the old key's wrappings. Writes the keyring with
    /// both keys, each row, then the keyring without the old key; until the last write both
    /// keys open rows, and a crash converges on the next locked run.
    pub fn rotate_data_key(&mut self, keys: &[&dyn KeyWrapper]) -> Result<(), Error> {
        let mut ring = self.open_keyring()?;
        ring.rotate(&self.engine.wrappers(keys))?;
        self.engine.store.put_keyring(&self.stage, &ring.keyring().to_bytes()?)?;
        finish_stage(&self.engine.store, &self.stage, &mut ring)?;
        self.codec = Codec::new(&self.stage, Some(ring.sealer()));
        self.keyring = Some(ring);
        Ok(())
    }

    /// The current state rows, sorted by fqn.
    pub fn rows(&self) -> Result<Vec<ResourceState>, Error> {
        let stored = self.engine.store.list(&self.stage)?;
        let rows = stored.iter().map(|(fqn, bytes)| self.codec.decode(fqn, bytes));
        Ok(rows.collect::<Result<_, _>>()?)
    }

    fn check_stage(&self, stage: &StageId) -> Result<(), Error> {
        if stage != &self.stage {
            return Err(Error::WrongStage {
                plan: stage.to_string(),
                session: self.stage.to_string(),
            });
        }
        Ok(())
    }

    /// Plan bringing the stage to `stack`. Every problem with the stack is reported at once.
    pub fn plan(&self, stack: &Stack) -> Result<Plan, Error> {
        self.check_stage(stack.stage())?;
        plan(&self.engine.providers, &self.stage, Some(stack), self.rows()?).map_err(Error::Invalid)
    }

    /// Plan deleting everything in the stage's state, using only the state and the providers.
    pub fn plan_destroy(&self) -> Result<Plan, Error> {
        plan(&self.engine.providers, &self.stage, None, self.rows()?).map_err(Error::Invalid)
    }

    /// Carry out `plan`. Step failures are in the [`Report`]; an `Err` means the run could not
    /// start, or a store write failed and the run stopped where it was (as a crash would).
    pub async fn apply(&self, plan: &Plan) -> Result<Report, Error> {
        self.check_stage(plan.stage())?;
        if self.rows()? != plan.rows {
            return Err(Error::StalePlan);
        }
        let engine = self.engine;
        let store = (&engine.store, &self.codec);
        Ok(apply(store, &engine.providers, &*engine.new_id, engine.concurrency, plan).await?)
    }

    /// Lift a resource's protection in state ([`Stack::protect`]), so a plan may delete or
    /// replace it. A deploy whose program still protects it protects it again. Returns whether it
    /// was protected.
    pub fn unprotect(&self, fqn: &str) -> Result<bool, Error> {
        let Some(mut row) = self.rows()?.into_iter().find(|r| r.fqn == fqn && r.protected) else {
            return Ok(false);
        };
        row.protected = false;
        self.engine.store.put(&self.stage, &row.fqn, &self.codec.encode(&row)?)?;
        Ok(true)
    }

    /// The stack's outputs as of the current state (those that can be resolved).
    pub fn outputs(&self, stack: &Stack) -> Result<BTreeMap<String, Json>, Error> {
        self.check_stage(stack.stage())?;
        let rows: BTreeMap<String, ResourceState> =
            self.rows()?.into_iter().map(|r| (r.fqn.clone(), r)).collect();
        let lookup =
            |r: &crate::Reference| pick(rows.get(&r.fqn)?.attrs.as_ref()?, &r.path).cloned();
        Ok(stack
            .outputs()
            .iter()
            .filter_map(|(name, value)| Some((name.clone(), resolve(value, &lookup).ok()?)))
            .collect())
    }
}
