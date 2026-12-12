//! The engine and its sessions: one locked stage at a time.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value as Json;

use crate::apply::{Report, apply};
use crate::input::{pick, resolve};
use crate::names::{StageId, new_instance_id};
use crate::plan::{Plan, plan};
use crate::resource::Providers;
use crate::stack::Stack;
use crate::state::{Lock, ResourceState, StateStore, StoreError};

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
}

impl<S: StateStore> Engine<S> {
    pub fn new(store: S, providers: Providers) -> Self {
        Self {
            store,
            providers,
            concurrency: DEFAULT_CONCURRENCY,
            new_id: Box::new(new_instance_id),
        }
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
    /// (here or in another process) holds it.
    pub fn open(&self, stage: &StageId) -> Result<Session<'_, S>, StoreError> {
        let since =
            SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or_default();
        let holder = format!("process {} (since unix time {since})", std::process::id());
        let lock = self.store.lock(stage, &holder)?;
        Ok(Session { engine: self, stage: stage.clone(), _lock: lock })
    }
}

/// A locked stage: plan, apply and inspect it. Dropping the session releases the lock.
pub struct Session<'e, S> {
    engine: &'e Engine<S>,
    stage: StageId,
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

    /// An empty stack for this session's stage, for the program to fill in.
    pub fn stack(&self) -> Stack {
        Stack::new(self.stage.clone())
    }

    /// The current state rows, sorted by fqn.
    pub fn rows(&self) -> Result<Vec<ResourceState>, Error> {
        let mut rows = self.engine.store.list(&self.stage)?;
        rows.sort_by(|a, b| a.fqn.cmp(&b.fqn));
        Ok(rows)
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
        Ok(apply(&engine.store, &engine.providers, &*engine.new_id, engine.concurrency, plan)
            .await?)
    }

    /// Lift a resource's protection in state ([`Stack::protect`]), so a plan may delete or
    /// replace it. A deploy whose program still protects it protects it again. Returns whether it
    /// was protected.
    pub fn unprotect(&self, fqn: &str) -> Result<bool, Error> {
        let Some(mut row) = self.rows()?.into_iter().find(|r| r.fqn == fqn && r.protected) else {
            return Ok(false);
        };
        row.protected = false;
        self.engine.store.put(&self.stage, &row)?;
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
