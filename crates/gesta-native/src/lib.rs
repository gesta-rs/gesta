//! A single-process Gesta host on local SQLite. [`Stage::lock`] owns a deployment until its
//! last writer closes. Open it on a Tokio `LocalSet`, activate the checked deployment and
//! supervise [`Native::start`]. If the scheduler exits, stop serving and reopen from disk.
//! The deployment target `gesta-deploy-native` performs these checks for applications.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

use gesta_core::{Millis, Model};
use gesta_host::{HostError, Limits, SqlError, TokenKeys, handlers::Handlers, vault::Unlocked};
use resources::Resources;
use std::{
    cell::{Cell, RefCell},
    fmt::Display,
    ops::Deref,
    rc::Rc,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Notify;

mod client;
mod decide;
mod delivery;
#[cfg(test)]
mod durability;
mod history;
pub mod http;
mod observe;
pub mod resources;
mod rotation;
mod scheduler;
mod stage;
mod storage;
mod watch;

use scheduler::Pass;
pub use stage::{InventoryPage, Stage};
pub use watch::Watcher;

const PASS_BUDGET: Duration = Duration::from_millis(100);
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// Resolved, stage-local inputs. Use fresh handler instances for each deployment.
pub struct Config {
    pub model: Arc<Model>,
    pub tokens: TokenKeys,
    pub vault: Option<Rc<Unlocked>>,
    pub limits: Limits,
    pub read_wait: Millis,
    pub watch_age: Millis,
    pub handlers: Handlers,
    pub resources: Resources,
}

/// Cloneable client and owner of local single-writer objects. Clones share the same slots,
/// deadlines and credentials. No borrow of an object's connection crosses an await.
#[derive(Clone)]
pub struct Native(Rc<Inner>);

#[doc(hidden)]
pub struct Inner {
    telemetry: observe::Adapter,
    model: Arc<Model>,
    tokens: TokenKeys,
    vault: Option<Rc<Unlocked>>,
    limits: Limits,
    read_wait: Millis,
    handlers: Handlers,
    resources: Resources,
    namespace: String,
    rotation: rotation::Rotation,
    watches: watch::Watches,
    changed: Notify,
    slots: RefCell<storage::Slots>,
    schedule: RefCell<scheduler::Schedule>,
    fatal: Cell<bool>,
    started: Cell<bool>,
    stage: Stage,
}
impl Deref for Native {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        &self.0
    }
}

impl Native {
    /// The exact model used for dispatch.
    pub fn model(&self) -> &Model {
        &self.model
    }
    /// Bound local resources for application-specific reads.
    pub fn resources(&self) -> &Resources {
        &self.resources
    }
    /// Identity pinned by deployment and inventory.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    fn check_live(&self) -> Result<(), HostError> {
        if self.fatal.get() { Err(failure("native storage requires restart")) } else { Ok(()) }
    }
    fn poison(&self) {
        self.fatal.set(true);
        self.changed.notify_waiters();
    }
}

/// Unix milliseconds. Object stamps and timer payloads never drive the scheduler clock.
pub fn now() -> Millis {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}
fn failure(error: impl Display) -> HostError {
    HostError::Sql(SqlError(error.to_string()))
}

/// Rendezvous for the subprocess crash suite. Production builds have no environment switch.
#[doc(hidden)]
#[inline]
pub fn barrier(_point: &str) {
    #[cfg(feature = "test-hooks")]
    {
        use std::sync::LazyLock;
        static POINT: LazyLock<Option<String>> =
            LazyLock::new(|| std::env::var("GESTA_TEST_BARRIER").ok());
        if POINT.as_deref() == Some(_point) {
            println!("barrier {_point}");
            loop {
                std::thread::park();
            }
        }
    }
}
