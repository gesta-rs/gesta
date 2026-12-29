use std::{
    cell::Cell,
    collections::HashMap,
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
};

use gesta_core::{Address, Millis, ObjectKind};
use gesta_host::{
    Applied, HostError, Object, SqlConn,
    driver::{self, Committed},
    observe::Transaction,
    panic_message,
};
use gesta_sqlite::SqliteConn;

use crate::{Native, barrier, failure, now};

pub(super) const MAX_OPEN: usize = 128;

#[cfg(feature = "test-hooks")]
thread_local! {
    static WRITE: Cell<Option<fn(&str)>> = const { Cell::new(None) };
}

pub(crate) struct Slot {
    pub object: Rc<Object>,
    pub db: SqliteConn,
    touched: Cell<u64>,
}

#[derive(Default)]
pub(crate) struct Slots {
    open: HashMap<String, Rc<Slot>>,
    tick: u64,
}

impl Slots {
    fn get(&mut self, name: &str) -> Option<Rc<Slot>> {
        let slot = self.open.get(name)?;
        self.tick = self.tick.wrapping_add(1);
        slot.touched.set(self.tick);
        Some(slot.clone())
    }
    fn reserve(&mut self, name: &str) -> Result<(), HostError> {
        if self.open.len() < MAX_OPEN {
            return Ok(());
        }
        let victim = self
            .open
            .iter()
            .filter(|(_, s)| Rc::strong_count(s) == 1 && Rc::strong_count(&s.object) == 1)
            .min_by_key(|(_, s)| s.touched.get())
            .map(|(name, _)| name.clone());
        let Some(victim) = victim else {
            return Err(HostError::Answered {
                object: name.to_owned(),
                status: 503,
                error: "object capacity exhausted".into(),
                retryable: true,
                defer: Some(100),
            });
        };
        self.open.remove(&victim);
        Ok(())
    }
}

pub(crate) fn follows(address: &Address, host: &Native) -> bool {
    address.kind == ObjectKind::Part
        || (address.kind == ObjectKind::View && host.model.relays(&address.name).is_some())
}

/// A rollback build can verify a stored identity without constructing its model kit.
fn verify(db: &SqliteConn, address: &Address) -> Result<(), HostError> {
    let exists = db
        .connection()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='gesta_meta')",
            [],
            |r| r.get::<_, bool>(0),
        )
        .map_err(failure)?;
    if exists {
        let mismatch=db.connection().query_row("SELECT EXISTS(SELECT 1 FROM gesta_meta WHERE id=1 AND (kind<>?1 OR name<>?2 OR key<>?3))",[address.kind.tag(),&address.name,&address.key],|r|r.get::<_,bool>(0)).map_err(failure)?;
        if mismatch {
            return Err(failure("object file and protocol identity differ"));
        }
    }
    Ok(())
}

pub(crate) fn registration(db: &SqliteConn) -> Result<(Option<Millis>, bool), HostError> {
    db.connection()
        .query_row("SELECT due_ms,running FROM native_wake WHERE singleton=1", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .map_err(failure)
}

pub(crate) fn set_wake(
    db: &SqliteConn,
    due: Option<Millis>,
    running: bool,
) -> Result<(), HostError> {
    if db
        .connection()
        .execute(
            "UPDATE native_wake SET due_ms=?1,running=?2 WHERE singleton=1",
            rusqlite::params![due, running],
        )
        .map_err(failure)?
        != 1
    {
        return Err(failure("missing wake registration"));
    }
    Ok(())
}

fn lower(db: &SqliteConn, at: Millis) -> Result<(), HostError> {
    let (old, running) = registration(db)?;
    if old.is_none_or(|value| at < value) {
        set_wake(db, Some(at), running)?;
    }
    Ok(())
}

impl Native {
    pub(crate) fn recover(&self) -> Result<(), HostError> {
        let mut statement = self
            .catalog()
            .prepare("SELECT id,name FROM native_files WHERE kind='object' ORDER BY seq")
            .map_err(failure)?;
        let mut rows = statement.query([]).map_err(failure)?;
        while let Some(row) = rows.next().map_err(failure)? {
            let name: String = row.get(1).map_err(failure)?;
            let address = Address::parse(self.model.name(), &name)
                .ok_or_else(|| failure("invalid stored address"))?;
            if row.get::<_, String>(0).map_err(failure)? != self.object_id(&name)
                || self.model.object_name(&address) != name
            {
                return Err(failure("invalid object catalog entry"));
            }
            let db = self.stage.object_db(&name)?;
            verify(&db, &address)?;
            let (mut due, running) = registration(&db)?;
            if !self.model.contains(&address) {
                if running || due.is_some() {
                    eprintln!("native wake blocked by undeclared object type {}", address.name);
                }
                continue;
            }
            if running {
                due = driver::earliest(due, Some(now()));
                self.transaction(&db, |db| set_wake(db, due, false))?;
            }
            if follows(&address, self) {
                due = driver::earliest(due, Some(now()));
            }
            if let Some(at) = due {
                self.schedule.borrow_mut().insert(&name, at, running);
            }
        }
        Ok(())
    }

    fn build_object(&self, name: &str) -> Result<Rc<Object>, HostError> {
        let mut object = Object::from_name(self.model.clone(), name)?.with_limits(self.limits);
        if object.name() != name {
            return Err(HostError::UnknownObject(name.into()));
        }
        if let Some(vault) = &self.vault {
            object = object.with_vault(vault.clone());
        }
        Ok(Rc::new(object))
    }

    pub(crate) fn object(&self, name: &str) -> Result<Rc<Object>, HostError> {
        self.check_live()?;
        if let Some(slot) = self.slots.borrow_mut().get(name) {
            return Ok(slot.object.clone());
        }
        self.build_object(name)
    }

    pub(crate) fn slot(&self, name: &str) -> Result<Rc<Slot>, HostError> {
        self.check_live()?;
        let mut slots = self.slots.borrow_mut();
        if let Some(slot) = slots.get(name) {
            return Ok(slot);
        }
        let object = self.build_object(name)?;
        if object.address().kind == ObjectKind::Relay {
            return Err(HostError::NotWatchable(name.into()));
        }
        slots.reserve(name)?;
        let db = self.stage.object_db(name)?;
        verify(&db, object.address())?;
        slots.tick = slots.tick.wrapping_add(1);
        let slot = Rc::new(Slot { db, object, touched: Cell::new(slots.tick) });
        slots.open.insert(name.to_owned(), slot.clone());
        Ok(slot)
    }

    pub(crate) fn transaction<T>(
        &self,
        db: &SqliteConn,
        work: impl FnOnce(&SqliteConn) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        self.check_live()?;
        db.begin()?;
        let value = catch_unwind(AssertUnwindSafe(|| work(db)))
            .unwrap_or_else(|p| Err(HostError::Panicked(panic_message(p.as_ref()))));
        match value {
            Ok(value) => match db.commit() {
                Ok(()) => Ok(value),
                Err(_) => {
                    self.poison();
                    Err(HostError::Unreachable {
                        object: "native storage".into(),
                        error: "uncertain commit outcome".into(),
                    })
                }
            },
            Err(error) => {
                // SQLITE_FULL can end the transaction itself.
                if !db.connection().is_autocommit() && db.rollback().is_err() {
                    self.poison();
                }
                Err(error)
            }
        }
    }

    pub(crate) fn raw<T>(
        &self,
        id: &str,
        work: impl FnOnce(&dyn SqlConn) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        let name = self.name_for_id(id)?.ok_or_else(|| HostError::UnknownObject(id.to_owned()))?;
        if let Some(slot) = self.slots.borrow_mut().get(&name) {
            let result = self.transaction(&slot.db, |db| work(db));
            slot.object.invalidate();
            return result;
        }
        self.transaction(&self.stage.object_db(&name)?, |db| work(db))
    }

    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn on_object_write(hook: Option<fn(&str)>) {
        WRITE.set(hook);
    }

    fn object_transaction<T>(
        &self,
        db: &SqliteConn,
        object: &Object,
        work: impl FnOnce(&SqliteConn, u64) -> Result<T, HostError>,
        committed: impl FnOnce(&T),
    ) -> Result<T, HostError> {
        #[cfg(feature = "telemetry")]
        let span = self.telemetry.transaction();
        let observation =
            self.telemetry.isolate(|| (Transaction::begin(object), std::time::Instant::now()));
        let before = db.total_changes();
        let result = self.transaction(db, |db| work(db, before));
        if let Ok(value) = &result {
            committed(value);
        }
        if let Some((guard, start)) = observation {
            self.telemetry.isolate(|| {
                guard.finish(
                    db.total_changes() != before,
                    result.as_ref().err(),
                    start.elapsed(),
                    |fact| {
                        #[cfg(feature = "telemetry")]
                        span.transaction_fact(fact);
                        self.telemetry.emit(fact);
                    },
                );
            });
        }
        #[cfg(feature = "telemetry")]
        span.outcome(
            result.as_ref().err().map_or(
                gesta_host::observe::Outcome::Succeeded,
                gesta_host::observe::Outcome::error,
            ),
        );
        object.take_warnings();
        object.take_refused();
        result.inspect_err(|e| object.rolled_back(e))
    }

    fn apply<T>(
        &self,
        slot: &Slot,
        publish: bool,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<Applied<T>, HostError>,
    ) -> Result<T, HostError> {
        let object = &slot.object;
        let name = object.name();
        let outcome = self.object_transaction(
            &slot.db,
            object,
            |db, before| {
                let Applied { value, mut alarm } = work(db, object)?;
                let wrote = publish && db.total_changes() != before;
                if wrote && follows(object.address(), self) {
                    alarm = driver::earliest(alarm, Some(now()));
                }
                if let Some(at) = alarm {
                    lower(db, at)?;
                }
                if wrote {
                    barrier("before-commit");
                }
                Ok(Committed { value, wrote, armed: alarm })
            },
            |outcome| {
                if outcome.wrote {
                    #[cfg(feature = "test-hooks")]
                    if let Some(written) = WRITE.get() {
                        written(name);
                    }
                    barrier("committed");
                }
                if let Some(at) = outcome.armed {
                    self.record_arm(name, at);
                }
            },
        )?;
        if object.take_healed().is_some() {
            eprintln!("native object repaired missing protocol tables");
        }
        Ok(outcome.publish(|| {
            self.changed.notify_waiters();
            self.push_watches(name);
        }))
    }

    pub(crate) fn tx<T>(
        &self,
        name: &str,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<Applied<T>, HostError>,
    ) -> Result<T, HostError> {
        let slot = self.slot(name)?;
        self.apply(&slot, true, work).or_else(|error| {
            driver::after_rollback(error, || {
                self.apply(&slot, true, |db, o| o.schedule_refold(db, now()))
            })
        })
    }

    pub(crate) fn inspect_unallocated<T>(
        &self,
        object: &Object,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        let db = SqliteConn::open_in_memory()?;
        self.object_transaction(
            &db,
            object,
            |db, before| {
                let value = work(db, object)?;
                if db.total_changes() != before {
                    return Err(failure("write to an unallocated object during a read"));
                }
                Ok(value)
            },
            |_| {},
        )
    }

    fn inspect<T>(
        &self,
        name: &str,
        publish: bool,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        self.check_live()?;
        if !self.stage.allocated(name)? {
            let object = self.build_object(name)?;
            return self.inspect_unallocated(&object, work);
        }
        let slot = self.slot(name)?;
        self.apply(&slot, publish, |db, o| work(db, o).map(Applied::new)).or_else(|error| {
            driver::after_rollback(error, || {
                self.apply(&slot, true, |db, o| o.schedule_refold(db, now()))
            })
        })
    }

    pub(crate) fn read_tx<T>(
        &self,
        name: &str,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        self.inspect(name, true, work)
    }
    pub(crate) fn observe<T>(
        &self,
        name: &str,
        work: impl FnOnce(&dyn SqlConn, &Object) -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        self.inspect(name, false, work)
    }
}
