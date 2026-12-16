//! `storage.transactionSync`, which workers-rs does not bind, called through `js_sys`.
//!
//! Validated in spike S0.2: returning `Err` (a thrown JS error) rolls back every SQL write *and* a
//! `setAlarm` made inside the callback; returning `Ok` commits both atomically.

use std::{
    cell::RefCell,
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
};

use gesta_core::Millis;
use gesta_host::{Applied, HostError, SqlError};
use worker::{
    js_sys,
    wasm_bindgen::{JsCast, JsValue, closure::Closure},
    worker_sys::DurableObjectStorage,
};

/// Run `work` in one storage transaction, arming the alarm it asks for inside the same one, no
/// later than `floor` (the object's earliest socket deadline). Returns the value and the alarm
/// time it set, if it set one.
///
/// `alarms` is a second handle on the same storage (the worker-sys type is not `Clone`, and the
/// callback must own what it uses).
pub(crate) fn transaction<T: 'static>(
    storage: &DurableObjectStorage,
    alarms: DurableObjectStorage,
    floor: Option<Millis>,
    work: impl FnOnce() -> Result<Applied<T>, HostError> + 'static,
) -> Result<(T, Option<Millis>), HostError> {
    type Outcome<T> = Result<(T, Option<Millis>), HostError>;
    let slot: Rc<RefCell<Option<Outcome<T>>>> = Rc::new(RefCell::new(None));
    let out = slot.clone();
    // `panic = "unwind"` builds require closures crossing into JS to be `UnwindSafe`. This one
    // is: it catches panics from `work` itself, and if anything else in it panicked,
    // wasm-bindgen would throw, `transactionSync` would roll back, and `slot` would stay empty
    // (reported below as a failure).
    let callback = Closure::once_into_js(AssertUnwindSafe(move || -> Result<JsValue, JsValue> {
        // Catches only when built with `worker-build --panic-unwind`; otherwise a panic aborts
        // (a wasm trap), which still rolls the transaction back.
        let result = catch_unwind(AssertUnwindSafe(work))
            .unwrap_or_else(|panic| Err(HostError::Panicked(panic_message(panic.as_ref()))))
            .and_then(|applied| {
                let alarm = applied.alarm.map(|at| floor.map_or(at, |floor| at.min(floor)));
                if let Some(at) = alarm {
                    set_alarm(&alarms, at)?;
                }
                Ok((applied.value, alarm))
            });
        let thrown =
            result.as_ref().err().map(|e| JsValue::from(js_sys::Error::new(&e.to_string())));
        *out.borrow_mut() = Some(result);
        thrown.map_or(Ok(JsValue::UNDEFINED), Err)
    }));
    let function: js_sys::Function =
        js_sys::Reflect::get(storage, &JsValue::from_str("transactionSync"))
            .ok()
            .and_then(|f| f.dyn_into().ok())
            .ok_or_else(|| sql_error("storage.transactionSync is not available"))?;
    let called = function.call1(storage, &callback);
    let result = slot.borrow_mut().take();
    match (called, result) {
        (Ok(_), Some(Ok(value))) => Ok(value),
        (_, Some(Err(error))) => Err(error),
        (Err(thrown), Some(Ok(_))) => {
            Err(sql_error(format!("commit failed: {}", js_message(&thrown))))
        }
        (Err(thrown), None) => Err(sql_error(js_message(&thrown))),
        (Ok(_), None) => Err(sql_error("transactionSync returned without running the callback")),
    }
}

/// Schedule the object's alarm, at `at` or 1 ms from now, whichever is later. Not awaited:
/// inside a transaction it commits with the SQL.
///
/// workerd loses an alarm that its own handler sets again for the time it is running for, when
/// the handler runs within that millisecond: the object keeps the alarm, the scheduler drops it
/// as done, and it never fires. A step that stages work due at once (a saga's timer sending a
/// command) does exactly that. A time in the past fires at once anyway, so arming 1 ms ahead
/// changes nothing else.
pub(crate) fn set_alarm(storage: &DurableObjectStorage, at: Millis) -> Result<(), HostError> {
    let at = at.max(worker::Date::now().as_millis().saturating_add(1));
    let when = js_sys::Date::new(&JsValue::from_f64(at as f64));
    storage
        .set_alarm(when, js_sys::Object::new())
        .map(|_promise| ())
        .map_err(|e| sql_error(format!("setAlarm failed: {}", js_message(&e))))
}

pub(crate) fn js_message(value: &JsValue) -> String {
    value
        .dyn_ref::<js_sys::Error>()
        .map(|e| String::from(e.message()))
        .or_else(|| value.as_string())
        .unwrap_or_else(|| format!("{value:?}"))
}

fn sql_error(message: impl Into<String>) -> HostError {
    HostError::Sql(SqlError(message.into()))
}

fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(text) = panic.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = panic.downcast_ref::<String>() {
        text.clone()
    } else {
        "non-string panic".to_string()
    }
}
