//! `storage.transactionSync`, which workers-rs does not bind, called through `js_sys`.
//!
//! The same few lines as `crucible-cloudflare`'s, copied: the IaC crates never depend on the
//! runtime crates. Returning `Err` throws inside the callback, which rolls back every write the
//! callback made.

use std::cell::RefCell;
use std::panic::AssertUnwindSafe;
use std::rc::Rc;

use crucible_state::sql::SqlError;
use worker::js_sys;
use worker::wasm_bindgen::{JsCast, JsValue, closure::Closure};
use worker::worker_sys::DurableObjectStorage;

/// Run `work` in one storage transaction.
pub(crate) fn transaction<T: 'static>(
    storage: &DurableObjectStorage,
    work: impl FnOnce() -> Result<T, SqlError> + 'static,
) -> Result<T, SqlError> {
    let slot: Rc<RefCell<Option<Result<T, SqlError>>>> = Rc::new(RefCell::new(None));
    let out = slot.clone();
    // Built with `panic = "abort"`: a panic is a trap, which rolls the transaction back.
    let callback = Closure::once_into_js(AssertUnwindSafe(move || -> Result<JsValue, JsValue> {
        let result = work();
        let thrown = result.as_ref().err().map(|e| JsValue::from(js_sys::Error::new(&e.0)));
        *out.borrow_mut() = Some(result);
        thrown.map_or(Ok(JsValue::UNDEFINED), Err)
    }));
    let function: js_sys::Function =
        js_sys::Reflect::get(storage, &JsValue::from_str("transactionSync"))
            .ok()
            .and_then(|f| f.dyn_into().ok())
            .ok_or_else(|| SqlError("storage.transactionSync is not available".into()))?;
    let called = function.call1(storage, &callback);
    let result = slot.borrow_mut().take();
    match (called, result) {
        (Ok(_), Some(Ok(value))) => Ok(value),
        (_, Some(Err(error))) => Err(error),
        (Err(thrown), Some(Ok(_))) => {
            Err(SqlError(format!("commit failed: {}", js_message(&thrown))))
        }
        (Err(thrown), None) => Err(SqlError(js_message(&thrown))),
        (Ok(_), None) => {
            Err(SqlError("transactionSync returned without running the callback".into()))
        }
    }
}

pub(crate) fn js_message(value: &JsValue) -> String {
    value
        .dyn_ref::<js_sys::Error>()
        .map(|e| String::from(e.message()))
        .or_else(|| value.as_string())
        .unwrap_or_else(|| format!("{value:?}"))
}
