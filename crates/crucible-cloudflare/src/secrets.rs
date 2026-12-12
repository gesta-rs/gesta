//! Secrets from the account's Secrets Store, read through `js_sys`: workers-rs's own
//! `SecretStore` binding checks the wrong JavaScript type, and its errors could not be told
//! apart.

use crucible_core::bindings::{Binding, StoreSecret};
use worker::{
    Env, js_sys,
    wasm_bindgen::{JsCast, JsValue},
    wasm_bindgen_futures::JsFuture,
};

use crate::tx::js_message;

/// Why [`secret`] found no value. Never holds the value itself.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SecretError {
    /// The Worker has no binding of that name: under `dev` with no value, say.
    #[error("the Worker has no binding {0}")]
    Missing(String),
    #[error("binding {0} is neither a Secrets Store secret nor text")]
    NotASecret(String),
    /// The store holds no secret by the binding's name, or no value for it.
    #[error("Secrets Store secret {0} has no value")]
    Empty(String),
    #[error("reading Secrets Store secret {name} failed: {message}")]
    Failed { name: String, message: String },
}

/// The value of the Secrets Store secret bound as `binding`.
///
/// A text binding of the same name is returned as it is (a `secret_text`, or a `.dev.vars`
/// entry), so a Worker can take the value from either kind of binding. Never panics.
///
/// ```ignore
/// const ACCESS_KEY: Binding<StoreSecret> = Binding::new("ACCESS_KEY");
/// let key = crucible_cloudflare::secret(&env, ACCESS_KEY).await?;
/// ```
pub async fn secret(env: &Env, binding: Binding<StoreSecret>) -> Result<String, SecretError> {
    let name = binding.name();
    let bound = js_sys::Reflect::get(env, &JsValue::from_str(name))
        .map_err(|_| SecretError::Missing(name.to_owned()))?;
    if bound.is_undefined() || bound.is_null() {
        return Err(SecretError::Missing(name.to_owned()));
    }
    if let Some(text) = bound.as_string() {
        return Ok(text);
    }
    let get: js_sys::Function = js_sys::Reflect::get(&bound, &JsValue::from_str("get"))
        .ok()
        .and_then(|get| get.dyn_into().ok())
        .ok_or_else(|| SecretError::NotASecret(name.to_owned()))?;
    let failed =
        |e: JsValue| SecretError::Failed { name: name.to_owned(), message: js_message(&e) };
    // Under workerd a Secrets Store binding can be an RPC stub (it is under `wrangler dev`):
    // every property it is asked for, `call` included, names a remote method, so
    // `get.call(bound)` (what `call0` does) asks the store for a method `call`, and fails.
    // `Reflect.apply` calls `get` itself, without looking anything up.
    let returned = js_sys::Reflect::apply(&get, &bound, &js_sys::Array::new()).map_err(failed)?;
    // `get()` returns a promise; resolving also accepts a plain value.
    let value = JsFuture::from(js_sys::Promise::resolve(&returned)).await.map_err(failed)?;
    value.as_string().ok_or_else(|| SecretError::Empty(name.to_owned()))
}
