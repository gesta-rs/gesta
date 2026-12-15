//! The vault on Cloudflare: root keys read from Worker secrets or Secrets Store
//! ([`crate::secret`]), and randomness from `crypto.getRandomValues`.

use std::rc::Rc;

use crucible_core::{
    Model,
    bindings::{Binding, StoreSecret},
};
use crucible_host::vault::{Entropy, RootKey, Roots, Unlocked};
use worker::{
    Env, js_sys,
    wasm_bindgen::{JsCast, JsValue},
};

/// `crypto.getRandomValues`. Every call returns fresh random bytes; the label is ignored.
struct CryptoEntropy;

impl Entropy for CryptoEntropy {
    fn fill(&self, _label: &str, out: &mut [u8]) -> Result<(), String> {
        let crypto = js_sys::Reflect::get(&js_sys::global(), &JsValue::from_str("crypto"))
            .map_err(|_| "no crypto in this runtime".to_string())?;
        let get: js_sys::Function =
            js_sys::Reflect::get(&crypto, &JsValue::from_str("getRandomValues"))
                .ok()
                .and_then(|get| get.dyn_into().ok())
                .ok_or_else(|| "no crypto.getRandomValues in this runtime".to_string())?;
        let length = u32::try_from(out.len()).map_err(|_| "too many random bytes".to_string())?;
        let bytes = js_sys::Uint8Array::new_with_length(length);
        js_sys::Reflect::apply(&get, &crypto, &js_sys::Array::of1(&bytes))
            .map_err(|_| "crypto.getRandomValues failed".to_string())?;
        bytes.copy_to(out);
        Ok(())
    }
}

/// The model's vault, its roots read from their bindings: `None` for a model without one. A
/// root that is missing or malformed is an error naming its binding, never its value.
pub(crate) async fn load(env: &Env, model: &Model) -> Result<Option<Rc<Unlocked>>, String> {
    let Some(vault) = model.vault() else { return Ok(None) };
    let active = root(env, vault.root_binding()).await?;
    let mut older = Vec::new();
    for name in vault.older_bindings() {
        older.push(root(env, name).await?);
    }
    let roots = Roots::new(active, older);
    Ok(Some(Rc::new(Unlocked::new(roots, Box::new(CryptoEntropy)))))
}

async fn root(env: &Env, name: &'static str) -> Result<RootKey, String> {
    let text = crate::secret(env, Binding::<StoreSecret>::new(name))
        .await
        .map_err(|e| format!("the vault's root {name}: {e}"))?;
    RootKey::parse(&text).map_err(|e| format!("the vault's root {name}: {e}"))
}
