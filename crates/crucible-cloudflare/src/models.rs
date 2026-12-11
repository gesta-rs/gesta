use std::{cell::RefCell, sync::Arc};

use crucible_core::{DefinitionError, Model};

/// The function that builds a model, e.g. `bank_domain::model`.
pub type ModelFn = fn() -> Result<Model, Vec<DefinitionError>>;

/// A built model, or why it could not be built.
type Built = Result<Arc<Model>, String>;

thread_local! {
    /// Keyed by the build function's address.
    static MODELS: RefCell<Vec<(usize, Built)>> = const { RefCell::new(Vec::new()) };
}

/// Build the model once per isolate and reuse it (a definition error is cached too: it can't heal).
pub fn load_model(build: ModelFn) -> Built {
    let key = build as usize;
    MODELS.with(|cache| {
        if let Some((_, cached)) = cache.borrow().iter().find(|(k, _)| *k == key) {
            return cached.clone();
        }
        let built = build().map(Arc::new).map_err(|errors| {
            let errors: Vec<String> = errors.iter().map(ToString::to_string).collect();
            format!("invalid model: {}", errors.join("; "))
        });
        cache.borrow_mut().push((key, built.clone()));
        built
    })
}

/// Log panics to the console before the instance aborts. Installed once per isolate.
pub(crate) fn install_panic_hook() {
    static HOOK: std::sync::Once = std::sync::Once::new();
    HOOK.call_once(|| {
        std::panic::set_hook(Box::new(|info| worker::console_error!("crucible: {info}")));
    });
}
