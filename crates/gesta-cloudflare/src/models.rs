use std::{cell::RefCell, rc::Rc, sync::Arc};

use gesta_core::{DefinitionError, Model};
use gesta_host::handlers::Handlers;
use worker::Env;

/// The function that builds a model, e.g. `bank_domain::model`.
pub type ModelFn = fn() -> Result<Model, Vec<DefinitionError>>;

/// The function that builds a Worker's handler projections' writers (`export_model!`'s
/// `handlers =`), from its bindings.
pub type HandlersFn = fn(&Env) -> Result<Handlers, String>;

/// A built model, or why it could not be built.
type Built = Result<Arc<Model>, String>;

/// Built handlers, or why they could not be built.
type BuiltHandlers = Result<Rc<Handlers>, String>;

thread_local! {
    /// Keyed by the build function's address.
    static MODELS: RefCell<Vec<(usize, Built)>> = const { RefCell::new(Vec::new()) };
    /// Keyed by the build function's address.
    static HANDLERS: RefCell<Vec<(usize, BuiltHandlers)>> = const { RefCell::new(Vec::new()) };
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

/// Build the Worker's handlers once per isolate and reuse them. A set that misses a pair `model`
/// declares is refused, naming each one ([`Handlers::check`]); the refusal is cached too, since
/// an isolate's bindings do not change.
pub fn load_handlers(build: HandlersFn, env: &Env, model: &Model) -> BuiltHandlers {
    let key = build as usize;
    let cached = HANDLERS.with(|cache| {
        cache.borrow().iter().find(|(k, _)| *k == key).map(|(_, built)| built.clone())
    });
    if let Some(built) = cached {
        return built;
    }
    // Built outside the borrow: a builder may read the model, which has its own cache.
    let built = build(env)
        .and_then(|handlers| handlers.check(model).map(|()| Rc::new(handlers)))
        .map_err(|error| format!("handlers: {error}"));
    HANDLERS.with(|cache| cache.borrow_mut().push((key, built.clone())));
    built
}

/// Log panics to the console before the instance aborts. Installed once per isolate.
pub(crate) fn install_panic_hook() {
    static HOOK: std::sync::Once = std::sync::Once::new();
    HOOK.call_once(|| {
        std::panic::set_hook(Box::new(|info| worker::console_error!("gesta: {info}")));
    });
}
