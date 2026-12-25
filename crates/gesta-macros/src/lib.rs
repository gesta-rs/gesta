//! Derives and an attribute for gesta's domain traits. Use them through `gesta-core`
//! (`use gesta_core::{Command, Event, aggregate};`), whose traits they implement.
//!
//! ```ignore
//! #[derive(Debug, Clone, Serialize, Deserialize, Event)]
//! #[serde(tag = "type")]
//! pub enum AccountEvent { Opened { owner: String }, Deposited { amount: u64 } }
//!
//! #[derive(Debug, Clone, Serialize, Deserialize, Command)]
//! #[command(reply = Balance, rejection = Rejection)]
//! pub struct Deposit { pub amount: u64 }
//!
//! pub struct Account;
//!
//! #[aggregate(state = AccountState, event = AccountEvent)]
//! impl Account {
//!     fn evolve(state: &mut AccountState, event: &AccountEvent) { /* … */ }
//!
//!     #[handles(reply = balance)]
//!     fn deposit(state: &AccountState, command: &Deposit) -> Result<Vec<AccountEvent>, Rejection> {
//!         Ok(vec![AccountEvent::Deposited { amount: command.amount }])
//!     }
//!
//!     fn balance(state: &AccountState, _: &[AccountEvent]) -> Balance { /* … */ }
//! }
//!
//! // Model::builder("Bank").aggregate::<Account>(Account::handles_all)
//! ```
//!
//! `#[saga]` does the same for a saga's traits ([`macro@saga`]).

use proc_macro::TokenStream;

mod expand;

fn finish(result: syn::Result<proc_macro2::TokenStream>) -> TokenStream {
    result.unwrap_or_else(syn::Error::into_compile_error).into()
}

/// Implement `gesta_core::Event`. `kind()` is the variant's name (the struct's, for a
/// struct), or `#[event(kind = "...")]` on a variant; `rev()` is `#[event(rev = N)]`, default 1.
#[proc_macro_derive(Event, attributes(event))]
pub fn derive_event(input: TokenStream) -> TokenStream {
    finish(expand::derive_event(input.into()))
}

/// Implement `gesta_core::Command` from `#[command(reply = T, rejection = R)]`. The wire
/// name defaults to the type's (`#[command(name = "...")]` to fix it); the reply and rejection
/// default to `()`.
#[proc_macro_derive(Command, attributes(command))]
pub fn derive_command(input: TokenStream) -> TokenStream {
    finish(expand::derive_command(input.into()))
}

/// On an inherent `impl` block: implement `gesta_core::Aggregate` and a `Handles<C>` for
/// each `#[handles]` function. Arguments: `state = S, event = E`, and optionally
/// `name = "..."` (default: the type's name) and `state_rev = N` (any `u32` constant
/// expression).
///
/// The block must have `fn evolve(state: &mut S, event: &E)`; `fn initial() -> S` is optional
/// (default `S::default()`). A handler is `fn(state: &S, command: &C) -> Result<Vec<E>, R>`, with
/// an optional third `cx: &Cx` parameter; its command type is read from the second parameter.
/// `#[handles(reply = f)]` computes the reply with `fn f(state: &S, events: &[E]) -> C::Reply`
/// (from the state after the events); without it the reply is `Default::default()`.
///
/// Also adds `handles_all`, for `Model::builder(..).aggregate::<A>(A::handles_all)`.
#[proc_macro_attribute]
pub fn aggregate(args: TokenStream, item: TokenStream) -> TokenStream {
    finish(expand::aggregate(args.into(), item.into()))
}

/// On an inherent `impl` block: implement `gesta_core::Saga`, a `SagaOf<A>` for each
/// aggregate it reads, a `SagaSends<C>` for each command it sends, and a `SagaRewrites<R>` or
/// `SagaDeletes<A>` for each rewrite or delete. Arguments:
/// `state = S`, and optionally `name = "..."` (default: the type's name).
///
/// Mark the block's functions with their role:
///
/// - `#[keys(A)] fn(event: &Envelope<A::Event>) -> Keys`: which saga key an event of `A` goes
///   to. Needed for every aggregate the saga reads.
/// - `#[start(A)] fn(event, steps: &mut Steps) -> Option<S>`: starts a saga. At least one.
/// - `#[on(A)] fn(state: &mut S, event, steps)`: an event for a running saga.
/// - `#[reply(A)] fn(state, command: &C, reply: &C::Reply, steps)` and
///   `#[rejected(A)] fn(state, command: &C, rejection: &C::Rejection, steps)`: the outcome of
///   command `C` (read from the second parameter), sent to aggregate `A`. A missing one of the
///   two does nothing.
/// - `#[reply(decision = D)]` and `#[rejected(decision = D)]`: the same, for the command of
///   decision `D`, which the saga sends with `Steps::decide`. Registered with `.decides::<D>()`.
/// - `#[reply(rewrite = R)] fn(state, id: &str, input: &R::Input, done: &RewriteDone, steps)` and
///   `#[rejected(rewrite = R)] fn(state, id: &str, input: &R::Input, failed: &RewriteFailure,
///   steps)`: the outcome of rewrite `R`, sent with `Steps::rewrite`. Registered with
///   `.rewrites::<R>()`.
/// - `#[reply(delete = A)] fn(state, id: &str, done: &RewriteDone, steps)` and
///   `#[rejected(delete = A)] fn(state, id: &str, failed: &RewriteFailure, steps)`: the outcome of
///   a delete of `A`'s instance `id`, sent with `Steps::delete`. Registered with `.deletes::<A>()`.
///
/// A rewrite or delete needs its `#[rejected]`: one that fails has left what it was to erase, and
/// nobody else is told.
///
/// - `#[timeout] fn(state, key: &str, steps)`: a timer fired.
///
/// A `fn retention() -> Millis` in the block sets `Saga::retention`. Also adds `wire`, for
/// `Model::builder(..).saga::<S>(S::wire)`.
#[proc_macro_attribute]
pub fn saga(args: TokenStream, item: TokenStream) -> TokenStream {
    finish(expand::saga(args.into(), item.into()))
}
