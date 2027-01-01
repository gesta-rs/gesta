# M33 design: language-neutral application contracts

Status: draft 2026-12-31. [Roadmap](../../PLAN.md).

Open an account and deposit funds with the Rust bank. Replace only the `Withdraw` decision
with one written in another language. Withdraw once, deploy the Rust bank again and resend the
same command id. The client gets the original receipt. The account and `AccountSummary` each
show one withdrawal. Neither deployment copies a database or replays a command to rebuild it.

## What this proves

M29 lets platforms run the same Rust object protocol. M33 asks whether an application author can
replace one domain function without compiling against Rust traits. Rust remains the reference
implementation. The first contract covers the default bank build and the operations below.
A full SDK, a second object runtime and a port of the infrastructure engine are separate work.

Distinguish two claims. A guest decision can produce results the Rust host can commit. An
independent runtime can recover a database another runtime wrote. Only the first claim is an
M33 release criterion. The fixtures below give a future runtime an independent test of the second.

## 1. Describe the application

Start with `Model::manifest()` and the bank's serialized examples. Inventory which facts the
manifest already carries. Add a portable description for missing facts rather than inferring a
schema from one JSON example. A consumer must be able to read the description without loading
the application crate. Keep deployment requirements in the existing manifest. Exclude secrets,
physical account identifiers and customer data.

| Contract | First cases |
|---|---|
| Identity | Model, class, binding, canonical account and view names, command and event names |
| Values | Account state, `Withdraw`, `Balance`, `Rejection`, `Withdrew`, historical `Deposited` with an omitted note |
| Evolution | State revision, event kind and revision, defaults, unknown revisions and required capabilities |
| Delivery | Command id, receipt, event envelope, view key, sequence and acknowledgement |

Version the description separately from the SQLite schema, event revisions and guest calling
convention. A change of compiler alone bumps none of them. Define which additions an older reader
can ignore. Refuse unsupported required features before enabling the guest. Keep the Rust path
explicit for functions outside the declared guest scope.

Record field names, integer ranges, enum tags, missing versus null fields and byte encoding.
`Withdraw.amount` is a `u64`. Include values on both sides of 2^53 and the `u64` maximum. A
JavaScript adapter must not round an amount through `Number`. Distinguish domain values from
integers bound directly to Durable Object SQL. Compare decoded values unless exact bytes carry
meaning, as they do for a signed message.

## 2. Make the examples executable

Keep small, synthetic, versioned cases with the conformance suite. Each names its producer
version, initial state, inputs, expected reply or rejection, ordered events and final state.
Include a successful withdrawal, insufficient funds, a duplicate command id and a historical
account. Derive expected balances independently of either implementation. Retain released cases
when the writer changes. Never regenerate expectations as part of the test that consumes them.

For recovery cases include the relevant SQLite schema and rows as portable SQL, the message in
flight and the next observable action. Capture one case after the account commits but before
its alarm drains, and one after the view commits but before the acknowledgement arrives. Restore
through the real host. Check that work finishes without another client command and the view
counts the withdrawal once. A reader of the cases must not need the Rust scheduler to understand
the inputs or expected results.

## 3. Call a decision from Wasm

Use a separately built, non-Rust Wasm module for `Withdraw`. Pass only the state and command
fields the decision needs. Return a typed rejection or the reply and ordered events. Rust owns
validation, command deduplication, event folding, SQL, alarms, delivery and secrets. The guest
cannot call storage, the network, a clock or a random source. Do not cross an async boundary
inside `transactionSync`.

Before choosing an encoding, specify who allocates and frees buffers, their bounds, how a call
reports failure and when an instance must be discarded. Reject malformed replies, undeclared
events and oversized results. A trap must abort the transaction without a receipt or outbox
entry. Never run the Rust decision as a retry inside the failed call.

Evaluate Blood and Rattle against the same small decision. Check reproducible builds, required
imports, lossless values, synchronous calls under workerd and diagnostics after a trap. Record
which properties a tool proves and whether they cover emitted Wasm. Choose one guest for the
rehearsal. If neither works, revisit the choice before making a toolchain a project dependency.
Measure incremental rebuild time, bundle size and per-call overhead against the Rust bank.

## 4. Rehearse the deployment

Use the same stack resource, Worker, `BankDomain` export, SQLite namespace, bindings and object
names. Supply the alternate bundle through `DomainWorker::from_bundle` with the existing guards.
Refuse a plan that replaces the Worker or changes class ownership. Follow Cloudflare's
[class export rules](https://developers.cloudflare.com/durable-objects/reference/durable-objects-migrations/).
A new Worker with the same class name is not a substitute for the existing namespace.

1. Offline, run each combination of Rust and guest decisions before and after reopening the
   database. Inject crashes and lost acknowledgements at the boundaries above. Deliberately
   change a returned amount and confirm the comparison fails.
2. Under `wrangler dev`, keep the same persisted state across Rust, guest and Rust builds. Check
   the opening scenario and the reverse direction with an unchanged client. Verify history,
   versions, receipts and the view's transaction count, not only the final balance.
3. With approval, repeat the update and rollback on an isolated bank stage after measuring
   local row writes against the free-plan budget. Compare namespace and object identities before
   and after each deploy without publishing identifiers. Destroy the stage and verify cleanup.

## Before replacing the host

A future runtime must read Rust writes and write data Rust can reopen. Test both directions with
mixed-version senders and receivers, including cold wakes. Extend the cases to timers, sagas,
prepared decisions, projection checkpoints, archives, compaction, rewrites, sealed values,
tokens and watch resumption before claiming support for those features. Keep storage upgrades
separate from the runtime switch. A Worker rollback does not undo writes.

## Questions for design review

- How should an application declare wire shapes for custom serializers that Rust derives cannot describe?
- Which existing conformance cases can export portable inputs without coupling the reader to Rust types?
- Can one guest artifact run unchanged in the native test harness and workerd? What does the adapter cost?
