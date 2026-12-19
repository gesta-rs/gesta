# M12: Crypto-shredding

✅ Done 2026-12-14.
Spec: `docs/superpowers/specs/2026-12-14-m12-crypto-shredding-design.md` (approved 2026-12-14).

*Why.* An event is stored forever and copied into inboxes, outboxes, archive segments, D1 rows and
queue bodies. Erasing a person's data meant finding and rewriting every copy. Sealed under a key of
its owner's, the data is erased by deleting one key.

What shipped:
- **`Sealed<T>`** (`gesta_core::sealed`). A client sends `Sealed::to(subject, value)` or
  `Sealed::own(value)`, on the wire a `$gesta:sealed` sentinel with `to` and `plain`. The
  aggregate's object seals it at ingress:
  1. Before the transaction, `ingress::plan` reads the payload's sentinels into a `SealPlan`. It
     refuses with 400 a malformed sentinel, a bad subject, a form only the object writes (`box`,
     `o:`, `forgotten`), more than `Limits::max_subjects` (16) named subjects, and any sealed value
     in a model without a vault.
  2. Each named subject's key is fetched, from the cache or its key object.
  3. Inside the transaction, each plain value becomes a box, once, before `decide`.

  `decide`, `evolve`, views, policies, sagas and projections see only boxes. `Debug` and decode
  errors never show a value.
- **The backstop.** `ingress::check_stored` refuses a plain value in anything a commit stores or
  sends, JSON inside strings included (projection parameters): `Unsealed`, 500, nothing written.
- **Crypto** (`gesta_host::vault`).
  - Boxes are `v1.{nonce}.{ciphertext}`, XChaCha20-Poly1305 under associated data
    `gesta-sealed-v1\0{model}\0{to}`.
  - A data key is 32 bytes. HMAC-SHA-256 derives its sealing and fingerprint subkeys.
  - A root is 32 bytes as base64url. Its id is 8 bytes of SHA-256. A wrap binds the model, the
    subject and the root's id, and older roots still unwrap.
  - Random bytes come from `Entropy::fill(label, out)`: `crypto.getRandomValues` in a Worker, and
    derived from the label in memory, so every explorer schedule seals the same bytes.
- **Keys.** Schema v6 adds `gesta_keys (subject, root, wrapped, forgotten_at)`.
  - A named subject's key lives in its key object, `{Model}.key:s/{subject}`, answering `/key` (the
    wrapped key, made on first use), `/forget` and `/reveal`.
  - An own subject's key lives in the aggregate's SQLite. It is made in the commit that first seals
    under it.
  - `KeyCache` keeps fetched keys for sealing only: `GESTA_KEY_CACHE_MS` (60 s), at most 1,000,
    dropping the key fetched longest ago.
- **Keyed fingerprints.** `ingress::fingerprint_view` replaces each plain value with an HMAC under
  its subject's fingerprint key before the command is hashed. A resend still finds its receipt, and
  a forgotten subject's receipts cannot confirm a guess.
- **Forget.** Each way leaves a tombstone, and sealing under the subject again is refused with
  `Forgotten`, 410:
  - `Domain::forget(subject)`;
  - `Effects::forget` in policies and `Steps::forget` in sagas, through the outbox, in the key
    object's lane;
  - `Cx::forget_self()` in `decide`, in the same commit.
- **Reveal.**
  - `Domain::reveal(&[Json])` answers, for each sealed value, `Revealed::{Value, Forgotten}` or
    `RevealError::{Tampered, UnknownRoot(id), Unavailable}`. `DomainExt::reveal_one` opens one typed
    value.
  - It works in memory, in the Worker's `Client`, and in `Http` (`POST /_gesta/reveal`,
    `POST /_gesta/forget`). It always asks the key's holder, never the cache.
  - `Router::reveal_views(hook)` serves `GET /view/V/k?reveal=1`: 400 with no hook, 403 when the
    hook refuses, 502 when a value fails to reveal. `Memory::read_revealed` and
    `Http::read_revealed` read it.
- **Stories.** An expected `Sealed::to` matches a stored box that opens to it.
  `Sealed::forgotten(s)` and `Sealed::forgotten_own()` match boxes that no longer open.
  `Story::forget` and `Then::then_forgotten`. Memory derives a root from each binding's name.
- **The Worker host** reads its roots once per isolate, before its first transaction (a Secrets
  Store read is async), and retries on the next request after a failure. Until then, sealing
  commands and reveals answer 503. Key fetches run before `transactionSync`. The alarm loads the
  vault too, because a scheduled command can call `forget_self`.
- **Infrastructure.**
  - `Vault::root(B).older([..])` declares the vault. The manifest lists its roots as `StoreSecret`
    bindings, and `DomainWorker` accepts a Worker secret or a store secret for each.
  - `WorkerScript.vault` records the names. `Provider::refuse` lets a plan refuse a new root value
    unless an older root holds the old one.
  - `dev` makes a local root at `.gesta/dev/{stage}/vault-root` (0600) when none is bound.
- **Conformance.** A `Profile` fixture: a name under the profile's own subject, notes under named
  subjects, `Erase` with `forget_self`, a `Shredder` policy, a `Profiles` view. It adds 6 scenarios,
  26 in all.
- **The bank.**
  - `Open.holder` is sealed under `owner:{owner}`. A holder sealed under any other subject is
    refused with `HolderNotTheOwners`.
  - `Pay.memo` is sealed under the payer, and the saga carries the box to the payee's `Credit`.
  - `Erase` records `Erased` and calls `forget_self`.
  - Ledger migration 0004 adds a `holder` column, which holds the box's JSON.
  - `GET /accounts/{id}/holder` reveals a holder, and `?reveal=1` is allowed on `Payments`.
  - `BANK_VAULT_ROOT` comes from the secret sources. A sealed stage without one generates it.
- **Docs.**
  - New pages: concepts/sealed-values, how-it-works/crypto-shredding,
    guides/erasing-personal-data and tutorial/personal-data.
  - Updated:
    - the model, sagas, projections, views and policies, run-locally and deploy tutorials;
    - the clients, conformance and deploying guides;
    - concepts for aggregates, sagas, views and projections;
    - commits and receipts;
    - local development;
    - the DomainWorker and WorkerScript providers;
    - limits and status codes;
    - the generated configuration and HTTP references;
    - AGENTS.md (terms, the crate map).

Results:
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for the five wasm crates,
  bank-worker with and without `late-consumers`) are clean. `cargo test --workspace`: 732 passed,
  48 ignored, in 16 min 3 s. The site builds: 81 pages, every internal link valid.
  - New suites: `gesta-memory`'s sealing (25 tests) and shredding (11); the bank's sealing
    stories (5) and e2e suite (4, over HTTP); unit tests in `sealed`, `vault`, `ingress` and
    `reveal`; the vault's plan checks and `dev`'s local root in the IaC suites.
  - The plaintext scan: `Memory::find` searches every table of every object, the archive, D1 and
    every queue message. No sealed test value is found in any of them. A receipt's fingerprint is
    never the command's unkeyed hash.
  - The explorer:

    | Search | Schedules | Time |
    |---|---|---|
    | a command racing a policy's forget, the key fetch a step of its own | 683 (311 pruned), up to 11 steps | 21.6 s |
    | a client's forget between a command's fetch and its commit, inside the cache's window | 54, up to 10 steps | 0.9 s |

    After every step: once a subject is forgotten, nothing under it opens. The first search reaches
    both sides of the race (9 runs refused at the fetch, 985 sealing a value that never opens).
  - Crashing before and after each of the 21 steps of a key object's life (the fetch that makes the
    key, the forget, a refused fetch) converges: 42 runs.
  - Mutation checks, every file restored (checked with `cmp`):

    | Mutation | Caught by |
    |---|---|
    | the fingerprint over the payload, not the keyed view | `a_receipts_fingerprint_is_keyed_so_it_cannot_confirm_a_guessed_value` |
    | no backstop | `a_decide_that_builds_a_plain_value_is_refused_and_writes_nothing` |
    | sealing skipped, the backstop alone standing | 10 tests |
    | the key cache ignoring its window | 2 tests |
    | a tombstone keeping the wrapped key | `a_forgotten_subject_refuses_sealing_with_410_once_no_cache_holds_its_key` |
    | a forgotten key object handing out a fresh key | 2 sealing tests; again, 2 shredding tests (the crash test and the policy race) |
    | the host ignoring `forget_self` | 3 tests |
    | a rejected decision forgetting | 2 tests |
    | the tombstone written before a key made in the same commit | 2 tests |
    | a policy's forgets dropped | 2 tests |
    | a saga's forgets dropped | `a_saga_forgets_a_named_subject_and_finishes` |
    | a malformed subject not refused by `Effects::forget` | `a_policy_that_forgets_a_malformed_subject_dead_letters_its_delivery` |
    | no staging check for a forget without a vault | 2 tests |
    | no upgrade renaming the `forget` job to `retire` | `a_saga_finished_under_schema_5_is_still_pruned_after_the_upgrade` |
    | a cached reveal | `a_reveal_after_a_forget_answers_forgotten_at_once_while_the_key_is_still_cached` |
    | a reveal ignoring the tombstone | the same test |
    | the wrap's associated data without the subject | `a_data_key_is_wrapped_by_the_active_root_and_older_roots_still_unwrap` |
    | a box's associated data without the subject, when sealing | 5 tests |
    | the same, when sealing and opening | `a_box_moved_to_another_subject_or_model_or_changed_is_tampered` |
    | an unchecked root id | 2 tests |
    | a reveal creating storage at the holder | `a_box_that_was_altered_or_moved_to_another_subject_is_tampered` |
    | sealing at serialization instead of at ingress | `decide_sees_only_a_box_under_either_kind_of_subject` |
    | an own subject's tombstone ignored | `forget_self_tombstones_the_aggregates_own_key_in_the_commit_that_records_it` |
    | a forget that tombstones nothing | 5 shredding tests |
    | the Cloudflare host answering a forgotten key as unavailable | `worker_conforms`, under `wrangler dev` |
    | the Cloudflare host building objects without the vault | `worker_conforms`, under `wrangler dev` |
    | the bank's `Open` accepting a holder under any subject | `a_holder_sealed_under_anyone_but_the_owner_is_refused` |
    | the saga dropping the memo | the memo and erase stories |
    | `Erase` without `forget_self` | the erase story |
    | the ledger storing no holder | the holder story |
    | an erased account staying open | the erase story |
    | an older root holding the old value no longer allowing the change | `a_new_vault_root_is_refused_unless_the_old_one_stays_bound_as_an_older_root` |
    | the root change never asking `refuse` | the same test |
- **Under `wrangler dev`.**
  - Conformance (26 scenarios): 4 HTTP tests in 28.2 s, and 38.7 s with 30% failed deliveries and
    30% lost acks. In memory, calm and under faults, 6.3 s.
  - The bank under `bank-infra dev`. `dev` made the local root (43 characters, mode 0600) and bound
    it through `.dev.vars`.
    - The sealing e2e, run first against the Worker without its new routes, failed 4/4 for the
      expected reasons.
    - After the rebuild: sealing 4/4 in 1.5 s, base 7/7 in 2.4 s, payments 6/6 in 28.8 s. The root
      was kept across the restart: an account opened before it still revealed its holder.
    - With 30% failed deliveries and 30% lost acks: base 7/7, payments 6/6, sealing 4/4, no dead
      letters.
  - Plaintext scan of the stage's local state (224 MB in 1,626 files: every Durable Object's
    SQLite, D1, R2 and the queues): the marker is in 0 files and boxes in 56. The control, an
    account id, is in 13.
- **Real account** (stage `m12`, sealed under a new state key; the bank generated its access key
  and its vault root):
  1. `deploy`: 7 creates in 33.2 s, build included. The root is in sealed state only, and no output
     names it. A request without the key gets 401.
  2. The bank's e2e: sealing 4/4 in 15.0 s, base 7/7 in 83.7 s, and payments 6/6 in 37.2 s with 4
     payments in the ring and 5 stranded. This was the first real-account run of M10's payments.
  3. `?reveal=1` with the key: `AccountSummary` answers 403 (`cannot reveal AccountSummary/…`),
     `Payments` 200.
  4. An account was opened with a marked holder and paid 10 marked memos, past the archive
     threshold (`BANK_ARCHIVE_KEEP` 5, `BANK_SEGMENT_ROWS` 10). A scan through the REST API found:
     - in D1: 7 tables, 156 rows, 8 holder boxes and no marker. Its control, 20 account ids, was
       found;
     - in R2: 22 objects (57,355 bytes), 10 memo boxes and no marker. Its control, 30 command ids,
       was found.
  5. `unprotect archive`, then `destroy`: 7 deletes in 17.5 s. Nothing with the `bank-m12-` prefix
     remains in scripts, D1 databases, queues, R2 buckets or Durable Object namespaces.


Decisions and deviations:
- **Chosen with the user:**
  - both kinds of subject;
  - rewriting history split out as M18;
  - forget available to clients and to domain code;
  - reveal in view reads behind a hook;
  - root ids now, rotation later;
  - sealing in the object, at ingress.
- **Clients may not send boxes.** The spec let a box pass ingress untouched. The commit's security
  review found that a member could copy another member's box from a view, under its own subject,
  into their own aggregate, where the reveal hook would then show it to them. `plan` now refuses the
  `box` form, as it refuses `forgotten` and `o:`, and `a_client_cannot_send_a_box` checks it in
  memory and over HTTP. `Memory::record` (stories' `given`) still accepts boxes: it is history,
  not a client.
- **Entropy takes a label** (`Entropy::fill(label, out)`, not `fill(out)`). Memory derives the bytes
  from it, so every schedule of an exploration seals byte for byte the same, and the explorer can
  compare outcomes. A Worker ignores the label.
- **The holder opens the boxes.** The spec had a reveal `peek` the key and open the boxes itself.
  Instead, a reveal sends each subject's boxes to its holder (its key object, or the aggregate, on
  a `/reveal` route), which opens them and answers what each holds. No key leaves its holder, and
  a reveal never creates storage.
- **A policy's forget travels in the key object's lane** (`Bank.key:s/{subject}`), not
  `key:{subject}`: lanes are named by their target.
- **`SealPlan`**, not `Plan`, for what `ingress::plan` returns: `Plan` is the IaC engine's.
- **The key cache is 60 s and 1,000 keys** (`KEY_CACHE_CAPACITY`), dropping the key fetched longest
  ago. Window 0 turns it off.
- **Key calls are crash steps.** The fetch and the forget are memory steps the explorer can reorder
  and `crash_at` can crash. A crashed fetch answers 503 (`VaultUnavailable`), and the client sends
  again.
- **Stories.** `then_forgotten`, not `then_forgets`: it states what is true afterwards.
  `Sealed::forgotten_own()` matches an own subject's forgotten box, and an `o:` subject reads as
  `own`, so stories need not spell object names.
- **`forget_self` needs no crash test of its own.** It runs inside the command's transaction, so
  a crash there is a rollback. The crash test covers the key object's calls: creation, the forget
  and the refused fetch.
- **The bank's root is a Worker secret.** The spec allowed Secrets Store as well, and `DomainWorker`
  accepts either; the bank binds the root as a Worker secret, as it does its access key by default.
- **`holder` and `memo` are `Option`s** (the spec had `holder: Sealed<String>`), so accounts opened
  and payments asked for before M12 still decode.
- **`Sealed<T>` implements `Eq`** when `T` does, for the bank's state.
- **`gesta-cloudflare` re-exports `Revealed` and `RevealError`**, so a Worker can match a reveal
  without depending on `gesta-host`.
- **A root change is refused at plan time** by a new `Provider::refuse`, which sees the stored row
  and the new props. Under `dev`, an older root left unbound stays a plan error: `dev` makes up
  only the active root.
- **A Secrets Store root's value change is invisible.** `StoreSecret` attrs record no value, so
  `DomainWorker` compares a store root by its store and secret ids. Changing a root kept there
  means binding a new store secret and keeping the old one as an older root.
- **The 403 of `?reveal=1` on another view was checked on the real account only.** The bank's
  hook allows `Payments` only.

Findings:
- **The mutation runner restored files with their old modification time** (`shutil.copy2`), so
  cargo kept the mutated build of a crate the next mutation did not touch. Step 4's seventh
  mutation ran against a stale core. The runner now sets a fresh time after restoring; the
  mutation was rerun and caught.
- **A faithful mutation is caught by fewer tests than a one-sided one.** Dropping the subject from
  a box's associated data when sealing only made sealing and opening disagree, and 5 tests caught
  it. Dropping it on both sides keeps every round trip working, and only
  `a_box_moved_to_another_subject_or_model_or_changed_is_tampered` catches it.

- **This machine's IPv6 path to workers.dev was slow during the run**: 1.0 to 4.4 s a request,
  against 0.1 to 0.3 s over IPv4, with TLS handshakes of up to 1.9 s for a 401 that does no work.
  The e2e clients connect over IPv6 first, and one base e2e read passed the client's 30 s timeout.
  The rerun passed. The edge also answers Python's default user agent with 403, before the Worker.

Known limits:
- Ids, keys and subjects are plain text. Nothing can route on a sealed value.
- A box can move between fields of one subject, or between objects through domain code that copies
  it (the bank's saga copies a memo on purpose).
- Durable Object point-in-time recovery can restore a deleted key for 30 days. Root rotation, which
  would retire the root that wrapped it, is deferred.
- History stored before a field was sealed stays plain until M18 rewrites it.
