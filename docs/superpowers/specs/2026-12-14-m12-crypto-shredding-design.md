# M12 design: crypto-shredding

Status: approved 2026-12-14. Roadmap entry: `docs/PLAN.md`, **M12**. This spec refines that entry;
where they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| What a subject can be | Both. An aggregate's own subject keeps its key in the aggregate's own SQLite, sealed synchronously in the commit. A named subject (a person, a tenant) keeps its key in a key object, fetched before the commit's transaction. |
| Scope | Sealing, keys, forget, reveal and the plaintext scans. Rewrite (sealing or dropping fields in existing history, archives included) moves to a milestone of its own, M18. |
| Who can forget | Clients (`Domain::forget`) and domain code: `Cx::forget_self` in `decide`, `Effects::forget` in a policy or saga. |
| Where values are revealed | The Worker's `Client`, native clients through an admin route, and view reads (`?reveal=1`) behind an authorization hook the app supplies. Domain code never reveals. |
| Root keys | Every wrapped data key names its root key's id, and older roots still unwrap. Rewrapping every key so an old root can be retired is deferred. |
| Where sealing runs | In the aggregate object, at ingress, in `crucible-host`: one implementation for memory and Cloudflare. Nonces are random, from a platform entropy hook. |

Rejected:
- Sealing at the edge, in each client, as Alchemy does. The Durable Object would never see plaintext, but
  an own subject's key lives in the aggregate, so the edge would call it first: two object calls per
  command. The object would also have to trust a fingerprint computed at the edge, and the crypto would
  live in two clients instead of one host.
- Deterministic (synthetic) nonces. They need no randomness, but equal plaintexts under one subject would
  seal to equal boxes, which reveals equality of low-entropy values (a yes/no field). Sealing happens once,
  so random nonces already give stable bytes.
- Sharded key objects, as PLAN.md had it. One object per named subject keeps a forget local to one tiny
  object, and Cloudflare does not cap the number of objects.
- Alchemy's single "none" for every failure. A forgotten value, a tampered box and an unknown root are
  different outcomes here.
- Root-key rotation in M12. It needs a run over every key object and aggregate (M8's directory). The
  envelope is ready for it.

## Part 1: the sealed value

### The type

`Sealed<T>` lives in `crucible-core`. A client builds one of two kinds:

- `Sealed::to(subject, value)` seals under a named subject.
- `Sealed::own(value)` seals under the aggregate the command reaches.

Domain code reads the subject with `subject()`. There is no accessor for the value. `decide`, `evolve`,
views, projections, policies and sagas see only boxes. They can copy a `Sealed<T>` into events, state,
commands and replies.

### The wire form

A sealed value is a reserved sentinel, like the IaC's `$crucible:ref`:

```json
{"$crucible:sealed": {"to": "s:owner-17", "plain": "Ada Lovelace"}}
{"$crucible:sealed": {"to": "s:owner-17", "box": "v1.<nonce>.<ciphertext>"}}
{"$crucible:sealed": {"to": "s:owner-17", "forgotten": true}}
```

- The `plain` form travels only from a client to the object, and is sealed at ingress.
- The `box` form is what every copy holds after ingress. Nonce and ciphertext are base64url.
- The `forgotten` form appears only in revealed view reads.
- `Sealed::own` serializes `"to": "own"`. Ingress replaces it with `o:{object}`, the aggregate's object
  name, so a copy of the box anywhere still names where its key lives.

### Subjects

- A named subject is 1 to 128 bytes of `[A-Za-z0-9._:-]`, checked in `crucible-host`. `to` is `s:{subject}`.
- An own subject is `o:{object}`, written only by ingress. A client that sends `o:` is refused.
- A subject is an opaque id, never personal data: it is stored in plain text beside every box. The docs
  say so.
- A command names at most 16 distinct named subjects (`Limits::max_subjects`), refused over it with
  `TooManySubjects` → 400. Each named subject may create a key object, and clients are untrusted.

### Crypto

- The box is XChaCha20-Poly1305 with a random 24-byte nonce, as `crucible-iac`'s `seal.rs` uses.
- Its associated data is `crucible-sealed-v1\0{model}\0{to}`. A box opens only under its model and
  subject; moved to another subject, it fails as tampered.
- Each data key is 32 random bytes. HMAC-SHA-256 with distinct labels derives two subkeys from it: one
  that seals, one that keys fingerprints.
- New dependency: `hmac` (RustCrypto). It builds for wasm32 with no `getrandom`.

## Part 2: keys

### Where they live

Schema v6 adds `crucible_keys(subject TEXT PRIMARY KEY, root TEXT, wrapped TEXT, forgotten_at INTEGER)`.
Objects at v5 upgrade in place on first touch.

- **Own subject**: one row in the aggregate's own SQLite, created inside the commit that first seals under
  it.
- **Named subject**: one row in a key object, `{Model}.key:{subject}`, one object per subject. Its routes:
  - `get`: the wrapped key, created if absent. `Forgotten` if tombstoned.
  - `peek`: the wrapped key, or `Absent`, or `Forgotten`. Never creates.
  - `forget`: deletes the wrapped key and sets `forgotten_at`, in one transaction. Idempotent.
- The aggregate gains an internal `key` route (`peek` for its own subject), so a reveal can reach an
  `o:` subject's key.

A tombstone is permanent: the row keeps `subject` and `forgotten_at`, and nothing else.

### Root keys

- The model declares `.vault(Vault::root(VAULT_ROOT).older([VAULT_ROOT_1]))`. Each name is a
  `Binding<StoreSecret>`, read through `crucible_cloudflare::secret`, so a Worker secret or a Secrets
  Store secret both work.
- A root key is 32 bytes, base64url in the secret. Its id is the first 8 bytes of
  SHA-256(`crucible-root-id\0` ‖ root), in hex.
- A data key is wrapped by the active root, with XChaCha20-Poly1305 and associated data
  `crucible-key-v1\0{model}\0{to}\0{root id}`. Its row records the root's id.
- Unwrapping uses the root its row names: the active root or an older one. A row naming a root the
  Worker does not have fails with `UnknownRoot(id)`.
- The Worker loads each root once per isolate, before its first transaction. Secrets Store reads are
  async, so they never run inside one.

### Randomness

- `crucible-host` gains a platform hook, `Entropy::fill(&mut [u8])`, used for data keys and nonces only.
- Cloudflare: `crypto.getRandomValues`, confined to `crucible-cloudflare`.
- Memory: a seeded generator, so stories and the explorer replay exactly.
- `crucible-core` stays deterministic.

### The cache

Unwrapped named-subject keys are cached per isolate for sealing only, for `CRUCIBLE_KEY_CACHE_MS`
(`Limits::key_cache`, default 60 s), at most 1,000 entries. Reveals never use the cache. Own-subject keys
are read in the transaction, uncached.

## Part 3: ingress

Ingress applies to commands, to `record` imports and to stories' `given`. It runs in `crucible-host`.

### Before the transaction

1. Walk the command's JSON for `plain` sentinels. Refuse a malformed sentinel, a bad subject, an `o:`
   from a client, or more than `max_subjects` named subjects, with 400. No error quotes a plain value.
2. A model with no vault refuses any `plain` sentinel with `NoVault` → 400.
3. For each named subject, take its key from the cache, or from the key object's `get`. A key object that
   answers `Forgotten` refuses the command with `HostError::Forgotten { subject }` → **410**.
4. In memory, this fetch is a step of its own, so the explorer can put a forget between it and the
   commit.

### Inside the transaction

1. **Receipt check.** The fingerprint is computed over the command with each `plain` value replaced by
   HMAC(fingerprint key, canonical JSON of the value). A resend with the same plaintext returns its receipt;
   one with another plaintext under the same id gets `CommandIdReused`. Once the subject is forgotten, the
   fingerprint cannot be recomputed or brute-forced.
2. **Own subject.** A `plain` value with `to: "own"` reads the aggregate's key row: tombstoned → 410;
   absent → a new key, wrapped and written in this transaction.
3. **Seal.** Each `plain` sentinel becomes a `box`. Every value is sealed exactly once; stored bytes never
   change after this. The dead-letter dedupe (exact body equality) and the archive's re-encode check rely
   on it.
4. **Decode and `decide`**, over boxes only.

### The backstop

Every value the commit stores or sends is checked for a `plain` sentinel: events, state, reply, outbox
bodies, inbox, parked, merge and held rows, and refold staging. A cheap substring test for
`$crucible:sealed` gates a walk. Finding one fails the commit with `HostError::Unsealed` → 500, and nothing
is written. This catches domain code that builds `Sealed::to(..)` itself: only commands carry plaintext.

### Where plaintext exists

Only in the ingress walker and in reveals. Decoding comes after sealing, so serde errors, panic messages,
`last_error`, dead letters and D1's skip errors cannot echo a plain value.

## Part 4: forget

### Three ways in

- **`Domain::forget(subject)`** on `Memory`, the Worker's `Client` and `crucible-client`'s `Http` (through
  `POST /_crucible/forget`, behind the admin routes). It calls the key object's `forget`. Named subjects only.
- **`Effects::forget(subject)`** in a policy or saga. A `Message::Forget` goes through the outbox to lane
  `key:{subject}` and is delivered to the key object: at least once, retried, dead-lettered like any
  delivery. `forget` is idempotent, so a redelivery changes nothing.
- **`Cx::forget_self()`** in `decide`. The aggregate's own key row is tombstoned in the same commit as the
  command's events (an `Erased` event, say). The aggregate keeps accepting commands; one that seals
  under `own` gets 410.

### What forget leaves

- Every box stays byte for byte where it is: events, archive segments, inboxes, outbox, parked and merge
  rows, D1 rows, queue bodies. They no longer open.
- A command whose key was fetched before a forget and that commits after it seals under a key that no
  longer exists. Its box never opens. The explorer checks this is the only outcome of the race.
- A command that fetches after the forget is refused with 410.

### The saga job

The saga cleanup job named `forget` (`FORGET_JOB`) is renamed `retire`. Stored job rows named `forget`
are read as `retire`.

## Part 5: reveal

### `Domain::reveal`

```rust
// Domain, in JSON: the outer error is the transport's, the inner one each value's.
async fn reveal(&self, sealed: &[Json]) -> Result<Vec<Result<Revealed<Json>, RevealError>>, Self::Error>;
async fn forget(&self, subject: &str) -> Result<(), Self::Error>;

// DomainExt, typed.
async fn reveal_one<T>(&self, sealed: &Sealed<T>) -> Result<Result<Revealed<T>, RevealError>, Self::Error>;

pub enum Revealed<T> { Value(T), Forgotten }
pub enum RevealError { Tampered, UnknownRoot(String), Unavailable(String) }
```

- Implemented by `Memory`, the Worker's `Client` and `crucible-client`'s `Http` (through
  `POST /_crucible/reveal`, behind the admin routes). `reveal` asks each distinct subject once.
- A reveal always asks the key's holder: the key object's `peek` for `s:`, the aggregate's `key` route for
  `o:`. It never uses the cache, so a forget takes effect at once.
- `Absent` (a box whose key was never created) cannot occur for a box crucible sealed; it is reported as
  `Tampered`.
- A box that fails under the right key, or names another subject, is `Tampered`.

### View reads

- `Router::reveal_views(hook)` enables `GET /view/V/k?reveal=1`. The hook,
  `Fn(&Request, &str, &str) -> bool` (request, view, key), is the app's authorization.
- A denied request gets 403. Without a hook, `?reveal=1` gets 400.
- Each sealed value in the state is replaced by its plaintext, or by the `forgotten` sentinel. A value that
  fails to reveal fails the read with 502 and the subject in the message.
- The cost is one key fetch per distinct subject in the state. The docs say so.

Queue consumers run in the Worker, and reveal through its `Client`.

## What M12 closes, and its known limits

Closed:
- Receipt fingerprints are keyed. Today they are an unsalted SHA-256 of the plaintext, kept 30 days.
- D1 projection SQL, queue bodies, R2 segments and view inboxes carry boxes.
- No error text or log line can hold a plain value.

Known limits, documented:
- Ids are stored in plain text everywhere: aggregate ids, view keys, subjects and object names (in archive
  headers, tokens, Durable Object names). Never use personal data as one.
- A view key or a routing decision cannot depend on a sealed value: it sees only the box.
- A box can move between fields of the same subject undetected. The associated data binds the model and
  the subject, not the field: policies copy values to other paths.
- Durable Object point-in-time recovery can restore a deleted key for 30 days. A forget is final against
  the application at once, and against the account's admins after 30 days. Retiring a root, deferred,
  closes that window.
- A rejected command still creates its named subjects' key objects: the key is needed before `decide`.

## Infrastructure

- `Manifest` gains `vault: Option<VaultManifest { root, older }>` (`serde(default)`), and the root and
  older names join `bindings` as secrets. Struct literals in tests take the new field.
- `DomainWorker` reports a plan error when a vault binding is not bound, as a Worker secret or a store
  secret.
- `DomainWorker` refuses a plan that changes the root's value (its `sha256` in state) unless the old value
  is bound as an older root. Changing the root alone would make every sealed value unreadable.
- `dev` takes each root from the secret sources. Without one, it generates a root into
  `.crucible/dev/{stage}/vault-root` (0600) once and reuses it, so local data survives restarts.
- `Config`: `CRUCIBLE_KEY_CACHE_MS`. `Limits`: `key_cache`, `max_subjects`.

## Stories and the memory host

- Memory seals with its seeded entropy, so boxes are stable across runs but unknowable in test text.
- Stories compare sealed values by revealing them: an expected `Sealed::to(s, v)` matches a stored box whose
  subject is `s` and whose plaintext is `v`. An expected forgotten value is written `Sealed::forgotten(s)`.
- `Story::forget(subject)` and `Then::forgotten(subject)`.
- The explorer gains two steps: a command's key fetch, and a forget's delivery.

## The bank

| Change | Subject | Shows |
|---|---|---|
| `Open` gains `holder: Sealed<String>` | `owner:{owner}` | a named subject; `Domain::forget("owner:…")` shreds the holder on every account of the owner |
| `Pay` gains `memo: Option<Sealed<String>>` | the payer, `own` | an own subject, copied into both accounts' events and the `Payments` view |
| `Erase` emits `Erased` and calls `Cx::forget_self()` | the account | a shred in the same commit as its event |
| Migration 0004 adds `holder` to the ledger's `accounts` | — | D1 holding boxes |

- `GET /accounts/{id}/holder` reveals a holder.
- The bank's view hook allows `?reveal=1` with the access key.
- The bank's root comes from `BANK_VAULT_ROOT` in the secret sources. On a sealed stage without one,
  `bank-infra` generates it (`stack.generated_secret`) and binds it as a Worker secret. On an unsealed
  stage without one, the plan fails: a generated secret needs sealed state.
- `Effects::forget` is covered by the conformance fixture, not the bank.

## Routes and status codes

| Route or error | Status |
|---|---|
| `HostError::Forgotten` | 410 |
| `NoVault`, a malformed sentinel, a bad subject, `o:` from a client, `TooManySubjects` | 400 |
| `HostError::Unsealed` | 500 |
| `?reveal=1` denied by the hook / without a hook | 403 / 400 |
| a view value that fails to reveal | 502 |
| `POST /_crucible/reveal`, `POST /_crucible/forget` | admin routes, as the others |

## Verification

### Offline

- Crypto unit tests: a box round-trips; the associated data binds model and subject; a tampered box and a
  box under another subject fail as tampered; an unknown root is reported by id; an older root unwraps.
- Memory suites:
  - ingress: `decide` sees only boxes; each value is sealed once; a resend with the same plaintext returns
    its receipt and one with another gets `CommandIdReused`; an own subject's first key is created in the
    commit; 410 after each kind of forget; every 400 above, with no value in the error;
  - the backstop: a `plain` sentinel in an event fails with 500 and nothing written;
  - forget: all three ways, `Effects::forget` under failed deliveries and lost acks;
  - reveal: value, forgotten, tampered, unavailable; a forget between two reveals is seen by the second.
- **The plaintext scan.** Stories and scenarios send marker plaintexts. Then every table of every memory
  object, every archive segment, the D1 database (rusqlite), every queue message and every receipt is
  dumped. No marker appears, and no fingerprint equals an unkeyed hash of one. After the forgets, every
  reveal answers `Forgotten`.
- The explorer: a command sealing under a subject races `Domain::forget` and `Effects::forget` of it, with
  the key fetch as its own step. Invariants: once a forget is applied, no reveal under the subject returns
  a value; a command whose fetch follows the forget is refused; nothing else differs from the default
  schedule.
- Crashes before and after: a key object's `get` creating a key, its `forget`, and a commit that calls
  `forget_self`. Each run converges.
- Conformance scenarios (a sealed command, both forgets, reveal, view reveal), in memory and over HTTP.
- Mutation checks, each restored and recorded:
  - `decide` given the plaintext;
  - the fingerprint over the plaintext;
  - a named subject's tombstone ignored;
  - an own subject's tombstone ignored;
  - a reveal using the cache;
  - the associated data without the subject;
  - the backstop turned off;
  - sealing at serialization instead of at ingress;
  - an unchecked root id.

### Under `wrangler dev`

- Conformance over HTTP, calm and with 30% failed deliveries and 30% lost acks.
- Bank e2e: open with a holder, reveal it; view reveal 403 without the key, 200 with it; forget the owner,
  then the holder reads `Forgotten`; `Erase`, then the memo reads `Forgotten`. Calm and under chaos.
- Grep the local Durable Object SQLite, D1 and R2 files under `.wrangler` for the markers: none.

### Real account (stage `m12`, sealed)

1. Deploy with a generated root. Bank e2e passes.
2. Forget an owner and erase an account; reveals answer `Forgotten`.
3. Scan D1 through the query API and the R2 segments through the REST API for the markers: none.
4. Destroy; nothing with the prefix remains.

The free plan's 100,000 Durable Object rows a day apply: the run is sized to fit.

## Docs

- New pages: concepts/sealed-values (subjects, forget, reveal), how-it-works/crypto-shredding (ingress,
  keys, the fingerprint, what forget leaves, the recovery window), guides/erasing-personal-data.
- Updated: commands (sealed fields), views and projections (boxes, no routing on sealed values), clients
  (`reveal`, `forget`), consistency and receipts (keyed fingerprints), limits (`max_subjects`, subject
  length), status codes (410, 400s, 403, 502), the HTTP reference (two admin routes, `?reveal=1`), the
  configuration reference (`CRUCIBLE_KEY_CACHE_MS`), the DomainWorker page (vault bindings, the refused
  root change), the tutorial (a sealed holder), AGENTS.md (terms: sealed value, subject, data key, root
  key, tombstone, reveal).

## Build order

1. `Sealed<T>`, the wire form, the crypto and the entropy hook, with unit tests.
2. Schema v6, own-subject keys, ingress inside the transaction, the backstop, the keyed fingerprint.
3. Key objects, the fetch before the transaction, the cache, 410.
4. Forget: `Cx::forget_self`, `Domain::forget`, `Effects::forget`; the job rename.
5. Reveal: `Domain::reveal`, the admin routes, view reveal.
6. Stories, the explorer steps, the plaintext scan, crashes, mutations.
7. Cloudflare: entropy, root loading, the key fetch, routes; conformance over HTTP.
8. Infrastructure and the bank; docs; `wrangler dev`; the real account.

## To verify while building

- `crypto.getRandomValues` inside `transactionSync`: it is synchronous, so it should be allowed.
- The wasm size cost of `chacha20poly1305` and `hmac` in the bank Worker.
- The JSON walk's cost on large commands, behind the substring gate.
- Where wrangler keeps local Durable Object, D1 and R2 files, for the scan.
- Whether a Secrets Store read can run in a Durable Object's `fetch` before its first transaction.
