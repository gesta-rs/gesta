# M7: Colors, secret sources, encrypted state

✅ Done 2026-12-12.
Design: `docs/superpowers/specs/2026-12-12-m7-secrets-and-state-design.md` (approved 2026-12-12).

*Why.* Secrets came only from the environment, and state files held every prop in plain text, so nothing secret
could live in state. Output had no colour.

What shipped:
- **Colour.** `gesta_iac::style` decides each stream separately:
  1. `--color auto|always|never`;
  2. a non-empty `NO_COLOR` means never;
  3. a non-empty `CLICOLOR_FORCE` or `FORCE_COLOR` other than `0` means always;
  4. otherwise, colour when the stream is a terminal whose `TERM` is not `dumb`.

  Plans and reports render through `Styles`. `Display` is the plain render, so golden tests are unchanged.
  worker-build and wrangler are given the same choice (`CARGO_TERM_COLOR`, `FORCE_COLOR`, `NO_COLOR`), and `dev`
  takes `--color`.
- **Secret sources.** `SecretSource` (`describe`, `prepare`, `get`) and `Secrets`, an ordered list in which the
  first source that holds a key wins. Env comes first unless `without_env`.
  - A `Runner` builds the list per stage before state is read, so the state key can come from any source.
    `stack.secret(key)` looks up through it, and `dev` asks the same sources.
  - `Env`.
  - `DotEnv`: quotes, escapes, `export` and comments. Errors name the line, never the value.
  - `Command`: `{key}` in the command line, run once per key, with a 30 s timeout. Its stderr and its command line
    are redacted. `Command::keys` limits which keys it is asked for.
  - `Infisical`, in a new crate `gesta-infisical`:
    - `INFISICAL_TOKEN`, or universal auth, which logs in again once on a 401;
    - the project by id or slug, an environment, a path (optionally recursive), and imports under direct secrets;
    - `INFISICAL_API_URL` for self-hosted instances;
    - one fetch per run, from `/api/v4/secrets`.
- **Sealed state.**
  - Each stage has a random data key, wrapped by each key-encryption key in `.keyring.json`. A key-encryption key
    is a state key (`GESTA_STATE_KEY`, made by `state keygen`) or a passphrase (Argon2id, m = 64 MiB, t = 3,
    p = 1).
  - Rows are sealed whole with XChaCha20-Poly1305 under AAD `gesta-state-v1\0{stack}\0{stage}\0{fqn}`.
    `StateStore` became a byte store, so every store (local now, remote in M9) holds only ciphertext.
  - The CLI gains `state keygen [--write FILE]`, `state seal`, `state rekey` (`--add`, `--remove ID`,
    `--rotate-data-key`) and `state show`. At a terminal, a sealed stage asks for its passphrase.
- **Generated secrets and secret outputs.**
  - `stack.generated_secret(id, GeneratedSecret::bytes(n))` declares a `Gesta.GeneratedSecret`: n random bytes
    (16 to 1,024; 32 by default), made once and kept in sealed state. A new size or `.rotation(n)` replaces it,
    and whatever uses it updates.
  - `stack.output_secret(name, &secret)` publishes a secret output, printed as `(secret)` except by
    `outputs --reveal`.
  - Both are stack errors on an unsealed stage.
- **Cloudflare Secrets Store.**
  - `SecretsStore` adopts the account's one store, or creates one. An adopted store is never deleted; one gesta
    made is deleted only when it is empty.
  - `StoreSecret` keeps a `Secret` in it. Values cannot be read back, so `value_sha256` records the last one sent.
    A new value is an update, and since `name` and `store_id` are stable attrs, the Worker that binds it is left
    alone. A new secret is waited on until it is no longer `pending`.
  - `Binding<StoreSecret>` is bound with `.store_secret(..)`. The Worker reads it with
    `gesta_cloudflare::secret`, which never panics and also reads a text binding of the same name.
  - `dev` puts each value in wrangler's local store.
- **The bank** takes `BANK_ACCESS_KEY` from any source (the environment, or `.env`). On a sealed stage without
  one, it generates a key and publishes it as the `access_key` secret output. `BANK_SECRETS_STORE=1` binds the key
  from Secrets Store. A key that is bound but cannot be read answers 500; it used to leave the bank open.

Results:
- **Offline.** `cargo test --workspace` passes 375 tests (28 ignored), clippy is clean native and wasm, and the
  site builds.
  - Colour: a real `bank-infra plan` under a pseudo-terminal coloured 6 of its 7 plan lines. With `NO_COLOR`,
    `--color never` or a pipe it coloured none, and a pipe with `--color always` coloured 6.
  - Sources: dotenv tables; the command source against scripts (timeout, failure, redaction); Infisical against a
    fake server on localhost (8 tests); env first, then the sources in order.
  - Sealed state:
    - Rows on disk hold no known plaintext.
    - These are refused: a wrong key, a tampered row, rows moved between fqns or stages, a plaintext row after
      sealing, an edited keyring.
    - Crashing at every write converges: sealing 3 rows (5 writes), rotating the data key (5), and adding,
      removing or replacing a key (1 each).
    - The engine's crash suite (25 points) and fault suite (26 runs) pass on a sealed store, and so do the
      providers'.
  - Generated secrets are kept across runs and replaced on rotation or a new size. Crashing at every write while
    creating and while rotating converges, and the resource using one is only ever given a stored value.
  - Secrets Store runs against a fake account that allows one store, unique names and 100 secrets, never returns a
    value, keeps a new secret `pending` until its first read, and refuses an upload that binds a pending one.
    - The providers' fault suite grew to 146 runs (73 requests, failed before and after each takes effect).
    - Lost answers to both creates recover within the run.
    - The crash suite grew to 54 write points (55 sealed).
  - Mutation checks, all caught:

    | Mutation | Caught by |
    |---|---|
    | the AAD without the fqn | 2 tests |
    | plaintext rows accepted after sealing | 2 tests |
    | the old data key dropped before the rows are sealed again | 2 crash tests |
    | the keyring's MAC not checked | 1 test |
    | env not first | 1 test |
    | a stage with rows sealed when opened with a key | 4 tests |
    | Infisical credentials shown in an error | 1 test |
    | a later run not given the stored generated value | 4 tests |
    | a generated secret allowed unsealed | 1 test |
    | a secret output shown without `--reveal` | 1 test |
    | a changed store secret value never sent | 3 tests |
    | a store secret found by name trusted without a record | 1 test |
    | no wait for a new store secret to become active | 9 tests |
    | an adopted store deleted | 1 test |
    | no stable attrs on `StoreSecret` | 1 test (the Worker plans an update) |
    | the Worker's `get` called with `call` again | bank e2e under `dev`, 7 of 7 |
- **Under `wrangler dev`.**
  - HTTP conformance passes 4/4, both calm and with 30% failed deliveries and 30% lost acks.
  - Bank e2e passes 7/7 open, with the key as a Worker secret, and with it in the local Secrets Store.
  - With the key only in `.env` and faults on, 3/3 runs pass, with no dead letters.
- **Real account** (stage `m7`, sealed):
  - v1, a generated key bound as a Worker secret: 6 creates in 12 s, build included. No state row holds the key, a
    physical name, the url or a resource type. A request without the key gets 401, and bank e2e passes 7/7 in
    5.7 s. A redeploy plans "No changes".
  - v2 moves the same key into the account's adopted store: 2 creates and 1 Worker update. The Worker's only
    `BANK_ACCESS_KEY` binding is then a `secrets_store_secret`. The fixed reader works on the production
    binding: a request without the key still gets 401, and e2e passes 7/7.
  - `destroy` was refused while the archive was protected. After `unprotect archive`, it made 8 deletes in 10 s.
  - Both live provider tests pass. In the Secrets Store test a new value is 1 update, of the secret alone, and the
    Worker accepts it with no new upload.
  - Nothing with the `bank-m7-` or `smoke-` prefix remains, and the account's store keeps its own secrets.
  - The Infisical live test is written and opt-in, and was not run: there is no account.
- **Transport.** reqwest 0.13.5 with rustls 0.23.48 (aws-lc-rs) negotiates `X25519MLKEM768`, a post-quantum
  hybrid, over TLS 1.3 with `api.cloudflare.com`. Sealed state uses only symmetric primitives with 256-bit keys.

Decisions and deviations:
- **The keyring carries a MAC**, an AEAD tag over its fields under the active data key. Without one, editing the
  plaintext keyring could turn plaintext rows back on.
- **The keyring is `.keyring.json`, not `_keyring.json`**, because `_keyring` is a valid resource id.
- **A stage with rows is sealed only by `state seal`.** A run with a key seals an empty stage. The commit's
  security review found that sealing on open would also seal forged plaintext rows, put in place of sealed ones
  after the keyring was deleted.
- **`Command::keys`.** Every run asks the sources for `GESTA_STATE_KEY` and `GESTA_STATE_PASSPHRASE`, and a
  command such as `op read` fails on a name it does not hold.
- **`generated_secret` takes a `GeneratedSecret`**, so `.rotation(n)` has a home. Its type is
  `Gesta.GeneratedSecret`, matching `Cloudflare.X`.
- **The Worker reads Secrets Store through `js_sys`.** workers-rs's `SecretStore` checks the wrong JavaScript type.
  Under workerd the binding is an RPC stub, so `get` is invoked with `Reflect.apply`: `Function.prototype.call`
  would ask the stub for a remote method named `call`. Nothing offline ever called `get`; `wrangler dev` found it.
- **`dev` binds Secrets Store secrets for real**, not through `.dev.vars` as the spec allowed: wrangler serves a
  local store. `dev` seeds it with `wrangler secrets-store secret create`, the value on stdin, and a repeat create
  replaces the secret by name. The `.dev.vars` fallback had hidden the bug above.
- **`dev` cannot check a generated key.** It keeps no IaC state, so its stack is never sealed. The real account
  covers it.
- **Secrets Store's error codes are undocumented**, so the providers decide by HTTP status and by listing again.
- **Moving a key from a Worker secret to a store secret of the same name** replaces the binding on the real API,
  and deleting the dropped Worker secret leaves the new binding alone. This was observed, and is not modelled by
  the fake.
- Known limits:
  - A deleted row file, or a stage directory restored from an older copy, is not detected.
  - Every stage in an account shares its one Secrets Store. The stage that created it cannot delete it while
    another stage's secrets are in it.
  - A passphrase prompt needs a terminal. CI uses a state key.
