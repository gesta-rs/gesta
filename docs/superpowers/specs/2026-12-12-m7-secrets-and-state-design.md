# M7 design: colour, secret sources, sealed state, Secrets Store

Status: approved 2026-12-12. Roadmap entry: `docs/PLAN.md`, **M7**. This spec refines that entry; where
they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| Where secret sources live | On a `Runner`, outside the stack program, as a function of the stage. They load before state is read. |
| Encryption | Opt-in. Configuring a key seals a stage. A sealed stage never falls back to plaintext. |
| The state key | `CRUCIBLE_STATE_KEY` (a random key) or `CRUCIBLE_STATE_PASSPHRASE` (Argon2id), from any source; a terminal prompt for a passphrase when no source has one. |
| Who stores the state key | The user. `state keygen` prints one; `--write FILE` appends it to a dotenv file. Crucible never keeps it in state. |
| KMS | Not in M7. The key-encryption key is a trait, and a keyring holds several wrappings, so a KMS can be added later without a format change. |
| Live checks | Infisical and Secrets Store are built and tested against fakes. Their live tests are written, opt-in, and recorded as not run. |

## Part 1: colour

One module, `crucible_iac::style`, with no new dependency.

- `Styles { enabled: bool }` with roles: create (green), update (yellow), replace (magenta), delete
  (red), heading (bold), dim (known after apply, unchanged), warning (yellow), error (red).
- The decision, per stream:
  1. `--color auto|always|never` (every command, `dev` included);
  2. `NO_COLOR` non-empty: never;
  3. `CLICOLOR_FORCE` or `FORCE_COLOR` non-empty and not `0`: always;
  4. auto: the stream is a terminal (`std::io::IsTerminal`) and `TERM` is not `dumb`.
- `Plan::render(&Styles)` and `Report::render(&Styles)` produce the text. `Display` is the plain render,
  so plain output is byte-identical to today's.
- Child processes (worker-build, wrangler) get stderr's decision: `CARGO_TERM_COLOR`, and
  `FORCE_COLOR=1` or `NO_COLOR=1`.

## Part 2: the runner and secret sources

### Runner

```rust
crucible_iac_cloudflare::Runner::new("bank")
    .secrets(|stage| vec![DotEnv::file(".env").into(), Infisical::new("bank", "dev").into()])
    .run(|stack| { /* … */ })
    .await
```

`crucible_iac::Runner` takes providers; `crucible_iac_cloudflare::Runner` supplies them and adds `dev`.
The existing `run` functions stay as shorthands for a runner with no extra sources.

A run, in order:
1. parse arguments and decide colour;
2. build the stage's sources and `prepare` each, in order;
3. resolve the state key (part 3);
4. open the store, sealed if the stage has a keyring or a key is configured;
5. run the program;
6. plan, apply, or run the `state` command.

### `SecretSource`

```rust
pub trait SecretSource {
    /// For errors and logs: "env", "dotenv .env", "Infisical bank/dev:/".
    fn describe(&self) -> String;
    /// Load what can be loaded up front. `earlier` looks keys up in the sources before this one.
    fn prepare<'a>(&'a mut self, earlier: &'a dyn Fn(&str) -> Option<String>)
        -> LocalBoxFuture<'a, Result<(), SecretError>>;   // default: ready(Ok(()))
    /// The value of `key`, or `None` when this source does not hold it.
    fn get(&self, key: &str) -> Result<Option<String>, SecretError>;
}
```

- Lookup: the first source that holds a key wins. Env is first unless `.without_env()`. A key no
  source holds is `SecretError::NotFound { key, tried: Vec<String> }`.
- `stack.secret(key) -> Result<Secret, SecretError>` looks up and registers the value as
  `Secret::new` does. `Secret::env` stays as a direct shortcut.
- Values are never logged, printed or put in errors.
- `dev` resolves through the same sources when it writes `.dev.vars`.

### Sources

**Env.** `std::env::var`, read on demand. An empty value counts as absent.

**DotEnv.** `DotEnv::file(path)`, read in `prepare`.
- Lines: `KEY=value`, optional `export ` prefix, `#` comments, blank lines.
- Double quotes allow escapes `\n`, `\t`, `\"`, `\\`; single quotes are literal; unquoted values
  are trimmed, and a ` #` starts a comment.
- A line it cannot parse is an error naming the file and line number, never the value.
- A missing file is an error unless `.optional()`. The process environment is never changed.

**Command.** `Command::new("op", ["read", "op://infra/bank/{key}"])`.
- `{key}` in any argument is replaced by the key. Runs on demand, once per key per run (cached).
- Timeout 30 s (`.timeout(d)`). Stdout, with one trailing newline trimmed, is the value.
- A non-zero exit is an error naming the command and its status. Its stderr is shown with every
  value resolved so far in this run replaced by `[redacted]`.

**Infisical.** A new crate, `crucible-infisical` (native, reqwest with rustls).
- `Infisical::new(project, environment)`, with `.path(p)` (default `/`), `.recursive()`,
  `.api_url(u)`. The project is an id or a slug (resolved to an id).
- Credentials, looked up through `earlier`: `INFISICAL_TOKEN`; or `INFISICAL_CLIENT_ID` and
  `INFISICAL_CLIENT_SECRET` (universal auth, logging in again once on a 401).
  `INFISICAL_API_URL` overrides the default `https://app.infisical.com`.
- `prepare` downloads the environment once: imports included, references expanded, personal
  overrides included; a directly defined secret overrides an imported one.
- The API version is pinned against Infisical's documentation when built (Alchemy uses the v4
  list endpoint).

## Part 3: sealed state

### Keys

- Each stage has a **data key**: 32 random bytes (`getrandom`). It seals rows.
- A **key-encryption key** wraps the data key:

  ```rust
  pub trait KeyWrapper {
      fn id(&self) -> String;                              // stable, not secret
      fn wrap(&self, data_key: &[u8; 32], aad: &[u8]) -> Result<Wrapped, SealError>;
      fn unwrap(&self, wrapped: &Wrapped, aad: &[u8]) -> Result<[u8; 32], SealError>;
  }
  ```

  M7 implements two:
  - **Key**: `CRUCIBLE_STATE_KEY`, 32 bytes in base64url. Id: `key:` and the first 16 hex digits of
    `sha256("crucible-state-kek-v1\0" ‖ key)`.
  - **Passphrase**: `CRUCIBLE_STATE_PASSPHRASE`, stretched with Argon2id (m = 64 MiB, t = 3, p = 1,
    a 16-byte random salt). Id: `passphrase:` and a fingerprint of the stretched key. The salt and
    parameters are stored with the wrapping.
- Both names resolve through the sources. When a sealed stage's keyring holds a passphrase wrapping,
  no source has a key or passphrase, and stdin is a terminal, the CLI asks for the passphrase
  without echo (`rpassword`).

### Files

The lock file stays plaintext. Each stage of a sealed store has `_keyring.json` (plaintext, `0600`):

```json
{
  "format": 1,
  "active": "d1",
  "sealing": false,
  "data_keys": [
    { "id": "d1",
      "wrappings": [
        { "wrapper": "key:3f9a…", "nonce": "…", "ciphertext": "…" },
        { "wrapper": "passphrase:81c0…", "argon2id": { "salt": "…", "m_kib": 65536, "t": 3, "p": 1 },
          "nonce": "…", "ciphertext": "…" } ] } ]
}
```

- A wrapping is XChaCha20-Poly1305 under the key-encryption key, AAD
  `crucible-keyring-v1\0{stack}\0{stage}\0{data key id}`.
- A row file becomes `{"sealed": 1, "dek": "d1", "nonce": "…", "ciphertext": "…"}`: the row's JSON
  sealed with XChaCha20-Poly1305 (RustCrypto `chacha20poly1305`), a random 24-byte nonce, AAD
  `crucible-state-v1\0{stack}\0{stage}\0{fqn}`.

### Where sealing sits

Stores read and write rows as bytes. A `Sealer` (the opened keyring) turns a row's JSON into an
envelope and back. `LocalFileStore` and `MemoryStore` use it, and so will M9's remote store. Test
wrappers that crash or fault a store keep wrapping it as they do now, so every existing crash and
fault suite runs over a sealed store unchanged.

### Running

- **Sealing a stage.** A configured key on a plaintext stage seals it on the first locked write:
  write the keyring with `"sealing": true`, re-put every row sealed, then write `"sealing": false`.
  A crash in between leaves the mark; the next locked run finishes.
- **Reading.** Plaintext rows are accepted only while `sealing` is true. Afterwards a plaintext row is
  refused as tampering.
- **No key.** A sealed stage without a usable key refuses every command except `unlock` and
  `state keygen`.
- **Failures.** A wrong key, a tampered row, or a row moved to another fqn or stage fails
  authentication. The error names the stage and the row (or the keyring), and nothing is written.

### Commands

| Command | Does |
|---|---|
| `state keygen [--write FILE]` | prints a new key; `--write` appends `CRUCIBLE_STATE_KEY=…` to a dotenv file (created `0600`), refusing if the name is already there |
| `state seal` | seals a plaintext stage now; with no key configured, asks for a passphrase twice |
| `state rekey` | replaces the wrappings with one under `CRUCIBLE_NEW_STATE_KEY` or `CRUCIBLE_NEW_STATE_PASSPHRASE` (or a prompt): one keyring write |
| `state rekey --add` | adds a wrapping under the new key, keeping the others |
| `state rekey --remove ID` | removes one wrapping; refuses to remove the last |
| `state rekey --rotate-data-key` | adds a new data key (wrapped like the active one) and makes it active, re-seals every row, then drops the old one; both open rows until it finishes |
| `state show [ID]` | prints rows decrypted, with secret values redacted |

Every write of `seal`, `rekey` and `--rotate-data-key` is a crash point that must converge.

## Part 4: generated secrets and secret outputs

- `stack.generated_secret(id, bytes) -> Secret` declares a built-in resource,
  `crucible:GeneratedSecret`, whose sealed row holds the value: `bytes` random bytes (default 32),
  base64url.
  - `Session::stack()` hands the stack the values already in state, so a later run returns the same
    `Secret` and its users plan no change.
  - On the first plan the value is generated in memory and planned as a create. Write-ahead state
    stores it before any provider runs.
  - A different `bytes`, or a bumped `.rotation(n)`, replaces it.
  - Plans, reports and `state show` never print the value.
- `stack.output_secret(name, &secret)`. `outputs` prints `name = (secret)`; `outputs --reveal`
  prints the value.
- Both are stack errors on an unsealed stage.

## Part 5: Cloudflare Secrets Store

- **`SecretsStore`** (props: `name: Option<String>`).
  - Reconcile lists the account's stores. One that exists is adopted (`attrs.adopted = true`);
    otherwise one is created with the derived name.
  - Delete: an adopted store is never deleted. A store crucible created is deleted only when empty;
    otherwise the delete is refused.
- **`StoreSecret`** (props: `store: Input<String>`, `name: Option<String>`, `value: Secret`,
  `scopes: Vec<String>`, default `["workers"]`).
  - The name is derived from stack, stage and id. Crucible touches only secrets it named.
  - Values cannot be read back. `attrs.value_sha256` records the value last set. Reconcile finds the
    secret by name, creates it if missing, and sets the value when `attrs` lacks a matching hash.
  - Delete is idempotent.
- **Binding.** `Binding<StoreSecret>` in `crucible-core`; `.store_secret(BINDING, &handle)` on
  `WorkerScript` and `DomainWorker`, uploaded as
  `{type: "secrets_store_secret", name, store_id, secret_name}`.
- **Worker side.** `crucible_cloudflare::secret(&env, BINDING).await -> Result<String, Error>` calls
  the binding's `get()` through `js_sys` and never panics. It falls back to a text binding of the
  same name.
- **`dev`.** Use `wrangler dev`'s local Secrets Store if it has one; otherwise write the value to
  `.dev.vars` and let the fallback read it.

## The bank

- The access key is `stack.secret("BANK_ACCESS_KEY")`.
- When no source holds it and the stage is sealed, the bank uses
  `stack.generated_secret("access-key", 32)` and `stack.output_secret("access_key", …)`.
- `BANK_SECRETS_STORE=1` binds the key through Secrets Store instead of `secret_text`.
- `bank-infra` uses `Runner` with `DotEnv::file(".env").optional()`.

## Verification

**Offline**
- Colour: the decision across an env matrix; coloured renders; the existing CLI tests unchanged
  (plain output byte-identical); a real `plan` under a pseudo-terminal is coloured, and plain under
  `NO_COLOR` or a pipe.
- Sources: dotenv parser tables; the command source against a script (timeout, failure, stderr
  redaction); Infisical against a fake server (token, universal auth and the 401 re-login, slug
  lookup, imports order, self-hosted URL); lookup order and credentials from earlier sources.
- Sealed state:
  - rows on disk hold no known plaintext (secret values and prop strings);
  - refused: a wrong key; a tampered row; rows swapped between fqns and between stages; a plaintext
    row after sealing; a keyring wrapping moved to another stage;
  - crashing at every write of `seal`, `rekey`, `--add`, `--remove` and `--rotate-data-key`
    converges, with nothing unreadable;
  - the M3 and M4 crash and fault suites pass over a sealed store;
  - the passphrase prompt with injected input.
- Generated secrets: stable across runs, replaced on rotation, refused unsealed. Secret outputs are
  redacted, and revealed with `--reveal`.
- Secrets Store: the fake account models one store per account, write-only values and unique names,
  with the fault and crash suites.
- Mutation checks, each caught by a named test: the AAD without the fqn; plaintext rows accepted
  after sealing; `--rotate-data-key` dropping the old key before re-sealing; env not first.

**Under `wrangler dev`.** Bank e2e passes with a sealed stage and a generated key read through the
Worker-side helper.

**Real account.** The bank deploys with sealed state and a generated key; e2e passes; destroy leaves
nothing with the prefix. The Infisical and Secrets Store live tests exist and are recorded as not
run until an account and token scope are available.

**Transport.** Record which key exchange reqwest's rustls negotiates with Cloudflare's API (whether
it includes a post-quantum hybrid). Sealed state itself uses only symmetric primitives with 256-bit
keys.

## Docs

Updated in the same commits as the code:
- guides: "Secrets" (sources and the runner) and "Encrypted state";
- providers: `secrets-store` and `store-secret`;
- reference: CLI (regenerated from `USAGE`: `--color`, `state`), limits;
- AGENTS.md glossary: secret source, sealed state, keyring, key-encryption key;
- PLAN.md: M7's entry matches this spec; its done section closes the milestone; KMS key wrappers join
  "Still deferred". README status line.

## Build order

On branch `m7-secrets-and-state`, each part passing the offline rung as it lands:
1. colour;
2. runner and secret sources (Infisical last);
3. sealed state and the `state` commands;
4. generated secrets and secret outputs;
5. Secrets Store, then the bank;
6. `wrangler dev` and the real account; the done section.

## To verify while building

- Infisical's current list endpoint and auth flow.
- Secrets Store's API paths, name rules and limits, and whether `wrangler dev` serves it locally.
- Whether workers-rs 0.9 exposes Secrets Store bindings (else `js_sys`).
- The rustls key exchange in use.
