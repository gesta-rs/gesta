# M26 design: secrets and key wrappers

Status: approved for implementation 2026-12-23. Roadmap entry: `docs/PLAN.md`, **M26**. This spec
refines that entry; where they differ, this spec wins and PLAN.md is updated to match. What building
it changed is folded in, and listed in the milestone's record.

Two things differ from PLAN.md's entry. Azure Key Vault is deferred, and each provider gets a crate
of its own.

M26 needs no Cloudflare account. Nothing here deploys a Worker.

## Decisions

| Question | Decision |
|---|---|
| `KeyWrapper` and the network | `wrap` and `unwrap` become async. `OpenKeyring`'s five methods that call them become async too. |
| What a service implements | `KeyService`: encrypt and decrypt 64 bytes under one named key. One adapter in `gesta-iac`, `Kms`, is the `KeyWrapper`. |
| Services | AWS KMS, Google Cloud KMS and HashiCorp Vault Transit. Azure Key Vault is [deferred](#deferred-azure-key-vault). |
| Which key a run trusts | The key its program names. What the keyring records about a key never chooses one. |
| A wrapper that cannot be asked, or whose service refuses a wrapping | A soft failure: another key may still open the stage, and the keyring's `mac` still covers every wrapping. |
| The keyring | The same file. A KMS wrapping carries `kms`. `format` is 2 while one is present, and 1 otherwise. |
| Asymmetric keys | Not used. AWS, Google and HashiCorp Vault each refuse one for this use. |
| A wrapping nobody can open | `Kms` unwraps every wrapping it makes before the keyring is written. |
| Where the code lives | A crate per provider: `gesta-iac-aws`, `gesta-iac-gcp`, `gesta-iac-hashicorp-vault`. Infisical's OIDC login goes in `gesta-infisical`. |
| HTTP | Hand-written REST on reqwest, as `gesta-infisical` and the Cloudflare providers are. No vendor SDKs. `gesta_iac::http` sends every request, for these crates and for anyone else's. |
| Credentials | From the secret sources: a ready credential, else the service's machine credential, else OIDC federation. No profile files, no metadata servers. |
| Version | 0.3.0. The trait change breaks `gesta-iac`'s API, and 0.2.0 was released while this spec was in review. |
| Live checks | Every service runs against a fake offline. HashiCorp Vault also runs against its dev server in Docker, and AWS against an emulator. The cloud services' live tests run when test keys exist. |

### The three questions, and what was not chosen

**`KeyWrapper` is synchronous, and a KMS needs the network.**

| Option | For | Against |
|---|---|---|
| **Async `wrap` and `unwrap`** (chosen) | Every caller is already an `async fn`. `StateStore` took the same step in M9. One trait opens any stage, so stack references need nothing new. | Breaks implementors of `KeyWrapper` and direct callers of `OpenKeyring`. |
| Keep it sync; the wrapper blocks on HTTP | No trait change. `Command` and Argon2id already block. | A second HTTP stack (`ureq`) beside reqwest. The secret sources of the same vendor are async, so their shared sign-in code would exist twice. |
| Keep it sync; an async step first unseals a per-stage key | No trait change. | Each stage's keyring holds its own sealed key, so reading another stage's outputs needs the async step again, and the engine must carry both kinds of key. Two traits for one job. |

Nothing in the workspace implements `KeyWrapper` or calls `OpenKeyring` outside `seal.rs`. The break
reaches only code that drives the keyring by hand.

**How a KMS wrapping sits in the keyring.** Beside the others, in the same list, as one more
`Wrapping`. See [the keyring](#part-3-the-keyring).

**A crate per provider, or a feature.**

| Option | New crates | First publications by hand | Notes |
|---|---|---|---|
| **A crate per provider** (chosen in review) | 3 | 3 | `gesta-iac-aws`, `gesta-iac-gcp`, `gesta-iac-hashicorp-vault`, named as `gesta-iac-cloudflare` is. Each is where that provider's resources go later. Smallest dependency sets. |
| One crate, `gesta-kms`, with a feature per service | 1 | 1 | Shares the HTTP code. Its name fits neither a secret source nor a future resource. |
| Features on `gesta-iac` | 0 | 0 | Every vendor's code sits in the engine's crate. |

Each new crate costs, once: a placeholder publication by hand (Trusted Publishing cannot create a
crate), its crates.io Trusted Publisher (owner `gesta-rs`, repository `gesta`, workflow `ci.yml`,
environment `release`), and an entry in `release-plz.toml`, `website/scripts/build-api.mjs` and the
API page. The release workflow publishes every version after the placeholder.

What each crate holds:

| Crate | Key service | Secret source | Shared inside it |
|---|---|---|---|
| `gesta-iac-aws` | `AwsKms` | `AwsSecretsManager` | credentials, Signature Version 4, the STS exchange |
| `gesta-iac-gcp` | `GcpKms` | none | the credentials file and its exchanges |
| `gesta-iac-hashicorp-vault` | `VaultTransit` | `VaultKv` | the address, the namespace and the three sign-ins |

- **What is shared across them lives in `gesta-iac`**: the `Kms` adapter, which holds every rule about
  trust; `http`, which sends their requests; and `oidc`, which gets a platform's token.
- **`gesta-iac` gains reqwest** (decided in review). A provider crate, ours or someone else's, gets a
  client with a timeout, retries and redaction, and writes none of that itself. The engine still
  makes no request and still runs on any executor. Only `http` and what is built on it need tokio.
  The Cloudflare providers keep the client in their `api.rs`, which M24 owns now.
- **The tests share one harness**: `fake-http`, a private crate at `crates/fake-http`, used as a
  dev-dependency by path. It is a `TcpListener` on a thread that records requests and can drop one
  before or after it is handled. `scripts/release.py` already skips a path-only dev-dependency, and
  takes only `crates/gesta-*` for release.
- The dependency rule gains `iac ← {iac-aws, iac-gcp, iac-hashicorp-vault}`. None of the three depends on a
  runtime crate, or on another provider's.
- `gesta-infisical` keeps its name. It is published.

## Part 1: `KeyWrapper`

```rust
/// What a wrapping is bound to: one data key of one stage.
pub struct Context<'a> {
    pub stage: &'a StageId,
    pub data_key: &'a str,
}

impl Context<'_> {
    /// `gesta-keyring-v1\0{stack}\0{stage}\0{data key}`: the associated data M7's wrappers use.
    pub fn aad(&self) -> Vec<u8>;
}

pub trait KeyWrapper {
    /// What it is, for errors: `key:3f9a…`, `the passphrase`, `AWS KMS key alias/gesta-state`.
    fn describe(&self) -> String;

    /// Read credentials and settings from the run's secret sources, before the first use. It
    /// does no other I/O and cannot fail: a wrapper that lacks what it needs fails when used.
    fn prepare(&mut self, secrets: &dyn Fn(&str) -> Option<String>) {}

    fn wrap<'a>(
        &'a self,
        data_key: &'a Key,
        context: &'a Context<'a>,
    ) -> LocalBoxFuture<'a, Result<Wrapping, SealError>>;

    /// `Ok(None)`: the wrapping is not this wrapper's.
    fn unwrap<'a>(
        &'a self,
        wrapping: &'a Wrapping,
        context: &'a Context<'a>,
    ) -> LocalBoxFuture<'a, Result<Option<Key>, SealError>>;
}
```

- `LocalBoxFuture` is what `SecretSource::prepare` already returns. The trait stays usable as
  `&dyn KeyWrapper`, with no `Send`.
- `Context` replaces the raw `aad: &[u8]`. `StateKey` and `Passphrase` call `context.aad()`, which
  yields the bytes they use today, so every wrapping they have made still opens. A service needs the
  stack and stage as text (AWS's encryption context), which bytes cannot give it.
- `OpenKeyring::create`, `open`, `add`, `replace` and `rotate` become `async`. `remove`, `finish` and
  `sealer` do not change.
- `StateKey` and `Passphrase` return futures that are ready at once. Argon2id still runs inline.

### A wrapper that cannot open a wrapping

`SealError` gains `Unavailable(String)`: a wrapper could not do its part, and says why. Either it could
not be asked (no credentials, an expired token, no permission, an outage), or its service refused the
ciphertext. Neither proves tampering.

- **Opening.** `OpenKeyring::open` tries each wrapper against each wrapping, in the order the wrappers
  were given. `Unavailable` is kept and the search goes on. If nothing opens a data key, the run stops
  with `Unavailable`, which lists each wrapper tried and what it said. With no soft failure it is
  `NoKey`, as before.
- **`Unauthentic` still stops the run**, as it does today. A wrapper answers it only on proof: a state
  key whose own wrapping fails its tag, or a KMS wrapping that decrypts under the program's key and is
  bound to another stage or data key.
- **A changed wrapping is still caught.** The keyring's `mac` covers every wrapping and is checked
  under the data key as soon as any wrapper opens it. So a soft failure never lets a changed keyring
  through: either nothing opens it, or the `mac` refuses it.
- **Wrapping.** `create`, `add`, `replace` and `rotate` fail on the first `Unavailable`. They change
  the keyring in memory only, and the caller writes it once, after they return. A failed call to a
  service leaves no partial keyring.
- **Rotation** needs every wrapper of the active data key, so one unavailable wrapper refuses it.

So a laptop with `GESTA_STATE_PASSPHRASE` and no cloud credentials opens a stage that CI opens through
a KMS. It cannot seal a new stage, which must be wrapped under every key configured.

`SealError` and `Wrapping` become `#[non_exhaustive]`, so the next addition to either breaks nothing.

## Part 2: `KeyService` and the `Kms` adapter

A service does two things. Everything that decides whether a wrapping is trusted lives in one adapter.

```rust
pub trait KeyService {
    /// Names the service in a wrapper id: `aws-kms`, `gcp-kms`, `vault-transit`.
    fn service(&self) -> &'static str;
    /// The key as the program names it, for errors: `AWS KMS key alias/gesta-state`.
    fn describe(&self) -> String;
    /// The key's full name, when the program's name for it is that name and can never change
    /// (Google). `Kms` then skips other keys' wrappings without a call.
    fn key(&self) -> Option<String> { None }
    fn prepare(&mut self, secrets: &dyn Fn(&str) -> Option<String>) {}

    fn encrypt<'a>(
        &'a self,
        plaintext: &'a [u8],
        context: &'a Context<'a>,
    ) -> LocalBoxFuture<'a, Result<Encrypted, ServiceError>>;

    /// `Ok(None)`: the service says another key made this ciphertext.
    fn decrypt<'a>(
        &'a self,
        encrypted: &'a Encrypted,
        context: &'a Context<'a>,
    ) -> LocalBoxFuture<'a, Result<Option<Zeroizing<Vec<u8>>>, ServiceError>>;
}

pub struct Encrypted {
    /// The key's full name as the service reports it, without a version. Not secret.
    pub key: String,
    /// The key version that encrypted, where decrypting needs it or a person would want it.
    pub version: Option<String>,
    pub ciphertext: Vec<u8>,
}

pub enum ServiceError {
    /// The service could not be asked: no credentials, an expired token, no permission, a
    /// disabled key, an outage.
    Unavailable(String),
    /// The service refused the ciphertext and does not say whether another key made it or it
    /// was changed.
    Refused(String),
}

/// A key service's key, as a key-encryption key.
pub struct Kms<S>(/* … */);
impl<S: KeyService> KeyWrapper for Kms<S> { /* … */ }
impl<S: KeyService + 'static> From<S> for Box<dyn KeyWrapper> { /* Kms::new */ }
```

`Kms` does this, for every service:

- **Binding.** It sends the service 64 bytes: the data key, then
  `SHA-256("gesta-kms-v1\0" ‖ context.aad())`. On unwrap it checks the length and the hash, and
  answers `Unauthentic` if either is wrong. A service also passes the context to its own
  authenticated data, and then refuses a moved wrapping itself. The hash catches what a service lets
  through: AWS's context holds the stack and stage and not the data key, and a service someone else
  writes may bind nothing.
- **Unwrap what it wrapped.** After `encrypt` it calls `decrypt` on the result and compares. A key
  that can wrap and cannot unwrap (a policy with one of the two permissions) fails the command, and
  the keyring is not written. One extra call per wrapping made; a run that
  only opens a stage makes none.
- **The id.** `{service}:` and the first 16 hex digits of
  `SHA-256("gesta-state-kms-v1\0" ‖ service ‖ "\0" ‖ key)`, with `key` as the service reported it.
  Two programs that name one key differently (an alias, an ARN) make the same id, so `state rekey
  --add` replaces the wrapping instead of adding a second.
- **Whose wrapping.** A wrapping with no `kms`, or another service's, is `Ok(None)` with no call. So
  is one whose `kms.key` differs from `KeyService::key()`, where the service has one. Every other
  wrapping of its service is sent to the service, which names the program's key.
- **Once per run.** It keeps each data key it unwrapped, by ciphertext and context. A rotation's
  second unwrap of the same wrapping costs no call.
- **Errors.** Both `ServiceError`s become `SealError::Unavailable`, as
  `{describe()} could not be asked: …` or `{describe()} refused the wrapping {id}: …`. No message
  holds a credential, a token, a plaintext or a response body beyond the service's own error
  message, capped at 300 characters and redacted.

**A key named in a wrapping is never used to make a request.** Each request names the key the program
configured, and the service refuses a ciphertext another key made. Otherwise someone who can write the
store could replace a wrapping with one made under a key of their own that the run's credentials can
also use, and the run would accept a forged stage. `kms.key` is used to make the id, to skip a wrapping
and to tell a person which key it was. `kms.version` is for people: it says which version of a
rotated key still has wrappings.

**Why a refusal is soft.** Google and HashiCorp Vault give one answer for another key's ciphertext, a
changed one and a key replaced under the same name. Treating every refusal as tampering would stop a
stage that a passphrase could still open, on a guess. The `mac` does the job without guessing.

### What a KMS wrapping guarantees

- Opening a stage needs the service's decrypt permission on the key.
- Forging a stage needs the store's write access and the service's encrypt permission on the key.
  Grant encrypt as narrowly as decrypt.
- A stage whose only wrapper is a KMS key is unreadable once that key is deleted or disabled. The
  guide tells users to keep a passphrase or an offline state key beside it.

## Part 3: the keyring

A KMS wrapping, beside M7's two kinds:

```json
{
  "format": 2,
  "active": "d1",
  "sealing": false,
  "data_keys": [
    { "id": "d1",
      "wrappings": [
        { "wrapper": "key:3f9a1c2d4e5f6a7b", "nonce": "…", "ciphertext": "…" },
        { "wrapper": "aws-kms:9c1e4f7a2b3d5e60",
          "kms": { "key": "arn:aws:kms:eu-west-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab" },
          "ciphertext": "…" } ] } ],
  "mac": "…"
}
```

- `Wrapping` gains `kms: Option<KmsKey>` (`key`, and `version` where the service has one). Both are
  left out of the JSON when absent. `nonce` is left out when empty: a KMS wrapping has none.
- `ciphertext` is the service's ciphertext as bytes, in base64url.
- The keyring's `mac` covers a re-serialisation of its fields. With no `kms` and a non-empty `nonce`,
  a wrapping serialises as it does in 0.2.0, so **every existing keyring's `mac` still verifies and
  nothing is migrated**.
- **`format`** is 2 when any wrapping has `kms`, and 1 otherwise. It is computed on every write, so
  it returns to 1 when the last KMS wrapping is removed. This version reads up to 2.
- A 0.2.0 binary reads a format-1 keyring written by this version, and the reverse. It refuses a
  format-2 keyring with `the keyring of bank/prod is in format 2, but this version reads up to 1`.
  Without the format change it would parse the keyring, drop `kms`, and report a wrong key.
- Rows, the outputs record and the version log do not change. A log entry for the keyring still holds
  the active data key's id and its wrappers' ids.

## Part 4: opening a stage

### The runner

```rust
use gesta_iac_aws::AwsKms;

gesta_iac_cloudflare::Runner::new("bank")
    .secrets(|stage| vec![DotEnv::file(".env").optional().into()])
    .key_wrappers(|stage| vec![AwsKms::new("alias/gesta-state").into()])
    .run(program)
    .await
```

`Runner::key_wrappers` exists on `gesta_iac::Runner`, `gesta_iac_cloudflare::Runner` and `Cli`. It
builds a stage's wrappers after the secret sources are prepared. The CLI calls `prepare` on each with
a lookup into those sources.

A run opens a stage with, in order: `GESTA_STATE_KEY`, `GESTA_STATE_PASSPHRASE`, then the runner's
wrappers. Local keys come first, so a run that holds one makes no call to a service.

One function in `gesta-iac` builds that list. `cli.rs`, `dev.rs`'s `state_keys` and `admin.rs`'s
`read_state` each have a copy of it today; all three call the one function. `dev`, `directory seed`,
`backfill` and the usage and admin commands then open a KMS-sealed stage as `deploy` does. This
touches `admin.rs` and `usage.rs` in `gesta-iac-cloudflare` by a parameter each.

### Commands

| Command | With key wrappers configured |
|---|---|
| a first run on a stage with no state | seals it under the state key, the passphrase and every wrapper |
| `state seal` | the same, for a stage with rows |
| any other run | opens the stage; it never adds a wrapping on its own |
| `state rekey --add` with a `GESTA_NEW_STATE_*` variable | adds that key only, and calls no service to wrap |
| `state rekey --add` with neither | adds every wrapper; a wrapping with the same id is replaced |
| `state rekey` | replaces every wrapping with the `GESTA_NEW_STATE_*` keys and every wrapper |
| `state rekey --remove ID` | unchanged; ids are `aws-kms:…`, `gcp-kms:…`, `vault-transit:…` |
| `state rekey --rotate-data-key` | unchanged: it needs every wrapper of the active data key |
| `unlock`, `state keygen` | build no wrapper and call no service |

`state rekey` and `--add` ask for a new passphrase only when neither `GESTA_NEW_STATE_*` variable is
set and no wrapper is configured, as they do today.

So a laptop with no cloud credentials can still add a break-glass state key to a stage: its
passphrase opens the stage, and `--add` wraps under the new key alone.

Moving a stage from a state key to a KMS is: add `.key_wrappers(…)`, run `state rekey --add` (the
state key opens the stage, the KMS key is added), then `state rekey --remove key:…` once CI opens it
through the KMS.

A program that configures a wrapper the keyring does not hold yet still runs: the wrapper finds no
wrapping of its service and makes no call.

### Messages

- No key opens it:
  `AWS KMS key alias/gesta-state does not open the keyring of bank/prod, which holds key:3f9a1c2d4e5f6a7b`.
- The wrapper could not be asked:
  `no key opens the state of bank/prod (its keyring holds aws-kms:9c1e4f7a2b3d5e60): AWS KMS key alias/gesta-state could not be asked: no credentials: set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, or AWS_ROLE_ARN with an OIDC token`.
- At a terminal, when no key opens a stage whose keyring holds a passphrase, the CLI asks for the
  passphrase and tries once more. Today it asks only when no key was given at all.
- Messages show wrapper ids and the key as the program names it. The full key name is in the keyring.

## Part 5: credentials

Every credential comes from the run's secret sources: the environment, a dotenv file, a `Command`,
Infisical. A wrapper reads them in `prepare`. A source reads them from the sources before it. Nothing
reads a profile file, a login cache or a metadata server.

Each service tries, in order:

1. **A ready credential**: an access token, or AWS's access key pair. A laptop gets one from the
   vendor's CLI through a `Command` source, and a CI step can export one.
2. **The service's machine credential**, where it has one: HashiCorp Vault's AppRole, Infisical's
   universal auth.
3. **OIDC federation**: the platform's OIDC token, exchanged for a short-lived credential. Nothing
   long-lived is stored.

Each rung needs variables of its own (a role, an identity). A job that holds an OIDC
token for another purpose, such as publishing crates, chooses no rung by that alone.

**Expiry.** gesta tracks no expiry time. A credential it obtained (rungs 2 and 3) is used until the
service refuses it, then obtained again once, and the request is retried once. A ready credential the
service refuses is an error that names its variable.

**No credentials** is `Unavailable`, with the variables of every rung in the message.

### OIDC tokens

`gesta_iac::oidc` finds and gets the platform's token.

```rust
pub struct Wanted<'a> {
    /// A variable holding the token itself: `INFISICAL_JWT`.
    pub token: &'a str,
    /// A variable naming a file that holds it: `AWS_WEB_IDENTITY_TOKEN_FILE`.
    pub file: Option<&'a str>,
    /// The audience to ask GitHub Actions for. `None` asks for GitHub's default.
    pub audience: Option<String>,
}

/// Where the platform's token comes from.
pub struct Oidc { /* the token, a file's path, or GitHub's URL and bearer */ }

impl Oidc {
    /// Read the variables. It does no I/O, so a wrapper calls it from `prepare`.
    pub fn find(secrets: &dyn Fn(&str) -> Option<String>, wanted: &Wanted<'_>) -> Option<Self>;
    /// The token now: the file is read again, and GitHub is asked again, at every call.
    pub async fn token(&self, http: &Http) -> Result<String, String>;
}
```

The order is the variable, then the file, then GitHub Actions (`ACTIONS_ID_TOKEN_REQUEST_URL` and
`ACTIONS_ID_TOKEN_REQUEST_TOKEN`, with `&audience=` added to the URL). GitLab's `id_tokens`,
CircleCI and Bitbucket put the token in a variable, so the first rung covers them. Google's
credentials file names its own token source.

### Requests

`gesta_iac::http::Http` sends every request:

- 30 s per request, on the caller's tokio runtime.
- A request with no answer is retried, and so is an answer the caller calls transient (each
  service's table says which). 5 tries, 200 ms doubling to 1.6 s between them. Encrypting,
  decrypting and reading a secret change nothing in the service, so a repeat after a lost answer is
  safe.
- **It follows no redirect.** reqwest drops `Authorization` when a redirect leaves the host, but not
  `X-Vault-Token`. A 3xx is an error.
- An error shows the method, the path and the service's own message, at most 300 characters, with
  every value the run's secret sources and sign-ins gave replaced by `[redacted]`. serde's errors are
  never shown: they can quote a value.
- A value read from a service (a token, a data key, a secret) is registered for redaction as the
  sources' values are, and held in `Zeroizing` where it is a key.

## Part 6: the key services

Each section was checked against the service's reference on 2026-12-23. "Not documented" marks what
the reference leaves out; the last column of each table says what gesta does about it.

| | AWS KMS | Google Cloud KMS | HashiCorp Vault Transit |
|---|---|---|---|
| Crate | `gesta-iac-aws` | `gesta-iac-gcp` | `gesta-iac-hashicorp-vault` |
| Type | `AwsKms` | `GcpKms` | `VaultTransit` |
| Wrapper id | `aws-kms:…` | `gcp-kms:…` | `vault-transit:…` |
| The program names | a key id, key ARN, alias or alias ARN | the key's full resource name | the key's name, and its mount |
| Wrap | `Encrypt` | `:encrypt` | `encrypt/{name}` |
| Unwrap | `Decrypt` | `:decrypt` | `decrypt/{name}` |
| The context goes to | `EncryptionContext` | `additionalAuthenticatedData` | `associated_data` |
| `kms.key` | the key's ARN | the key's resource name | `{namespace/}{mount}/{name}` |
| `kms.version` | none | the version number | the version number |
| Other keys' wrappings | asked; KMS answers `IncorrectKeyException` | skipped by name | asked; Vault refuses |
| To open a stage | `kms:Decrypt` | `cloudkms.cryptoKeyVersions.useToDecrypt` | `update` on `{mount}/decrypt/{name}` |
| To seal or rekey, also | `kms:Encrypt` | `…useToEncrypt` | `update` on `{mount}/encrypt/{name}` |

### AWS KMS

```rust
AwsKms::new("alias/gesta-state")   // or a key id, a key ARN, an alias ARN
    .region("eu-west-1")           // else the ARN's region, AWS_REGION, AWS_DEFAULT_REGION
```

- **Requests.** `POST https://kms.{region}.amazonaws.com/`, `Content-Type: application/x-amz-json-1.1`,
  `X-Amz-Target: TrentService.Encrypt` or `TrentService.Decrypt`, signed with Signature Version 4
  for service `kms`.
- **Wrap** sends `KeyId` (as the program names it), `Plaintext` and
  `EncryptionContext: {"gesta:stack": …, "gesta:stage": …}`. The answer's `KeyId` is the key's ARN.
- **Unwrap** sends `CiphertextBlob`, the same `EncryptionContext` and `KeyId` as the program names it,
  never the keyring's. KMS then refuses another key's ciphertext with `IncorrectKeyException`.
- **The encryption context** lets a key policy or an IAM policy limit a role to one stage, with the
  conditions `kms:EncryptionContext:gesta:stack` and `kms:EncryptionContext:gesta:stage`. It appears
  in CloudTrail, and holds nothing secret.
- **Asymmetric keys.** No `EncryptionAlgorithm` is sent, so KMS uses `SYMMETRIC_DEFAULT`, which an RSA
  key does not have. KMS refuses the wrap.

| KMS answers (by error type, never by status) | gesta |
|---|---|
| `IncorrectKeyException` | `Ok(None)` |
| `InvalidCiphertextException` (a changed blob, or another context) | `Refused` |
| `ExpiredTokenException`, `UnrecognizedClientException`, `InvalidClientTokenId`, `InvalidSignatureException` | new credentials once, or an error naming the variables |
| any 5xx, `ThrottlingException`, `RequestTimeoutException` | retried |
| anything else: `AccessDeniedException`, `NotFoundException`, `DisabledException`, `KMSInvalidStateException`, `InvalidKeyUsageException`, … | `Unavailable`, with the type and KMS's message |

The type is the `__type` field after any `#`, else the `X-Amzn-Errortype` header before any `:`. KMS
answers throttling and a missing key with 400, so a status tells nothing.

Not documented: what KMS answers for a ciphertext from another region. A wrapping whose `kms.key` is
an ARN in another region is `Ok(None)` with no call, unless it is a multi-Region key (`key/mrk-`).

**Credentials.**

| Rung | Variables |
|---|---|
| 1 | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` when the keys are temporary |
| 3 | `AWS_ROLE_ARN`, and an OIDC token: `AWS_WEB_IDENTITY_TOKEN`†, else the file `AWS_WEB_IDENTITY_TOKEN_FILE` names, else GitHub Actions' with audience `sts.amazonaws.com`. `AWS_ROLE_SESSION_NAME`, else `gesta` |
| Settings | `AWS_REGION`, else `AWS_DEFAULT_REGION`. `AWS_ENDPOINT_URL_KMS`, `AWS_ENDPOINT_URL_SECRETS_MANAGER`, `AWS_ENDPOINT_URL_STS`, else `AWS_ENDPOINT_URL` |

† marks a name of gesta's own, here and below. The others are the vendor's.

- Rung 3 is `AssumeRoleWithWebIdentity`: an unsigned, form-encoded `POST` to
  `https://sts.{region}.amazonaws.com/`. Its answer is XML. gesta reads the four elements of
  `Credentials` with a small reader of its own and ignores the rest.
- **Signature Version 4** is written here, on `hmac` and `sha2`, which the workspace already has. It
  signs `content-type`, `host`, `x-amz-date`, `x-amz-target` and, with temporary keys,
  `x-amz-security-token`. It is tested against AWS's published test suite.
- A laptop signed in with SSO exports the first rung's variables before a run:
  `eval "$(aws configure export-credentials --format env)"`.

**The fake** verifies every signature, the target header and the content type. It keeps keys by id,
ARN and alias, refuses another key's blob, a changed blob and another context as KMS does, refuses an
RSA key without an algorithm, and answers by type with KMS's statuses. Its STS checks the role, the
token and the form encoding, and can expire a session.

### Google Cloud KMS

```rust
GcpKms::new("projects/acme/locations/europe-west1/keyRings/gesta/cryptoKeys/state")
```

- **Requests.** `POST https://cloudkms.googleapis.com/v1/{name}:encrypt` and `:decrypt`, with
  `Authorization: Bearer`. The global host serves every location. `.endpoint(url)` names a regional
  one.
- **Wrap** sends `plaintext` and `additionalAuthenticatedData` (the context). The answer's `name` is
  the key version that encrypted; gesta records the key and the version apart.
- **Unwrap** sends `ciphertext` and the same `additionalAuthenticatedData` to the program's key.
  Google picks the version.
- **The name must be a key's**, in full. A name with `/cryptoKeyVersions/` is refused when it is
  used, before any request: `:decrypt` takes a key only.
- **Asymmetric keys.** `:encrypt` needs a key whose purpose is `ENCRYPT_DECRYPT`. Google refuses any
  other.
- **The CRC32C fields are not sent.** The adapter unwraps every wrapping it makes before the keyring
  is written, which catches a damaged request and a damaged answer.

| Google answers | gesta |
|---|---|
| 400 to `:decrypt` | `Refused`, with the status name and message |
| 400 to `:encrypt` (`FAILED_PRECONDITION` for a disabled version, …) | `Unavailable` |
| 401 `UNAUTHENTICATED` | a new token once, or an error naming the variable |
| 403 `PERMISSION_DENIED`, 404 `NOT_FOUND` | `Unavailable` |
| 429 `RESOURCE_EXHAUSTED`, 500, 503 `UNAVAILABLE`, 504 `DEADLINE_EXCEEDED` | retried |

Not documented: the status for another key's ciphertext, a changed one or a different context. Other
sources report 400 `INVALID_ARGUMENT` for all three. gesta sends only its own key's wrappings, and
treats every 400 to `:decrypt` alike.

**Credentials.**

| Rung | Variables |
|---|---|
| 1 | `GOOGLE_OAUTH_ACCESS_TOKEN`: Google's libraries read no such variable; this is the name Terraform's provider reads |
| 2, 3 | `GOOGLE_APPLICATION_CREDENTIALS`, the path of a credentials file of type `authorized_user` or `external_account` |

- `authorized_user` is what `gcloud auth application-default login` writes. gesta posts its refresh
  token to `https://oauth2.googleapis.com/token`, and sends `quota_project_id` as
  `X-Goog-User-Project` when the file has one.
- `external_account` is workload identity federation. The file names where the OIDC token is: a
  `file` or a `url` (`google-github-actions/auth` writes one that asks GitHub). gesta exchanges it at
  the file's `token_url`, then calls `service_account_impersonation_url` when the file has one.
  Direct access, without impersonation, works for Cloud KMS.
- **The file's hosts are checked**, as Google advises for a file from elsewhere: `token_url` on
  `sts.googleapis.com` or `sts.{location}.rep.googleapis.com`, and the impersonation URL on
  `iamcredentials.googleapis.com`. Anything else is refused before the OIDC token is sent.
- A laptop without the file uses `Command::new("gcloud", ["auth", "print-access-token"])
  .keys(["GOOGLE_OAUTH_ACCESS_TOKEN"])`.

**The fake** checks the bearer token, the key's name and purpose, and that `:decrypt` names a key and
not a version. It refuses another key's ciphertext, a changed one and another
`additionalAuthenticatedData` with 400, answers in Google's error body, and can expire a token. Its
STS and `generateAccessToken` check the audience, the token types and the federated token.

### HashiCorp Vault Transit

```rust
VaultTransit::new("gesta-state")   // at mount `transit`
    .mount("kms")
    .auth_mount("ci")              // where AppRole or JWT is mounted, when not `approle` or `jwt`
```

- **Requests.** `POST {VAULT_ADDR}/v1/{mount}/encrypt/{name}` and `…/decrypt/{name}`, with
  `X-Vault-Token`, and `X-Vault-Namespace` when `VAULT_NAMESPACE` is set.
- **Wrap** sends `plaintext` and `associated_data` (the context), both base64. The answer's
  `ciphertext` is `vault:v{n}:…`, stored as its bytes.
- **Unwrap** sends `ciphertext` and the same `associated_data` to the program's key. Vault takes the
  version from the ciphertext.
- **Asymmetric keys.** Vault refuses `associated_data` for a key that is not an AEAD cipher, with 400.
  So an RSA key is refused, and so is an Enterprise AES-CBC key. A derived key is refused too: it
  needs a `context` gesta does not send.
- **A missing key.** With `update` on the encrypt path, a missing key is 403. With `create` as well,
  Vault **makes** the key. The guide grants `update` only.
- **OpenBao** has the same paths, headers and ciphertext prefix. Each variable is also read with the
  `BAO_` prefix.

| Vault answers | gesta |
|---|---|
| 400 to `decrypt` | `Refused`, with Vault's first error |
| 400 to `encrypt` | `Unavailable` |
| 403 | a new token once if gesta signed in for it, then `Unavailable`; for a given token, an error naming `VAULT_TOKEN` |
| 404 | `Unavailable` |
| 412, 429, and 5xx but 501 | retried |

Not documented: every error text. Vault's source answers a changed ciphertext, another key's and
another `associated_data` with the same 400. gesta matches no text: for a revoked token, Vault adds
`invalid token` to its 403, and OpenBao says only `permission denied`.

`kms.key` holds no address: one Vault is reached by several. Two Vaults' keys with one namespace,
mount and name therefore share a wrapper id, and `rekey --add` for the second replaces the first's
wrapping.

**Credentials.**

| Rung | Variables |
|---|---|
| 1 | `VAULT_TOKEN` |
| 2 | `VAULT_ROLE_ID`†, `VAULT_SECRET_ID`† (AppRole) |
| 3 | `VAULT_ROLE`†, and an OIDC token: `VAULT_JWT`†, else the file `VAULT_JWT_FILE`† names, else GitHub Actions', with the audience in `VAULT_JWT_AUDIENCE`† when that is set (JWT auth) |
| Settings | `VAULT_ADDR` (required: no default), `VAULT_NAMESPACE`, `VAULT_CACERT` |

- AppRole and JWT log in at `POST /v1/auth/{mount}/login`. The token is not renewed: a run is short.
- `VAULT_CACERT` adds a certificate authority. `VAULT_SKIP_VERIFY` is not read: gesta never turns
  certificate checks off.
- Paths are built canonical. Vault 2.0 refuses `//`.

**The fake** keeps mounts and keys by kind and version, checks the token and namespace headers,
refuses `associated_data` for an RSA key, a changed ciphertext, another `associated_data` and a
version above the key's latest, and answers in Vault's error body. Its AppRole and JWT logins check
the mount, the role and the token, and it can revoke a token.

## Part 7: the secret sources

Both download in `prepare`, find their credentials as their wrapper does, and hold what they read
for the run. Neither writes. An error names the secret or the path and never shows a value.

### AWS Secrets Manager

```rust
AwsSecretsManager::new("bank/prod")                           // a JSON object: each member is a key
AwsSecretsManager::plain("CLOUDFLARE_API_TOKEN", "bank/cf")   // the whole string is one key's value
    .region("eu-west-1")
```

- **One request per source**: `secretsmanager.GetSecretValue` for the `AWSCURRENT` version, signed for
  service `secretsmanager`. `BatchGetSecretValue` is not used: it needs a second permission.
- **A JSON object** is what the console stores. A string member is a value as it is. A number or a
  boolean is its JSON text. An object, an array or `null` is not a key the source holds.
- A secret that is not a JSON object is an error that says to use `plain`. A binary secret is an
  error.
- Errors go by type, as KMS's do. Secrets Manager answers `AccessDeniedException` with 400.
  `ResourceNotFoundException` and a secret marked for deletion are errors: a source that is listed
  must exist.
- It needs `secretsmanager:GetSecretValue`, and `kms:Decrypt` when the secret has a key of its own.

### HashiCorp Vault KV

```rust
VaultKv::new("secret", "bank/prod")   // KV version 2
    .v1()                             // KV version 1
```

- **Version 2** reads `GET /v1/{mount}/data/{path}`; the keys are `data.data`. **Version 1** reads
  `GET /v1/{mount}/{path}`; the keys are `data`.
- The version is not detected. Vault's endpoint for it carries no compatibility promise, and a wrong
  guess reads the wrong path. A 404 says which version was tried and names `.v1()`.
- Values follow the same rule as a JSON object's above.
- A deleted or destroyed latest version (404 with metadata) is an error that says so.
- It needs `read` on `{mount}/data/{path}`, or on `{mount}/{path}` for version 1.

## Part 8: Infisical's OIDC login

`gesta-infisical` signs in as a machine identity with the platform's OIDC token. Checked against
Infisical's API reference on 2026-12-23.

| Rung | Variables |
|---|---|
| 1 | `INFISICAL_TOKEN`, as today |
| 2 | `INFISICAL_CLIENT_ID`, `INFISICAL_CLIENT_SECRET` (universal auth), as today |
| 3 | `INFISICAL_MACHINE_IDENTITY_ID`, and an OIDC token: `INFISICAL_JWT`, else GitHub Actions', with the audience in `INFISICAL_OIDC_AUDIENCE`† when that is set |

- The first two names of rung 3 are the ones Infisical's CLI reads. A run that sets today's
  variables behaves as it does today.
- **The login** is `POST /api/v1/auth/oidc-auth/login` with `{"identityId", "jwt"}`. The answer's
  `accessToken` is used as universal auth's is.
- **A refused token.** Infisical's docs give 401 for an expired access token. Its server answers 403
  with `"error": "TokenError"`. Both now mean "sign in again, once". Today only 401 does.
- **A rejected login** (an unknown identity, a subject, audience or claim that does not match) is an
  error that shows Infisical's message and neither token.
- `GET /api/v4/secrets` and `GET /api/v1/projects/slug/{slug}` are still the current routes. Nothing
  else in the source changes.
- `INFISICAL_DOMAIN`, which the CLI now prefers, is read when `INFISICAL_API_URL` is not set.

GitHub gives repositories created, renamed or transferred after 2026-07-15 a subject with ids in it
(`repo:OWNER@ID/REPO@ID:…`). The guides say so: an identity or a role bound to the older form refuses
them.

## Compatibility

Twelve public crates are at 0.2.0. This is what changes for them.

| Change | Crate | Breaks |
|---|---|---|
| `KeyWrapper::wrap` and `unwrap` are async and take `&Context` | `gesta-iac` | implementors of `KeyWrapper` |
| `OpenKeyring::create`, `open`, `add`, `replace`, `rotate` are async | `gesta-iac` | direct callers |
| `Wrapping` gains `kms` and is `#[non_exhaustive]`; `SealError` gains `Unavailable` and is `#[non_exhaustive]` | `gesta-iac` | struct literals of `Wrapping`; exhaustive matches on `SealError` |
| `KeyWrapper::prepare`, `KeyService`, `Kms`, `Context`, `http`, `oidc`, `Runner::key_wrappers`, `Cli::key_wrappers` | `gesta-iac`, `gesta-iac-cloudflare` | nothing: additions |
| OIDC login; `INFISICAL_DOMAIN`; 403 `TokenError` signs in again | `gesta-infisical` | nothing: additions |
| `gesta-iac-aws`, `gesta-iac-gcp`, `gesta-iac-hashicorp-vault` | new | nothing |

- By the repository's rule, an incompatible API change before 1.0 bumps the minor: **0.3.0**, for every
  public crate, since they share one version.
- **Stored data.** A stage sealed by 0.2.0 or earlier opens unchanged, and its keyring is not rewritten. A
  keyring is format 2 only once a KMS wrapping is added, which a user asks for. 0.2.0 refuses a
  format-2 keyring cleanly.
- **Engine users.** `Engine::with_state_key`, `Session::add_keys`, `rekey`, `remove_key` and
  `rotate_data_key` keep their signatures. A program that passes a `StateKey` or a `Passphrase`
  compiles unchanged. `with_state_key` already takes any `KeyWrapper`, so it takes a `Kms`.
- No migration step. No change to the Worker toolchain or the minimum Rust version.
- **Releasing.** This pull request leaves the version alone: release-plz's pull request sets it.
  Before that one merges, a crates.io owner publishes a placeholder below 0.3.0 for each of the three
  new crates by hand, and adds each one's Trusted Publisher. The release job checks every crate's
  owner and fails without them.

**For M25.** A saved plan sealed under the stage's data key opens later with any wrapper, a KMS
included, at the cost of one decrypt. M25 can rely on `Session::keyring`, `Sealer` and the async
`OpenKeyring::open`. This milestone adds no plan format.

## Deferred: Azure Key Vault

Decided in review on 2026-12-23. PLAN.md's entry loses it, and its "Waiting" list gains it. Nothing in
M26 blocks it: `kms.version` is in the keyring now so that it needs no format change, and it would
live in `gesta-iac-azure`.

What the reference check found, for whoever picks it up:

- **A Standard vault holds only RSA and EC keys.** Wrapping under an RSA key is a public-key
  operation, so anyone with the public key could make a wrapping a run would accept. An RSA wrapping
  must also be signed with the key (`sign`, then `verify` before `unwrapkey`), which needs the Key
  Vault Crypto User role. A Premium vault and a Managed HSM also hold AES keys (`oct-HSM`, `A256KW`),
  which need no signature and only the Crypto Service Encryption User role.
- The reference requires a key version in every wrap, unwrap, sign and verify URL. The only published
  `api-version` is `2025-07-01`.
- Not documented: the answers for a disabled key, a changed ciphertext and a missing permission; the
  token scope for a Managed HSM and for the other clouds.

## Not in M26

- **Azure Key Vault**, above.
- **AWS**: profile and SSO files, `credential_process`, the instance and container metadata
  endpoints, assuming a role from access keys, `BatchGetSecretValue`, binary secrets.
- **Google**: service account key files (they need an RS256 signer, and Google now disables them by
  default), the metadata server, the well-known credentials file when
  `GOOGLE_APPLICATION_CREDENTIALS` is not set, the `executable`, AWS and certificate sources of a
  federation file, and Secret Manager.
- **HashiCorp Vault**: client certificates, token renewal, Kubernetes auth as a method of its own
  (its login has the JWT login's shape, so `.auth_mount("kubernetes")` may serve; untested).
- Resources of AWS, Google Cloud or HashiCorp Vault. The three crates hold a key service and a secret
  source, and no `Provider`.
- Secret versions other than the current one, and writing a secret to any of these services.
- The runtime's vault. Its root key still comes from a secret binding. A KMS for it is a different
  design: a Worker has no deploy-time credentials.
- Re-wrapping when a service rotates its key. Old wrappings keep opening while the service keeps old
  versions. `state rekey --add` wraps under the newest one.

## Verification

**Offline.** The whole of the offline rung, plus:

- **The 0.2.0 fixture.** A keyring, a sealed row and a sealed outputs record, written by 0.2.0's code
  before `seal.rs` changes, with a fixed test key and a test passphrase, checked in under
  `crates/gesta-iac/tests/fixtures/`. They open with the key and with the passphrase. The keyring
  re-serialises to the same bytes. Its format stays 1 after `rekey --add` of a state key.
- **The adapter**, against an in-memory `KeyService`:
  - a round trip; the id is the same for two names of one key;
  - `Unauthentic`: a wrapping moved to another stage or to another data key, and a plaintext of the
    wrong length;
  - a changed ciphertext: with no other key, no key opens the stage and the message says what the
    service answered; with a state key, the `mac` refuses the keyring;
  - a changed `kms.key` or `kms.version` fails the `mac`;
  - another key's wrapping is `Ok(None)`, with no call where the service has `key()`;
  - a keyring edited to name a second key the caller can also use is not decrypted under it;
  - a wrapping that cannot be unwrapped fails the command, and nothing is written;
  - format 2 with a KMS wrapping, 1 again once it is removed;
  - an unavailable service does not stop a stage a state key opens, in either order of wrappings;
    it refuses a rotation and a first seal.
- **The engine over a KMS wrapper.** `tests/sealed.rs`'s crash suites (sealing, rotation, `rekey`)
  run with a fake service among the wrappers. Each service call is failed before and after it takes
  effect. Every run converges, and no keyring is ever written with a wrapping missing.
- **The CLI.** `key_wrappers` on a new stage, `state seal`, `rekey --add` with and without a new
  key, `rekey`, `--remove` and `--rotate-data-key`; the messages above; the passphrase asked for
  after a KMS could not be asked; `unlock` and `state keygen` calling no service. `dev` and the admin
  commands open a KMS-sealed stage, and a stack reference reads one.
- **Each service, against a fake server on localhost** that enforces the real API's rules (listed
  with each service above). For every wrapper and source:
  - **wrong keys**: another key, a missing key, a disabled key, a key of the wrong kind;
  - **lost answers**: every request failed before it takes effect and after (the answer dropped);
    the retry recovers within the run, and a service that stays down is `Unavailable`;
  - **expired credentials**: a ready credential that expired is an error naming the variable; an
    obtained one is obtained again once; a second refusal is an error;
  - **every rung** of the service's credentials, and their order when two are set;
  - **no leaks**: no error, `Debug` output or log line holds a credential, a token, a data key or a
    secret's value. Each test plants known values and searches for them.
- **Signature Version 4** against AWS's published test suite (Apache-2.0), the cases with a session
  token and a form body included.
- **OIDC token finding**: the variable, the file, GitHub Actions with and without an audience, and
  nothing found.
- **Mutation checks**, each caught by a named test, every file restored with a fresh mtime:

  | Mutation | Where |
  |---|---|
  | the adapter's hash of the context not checked | `gesta-iac` |
  | a request naming the keyring's key instead of the program's | each service |
  | `Unavailable` stopping the search | `gesta-iac` |
  | the `mac` leaving `kms` out | `gesta-iac` |
  | the format left at 1 with a KMS wrapping present | `gesta-iac` |
  | a wrapping kept without unwrapping it first | `gesta-iac` |
  | a keyring written before every wrap succeeded | `gesta-iac` |
  | a local state key no longer tried before the services | `gesta-iac` |
  | Signature Version 4 without the session token | `gesta-iac-aws` |
  | a Google credentials file's hosts not checked | `gesta-iac-gcp` |
  | `associated_data` not sent | `gesta-iac-hashicorp-vault` |
  | retries removed | each crate |
  | no second sign-in after a refused token | each crate |
  | a credential shown in an error | each crate |
  | Infisical's 403 `TokenError` not signing in again | `gesta-infisical` |

**Independent checks, in Docker.** A fake built from the same reading of the docs as its client can
share the client's mistake. Two services have a stand-in that someone else wrote:

- **HashiCorp Vault's own dev server** (`hashicorp/vault`), on a port between 8820 and 8829: Transit
  wrap and unwrap, another key, a changed ciphertext, an RSA key refused, a KV version 2 and a version
  1 read, token and AppRole sign-in, a revoked token. This is the real service.
- **An AWS emulator** (`motoserver/moto`): KMS wrap and unwrap, another encryption context refused,
  and a Secrets Manager read. It checks the wire shape only. It verifies no signature, which the
  test suite above covers, and it answers another key's ciphertext with `AccessDeniedException`
  where KMS documents `IncorrectKeyException`, so that case rests on the fake.

Both are `#[ignore]` tests that take an address from the environment, and both run as part of this
milestone. Google has no stand-in. Its wrapper rests on its reference and on the fake until its live
test runs.

**Live, when test keys exist.** One `#[ignore]` test per cloud service, in its crate, configured from
the environment and never printing a value. No test key exists yet. The offline and Docker checks
come first; then each live test runs once its key is made:

| Test | It needs | It checks |
|---|---|---|
| `gesta-iac-aws` | a symmetric KMS key, a second one, a Secrets Manager secret holding a JSON object, and the first rung's variables | wrap and unwrap; another key answers `IncorrectKeyException`; another context is refused; the secret's keys are found |
| `gesta-iac-gcp` | a symmetric key, a second one, and `GOOGLE_OAUTH_ACCESS_TOKEN` | wrap and unwrap; what Google answers for another key, a changed ciphertext and another context |
| `gesta-infisical` | an identity with OIDC auth and a token from its issuer | the login; it runs only from a CI job, so the record may say "not run" |

The variables are set in a shell, never pasted into a chat. Each test's doc comment lists them. The
record says which tests ran and what Google answered, and the key services page is corrected to
match. Everything a live test made by hand is deleted afterwards.

**Not needed.** `wrangler dev` and the Cloudflare account: no runtime or provider behaviour changes.

## Risks

- **Google is built from its reference alone** until its live test runs. What it answers for a
  changed ciphertext, a disabled key and a missing permission is not documented. The design does not
  depend on those answers: every refusal is soft, and the `mac` decides. A wrong guess costs a less
  exact message, not a forged or a lost stage.
- **A stage whose only wrapper is a KMS key** is lost with that key. The guide says to keep a
  passphrase or a state key beside it, and `state seal` prints a line saying so when a stage has only
  KMS wrappings.
- **HashiCorp Vault makes a missing key** when the token may `create` on the encrypt path. gesta
  cannot turn that off per request. The guide's policy grants `update` only.
- **Two HashiCorp Vaults with one key path** share a wrapper id.
- **Three crate names are permanent** on crates.io.

## To verify while building

- That `Wrapping` with `nonce` skipped when empty and `kms` skipped when absent re-serialises a 0.2.0
  keyring to the same bytes, field order included.
- That `cargo package` drops the path-only `fake-http` dev-dependency, and that
  `scripts/release.py` and `scripts/rehearse.py` pass with fifteen crates.
- Whether `ci.yml` names crates anywhere that three more must join.
- reqwest 0.13's way to add `VAULT_CACERT`'s authority beside the platform's.
- Whether HashiCorp Vault's dev server refuses `associated_data` for an RSA key as its source says,
  and what a token with `update` only gets for a missing key.
- Whether OpenBao's dev server passes the same tests. The guide names OpenBao only if it does.
- Whether a JWT login can be tested against the dev server without a new dependency to sign the
  token. If not, it is tested against the fake only.

## Docs

Updated in the same commits as the code:

- rustdoc for everything in the compatibility table, and each new crate's front page;
- `infrastructure/encrypted-state.mdx`: key services, the format-2 keyring, what a KMS wrapping
  guarantees, moving a stage to a KMS, keeping a second key, "In a library", and the "How it works"
  table;
- `infrastructure/secrets.mdx`: the HashiCorp Vault and AWS Secrets Manager sources, Infisical's OIDC
  login, and credentials from OIDC;
- a new page, `infrastructure/key-services.mdx`: each service's crate, key, permissions, credentials
  and variables, a policy that limits a role to one stage, and writing a `KeyService`;
- `reference/cli.mdx`, regenerated from `USAGE`; `reference/limits.mdx` (timeouts, retries, sizes);
  `reference/api.mdx` and `website/scripts/build-api.mjs` (fourteen crates); `start/install.mdx`;
- snippets compiled in `website/snippets/tests/infrastructure.rs`, with the three crates as
  dev-dependencies of `gesta-docs`;
- AGENTS.md: the glossary (key service; sealed state's key-encryption keys), the repository map
  (three crates and `fake-http`) and the dependency line; README's status line; `release-plz.toml`;
  the pull request rules, for a new crate's first publication;
- PLAN.md: M26's entry without Azure Key Vault, which joins "Waiting"; the entry moved to "Milestones
  done" when the milestone closes;
- `docs/milestones/m26-secrets-and-key-wrappers.md`.

In prose, HashiCorp's product is "HashiCorp Vault" on first use on a page. The glossary's **vault** is
the runtime's root key holder.

## Build order

On branch `m26-secrets-and-key-wrappers`, each step passing the offline rung as it lands:

1. The 0.2.0 fixture, written before anything in `seal.rs` changes.
2. Async `KeyWrapper`, `Context`, `Unavailable`, the keyring format, `KeyService` and `Kms` with the
   in-memory service, and the engine's suites over it.
3. `key_wrappers`, the one function that builds a stage's keys, the commands and their messages.
4. `gesta_iac::http`, `gesta_iac::oidc` and the `fake-http` harness.
5. The crates, which do not depend on each other: `gesta-iac-hashicorp-vault` first, since its real server
   runs in Docker and proves the pattern; then `gesta-iac-aws`; then `gesta-iac-gcp`.
6. Infisical's OIDC login.
7. The fault sweeps, the mutation checks, the Docker checks, the docs and the record.
8. The live tests, once their keys exist. The pull request can be reviewed before them.

`origin/main` is merged in before review. `docs/PLAN.md`, `AGENTS.md`, `README.md` and `Cargo.lock`
get small edits, and generated regions are regenerated.

## Decided in review, 2026-12-23

| Question | Answer |
|---|---|
| `KeyWrapper` | Async. |
| One crate or several | A crate per provider, named `gesta-iac-<provider>`. |
| HashiCorp Vault's crate | `gesta-iac-hashicorp-vault`: the company has other products, and one `hashicorp` crate for all of them is not wanted. |
| Shared HTTP code | In `gesta-iac`, on reqwest. |
| `admin.rs`, `usage.rs` and `remote.rs` in `gesta-iac-cloudflare` | A parameter each, so those commands open a KMS-sealed stage. `remote.rs` needed none. |
| Azure Key Vault | Deferred. |
| Live tests | No test key exists yet. They are made when the offline work is ready to test. |
