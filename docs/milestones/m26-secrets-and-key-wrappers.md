# M26: Secrets and key wrappers

Done 2026-12-23. Design: `docs/superpowers/specs/2026-12-23-m26-secrets-and-key-wrappers-design.md`
(approved 2026-12-23).

*Why.* Sealed state opened only with a state key or a passphrase (M7): a secret that every machine
that deploys had to hold. Some secret managers were reached only through the command source.

What shipped:

- **Key services.** `Runner::key_wrappers` configures keys that a service holds. They seal a new
  stage beside `GESTA_STATE_KEY` and `GESTA_STATE_PASSPHRASE`, and open one when those do not. `dev`
  and the admin commands open such a stage too, and so does a stack reference.
- **`KeyService` and `Kms`** (`gesta_iac::kms`). A service encrypts and decrypts 64 bytes under one key.
  `Kms` makes a `KeyWrapper` of it and holds every rule of trust, so services cannot differ on them.
- **Three crates**, one per provider:
  - `gesta-iac-aws`: `AwsKms`, `AwsSecretsManager`;
  - `gesta-iac-gcp`: `GcpKms`;
  - `gesta-iac-hashicorp-vault`: `VaultTransit`, `VaultKv`.
- **OIDC sign-in** for all three and for Infisical, from a variable, a file or GitHub Actions
  (`gesta_iac::oidc`). No long-lived secret is stored.
- **`gesta_iac::http`**: a client with a timeout, 5 tries, no redirects, and errors that hide every
  secret the run has seen. `gesta-infisical` moved onto it.
- **`fake-http`**, a private crate: the localhost server that the fakes run on. It can lose an answer
  before or after it takes effect.

## Compatibility

- **API.** `KeyWrapper::wrap` and `unwrap` are async and take a `Context`, and so are the methods of
  `OpenKeyring` that call them. `SealError` and `Wrapping` are `#[non_exhaustive]`. A program that
  passes a `StateKey` or a `Passphrase` compiles unchanged. The next release is 0.3.0.
- **Stored state.** A stage sealed by 0.2.0 opens unchanged, and its keyring's bytes stay the same. A
  keyring is in format 2 only while a key service wraps it, and 0.2.0 refuses that format cleanly.

## Results

- **Offline.** The workspace's tests pass: 1,309, with 92 ignored. 313 of them are the engine's, the
  three new crates' and Infisical's. clippy is clean, native and wasm, and the site builds.
- **Release rehearsal.** All 15 public crates package, `fake-http` is in no manifest, and the external
  project builds against the packages.
- **The 0.2.0 fixture.** A keyring, a row and an outputs record that 0.2.0's code wrote are checked in.
  They open with the key and with the passphrase, and the keyring serializes to the same bytes.
- **Each crate against its fake**: wrong keys, changed wrappings, wrappings moved between stages,
  a lost answer at every request, an outage, throttling, expired and refused credentials, and
  every credential hidden from output. The fakes check what they are sent. AWS's verifies every
  signature with code of its own, and the signer passes AWS's published vectors.
- **Real servers in Docker**: HashiCorp Vault 2.2.3 and OpenBao 2.7.4 (Transit, KV, AppRole and
  JWT), and the moto emulator for AWS (static keys and an assumed role). All passed.
- **Not run: the live tests** against AWS, Google Cloud and Infisical. No test key exists yet.
- The Cloudflare account was not used.

**Mutation checks.** 40 mechanisms were broken one at a time. A named test caught each.

| Crate | Broken | Caught by, among others |
|---|---|---|
| `gesta-iac` | the wrapping's own binding not checked | `a_wrapping_moved_to_another_stage_or_data_key_is_refused_whatever_the_service_binds` |
| | a key remembered whatever its stage | the same |
| | a wrapping kept without unwrapping it | `a_key_that_wraps_but_cannot_unwrap_is_refused` |
| | an unavailable service stops the search | `a_service_that_is_down_does_not_keep_other_keys_out` |
| | the `mac` leaves `kms` out | `every_part_of_a_service_s_wrapping_is_under_the_mac` |
| | format left at 1 | `a_keyring_is_format_2_only_while_a_service_wraps_it` |
| | the keyring written though a wrap failed | `a_change_of_keys_that_fails_part_way_changes_nothing` |
| | services tried before local keys | `a_named_key_is_added_without_the_service` |
| | redirects followed | `a_redirect_is_not_followed` |
| | a lost answer, or a transient one, not retried | `a_lost_answer_is_asked_for_again`, `a_transient_answer_is_asked_for_again_and_any_other_is_returned` |
| | no second sign-in | `a_credential_is_kept_until_it_is_refused_and_replaced_once` |
| | a message cut before its secrets are hidden | `errors_are_short_and_hold_no_secret` |
| | the OIDC token not hidden | `the_token_comes_from_the_variable_then_the_file_then_github` |
| each service | the keyring's key asked, or another key's wrapping | `another_key_a_changed_wrapping_and_another_stage_are_refused` (Vault), `another_key_s_wrapping_is_passed_over_even_when_it_may_be_used` (AWS), `another_key_s_wrapping_is_passed_over_without_a_request` (Google) |
| | the stage not sent as authenticated data | `a_transit_key_seals_and_opens_a_stage`, `a_kms_key_seals_and_opens_a_stage_by_any_of_its_names`, `a_changed_wrapping_and_another_stage_are_refused` |
| | busy answers not retried | `a_sealed_or_busy_vault_is_asked_again_and_an_outage_is_not_a_wrong_key`, `throttling_and_faults_are_retried_by_type_and_an_outage_is_not_a_wrong_key`, `a_busy_service_is_asked_again_and_an_outage_is_not_a_wrong_key` |
| | no second sign-in | `an_expired_token_is_replaced_once`, `an_expired_session_is_replaced_once` |
| | a sign-in's secret not hidden | `credentials_are_hidden_from_output_and_settings_are_not` |
| AWS | the session token not signed | `get_vanilla_with_session_token` |
| | another region's key asked; the region not checked | `a_key_in_another_region_is_passed_over_without_a_request`, `what_is_missing_is_named_and_nothing_is_sent` |
| Google | the credentials file's hosts not checked (2) | `a_file_cannot_send_a_token_to_another_host` |
| | a key version's name accepted | `a_name_that_is_not_a_key_s_is_refused_before_any_request` |
| HashiCorp Vault | a bad `VAULT_CACERT` ignored | `certificates_are_always_checked` |
| Infisical | a 403 `TokenError` does not sign in again; any 403 does | `an_identity_logs_in_with_the_platform_s_token_and_again_once`, `a_token_without_permission_does_not_log_in_again` |
| | the token not hidden | `a_refused_token_is_an_error_that_shows_no_credentials` |

## Decisions and deviations

- **`KeyWrapper` became async** (chosen with the user), over a blocking HTTP client and over a step
  that unseals a per-stage key before the engine runs.
- **A crate per provider** (the user's), over one crate with features. HashiCorp Vault's carries the
  company's name in full, since it has other products.
- **Azure Key Vault was deferred** (with the user). Its standard vaults hold only asymmetric keys, so
  anyone with the public key could wrap a data key of their own. The spec keeps the research.
- **reqwest moved into `gesta-iac`** (with the user), so a provider crate writes no client of its own.
- **A service's refusal is not proof of tampering.** Google and HashiCorp Vault give one answer for
  another key's ciphertext and a changed one. The run goes on to its next key, and the keyring's
  `mac` catches a change once any key opens it.
- **A key service adds no wrapping on its own.** A run that opens a stage never changes its keyring.
  `state rekey --add` does.
- **Google's key name is checked when it is used**, not when the program is built as the spec said: a
  constructor that cannot fail reports nothing.

## Findings

- **OpenBao words a revoked token differently.** It answers 403 `permission denied`, the same as for a
  missing permission. HashiCorp Vault adds `invalid token`. The first version signed in again on that
  text, and so never did on OpenBao. A token the run signed in for is now replaced once on any 403.
- **HashiCorp Vault makes a missing key** when a token may `create` on the encrypt path. With
  `update` alone it refuses. The guide grants `update`.
- **Vault's error messages hold newlines and tabs.** Errors flatten them to one line.
- **An address can hold a password.** `VAULT_ADDR`, `AWS_ENDPOINT_URL` and `INFISICAL_API_URL` may be
  `user:password@host`. An error for one that did not parse quoted it whole. Errors now name the
  variable, and such an address stays hidden (`a_password_in_an_address_is_never_shown`).
- **KMS says nothing with its status codes**: throttling and a missing key are both 400. The client
  goes by the error's type.

## Known limits

- The live tests have not run, so what the fakes assume of AWS, Google Cloud and Infisical rests on
  their references, and for AWS on moto.
- Google does not document how it refuses another key's ciphertext, a changed one or another
  stage's. gesta treats every 400 to `:decrypt` as a refusal.
- An `http://` address for HashiCorp Vault or AWS is accepted, and then the data key crosses the
  network in the clear.
- `state init` takes state keys and Cloudflare credentials out of the environment it builds the state
  Worker in. It does not take out Infisical's, AWS's, Google's or HashiCorp Vault's.
- Two HashiCorp Vaults whose keys have one namespace, mount and name share a wrapper id, so `state
  rekey --add` for the second replaces the first's wrapping.
- When a service rotates its key, old wrappings keep the old version. `state rekey --add` wraps again
  under the newest.
- AWS's China regions are under another domain, `amazonaws.com.cn`. They need `AWS_ENDPOINT_URL_KMS`,
  `AWS_ENDPOINT_URL_SECRETS_MANAGER` and `AWS_ENDPOINT_URL_STS`, and have not been tried.
- No profile file, SSO cache or metadata server is read, and no service account key file is accepted.
- **Before the release that ships them**, each new crate needs a first version published by hand,
  below 0.3.0, and its Trusted Publisher.
