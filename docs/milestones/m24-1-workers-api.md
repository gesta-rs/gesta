# M24.1: `WorkerScript` on the Workers API

✅ Done 2026-12-24, on the fake account and on the real account: the providers' live suite, and the
bank's deploy.
Design: `docs/superpowers/specs/2026-12-23-m24-cloudflare-coverage-design.md`, Part 2 (approved
2026-12-23).

*Why.* `WorkerScript` uploaded through the scripts API (`PUT /workers/scripts/{name}`), which Cloudflare
marks deprecated, with no end date. Its replacement, the Workers API, had docs that disagreed on whether a
version can carry a Durable Object class change. M24 split the move out behind a spike.

What shipped:
- **A Worker is made once, and every upload is a version.** `WorkerScript`'s reconcile reads the Worker
  (`GET /workers/workers/{name}`), its latest deployment and the version that serves; claims it by its
  tags; makes it if it is missing (`POST /workers/workers`, with its five tags and its observability, before
  it has any code); sets tags and observability with one `PATCH` if they differ; posts one version with
  `deploy=true`; and sets the workers.dev route with one `PATCH` if it differs, or if the Worker has
  preview URLs, which the same `PATCH` turns off.
- **Nothing is sent to the deprecated scripts API**: not the upload, the settings, the subdomain, the
  script list, the secrets route or the delete. A Worker's deployments
  (`GET /workers/scripts/{name}/deployments`) are not deprecated, and are still read.
- **A version's bindings are the whole set.** A secret the program drops is gone with the version that
  leaves it out. The step that deleted such secrets after an upload is gone.
- **`WorkerScriptAttrs` gains `id` and `version_id`.** A version id changes with every upload, gesta's or
  anyone's, and replaces the `etag` as what `drift` reports for code uploaded outside gesta. `etag` is
  kept on a row that has one, never read or written, and is unobserved.
- **A Worker deployed by 0.3 or earlier moves at its next changed deploy.** Both APIs hold the same
  Workers. The provider finds it by name, claims it by its tags and posts a version: the Worker is not
  made again, so its Durable Objects, their data and its URL stay. An unchanged Worker is not touched,
  and `drift` reports nothing for the upgrade: what a row never recorded is not compared.
- **Nuke, the state Worker and the vault's admin check** use the same calls: `tagged_names` lists
  `GET /workers/workers`, `delete_script` deletes `/workers/workers/{name}?force=true`, and the vault's
  bootstrap reads the served version's bindings.
- **A request's body is never printed.** `Body`'s `Debug` shows a JSON body's size only: a version carries
  its Worker's secrets as JSON, where the upload carried them in a part that was already hidden.
- **The fake account** holds Workers as the Workers API does: create (409 with code 10040 for a taken
  name), read by name or id, merge `PATCH`, versions (JSON, base64 modules, `deploy=true`, secrets as the
  whole set), deployments and delete. It keeps the scripts upload, for Workers made outside gesta.

## Results

- **The spike.** Three runs on the real account on 2026-12-23, about 30 Durable Object rows in all,
  nothing left behind. All eight of the spec's questions answered, and the other bindings after them.
  Findings: `spikes/FINDINGS.md`, "M24.1".
- **Offline.** `cargo fmt --check`, clippy (native and the wasm crates) and `cargo test --workspace`:
  1,377 passed, 96 ignored. The site builds, with every internal link valid.
  - New tests: `gesta-iac-cloudflare` `workers_api` (8), 1 in providers (a vault's first upload after an
    interrupted create), 4 unit tests (the served version, a module as base64, a hidden body, preview
    URLs).
    One live test, ignored.
  - Changed tests: the root retirement test (below); the drift suite's "code uploaded outside gesta"
    reports `version_id`; three assertions name the new requests.
  - Fault suites, each request failed before and after it takes effect, every run converging on the
    unfaulted account and state:

    | Suite | Requests | Runs |
    |---|---|---|
    | the main script (v1 to v5, destroy), plain and sealed | 93 | 186 |
    | the class transfer script | 19 | 38 |
    | the edge script, plain and sealed | 39 | 78 |
    | the Hyperdrive script | 16 | 32 |
    | a refreshed deploy over a drifted account | 32 | 64 |
    | nuke of a stage with a namespace, a route and a custom domain | 36 | 72 |
    | M11's nuke sweep | 51 | 102 |

  - Crash suites: the main script at 65 points (66 sealed), the edge script at 34 (35 sealed), the class
    transfer at 16, Hyperdrive at 20.
  - Mutation checks, every file restored with a fresh modification time. All 18 are caught:

    | Broken on purpose | Caught by |
    |---|---|
    | a version posted without `deploy=true` | 5 of `workers_api`'s tests (the fake takes no undeployed version) |
    | a Worker found under a taken name not claimed | `a_worker_made_between_the_read_and_the_create_is_not_uploaded_over` |
    | a taken name treated as a failure | `a_create_whose_answer_was_lost_and_retried_finds_its_own_worker` |
    | tags and observability never synced | `every_change_made_outside_gesta_is_found_and_repaired_by_a_refreshed_deploy` |
    | a Worker with no version read as one that serves | `a_vault_is_fresh_when_its_first_upload_follows_an_interrupted_create` |
    | a root retired with no live check | `retiring_a_root_needs_a_live_check_before_the_upload_that_drops_it` |
    | a read that reports no version | `every_change_made_outside_gesta_is_found_and_repaired_by_a_refreshed_deploy` |
    | a read that drops the etag 0.3 recorded | `a_worker_0_3_uploaded_is_left_alone_until_it_changes_and_then_gets_a_version` |
    | the uploaded version's id not recorded | the same |
    | workers.dev never set | `a_worker_left_with_no_version_is_found_and_uploaded_to` |
    | the stage's Workers listed by id for a nuke | 4 of the nuke suite's tests |
    | a delete through the scripts API | `nothing_is_sent_to_the_deprecated_scripts_api` |
    | the served version taken as the first listed | `the_served_version_is_the_latest_deployments_largest_share` |
    | a JSON body printed whole | `a_request_never_prints_what_its_body_holds` |
    | the claim skipped before a Worker is written to | `a_worker_that_appears_between_plan_and_apply_is_not_overwritten` |
    | a queue's consumer still detaching treated as a failure | `a_delete_waits_for_a_queue_consumer_that_is_still_detaching` (new: nothing covered this retry before) |
    | preview URLs left on | `preview_urls_turned_on_outside_gesta_are_turned_off_by_the_next_upload` |
    | a Worker that does not say whether it has preview URLs read as having none | `only_an_explicit_false_says_a_worker_has_no_preview_urls` |

- **Under `wrangler dev`.** `dev` renders a wrangler config and never calls the provider, so this rung
  only sized the bank's run for the real account, on `main` with M22 merged. The bank on port 8810 and
  its recorder on 8811: `moves` 4/4 and `sealing` 4/4 wrote 17,872 bank rows and 891 alarms over 1,479
  calls, and 526 recorder rows. M16 measured the two suites at 10,825 rows before M22.
- **The real account**, 2026-12-23, six stages `smoke-{t,c,o,e,s,v}…`, each destroyed. Afterwards no
  Worker, database, queue, bucket, namespace, custom domain, route, DNS record or Durable Object
  namespace was left under the prefix, counted through both the Workers API and the scripts list. The
  suite wrote a few dozen Durable Object rows at most (two counters); `usage` was not read.

  | Live test | Result | Time |
  |---|---|---|
  | `deploy_update_and_destroy_on_cloudflare`: D1, a queue and its consumer, a Durable Object, a var, two secrets, workers.dev; a second class; one secret dropped | passed; the dropped secret was gone after the version that left it out | 11.5 s |
  | `durable_object_classes_keep_their_data`: M17's lifecycle, 8 uploads on two Workers | passed; each `exports_reconciliation` as M17 recorded it, the counter kept counting | 33.2 s |
  | `operations_adopt_retain_and_nuke_on_cloudflare` | passed; nuke found the stage's Workers through `GET /workers/workers` | 23.7 s |
  | `a_namespace_a_route_and_a_custom_domain_on_cloudflare`, with a zone | passed; the same codes as M24 | 49.2 s |
  | `a_secrets_store_secret_on_cloudflare` | passed; a version carries a `secrets_store_secret` binding | 18.8 s |
  | `workers_made_before_their_first_version_on_cloudflare` (new) | passed, below | 30.1 s |

  The new test makes one Worker through `POST /workers/workers` with the stage's tags and no version,
  and uploads another through the scripts API as 0.3 did. A deploy took both without `--adopt` and
  posted a version to each; each kept its Worker id. A tag added and workers.dev turned off outside
  gesta were reported by `drift` and repaired by `deploy --refresh`. A second deploy posted a second
  version. A read after each deploy equalled the stored attrs.

  What Cloudflare answered where the provider rests on it:

  | Request | Answer |
  |---|---|
  | `GET /workers/workers/{name}`, no such Worker | 404, code 10007 |
  | `GET /workers/scripts/{name}/deployments`, no such Worker | 404, code 10007 |
  | the same, a Worker with no version | 200, no deployments |
  | `GET /workers/workers/{name}/versions/latest`, a Worker with no version | 404, code 10222 |
  | `PATCH /workers/workers/{name}` with `tags`, and with `subdomain` | 200; only what was sent changed |

  `hyperdrive_configs_on_cloudflare` was not run: it needs a Postgres database Cloudflare can reach.
- **The bank on the real account**, 2026-12-24, stage `m241`, from `main` after the merge. `usage` read
  0 rows before. The deploy made the database, the queue and its consumer, the bucket and both
  Workers through the Workers API: the bank's Worker with its Durable Object classes, its vault root
  and its token key, and the recorder. The bank answered 401 without its access key. `moves` passed
  4/4 in 16.2 s and `sealing` 4/4 in 9.5 s. `drift` reported all 6 resources in sync, and an unchanged
  plan had no changes. Both Workers read `previews_enabled: false`, with workers.dev on and five tags.
  The destroy was refused for the protected archive bucket, as the tutorial shows; after `unprotect`
  it deleted all 6. Nothing was left under `bank-m241-`. About 19,300 Durable Object rows by the
  local measure; `usage` trails and leaves out a destroyed stage, so it was not read after.

## Decisions and deviations

- **Go.** The spike's answers 1 and 2 were both yes: a Worker the scripts API made is a Worker of the
  Workers API, and a version with `deploy=true` applies an `exports` map through the whole of M17's
  lifecycle. The docs' warnings did not hold.
- **Always `deploy=true`, in the request that posts the version.** Cloudflare reconciles `exports` at the
  deployment and checks nothing of a version that is not deployed (found live). A version and a
  deployment in two requests would leave a class change unchecked between them.
- **Retiring a vault root is one step.** The scripts upload kept a secret it left out, so retiring a
  root was upload, check the Worker's live status again, then delete the secret. A version drops the
  root itself. The live check now comes before that upload, and before every retry of it; there is no
  later moment to check at. What holds: no root is dropped without a live, authenticated answer that
  the rotation to this target completed under this pin. What changed: an upload whose answer was lost
  has already dropped the root, where it used to wait for a second check.
- **A Worker with no version is not there yet, for the vault.** A first deploy can stop between the
  create and the first version. The resume's upload is still the vault's first, and its coverage is
  fresh.
- **Tags at the create, workers.dev after the version.** The Worker is marked as the stage's before it
  has code, so an interrupted create is found and claimed. The workers.dev route is set last, as the
  scripts flow set it, once there is a version to serve.
- **The served version is read through the deployments**, never as `latest`: someone can post a version
  and not deploy it. Of a deployment split between versions, the largest share.
- **One upload path.** The scripts upload is gone from the provider, as the spec ruled.
- **No retry for a Worker "not found" after its create.** The scripts flow retried code 10007 on the
  subdomain request after an upload. The live suite posted a version to every Worker it made at once,
  set its workers.dev route after, and saw none.
- **The spike was not a separate crate.** It ran as two ignored tests in the live suite, reusing its
  counter Worker and class lifecycle, with a transport that rewrote each scripts upload into a create
  and a version. The commit before this milestone's holds it.

## Compatibility

- **Version.** 0.3.0 still uploads through the scripts API. This is an incompatible API change, so it
  ships in 0.4.0.
- **API, `gesta-iac-cloudflare`.** `WorkerScriptAttrs` gains `id` and `version_id`: a break for code that
  builds the struct in full. `Body` no longer derives `Debug`; it implements it.
- **Stored data.** State rows are unchanged in format. New attr fields default when missing, and a row
  from 0.3 is read as it is. No object schema change.
- **Moving back.** The scripts upload still works over a Worker the Workers API has versioned (found
  live), so a stage can be deployed by 0.3 again. Its rows then hold `id` and `version_id`, which 0.3
  ignores.
- **Tokens.** No new permission: the Workers API needs Workers Scripts Write, as the scripts API did.
- Minimum Rust version and Worker toolchain: unchanged.

## Findings

- **The fake account's Worker listing had hidden a bug in the move.** The scripts list's `id` is a
  Worker's name; the Workers list's `id` is its id. Three nuke listings read `id` as the name. The fake
  gives a Worker an id that is not its name, and four nuke tests failed until `tagged_names` read `name`.
- **A request's `Debug` would have printed secrets.** `Part` hid a multipart body's bytes; a JSON body
  was printed whole. Nothing in the crate prints a request, but a version made the gap matter.
- **The retry for a queue consumer that is still detaching had no test.** The mutation check found it.
- **The first cut could leave preview URLs on.** 0.3 sent `previews_enabled: false` on every apply. The
  move sent it only when the workers.dev route differed, so a Worker whose previews were on, by a
  default or by someone's hand, kept them. The commit's security review found it after the live run.
  The provider now reads `subdomain.previews_enabled` and turns previews off whenever it is not
  `false`. The bank's deploy ran with the fix, and both its Workers read previews off. Whether the
  `PATCH` was what turned them off was not observed: the deploy sets workers.dev on, which sends it
  either way.

## Known limits

- **Not run on the real account**: a Hyperdrive binding in a version. The fake account takes one, and
  the spike found a version's bindings spelled as the scripts upload's.
- **The bank's other suites were not run on the real account** (`bank`, `payments`, `watch` and the
  rest): they exercise the runtime, which M24.1 does not change, and `payments` alone is about 43,000
  rows.
- **A row from 0.3 does not show code uploaded outside gesta** until its next upload records a version
  id. 0.3 saw it by the etag, which the deprecated script list gave.
- **Preview URLs are not an attribute.** `drift` does not report them turned on outside gesta; the
  next upload turns them off. On a new Worker the `PATCH` follows the first version, as 0.3's subdomain
  request followed its upload. Whether Cloudflare makes a Worker with previews on was not read live.
- **Every upload makes a version**, a repeated one included. Cloudflare keeps the 100 most recent and
  any that is deployed.
- **Gradual deployments are not modelled.** A deploy always puts its version at 100%. A read of a split
  deployment takes the largest share as the version served.
