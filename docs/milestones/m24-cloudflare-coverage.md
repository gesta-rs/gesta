# M24: Cloudflare coverage

✅ Done 2026-12-23, on the fake account, under `wrangler dev` and on the real account.
Design: `docs/superpowers/specs/2026-12-23-m24-cloudflare-coverage-design.md` (approved 2026-12-23).

*Why.* A stack declared Workers, D1, queues, R2, Hyperdrive and secrets, but not KV, and a Worker could be
served only on workers.dev: a route or a hostname of the account's own had to be made by hand, outside
state, drift and nuke.

The roadmap's entry also moved `WorkerScript` off the deprecated scripts API. The spec split that out as
**M24.1**, behind a spike on the real account, because Cloudflare's docs disagree on whether the Workers
API can carry a Durable Object class change.

What shipped:
- **`KvNamespace`** (`Cloudflare.KvNamespace`). A title derived from the stack, stage and id, or fixed with
  `KvNamespace::named`. A new title is a rename in place: the id and the keys stay, and nothing replaces a
  namespace. `WorkerScript::kv(binding, &namespace)` and `DomainWorker::kv` bind it by id
  (`Binding::KvNamespace`, sent as `kv_namespace`). `dev` renders `kv_namespaces`.
- **`Route`** (`Cloudflare.Route`). A pattern, a Worker and an optional zone name. A new pattern or Worker
  is an update in place; a new zone replaces, the new route first.
- **`CustomDomain`** (`Cloudflare.CustomDomain`). A hostname and a Worker; the attr `url` is
  `https://{hostname}`. A new Worker moves the hostname in place; a new hostname replaces.
- **Zones** (`zones.rs`). `Api::zones()` lists the account's zones once per run. A zone is picked by the
  name given, or as the longest zone the host is in. A request has a base (`Base::Account` or
  `Base::Zones`), the transport adds the `account.id` filter to a zone listing, and an error shows a zone's
  id as `{zone}`.
- **Ownership without markers.** A route or a custom domain is the stage's only if it points at the
  Worker the props name or the one state recorded, whether it is found by its recorded id or by its
  pattern or hostname. Pointing at another Worker it is `Other("Worker {name}")`: `drift` reports it
  as not the stage's, a deploy needs `--adopt` to take it back, and a destroy leaves it. A route with
  no Worker is the stage's by its recorded id and `Unmarked` by its pattern.
- **A hostname is never taken by accident.** The attach sends `override_existing_origin` only when the read
  found the hostname on another Worker and the claim allowed it. One attached between the read and the
  attach fails the step.
- **Waits, bounded.** An upload binding a namespace Cloudflare does not know yet (10041): 10 tries, 2 s
  apart. A route or an attach whose Worker is not visible yet (10019, 10007): 10 tries. A hostname still in
  use after a detach (100116): 8 tries, and only when the read found nothing on it.
- **`Api`.** Code 10013 is retried as Workers' unknown error, except under `/storage/kv/`, where it means
  the namespace is not found. A listing keeps a request's own `per_page` (zones allow 50).
- **Nuke.** Routes and custom domains rank 0 and are found through the stage's tagged Workers
  (`Evidence::Tags`); namespaces rank 3, by a title of the derived shape. None has a `name`, so each
  provider's `nuking` note gives the line its title, pattern or hostname. `gesta-iac` is unchanged.
- **The fake account** gained zones (three of the account, one of another account's), KV namespaces with
  keys, routes, custom domains and DNS records. It refuses a request whose base and path disagree, a second
  title (10014), a pattern outside its zone or with a misplaced wildcard (10022), a second route under a
  pattern, a hostname another Worker holds unless overridden (100116), a hostname with its own DNS record
  (100117), a Worker that does not exist (10019, 10007), and an upload binding an unknown namespace
  (10041). As the account does, it deletes a namespace a Worker binds, and a deleted Worker takes its
  routes and its hostnames with it. `Cloudflare::before` changes the account just before a chosen
  request, for races.
- **The bank.** `BANK_HOSTNAME` adds a `CustomDomain` for the bank's Worker and a `domain_url` output.
  Without it the stack is unchanged.
- **Docs.** New provider pages: kv-namespace, route, custom-domain. Updated: worker-script, domain-worker,
  adopting, nuke, drift, local dev, stacks and resources, limits, the deploying guide (token permissions by
  resource, a hostname of your own, the leftover check), AGENTS.md and PLAN.md.

Results:
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for the five wasm crates) are clean.
  `cargo test --workspace`, on `main` with M26 merged: 1,364 passed, 95 ignored. The site builds, with `SITE_URL` as CI sets it: 126 pages, every internal link valid.
  - New tests: `gesta-iac-cloudflare` edge (25), 5 in providers, 3 in nuke, and 16 unit tests (the API
    client 4, zones 4, routes 3, namespaces 2, custom domains 2, `dev` 1); 5 in the docs' provider snippets.
    One live test, ignored.
  - Fault suites, each request failed before and after it takes effect, every run converging on the
    unfaulted account and state:

    | Suite | Requests | Runs |
    |---|---|---|
    | the edge script, v1 → v2 (namespace renamed, Worker replaced, route's pattern changed) → v3 (new hostname, pinned zone) → destroy, plain | 39 | 78 |
    | the same, sealed | 39 | 78 |
    | nuke of a stage with a namespace, a route and a custom domain, beside a neighbouring stage and an outsider's | 37 | 74 |
    | M11's nuke sweep, now also listing namespaces, zones, routes and domains | 52 | 104 |

    In 7 of the edge script's 78 runs the faulted step recovered inside its own run: a create or an attach
    whose answer was lost was found again by title, pattern or hostname.
  - Crash suites: the edge script at 34 points (35 sealed).
  - Mutation checks, every file restored with a fresh modification time. All 23 are caught on the final code. The first 18 were caught at the first run; the review's fix added five, and moved one to a new test:

    | Mutation | Caught by |
    |---|---|
    | a namespace under a fixed title counted as the stage's | `a_namespace_someone_made_under_a_fixed_title_is_refused_then_adopted_with_adopt` |
    | a route or hostname found by name counted as the stage's whatever its Worker | `a_route_and_a_hostname_another_worker_holds_are_refused_then_taken_with_adopt` |
    | `override_existing_origin` always sent | `a_hostname_taken_between_the_read_and_the_attach_is_not_overridden` |
    | a route's 404 on delete treated as an error | `a_route_or_a_hostname_that_vanishes_between_a_destroys_read_and_its_delete_is_gone` (the fault sweep caught it until a delete read first) |
    | zone inference taking the shortest match | `the_longest_zone_wins_when_one_zones_name_ends_another` |
    | zones listed without the account filter | `a_zoned_request_leaves_the_account_and_a_zone_listing_is_filtered_to_it` |
    | a rename planned as a replace | `a_new_title_is_an_update_never_a_replace` |
    | the upload not retrying 10041 | `an_upload_waits_for_a_namespace_just_made_to_be_visible` |
    | routes listed for nuke whatever their script | `a_namespace_a_route_and_a_custom_domain_are_found_with_state_and_without` |
    | the claim skipped before a route's `PUT` | `a_route_and_a_hostname_that_appear_between_plan_and_apply_are_not_overwritten` |
    | the claim skipped before a custom domain's `PUT` | the same |
    | the claim skipped after a refused create | `a_route_made_between_the_read_and_the_create_is_claimed_before_it_is_touched` |
    | KV's 10013 retried as Workers' unknown error | `a_missing_kv_namespace_is_not_retried_as_workers_unknown_error_is` |
    | a zone's id shown in an error | `an_error_from_a_zone_leaves_its_id_out` |
    | a destroy detaching whatever holds the hostname | `a_destroy_after_an_interrupted_create_leaves_what_someone_else_put_under_the_name`, `a_hostname_someone_moved_to_another_worker_is_no_longer_the_stages` |
    | a destroy deleting whatever route is under the pattern | `a_destroy_after_an_interrupted_create_leaves_what_someone_else_put_under_the_name` |
    | a route moved between zones inside an update | `a_route_whose_host_falls_in_a_zone_under_its_own_is_refused_until_the_zone_is_named` |
    | a hostname outside the account's zones left to the attach | `a_route_or_a_hostname_outside_the_accounts_zones_fails_the_plan_and_names_no_zone` |

    | a custom domain found by its recorded id counted as the stage's whatever its Worker | `a_route_and_a_hostname_someone_pointed_at_another_worker_are_no_longer_the_stages` |
    | a route found by its recorded id counted as the stage's whatever its Worker | the same |
    | a destroy deleting the recorded route whatever its Worker | `a_destroy_leaves_a_route_and_a_hostname_someone_pointed_at_another_worker` |
    | a recorded route that points at no Worker counted as unmarked | `every_change_made_outside_gesta_is_found_and_repaired_by_a_refreshed_deploy` |
    | a hostname's 404 on detach treated as an error | `a_route_or_a_hostname_that_vanishes_between_a_destroys_read_and_its_delete_is_gone` |

    The spec listed the first ten. The other thirteen cover mechanisms added while building, the last
    five after the review under "A recorded id is not ownership".
- **Under `wrangler dev`.** M24 changes no runtime code. Under `bank-infra dev` (port 8810, its recorder on
  8811): base e2e 7/7 in 3.1 s, moves 4/4 in 1.1 s, payments 6/6 in 22.3 s, sealing 4/4 in 0.7 s,
  projections 2/2 in 51.4 s. `ops` needs a deployed `bank-ops`, and `backfill` and `rewrites` their own
  two-phase runs: none ran. A scratch stack under `dev` (port 8812), with a Worker bound to a derived and
  a fixed namespace, a route and a custom domain: the config holds
  `kv_namespaces: [{ binding, id }]` and nothing for the route or the domain, and the Worker wrote a key
  and read it back.
- **The real account**, agreed with the user for 2026-12-23, with a zone of the account in
  `GESTA_LIVE_ZONE`. `a_namespace_a_route_and_a_custom_domain_on_cloudflare` ran four times, each on its
  own stage, in 32 to 57 s, and passed each time. The first run was the test as written offline; the
  next three added probes, and changed no provider code. Each run wrote one KV key and no Durable Object
  rows.
  - A namespace bound to a Worker: the Worker wrote a key and read it back. A rename kept the id and the
    key. `drift` after the deploy found every read equal to the stored attrs.
  - A custom domain and a route on `{stage}.{zone}` both served the Worker, the hostname within a
    minute of its attach.
  - A route changed with the API was found by `drift` (`pattern`) and repaired by `deploy --refresh`.
  - A Worker replaced under a new name: the route and the hostname were updated before the old Worker
    was deleted, and the hostname served the new one. `override_existing_origin` moved the hostname in
    one call and kept its id.
  - `nuke` without state listed the route, the custom domain and the Worker by the Worker's tags, and
    deleted them. `deploy --refresh` on the state that still named them made all four resources again,
    in 3 to 6 s, on a hostname detached seconds before.
  - A route in a zone the account does not hold failed the plan, before any write.
  - Left behind: nothing. After each run, scripts, namespaces, databases, queues, buckets and custom
    domains were listed and counted under the stage's prefix, and the zone's routes and DNS records
    under the stage's host: 0 each.

  What Cloudflare answered where its docs are silent:

  | Request | Answer |
  |---|---|
  | create a namespace under a taken title | 400, code 10014 |
  | rename a namespace onto a taken title | 400, code 10014 |
  | read or delete a namespace id that never existed | 404, code 10013 |
  | delete a namespace a Worker binds | accepted |
  | create a second route under a pattern | 409, code 10020 |
  | create a route to a Worker that does not exist | 400, code 10019 |
  | update or delete a route id that never existed | 404, code 10009 |
  | read a route id that never existed | 404, code 10007 |
  | attach a hostname to a Worker that does not exist | 404, code 10007 |
  | read or detach a custom domain id that never existed | 404, code 100114 |
  | delete a Worker (`force=true`) a route and a hostname point at | accepted; the route is deleted and the hostname detached with it |
  | detach a hostname | its DNS record is removed |

Decisions and deviations:
- **Chosen with the user:** two pull requests, with the Workers API move as M24.1 behind a spike; a route
  and a custom domain owned through their Worker; no KV binding type in `gesta-core`; `BANK_HOSTNAME`.
- **The zone listing has no `status` filter.** The spec listed active zones only. A pending zone can hold a
  route, and Cloudflare's own refusal is clearer than "no zone".
- **Hosts and hostnames must be lowercase**, checked before any request, so a pattern compares equal to the
  one Cloudflare stores.
- **A custom domain's `id` is not a stable attr.** The spec listed it. The account kept the id across a
  move in each of four runs, and the fake now does too, but nothing in the API reference promises it. A
  delete still falls back to the hostname, tested by a hostname attached again under a new id.
- **A recorded id is not ownership.** The spec, and the first version, counted a route or a custom domain
  found by its recorded id as the stage's. The live runs showed Cloudflare keeps the id when a hostname
  moves to another Worker, and a review of the commit followed that through: a hostname or a route that
  someone pointed at their own Worker was `drifted`, taken back by `deploy --refresh` without `--adopt`,
  and removed by a destroy. The fake had hidden it by giving a moved hostname a new id. Now the Worker
  decides in every case, and a delete reads before it deletes (one more request each).
- **A hostname outside the account's zones fails the plan**, as a route's pattern does. The spec left it to
  the attach.
- **A route never moves between zones inside an update.** `diff` is synchronous and cannot list zones, so
  it plans a replace only when the zone provably changes: another zone is named, or the recorded zone no
  longer holds the host. A host that now falls in a zone under the recorded one fails the step and says
  which zone to name.
- **The same hostname in another zone replaces with the old domain detached first**, since two attachments
  cannot share a hostname.
- **The fault sweep's plan-failure check was relaxed.** It asserted that nothing is sent after a failed
  plan read. Plans probe creates concurrently, so with two resources listing zones a failed read is
  followed by another probe's reads. It now asserts that only reads follow.
- **Token permissions are documented in the deploying guide**, where the token is described, not in the
  install page or the README, which do not mention it.
- **A nuke line is named through `Provider::nuking`'s note.** A first version taught the engine's line
  to read `title`, `pattern` and `hostname` attrs. The docs' example resource has a `title` that is not a
  name, and its test failed. The engine stays ignorant of provider attrs.
- **The drift cases live in `tests/edge.rs`** beside the other focused tests, not in `tests/drift.rs`.

Findings:
- **A plan can now fail for a reason outside the program**: a create is probed at plan time, and a route's
  or a hostname's probe needs its zone. A token without Zone Read fails `plan`, not `deploy`.
- **After lost state, a route or a custom domain whose Worker is itself being adopted needs `--adopt`.**
  The Worker's name is unknown to the plan, so the probe cannot tell that the route points at it. Derived
  titles need none.
- **Routes and hostnames are found by nuke only through a tagged Worker**, and none outlives its
  Worker: Cloudflare deletes a Worker's routes and detaches its hostnames with it.
- **The fake differed from the account in three places**, and now matches it. It gave a hostname moved
  to another Worker a new id, where the account keeps it. It refused the delete of a namespace a Worker
  binds, and of a Worker a route or a hostname points at; the account accepts both.
  `a_worker_deleted_outside_gesta_takes_its_route_and_its_hostname_and_all_three_come_back` covers the
  last: three resources `missing`, made again by `deploy --refresh`, and a destroy that finds them gone.
- **A read of a missing route answers code 10007**, "this Worker does not exist", where an update or a
  delete answers 10009. Both are 404, which is what the provider goes by. Only a write waits on 10007 or
  10019 as "the Worker is not visible yet", so a missing route is never waited on.

Known limits:
- No route without a Worker, no KV `jurisdiction` or instant mode, no `Zone` resource, and a custom
  domain's certificate is left in the account (the spec's rejected list).
- A custom domain is never a wildcard, and a hostname that already has DNS records needs a `Route`.
- Nuke lists no routes when the token cannot read zones.
- A namespace under a fixed title whose create never reached state is found by its title alone. The
  step that resumes the create takes it, and a destroy deletes it with its keys, as for a D1 database,
  a queue or a Hyperdrive config under a fixed name (`Cx::claim`'s rule for an interrupted create). If
  someone made a namespace under that title between the plan and the create, it is theirs. Derived
  titles carry the instance id and are not exposed to this.

Not observed on the account:
- The waits. No run needed one that could be seen: an upload binding a namespace made a moment before,
  a route and an attach naming a Worker uploaded a moment before, and an attach seconds after a detach all
  succeeded. Whether any was retried inside the provider is not printed. The waits are tested on the
  fake only (10041, 10019, 10007, 100116).
- A route listing of more than one page, a pending zone, and a token without Zone Read.
- A hostname moved from a Worker of another stage (`--adopt`). The override ran only between the stage's
  own Workers.
- The test without `GESTA_LIVE_ZONE`. Its checks are the first six of the run with a zone.
