# M24 design: Cloudflare coverage

Status: approved 2026-12-23. Roadmap entry: `docs/PLAN.md`, **M24**. This spec refines that entry; where
they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| How the milestone lands | Two pull requests. The first adds `KvNamespace`, `Route` and `CustomDomain` and closes **M24** with its record. The second moves `WorkerScript` to the Workers API as **M24.1**, after a spike on the real account, with its own record (as M21.1 followed M21). |
| What a route or custom domain needs | A zone on the account, found by name through `GET /zones`. A route names its zone or lets gesta infer it from the pattern's host; a custom domain's zone is inferred from its hostname. The token needs Zone Read, and Workers Routes Write for routes. |
| How routes and custom domains are checked live | A live test that runs only when `GESTA_LIVE_ZONE` names a zone of the account. Without a zone, the fake, the sweeps and one free call (a zone lookup that finds nothing) are all the verification there is, and the record says so. |
| Whose a route or custom domain is | Routes and custom domains carry no marker. One found by its recorded id is the stage's. One found by pattern or hostname is the stage's only if it already points at the Worker the props name; pointing elsewhere it is someone else's, and taking it needs `--adopt`. |
| Whose a KV namespace is | As a D1 database or bucket: the stage's by recorded id or derived title; unmarked under a fixed title with no record. |
| A KV binding type in `gesta-core` | None. No model reads KV, so `WorkerScript::kv` takes the binding's name as a string. `BindingKind` is untouched. |
| How deployed Workers move to the Workers API | Nothing to migrate, if the spike confirms it: the new flow addresses a Worker by name, finds the one the scripts API made, claims it by its tags, and uploads a version. Durable Object namespaces belong to the script and its classes, not to the upload path. |
| What happens if the Workers API cannot carry class changes | `WorkerScript` stays on the scripts upload, the finding goes into PLAN.md's "Waiting: on others", and M24.1 closes as a recorded spike. No hybrid of two upload paths. |

Rejected:
- Routes and custom domains as props of `WorkerScript`, as `workers_dev` is. Each has an id, a zone and its
  own failure modes (a pattern or hostname someone else holds), and a route's Worker can be replaced
  without the route going away. M4 made `workers_dev` a prop because it is one toggle with no identity.
- A `Zone` resource. Gesta does not register domains or manage DNS, and a zone outlives every stage.
  A zone is looked up, never created.
- Routes without a script (Cloudflare's "no Worker on this pattern"). Nothing marks one as a stage's, so
  nuke could not find it. Deferred until someone needs it.
- A KV namespace's `jurisdiction` and `mode: "instant"` (private beta). `R2Bucket` has no jurisdiction
  either. A namespace found in instant mode under a declared title is refused, not adopted.
- Deleting a custom domain's certificate with it. Cloudflare keeps the Advanced Certificate it issued,
  and deleting it needs SSL permissions no other provider asks for. The page says so; the live test
  cleans up its own.

## Cloudflare's rules

From Cloudflare's API reference and guides, read 2026-12-23, and from the error codes Alchemy's SDK
(`alchemy-run/distilled`, `packages/cloudflare/patches`) records from live answers. Where the docs are
silent the table says "unknown", and "To verify while building" lists what the live run settles.

### KV namespaces

| | |
|---|---|
| Endpoints | `GET`, `POST /storage/kv/namespaces`; `GET`, `PUT`, `DELETE /storage/kv/namespaces/{id}` |
| Body | `title`, required, at most 512 characters. `PUT` renames; the id and the keys stay. |
| Answer | `id` (32 hex), `title`, `supports_url_encoding`, `jurisdiction`, `mode` |
| Listing | Pages: `page`, `per_page` (at most 1,000), `order` (`id`, `title`). No filter by title. |
| A title already in use | 400, code 10014 |
| A missing namespace | 404, code 10013 |
| Other codes | 10019 title required, 10010 title too long |
| Delete | Deletes the namespace and every key. Whether one a Worker binds can be deleted: unknown. |
| Limits | 1,000 namespaces an account on the free plan, and by default on a paid one |
| Worker binding | `{"type": "kv_namespace", "name", "namespace_id"}`. An upload naming an unknown namespace: code 10041. |
| Markers | None: no tags, no comment |
| Token | Workers KV Storage Write |

### Zones

| | |
|---|---|
| Endpoint | `GET /zones`, not under `/accounts/{id}` |
| Filters | `name` (exact by default), `account.id`, `status`. Pages of at most 50. |
| Answer | `id`, `name`, `status`, `account.id` |
| Token | Zone Read |

### Routes

| | |
|---|---|
| Endpoints | `GET`, `POST /zones/{zone}/workers/routes`; `GET`, `PUT`, `DELETE /zones/{zone}/workers/routes/{id}` |
| Body | `pattern` (required), `script` (a Worker's name) |
| Answer | `id`, `pattern`, `script` |
| Pattern | Must include the zone's name. `*` only at the start of the host or the end of the path. No query. An optional scheme. Paths are case-sensitive. |
| Serving | The host needs a proxied DNS record. A route makes none. |
| A bad pattern | Code 10022 |
| A script that does not exist | Code 10019 |
| A missing route | 404, code 10009 |
| A pattern already in the zone | Refused. The code is unknown (10020 by older reports). |
| Deleting a route's Worker | Unknown |
| Limits | 1,000 routes a zone |
| Markers | None |
| Token | Workers Routes Write, on the zone |

### Custom domains

| | |
|---|---|
| Endpoints | `GET`, `PUT /workers/domains`; `GET`, `DELETE /workers/domains/{id}` |
| `PUT` body | `hostname`, `service` (a Worker's name); `zone_id` (the reference marks it required, live answers accept it missing); `override_existing_origin` |
| Answer | `id`, `hostname`, `service`, `zone_id`, `zone_name`, `cert_id`, `enabled`, `previews_enabled` |
| Listing | Filters: `hostname`, `service`, `zone_id`, `zone_name` |
| Attaching | Cloudflare makes the DNS record and issues an Advanced Certificate. The hostname is the zone's apex or a subdomain, never a wildcard. |
| A hostname another Worker holds | 409, code 100116, unless `override_existing_origin` is true |
| A hostname with DNS records of its own | 409, code 100117 |
| A Worker not visible yet | Code 10007, for a moment after its upload |
| A missing domain | Code 100114 |
| After a detach | The hostname can stay "in use" (100116) for a few seconds. The certificate is kept. Whether the DNS record goes: unknown. |
| Limits | 100 custom domains a zone |
| Markers | None |
| Token | Workers Scripts Write; Zone Read for the lookup |

### The Workers API

| | |
|---|---|
| Workers | `GET`, `POST /workers/workers`; `GET`, `PUT`, `PATCH`, `DELETE /workers/workers/{id or name}` |
| A Worker holds | `name`, `tags`, `observability`, `subdomain: {enabled, previews_enabled}`, `logpush`, `tail_consumers` |
| Versions | `POST /workers/workers/{id}/versions`, JSON. Modules are `{name, content_type, content_base64}`. `?deploy=true` also deploys it at 100%. |
| A version holds | `main_module`, `modules`, `bindings`, `compatibility_date`, `compatibility_flags`, `exports` or `migrations` (never both), `annotations` |
| Deployments | `POST /workers/scripts/{name}/deployments`: `strategy: "percentage"`, `versions: [{version_id, percentage}]` |
| Delete | `DELETE /workers/workers/{id}?force=true` deletes its versions, deployments and Durable Object namespaces |
| A name in use | 409, code 10040 |
| Listing | Pages of at most 100, each Worker with its `tags`. No filter by tag. |
| Retention | The 100 most recent versions, and any deployed one |

What Cloudflare marks deprecated, with no end date: `PUT`, `GET` and `DELETE /workers/scripts/{name}`,
`GET /workers/scripts`, `GET` and `PATCH /workers/scripts/{name}/settings`, and
`/workers/scripts/{name}/subdomain`. `WorkerScript` uses every one of them. Secrets
(`/workers/scripts/{name}/secrets`) and deployments are not deprecated.

The docs disagree with themselves, and the spike exists because of it:
- The API reference labels the Workers API "Generally Available". The infrastructure-as-code guide says
  "This API is in beta" and calls the multipart upload "the stable API".
- A version accepts `exports`, and "migrations are applied when the version is deployed". The deployment
  guides say a version that changes a Durable Object class "cannot be uploaded" and that class changes
  "must be applied through `wrangler deploy`", which is the deprecated upload. Alchemy (its clone of
  2026-12-09) still uploads through `PUT /workers/scripts/{name}`, and uses versions only for gradual
  rollouts that change no class.
- The same guide says a Durable Object binding cannot be in a version before the deployment that creates
  its class exists, and works around it with two applies.
- Nothing says whether a Worker the scripts API made is visible at `/workers/workers/{name}`, or whether
  a secret left out of a version is kept.

## Part 1: three resources (M24)

### Zones (`zones.rs`)

`Request` gains a scope: account, as every request is today, or zone. A zone request's path follows
`/zones`, and the transport adds the `account.id` filter to a zone listing, so the account id still
never appears in a request or an error. `Api::zones()` lists the account's active zones once per run.

`zone_for(host, pinned)` picks the zone:
- pinned by name: that zone, or an error naming it ("no zone `example.com` on this account, or the
  token cannot read it");
- otherwise the zone whose name is `host` or the longest one `host` ends with at a `.`. A leading `*`
  or `*.` of a route's host is dropped first. No match is an error that lists nothing.

Errors name a zone by its name, never its id.

### `KvNamespace` (`kv.rs`)

```rust
let cache = stack.add("cache", KvNamespace::new());              // title derived
let flags = stack.add("flags", KvNamespace::named("bank-flags")); // title fixed
stack.add("api", WorkerScript::new(main, date).kv("CACHE", &cache));
```

- **Type** `Cloudflare.KvNamespace`. **Props**: `title: Option<String>`. **Attrs**: `id`, `title`.
  `STABLE_ATTRS`: `id`.
- **Name**: the derived physical name, at most 63 characters, unless fixed (at most 512).
- **Read**: by recorded id; else a scan of the listing for the title. A derived title under a fresh
  instance id answers `Gone` without a request.
- **Owner**: `Ours` by recorded id or derived title; `Unmarked` under a fixed title with no record.
- **Diff**: a new title is an update (`PUT` renames in place, keeping the keys). Nothing replaces it.
- **Reconcile**: read, claim, then create or rename. A create refused with 10014 finds the namespace by
  title: the stage's if the title is derived or an earlier attempt went unanswered, else unmarked.
- **Delete**: by recorded id, else by title. 10013 and 404 are success. The keys go with it.
- **Nuke**: rank 3. Listed by a title of the stage's shape (`Evidence::Name`).
- **Binding**: `Binding::KvNamespace { name, namespace_id }`, sent as `kv_namespace`. A Worker's
  observed binding has the namespace's id as its target. The upload already retries a binding that is
  "not found" (10041) while a new namespace becomes visible.
- **`dev`**: rendered as `kv_namespaces = [{ binding, id }]`, the id being the fixed title or the local
  name. Wrangler simulates it.
- `DomainWorker::kv` passes through, as its other bindings do.

### `Route` (`route.rs`)

```rust
stack.add("api-route", Route::new("api.example.com/*", &api));
stack.add("all", Route::new("*.example.org/v1/*", &api).zone("example.org"));
```

- **Type** `Cloudflare.Route`. **Props**: `pattern: String`, `script: Input<String>` (the Worker's
  `name`), `zone: Option<String>`. **Attrs**: `id`, `zone_id`, `zone_name`, `pattern`, `script`.
  `STABLE_ATTRS`: `id`, `zone_id`, `zone_name`.
- **Pattern check**, before any request: a host, `*` only at the start of the host or the end of the
  path, no query, no fragment. The zone check is Cloudflare's.
- **Read**: by recorded id in the recorded zone; else the route with the same pattern in the resolved
  zone.
- **Owner**: `Ours` by recorded id. Found by pattern: `Ours` if its script is the one the props name,
  `Other("Worker {script}")` if it names another, `Unmarked` if it names none. While the Worker is being
  created its name is unknown, so anything found by pattern is `Other` or `Unmarked`.
- **Diff**: a new zone replaces, creating first. A new pattern or script is an update. A script not
  known yet (its Worker is being replaced) plans an update.
- **Reconcile**: read, claim, then `POST` or `PUT`. Retried, bounded: 10019 and 10007 while a Worker
  just uploaded becomes visible. A create refused as a duplicate reads again by pattern and claims
  what it finds.
- **Delete**: by recorded id, else by pattern. 10009 and 404 are success.
- **Nuke**: rank 0, before Workers. Listed from every zone of the account: routes whose script is one
  of the stage's tagged Workers (`Evidence::Tags`). A token that cannot list zones lists none.
- **`dev`**: nothing. `dev` serves on localhost.

A route's Worker being replaced under a new name updates the route in place, after the new Worker
exists and before the old one is deleted.

### `CustomDomain` (`custom_domain.rs`)

```rust
let domain = stack.add("api-domain", CustomDomain::new("api.example.com", &api));
stack.output("url", domain.output("url"));
```

- **Type** `Cloudflare.CustomDomain`. **Props**: `hostname: String`, `service: Input<String>` (the
  Worker's `name`), `zone: Option<String>`. **Attrs**: `id`, `hostname`, `service`, `zone_id`,
  `zone_name`, `url` (`https://{hostname}`). `STABLE_ATTRS`: `id`, `hostname`, `zone_id`, `zone_name`,
  `url`. The certificate's id is not an attr: Cloudflare may reissue it.
- **Hostname check**, before any request: lowercase, no scheme, path or wildcard.
- **Read**: by recorded id; else the listing filtered by hostname.
- **Owner**: as a route's, by `service`.
- **Diff**: a new hostname or zone replaces, creating first. A new service is an update.
- **Reconcile**: read, claim, then `PUT` with the zone's id. The `PUT` sends
  `override_existing_origin: true` only when the hostname is attached to another Worker and the claim
  allowed it: the stage's own earlier Worker (the recorded `service`), or an adoption. Retried, bounded:
  10007 after an upload; 100116 after a detach. 100117 is reported with advice: delete the hostname's
  DNS records, or use a route.
- **Delete**: by recorded id, else by hostname. 100114 and 404 are success.
- **Nuke**: rank 0. Listed from `GET /workers/domains`: domains whose `service` is one of the stage's
  tagged Workers.
- **`dev`**: nothing.

### The fake account

`tests/support/mod.rs` gains zones, DNS records, KV namespaces, routes and domains, and enforces:
- **KV**: unique titles (10014), a title present and at most 512 characters (10019, 10010), 10013 for
  an unknown id, a paged listing, and an upload that binds an unknown namespace refused (10041).
- **Zones**: the `name` and `account.id` filters. It holds a zone of another account, which no listing
  may return.
- **Routes**: a pattern that includes its zone's name and breaks no wildcard rule (10022), a pattern
  unique in its zone, a script that exists (10019), `PUT` replacing both fields, 10009 for an unknown id.
- **Domains**: a hostname inside a zone of the account, one Worker per hostname (100116 unless
  overridden), a hostname with a DNS record refused (100117), a service that exists (10007), a `PUT` of
  the same hostname and service answering the same id, 100114 for an unknown id.

Where Cloudflare's behaviour is unknown (deleting a bound namespace, deleting a routed Worker), the
fake takes the stricter reading until the live run says otherwise: it refuses.

## Part 2: `WorkerScript` on the Workers API (M24.1)

### The spike

One run on the real account, with the user's agreement for that run, before any provider code. A
throwaway stack: a JavaScript Worker with a counter Durable Object, uploaded through the scripts API as
0.1.1 does, then driven through the Workers API with plain requests. Under 100 Durable Object rows.
It answers:

1. Is the Worker visible at `/workers/workers/{name}`, with its tags? Does a version posted to it
   deploy, and does the counter keep its count and its namespace id?
2. Does `POST …/versions?deploy=true` apply an `exports` map: a first upload that creates a class and
   binds it; a rename with its tombstone; a delete; each step of a transfer? Where does
   `exports_reconciliation` come back, and does 100402 keep its scenarios?
3. Is a `secret_text` binding left out of a version dropped, or kept as the scripts upload keeps it?
4. Does a version's JSON body take the bank's modules (1.5 MB of wasm, 2 MB as base64)?
5. Does a `PATCH` change only what it sends, and do a Worker's tags survive a version?
6. Does a version read report a Durable Object binding's `namespace_id`, which the vault check needs?
7. Can gesta 0.1.1 still upload over a Worker the Workers API has versioned?
8. Does `DELETE …?force=true` still answer 10064 while a queue consumer detaches?

Answers 1 and 2 decide whether M24.1 goes ahead. The rest shape it.

### The flow, if the spike passes

| Today | Then |
|---|---|
| `GET /workers/scripts/{name}/settings` | `GET /workers/workers/{name}`, the active deployment, and its version |
| `GET /workers/scripts` (etag, tags) | `GET /workers/workers` (tags); the deployed version's id replaces the etag |
| `PUT /workers/scripts/{name}`, multipart | `POST /workers/workers` once, then `POST …/versions?deploy=true` |
| `GET`, `POST …/subdomain` | The Worker's `subdomain` |
| `DELETE …/secrets/{name}` | Not needed if a version's bindings are the whole set; kept otherwise |
| `DELETE /workers/scripts/{name}?force=true` | `DELETE /workers/workers/{id}?force=true` |

`reconcile` stays one observe, ensure, sync flow:
1. **Observe** the Worker by name, and its deployed version. Claim it by its tags.
2. **Ensure** it exists: `POST /workers/workers` with the name and the five tags. A create whose answer
   was lost meets 10040 on the retry, reads the Worker, and finds its own tags.
3. **Sync** its settings (tags, observability, workers.dev) when they differ.
4. **Upload** one version with `deploy=true`: modules, bindings, compatibility settings and the
   `exports` map `classes::plan` already computes.

A repeated upload makes one more version and deploys it. That is harmless: Cloudflare keeps the 100
most recent, and M17's class steps already tolerate a repeated upload.

`WorkerScriptAttrs` gains `id` and `version_id`, both `#[serde(default)]`. `etag` is no longer written
and joins `UNOBSERVED`, so a row from 0.1.x shows no drift. `tagged_scripts` reads the Workers listing.

A Worker deployed by 0.1.x moves at its next changed deploy: the flow finds it by name, claims it by
its tags and uploads a version. An unchanged Worker is not touched.

### If the spike fails

`WorkerScript` stays on the scripts upload. PLAN.md records what the Workers API lacks under "Waiting:
on others", and M24.1's record is the spike's findings. Two upload paths, one for class changes and one
for everything else, would double the fault surface to leave an endpoint that has no end date.

## Compatibility

- **API, `gesta-iac-cloudflare`** (breaks for code that matches or builds these in full; 0.2.0 already
  carries breaks): `Binding` gains `KvNamespace`; `Request` gains its scope; in M24.1,
  `WorkerScriptAttrs` gains `id` and `version_id`. Three resources and their providers are added.
- **Stored data.** No object schema change: `SCHEMA_VERSION` stays 12. IaC state rows are unchanged in
  format; new attr fields default when missing.
- **Tokens.** A stack that declares none of the new resources needs no new permission. KV needs Workers
  KV Storage Write; routes and custom domains need Zone Read, and routes Workers Routes Write.
- **`gesta-core`, `gesta-host`, the `Provider` trait and the engine**: untouched. Nuke, drift and
  adoption already work over any registered provider.
- Minimum Rust version and Worker toolchain: unchanged.

## The bank

The bank deploys as before. Set `BANK_HOSTNAME` and `bank-infra` adds a `CustomDomain` for it and
outputs its URL beside the workers.dev one. The bank has no use for KV; the providers' live stack
carries the namespace.

## Verification

**Offline.**
- Unit tests: zone inference (apex, subdomain, two zones where one's name ends the other's, wildcard
  hosts, another account's zone), pattern and hostname checks, each provider's `diff`.
- A new script for the sweeps, as Hyperdrive has: v1 (a namespace, a Worker binding it, a route, a
  custom domain) → v2 (the namespace renamed, the route's pattern changed, the Worker replaced under a
  new fixed name so the route and domain follow it) → v3 (a new hostname, a pinned zone) → destroy.
  Every request failed before and after it takes effect, every state write crashed, plain and sealed.
  Each run converges on the unfaulted result with nothing duplicated or left behind.
- `tests/drift.rs`: a read after each deploy equals the stored attrs; a namespace renamed and one
  deleted, a route's script changed, a domain detached, all found and repaired by `deploy --refresh`.
- `tests/nuke.rs`: without state, nuke lists the namespace by name and the route and domain through
  the stage's tagged Worker, in rank order, and leaves another stage's.
- Adoption: a fixed title, a pattern and a hostname already in the account are refused, then taken
  with `--adopt`; a pattern and a hostname that point at another Worker are never taken without it.
- Mutation checks, each restored with a fresh modification time, results in the record:

  | Mutation | Expected to fail |
  |---|---|
  | a namespace under a fixed title counted as the stage's | the adoption test |
  | a route found by pattern counted as the stage's whatever its script | the hijack test |
  | `override_existing_origin` always sent | the hijack test, for domains |
  | a route's 404 on delete treated as an error | the fault sweep |
  | zone inference taking the shortest match | the zone unit test |
  | zones listed without the account filter | the other-account test |
  | a rename planned as a replace | the sweep's v2 (the id must not change) |
  | the upload not retrying 10041 | a new-namespace-binding test |
  | routes listed for nuke whatever their script | the nuke tests |
  | the claim skipped before a route's `PUT` | the appeared-after-the-plan test |

- The ladder's offline rung, the site's check and build.

**Under `wrangler dev`.** No runtime code changes. The bank's suites on a port in 8810 to 8819, and a
`dev` run of a Worker that reads and writes its KV binding.

**The real account**, each run agreed first, never alongside another agent's:
- **KV**: the providers' live stack gains a namespace bound to its Worker, which writes a key and reads
  it back. v2 renames the namespace; the id and the key stay. Destroy leaves no namespace with the
  prefix. No Durable Object rows beyond what the test already writes; two KV writes of the 1,000 a day.
- **Zone lookup**: a route in a zone the account does not have fails at plan with the provider's error.
  Free, and needs only Zone Read.
- **Routes and custom domains**, when `GESTA_LIVE_ZONE` is set: a Worker with a custom domain on
  `{prefix}.{zone}` and a route on the same host; both read back, drift repaired after an out-of-band
  change, the domain fetched over HTTPS once its certificate is issued, the Worker replaced with both
  following, nuke without state, destroy. Then the zone's routes, domains, DNS records and certificate
  packs are listed for the prefix. No Durable Object rows.
- **M24.1**: the spike; then the providers' live tests, the class lifecycle test and the bank's deploy,
  e2e and destroy, sized under `wrangler dev` first.

## Docs

- New provider pages: `kv-namespace`, `route`, `custom-domain`. Updated: `worker-script` (the KV
  binding; in M24.1 its API calls and attrs), `domain-worker`.
- Infrastructure: adopting (who owns a route or domain), nuke (what is listed and how), drift, local dev
  (KV), stacks and resources.
- `reference/limits.mdx`: titles, 1,000 namespaces, 1,000 routes and 100 custom domains a zone.
- `start/install.mdx` and the README: the token's permissions by resource.
- AGENTS.md: the repository map's provider list, and "touch only what gesta created" for routes and
  domains. Small edits.
- PLAN.md: M24 moved to done with its record; M24.1 added; the risk about the scripts API updated.
- The records: `docs/milestones/m24-cloudflare-coverage.md`, then `m24-1-workers-api.md`.

## Build order

1. Zone-scoped requests and `zones.rs`, with the fake's zones.
2. `KvNamespace`, its binding, `dev`, and the fake's KV.
3. `Route`, then `CustomDomain`, with the fake's routes, DNS records and domains.
4. The sweep script, drift, nuke and adoption suites; mutation checks.
5. Docs, the bank's `BANK_HOSTNAME`, the record. Merge `origin/main`. Pull request 1.
6. The spike, once agreed. Then M24.1 or its record.

## To verify while building

On the real account, in the runs above:
- KV: the code a duplicate title returns on `PUT`; whether a bound namespace can be deleted; how soon a
  new namespace is visible to an upload.
- Routes: the code for a duplicate pattern; whether the listing pages; what deleting a routed Worker
  does to its routes.
- Custom domains: whether `zone_id` may be left out; whether `override_existing_origin` moves a
  hostname in one call; whether a detach removes the DNS record; how long 100116 lasts after it; what
  deleting a Worker does to its domains.
- Whether a route and a custom domain on one host both serve.
- Everything "The spike" lists.
