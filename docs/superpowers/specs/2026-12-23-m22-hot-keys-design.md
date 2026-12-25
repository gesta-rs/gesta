# M22 design, part 2: hot view keys

Status: approved 2026-12-23; built, and corrected where the build differs (the
[record](../../milestones/m22-hot-keys-long-histories.md) lists each deviation). Roadmap entry: `docs/PLAN.md`, **M22**. This spec
refines that entry's first bullet; where they differ, this spec wins and PLAN.md is updated to
match. Part 1, compaction, is `2026-12-23-m22-compaction-design.md`. Both parts share one branch,
one bump of `SCHEMA_VERSION` to 13, one record and one pull request. This part is built second.

## Decisions

| Question | Decision |
|---|---|
| The approach | Both, each for what it fits (chosen with the user, 2026-12-23): **relays** carry a key's frames to more watchers, and a **split view** spreads a key's writes over objects. |
| What every key gains | A delivery batch applied in one transaction, and an overloaded object retried without counting an attempt. |
| Where a watcher connects | To a relay, picked by the Worker. The URL, the frames and the cursor do not change. |
| How a relay hears | The key calls it after each change. A relay never holds a socket to the key. |
| How a key is split | By source: each source's events for a key go to one of `P` **partitions**, each a view key in every respect. |
| Where a split key is read | At its **root**, the key's own object, which combines the partitions' states with the view's `combine`. |
| What a split view gives up | Order across sources. It must be `unordered()`: no causal marks, no parking, no decision groups. |
| Changing `P`, or splitting an existing view | Refused. A view is split from its first deploy, with a fixed `P`. |
| Rows | A frame through a relay writes none. A partition's report writes about 3, at the root, and one report covers every event since the last. |

Facts that shaped these (2026-12-23):

- `Host::receive_all` applies each delivered item in a transaction of its own. Each decodes and
  encodes the state, and a push pass follows each. A batch never spans sources.
- A call to an object that fails in transport is reported `failed` and retryable, which counts
  an attempt (`host.rs`, after `call`). Cloudflare refuses calls to an overloaded object this
  way, so ten refusals dead-letter an event. D1's lanes already treat `overloaded` as
  unavailable (`projections.rs`).
- A state frame is a function of the object's point, state and `merging`. The cursor is the
  point. The push pass reads every socket's attachment, and an object refuses sockets past
  `GESTA_WATCH_MAX_SOCKETS` (1,000). Cloudflare's cap is 32,768.
- Hibernation holds only for sockets an object serves. An outgoing socket keeps the object in
  memory ([WebSockets](https://developers.cloudflare.com/durable-objects/best-practices/websockets/)).
- An invocation may hold 6 outgoing calls at once, and make 1,000 to Cloudflare services on the
  free plan ([limits](https://developers.cloudflare.com/workers/platform/limits/)).
- One object takes about 1,000 requests a second, fewer with writes. Cloudflare's advice is to
  shard ([rules](https://developers.cloudflare.com/durable-objects/best-practices/rules-of-durable-objects/)).
- A model is one Durable Object class. A new kind of object needs no new class and no change to
  `gesta-iac`.
- A view key may hold any character. An object's name is at most 1,024 bytes.
- A token resolves at a key from `gesta_checkpoints` and `gesta_rewritten_at`.
- An `unordered()` view's deliveries carry no marks. Its keys park nothing and form no groups.
- A key applying one live event writes 4 rows (inbox 2, checkpoint 1, meta 1), 5 for a new
  source. The sender writes 3 per event per target. A watch writes none (M16).

## Part 1: every key

### One transaction a batch

`Object::receive_batch(conn, items, now)` applies a delivery's items in order in one
transaction. A view key or partition decodes its state once and encodes it once.

- An item that fails rolls the batch back, and the items are applied one transaction each, as
  today. So outcomes, parking and dead letters do not change.
- A `Decide` item is driven on its own, as today.
- One push pass follows the batch. A state watcher receives the state after it. An events
  watcher receives every event, as before.
- A redelivered batch finds its events applied and writes nothing.

Expected: 2 rows an event and 2 a batch, from 4 an event. The record gives the measured figure.

### Overload

A call Cloudflare refuses because the object is overloaded reports `Unavailable`: no attempt is
counted, and the lane backs off, doubling to `max_backoff`. A timeout still counts an attempt.
Memory gains the fault (`Faults::overloaded`).

## Part 2: relays

```rust
.view::<OwnerBalance>(|v| v.of::<Account>().relays(8))
```

`relays(n)`, 1 to 64, gives each key of the view `n` **relays**: objects
`{Model}.relay:{View}/{n}/{key}` that hold watchers' sockets and no tables.

### Opening a watch

- `GET /watch/view/{view}/{key}` in state mode goes to one of the key's relays, picked at random
  by the Worker. A relay at its socket cap answers 503 with `Retry-After`, and the retry picks
  again.
- The relay accepts the socket and keeps its cursor and deadline in the attachment, as a key
  does. It closes sockets with `4001` at `GESTA_WATCH_MAX_AGE_MS`, as a key does.
- A relay that does not hold the key's latest frame **joins**: it calls the key, which records
  it in `gesta_relays` (1 row, once) and answers its point, state and `merging`.
- `after={token}` rides the join. The key waits as a read after a token does, and its answer
  says whether it caught up.
- An events watch goes to the key itself, as today.

### Pushing

After a transaction that wrote, the key calls each registered relay with its point, state and
`merging`. The relay plans each socket's frame from the attachment, with the code a key uses.

- One push is in flight per relay. The next carries the latest state, so states a relay never
  saw are skipped, as a key skips them for a slow socket.
- An invocation that changed the key ends only when each relay has acknowledged that point, or
  failed. A push waits at most `GESTA_PUSH_MS` (2,000), and a report twice that.
- A relay that failed is pushed again by the key's alarm, with backoff. This is the only row a
  push writes.
- The first invocation after a key starts ends with a push to every registered relay. So a key
  that stopped between its commit and its push repairs it when its sender retries.
- A relay answers with its number of sockets. With none, the key removes the registration,
  unless the relay joined again meanwhile: each join carries a number that grows, and the
  removal names the one it saw.

A relay keeps the latest frame in memory only. After it hibernates, the next push or join
brings it back.

### What holds

- A watcher's frames are in cursor order. Its last frame is the key's state once the key is
  quiet and its relays reachable.
- A cursor resumes at any relay of the key, or at the key.
- A decision's group reaches watchers whole: the key pushes after the group's one transaction.
- With `n` relays a key holds `n × GESTA_WATCH_MAX_SOCKETS` state watchers: 8,000 at `relays(8)`.

## Part 3: split views

```rust
.view::<BankTotals>(|v| v.of::<Account>().unordered().split(4))

impl Combine for BankTotals {
    fn combine(key: &str, parts: &[Self::State]) -> Self::State { … }
}
```

`split(p)`, 2 to 64, needs `V: Combine` and `unordered()`. The builder refuses it with
`keyed_by_source()`.

- `combine` is pure. It is given every partition's state, in order: `initial(key)` for one that
  has applied nothing.
- **The contract.** Combining the partitions' states must equal folding every event at one key.
  Sums, counts, sets, maps by source and the top `N` hold. Anything that depends on the order of
  two sources' events does not.

### Partitions

A key's partition `p` is the object `{Model}.part:{View}/{p}/{key}`. It is a view key in every
respect: inbox, checkpoints, archive, refold, merge, notices and recalls.

- A source sends its events for a key to partition `hash(stream) mod P`, with the directory's
  hash. A source always reaches the same partition, so its order and the inbox's exactly-once
  hold as they do at a key.
- A partition records `P` at its first write, and refuses a message routed under another
  (409 `SplitChanged`, not retried).

### The root

The root is the key's own object, `{Model}.view:{View}/{key}`. Reads, tokens, watches and relays
reach it as they reach any key. It holds no inbox.

- `gesta_parts` holds each partition's last **report**: revision, version, rewrites, `merging`
  and state.
- A report with a version the root already holds is acknowledged and writes nothing. Any other
  replaces the partition's row, recombines, stores the state and adds 1 to the root's version.
- The root's point is its revision, its version and the sum of the partitions' rewrites. Each
  only grows, so a state watch's cursor works as at a key.
- A root refuses events, and a key that has applied events refuses reports (409 `NotSplit`). So
  a view that gains or loses `split` after its first deploy fails loudly, in dead letters.

### Reports

A partition reports to the root by a direct call, carrying its current state.

- An invocation that changed a partition ends only when the root has acknowledged that version,
  or the call failed. One report is in flight per partition, and the next carries the latest
  state: under load one report covers many events.
- A report that failed is sent again by the partition's alarm, with backoff.
- The first invocation after a partition starts ends with a report. So a partition that stopped
  between its commit and its report repairs it when its sender, or its alarm, retries.
- A partition writes no row for a report. The root writes about 3: the partition's row, the
  state and the version.

### Tokens

A read after a token at a root asks the partition of each mark. The partition waits as a key
does and answers its version. The root is caught up once it holds a report at that version or
later from each. A rewrite's mark is answered the same way.

### Revisions

A `REV` bump refolds each partition, as a key. A root that finds a row of an older revision asks
that partition for a report, and answers `Refolding` (503) until every row is current.

### Cost

For one event reaching a split key, with a warm partition:

| | Rows |
|---|---|
| Sender | 3, as today |
| Partition | 2, and 2 a batch |
| Root | about 3 a report: one per event on an idle key, near none under load |
| A new key | 20 for each partition its sources reach, and 20 and a table for the root |

Declare `split` for a view with few keys that many sources feed. A view with many quiet keys
pays for `P` objects at each.

## Part 4: what each guarantee becomes

- **Exactly-once inboxes.** Held per partition, unchanged. A report is idempotent by version. A
  push is idempotent by cursor.
- **Consistency tokens.** A read after a token at a root shows the event: the partition applied
  it and the root holds a report at least that new. At a relay, the join waits at the key.
- **Decision groups.** A split view is unordered and has none, as M13 states for unordered
  views. One event is never shown in part. An ordered key's groups reach relays whole.
- **Watch cursors.** Unchanged in form. A watcher resumes at any relay without a gap. A split
  view has no events watch (404): a root holds no inbox.
- **Refolds.** Per partition. The root follows by reports.
- **Backfills.** A partition merges or streams as its view's path says, and a run counts
  partitions as it counts keys. A root reports `merging` while any partition does.
- **Forgets.** Boxes sit in partitions' inboxes and states, in the root's rows and in relays'
  memory. A forgotten key opens none of them.
- **Rewrites and deletes.** An instance's notice, and a recall, go to the partition its events
  went to: the route is the same function of the source, and `P` cannot change. The partition
  patches, refolds and swaps as a key does, then reports. The root's row for it is replaced, so
  the root's state and the relays' frames follow. The root and the relays hold no event, only
  state derived from a partition's, and no notice is sent to them.
- **Compaction.** A partition is a holder as a key is.

## Part 5: schema, wire and API

**Schema 13**, with part 1. New lazy groups, no table altered:

- `Relays` (view keys and roots): `gesta_relays`.
- `Split` (partitions): `gesta_split`.
- `Parts` (roots): `gesta_parts`.

A relay creates no tables.

**Wire.** New object routes: join, push and report. No `Message` changes.

**API**, for the 0.3.0 notes:

- New: `ViewBuilder::relays` and `split`, `Combine`, `ObjectKind::Part` and `Relay`,
  `Object::receive_batch`, `Faults::overloaded`, `GESTA_PUSH_MS`.
- Breaking: `ObjectKind` gains two variants. `HostError` gains `SplitChanged` and `NotSplit`.
- Unchanged: `Domain`, `Watch`, `Watcher`, `Http` and every client route.

`GET /_gesta/hot/{view}/{key}` answers a key's relays, and a root's partitions with each one's
reported version and age.

## Verification

### Offline

- **Suites** in `gesta-memory/tests/hot_keys.rs`: a batch equals its items one by one; a batch
  with a failing item; overload counts no attempt; a watcher through a relay, resumed at
  another; a relay's cap; join with a token; a split view equals the same view unsplit, for the
  same events; reports lost, repeated and out of order; a `REV` bump; a rewrite, a delete and a
  recall at a split key; `SplitChanged` and `NotSplit`; a split view backfilled.
- **Crashes.** A key around its push, a partition around its report and a root around its
  apply, each before and after. Every run ends with the root's state equal to the combination,
  and every watcher's last frame equal to the key's state.
- **The explorer.** Searches that fail with the mechanism removed:
  - a split key under every schedule: each state read is a combination of one prefix per
    partition, and the last is the combination of every event;
  - a read after a command's token at a split key shows the command's event;
  - a rewrite racing reports: once quiet, no object stores the erased value, the root included;
  - a watcher through a relay with lost pushes: its cursors only grow, and its last frame is the
    key's state;
  - a relay leaving as a watcher joins: no relay with a socket is left unregistered.
- **Mutation checks**, each restored with a fresh mtime: a batch committed up to a failed item;
  overload counted as an attempt; the push on start removed; a failed push not retried; the
  removal of a registration ignoring the join number; a report applied whatever its version;
  the report on start removed; a notice routed by another hash; `P` not checked; the root's
  token answer ignoring the partition's version; a root readable while a row is of an older
  revision.
- **Conformance**, in memory and over HTTP, calm and with faults: a relayed view's watchers
  converge; a split view answers the combination; a token read at a split key; a rewrite at a
  split key.

### Under `wrangler dev`

With `GESTA_ROW_LOG`, on ports 8830 to 8832:

- 1,000 sources sending 10 events each to one key, unsplit and at `split(8)`: rows an event,
  events applied a second, reports sent, attempts counted, dead letters (none).
- 2,000 state watchers over `relays(4)` with `GESTA_WATCH_MAX_SOCKETS=600` (500 leaves no room for an
  uneven spread): time to open, time
  for one change to reach all, rows written (none).
- The same under `GESTA_FAULT_DELIVER` and `GESTA_FAULT_ACK` at 0.3.

### Real account

Last, with the user's agreement for that day, in the stage part 1 uses: 40 accounts feeding
`BankTotals` at `split(4)`, 400 watchers over `relays(2)`, a deposit timed to all of them, then
destroy. The run is sized under `wrangler dev` first. With part 1's run it stays under 50,000
measured rows, in one day.

## The bank

Behind the feature `totals`, so the bank's measured baseline stays:

- `BankTotals`, one key (`bank`): accounts open and money held, summed by `combine`,
  `unordered().split(4).relays(2)`.
- Stories, a search (deposits racing reports and a watcher) and an e2e test.

## Docs

- New: concepts/hot-keys, how-it-works/relays-and-split-views, guides/scaling-a-view.
- Updated: views, watches (concept and how it works), delivery and lanes, consistency tokens,
  decisions (what unordered views see), rewriting history, limits, status codes, the generated
  configuration and HTTP references, AGENTS.md (relay, split view, partition, root, report),
  and PLAN.md's top risk 4.

## Not in this part

- An ordered view's key stays one object. It gains the batch, the overload rule and relays.
- A source that is itself hot: one aggregate instance is one object.
- Relays of relays. One level holds 64 × 32,768 sockets at the platform's cap.
- Relays for an aggregate's watch or an events watch.
- Splitting some keys of a view and not others.

## Build order

1. The batch and the overload rule, with their suites.
2. Relays: the kind, join and push in `gesta-host`, memory's steps, then Cloudflare.
3. Split views: `Combine` and the builder, partitions and routing, the root, reports, tokens.
4. The explorer and conformance, then the bank, then the docs.

## To verify while building

- That workers-rs surfaces Cloudflare's overload refusal in a form the host can tell from other
  transport errors.
- That a request's push and report calls, awaited before its response, do not hold the object's
  input closed to other deliveries.
- The directory hash's spread modulo small `P`.
- What a root's `combine` costs at `P = 64` with states near the value cap, and whether the
  limit should be lower.
