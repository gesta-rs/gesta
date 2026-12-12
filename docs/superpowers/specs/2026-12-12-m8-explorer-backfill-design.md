# M8 design: interleaving explorer, directory, catch-up and backfill

Status: approved 2026-12-12. Roadmap entry: `docs/PLAN.md`, **M8**.
This spec refines that entry; where they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| Transport | Mixed. Anything that changes state travels as an outbox message: listings, passes, reports, feeds, `Go`, `Merged`. Page pulls are synchronous, read-only calls. |
| Who scans a source's history | The source itself, in bounded background steps. Commands commit between steps. |
| How a multi-source key gets its history | The source pushes each key the first `feed_page` events of its share; the key pulls the rest. |
| Who skips the merge | Views declared `keyed_by_source()` and projections take the stream path: history streams down the source's lane, then the source switches to live. |
| The explorer | Fine-grained steps, stateless re-execution, bounded depth-first search with sleep sets, iterative deepening, seeded random walks, replayable traces. A separate `Explorer` API, not `Story::explore`. |
| Relays | Directory nodes relay. There are no relay objects. |
| What starts a run | A source that finds a target lagging, and an admin route. Both send `Begin` to the consumer's one run object, which inserts the run only if it is absent. |
| Rebuilding a consumer from its sources | Rename it: a new name is a new consumer. Generations stay deferred; target ids leave room for them. |
| What lists itself | Aggregate instances only, the only sources. |
| The directory's shape | Fixed: 16 children per level, instances list at depth 2, a leaf splits past 256. No link messages. |
| Consumers that exist at the upgrade | The schema v4 upgrade marks every target of the running build live, and existing view keys `done`. Deploy M8 before adding a consumer that needs history. |
| New instances and merge targets | A new instance holds its deliveries to a merge target until its leaf (or the run) says the barrier has passed, so a key never applies new events before older history. Found in spec review. |
| Where a holding source holds | In its own storage (`crucible_held`), not at the key. Decided while building part 4: holding at the key cost every new instance a `Held` delivery, a `Go`, a merge alarm and a `Merged` per key, forever, and made hot keys buffer for thousands of new instances. Held at the source, the deliveries leave as plain ones once the barrier has passed. |
| The CLI | Runtime first. `directory seed` and `backfill start\|status` land after M7 merges into `main` and this branch takes `main`. M8's close waits for M7. |

## Part 1: targets and catch-up cursors

### Targets

A target is a consumer that a source delivers to: `view:{Name}` or `projection:{Name}`. The format leaves room
for a generation suffix (`view:{Name}#2`) later. Each target takes one path:

| Consumer | Path |
|---|---|
| A view declared `keyed_by_source()` | **stream**: the source sends its history down its outbox lane, then switches the target to live |
| A projection | **stream**, per source, down its database lane (`d1:NAME`; any projection lane, so M15's sinks reuse it) |
| Any other view | **merge**: discovery, the barrier, a k-way merge at each key (part 4) |
| A policy | never backfilled: it acts on new events only |

### Cursors

Each aggregate instance keeps one row per target in `crucible_routed`:

```sql
CREATE TABLE crucible_routed (
    target TEXT PRIMARY KEY,
    state TEXT NOT NULL,       -- 'lagging' | 'holding' | 'live'
    seq INTEGER NOT NULL,      -- holding or live: the version routed through
    through INTEGER NOT NULL   -- lagging: the history position discovery has reached
)
```

`holding` is live for a merge target before the source knows its run's barrier has passed: its live deliveries
wait in `crucible_held` (part 4). A stream target is never holding: it goes from `lagging` straight to `live`.

### At commit

`before` is the version before the commit. For each target of the running build that reads this aggregate:

- **No row, `before` = 0, a stream target:** insert it live. There is no history to miss.
- **No row, `before` = 0, a merge target:** insert it holding. The instance has no history, but a key it reaches
  may still be waiting for other sources' history (part 4, "New instances during a run").
- **No row, `before` > 0:** insert it lagging from 0.
- **Holding or live, `seq` = `before`:** route as today (into `crucible_held` when holding), then set `seq` to the
  new version (one small `UPDATE` per target per commit).
- **Holding or live, `seq` ≠ `before`:** commits ran on a build that did not route this target (a rollback, or a
  consumer removed and added back). It turns lagging from `seq`; a holding one drops what it held, which was never
  sent, and turns lagging from where its discovery ended.
- **Lagging:** drop its deliveries from the outbox: discovery will read those events from history. If no
  discovery is running for it, schedule one and queue `Begin` to the consumer's run.

The receipt's token marks are computed **before** lagging targets' deliveries are dropped. A read after the token
waits until backfill has applied the write.

An alarm on a build with a lagging target, or a target with no row on an instance with history, starts discovery
the same way. An instance whose outbox has anything pending always has an alarm due, so a lagging source cannot
stall unnoticed.

### The switch to live

The discovery step whose page reaches the version sets the target `live` (stream) or `holding` (merge) with
`seq` = version, in the same transaction as it stages that page. Everything it staged is ahead of every later
live delivery in each outbox lane, so the consumer sees no gap and no overlap.

## Part 2: discovery and the stream path

### Discovery

A background job, `discover`, in the source. One step is one transaction:

1. Read the next page after `through` with the M6 reader (`history_page`): up to `discover_rows` local rows, or
   an archived segment, fetched from R2 between transactions and then read in chunks of `discover_rows`.
2. Upcast each event (`decode_stored`), as refold does, so consumers get the current shape.
3. Route it for this target only: `keys` for a view, `project` for a projection. Both are pure functions of the
   envelope, so history routes exactly as live routing would have.
4. Stage the result: outbox rows for a stream target, feeds for a merge target (part 4).
5. Advance `through`. The step that reaches the version switches the target (part 1).

An aggregate's history position is its event `seq`. Positions never move, so archiving may seal a range
discovery has not reached: the reader returns it as an archived page.

The alarm runs the drain, then refold, then discovery, then archiving. On Cloudflare discovery loops within the
alarm's budget, as the drain does. A source that does not know a target (an older build) answers a pass for it
with a deferral (no attempt counted), so the sender retries until the build arrives.

### Flow control

A step stages only while the target has fewer than `discover_rows` rows pending in the outbox. It checks the
storage budget as a commit does; at the high watermark discovery pauses, without failing, until the drain or
archiving makes room. A source holds about two pages per target it is backfilling, however long its history.

### The stream path

A keyed view's key, or a projection's lane, receives plain deliveries in `seq` order. To the consumer, backfill
looks like a slow live feed: checkpoint dedupe, the projection fence (per `(projection, stream)`, so a new
projection never collides with another on the same database) and token waits work unchanged. A rollback gap
refills the same way, from the stale `seq`.

### `keyed_by_source()`

`ViewBuilder::keyed_by_source()` declares that each key is fed by one source: the event's own stream.

- The builder refuses it on a view that reads more than one aggregate (a `DefinitionError`).
- A key other than the event's stream id fails the commit (or the discovery step) with 500, naming the view. A
  wrong declaration would otherwise break ordering silently.

`AccountSummary` declares it.

## Part 3: the directory and runs

### Object kinds

Two new kinds, hosted by framework code in the model's one Durable Object class, with no domain code:

| Kind | Tag | Name |
|---|---|---|
| Directory node | `dir` | `{Model}.dir:{Aggregate}/{path}`: `Bank.dir:Account/` (root), `Bank.dir:Account/3f` |
| Run | `run` | `{Model}.run:{view\|projection}/{Name}`: `Bank.run:view/OwnerActivity` |

`Model::contains` accepts them for the model's aggregates and consumers.

### The directory

One tree per aggregate type. A path is a prefix of the instance's hash: FNV-1a over the UTF-8 bytes of
`{aggregate}/{id}`, mixed with murmur3's finalizer, as 8 hex digits (Alchemy's `hashOf`).

- **Listing.** An instance's first commit queues `List` to its depth-2 node, `dir:{Aggregate}/{h0h1}`, through
  its outbox: retried, and applied once. It names the merge targets the instance is holding for, with their
  plans. Instances that predate M8 are listed by the v4 upgrade on first touch; `directory seed` reaches the ones
  never touched (part 6).
- **Splitting.** A node that lists more than 256 instances splits into 16 children by the next hex digit, up to
  8 digits. It forwards later listings to the child. A split job moves its rows a page at a time: it queues
  `List { moved: true }` to the child and deletes the row in the same transaction. A walk forwarded to that child
  later travels in the same lane, behind the move, so it cannot overtake it. A walk that reached the node before
  the move poked the row there.
- **Shape.** The root and depth-1 nodes always have 16 children, and a split node has 16 more. A walk never
  waits for a link, so a fresh node cannot be missed. Each walk visits 273 nodes per aggregate type; an empty
  leaf answers at once and writes nothing.
- Depth (2), leaf size (256) and the hot-key threshold (part 4) are constants in production: changing the depth
  once nodes exist would strand every listing. `Limits` shrinks them in memory only, for the explorer.

### Runs

One run object per consumer. `Begin { plan }` inserts the run if it is absent. The plan is the target, its path
and the aggregate types it reads. A `Begin` with a different plan is answered `changed`: the consumer's
definition changed under the same name, and it must be renamed. Repeated `Begin`s find the row and answer the
run's state. `Begin` comes from:

- a source with a lagging target (part 1);
- a leaf that lists an instance holding for a merge target whose run it has seen no pass of, once per leaf and
  target, so a merge target always gets a run, even on a stage with no history;
- the admin route.

A run moves in **passes**, sent down the tree and reported back up:

| Pass | Down the tree | A source reports when |
|---|---|---|
| `discover` (every target) | each node forwards `Pass` to its children and its listed instances | the target is live or holding, and everything it queued for the target is delivered |
| `go` (merge targets) | each node records that the barrier has passed; each source sends `Go` to every key in `crucible_fed` and stops holding (the target turns live) | each of those keys has answered `Merged` |

- A node records the pass (`crucible_pass`) and what it waits for, then reports up through its outbox once
  every child and instance has reported. Reports carry counts: sources, events, keys, late sources.
- The root of each aggregate type the target reads reports to the run. The run finishes a pass when every root
  has reported, then starts the next or completes.
- An instance poked twice (a walk racing a split) reports to each sender. Duplicates are harmless; a miss is not.
- The outbox drains six lanes at a time, so each node relays to at most six targets at once, as PLAN.md asked.

### Late listings

An instance's `List` can still be in flight when a walk passes its leaf, after failed deliveries.

- Its pending outbox row keeps its alarm due, and an alarm on a build with a lagging target starts discovery
  (part 1).
- A node keeps the passes it has served. A listing without `moved` that arrives after a pass went through is
  poked with each pass the node has served, in order. An instance with history still to discover sends the run
  `Late` at once; when it reports, the node forwards its report to the run directly. An instance with nothing to
  discover (a new one) does the pass's work without involving the run.
- The run counts late sources outstanding and reports `complete` only when none are. A `Late` that reaches a
  complete run reopens it.
- A `Begin` that reaches a complete run (a late source, or a rollback gap) reopens it, and the run answers the
  source `Settled`. A source acts on `Settled` only once its discovery for the target is done and its feeds are
  delivered: it then releases what it held, sends `Go` to the keys it fed, and turns live.
- For a merge target, a source listed after the `go` pass began still feeds its keys. A key that has finished
  merging applies a late feed as it arrives, out of merge order, and the run reports it as a warning. The
  explorer checks that this happens only when a listing was delayed or a rollback left a gap.

## Part 4: the merge

For views not declared `keyed_by_source()`: a key may be fed by several sources.

### Feeds

During discovery the source routes each event with `keys`.

- For each key, it pushes the first `feed_page` (100) events of the key's share in `Feed` messages through its
  outbox, and records the key in `crucible_fed (target, key, pushed, last_pushed, more)`.
- Past `feed_page`, it stops pushing for that key and sets `more`.
- The step that switches the target sends every fed key `FeedEnd { until, more_after }`: `until` is the switch
  point, `more_after` the last pushed `seq` when more remain.

### Held live deliveries

While a source is holding (part 1), its live deliveries to the target wait in its own `crucible_held`, checked at
commit as outbox rows are. When the `go` pass reaches it, or its leaf answers `Settled`, it moves them to the
outbox in order, sends `Go` to the keys it fed, and turns live. A key never sees a held delivery until then.

A key of a merge target is in one of four states:

| State | Enters on | Does with a delivery |
|---|---|---|
| `new` | (start) | a feed: buffers it and turns `waiting`. A delivery: applies it and turns `done`. |
| `waiting` | its first feed | buffers it |
| `merging` | its first `Go` | buffers it; the merge applies it in turn |
| `done` | the merge finishing | applies it at once |

A delivery to a `new` key is safe to apply: it comes from a source past the barrier, and by then every feed has
been delivered, so a key that has none has no history.

### The barrier

The `discover` pass completes only when every source's feeds are delivered. When `Go` reaches a key, every feed it
will be given is in its buffer, late listings aside. The first `Go` starts the merge; each later one is recorded,
so the key knows whom to answer.

### New instances during a run

An instance created while a run is under way has no history, but the keys it reaches may still be waiting for
other sources' history: an owner opening a fourth account while the first three are being discovered. If its
deliveries were plain, the owner's key would apply the new account's events before the older ones.

So a new instance starts **holding** for every merge target (part 1), and its `List` names them:

- If the leaf has seen the run's `go` pass, it answers `Settled`, every time it is asked (the answer rides the
  delivery's reply, and a lost acknowledgement loses it). The instance releases what it held and turns live.
- If the leaf has seen no pass of that run, it sends `Begin` (once per leaf and target) and keeps the instance
  listed: the run's passes reach it like any source.
- Otherwise the run is under way, and its `go` pass reaches the instance in turn.

A new instance's first events therefore wait for one round trip to its leaf, which its listing makes anyway. It
sends no extra message.

A merge view that exists at the M8 upgrade gets one run too, started by the first new instance's leaf. Its sources
are all live, so both passes only confirm it. Until that run's barrier, the view's *new* keys hold the new
instances' events; keys that existed at the upgrade are `done` and apply them at once.

### The merge

Background steps in the key's alarm, up to `merge_rows` (200) applications per transaction. The key keeps
`crucible_feeds (source, until, cursor, more)` and the buffer
`crucible_merge (source, seq, hlc, event)`, keyed by `(source, seq)` and indexed by `(hlc, source, seq)`.

- **Order** is `(hlc, stream, seq)`. Stamps rise with `seq` within a source, so each feed is sorted; a k-way
  merge over the feeds' heads is one total order. Events stored before M6 order by `from_millis(at)`, which
  compares with real stamps.
- **A feed with history left and nothing buffered blocks the merge.** The key pulls its next page first.
- **A feed whose history is used up never blocks.** Its live events merge as they are buffered. Live
  delivery promises no order across sources (causal holds are M10), and live traffic has no end.
- **Each application writes the inbox and checkpoint** as a live delivery does. A buffered event at or below
  the checkpoint is a duplicate and is dropped. Tokens, dedupe and refold work unchanged.
- **Finishing.** When every feed's history is applied, the key applies its remaining buffered events in order,
  queues `Merged` to each source that sent `Go`, and is `done`. A `Go` that arrives later is answered at once.

### Pulls

A synchronous, read-only call to the source (`/pull`), made between transactions:
`{ target, key, after, until, limit }`.

- The source scans at most `discover_rows` history rows after `after`, fetching an archived segment if it must
  and keeping the last one in memory (neighbouring keys pull the same one).
- It upcasts and routes them for this key, and answers up to `feed_page` events, the position it reached, and
  whether it reached `until`.
- History up to `until` never changes, so a retried or lost pull is harmless. The key stores an answer only if
  its `after` is still the feed's cursor.

### Bounds and hot keys

- A key buffers at most feeds × `feed_page` history events, plus the live events that reach it while it is
  `waiting` or `merging`.
- Buffered live events count toward the storage budget. At the high watermark the key defers deliveries (507,
  no attempt counted), which slows the sources' lanes instead of failing them.
- A key with more than 1,000 feeds sends the run `Hot { key, feeds }` once. The run's status lists up to 20, with
  the advice to partition the key (by day, region or hash) and sum the parts on read.

### Reads during the merge

A read returns the applied prefix. A read after a token waits as always: an event counts once it is applied, after
its source stops holding it and the key's merge reaches it. Reads of a key that is `waiting` or `merging` carry `crucible-backfill: merging`.

## Part 5: the explorer

In `crucible-memory`, module `explore`.

### Steps

`Memory` splits an alarm into steps, and a scheduler picks the next enabled one:

| Step | What it is |
|---|---|
| `Deliver(from, lane)` | one lane: planned, delivered, completed. The host gains a drain planned for one lane. |
| `Background(object, job)` | one transaction or fetch: a discovery, merge, refold, archive or split step, or a pass report |
| `Pull(key, source)` | the read-only call, then the key's write |
| `Client(n)` | the scenario's next scripted action, in script order: a command, a read after a token, a backfill start |
| `Upgrade(object)` | the object moves to the scenario's next build, or back. A rollout is one step per object. |

Virtual time moves to the next due backoff when nothing else is enabled. `settle` becomes the default scheduler,
so stories behave as today.

### Faults

Any step may carry one: **fail** (the receiver never sees it), **lost ack** (the receiver commits, the sender
does not hear), **crash before** or **crash after** (memory dropped, SQL kept). This generalizes `Faults` and
`crash_at`, which stay as shorthands.

### Search

- **Stateless re-execution**, as loom does: the scenario is a closure, run from scratch for each schedule and
  driven by a prefix of choices. `Memory` is already deterministic (virtual time, a seeded RNG).
- **Bounded depth-first search** over choices. Bounds: deviations from the default order (client actions when
  enabled, then the oldest due step, then by object name), faults, crashes and depth.
- **Sleep sets.** Steps whose footprints (the objects, database and archive they touch) are disjoint commute;
  only one order is explored. A delivery touches sender and receiver; a pull, the key and the source.
- **Iterative deepening.** Budgets rise from 0, so the first failure reported has the fewest deviations and
  faults.
- **Seeded random walks** for scenarios too large to search; a failing walk is shrunk by dropping faults and
  deviations.
- **Traces.** A failure prints its choices as a short string and a readable step log.
  `Explorer::replay(trace, scenario)` re-runs it exactly.

### Checks, on every schedule

- **Convergence.** After faults stop and the world settles, state equals the fault-free default run: events,
  view states, D1 rows, dead letters.
- **Exactly once.** Each event is applied to each key once, each projection statement once, with no gap across
  the switch to live.
- **Order.** A merge key applies its history in exact `(hlc, stream, seq)` order, and no live event before
  history it is still waiting for; a stream key applies in `seq` order per source.
- **Tokens.** Every scripted read after a token reflects the token's writes.
- **Status.** `complete` holds only when every key reflects all history. A late feed occurs only after a delayed
  listing.
- **Liveness.** Every schedule settles within the depth bound: no merge or pass waits forever.
- **The scenario's own checks**, `Explorer::check(|memory| …)`.

### API

```rust
Explorer::new(bank_domain::definition())
    .limits(Limits::tiny())   // directory depth 1, leaves of 2, every page 2
    .bounds(Bounds { deviations: 2, faults: 1, crashes: 1, depth: 500 })
    .check(|memory| /* … */ Ok(()))
    .explore(|world| {
        world.record(/* history */);
        world.rollout(late_consumers());     // Upgrade steps, one per object
        let receipt = world.send(/* a command */);
        world.read_after(/* a view key */, &receipt);
    })?;
```

`world` calls build the script; the scheduler runs them as `Client` steps. `cargo test` explores the core
scenarios exhaustively within small bounds; `EXPLORE_*` variables widen the bounds and lengthen the walks, as the
`SCALE_*` knobs do for scale runs.

### M8's scenarios

- Commands racing the switch to live, on both paths.
- Three sources feeding two keys with interleaved stamps, pages of 2, so pulls and live events buffered during
  the merge occur.
- A new instance created during a run, reaching a key that is still `waiting`.
- A delayed listing. A split during a walk.
- A rollout and a rollback.
- A crash at every new background step.

## Part 6: admin routes, objects by id, seeding

### Admin routes

Behind `Router::admin(true)`, and in the bank its access key. They are the first admin routes that write; each is
safe to repeat.

| Route | Answers |
|---|---|
| `POST /_crucible/backfill/{view\|projection}/{name}` | `202` the run's status (`Begin`). `409` `changed` if the run's plan differs. `404` for an unknown consumer. |
| `GET /_crucible/backfill/{view\|projection}/{name}` | `200` the run's status: `idle`, `discovering`, `merging` or `complete`; each pass's counts and times; late sources; up to 20 hot keys |
| `POST /_crucible/touch` | body `{ "ids": [...] }`, at most 100. Wakes each object by its id. `200` `{ touched, missing }` |

### Objects reached by id

`Host::object()` takes the name from `state.id().name()`, which is empty for an object reached by id. The host
then reads the name from `crucible_meta`, where every object has recorded it since M2. It reads `crucible_meta`
before `prepare` or any write: an id with no stored name counts as `missing` and writes nothing, so a stray id
never creates an object. A touched object runs `prepare`; an aggregate on schema v3 upgrades, lists itself and
starts discovery for any lagging target.

### Seeding (the CLI, after M7)

- `directory seed --stage <s>` pages through the namespace's object ids with Cloudflare's REST listing of a
  Durable Object namespace, and posts them to `/_crucible/touch` 100 at a time.
- `backfill start|status <view|projection>/<name> --stage <s>` wrap the two backfill routes.
- Seeding is needed only for objects that predate M8 and are never touched again.

## Part 7: schema, wire and config

### Schema v4

One upgrade, applied in place on first touch.

| Table | Object | Holds |
|---|---|---|
| `crucible_routed` | aggregate | per-target cursors (part 1) |
| `crucible_fed` | aggregate | the keys it fed, per target (part 4) |
| `crucible_held` | aggregate | deliveries a holding target keeps until the barrier has passed (part 4) |
| `crucible_feeds` | view key | its state (`new`, `waiting`, `merging`, `done`) and its feeds: `until`, cursor, `more`, `Go` senders |
| `crucible_merge` | view key | the merge buffer |
| `crucible_dir` | directory node | listed instances; the split flag; the targets whose barrier it has seen pass |
| `crucible_pass` | node, run | passes served and what each waits for |
| `crucible_run` | run | the plan, state, pass, counts, late and hot keys |

The upgrade marks every target of the running build live at the object's version, marks an existing view key
`done`, and queues `List` for an aggregate instance with history.

### Wire

- Framework messages travel in the outbox as one new `Message::Control`: `List`, `Settled`, `Pass`, `Report`,
  `Late`, `Hot`, `Begin`, `Feed`, `FeedEnd`, `Go`, `Merged`. The host handles them; domain code never sees them.
- `/pull` is a new internal object route, read-only and capped by `discover_rows` and `feed_page`.

### Config

In `Config`'s table, regenerated into the reference:

| Var | Default | What |
|---|---|---|
| `CRUCIBLE_DISCOVER_ROWS` | 1000 | history rows per discovery step or pull |
| `CRUCIBLE_FEED_PAGE` | 100 | events pushed per (source, key), and per pull answer |
| `CRUCIBLE_MERGE_ROWS` | 200 | events a merge applies per transaction |

## The bank

- **Base build:**
  - `Transfer { to, amount }` on `Account` records `TransferredOut`;
  - a `Transfers` policy sends `ReceiveTransfer` to the other account, which records `TransferredIn`;
  - `AccountSummary` declares `keyed_by_source()`.
- **Feature `late-consumers`**, the consumers that arrive after history exists:
  - `OwnerActivity`, keyed by owner: an owner's 2–5 accounts feed one key (merge path). It lists every event of
    the owner's accounts: the timeline in which a transfer's cause must precede its effect.
  - `AccountTotals`, keyed by source (stream path).
  - `Movements`, a D1 projection on `LEDGER` (stream path), with its migration.

## Verification

### Offline

`cargo fmt --all --check`; clippy with `-D warnings`, native and wasm; `cargo test --workspace`.

- **The explorer, proven on M6 first.** Its scenarios over refold, archive and the drain pass, and a reintroduced
  M6 bug is found.
- **M8's scenarios** (part 5), exhaustive within bounds. The done section records schedules explored and times.
- **Mutation checks**, each caught with a minimal trace:
  - a switch to live one page early;
  - marks computed after the drop;
  - a holding target's deliveries sent at once;
  - `Go` sent before feeds are delivered;
  - a key applying before the barrier;
  - a pull answer accepted at the wrong cursor;
  - a new instance starting live, not holding, for a merge target.
- **Crashes** at every new background step, through `crash_at`.
- **Conformance scenarios**, in memory and over HTTP: the stream path, the merge path, `touch` by id, holding,
  rollout gaps.
- **Bank stories:**
  - the late consumers over history that includes archived segments equal a model that had them from the start;
  - `OwnerActivity` under per-object clock skew lists every cause before its effect;
  - two rebuilds, one under a renamed view, give identical state.

### Under `wrangler dev`

Ports 8797 (conformance Worker) and 8798 (`bank-infra dev --port 8798`), each with a `--persist-to` directory of
M8's own.

- The conformance suite over HTTP, including `touch` by id (the conformance Worker exposes a name's id).
- The bank in two builds: the base build with ~10k accounts, transfers, and a small `CRUCIBLE_ARCHIVE_KEEP` so
  history archives; then a restart with `late-consumers`. Traffic starts backfill by itself; the admin route
  starts it for quiet consumers. The result equals memory's replay of the same history, also with
  `CRUCIBLE_FAULT_DELIVER:0.3` and `CRUCIBLE_FAULT_ACK:0.3`.
- Measured: one discovery step's time (which confirms or changes `discover_rows`), run durations, peak merge
  buffer, the hot-key report.

### The real account

Stage `m8` only, after M7 merges and this branch takes `main`:

1. Deploy `main`'s bank on `m8` and write history.
2. Deploy M8 without `late-consumers`.
3. `directory seed`.
4. Deploy with `late-consumers`; backfill runs.
5. The result equals memory's replay; `backfill status` reports `complete` for each late consumer.
6. `destroy`, then list scripts, D1 databases, queues and R2 buckets through the REST API: nothing with the
   stage's prefix remains.

## Docs

In the same commits as the code:

| Kind | Pages |
|---|---|
| New | `concepts/backfill.mdx` (catch-up, the two paths, runs, the rollout rule, renaming to rebuild); `how-it-works/backfill.mdx` (the guarantees and why they hold); `guides/exploring-schedules.mdx` |
| Updated | `concepts/views.mdx` (drop "planned for M8"; `keyed_by_source()`), `concepts/projections.mdx`, `concepts/ordering.mdx`, `guides/testing-with-stories.mdx` (links the explorer), the tutorial pages that show the bank's account events |
| Reference | `reference/limits.mdx`; `reference/status-codes.mdx` (`202`, `409 changed`); configuration, HTTP and CLI regenerated |
| Project | the README's status line; PLAN.md's done section |

## Build order

Each part passes the offline rung before the next starts.

1. The explorer: steps, the scheduler, faults, search, traces and checks, proven on M6.
2. Catch-up cursors, the switch to live, the stream path, `keyed_by_source()`.
3. The directory, runs and passes, objects by id, the admin routes.
4. The merge: feeds, holding, the barrier, pulls, hot keys.
5. Cloudflare: control messages, `/pull`, the config vars, the conformance Worker, the bank's feature, the
   `wrangler dev` runs.
6. After M7 merges: the CLI's `directory seed` and `backfill start|status`, then the real account.
7. Docs and the done section.

## Out of scope

- Rebuilding a consumer as a new generation, in place or blue/green (rename instead).
- External sinks: M15 reuses the stream path.
- Fan-out for hot keys; symbolic (input) exploration.
- Removing directory entries (M11's `nuke`).

## Deviations from the roadmap entry

- `Story::explore` became a separate `Explorer`: a story asserts one outcome, an exploration properties of all.
- View keys do not list themselves: only aggregates are sources.
- No scanner or relay objects: sources scan themselves and directory nodes relay.
- Cursors are per consumer, not per generation; a `REV` bump does not rebuild through backfill.
- Directory nodes have a fixed shape rather than linking themselves into their parents.

## To verify while building

- That `bank-infra` built from `main` deploys `main`'s Worker, so one state directory (`.crucible/state` in the
  working directory) can drive both builds on the real account.
- Cloudflare's REST listing of a namespace's objects: its paging, and that it lists objects with stored data.
- That reaching a Durable Object by an unknown id, and writing nothing, leaves nothing behind.
- How long one discovery step takes on Durable Object SQLite, at 1,000 rows.
- That `keys` and `project` see the same envelope (`at`, `hlc`, metadata) from history as they did live.
