# M22 design, part 1: compaction

Status: approved 2026-12-23; built, and corrected where the build differs (the
[record](../../milestones/m22-hot-keys-long-histories.md) lists each deviation). Roadmap entry: `docs/PLAN.md`, **M22**. This spec
refines that entry's second bullet; where they differ, this spec wins and PLAN.md is updated to
match. Part 2, hot view keys, is `2026-12-23-m22-hot-keys-design.md`. Both parts share one branch
(`m22-hot-keys-long-histories`), one bump of `SCHEMA_VERSION` to 13, one record and one pull
request. Compaction is built first.

## Decisions

| Question | Decision |
|---|---|
| What replaces the history | A **roll-up**: ordinary events of the aggregate, computed from its state and appended to its log. Folding them from `initial()` must give the state back, or nothing is compacted. |
| What existing consumers do | They keep what they built (chosen with the user, 2026-12-23). The roll-up is delivered to none of them. |
| What a consumer added later sees | The roll-up, in place of the events before it. The removed events are never replayed. |
| Where removed events go | To a **keeper**, a handler the platform is given, in pages, at least once, before each page is removed. |
| How far removal goes | Up to the slowest consumer: never past an event a route has not been sent or an outbox row still carries. |
| A later rewrite or delete | A **recall**: the instance sends the rewrite to every **holder** of removed events, and each runs it over its own copies. |
| Positions | Kept. A removed position reads as a dropped event, as after a delete. The version never goes back. |
| Who starts one | A client call per instance, or the instance itself past a declared count of events. No run over a type. |
| While it runs | Commands keep committing. A rewrite pauses the removal. |
| Policies and sagas | Never hear a roll-up, as they never hear a recorded event. |

Facts from the code that shaped these (2026-12-23):

- A rewrite finds every copy from the old event in the instance's own log: `kit.view_keys(&key,
  old)`, `rewrite_projections(key, old, new)` and `RewriteSink { old, new }`. Nothing records
  which keys an event reached (`gesta_rewrite_reached` is cleared when a rewrite ends). An event
  the instance no longer holds reads as dropped and is skipped, so its copies are never told.
- A rewrite run's late poke reports an instance done without rewriting it when
  `written_only_after(served + max_drift)` holds. `first_written` answers from the `at` of the
  lowest stored event, or 0 if any events segment exists. After a compaction the lowest stored
  event is recent.
- `history_page` answers positions at or below `gesta_meta.floor` as synthetic dropped events,
  and never reads rows or segments there. Discovery, `/pull`, events watches, the background
  refold and the admin events route all read through it.
- The inline refold folds every local row from `initial()`. The background refold starts at
  `(initial(), 0)`. Neither knows a starting point other than the first event.
- `AggregateKit::record` commits events to views and projections and never to policies or sagas.
  Nothing on a stored event says so afterwards.
- A dropped event is delivered to no route: a subscriber's `deliver` returns nothing for one
  (`model.rs`), and the token is built from what was staged.
- A merge route's cursor does not say what its keys have read. Discovery pushes each key
  `feed_page` events and turns the route `holding`; the key pulls the rest later
  (`Object::pull`), through `history_page`. The instance keeps a row in `gesta_fed` for each
  key it fed until that key answers `Merged`.
- A new route on an instance with history starts `lagging` at `through = 0`. A `Live { seq }`
  cursor that differs from the version turns `lagging` from `seq`: a rollout gap.
- `archive::decode` requires contiguous positions, so a segment is removed whole or not at all.
- In memory's explorer, a job name `background_step` does not know runs `plan_archive`.

## Part 1: the definition

In `gesta_core::compaction`:

```rust
pub trait Compaction: 'static {
    const NAME: &'static str;
    type Of: Aggregate;

    fn roll_up(
        state: &<Self::Of as Aggregate>::State,
        cx: &RollUp<'_>,
    ) -> Vec<<Self::Of as Aggregate>::Event>;
}

pub struct RollUp<'a> { pub id: &'a str, pub version: u64 }
```

- `roll_up` is pure, like `decide`: no clock, no randomness, no I/O, no panics.
- Its events are ordinary events of the aggregate. `evolve` handles each, and so does every view
  and projection that should be able to start from one.
- **The check.** The object folds the roll-up from `initial()` and compares the encoded result
  with the stored state. Unequal: `CompactionLossy`, 422, and nothing is written.
- An empty roll-up is valid only when the state equals `initial()`.
- A roll-up may copy sealed boxes out of the state. It cannot seal: a plain `Sealed` value fails
  the commit at the backstop.

Registered with `ModelBuilder::compaction::<C>(|c| c.after_events(1_000))`. Without
`after_events` an instance compacts only when asked. The builder refuses, each error reported
with the others:

- two compactions of one name, or two of one aggregate;
- a compaction of an aggregate the model does not host;
- a compaction of an aggregate that has a rewrite or is `.deletable()`, where a SQL projection
  of it declares no `RecallOf` handler (`.of::<A>().recalls::<A>()`).

`Model::can_compact(aggregate)` is what every front asks before the instance.

**A roll-up event** is one whose command id is `~compact:{before}`, where `before` is the
version when it was computed. `EventMeta::rollup() -> Option<u64>` reads it. The `~` prefix is
already refused from clients. No column and no field is added: the id is stored in the log,
in segments and in every copy.

## Part 2: the instance

### Rolling up

`Object::compact(conn, now)`, in one transaction:

1. Refuse with 503 while the instance is held, rewriting or refolding (`Held`, `Rewriting`,
   `Refolding`, each retryable).
2. Answer at once, writing nothing, if the version is 0 or no event follows the last roll-up.
3. Compute the roll-up and run the check.
4. Append its events at `version + 1…`, stamped as a commit's are, under `~compact:{before}`.
   The state is not evolved: it stays byte for byte.
5. Set the **base** to `before` in `gesta_compaction`. Folds start after the base.
6. Schedule the `compact` job.

The commit stages no delivery: every route that exists is covered (below). A repeated call finds
no event after the roll-up and answers the same, so it needs no receipt.

### Base and floor

- **Floor** (`gesta_meta.floor`, M18): the last position removed, by a delete or a compaction.
  Every reader already answers positions at or below it as dropped events.
- **Base** (`gesta_compaction.base`, 0 if never compacted): the version before the latest
  roll-up. The state is the fold of the events after it. A compaction never moves the floor past
  the base.

Events in `(floor, base]` are still stored: a slower consumer has yet to read them. Nothing
folds them into the state again.

- The inline refold folds local rows after the base.
- The background refold starts at `(initial(), base)`.
- A rewrite's refold step starts at the base, after its pages rewrote everything above the floor.
- A delete sets the floor to the version, above the base. Every position between reads as
  dropped, and a fold skips it, so the base needs no change.

### Who hears a roll-up

A route is **covered** by a roll-up when it was given, or will be given, the events the roll-up
stands for. A covered route is not sent the roll-up: to it, the event routes to no key, as a
dropped event does.

- Each route has a **route base**: the instance's base when the route was first seen.
  `gesta_route_base (target, base)` holds the non-zero ones.
- A roll-up with `before = b` is covered for a route whose route base is below `b`.
- A route first seen on an instance with a base starts `lagging` at `through = base`, not 0. Its
  discovery reads the roll-up first and routes it.

So an existing view key or projection never hears a roll-up, and writes nothing for one. A
consumer added later folds the roll-up as the instance's history, then the events after it.

One function decides it, `routed_to(route, event)`: the targets a route is sent for an event.
It answers none for a dropped event, a covered roll-up, or an event at or below the route's
base. The commit, discovery, a merge key's pull and a rewrite's notices all use it, so a key
that pulls history is answered as discovery would have fed it. A rewrite that changes a roll-up
event tells only the routes that heard it.

Once the floor reaches the base, the rows of `gesta_route_base` below the base go: no roll-up they
decide about is stored any more.

### Removal

The `compact` job hands events to the keeper and removes them, oldest first, up to the
**bound**: the lowest of

- the base;
- each cursor in `gesta_routed`: `seq` of a live or holding route, `through` of a lagging one;
- one below the lowest event an outbox or held row still carries;
- the floor itself, while `gesta_fed` holds a row: a key this instance fed has yet to answer
  `Merged`, and may still pull.

A cursor of a route the running build does not declare pins the bound at the floor, so a rollback
and a roll forward lose nothing: what that route was sent has holders this build cannot name.
`ModelBuilder::retire(target)` deletes such a cursor for good, at an
instance's next commit. Dead letters do not count: a recall reaches them (Part 3).

Steps, each a transaction or one call:

1. **Plan.** Read the next archived segment that ends at or below the bound, or a page of up to
   `compact_rows` (1,000) local rows cut at `segment_bytes`. A segment still pending waits for
   its seal.
2. **Fetch**, for a segment: get it from the archive and decode it.
3. **Keep.** Call the keeper with the page. Dropped events are left out.
4. **Remove**, in one transaction: check the floor and the instance's rewrite count still match
   the plan, or plan again. Record the page's holders (Part 3). Delete the rows, or delete the
   segment's row and queue its key as garbage (M18's `queue_garbage`). Set the floor to the
   page's last position.

A crash before step 4 repeats steps 1 to 3: the keeper hears a page at least once. Its key is
`{stream}/{first}-{last}`.

- A segment that straddles the bound stays until a later compaction. Removal never passes it,
  so what is stored stays contiguous above the floor.
- Archiving continues. Step 4 also checks that its rows are still local, or its segment still
  sealed under the same key, and plans again otherwise. So a page that archiving moved meanwhile
  is never deleted from the wrong place, and never left behind in the archive.
- A rewrite in progress pauses the job. Step 4's check catches a page planned before it.
- A keeper that fails is tried again with the outbox's backoff, without limit. Nothing is
  removed meanwhile, and the status says why.
- Removal deletes rows, which an object at its storage budget still allows.

### The keeper

In `gesta_host::compaction`, handed to the platform beside handler projections
(`Handlers::keeper::<C, K>(keeper)`, through `export_model!`'s `handlers =` or
`Memory::with_handlers`):

```rust
pub trait Keeper<C: Compaction>: 'static {
    fn keep(&self, page: &Removed<'_, C::Of>) -> impl Future<Output = Result<(), KeepError>>;
    fn recall(&self, recall: &Recall<'_>) -> impl Future<Output = Result<(), KeepError>>;
}
```

- `Removed` gives the stream, `first`, `last` and each event as M18's `Stored`: the stored row
  and the event through the upcasters.
- `Recall` gives the stream, `through` and what to apply: `Recalled::Delete`, or
  `Recalled::Rewrite { name, input }`.
- `gesta_host::compaction::Discard` keeps nothing and recalls nothing.
- `Handlers::check` refuses a model with a compaction that has no keeper.

### Starting one

- `Domain::compact_history(&address)` and the typed `DomainExt::compact::<C>(id)`, answering
  `Compacted { version, rolled, base, floor }`. `Memory`, the Worker's `Client` and
  `gesta-client`'s `Http` implement it.
- `POST /_gesta/compact/{aggregate}/{id}` and `GET` on the same route for the status: base,
  floor, version, whether it is `removing`, events removed, holders, what pins the bound, the last
  error. Admin routes take no hook.
- **By count.** After a commit, an instance whose version is `after_events` or more past its
  last roll-up schedules the job, which rolls up first. A lossy roll-up or a panic there is
  recorded in the status and logged, and tried again after `after_events` more events.

A roll-up moves the version, so a command sent with an expected version can meet a conflict it
did not cause. It retries, as after any other commit.

## Part 3: recall

A compaction leaves copies of removed events in view keys' inboxes and segments, in SQL
projections' rows, in sinks, in the keeper's store and in the instance's own dead letters. A
rewrite or delete after it must reach each.

### Holders

Step 4 of a removal routes each removed event with `routed_to`, as the commit did, and records
every target it reached in `gesta_holders (target)`: a view key, a projection or a sink. The
keeper is a holder of every compacted instance.

### At the instance

A rewrite gains a step, `recall`, between its pages and `copies`:

- For each holder, a page at a time, it stages one message in the holder's own lane.
  - A view key: `Message::Recall { source, rewrite, ordinal, name, input, through }`. A message of
    its own: a build that does not know it refuses it, and it comes again. For a delete, the
    existing `dropped_through` is enough.
  - A SQL projection: the statements `RecallOf<A>::recall` returns, fenced in the database as a
    rewrite's statements are, so they apply once.
  - A sink: the same message, to `RecallHandlerOf<A>::recall`.
  - The keeper: the same message in lane `keeper:{Compaction}`, through the base, retried without
    limit. The bound stays at the floor until it is taken.
- `copies` runs the rewrite over the event in each outbox, held and dead row at or below the
  floor, since no change row exists for it. A dead-lettered `Project` of a removed event is
  blanked: it can no longer be replayed.
- A delete clears `gesta_holders` in its last transaction. A rewrite keeps them.

The rewrite's token lists the holders' view keys with its rewrite mark, so a read after it waits
for each key's pass.

A roll-up carries what the removed events carried. A rewrite must handle the roll-up's event
kinds as it handles the others, or the value it erases stays in the roll-up and the state. The
guide says so, and the bank's `SealNotes` shows it.

### At a view key

The key records the recall, then treats it as a notice whose entries it computes: it runs
`Rewrite::rewrite` over each copy it holds of the source at or below `through`.

- The recall is stored, and the key's `rewrite` job patches inbox, parked, merge and dead rows in one
  transaction.
- Archived inbox segments that may hold the source's rows become pending, and the key's pass
  rewrites each into its next generation, refolds, and swaps, as it does for a notice.
- The ordinal dedupes a redelivery, as it does for a notice.
- A replacement stays at the key that held the event, wherever its `keys` now point: the
  instance can no longer check `RewriteMovesEvent` for an event it does not hold.
- A replacement's plain sealed values are sealed at the key, as the instance seals a rewrite's:
  a named subject's data key comes from its key object, and the instance's own from the
  instance (`key_get`, which an aggregate now answers for its own subject). A forgotten subject
  gets a key made for the one value and dropped. Each holder seals its own box of a value: the
  boxes differ and open alike.
- A copy the rewrite panics on is dropped and logged. A recall erases; it does not keep what it
  cannot decide.
- The key blanks the recall's input once its pass has swapped.

### Projections, sinks and the keeper

```rust
pub trait RecallOf<A: Aggregate>: ProjectionOf<A> {
    fn recall(stream: &StreamId, through: u64, what: &Recalled<'_>, sql: &mut Sql);
}
```

- Pure, like `project`. It names the rows it wrote for the stream at or below `through` and
  deletes or blanks them. It has no event to compute a replacement from.
- `RecallHandlerOf<A>` is its async twin for a handler projection, registered with
  `Handlers::with_recall`. `Handlers::check` refuses a model that needs one and has none.

### Runs

A rewrite run still reaches an instance only through the directory's pass, and the instance's
own rewrite stages every recall. No object learns of a rewrite another way.

`first_written` answers 0, earlier than it can say, for an instance whose floor is above 0 and
that still holds an event or a holder. So a late poke never skips a compacted instance, and its
first listing asks its parent to replay every pass.

## Part 4: what each guarantee becomes

- **Exactly-once inboxes.** Unchanged. A roll-up reaches no existing consumer. A consumer added
  later receives it once, through discovery, as any event.
- **Consistency tokens.** A roll-up's token carries no marks. A token minted earlier resolves at
  the key from its checkpoint, and never reads the source. Removal waits for every route, so no
  mark names an event removed before it was delivered.
- **Decision groups.** A roll-up is not a decision, and is refused while the instance is held.
  An outbox row carrying a member pins the bound, so a live group always completes. A merge at
  a consumer added later counts a part as arrived once its source's feed is past it
  (`merge.rs`, `entry`), and a pull passes a removed member as a dropped event. So a decision
  whose other instance was compacted applies with the members that remain.
- **Watch cursors.** An events watch replays positions at or below the floor as dropped entries,
  so a cursor there resumes without a gap. A state watch hears the same state at the new version.
- **Refolds.** From the base. A `STATE_REV` bump refolds the roll-up through its upcasters.
- **Backfills.** A consumer added later starts at the base and folds the roll-up. One lagging
  when the roll-up commits finishes from the stored events, which removal leaves for it.
  Stream and merge paths are otherwise unchanged.
- **Forgets.** A roll-up holds the state's boxes, and the keeper is handed boxes. A forgotten
  key opens none of them, wherever they are.
- **Rewrites and deletes.** They reach every copy: what the instance holds as before, and each
  holder by recall. A holder or keeper the running build does not declare fails the rewrite, which
  names it; a retired one is passed over.

## Part 5: schema, wire and API

**Schema 13.** No table is altered. New tables, each in a new lazy group:

- `Compaction` (aggregates): `gesta_compaction`, `gesta_holders`, `gesta_route_base`.
- `Recalls` (view keys): `gesta_recalls`, `gesta_recall_segments`.

An object upgrades in place from every earlier version: it writes its new version and creates
nothing until its first compaction or recall. An object at 13 refuses older code, which would
fold `(floor, base]` twice.

**Wire.** `Message::Recall` and `Target::Keeper` are new.

**API**, for the 0.4.0 notes:

- New: `Compaction`, `RollUp`, `ModelBuilder::compaction` and `retire`, `Model::can_compact`,
  `EventMeta::rollup`, `Keeper`, `Removed`, `Recall`, `Recalled`, `KeepError`, `Discard`,
  `RecallOf`, `RecallHandlerOf`, `Handlers::keeper` and `with_recall`, `DomainExt::compact`.
- Breaking: `Domain` gains `compact_history`, a required method. `KitError` gains `CompactionLossy`.
  `Limits` gains `compact_rows`. `Message` and `Target` gain a variant each.
- Stored data: an instance compacted by 0.4.0 cannot be read by an earlier version.

## Verification

### Offline

- **Suites** in `gesta-memory/tests/compaction.rs`: the check and its refusal; base and floor
  through refolds; covered and uncovered routes; the bound, with a lagging route, a held row and
  an undeclared cursor; segments and local rows; a keeper that fails; recall at keys,
  projections, sinks and the keeper; a delete after a compaction; the late poke.
- **Crashes.** Every step of a compaction over archived and local history is crashed before and
  after it takes effect. Each run ends with the same state, floor and archive keys, and the
  keeper holding every removed event. The same for a rewrite with recalls, and a delete.
- **Faults.** Failed and lost archive gets and deletes, and a keeper that fails or loses its
  answer, over several seeds: each run converges or waits.
- **The explorer.** Searches that fail with the mechanism removed:
  - commands racing a removal: state and history equal the default schedule's;
  - a consumer added while an instance compacts, in every order: it equals a replay of the
    history the instance then holds;
  - a merging key that pulls while its source compacts: it applies every event once, and none
    of them and the roll-up both;
  - a rewrite racing a removal: no copy keeps the old value;
  - a rewrite run over compacted instances with a late listing: none is skipped;
  - a watcher across a compaction: its events are the stored log, with no gap.
- **Mutation checks**, each restored with a fresh mtime: the check skipped; the state evolved by
  its roll-up; a refold from the floor; a roll-up sent to a covered route; a new route started
  at 0; a pull answering below the route's base; the bound ignoring a lagging route, a held row,
  an undeclared cursor or a fed key that has not merged; rows removed before the keeper
  answers; a segment's key not queued as garbage; holders not recorded; a
  recall not staged, for each kind of holder; the instance's dead letters skipped; a key
  ignoring a recall's archived segments; the recall's input kept; `first_written` unchanged.
- **Conformance**, in memory and over HTTP, calm and with faults: a compacted instance answers
  as before and refolds to the same state; a consumer added later folds the roll-up; a rewrite
  after a compaction changes a view key's copies; a delete after one drops them; a lossy
  roll-up answers 422.

### Under `wrangler dev`

The conformance Worker, calm and with `GESTA_FAULT_DELIVER` and `GESTA_FAULT_ACK` at 0.3, on
port 8830. The bank on 8831 and its recorder on 8832, with `GESTA_ROW_LOG`: rows a roll-up
writes, rows per removed event, and rows a recall writes per holder, measured at 1,000 deposits
to one account.

### Real account

Last, with the user's agreement for that day. One stage with the archive thresholds lowered: an
account compacted across a segment and local rows, a late consumer, `SealNotes` after it, the
scan of D1 and R2, then destroy. The run is sized under `wrangler dev` first. With part 2's run
it stays under 50,000 measured rows, in one day.

## The bank

- `AccountEvent::BroughtForward` carries the account, and `BringForward` rolls an account up to
  it. `BANK_COMPACT_AFTER` sets `after_events`.
- The keeper writes each page to the `ARCHIVE` bucket under `compacted/`, and deletes the
  stream's pages on a recall.
- `Movements` and `Accounts` declare `RecallOf<Account>`.
- Stories, a search (a deposit racing a compaction and a late consumer) and an e2e test in
  `tests/compaction.rs`.

## Docs

- New: concepts/compaction, how-it-works/compaction, guides/compacting.
- Updated: aggregates, views, projections, backfill, rewriting history (concept and how it
  works), history and storage, revisions and upcasters, the archive, the object protocol
  (schema 13), limits, status codes, the generated HTTP reference, AGENTS.md (compaction,
  roll-up, base, keeper, holder, recall; the doctrine's line on rewriting history), and
  PLAN.md's decision that history changes only by a rewrite or a delete.

## Not in this part

- A view key's inbox is not compacted. Archiving bounds its storage.
- No run compacts every instance of a type. An instance that never commits again keeps its
  history unless asked.
- No CLI command: `gesta-iac-cloudflare` belongs to another milestone this wave. The admin route
  and `Http::compact` stand in.
- Policies and sagas cannot ask for a compaction.

## Build order

1. Core: `Compaction`, the builder, the kit's roll-up and check, `EventMeta::rollup`.
2. Host: schema 13, `Object::compact`, the base in every refold.
3. Covered routes and route bases, in the commit, discovery and notices.
4. Removal: the job, the keeper, memory's steps and the crash suite.
5. Recall: holders, the instance's step, view keys, projections, sinks, the keeper, the late
   poke.
6. `Domain::compact`, the admin route, the status, stories and the explorer.
7. Conformance, then the bank, then the docs.

## To verify while building

- Whether `json_extract` over `gesta_outbox.body` is fast enough to find the lowest carried
  event, on rusqlite and on Durable Object SQLite, or the bound needs a cheaper test.
- How an object at schema 12 that holds a group learns of a table added to it. New groups avoid
  the question; confirm the upgrade creates nothing eagerly.
- That comparing encoded states is stable for every state type the suites use (map ordering).
- What a recall costs a view key whose segments carry no index for the source (pre-v8 segments).
