# M18 design: rewriting history

Status: approved 2026-12-16. Roadmap entry: `docs/PLAN.md`, **M18**. This spec refines that
entry; where they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| What one rewrite covers | One aggregate instance. A run over every instance of a type reaches them through M8's directory. |
| Who starts one | Clients, policies and sagas, per instance. Runs from an admin route and the CLI. |
| Delete | In scope: a built-in delete per aggregate, per instance only, never in a run. |
| How copies are fixed | At the source, then in place at every view key and projection the events reached (approach A). Not by rebuilding consumers, and not by an overlay applied on read. |
| A dropped event | Keeps its place as a **dropped event** (kind `$gesta:dropped`), never a gap. |
| What a handler sees | The stored row (raw payload at its revision) and the event decoded through the upcasters. |
| Keys | A replacement routes to the same view keys as the event it replaces, or the rewrite fails. |
| While an instance rewrites | It refuses commands and decisions (503), sends nothing from its outbox, and keeps answering reads with the old state until the swap. |
| Policies and sagas | Not told, as in Alchemy: what they did has happened. |

Facts from the code that shaped these (2026-12-16):

- `archive::decode` requires a segment's positions to be contiguous from `first` to `last`, and
  `count = last − first + 1`. Segment keys embed `first` and `last`, so a new generation needs a
  new key. `Archive` has `put` and `get`, no `delete`.
- The staged refold (`gesta_refold`, the `refold` job) runs only when `state_rev` differs from the
  code's revision, and refuses commands and reads (`Refolding`, 503) until it swaps. A rewrite
  needs a refold that keeps `state_rev` and keeps serving reads.
- Upgrades run after `CREATE TABLE IF NOT EXISTS`, so an `ALTER` of a table younger than the
  oldest schema in the field fails on objects that predate it (M13 hit this with `gesta_parked`).
  `gesta_meta` is as old as schema 1; `gesta_segments` and `gesta_refold` are not.
- A view key's inbox ids are its versions, contiguous from 1, and `UNIQUE (source, seq)`;
  `gesta_parked` and `gesta_merge` are keyed by `(source, seq)`.
- Marks (M10) and groups (M13) name causes by exact `(source, seq)`; a key waits for a group
  forever and for a mark up to `park_timeout`.
- Tokens are `ct2.` with view marks and projections (`p`); older decoders ignore fields they do
  not know. `check_command_id` reserves the `~` prefix.
- Runs are `{Model}.run:{kind}/{Name}` objects (`run:view/Name`); M8's passes relay through the
  directory and late listings get a poke.
- M12's `Memory::find` searches every table of every object, the archive, D1 and queue messages.
- The word "tombstone" is taken twice in AGENTS.md (a Durable Object class's `exports` entry, a
  forgotten key). What `Drop` leaves is a **dropped event**.

## Part 1: the definition

```rust
pub trait Rewrite: 'static {
    /// Stable name, e.g. "SealNotes": in routes, run names and receipts.
    const NAME: &'static str;
    type Of: Aggregate;
    /// What a rewrite is given, such as whose data to drop. `()` when nothing.
    type Input: Serialize + DeserializeOwned + Debug + 'static;

    /// Keep, replace or drop one stored event. Pure, like `decide`: no clock, no randomness,
    /// no I/O, no panics. The same event and input give the same answer.
    fn rewrite(
        event: &Stored<'_, Self::Of>,
        input: &Self::Input,
    ) -> Rewritten<<Self::Of as Aggregate>::Event>;
}

pub enum Rewritten<E> {
    Keep,
    Replace(E),
    Drop,
}
```

- **`Stored<'_, A>`**: `seq()`, `kind()`, `rev()`, `meta()` (command id, correlation id, `at`,
  stamp, decision), `payload()` (the JSON exactly as stored, at its revision) and `event()` (the
  payload decoded through the upcasters to `A::Event`, or the decode error). The raw payload is
  for a field the current type no longer reads, such as a `String` that became `Sealed<String>`.
- **Sealing.** A replacement may hold `Sealed::to(subject, value)` or `Sealed::own(value)` in the
  plain form. The object seals each into a box as ingress does (M12): named subjects' keys are
  fetched before the transaction, the aggregate's own key is made in it if missing, and the
  backstop refuses anything still plain. A value sealed under a subject that is already forgotten
  is sealed under a fresh key that is discarded at once: the box never opens, and a reveal answers
  `Forgotten`, because the subject's holder keeps a tombstone.
- **Storing.** A replacement is stored at its kind's current revision. `Keep`, or a replacement
  whose JSON and revision equal the stored row's, leaves the row untouched, so a second run of
  the same rewrite changes nothing.
- **A dropped event** keeps its `seq` and meta; its kind is `$gesta:dropped`, its revision 0 and
  its payload `null`. `decode_stored` and every fold skip it. Consumers advance their checkpoints
  past it without applying it, so marks and groups that name its `(source, seq)` are discharged,
  segment ranges stay contiguous, and versions do not change. Events frames include it, so
  positions stay contiguous, and `WatcherExt::next_events` skips it.
- **Keys.** A replacement must route to the same view keys as the event it replaces (`keys` of
  every view of the aggregate, old against new). Otherwise the rewrite fails at that event with
  `RewriteMovesEvent`: moving an event would insert old history into a key out of order. Keys are
  plain ids, so erasure never needs to change them.
- **Delete** is built in. `.aggregate::<Account>(|a| a.handles_all().deletable())` allows it, and
  `delete::<Account>(id)` sends it. It drops every event below a **floor** (no rows, no segments),
  resets the state to `initial()`, removes receipts and timers, and forgets the aggregate's own
  subject. The version is kept: a later command starts from `initial()` at that version. The
  instance stays listed in the directory.
- **Registration.** `ModelBuilder::rewrite::<R>()`. The model refuses to build when two rewrites
  share a name, when `R::Of` is not hosted, or when a projection of an aggregate that has a rewrite
  or is deletable declares no rewrite handler (Part 3).

## Part 2: the instance

### Accepting

A rewrite arrives as `{rewrite, input, id}` (`rewrite` is `$delete` for a delete). The id follows
`check_command_id`: clients may not use `~`; a run's instance id is `~run:{run}`, and a policy's or
saga's is derived as their command ids are. The instance answers:

| Case | Answer |
|---|---|
| Unknown rewrite, or input that does not decode | `400` |
| The id already used with another rewrite or input | `409 RewriteIdReused` |
| Held by a decision | `503 Held`, `Retry-After: 1` |
| A refold in progress | `503 Refolding`, `Retry-After: 5` |
| Another rewrite in progress | `503 Rewriting`, `Retry-After: 5` |
| Never written | done at once, nothing changed, no storage created |
| Otherwise | recorded; `200` with the receipt if it finished within the wait, else `202` with progress |

Schema v8 adds `gesta_rewrites`:

```sql
CREATE TABLE IF NOT EXISTS gesta_rewrites (
    id TEXT PRIMARY KEY,         -- the rewrite id
    rewrite TEXT NOT NULL,       -- its name, or $delete
    input TEXT,                  -- blanked when done or failed
    fingerprint TEXT,            -- of (rewrite, input); blanked with the input
    state TEXT NOT NULL,         -- waiting | running | copies | refold | done | failed
    through INTEGER NOT NULL,    -- the version at acceptance
    cursor INTEGER NOT NULL,     -- the last position handled
    changed INTEGER NOT NULL,
    pending_key TEXT,            -- a new segment generation being written
    state_json TEXT,             -- the staged state of the refold
    error TEXT,
    at INTEGER NOT NULL,
    finished INTEGER
)
```

Rows are kept for the receipt retention window, so a resend inside it gets the same answer. Once
the input is blanked, a resend of the id is compared by rewrite name only. A rewrite whose history
is all local and fits one page, and whose undelivered copies fit one page too, runs inside the
request, copies and refold included, and answers `200` at once.

### The hold

From acceptance until `done` or `failed`:

- commands, decisions (prepares and holds) and records are refused with
  `503 Rewriting { changed, through }` and `Retry-After: 5`; a delivery to the instance (a
  policy's command) is deferred without counting an attempt;
- the drain holds back every delivery of the instance's events (`Event`, `Project`): those
  already in the outbox wait for the copies step. Other lanes, such as a committed decision's
  outcomes, keep moving, so its participants are not held for the length of the rewrite;
- `/pull` answers `503 Rewriting`, so a merging key reads the instance's history only once it is
  rewritten;
- reads answer the state as it was until the refold swaps the new one in.

`waiting` covers a pending archive segment: it seals first. From then on, archiving plans segments
only from rows at or below the cursor, which the rewrite has passed and will not change. Archiving
keeps running, so an object near its storage budget can still make room (boxes are larger than
plain text).

### Steps

Each step is one transaction or one archive call, run by the `rewrite` job on the alarm, in
position order up to `through`:

1. **An archived segment.** Fetch and verify it. If no event changes, advance the cursor past it.
   Otherwise fetch the named keys its replacements seal under; in a transaction, record
   `pending_key`, the new generation's key, `{log}-{first:020}-{last:020}.g{n}.jsonl` with `n`
   one past the segment's current generation; write the bytes; then, in one transaction, swap the
   `gesta_segments` row to the new key, checksum and size, queue the old key in `gesta_garbage`,
   clear `pending_key`, stage the consumers' notices for the segment's changes (Part 3) and
   advance the cursor. A crash before the swap seals again with fresh nonces and overwrites the
   new key, which nothing reads until the swap.
2. **A page of local rows** (up to `segment_rows`). Run the handlers to list the named subjects;
   fetch their keys; in one transaction run the handlers again (they are pure), seal, update the
   changed rows or make them dropped events, stage the notices and advance the cursor.
3. **Copies** (`copies`). In pages, rewrite every copy of a changed event still at the source:
   outbox and held rows, and dead letters. `Message::Event` gets the new event. `Message::Project`
   is projected again from it and carries the rewrite's id, so the batch that applies it also
   writes the rewrite's fence row (Part 3). Then the drain resumes, and the rewritten deliveries go
   ahead of the notices in each lane.
4. **Refold** (`refold`), only if anything changed: M6's fold code folds the rewritten history page
   by page into `state_json`; the swap writes the state, leaves `state_rev` alone and increments
   `gesta_meta.rewrites`.
5. **Done.** The input and fingerprint are blanked and the hold ends. The receipt is
   `{stream, rewrite_id, changed, token}`.

The `garbage` job deletes each key queued in `gesta_garbage (key PRIMARY KEY, at, attempts)` and
removes the row only once the archive confirms; a key already gone is success. Failures back off
as archive writes do. `Archive` gains `delete`. A failed rewrite's `pending_key` is queued too.

### Delete

The same pipeline, with three differences. The pages and segments are read, not rewritten: they
yield the view keys the events reached and the projections' rewrite statements. The last
transaction removes every local row, queues every segment's key and removes its row, sets
`gesta_meta.floor` to `through`, resets the state to `initial()`, deletes receipts and timer
lanes, and tombstones the aggregate's own subject in `gesta_keys`. The history reader answers
every position at or below the floor as a dropped event with empty meta; discovery skips them,
and an events watch starts after the floor. Each view key the instance reached gets one notice, `dropped_through` (Part 3).

### Failure

`RewriteMovesEvent`, a replacement over `max_value_bytes`, or the backstop stops the rewrite:
state `failed` with the error. Pages already rewritten stay rewritten; each is valid on its own.
The copies step and the refold still run if anything changed, and then the hold ends. The answer
is `422 RewriteFailed { error, changed }`, for every resend of the id. Fixing the code and running
again under a new id converges, because handlers leave right rows alone.

## Part 3: the copies

### Which consumers hear

For each changed event the source computes the view keys its old version routed to, and lists
the projections of the aggregate. A consumer hears only of events it was sent: for a live or
holding route, everything up to `gesta_routed.seq`; for a lagging route, everything up to its
`through`. Later events are read by discovery, already rewritten.

### View keys

Each key gets messages in its own lane, staged with the step that changed the events:

```rust
Message::Rewritten {
    source: StreamId,
    rewrite: String,
    /// The changed events, new versions and dropped events, of one step.
    entries: Vec<StoredEvent>,
    /// A delete: every event of `source` up to here is dropped.
    dropped_through: Option<u64>,
}
```

In one transaction the key replaces each entry wherever it holds it: its inbox row (a dropped
event keeps the row's id), a parked row, a merge-buffer row, a dead letter. Entries held only in
archived inbox segments go into `gesta_rewrite_pending (source, low, high, event)`. The key
acknowledges the message then; the rest runs in the background:

1. **Archived inbox segments.** The key's `rewrite` job rewrites each segment that may hold a
   pending entry, by the same generation swap and garbage queue as the source. A new index,
   `gesta_segment_sources (log, first, source, low, high)`, written when a segment is planned,
   says which segments hold a source's events; a segment with no index rows (planned before v8)
   is always scanned.
2. **Refold**, staged in a one-row `gesta_rewrite_pass (through, state, rewrites)`, while reads
   keep the old state; the swap increments `gesta_meta.rewrites` and records each rewrite it
   covered in `gesta_rewritten_at (source, rewrite, at)`, pruned after the retention window.

Messages that arrive during a pass join the next one: a run that sends a key many notices never
restarts a pass in a loop. Patching is idempotent and the lane delivers in order, so a redelivered
message never overwrites a later rewrite's entry.

### Projections

```rust
pub trait RewriteOf<A: Aggregate>: ProjectionOf<A> {
    /// Statements that turn what `project` made of `old` into what it would make of `new`
    /// (`None`: dropped). Pure, like `project`.
    fn rewrite(old: &Envelope<A::Event>, new: Option<&Envelope<A::Event>>, sql: &mut Sql);
}
```

Declared with `.projection::<P>(|p| p.of::<A>().rewrites())`. The source calls it in the step that
changes the event (for a delete, with `None` for every event) and stages
`Message::RewriteProject { projection, source, seq, rewrite, statements }` in the projection's lane.
Its fence is a D1 table `gesta_rewritten (projection, stream, seq, rewrite, PRIMARY KEY (all))`,
created on first use like `gesta_projections`: a duplicate insert fails the batch, and the lane
drops what is already applied and applies the rest, as M5's `apply_lane` does for the event fence.

The handler's statements only ever run on rows `project` made of `old`, so they may use deltas
(`sum = sum - old + new`). Exactly one of two things reaches D1 for each changed event:

- the event's own delivery had not applied when the copies step projected it again: that batch
  applies what `project` makes of `new` and writes the fence row, and the handler's batch is then
  a duplicate and dropped;
- it had applied (an acknowledgement was lost): the re-projected batch fails the event fence and is
  dropped with its fence row, and the handler's batch applies.

A delivery dead-lettered at the source never applied, so the source sends no handler batch for it;
its dead letter holds the re-projected batch, which writes the fence row if it is ever replayed.

### Tokens

A receipt's token gains rewrite marks, `w: [(view, key, source, rewrite)]`. A read after the token
waits until the key has a `gesta_rewritten_at` row for `(source, rewrite)`. The marks count toward
the 512-mark cap; a rewrite that reaches more keys encodes an overflowed token.

### Watchers

The point gains `rewrites`. A state cursor becomes `{rev}.{version}.{rewrites}`, and a two-part
cursor reads as `rewrites` 0. After a swap every state watcher of the instance or key gets one new
frame, though the version did not change. Entries an events watcher already received stay with it;
a new events watch replays the rewritten history.

### Out of reach

- Policies and sagas are not told. A saga's state, and events of other aggregates copied through
  commands, need rewrites of their own.
- Queue messages already sent.
- Receipts keep their replies until the retention window ends; a delete removes them.
- R2 and Durable Object point-in-time recovery can restore deleted bytes for 30 days.
- A rewrite's input is blanked when it ends, but travels in the request and, for policies and
  sagas, in the aggregate's lane until delivered.

## Part 4: runs over a type

- **The run** is `{Model}.run:rewrite/{Rewrite}.{run}`, `run` 1 to 64 of `[a-z0-9-]`, chosen by the
  caller. `POST /_gesta/rewrite/{rewrite}?run={run}` with the input as the body answers `202` with
  the run's status; `GET` on the route reads it. The same run with the same input changes nothing;
  other input under the same run is `409 PlanChanged`. Runs carry rewrites only, never a delete.
- **Input** is the same for every instance, so it never names a person (per-person erasure is a
  per-instance rewrite). It travels with the pass, capped at `max_message_bytes`.
- **One pass.** The run sends `Pass` to each root of the aggregate's directory; nodes relay it to
  children and listed instances as in M8. Each instance accepts the rewrite under `~run:{run}` and
  reports up when it is `done` or `failed`. An instance answering 503 defers the pass delivery
  without counting an attempt. A late listing gets M8's poke; an instance created after the run
  started is rewritten too, which changes nothing that is already right.
- **Status**: state (`rewriting`, `complete`), instances reached, events changed, instances
  failed, up to 20 failures with their errors, start and finish times. A failure does not stop the
  run. `complete` means every instance rewrote its own history and staged its notices; consumers
  may still be applying them, and no token covers a run.
- **Reach**: instances listed in the directory. Older instances list themselves when first
  touched, or through `directory seed`, which the guide says to run first.
- **CLI** (`gesta-iac-cloudflare`, beside `backfill`): `rewrite start NAME [--run ID]
  [--input JSON|@FILE] [--wait]` and `rewrite status NAME [--run ID]`, the Worker from state or
  `--url`, the admin key from `Runner::admin_key`.

## Part 5: senders and routes

### Clients

`Domain::rewrite(&RewriteRequest)` is the untyped call (aggregate, id, rewrite or `$delete`, input,
rewrite id). `DomainExt` adds typed builders:

```rust
domain.rewrite::<SealNotes>(&account_id, &(), "seal-notes-1").await?; // RewriteReceipt
domain.delete::<Account>(&account_id, "erase-a-17").await?;
```

By default the builder resends the same id until the instance's rewrite is done and returns the
receipt; `.no_wait()` returns once it is accepted. Each request waits up to `GESTA_READ_WAIT_MS`.
`Memory`, the Worker's `Client` and `gesta-client`'s `Http` implement both.

### Router

| Route | Who |
|---|---|
| `POST /rewrite/{aggregate}/{id}/{rewrite}` (`Idempotency-Key`, input as body) | only with `Router::rewrites(hook)`: `404` without it, `403` when the hook refuses |
| `POST /delete/{aggregate}/{id}` (`Idempotency-Key`) | the same hook |
| `POST /_gesta/rewrite/{aggregate}/{id}/{rewrite}`, `POST /_gesta/delete/{aggregate}/{id}` | admin routes |
| `POST`, `GET /_gesta/rewrite/{rewrite}?run={run}` | admin routes (Part 4) |

The hook is `Fn(&Request, &str, &str, &str) -> bool` (request, aggregate, id, rewrite or
`$delete`), the shape of `reveal_views`.

### Policies and sagas

- `Effects::rewrite::<R>(id, &input)` and `Effects::delete::<A>(id)`, declared with
  `.rewrites::<R>()` and `.deletes::<A>()` on the policy. `Message::Rewrite { rewrite, input, id }`
  travels in the aggregate's lane; `503` and `202` defer it without counting an attempt, so waiting
  never dead-letters it.
- `Steps::rewrite::<R>(id, &input)` and `Steps::delete::<A>(id)`. The saga hears each outcome once:
  `#[reply(rewrite = R)]` (the receipt), `#[rejected(rewrite = R)]` (the failure) and
  `#[reply(delete = A)]`. Deferring on `202` means a saga hears only finished outcomes.

### Status codes

`400` (bad input, id or form), `404` (unknown aggregate or rewrite, route off), `403` (hook),
`409 RewriteIdReused`, `409 PlanChanged`, `422 RewriteFailed`, `503 Held | Refolding | Rewriting`
with `Retry-After`.

### Stories and the explorer

`Story::rewrite::<R>(id, input)` and `Story::delete::<A>(id)`; `Then::then_history::<A>(id,
entries)` asserts an instance's stored history, dropped events included. The explorer gains
`World::rewrite`, `World::delete` and `World::run_rewrite`; every rewrite step, archive write,
read and delete is a background step `crash_at` can crash.

## Part 6: the bank

- **Notes, plain by mistake.** `Deposit` and `Deposited` gain `note`, stored plain in the base
  build. The `sealed-notes` feature (like M6's `rev2`) makes it `Option<Sealed<String>>` at
  revision 2, sealed under the account's own subject. Its upcaster drops a revision-1 note from
  the typed view, and `SealNotes` reads the raw note and seals it.
- **The ledger copies it.** Migration 0005 adds `movements.note`. The `Movements` projection writes
  the note as stored and declares `RewriteOf<Account>`, setting the row's note to the new value.
- **Delete.** `Account` is `.deletable()`. The ledger's projections declare handlers that delete
  the account's rows. The bank's `rewrites` hook allows `delete` of accounts with the access key.
- Stories, an explorer search, and an e2e suite through `gesta-client` (deposits with notes, the
  run, a scan for the note, a delete).

## Verification

### Offline

- **Suites** in `gesta-memory`:
  - the instance: local pages and segments, sealing under own and named subjects, a forgotten
    subject, dropped events, `RewriteMovesEvent`, failure then a rerun, the hold, reads until the
    swap, inline rewrites;
  - view keys: inbox, parked, merge-buffer and dead-letter rows, the segment index (and an
    unindexed segment), the refold, tokens, a watcher's new frame;
  - projections: the fence exactly once under failed deliveries and lost acks;
  - runs: a late listing, a busy instance deferred, failures listed;
  - delete: the floor, receipts and timers gone, the own subject forgotten, a later command from
    `initial()`, `dropped_through` at every key;
  - senders: a policy's and a saga's rewrite and delete, outcomes heard once.
- **Crashes** before and after every step of a rewrite over an archived instance (including its
  view key's segment rewrite and refold) and of a delete converge to the uncrashed result, with
  the same archive key set: no generation left behind.
- **Archive faults** (failed puts, lost acks, failed deletes, corrupt reads) converge or wait.
- **The plaintext scan**: once settled, `Memory::find` finds no value a rewrite sealed or dropped,
  in any table, the archive or D1.
- **The explorer**, with invariants after every step (no `decide` on pre-rewrite state; no
  plaintext at the source once its rewrite is done; after settling, every view key and D1 equal a
  replay of the rewritten history):
  1. commands and deliveries racing a rewrite of an archived instance feeding a view and a
     projection, one fault and one crash;
  2. a run racing new instances' listings;
  3. a rewrite racing a decision that involves the instance.
- **Mutation checks**, each caught by a named test: the swap before the put; the old key never
  queued; a garbage row removed before its delete succeeds; source copies left alone; deliveries
  of the instance's events not held back; `/pull` answered during a rewrite; no notice to a
  lagging route that had discovered the event; parked rows not patched; index rows not written;
  no D1 fence; a re-projected batch without the fence row (a delta handler corrects twice);
  commands accepted during the hold; a dropped event as a gap; the keys check removed; the input
  never blanked; delete not forgetting the own subject; run ids outside `~`.
- **Conformance**: about six scenarios (redact a field, drop events, delete, a projection's
  handler, a policy's and a saga's rewrite), in memory and over HTTP.

### Under `wrangler dev`

- Conformance, calm and with 30% failed deliveries and 30% lost acks.
- The bank, archive knobs 4 and 5: about 200 accounts with notes; the `sealed-notes` build takes
  the stage over; `rewrite start SealNotes --wait`. A scan of the stage's local state (every
  Durable Object's SQLite, D1 and R2 files) finds no note marker, and a control value is found.
  Then the delete e2e. All calm and under chaos.

### Real account (stage `m18`)

The same flow, at a size the free plan's 100,000 Durable Object rows a day allow (about 50
accounts). D1 and R2 are scanned through the REST API. `destroy`, then check that nothing with the
prefix remains. Recorded as not run if the day's quota is spent, as M14's and M17's are.

## Docs

- New pages: concepts/rewriting-history, how-it-works/rewriting, guides/retrofitting-sealing.
- Updated: erasing personal data, sealed values, crypto-shredding, archive, views, projections,
  watching, sagas, policies, clients, stories, exploring, limits, status codes, the HTTP and CLI
  references (regenerated), and AGENTS.md: Rewrite, dropped event, delete, floor, rewrite run,
  generation; the doctrine becomes "stored history is rewritten only by a declared rewrite or a
  delete, never to change a shape".

## Build order

1. Core: `Rewrite`, `Stored`, `Rewritten`, the dropped event, `deletable`, `RewriteOf`,
   registration and model checks.
2. Host: schema v8, `Archive::delete`, the segment index, generations and garbage.
3. The instance: accepting, the hold, pages, segments, copies, refold, receipts, failure, delete.
4. View keys: `Rewritten`, patching, pending entries, the archive pass, the refold, tokens,
   watchers.
5. Projections: `RewriteProject`, the D1 fence.
6. Senders: `Domain`, `DomainExt`, `Memory`, the Cloudflare host's routes, the router, `Http`,
   `Effects`, `Steps`, saga outcomes; stories and the explorer.
7. Runs over the directory, and the CLI.
8. Conformance, the bank, the explorer searches, the crash and fault suites, mutation checks.
9. Docs, then the three rungs.

## To verify while building

- workers-rs `Bucket::delete` on a missing key, and R2's one write per second per key when a
  crashed step writes a generation again.
- How D1 reports a duplicate in `gesta_rewritten` (a `UNIQUE` failure, not M5's `NOT NULL`), so
  `apply_lane` recognises it.
- The storage a sealed note costs against a plain one, for the bank's run under the budget.
- That `sealed::visit` finds plain sentinels inside a replacement nested in `Option` and enums,
  as it does in commands.
