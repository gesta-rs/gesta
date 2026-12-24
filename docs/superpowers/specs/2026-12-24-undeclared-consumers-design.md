# Rewrites and deletes past a consumer the build does not declare: design

Status: approved and built 2026-12-24, and corrected where the build differs
([below](#where-the-build-differs)). Builds on M22 (`2026-12-23-m22-compaction-design.md`). The tests
are in `crates/gesta-memory/tests/undeclared.rs`.

## The promise, and where it breaks

A rewrite or delete that answers `Done` has reached every copy. Three cases broke that, before M22
and after it. *X* is a view or projection the running build does not declare: a
rollback past it, or a consumer deleted from the model.

| | Case | Before this |
|---|---|---|
| 1 | X was sent events, and a build without X runs the rewrite | `Done`. X keeps its copies. Sent again once X is back, it changes nothing at the source, so X is never told |
| 2 | The rewrite ends with X declared, and the rollback comes before X's notices are delivered | `Done`. The notices to X are dead-lettered at once: their target is unknown |
| 3 | A handler panics partway through a **delete**. No rollback is needed | `Failed`, but the events are dropped all the same. The consumers of the pages not read are never told. The next delete answers `Done`, with 0 changed |

Case 1 also reached a compacted instance. M22 failed the rewrite and named X, but first rewrote the
events the instance still held, and X never heard of those.

## What decides the design

**The source's events are the only way to X's copies.** A view's keys are computed from each event
by X's own `keys`, which a build without X does not have. Once the source has erased an event,
nothing can say which of X's keys hold it. M22 could fail late for *removed* events because
`gesta_holders` had recorded the keys while X was declared.

So a debt to X can be remembered in three ways only, and each is worse than not starting:

- keep the old events at the source: that is the data to be erased, now in a second place;
- record every key an event reaches, at delivery: a row written per event and key, always, for a
  case that is rare;
- keep the rewrite's input: it is blanked on purpose, and does not name X's keys.

## Decisions

| Question | Decision |
|---|---|
| A rewrite or delete, while X may hold copies | **Refused before anything changes**: 503 `Undeclared`, `Retry-After: 30`, naming X. Nothing is recorded, so the same id works later |
| How it ends | A build declares X again, or the model retires it (`ModelBuilder::retire`) |
| When X may hold copies | X has a cursor, the build does not declare that it reads the aggregate, it is not retired, and either was sent an event past the floor and past the base it started from, or has a row in `gesta_holders` |
| A compacted instance | The same rule. It replaces M22's "fails, with every other holder told" at the start of a rewrite |
| A rollback while a rewrite runs | It stops at the next page and ends failed, naming X. What it rewrote stays, and was told. A later one, under a new id, reaches the rest |
| A delete that stops, for any reason | It ends failed and the instance **keeps its events**, state and receipts. The next delete tells everyone again (case 3) |
| Notices already on their way to X | They wait. A message that carries a rewrite is never dead-lettered because the build does not host its target: it is tried again after 1 s, doubling to 5 min, and counts no attempt (case 2) |
| A notice to a view key that is declared | Never dead-lettered, as a recall is not |
| A projection told again by the next delete | Its handler's statements run once per dropped event: every delete shares one fence, `~delete` |

Who sends it decides what they see:

| Sender | Sees |
|---|---|
| A client, over HTTP or `DomainExt` | 503, `retryable: true`, the consumer's name |
| A policy or saga | Nothing yet: the message waits, as at a `Rewriting` instance, and is sent again without counting an attempt. Its later messages to that instance wait behind it |
| A rewrite run | The instance counted as failed, naming X, as for a rewrite the build does not know. Run it again under a new run id |

## What it costs

- **A consumer deleted from the model and never retired blocks every rewrite and delete of the
  instances that fed it.** That is correct, since its objects still hold the data, but it will
  surprise. The error says what to do, and the release notes must lead with it.
- During a rollback nothing is erased anywhere until X is back. M22's late failure erased what it
  could reach at once, and lost the way to X's copies of events still held.
- An instance whose copies were already missed is not repaired: the source no longer says where
  they are. Rename the consumer, let it backfill from the rewritten history, and delete the old
  one's storage.

## Build

No table, no wire change, no new step. `SCHEMA_VERSION` stays 13.

- `object/recall.rs`: `out_of_reach(conn)`, the rule above, from `read_cursors`, `route_bases`, the
  floor and `gesta_holders`.
- `object/rewrite.rs`: ask it in `rewrite_sent`, after a known id has answered, and before each page
  of history. A delete that stops ends without `finish_delete`, once the keys it told hear that it
  is over.
- `object/control.rs`, `poke`: report it as the instance's failure.
- `error.rs`: `HostError::Undeclared { object, consumer }`: 503, deferred by `BUILD_RETRY`.
- `object.rs`, `must_retry` and `fail_row`: `Rewritten`, `RewriteProject` and `RewriteSink`.
  Retiring X drops the ones that wait for it.

`HostError` gains a variant, which is breaking, so it belongs in 0.4.0 with M22.

## Verification

- `tests/undeclared.rs`: every kind of late consumer (merged view, streamed view, D1, handler), a
  rewrite and a delete, archived or not, compacted or not, mid-backfill, by a run, by a policy and a
  saga, and a rollback after every alarm of a multi-page rewrite. Each half of the rule on its own, a
  retired X, and the same id sent again. `tests/postgres.rs` checks the shared fence on Postgres.
- M22's `a_rewrite_fails_while_a_holder_is_not_declared_and_reaches_it_after` became
  `a_rewrite_is_refused_…`. The keeper's twin stays as it is.
- Conformance: a scenario in three phases (`run_rollback`), each on its own build: in memory, and over
  HTTP with the Worker rebuilt over the same storage.
- Crash sweep: `Crash::Before` and `Crash::After` at every step of a rewrite and a delete that a
  rollback stops. The explorer races the instance's upgrade against its rewrite, in random orders with
  a crash and a fault.
- Mutations: 21, each caught by a named test: the check at the start and at each page; the holders,
  floor and base halves of the rule, and retirement in both; a stopped delete that finishes, drops
  every copy or has no ordinal; each kind of notice dead-lettered; the shared fence, its refusal and the
  emptied batch; a run that retries the instance; and a key made for a refused rewrite.
- On workerd: the HTTP conformance suite, calm; the three phases of `run_rollback`, calm, and again with
  30% failed deliveries and 30% lost acknowledgements; and the bank's end-to-end suites, but for
  `totals` and `ops`. The bank rolled back past its late consumers refuses an account's delete with 503,
  and the same id deletes it once they are back. Not run on the real account.
- Docs: `concepts/compaction.mdx` (the known limit goes), `concepts/rewriting-history.mdx`,
  `how-it-works/rewriting.mdx`, `how-it-works/compaction.mdx`, `how-it-works/outbox-and-delivery.mdx`,
  `reference/status-codes.mdx`, and `retire`'s rustdoc.

## Where the build differs

- **Every delete's batches to a SQL projection share a fence.** `RewriteOf` promises that its
  statements run once, so they may apply a difference. A stopped delete keeps its events, so the next
  one sends the same batches under another id, and `total - old` would run twice. The fence row's
  `rewrite` is `~delete` for each delete, and the insert that writes a fence row refuses any later
  rewrite of an event dropped there. No table or message changes shape.
- **Waiting notices back off** from 1 s to 5 min, as a backfill's messages do, not a flat 30 s.
- **"Not declared" is about the aggregate**: a view that is still in the model but no longer reads the
  aggregate blocks too. It cannot be retired under a name the model still has, so it reads the
  aggregate again, or takes another name and the old one is retired.
- **A stopped delete still counts in `gesta_meta.rewrites`.** A merging key that heard one of its
  notices drops every pull answer that counts fewer. A rewrite whose refold panicked did not count, a
  bug of the same kind, fixed with it.

## Known limits

- A policy hears nothing of a rewrite or delete that fails, and a saga nothing of a delete: the saga's
  outcome is dead-lettered. It was so before. A rollback mid-delete is one more way to get there.
- A live event in flight to X when the rollback lands is dead-lettered at the source, unless X was
  still backfilling. The rewrite still reaches X's copies: X's cursor says that it was sent the event.

## Not in this change

A rollback while a view or projection backfills used to stop the outbox of every instance that had
joined its run: the report it owed named a run the build does not know, and each alarm failed. That
was fixed on its own (`tests/rollbacks.rs`). It had hidden case 1 in that state, since no rewrite
could end there.
