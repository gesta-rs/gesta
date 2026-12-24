# Rewrites and deletes past a consumer the build does not declare: design

Status: **proposed 2026-12-24**, not approved, not built. Builds on M22
(`2026-12-23-m22-compaction-design.md`). The tests are in
`crates/gesta-memory/tests/undeclared.rs`: the nine that fail today are ignored until it is built.

## The promise, and where it breaks

A rewrite or delete that answers `Done` has reached every copy. Three cases break that today, on
`main` and on M22's branch. *X* is a view or projection the running build does not declare: a
rollback past it, or a consumer deleted from the model.

| | Case | Today |
|---|---|---|
| 1 | X was sent events, and a build without X runs the rewrite | `Done`. X keeps its copies. Sent again once X is back, it changes nothing at the source, so X is never told |
| 2 | The rewrite ends with X declared, and the rollback comes before X's notices are delivered | `Done`. The notices to X are dead-lettered at once: their target is unknown |
| 3 | A handler panics partway through a **delete**. No rollback is needed | `Failed`, but the events are dropped all the same. The consumers of the pages not read are never told. The next delete answers `Done`, with 0 changed |

Case 1 also reaches a compacted instance. M22 fails the rewrite and names X, but first rewrites the
events the instance still holds, and X never hears of those.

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

| Question | Proposal |
|---|---|
| A rewrite or delete, while X may hold copies | **Refused before anything changes**: 503 `Undeclared`, `Retry-After: 30`, naming X. Nothing is recorded, so the same id works later |
| How it ends | A build declares X again, or the model retires it (`ModelBuilder::retire`) |
| When X may hold copies | X has a cursor, is not declared, is not retired, and either was sent an event past the floor and past the base it started from, or has a row in `gesta_holders` |
| A compacted instance | The same rule. It replaces M22's "fails, with every other holder told" at the start of a rewrite |
| A rollback while a rewrite runs | It stops at the next page and ends failed, naming X. What it rewrote stays, and was told. A later one, under a new id, reaches the rest |
| A delete that stops, for any reason | It ends failed and the instance **keeps its events**, state and receipts. The next delete tells everyone again (case 3) |
| Notices already on their way to X | They wait. A message that carries a rewrite is never dead-lettered because the build does not host its target: it is put off 30 s and counts no attempt (case 2) |
| A notice to a view key that is declared | Never dead-lettered, as a recall is not |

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
- During a rollback nothing is erased anywhere until X is back. M22's late failure erases what it
  can reach at once, and loses the way to X's copies of events still held.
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
  rewrite and a delete, archived or not, compacted or not, mid-backfill, by a run, and a rollback
  after every alarm of a multi-page rewrite.
- To add: a policy's and a saga's delete across a rollback; a retired X; an X that was told of a
  delete before the rollback, which must not block; the same id sent again.
- M22's `a_rewrite_fails_while_a_holder_is_not_declared_and_reaches_it_after` changes: refused, not
  failed. The keeper's twin stays as it is.
- Conformance: the refusal's status and body, in memory and over HTTP.
- Crash sweep: `Crash::Before` and `Crash::After` at every step of a rewrite and a delete that a
  rollback stops.
- Mutations, each to be caught by a named test: the check at the start, the check at each page, the
  holders half of the rule, the floor half, a stopped delete that finishes, a notice dead-lettered.
- Docs: `concepts/compaction.mdx` (the known limit goes), `concepts/rewriting-history.mdx`,
  `how-it-works/rewriting.mdx`, `how-it-works/compaction.mdx`, `how-it-works/outbox-and-delivery.mdx`,
  `reference/status-codes.mdx`, and `retire`'s rustdoc.

## Not in this change

A rollback while a view or projection backfills used to stop the outbox of every instance that had
joined its run: the report it owed named a run the build does not know, and each alarm failed. That
is fixed on its own (`tests/rollbacks.rs`). It hid case 1 in that state, since no rewrite could end
there. Now one can, so case 1 appears there too, and `a_rollback_during_a_backfill_leaves_no_copy`
fails until this design is built.
