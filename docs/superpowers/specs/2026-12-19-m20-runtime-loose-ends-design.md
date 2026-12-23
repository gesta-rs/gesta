# M20 design: Runtime loose ends

Status: approved for implementation 2026-12-19. [Roadmap](../../PLAN.md), M20.

## Report sustained projection outages

[M15](../../milestones/m15-external-projections.md) distinguished an unavailable store from a
refused entry. An outage costs no attempt. Today an operator can see a read waiting but cannot
tell whether the store is down. Keep the retry policy and report what the source observed.

### Detection and recovery

Use elapsed time, not the failure count. `gesta_lanes.unavailable` drives backoff and resets on
answers that do not prove progress. Give `d1:`, `pg:` and `sink:` lanes a separate nullable
`unavailable_since` and a reported bit. Use the source's clock. Set a 60 s default in `Limits`,
settable through `GESTA_PROJECTION_OUTAGE_MS`. Zero reports the first unavailable result.

1. On the first unavailable result, store `now` with the existing backoff update. On each unavailable
   result, compare `now.saturating_sub(since)` with the threshold. A deferral, timeout waiting for a
   cause, or refused entry cannot start an outage.
2. On crossing the threshold, set the bit and enqueue one outage report with the original `since`
   through `Object::report_lane`. Report at the next failed retry, not on a separate alarm. If the
   next retry applies, a short or unconfirmed outage never appears.
3. Before reporting, a definitive answer breaks the streak. After reporting, only an applied batch
   clears the outage. A duplicate that the store confirms it already applied counts. A skip, replay
   request, stop or breaker change does not. Keep the lane row until all its conditions clear.
4. Commit each transition, its outbox reports and the retry or acknowledgement together. Return the
   transition through `LaneChange` for Worker logging after commit. Log the lane, transition and
   elapsed time, not payloads, connection strings or raw errors. Logs are diagnostic, not durable.

### Status contract

A breaker can already be open when the database goes away. A handler can refuse an entry on its
first answer after an outage. The current `gesta_status` key `(stream, lane)` cannot represent both
conditions. Keep the existing stop and breaker rows. Store outages separately by `(stream, lane)`
and add `unavailable` and `outages` to `ProjectionStatus`, defaulting to zero and empty on old JSON.
An outage lists the stream, lane and `since`. Count all rows and list at most `STATUS_ROWS`, oldest
first with stable ties. Keep the existing `lanes` budget independent so outages cannot hide stops
from `projection replay --all` or `skip --all`.

Use distinct `LaneEvent` variants for outage and recovery on the existing ordered status lane.
Repeated deliveries must be idempotent. Fan out a database lane's change to each affected projection,
not to unrelated projections. Keep the existing status route and CLI command. A status is an
asynchronous report, not a health probe. An idle lane cannot detect a store outage.

## Close a rewrite run

[M18](../../milestones/m18-rewriting-history.md) keeps the input at every directory node that
served a rewrite pass. A newly listed instance can therefore receive a late poke after `complete`.
Make that window an explicit operator choice. Do not change the meaning of `complete` or expire
inputs on a timer.

### Operator contract

`POST /_gesta/rewrite/{rewrite}/close?run={run}` is admin-only. The CLI command
`rewrite close NAME --run ID [--wait]` uses the same stage, Worker and URL selection as
`rewrite status`. Require an explicit run
id for close. Add matching `Memory` and `Http` calls. No input is required.

| State | Close | Start with the original input |
| --- | --- | --- |
| `idle` or `rewriting` | 409, no change | Existing behavior |
| `complete` | 202, begin closing | Return the existing result |
| `closing` | 202, return progress | Never reopen or resend input |
| `closed` | 200, return the final result | Never reopen or resend input |

Reject malformed names with 400 and unknown rewrites with 404. Keep the original input fingerprint
check on start. Different input still answers 409. A completed run with failures may close. Retain
its counts, failure samples, pass times and original finish time. Add `closed_at` separately. A
close waiter waits for `closed`; a status waiter treats `closed` as terminal. Surface original
rewrite failures even after close. Running the rewrite again requires another run id.

### Directory protocol

The run already stores `Plan::kept()` without the input. Use its aggregate roots. Closing is a
separate directory walk, never a second rewrite pass. Never send close to aggregates.

1. In the run transaction, move from complete to closing, record outstanding roots and enqueue an
   input-free close for each. Use the existing object outbox and child-report pattern, with close
   waits distinct from the original pass. Duplicate starts do not create more work.
2. At each node, fence the target against redelivered passes, delete its `gesta_run_input` row,
   disable its late-poke selection, and stage child closes and waits in one transaction. Keep
   pass evidence for deduplication. Never infer closure from a null input: JSON null is legal and
   `Object::list` currently uses a left join for all kinds of pass.
3. Visit fixed inner children and split descendants, including children that have since become
   inner nodes. Use the directory's bounded fan-out. An unserved leaf needs no rewritten instance.
   Preserve the empty-leaf fast path only if a delayed old pass cannot install input after close;
   otherwise persist a minimal close marker there too. A split after a node closes must not copy a
   closed target to a new child.
4. Remove a wait once per child acknowledgement. A node reports completion only after its own
   transaction and all child acknowledgements. Duplicate delivery must return or reissue a finished
   acknowledgement without reopening the node. The run becomes closed only after every root
   acknowledges. A lost delivery must leave retryable work, never a successful partial close.

The cutoff is the listing transaction at each leaf. A listing that wins the race may already have
queued a poke. Closing does not cancel that rewrite or retract a message already in flight. A
listing after the leaf fence cannot enqueue a poke for this run. After `closed` that holds across
the directory. The guarantee concerns retained directory inputs, not erasure of archived backups,
dead letters or existing instance history. Close only after the operator accepts that any still
unlisted historical instances will be missed.

## Rollout and verification

- Upgrade schema 10 in place once for both changes. Old lanes have no known outage start time.
  Existing completed rewrite runs remain open to late listings until closed. Preserve backfill,
  merge and other runs on the same nodes. Deploy readers of the new control messages and status
  states before enabling publishers during a mixed-version rollout.
- Extend `gesta-memory`'s `breaker`, `sinks` and `postgres` tests. Cover below, exactly at and above
  the threshold, a restart during backoff, lost acknowledgements, a shared database, an open breaker,
  a stopped handler, skip without application, recovery and a second outage. Assert unchanged
  attempts, ordering, dead letters and status counts. Check that a capped list cannot hide stops.
- Extend `rewrites` with empty, null-input, split and multi-level directories, concurrent runs,
  failures and duplicate closes. Race listing against close in the explorer. Delay a pass until
  after close. Verify retained reports, no input at any visited node, and no rewrite for a newly
  listed instance after closure. Exercise the existing pre-close late-listing behavior as a control.
- Crash before and after each new durable step and lose acknowledgements. Compare with uninterrupted
  runs. Mutation-check a premature recovery, an overwritten stop, a missing leaf fence and a parent
  acknowledging before its last child. Record the tests that catch them.
- Run shared scenarios in memory and over HTTP. Under `wrangler dev`, stop Postgres with writes
  pending, observe the outage in status and logs, then restart it. Verify one recovery and exactly
  one application per event. Exercise close and its retry through the CLI and HTTP. Update rustdoc,
  guides, generated references and limits with the implementation.
- Measure row writes locally before proposing a separate live check. No account changes are part
  of this design step.
