# M29: Portable object host contracts

Done 2026-12-26. Design: `docs/superpowers/specs/2026-12-26-m29-portable-object-host-contracts-design.md`.

## What changes

`gesta_host::driver` runs an alarm on Memory and Cloudflare. It plans deliveries, records the
answers even for an empty plan, then gives local steps, decisions, history, erasure, followers
and watches a turn. Memory takes one drain lap. Cloudflare can take another productive lap
within its budget. A step count bounds work even when the clock stands still.

A host serializes transactions at one address. It does not hold the writer while waiting for
another address, an archive or a handler. A new command can commit during a delivery. The
sender completes only the prefix the receiver acknowledged. The sender cannot tell whether a
lost call committed. A retry uses the receiver's checkpoint or receipt.

The storage adapter constructs `Committed` and publishes writes before `Store::transaction`
returns the value. A caller cannot forget to publish. Watch planning and follower bookkeeping
use the same commit path without publishing recursively. A refused refold schedules its job in
a second transaction. A failed schedule returns its own error.

The explorer chooses a lane or a background step. It can discard a continuation on a crash.
A pending segment, held decision or intent in SQLite tells the next instance what to repeat.
`Memory::run_registered_for` instead runs only registered alarms, including housekeeping.
`Memory::evict` preserves registrations without manufacturing a wake.

## Compatibility

No migration, new binding, job name, HTTP route or configuration change. A temporary fixture
opened one SQLite file per object and kept the alarm times and encoded socket attachment. It
wrote with 0.6.0 and recovered with M29, then wrote with M29 and recovered with 0.6.0.

- A primary held a transfer of 4 from a balance of 10. Recovery left balances of 6 and 4,
  no hold or intent, and the original receipt on resend.
- An unsealed segment planned again with identical bytes. A watch resumed after position 1,
  received positions 2 and 3, then `live` at 3. The test restored the attachment, not a live
  network connection.
- A backed-off delivery reached the view. No outbox rows remained.

## Faults

Each mutation ran alone in a temporary copy. Each named test failed with the change and passed
without it.

| Change | Witness | Observation |
| --- | --- | --- |
| Omit wake registration | `commit_before_notification_keeps_the_wake_and_receipt` | The view stayed empty instead of hearing both ticks. |
| Skip completion on an empty plan | `early_empty_and_repeated_wakes_preserve_the_deadline` | The order never expired. |
| Ignore a wake during the last await | `wake_during_last_await_is_handed_off_even_on_success` | No wake at 20 ms. |
| Write the attachment before sending | `send_before_attachment_and_close_on_either_failure` | The attachment advanced before the channel sent a frame. |

The archive example caught a page limit charged after the put but before its seal. Charge the
page after applying the answer. Faulted Postgres conformance caught a different lost wake:
when every due relay succeeded, a relay still backing off needed its later alarm restored.

## Offline checks

Workspace formatting, native and wasm Clippy passed. The wasm dependency tree for core, host,
SQLite migrations, state and the bank domain contained no tokio, mio or getrandom. The staged
packages passed the external consumer rehearsal.

The host passed 83 unit tests. The Memory runs included the explorer's deliberately divergent
view and trace replay, alarm interruption tests, 16 Postgres tests and the archive, rewrite,
decision and watch crash sweeps. Memory conformance passed with and without Postgres, including
four fault seeds per build. The bank passed its Postgres, sealed-note and split-total variants.

## Local Workers

All eight HTTP tests passed in each run: ordinary delivery, 30% delivery failures and 30% lost
acknowledgements together, and Postgres 17 through Hyperdrive. The timer cases scheduled a
credit at zero and 100 ms. Only the mirror was polled. The three rollback phases shared local
storage: 0.6.0 fed the view, the build without it refused erasure, and the full build erased it.

The default bank and recorder passed the bank, moves, payments, projections, sealing and watch
suites. The late-consumer build passed compaction and deletion. The Postgres build returned
the same owner, balance and transaction count from Hyperdrive and D1. The move test that must
observe money in flight depends on timing. No read landed in that interval in one run on the
late-consumer build. The default build observed it.

A local-only wrapper made `setAlarm` throw during an alarm, including the replacement attempt.
The invocation failed, workerd retried it and the mirror received one credit. No crash route
ships in a Worker. Cloudflare retries a thrown alarm at most six times. A permanent storage
failure can outlast those retries.

## Bank cost

The same three tests ran against both optimized bank Workers under Wrangler: refund an
uncredited payment at its deadline, stop the Feed at a refused entry and replay or skip it,
and resume dropped state and event watches. The recorder ran beside the bank. A local counter
at the Worker binding counted SQL calls. The row log counted writes and alarm registrations.
The two runs used fresh storage. Polling and delivery timing can change the counts.

| Bank | 0.6.0 | M29 |
| --- | ---: | ---: |
| Wasm bytes | 6,839,560 | 6,779,591 |
| SQL calls | 16,621 | 16,551 |
| Rows written | 6,949 | 6,934 |
| Alarms set | 419 | 417 |
| Billed writes, including 123 at the recorder | 7,491 | 7,474 |

## Live verification

A disposable Cloudflare stage ran the same bank and recorder tests. The deployment program
used the local retry settings: 50 attempts, 20 ms initial backoff, 500 ms maximum. The Worker
code was unchanged.

- The payment refunded after 20.72 s, past its 20 s deadline. The timeline showed request,
  debit and refund in order.
- The recorder refused the second entry. Nothing passed it. Replay delivered entries 1
  through 5 in order. A separate stopped lane continued after a skip. The test took 55 s.
- Event and state watches resumed from their cursors in 3.11 s. The test disconnected the
  clients. It did not force isolate eviction, storage failure or a platform retry.

Usage reported zero Durable Object writes before the run, before teardown and after it.
The meter had not caught up. Count the local estimate of 7,474 writes against the day, not
zero. The stage used local deployment state. After unprotecting its archive and destroying
all six resources, the account inventory found no matching Workers, object namespaces, D1
databases, queues, buckets, KV namespaces, custom domains or zone routes.
