# M30: Single-node native host

Done 2026-12-26. Design: `docs/superpowers/specs/2026-12-26-m30-single-node-native-host-design.md`.

## What changes

The bank runs on one Linux or macOS machine. `gesta-deploy-native` checks a model, its
bindings and handlers, then opens a deployment through `gesta-native`. `gesta-sqlite` supplies
the SQLite adapter to Memory and the native host. These crates require a checkout. No release
or change to the minimum Rust version (1.91) accompanies this milestone.

A stage has one writer. Its catalog reserves a file before creation and records publication
before the first protocol write. A missing published file stops recovery. A pending deployment
resumes only with the same plan. Each store records its own migrations. Provisioning does not
roll back across stores.

An object lowers its wake in the same SQLite transaction as its work. The scheduler claims it
before I/O. The final transaction replaces the claim with the next deadline, including any
earlier wake from another turn. A failed handoff stops service. Startup reads registrations,
not outboxes, and makes interrupted passes due. Socket queues disappear on exit. A client
resumes from the last cursor it received.

The Worker and native HTTP adapters share route decisions, token checks and body limits.
Ordinary JSON bodies over 8 MiB now answer 400 on either host, including chunked requests.
The domain wire format and Durable Object schema did not change. A native stage is not a
Durable Object backup.

## Recovery evidence

`scripts/native_crash.py` killed the bank after the recorder saw `Debited` for a payment to
an absent payee. The process stayed down for 20.1 seconds. After restart only the recorder
was queried. It saw `PaymentRequested`, `Debited`, `Refunded` in order. The original command
then returned the same receipt marked duplicate. The payer's balance was 10 again.

The parent killed real child processes without unwinding. These are the other witnesses:

| Command | Boundaries and observations |
| --- | --- |
| `cargo test -p gesta-native --features test-hooks --test restart` | Reservation, creation, publication, activation, either side of commit, claim, target application and both sides of handoff. A separate ledger observed the timer before resend. Replay, send and live disconnects resumed at the client cursor. |
| `python3 -B scripts/native_crash.py` | Pending plan, migration and provisioned stores reopened. Prepared participants, committed primary and applied verdict converged to balances 6 and 14. Recorder, spool and ledger commits survived a lost answer. |
| `cargo test -p bank-native --features test-hooks --test history` | Archive put, missing segment, generation swap, keeper acceptance and archived watch fetch. Both the existing watcher and one opened from a saved cursor resumed. |
| `python3 -B scripts/native_rotation.py` | Registration and rotation visit. Premature retirement and reuse of stale evidence failed. The retained boxes opened after a completed rotation. |

A SQLite page limit forced a full database. A trigger refused the wake update. Neither failure
left a receipt. A second trigger refused completion and left the claim for restart. Pinning all
128 object slots refused another writer with 503 before reserving its file. Releasing one slot
let the same command commit at version 1. This tests the host limit, not exhaustion of the
machine's file table.

| Mutation in an isolated copy | Failing witness |
| --- | --- |
| Omit the transactional wake | `hard_kills_preserve_committed_work_and_discard_uncommitted_turns`: the observer timed out |
| Clear a running claim on recovery without scheduling it | Same witness, after the claim |
| Delete a queued item before its effect | `lost_answer_preserves_backoff_across_reopen_and_ledger_redelivery_is_idempotent` |
| Advance an attachment before sending | `send_before_attachment_and_close_on_either_failure` |

## Recovery costs

`cargo test -p gesta-native --features test-hooks --test restart -- --exact recovery_cost --ignored --nocapture`
ran on macOS arm64, debug build, local disk, alongside other checks. These are single samples,
not latency bounds. A cold host is a new runtime with no open object connections. The OS file
cache was not flushed. Ready means the index is rebuilt. The first effect is the first mirror
commit measured from the start of reopening.

| Ledgers | Timers | Object files opened | Index entries | Ready (ms) | Object bytes per ledger | First effect (s) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Future | 3 | 1 | 1.50 | 188416 | — |
| 100 | Future | 202 | 100 | 105.54 | 164331 | — |
| 1000 | Future | 1269 | 1000 | 502.28 | 102891 | — |
| 1 | Due | 1 | 1 | 0.87 | 77824 | 0.203 |
| 100 | Due | 100 | 100 | 32.24 | 77824 | 10.207 |
| 1000 | Due | 1000 | 1000 | 325.01 | 77824 | 31.291 |

The future timers had settled, including directory registration. The due timers had never
run. Each file opened once during recovery. The peak sampled at those opens was 12 descriptors
in every run. No idle run opened another object during 2.2 seconds, across two clock rechecks.
A large backlog can delay the first visible effect long after readiness.

| Settled ledgers | Hot writes | Longest synchronous write (ms) | Mirror lateness (ms) |
| ---: | ---: | ---: | ---: |
| 1 | 13 | 13.36 | 105 |
| 100 | 80 | 7.43 | 42 |
| 1000 | 78 | 6.78 | 67 |

## Platform comparison

Memory, native and local workerd ran the same scenarios. Native ran them directly and through
`gesta-client`. The ordinary and faulted suites covered 57 scenarios each. Postgres 17 added
one. Both HTTP hosts ran the unchanged conformance tests and the retained `fed`, `refused`,
`erased` sequence. Fault builds injected 30% delivery failures and 30% lost acknowledgements.
Local workerd used Wrangler 4.177.0.

Native and workerd each passed 30 default bank checks, the archived `rev2` reread, eight
upgrade checks and three Postgres projection checks. The upgrade runs used six owners, eight
note accounts and 32 split total watchers. The native admin client read Feed status, seeded
the directory and completed vault inventory after the default run. A separate Wrangler reload
disconnected both watches with code 1006. Both resumed without gaps.

Two timing assumptions changed. A
watch opened before payment observes the temporary debit that polling could miss. The first
backfill phase waits for incoming transfers to finish before it defines historical order.
A live event after the merge fence need not be sorted into that history.

Vault inventory exposed a shared probe bug. Views and directories have an identity but no
key table. They are not corrupt holders. A key object still requires its table, as does an
aggregate from before lazy table creation that supports keys.

The external Rust 1.91 rehearsal built a booking program from staged packages, exited with
work pending and reopened it to check the receipt and view. The native dependency graph
excludes Memory and Cloudflare. The wasm graph for core, host, migrations, state and the bank
domain excludes the native host, SQLite driver, tokio, mio and getrandom.

Formatting, targeted native and wasm Clippy, the client wire and watch suites, the docs tests
and the site build under `/gesta/` passed. The build checked internal links on 139 pages.

## Live Cloudflare comparison

On 2026-12-26 the same three bank test executables ran against native, local workerd and
a disposable Cloudflare stage. All nine checks passed. The deployment used the local retry
settings: 50 attempts, 20 ms initial backoff and 500 ms maximum. The Worker code was unchanged.

| Observation (seconds) | Native | Local workerd | Cloudflare |
| --- | ---: | ---: | ---: |
| Payment request to observed refund | 23.70 | 21.73 | 20.56 |
| Feed stop, replay and skip test | 52.04 | 52.89 | 56.35 |
| Event and state watch reconnect test | 1.19 | 1.18 | 3.65 |

These are single observations, not throughput or latency guarantees. The refund followed the
20-second deadline and restored the balance. The Feed stopped at entry 2. Replay delivered
1 through 5 in order. A separate skip delivered 1, 3 and 4 and reported 2 skipped. Both
watches resumed after client disconnects. Only native ran the process-kill tests.

The fresh local rehearsal logged 6,939 bank rows, 418 alarm registrations and 123 recorder
rows: 7,480 billed writes. The budget check allowed another 327 for first calls, doubled
that estimate and reserved 14,000 for prior runs, for a total of 29,614 against 50,000.
Account and stage usage reported zero Durable Object writes before deployment, before
teardown and after it. Analytics lag and exclude deleted namespaces. Count the estimate
against the day. The actual live write count is unknown.

After unprotecting the archive and destroying the stage, REST inventory found no matching
Workers, Durable Object namespaces, D1 databases, queues, R2 buckets, KV namespaces,
custom domains or zone routes.

## Limits

One local executor serializes synchronous writes. A slow disk delays unrelated objects.
The listeners are loopback only. There is no TLS server, replication, failover or online
migration. Stop the owner before backing up the entire stage. Keep its secrets separately.
A queue consumer must deduplicate by id. An external handler can receive the same request
again after committing it.

The full platform suite used local workerd. The live run covered only the three checks above.
Linux runs in CI. The local measurements here are from macOS.
