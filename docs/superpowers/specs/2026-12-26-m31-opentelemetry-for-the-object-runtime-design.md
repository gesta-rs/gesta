# M31 design: OpenTelemetry for the object runtime

Status: approved 2026-12-28. [Roadmap](../../PLAN.md). [Shared driver](../../milestones/m29-portable-object-host-contracts.md). [Native host](../../milestones/m30-single-node-native-host.md).

Pay a bank account that never opens. Lose the Feed recorder's answer after it accepts the
debit. Keep the Feed unavailable while the bank refunds the payer. The operator must be able
to distinguish a repeated send from a second debit and an outage from a stopped lane.

## Bank witness

Run one isolated payment in Memory, on native and under local workerd. Keep the scheduler and
both listeners running. The native recorder shares the bank process. Arm a test-only fault
for the payer's Feed entry after opening the account and catching up. Never install a public
fault route. Use a scripted test transport around the recorder and the equivalent Memory fault.

1. On the first batch containing `Debited`, let the recorder commit. Suppress its successful
   answer at the transport boundary and switch to unavailable before returning a transport
   error. Record the acceptance independently of telemetry.
2. Return 503 before writing on subsequent sends. `HttpHandler` treats both failures as
   unavailable. A 422 is a refusal and belongs in the separate stop and replay test.
3. Wait for both a 503 response and the refund, in either order. Observe the refund
   through the payment view and payer's balance, not the blocked Feed. Restore normal answers.
   Use bounded waits for the recorder to catch up and for the source to acknowledge the lane.
4. Assert one outage and one recovery, no spent attempts or stopped lane, repeated transport
   calls and one logical copy of each payment entry in order. Compare the account history and
   recorder keys independently. Never infer exactly-once application from telemetry.

Set `Limits::projection_outage` to zero for this witness (`GESTA_PROJECTION_OUTAGE_MS=0` on
Workers). The payment deadline is 20 seconds. The production outage threshold is 60 seconds.
In Memory test the default separately: a failure just before the threshold does not report,
crossing it without a send does nothing, the first unavailable result at or beyond it reports
once and a later successful application reports recovery. A short outage produces neither
transition. Compare typed facts on all hosts even when platform export is unavailable.

## Boundary

Start with work that outlives a successful request. Measure what the caller saw, what the
object committed and what another system answered separately. A commit can survive both a
lost answer and a lost observation. Never retry a domain operation to repair a telemetry gap.

| Owner | Responsibility |
| --- | --- |
| `gesta-core` | No changes to domain traits, model definitions or dependencies |
| `gesta-host` | Typed observations, classifications, names and units. Shared transaction and driver boundaries. No SDK, executor, exporter or clock dependency |
| `gesta-memory` | Optional per-run recorder using the scheduler clock. Preserve the journal, oracle and explorer schedules |
| `gesta-native` | Instrument local calls, transactions, scheduling and I/O. Provide optional native instrumentation without installing a subscriber |
| `gesta-client` | Optional outgoing HTTP spans and trace context for explicitly trusted endpoints |
| `gesta-cloudflare` | Structured console records and Workers custom spans at the same boundaries |
| `gesta-iac-cloudflare`, `gesta-deploy-cloudflare` | Generic Worker observability settings and domain deployment checks respectively |
| Bank and conformance executables | Own configuration, SDK lifetime, test collectors and fault scenarios |

Keep the existing object schema, archive, outbox, receipt, token, command and event formats.
No telemetry tables, extra wakeups, object scans, durable exporter queue or change to delivery
budgets. No tracing of pure domain functions, individual SQL statements, events in a fold or
frames on a live socket. No instrumentation of the IaC engine itself. No new public crate or
release required. Rust 1.91 and the existing wasm dependency restrictions still apply.

### Compatibility

Keep the minimum Rust version, domain API, HTTP and event formats, and stored object data.
Old deployment rows decode without migration. An absent nested observability declaration
means unmanaged, not disabled. Test decoding real pre-M31 shapes and planning an unchanged
stack. Serde defaults preserve data compatibility, not Rust source compatibility.

Accept a source break for exhaustive `WorkerScript` and `WorkerScriptAttrs` literals and
patterns. Add typed optional settings to props and normalized observed settings to attrs.
Keep constructors and the existing boolean builder. Migrate workspace literals and document
the new fields for external callers. Use the repository's incompatible-change minor release
policy when publishing. Do not hide settings in the flattened deployment policy. Keep existing
runtime `Config` literals and third-party driver implementations building.

`#[doc(hidden)]` changes documentation, not visibility. Cross-crate observation types are
public Rust API for compatibility checks. Use non-exhaustive enums and structs with constructors
or accessors, and default methods for new hooks. Keep them out of the application prelude.
The workspace upgrades them together. Treat incompatible changes as source breaks even for
hidden exports. Do not expose SDK types through the shared host contract.

## One observation contract

Add `gesta_host::observe`. Its vocabulary describes work, not a logging API. Use finite enums
for operation, outcome, reason, lane family and transition. Pass counts, durations and validated
model names separately. A sink cannot inspect a request, `Object`, `HostError`, `LaneReport`,
`DeadLetter` or `DrainSummary`. Convert these to safe fields in shared code before dispatch.
Use borrowed names for the call. Only a recorder that retains them needs to copy them.

- `Operation` identifies a timed scope. Start it before admission or I/O. End it once on
  success, refusal, error or cancellation. The adapter owns the active span and clock. A
  dropped future closes the scope as cancelled, never as successful. A process kill can lose it.
- `Commit` carries the transaction's new event count, measured commit bytes where known,
  protocol warnings and repair or refusal counts. An empty read is not a write. A separate
  transaction result records rollback or storage refusal without publishing staged effects.
- `Drain` carries completion counts, with separate records for each transition and refused
  erasure class. `Local` describes a timer or saga step. `Progress` reports one bounded unit of
  background work, including a wait or failure. Never report a whole job done from a page.
- Map each observation to its allowed instruments, attributes and log event in one place.
  Adapters supply clocks and transport, not their own interpretation of retry or acceptance.
  No arbitrary field map, string formatting of input or serialization of protocol structs.

### Ownership and call shape

The vocabulary is an internal contract between workspace crates, not an application observer
API. Keep cross-crate types in a doc-hidden module. Add default no-op methods to public driver
traits, not required fields on configuration structs. Applications compose native subscriber
layers and supply a meter. They cannot install a callback on an object transaction.

- Memory owns a recorder per run, disabled by default. A schedule starts with a fresh buffer.
  The recorder neither drives the scheduler nor becomes part of the oracle or cloned state.
- Native owns one adapter in `Inner`, shared by client clones and the scheduler. Capture the
  intended dispatch at open. A Worker owns immutable settings and creates a scope per invocation.
  Never store a current span or summary buffer on a shared Durable Object instance.
- At entry, test the enabled signals before constructing fields or reading a clock. The
  adapter's `begin(operation, parent)` returns an optional concrete scope. Pass a borrowed
  scope to synchronous helpers and give each concurrent future its own child with the same
  explicit parent. Re-enter the dispatch and span only while polling. No task inherits the
  caller's active span by accident. Start alarms with an explicit root.
- Shared code supplies `observe(fact)` after the relevant boundary. The adapter fans out to
  enabled signals. `finish(outcome)` consumes the scope. Drop closes unfinished scopes as
  cancelled once, without throwing. A trace sampling decision does not disable metric facts.
  SDK handles, subscriber dispatch and JS handles stay in the adapters.
- Compile optional dependencies out of default native builds. With instrumentation off, use
  the existing execution path without boxing futures, allocating buffers, copying names,
  formatting fields, reading additional clocks or issuing extra SQL. Keep existing operational
  diagnostics, with safe fields, and avoid duplicate records when export is enabled.

### Failure isolation

Treat application-installed subscribers and meter implementations as trusted synchronous
code. They must not block, panic, re-enter Gesta or do I/O. The runtime cannot preempt a
blocking subscriber. Do not promise isolation from process abort, memory exhaustion or an
application breaking that contract. The shipped adapters must bound work on the writer and
contain failures of their own instrumentation.

On native, isolate fallible telemetry calls, including construction, recording and finalization,
from the domain callback. Catch unwinding instrumentation failures at the adapter boundary
where unwinding is supported. Disable the failed sink for the scope. A drop during unwinding
must not invoke a failed sink again. Never wrap a domain panic as an instrumentation failure.
Export runs off the writer. Saturation, timeouts and exporter errors lose observations only.

On Workers, catch JS exceptions at the bridge. Prefer starting and ending a handle separately
from executing work. If an active-context API needs a callback, keep a single-use continuation
and its result outside the bridge. Only run without tracing if the callback never started.
Once started, await that same operation and return its original result even if closing the span
throws. No retry of a callback, transaction, send or wake on any telemetry error. Report a
bounded local failure count without calling the failing sink.

### Transaction ownership

Collect only fixed-size facts during synchronous work. No external callback, subscriber,
clock, formatting or export inside `transactionSync` or the native SQLite transaction. Take
the facts once per transaction, including on error and unwind. Discard staged facts on rollback
before scheduling a refold in a new transaction. A later successful call must not inherit them.

On success, finish the SQL commit and its wake obligation first. Detach the facts before a
nested watch pass or another transaction can consume them. Preserve wake publication, waiter
notification and follow-up work even if observation fails. Publish outside the storage borrow.
The adapter must not re-enter the object. Never introduce an await between commit and handoff.

`Object::take_warnings`, `take_refused` and `take_healed` are destructive reads. Share the
one result with the existing diagnostics and Memory journal. Memory retains its local evidence
and its existing error on a healed table. Only the count of refused events leaves the host.
The reason may quote another object's event. Include internal deliveries, participant commits,
local steps and maintenance transactions, not just calls through the HTTP router.

### Requests, commits and reads

Count a logical call at the serving host's `Domain` implementation, including admission and
response signing. Cover direct entry points that bypass it once. HTTP client, server and
`DomainExt` wrappers do not increment that counter again. A malformed HTTP request rejected
before dispatch has only a transport outcome. An internally delivered command has a delivery
span and a receiver transaction, not another external request.

Classify `Accepted` by `receipt.duplicate`. Keep `rejected`, `id_reused`, `invalid`, `conflict`,
`unavailable`, `pending`, `cancelled` and `failed` distinct. An expected domain rejection is not
an error span. A decision still awaiting resolution has an unknown outcome. Record attempts,
prepare conflicts and recovery separately. A participant applying a verdict is not a second
decision. Count events at the actual append, never by summing returned receipts. Exclude
refolds, copied inbox entries, rewrites and compaction roll-ups from new domain events.

Time `read_after` and `projected` through the final check. Distinguish `caught_up`,
`not_caught_up`, `overflow` and failure. Only report a timeout where the wait actually expired.
An overflowed token can answer immediately. A successful ordinary read says nothing about lag.

### Delivery and scheduling

1. Start `gesta.alarm` at entry. Measure lateness against the scheduled wake when known.
   Finish after the host hands off the next wake or reports a failure. A successful drain
   does not prove that handoff succeeded. Include failed passes and interrupted claims.
2. In `driver::run`, time each drain lap. Time a lane send around the actual external call,
   outside storage. A refusal can follow an acknowledged prefix. Record batch size and the
   transport outcome even if the subsequent completion rolls back. No send for an empty plan.
3. Use `Alarm::observed` after `complete` commits. Count only rows the source acknowledged.
   An already removed row contributes nothing. Consuming a dropped event need not write to a
   handler. An unavailable store, a deferral and a breaker hold spend no retry attempt.
4. Report `DrainSummary::remaining` once per completed lap, including zero. It includes future
   timers, stopped lanes and blocked work. It is neither a global gauge nor a count of due work.
   For each selected head use `max(0, plan_time - next_at)` before rescheduling. This measures
   lateness, not age since enqueue. Never use an HLC stamp.
5. Report `LaneChange` on the transaction that produced it. Include `Object::resume_lane` on
   the admin path for replay and skip. A dead-lettered sink head remains queued. A refused
   erasure is also held. Do not sum those overlapping counts as independent failures.
6. Observe `driver::local` separately. On failure, count the retry or dead letter only after
   `local_failed` commits. Distinguish the original deadline from a retry's scheduled deadline.

Use a monotonic clock for elapsed time where available and the scheduler's clock for deadlines.
Memory uses virtual time. Workers can report zero elapsed time for synchronous work between I/O
boundaries. Do not claim CPU time from that measurement. Omit unknown deadlines and unsupported
measurements rather than recording zero. Do not change the clocks used by domain code.

## Signal catalogue

Use scope `gesta` with the crate version. The executable supplies `service.name`,
`service.version` and `deployment.environment.name`. Use standard HTTP attributes where safe.
Framework fields start with `gesta.`. Resource fields do not become dimensions on every metric.

### Signal availability

The following table identifies the producer and any extra fact needed for the catalogue.
Carry extra facts in internal results, never serialized plans, replies or database columns.
Keep existing public return types by projecting the same internal result. If a fact is absent,
omit that sample and document the gap. Never substitute another clock or attribute a batch
total to one lane. Every metric also follows the dimension limits below.

| Signal family | Producer and boundary | Available split and required change |
| --- | --- | --- |
| Operations and waits | Serving `Domain` result, verified token and wait exit | Operation, declared target type, outcome. Preserve overflow before the wait and distinguish expiry at the waiter |
| Commit duration, size and appended events | Storage wrapper and successful append path | Object kind and result. Stage measured bytes and append count until commit. No second encoding. Omit size for writes without a protocol size |
| Decision attempts | Primary attempt loop and recovery driver | New or recovery. Return attempt count before outcomes collapse. Do not count participant calls |
| Alarm duration, lateness and failure | Native claim and handoff, Worker `drain_alarm`, Memory wake | Pass result and failure phase. Save the scheduled deadline before clearing it. Omit lateness on a cold Worker or recovered claim without the original deadline |
| Delivery sends | Actual transport boundary | Lane family and send outcome. Count entries in the call, not the whole plan |
| Delivery entries and remaining | Committed `DrainSummary` | Summary class only for entries. No lane or projection dimension for these totals |
| Outbox lateness | `Object::plan_drain` | Select `o.next_at` alongside `o.lane` in the same query when enabled. Retain only heads admitted to the plan, by family. Exclude local and withheld heads |
| Lane transitions, outages and refused erasures | Committed `changes`, `not_erased` and admin resume result | Transition and declared projection where known. Take elapsed time from `Recovered`, action from the admin request |
| Protocol warnings and storage | Transaction warnings, budget check and refusal result | Warning or refusal class. Use the existing size check only. Count storage refusal even when the transaction rolls back |
| Local steps and timer lateness | `run_local` head and `local_failed` completion | Select `last_error IS NOT NULL` beside `next_at`, never the error text. Preserve `fail_row`'s classification before reducing it to `Option<DeadLetter>`. Missing or idle is not a retry |
| Maintenance and watches | Active driver step, replay completion and close handler | Job family and outcome or finite close reason. Use existing page counts, omit unknown counts and idle probes |
| Worker rows and alarms | `RowCount::take` at invocation end | Workers only. No object key or exact per-request attribution across interleaving |

For a due local head, sample `max(0, dispatch_time - next_at)` as `gesta.local.lateness`.
For a `~timer:` head with `last_error IS NULL`, also record that delay as
`gesta.timer.lateness`. These are overlapping distributions, not counts to add. Scheduling
or replacing a timer inserts a fresh row. Both a counted retry and `put_off` set `last_error`
when moving its deadline, even when attempts stay zero. A failure marker therefore excludes
the original-deadline sample across restarts. Omit it if the original deadline is unknown.

This measures the deadline still on the row, not the first physical execution. A crash before
recording failure can leave the original deadline intact. Do not write a marker for telemetry.
Test a fresh timer, a deferred timer with zero attempts, a counted retry and a replacement
under the same key, reopening storage before dispatch in each case.

### Metrics

Names below include the `gesta.` prefix. Counters add deltas. Histograms record one sample per
stated unit of work. Use seconds for durations, `By` for bytes and explicit count units for
items. Keep instruments for the provider's lifetime. Sampling a trace must not sample a native
counter. Do not create one instrument per model definition or object.

| Instrument | Kind | Observation |
| --- | --- | --- |
| `gesta.operation.count`, `gesta.operation.duration` | Counter, histogram | One serving call by operation and outcome, including command, decision, read, read-after and projected |
| `gesta.commit.duration`, `gesta.commit.size` | Histograms | Write transaction elapsed time by result, committed bytes by the protocol's size calculation |
| `gesta.event.appended` | Counter | New domain events per committed stream write |
| `gesta.decision.attempts` | Histogram | Attempts per primary invocation, including resumed work marked as recovery |
| `gesta.alarm.duration`, `gesta.alarm.lateness` | Histograms | Pass time by result and delay at entry |
| `gesta.alarm.failure` | Counter | Failed pass by phase, including handoff |
| `gesta.delivery.duration`, `gesta.delivery.batch.size` | Histograms | One transport call by lane family and outcome |
| `gesta.delivery.entries` | Counter | Separate summary fields: delivered, retrying, deferred, unavailable, held and dead |
| `gesta.outbox.remaining`, `gesta.outbox.lateness` | Histograms | Rows per completed lap and delay per eligible head |
| `gesta.lane.transition`, `gesta.outage.duration` | Counter, histogram | State change by kind and elapsed outage on recovery |
| `gesta.protocol.warning` | Counter | Affected items by warning kind, not number of log lines |
| `gesta.erasure.refused` | Counter | Projection refusals requiring another erasure attempt |
| `gesta.local.step`, `gesta.local.lateness` | Counter, histogram | Saga or timer outcome and delay relative to the current scheduled deadline |
| `gesta.timer.lateness` | Histogram | Delay against an original timer deadline still present at dispatch |
| `gesta.job.duration`, `gesta.job.items` | Histogram, counter | Active step by family and outcome, count of items processed, never bytes mixed with items |
| `gesta.storage.size`, `gesta.storage.refused` | Histogram, counter | Existing budget samples and refusals, no additional size query |
| `gesta.storage.rows.written`, `gesta.storage.alarms.set` | Counters | Workers row accounting, not native SQLite change counts |
| `gesta.watch.replay.duration`, `gesta.watch.close` | Histogram, counter | Replay through live or interruption, close by classified reason |

A summary has no per-lane breakdown. Do not attach the last target's name to its totals.
Use lane family only where the observation names a lane. For projections, allow the declared
projection name on transitions and sends. Do not derive current stopped lanes from a difference
of counters across restarts. Query projection status. Preserve `GESTA_ROW_LOG` for local cost
measurement. Take its counters once. Totals survive interleaving within an instance, attribution
to one entry point is approximate. Never export the original row line with its object name.

### Resource limits and acceptance

These are initial defaults for Gesta's reference configuration, not performance measurements
or requirements on an application's own SDK. Check the effective configuration in tests.

| Resource | Bound |
| --- | --- |
| External export and Worker summaries | Off until explicitly enabled. Sample 1% of new native trace roots when enabled, 100% in isolated verification. Never sample native counters |
| Native log and span queues | 2,048 records each, batches of at most 512. Drop on overflow without waiting. No unbounded retry buffer |
| Export and shutdown | 5 seconds per export, 10 seconds total shutdown including a final flush. Periodic metric collection every 60 seconds |
| Metric dimensions | At most 256 attribute sets per instrument per provider including overflow. Reserve one aggregate overflow set. Never evict a live series to admit a key |
| Worker summaries | At most one 4 KiB UTF-8 summary per invocation, including envelope and omitted-sample count. Bound the accumulator before serialization |
| Duration buckets in seconds | 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900 |
| Count buckets | 0, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1,024, 4,096 |
| Byte buckets | Powers of four from 256 bytes through 4 GiB |

Use an overflow bucket above the last histogram boundary. Verify cardinality at the SDK or
Collector aggregation point, not by maintaining a per-object map. For a shared meter document
the required views and limits. Exercise both below and above the cap. Sum exported counts
including overflow. Summary truncation must not suppress a separate transition log.

Budget the whole application at the destination. For each instrument, count distinct attribute
sets including overflow, then account for resource labels, replicas and the backend's encoding.
For a classic histogram with 16 finite boundaries, the extra infinite bucket, sum and count
make 19 series per set. At the cap that is 4,864 series for one histogram on one instance.
Do not apply that multiplier to native histograms. Include SDK and application series sharing
the budget. Sum across instruments and stages, allowing for old and new instances during rollout.
Before enabling export, record the destination's series budget and the estimated peak. Measure
actual active series on the representative workload and a high-cardinality fixture. If either
exceeds budget, reduce dimensions or buckets and repeat before enabling that configuration.

Before instrumentation, freeze a representative payment, drain and hot-key workload, build
profile, hardware, sample sizes and repeated baseline runs. Record the noise range for p50
and p99 latency, CPU and wasm bytes. Agree and record numerical regression budgets from
that baseline before evaluating the changed build. Compare disabled, enabled with no sampled
traces and fully sampled builds under the same conditions. Reject results outside those budgets
or without a baseline. Independently require zero extra protocol queries, writes, alarm sets
and scans, and zero extra allocations and clock reads on the disabled path.

#### M31.1 comparison baseline

Freeze the pre-instrumentation bank at `990b3a5`, macOS arm64, Apple M2 Max, 12 logical CPUs,
Rust 1.93.1, release profile, no optional bank features. Use
`python3 -B scripts/native_baseline.py --release --runs 3 --samples 100 --concurrency 4 --samples-json target/m31/baseline.json`
after creating `target/m31`. Each run uses a fresh stage per workload. Latencies include
loopback HTTP, with 1 ms polling for completion. CPU is total child user and system time
including startup, setup and verification. Values are ranges across three runs, in ms.

| Workload | p50 | p99 | CPU |
| --- | --- | --- | --- |
| Pay through Paid | 42.012 to 44.655 | 55.889 to 181.058 | 2,687.334 to 2,991.869 |
| Four callers depositing on one key through receipt | 2.437 to 5.003 | 157.589 to 198.240 | 824.855 to 1,051.966 |
| Deposit receipt through Feed acknowledgement | 4.147 to 6.144 | 8.736 to 12.067 | 1,132.992 to 1,466.282 |

Compare the median of three runs with each column's upper endpoint for that workload.
Disabled instrumentation must stay inside that ceiling. Allow 5% above it with counters
but no sampled traces and 10% with full sampling to a local receiver. These are regression
limits, not service latency promises. A p99 here is the second slowest sample. Report all
runs. If control measurements on the same machine no longer fit the range, repeat the
unchanged control before interpreting the comparison. Do not move the ceiling to fit a change.

The native executable was 8,332,112 bytes. The default bank Worker built with
`worker-build --release --panic-unwind` produced 6,794,984 bytes of `index_bg.wasm`
with worker-build 0.9.0 and nightly `e25a27c33`.
Cap Wasm growth at 1% disabled and 5% enabled, using the same toolchain and features.
Measure the generated module, not a compressed upload.

### Telemetry loss

Keep bounded local diagnostics independent of export. Classify every **known** loss once at
the point that owns it. The reference adapter exposes a local snapshot for tests and shutdown
diagnostics. Where a healthy independent metric path exists, mirror known record losses as
`gesta.telemetry.dropped` by signal and finite reason. Never report a failure through the
failed queue, subscriber or exporter. No diagnostic about dropping a diagnostic.

| Condition | Meaning and evidence |
| --- | --- |
| Trace not sampled | Intentional sampling decision, not a drop. Report the configured rate separately |
| Queue full | Count rejected records as `queue_full` at enqueue, not on later flush |
| Export failed | Count failed batches locally. Count discarded records as `export_failed` only after final abandonment, not per retry. An unknown acknowledgement does not prove backend loss |
| Summary truncated | Include `summary_truncated` omitted-sample count in the bounded envelope. Keep sample counts separate from discarded record counts |
| Unsupported measurement | Show unavailable in the capability matrix. No zero sample or loss counter |

An SDK that exposes only batch failures must not invent a dropped-record count. Test saturation
and terminal failure independently, including a dead diagnostic path. A killed process or a
lost Worker invocation can leave no evidence. Never infer completeness from zero known drops.

### Logs

Log changes an operator can act on. Emit `gesta.lane.stopped`, `gesta.breaker.opened`,
`gesta.delivery.dead_lettered`, `gesta.erasure.refused`, `gesta.alarm.failed`,
`gesta.storage.full` and `gesta.schema.repaired` at error. Emit `gesta.dependency.outage`
and `gesta.protocol.warning` at warning. Distinguish dropped marks, expired parking, oversized
decided parts, undecidable recalls and refused view events. Include the affected count.

Emit `gesta.lane.resumed`, `gesta.breaker.closed` and `gesta.dependency.recovered` at info.
Include replay versus skip and recovery duration where known. Never suppress transitions.
Coalesce repeated identical failures within a pass by finite reason, with a count. Do not keep
an unbounded per-key suppression cache. Ordinary successes require no log. Correlate a record
with its current trace and span if the adapter supports it. No logs assembled from error text.

### Traces and durable causes

Use static names such as `gesta.command`, `gesta.decision`, `gesta.read_after`,
`gesta.object.commit`, `gesta.alarm`, `gesta.outbox.drain`, `gesta.delivery` and
`gesta.projection.write`. Add spans for active saga steps, prepare and recovery, archive I/O,
refold, backfill, merge, rewrite, compaction, key rotation, follower sends and watch replay.
Skip idle job probes. End a watch handshake at acceptance. Never hold a span for the socket's
lifetime or a maintenance run's whole history.

Use parent and child scopes for synchronous work and calls awaited by the parent. Scope context
to each future poll, not an entered thread-local guard across an await. Concurrent lanes are
siblings. A client cancellation does not cancel or reclassify a commit.

For in-process calls use the application's current span under the serving dispatch as the
parent at call entry. Capture the dispatch at open, never the opening span. Restore the
caller's context on return, error or cancellation. For HTTP, the server boundary selects the
parent once. Framework work nests under that server span. Do not create a second server root
or replace an application's installed subscriber, provider, meter or sampling policy.

Public inbound HTTP starts a fresh trace by default. Accept a valid W3C `traceparent` only
from an explicitly trusted peer on a configured ingress. Establish trust independently of
request headers. Missing, malformed, repeated or untrusted context starts a new trace.
Do not use the sampled bit for admission. Never use trace IDs for authorization, routing,
deduplication or causal order. No baggage or implicit forwarding of incoming trace headers.

Outbound injection is off by default. Opt in by exact destination origin (scheme, host and
effective port). Inject the current client span's context, not the caller's raw header.
Recheck every redirect before sending. Strip propagation headers on untrusted hops and
refuse HTTPS downgrades for traced requests. If the transport cannot enforce this, disable
automatic redirects on the instrumented path. Apply the same policy after timeout or client
reconfiguration. Never propagate to arbitrary handler URLs. Verify platform-managed propagation
in the Worker privacy probe, including whether public callers can choose the parent.

Each alarm starts independent work. A retry gets a new span. Do not parent a batch to its first
message or infer a producer from an object key. M31 ships no persisted trace context. In a
separate test fixture, carry bounded producer span contexts through a batch, a lost answer and
a restart. Verify multiple links, missing and unsampled producers, a cap on links and old rows
without context. Check what each backend can represent. Record bytes, write cost, retention and
privacy implications before proposing a storage change. Without that change, a restarted alarm
cannot be traced back to an individual request. Say so in the guide and bank demonstration.

## Adapters and deployment

### Native

Put `tracing` spans and structured events and direct OpenTelemetry `Meter` instruments behind
an optional `telemetry` feature. The application supplies the meter at open through an additive
builder or open method. Existing `Config` literals and `open` calls stay valid. Carry the span
dispatch into the scheduler and local tasks. No implicit global provider, environment reads or
subscriber installation in a library. An application with a subscriber can compose its layers.

Run a consumer fixture that initializes its own SDK and subscriber first. Open the stage under
one span, then call the local client under an application payment span. Assert that
`gesta.command` is its child and `gesta.object.commit` is the command's child. A subsequent
application span must be a sibling of the command. Repeat with overlapping requests and after
cancellation. Verify parent IDs at the receiver, single export through the application's layers
and an independent alarm root. Closing the stage must leave the application's SDK usable.

The bank demonstrates `tracing-subscriber`, [tracing-opentelemetry](https://docs.rs/tracing-opentelemetry/)
for traces and [opentelemetry-appender-tracing](https://docs.rs/opentelemetry-appender-tracing/)
for logs. Use `opentelemetry`, `opentelemetry_sdk` and [opentelemetry-otlp](https://docs.rs/opentelemetry-otlp/)
with HTTP/protobuf for all three signals. Select compatible versions together on Rust 1.91.
Filter by target so SDK diagnostics cannot feed their own exporter. Do not turn metric updates
into log events or export the same log through two bridges.

The executable opts in explicitly. Use standard `OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP_ENDPOINT`
and SDK resource and sampling settings. Keep exporter credentials outside the model, stage and
command line. Validate configuration before serving. Use bounded batch queues, a periodic metric
reader and time-limited export off the single-writer runtime. On saturation drop telemetry, not
work. Report drops locally without recursively logging. Stop producers before a bounded shutdown
flush outside the current-thread executor. Do not depend on flushing for recovery.

### Cloudflare

| Mode | Logs | Traces | Metrics |
| --- | --- | --- | --- |
| Native OTLP | Structured OTLP logs | Native spans | Direct SDK instruments |
| Workers standard | Safe structured records | Only after the privacy gate | Platform metrics only |
| Workers summary export | Standard records plus bounded summaries | Same gate, independent of summaries | Optional derived estimates |

#### Feasibility gate before instrumentation

Use synthetic data in an isolated Worker. Test logs alone, automatic tracing, custom spans
with automatic tracing and each proposed destination separately. Check request, Durable Object,
alarm, error and panic paths. Inspect raw platform records and the receiving endpoint before
any Collector transformation. Check console envelopes as well as application fields. Local
workerd can prove bridge behavior, not production capture. A live probe needs the same approval
and cleanup as the final comparison. Until verified, leave the affected capability off.

For each mode, record whether paths, queries, `after` tokens, headers, exception text and
Durable Object identifiers can be excluded **before capture**. Treat platform object IDs as
sensitive even if opaque. Do not enable tracing where those fields cannot be excluded.
Custom spans require platform tracing. If automatic capture fails, neither form of tracing
ships enabled for that deployment. If platform log envelopes fail, do not enable external
log export or summary export there. Preserve safe local observations. Publish a capability
matrix with evidence for each supported combination. M31 does not require Worker trace parity.

#### M31.1 decision: local observations only on Workers

Run `spikes/scripts/s31_otel.mjs` and `spikes/scripts/s31_summary.mjs target/m31/baseline.json`
with `npx --offline --package=wrangler@4.177.0 -c 'node SCRIPT'`, substituting each command
for `SCRIPT`. The second needs `otelcol-contrib` 0.167.0 on PATH or in `OTELCOL_CONTRIB`.
Both receivers bind to loopback. The daily external ingestion budget is zero.

| Local workerd mode | Evidence before any Collector transformation | Decision |
| --- | --- | --- |
| Console and zero trace sampling | Exact synthetic object ID on console records, exception text in logs | Do not export logs or summaries |
| Automatic spans | Path, query, `after` canary, object ID and handler error in traces | Do not enable tracing |
| Custom spans | Active through overlapping calls and the alarm, same exposure as automatic spans | No independent safe custom span mode |

The probe saw no matching caller trace ID. Absence in a bounded local capture is not proof
of exclusion. Zero trace sampling is not a production logs-only configuration. Production
destinations, Rust unwinding and Rust future context remain unverified. Keep the privacy gate
closed. These probes do not authorize a live run or a change to existing Worker settings.

Replay the 900 native duration samples as synthetic single-series invocations, not a traffic
forecast. With one sample per summary the Collector received 900 summaries in 122,202 OTLP
JSON bytes. Grouping up to 16 per workload per run gave 63 summaries in 8,696 bytes. No
summaries were missing. The connector preserved all 17 bucket counts as separate monotonic
deltas, not a native histogram. With summary and sample counts this took 57 series for three
workloads. Under saturation the 4 KiB reservation admitted 19 series and reported 237 omissions.

Analytics Engine would take one point with 18 doubles per summary. Bucket counts matched
before write. Miniflare 5.20261217.1 accepted even 21 doubles but stored nothing locally.
Delivery, adaptive sampling and actual ingestion cost are unverified. Neither transport
qualifies for deployment. Keep the experiments outside the runtime.

#### Workers adapter

Use [Workers custom spans](https://developers.cloudflare.com/workers/observability/traces/custom-spans/)
through a small `wasm-bindgen` bridge to `cloudflare:workers` where the Worker SDK lacks the
API. Reuse platform request, Durable Object and binding spans. Test active context across Rust
futures, alarm entry and overlapping calls. A missing tracing API or disabled sampling must
leave the operation intact and execute its callback once. No native SDK, exporter thread,
custom export fetch or new alarm in wasm.

Use structured console objects for logs. [Workers OTLP export](https://developers.cloudflare.com/workers/observability/opentelemetry-export/)
supports logs and traces, not custom metrics. Standard mode needs no Collector. In the optional
summary experiment, emit finite counter deltas and histogram bucket counts, never a distribution
inferred from a mean. Require unsampled logs for totals. Use the summary alone for derived
metrics, not a second copy from transition logs. Report truncation and delivery losses separately.

Compare a pinned version of the alpha Collector [signal-to-metrics connector](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/connector/signaltometricsconnector/README.md)
and [Workers Analytics Engine](https://developers.cloudflare.com/analytics/analytics-engine/)
against Memory on the same workload. Check histogram fidelity, sampling, missing records,
series limits, extra bindings, bytes, ingestion cost and invocation count. Set a stage's daily
ingestion budget before enabling the experiment. Bound projected volume by invocation count
times the summary cap. Leave it off if traffic is unbounded or exceeds the agreed budget.
Neither backend is required for M31. If neither qualifies, document the results and ship
standard mode only. Never present derived estimates as native counters or billing evidence.

#### Worker settings and ownership

Keep `WorkerScript::observability(bool)` for the legacy top-level switch and its existing
default for Workers Logs. Add optional per-signal declarations to `WorkerScript`, forwarded
by `DomainWorker`. The generic provider rejects a disabled parent with enabled children and
rates outside `[0, 1]`. The domain guard rejects sampled summary export and combinations that
fail the privacy gate. Destinations are names
of preconfigured account resources. No credentials in props or state, automatic creation of
destinations, zone rules or third-party accounts.

| Declaration | Create | Existing Worker, including adoption |
| --- | --- | --- |
| Unspecified | Leave nested settings to platform defaults | Preserve observed fields. Removing a declaration relinquishes ownership without disabling or deleting |
| Configured | Enable the signal and set declared fields | Manage enablement and only explicitly declared fields. Preserve omitted siblings |
| Disabled | Set that signal's `enabled` to false | Disable just that signal. Preserve destination names, sampling and persistence unless explicitly managed |

An omitted destination list is unmanaged. An explicit list owns the whole list, including an
explicit empty list to clear it. Show additions and removals in the plan. Never infer ownership
from the remote value. Require explicit configuration to replace an existing list. Refuse
any change that would silently enable an unmanaged external destination. A user who
wants to stop export must explicitly disable it or clear its managed list before relinquishing it.

Decode old state with serde defaults meaning unspecified. Normalize destination order and API
defaults on read. Keep observed attributes separate from desired ownership. Compare only
managed fields for drift and repair. Claim before writing. For a tag-only change omit
observability from the patch. If the [Worker settings API](https://developers.cloudflare.com/api/workers/methods/update)
replaces a nested object, merge declared fields into a fresh observation and preserve siblings.
Refuse an update that cannot preserve unmanaged fields. Re-read after apply or a lost answer.
A version upload must not reset settings. Test create, legacy upgrade, adoption, refresh,
managed and unmanaged drift, explicit disable, clearing, relinquishing, unrelated tag and
version updates and interrupted writes against the fake. Confirm a second plan is a no-op.

#### Domain deployment safety

Ownership decides what the provider may change. Safety decides whether the application may
run with the result. `gesta-iac-cloudflare` preserves unmanaged settings for generic Workers.
It supplies observed and effective settings to `WorkerGuard` without interpreting domain data.
`gesta-deploy-cloudflare` enforces the privacy matrix in `DomainGuard`. A serving version's
settings alone are insufficient. Include Worker-level settings and distinguish an unreadable
field from a documented API default.

Validate declared settings at plan time. After claim, merge the declaration with a fresh read
and check the effective configuration before patching or uploading. Include adoption, resumed
deploys and unmanaged destinations. For a new Worker, check the resulting settings before
uploading any domain code. Apply these rules even when the program declares no nested settings:

| Effective configuration | Domain guard decision |
| --- | --- |
| Verified safe, including inherited settings | Allow deployment without taking ownership of omitted fields |
| Unsafe inherited capture or export | Refuse before upload. Name the signal and remediation, not destination credentials or captured data |
| Missing evidence needed to establish safety | Refuse. Do not interpret a failed read as disabled |
| Explicit disable makes the deployment safe | Allow the disabling change, preserve destination names, then confirm disabled before upload |

Check intermediate states too. Do not enable a signal on the old serving version unless it
is safe there. If necessary deploy with capture disabled, verify the new version, then enable
only the approved settings. Refuse a transition without a safe order. Recheck after a lost
answer and before continuing. Never silently disable or remove unmanaged settings to pass.

A refresh or drift inspection must surface unsafe effective settings even when the provider
does not own the changed field. Block the next guarded deployment until corrected. A cached
no-op plan is not a live safety check. Out-of-band edits can start capture immediately. Gesta
does not continuously monitor the account or undo past capture. Test a generic adoption and a
domain adoption of the same unsafe configuration, missing evidence, explicit disable, a lost
disable acknowledgement, and post-deploy drift with no automatic takeover.

## Data boundary

Allow only declared model and type names, declared command and projection names, finite kinds,
classified outcomes and numeric measurements. Resolve names against the model before emission.
Use `unknown` for an unrecognized name. Never emit a lane string, address, object or subject
key, command or decision ID, event body, sealed box, rejection, token, URL, header, SQL, panic
text or raw error. Hashing a key does not bound cardinality. Keep trace IDs out of metrics.

Audit existing `console_*`, panic hooks, `eprintln!`, SDK diagnostics and the development row
log before enabling export. Replace unsafe framework messages at source. Refuse row logging
with external log export. Test a distinctive canary in the URL path, `after` query, handler
error, database error and payload. Inspect raw emitted records before Collector processing.

[Automatic Worker spans](https://developers.cloudflare.com/workers/observability/traces/spans-and-attributes/)
can include full URLs, queries and Durable Object IDs. The Worker client sends a consistency
token in a query. Platform records and application console output do not pass through the
shared classifier. Disable invocation logs where needed. Keep automatic tracing and external
export off by default. If a route cannot exclude sensitive platform fields before capture, do
not enable that signal for the deployment. Demonstrate the supported configuration separately
from an isolated synthetic trace probe. Collector redaction cannot undo upstream capture.
Document exactly what the platform sees and which signals are safe to enable together.

## Build order and exit criteria

These are internal checkpoints of one milestone, not separate releases.

1. **M31.1 Feasibility.** Run the Cloudflare privacy, custom-span and metric probes. Record unsupported
   or unverified modes. Freeze workload baselines and budgets before instrumenting production.
2. **M31.2 Contract.** Define the vocabulary, scopes and deterministic Memory recorder. Assign each
   catalogue entry its producer, dimensions and omission rule from the availability table.
3. **M31.3 Runtime.** Prove transaction, command, read, drain, scheduling and warning semantics. Exercise rollback,
   late completion and fault isolation before connecting any exporter.
4. **M31.4 Native.** Wire the bank to a local OTLP receiver. Decode protobuf for all three signals. Run
   the bank witness, test an application-owned subscriber and check both dependency graphs.
5. **M31.5 Cloudflare.** Wire the supported Workers modes and provider settings. Run the local bank witness, provider
   ownership and interruption suites. Verify raw records before approving any external export.
6. **M31.6 Closure.** Complete local jobs, maintenance, decisions, watches and durable-link experiments. Measure
   overhead. Publish the catalogue, setup, capability limits, sampling, trusted propagation,
   privacy and troubleshooting guide with compiled examples. Record the platform decisions.

Compare semantic observations, not timestamps, span IDs, interleaving order or exact retry
counts across hosts. Force full sampling in isolated tests. Preserve existing conformance and
crash witnesses with telemetry off and on. Use bounded waits and independent effects as proof.

| Fault or boundary | Required evidence |
| --- | --- |
| Duplicate, changed payload under one ID, domain rejection | Distinct request outcomes. One original append, no new committed events on resend |
| Failed SQL, failed wake registration, panic, refold scheduling | No staged success or leaked warning on the next turn. Separate scheduling outcome |
| Commit then lost answer or kill | State and receipt survive. Missing telemetry is allowed. Resend does not recreate a commit observation |
| Partial batch, lost acknowledgement, failed completion | Transport calls visible. Only committed source progress counted. One logical target effect |
| Unavailable, deferred, held, stopped, replay and skip | Correct attempt accounting, one transition per state change, correct admin recovery path |
| Cause expires, mark cap, refused erasure, schema repair | Exact affected counts without payloads, SQL or reasons copied from protocol data |
| Wait expiry, overflow, decision contention, timer after restart | Distinct wait outcomes, recovery separate from requests, current deadline measured without inventing an original due time |
| Concurrent requests, overlapping lanes, cancelled watch | No context bleed, leaked scope or extra close. A new alarm has no stale request parent |
| Public and trusted ingress, malformed context | Only a trusted valid parent joins the trace. Public sampling hints cannot force admission |
| Redirect between two test origins | Only an opted-in origin sees `traceparent`. Check same-origin, changed port, untrusted redirect and downgrade, including after timeout reconfiguration |
| Existing application SDK | Nested parent IDs, restored caller context, no duplicate records and no provider shutdown by the stage |
| Application series budget and telemetry loss | Compare estimated and observed destination series during rollout. Separate rejected records, abandoned batches, sampling and unsupported signals |
| Zero trace sampling, full queues, stalled receiver, shutdown | Counters still work without spans. Writer progresses, queues stay bounded and flush respects the total deadline |
| Failure at scope creation, observation after commit or close | Inject native instrumentation unwind and JS throws before and after callback entry. Original result, one callback, one wake obligation, intact notifications and no duplicate send |
| Subscriber dispatch and dropped futures | Interleave lanes on the same thread. Each scope finishes once under the right parent. A domain panic still rolls back |
| Summary cap, series overflow and blocked Worker capture | No oversized summary. Omission count and overflow totals agree with fixtures. Unsafe signal stays off |
| Many keys, hostile names and canaries | Fixed series count for the same definitions. No canaries in framework records or enabled export paths |

Mutation-check reporting before completion commits, counting duplicate receipt events, losing
an admin resume, leaking a raw error and carrying an active span across unrelated futures.
Record the named failing tests. Compare disabled, enabled unsampled and fully sampled runs on
the same bank workload. Report latency distributions, CPU, wasm size, bytes and records per
command and drain, dropped observations and Collector traffic. Check SQL rows and alarm sets
against the uninstrumented case. No extra protocol writes or scheduling work.

Run offline checks, native restart tests and local workerd before a live comparison. A real
account run needs explicit approval, a local estimate below 50,000 written rows, approved
destinations and synthetic data. Check usage before and after, remove the stage and verify
inventory. Report unverified platform behavior rather than inferring it from a local Collector.
