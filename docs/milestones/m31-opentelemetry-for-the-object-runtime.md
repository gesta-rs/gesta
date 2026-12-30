# M31: OpenTelemetry for the object runtime

Done 2026-12-29. All three native modes met the frozen CPU and latency limits after the
directory fix. The historical control varied across runs. Worker capture remains off.
Verification used local workerd and loopback receivers, not a live account.

Design: `docs/superpowers/specs/2026-12-26-m31-opentelemetry-for-the-object-runtime-design.md`.

## What the observations establish

The bank refunded the payer while Feed was unavailable. The recorder committed `Debited`,
lost its answer, then answered 503 before writing. The payer's history contained one debit.
The recorder saw that debit twice and kept one copy. After recovery its sequence matched the
history. Memory, the native executable and local workerd each reported one outage and one
recovery. Neither failure spent a retry attempt. The witness uses a zero outage threshold.
The default is 60 seconds. Crossing that threshold without another send reports nothing.

The 30-instrument [catalogue](/guides/observability/) separates
physical sends from committed progress. A failed completion publishes no acknowledgements.
A process can die between commit and observation. Neither replay nor a duplicate receipt
reconstructs lost telemetry. The runtime writes no observation tables, trace headers or
correlation fields to event history, messages, receipts, attachment data or tokens.

The native stage borrows a meter and captures the opening subscriber, not the opening span.
The application owns shutdown. Each poll restores the caller's context. A watch handshake
ends at acceptance. Replay ends at `live` or interruption. A close consumes the socket's
close signal once. An alarm starts a new trace. A job measurement covers one active step,
not the time between its alarms. Unknown item counts contribute no sample.

Reopening SQLite preserved the deadline distinction for a fresh timer, a deferral with zero
attempts, a counted retry and a replacement under the same key. A failed SQLite commit
preserved the original deadline and reported no retry. On the same policy receive, timer,
plan and completion, both modes made 38 SQL calls or size checks, returned 12 rows, took
zero full-scan steps, wrote 10 rows and requested two wakes at the same deadlines.
These are shared protocol measurements, not Cloudflare billing estimates.

## Export boundaries

The native bank uses loopback HTTP/protobuf only. The executable tests decoded spans, logs
and cumulative metrics. Zero trace sampling kept the counters. An application-owned provider
remained usable after closing the stage. A stalled receiver did not block the writer. The
queues hold 2,048 records each. The shutdown budget is 10 seconds for all three signals.
The SDK fixture retained 12 sets for 13 samples below the cap. Above it, 302 samples occupied
256 sets, with 46 samples in overflow. A failed export counts abandoned records, not proof
that the receiver discarded them.

Workers retain local diagnostics only. In local workerd, console envelopes included the
synthetic Durable Object ID and logs included exception text. Automatic spans included the
path, query, consistency token, object ID and handler error. Custom spans required automatic
tracing. Filtering at the destination comes too late. The deployment guard checks effective
capture before uploading domain code, including settings the stage does not own.

`WorkerScript` and `WorkerScriptAttrs` gained optional `logs` and `traces` fields. Exhaustive
Rust literals need both fields. Old stored attributes decode with defaults. Omitting a signal
leaves it unmanaged. A guarded deployment can still refuse an unmanaged setting. No object
schema migration, new public crate, minimum Rust increase or Worker toolchain change is required.

In the summary experiment, Collector 0.167.0 received 900 one-sample summaries in 122,202
OTLP JSON bytes, or 63 grouped summaries in 8,696 bytes. All 17 bucket counts survived as
separate monotonic deltas. Three workloads needed 57 series. The 4 KiB fixture admitted 19
series and counted 237 omissions. Local Analytics Engine accepted a point but provided no
stored result to check. Neither path qualifies for deployment. No live account, external
destination or paid ingestion was used. Production exclusion, delivery and cost remain unverified.

## A restarted batch cannot name its producer

`bank-native --test durable_links` used a separate SQLite fixture. Six rows included a legacy
row, a missing context and four producer contexts. The cap admitted three links, including
one unsampled producer. After a lost acknowledgement and reopen, the next root carried the
same three links and applied zero new effects. The Rust SDK and OTLP protobuf preserved the
IDs and sampling flags. Three links added 105 bytes to each encoded span. No supported
Worker trace path can carry them.

| 1,024 rows in one transaction | Live context bytes | Insert WAL bytes | Delete WAL bytes |
| --- | ---: | ---: | ---: |
| Original table | 0 | 16,512 | 12,360 |
| Nullable column, no context | 0 | 20,632 | 12,360 |
| 25 bytes per producer | 25,600 | 45,352 | 12,360 |

Each case inserted and deleted 1,024 rows. The cap limits export, not retention. Four
contexts retained 100 bytes through restart and zero live bytes after acknowledgement.
WAL frames and backups can outlive deletion. Even an unsampled ID can correlate a stored
row with another system. M31 does not store these links.

## Mutation evidence

Each change below broke the named test in an isolated copy. The unmodified tests passed.

| Deliberate change | Failing test |
| --- | --- |
| Publish remaining rows before completing the source transaction | `a_failed_completion_reports_the_send_and_alarm_but_no_source_progress` |
| Credit the event count on a repeated receipt | `a_receipt_retry_and_id_reuse_are_not_new_acceptances` |
| Omit the admin resume observation | `a_failed_resume_emits_nothing_and_a_success_names_the_action_once` |
| Log a raw storage error | `duplicate_reuse_rejection_and_sql_rollback_do_not_append` |
| Hold an entered span across a suspended future | `application_owns_dispatch_and_providers` |

The privacy check found the SQL canary in the protobuf. The context check found a parent
on an unrelated span created between polling two waits and dropping the first one.

## Frozen overhead gates

### Initial measurements

Before the directory fix, the disabled, unsampled and sampled builds passed every latency
gate and missed every CPU gate. The unchanged `990b3a5` bank also exceeded every CPU ceiling
twice. Its executable matched the frozen size. The repeated control missed the hot-key p99
ceiling. We kept the original limits and measured cold provisioning separately.

The machine reported macOS arm64, Apple M2 Max, 12 logical CPUs and Rust 1.93.1, as at
M31.1. Run `python3 -B scripts/native_baseline.py --release --runs 3 --samples 100 --concurrency 4`
with `--mode disabled`, `--mode unsampled` and `--mode sampled`. Use `--samples-json` with
a different path per mode. The unchanged control uses the same driver with no features.
Each run starts a fresh stage per workload. Polling sleeps 1 ms. CPU counts child user and
system time through startup, setup and verification, including the enabled bank's final
flush but excluding the receiver process. Disabled runs keep the original shutdown path.

Each cell gives the three runs in order, in milliseconds. The gate compares the median
with the frozen upper bound, plus 5% for unsampled or 10% for sampled. The p99 is the
second slowest operation of 100. Payment ends at `Paid`. Hot key ends at receipt with four
concurrent depositors. Feed starts at receipt and ends at acknowledgement.

| Workload | Mode | p50 | p99 | CPU |
| --- | --- | --- | --- | --- |
| Payment | Frozen ceilings | 44.655 | 181.058 | 2991.869 |
| Payment | Control | 40.060 / 40.349 / 41.056 | 49.211 / 50.713 / 130.982 | 4269.216 / 4282.691 / 4255.573 |
| Payment | Disabled | 39.397 / 35.102 / 40.563 | 47.598 / 46.078 / 120.548 | 3648.696 / 3858.750 / 2586.552 |
| Payment | Unsampled | 38.899 / 39.052 / 39.875 | 102.600 / 49.423 / 52.375 | 3479.366 / 4357.871 / 4412.721 |
| Payment | Sampled | 39.993 / 38.763 / 38.939 | 97.994 / 47.817 / 50.257 | 4433.857 / 4412.426 / 4422.164 |
| Payment | Repeated control | 38.513 / 39.176 / 40.080 | 47.557 / 100.836 / 133.657 | 4206.017 / 4478.251 / 4622.472 |
| Hot key | Frozen ceilings | 5.003 | 198.240 | 1051.966 |
| Hot key | Control | 2.608 / 2.502 / 2.548 | 242.349 / 163.371 / 155.420 | 2540.243 / 2483.047 / 2479.483 |
| Hot key | Disabled | 2.365 / 2.351 / 2.609 | 158.155 / 189.614 / 218.048 | 1606.488 / 2844.021 / 2546.465 |
| Hot key | Unsampled | 2.465 / 3.134 / 3.385 | 205.465 / 164.297 / 212.701 | 2676.954 / 2471.244 / 2081.102 |
| Hot key | Sampled | 2.495 / 2.578 / 2.644 | 199.359 / 209.242 / 187.698 | 2863.015 / 3061.758 / 2988.548 |
| Hot key | Repeated control | 2.401 / 2.495 / 2.439 | 262.154 / 237.505 / 141.058 | 2768.780 / 2786.492 / 2870.026 |
| Feed | Frozen ceilings | 6.144 | 12.067 | 1466.282 |
| Feed | Control | 3.947 / 4.136 / 3.815 | 5.270 / 94.653 / 7.716 | 2922.911 / 3022.291 / 2731.055 |
| Feed | Disabled | 3.889 / 4.069 / 5.491 | 4.472 / 8.384 / 9.535 | 1528.458 / 2469.198 / 2255.878 |
| Feed | Unsampled | 4.167 / 4.057 / 4.037 | 4.685 / 4.821 / 5.542 | 1341.246 / 2731.271 / 2292.788 |
| Feed | Sampled | 3.889 / 4.010 / 4.137 | 4.356 / 4.458 / 6.253 | 3470.913 / 3319.149 / 3294.736 |
| Feed | Repeated control | 3.816 / 3.810 / 3.980 | 9.453 / 4.400 / 9.010 | 2941.622 / 3063.587 / 3017.197 |

The native executable measured 8,332,112 bytes before, 8,421,168 disabled and 10,012,656
with telemetry. The uncompressed bank Wasm measured 6,794,984 bytes before, 6,678,450
default and 6,793,595 with `local-observe`. Both fit the 1% and 5% growth limits respectively.
These builds used `worker-build --release --panic-unwind`. The enabled module is a test
fixture, not an OTLP exporter.

### After the native directory fix

A first pass visits 256 leaves. With one account, 255 need no permanent storage. The native
host now runs a pass against an unregistered leaf in memory. It still delivers the pass and
returns the shared protocol's answer. A listing or rewrite close still creates the file.
A repeated empty pass left no registration. A close followed by restart and the first listing
still blocked a delayed rewrite pass.

Three fresh stages each registered 18 directory databases instead of 273. In a separate
50-deposit diagnostic, mean child CPU through verification fell from 2,397 to 833 ms.
The interval from ready to first account settlement fell from 1,701 to 381 ms of CPU.
The final 20 deposits including verification took 31 ms before and 33 ms after. These
phase measurements are not the acceptance benchmark.

The same 100-operation benchmark and original ceilings gave the following results in ms.
All 27 medians for the changed bank passed. The unchanged control missed every CPU ceiling
before and after. It also missed Feed p99 before and hot-key p99 after. The native executable
measured 8,420,784 bytes disabled and 10,011,536 bytes enabled. Neither enabled mode reported
dropped records.

| Workload | Mode | p50 | p99 | CPU |
| --- | --- | --- | --- | --- |
| Payment | Control | 39.155 / 41.732 / 42.472 | 46.776 / 144.251 / 64.013 | 3990.076 / 4267.192 / 4319.712 |
| Hot key | Control | 5.451 / 2.454 / 2.444 | 174.540 / 211.178 / 147.758 | 2427.957 / 2547.254 / 2683.060 |
| Feed | Control | 4.363 / 3.992 / 4.313 | 16.116 / 12.798 / 7.628 | 2842.735 / 2861.078 / 2894.209 |
| Payment | Disabled | 43.543 / 43.529 / 43.305 | 52.724 / 53.203 / 51.996 | 2580.081 / 2541.953 / 2553.714 |
| Hot key | Disabled | 2.471 / 2.431 / 2.442 | 33.775 / 35.056 / 40.899 | 910.527 / 887.687 / 864.849 |
| Feed | Disabled | 3.903 / 3.906 / 3.947 | 4.411 / 4.284 / 4.516 | 1125.361 / 1177.329 / 1131.920 |
| Payment | Unsampled | 43.182 / 44.296 / 46.022 | 51.141 / 136.575 / 159.614 | 2638.797 / 2755.201 / 2768.359 |
| Hot key | Unsampled | 2.486 / 2.558 / 2.507 | 38.586 / 39.393 / 39.671 | 932.101 / 924.890 / 916.009 |
| Feed | Unsampled | 3.971 / 4.029 / 4.052 | 4.437 / 4.588 / 15.186 | 1174.698 / 1143.543 / 1111.993 |
| Payment | Sampled | 44.533 / 44.505 / 43.613 | 52.029 / 53.856 / 52.623 | 2683.595 / 2650.560 / 2670.370 |
| Hot key | Sampled | 2.494 / 2.631 / 2.494 | 36.868 / 42.687 / 39.731 | 829.376 / 913.887 / 982.206 |
| Feed | Sampled | 4.082 / 4.173 / 4.128 | 5.418 / 4.647 / 4.592 | 1172.617 / 1136.900 / 1165.116 |
| Payment | Repeated control | 40.504 / 41.029 / 40.811 | 49.485 / 137.893 / 57.200 | 4075.762 / 4940.051 / 3940.639 |
| Hot key | Repeated control | 2.528 / 2.506 / 2.455 | 234.254 / 238.597 / 193.233 | 2548.875 / 2969.541 / 2719.458 |
| Feed | Repeated control | 3.863 / 3.925 / 4.051 | 4.360 / 4.366 / 4.501 | 3288.072 / 3469.425 / 2746.561 |

### Matched control

We applied only the directory allocation fix to `990b3a5` and ran the same driver before
and after the three current modes. This diagnostic control does not replace the frozen
baseline. Its 8,332,544-byte executable had no telemetry dependencies. It passed 24 unit
and four restart tests. All three diagnostic stages registered 18 directory databases.
Mean CPU through 50 verified deposits was 834 ms, against 833 ms on the changed bank.

The changed bank again passed all 27 median comparisons. Neither enabled mode reported
queue drops, abandoned records or failed batches. The first matched control fit all the
ceilings. The second used 1,063.260 ms of hot-key CPU against 1,051.966 ms, 1.1% over.
Payment CPU with full sampling was 8.2% above the median of the six matched control runs.
Hot-key and Feed CPU varied too much to attribute their differences to instrumentation.
The measurements do not establish why the original machine's filesystem costs changed.

| Workload | Mode | p50 | p99 | CPU |
| --- | --- | --- | --- | --- |
| Payment | Matched control | 41.689 / 42.845 / 43.249 | 47.857 / 52.058 / 51.116 | 2379.664 / 2596.876 / 2579.950 |
| Hot key | Matched control | 2.301 / 2.314 / 2.428 | 34.023 / 39.827 / 39.985 | 882.233 / 864.215 / 957.704 |
| Feed | Matched control | 3.873 / 3.861 / 3.841 | 8.758 / 4.859 / 8.989 | 1037.413 / 958.578 / 1240.047 |
| Payment | Disabled | 43.549 / 45.854 / 43.263 | 108.295 / 141.020 / 52.463 | 2720.820 / 2852.363 / 2499.804 |
| Hot key | Disabled | 2.448 / 2.392 / 2.649 | 39.340 / 38.929 / 43.194 | 970.285 / 1035.656 / 809.391 |
| Feed | Disabled | 4.471 / 3.798 / 3.976 | 5.494 / 5.575 / 4.995 | 1209.024 / 1201.720 / 1127.478 |
| Payment | Unsampled | 45.450 / 44.040 / 41.158 | 56.834 / 52.201 / 50.438 | 2898.419 / 2726.655 / 2453.412 |
| Hot key | Unsampled | 2.563 / 2.565 / 2.479 | 39.800 / 39.135 / 40.314 | 975.651 / 1031.503 / 1045.507 |
| Feed | Unsampled | 3.835 / 3.972 / 4.368 | 4.509 / 5.225 / 5.111 | 1125.366 / 1049.005 / 1240.286 |
| Payment | Sampled | 48.935 / 45.324 / 45.824 | 145.998 / 125.965 / 120.695 | 2511.393 / 2850.244 / 2800.579 |
| Hot key | Sampled | 2.493 / 2.648 / 2.453 | 38.815 / 43.901 / 39.834 | 586.719 / 529.190 / 893.165 |
| Feed | Sampled | 4.004 / 4.079 / 4.114 | 5.216 / 10.117 / 9.687 | 1209.644 / 790.728 / 1154.083 |
| Payment | Repeated control | 42.234 / 40.467 / 43.498 | 54.336 / 50.642 / 51.677 | 2638.156 / 2330.565 / 2665.656 |
| Hot key | Repeated control | 2.304 / 2.391 / 2.382 | 37.750 / 38.693 / 40.158 | 1030.260 / 1063.260 / 1092.691 |
| Feed | Repeated control | 3.688 / 3.784 / 3.789 | 4.210 / 4.421 / 4.248 | 1249.199 / 1261.967 / 1277.021 |

## Receiver traffic

Totals cover the three initial runs including setup, reads and verification. Bytes are OTLP protobuf
request bodies, not HTTP headers. Records are spans, log records and metric points. The
successful workloads produced no logs. All 18 enabled flushes reported zero rejected records,
abandoned records and failed batches. Disabled runs use no receiver.

| Workload | Traces | POSTs | Bytes | Spans | Points | Commands | Completed laps | Bytes / command | Records / command | Bytes / lap | Records / lap |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Payment | Off | 3 | 32,988 | 0 | 99 | 309 | 3,181 | 106.76 | 0.320 | 10.37 | 0.031 |
| Hot key | Off | 3 | 26,316 | 0 | 75 | 303 | 329 | 86.85 | 0.248 | 79.99 | 0.228 |
| Feed | Off | 3 | 27,903 | 0 | 81 | 303 | 914 | 92.09 | 0.267 | 30.53 | 0.089 |
| Payment | Full | 70 | 4,098,343 | 26,939 | 99 | 309 | 3,300 | 13,263.25 | 87.502 | 1,241.92 | 8.193 |
| Hot key | Full | 24 | 695,362 | 4,443 | 75 | 303 | 328 | 2,294.92 | 14.911 | 2,120.01 | 13.774 |
| Feed | Full | 36 | 1,488,669 | 9,653 | 81 | 303 | 911 | 4,913.10 | 32.125 | 1,634.10 | 10.685 |

The denominators are serving commands and samples of remaining rows. The two ratios describe
the same traffic. They are not additive. Concurrent work can share a lap. Trace sampling
doesn't sample metric points.

The loopback receiver saw peaks of 33, 25 and 27 attribute sets across instruments for
payment, hot key and Feed. No instrument exceeded six sets. The corresponding classic
histogram estimates are 495, 400 and 420 series for one instance, or at most 990 for two
overlapping copies of the busiest workload. At 256 sets on each of 28 native instruments,
the conservative bound is 7,168 sets per instance, or 77,056 classic series with the supplied
buckets. Double that bound during replacement, before adding other application metrics.
These are estimates, not measured back-end series. No external destination has an approved
budget.

## Disabled path

In isolated copies of `990b3a5` and the changed native host, a counting Rust allocator and
counters at native clock calls gave identical results. The probe sent `Credit` to a ledger,
repeated its ID, ran one delivery lap with background work, ran an idle lap and read the
`Activity` view. It used the default features, one test thread and two warm repetitions.
The counts exclude SQLite's own allocator and clocks inside dependencies.

| Turn | First allocations or reallocations | Warm allocations or reallocations | First clock reads | Warm clock reads |
| --- | ---: | ---: | ---: | ---: |
| Command | 285 | 185 | 1 | 1 |
| Duplicate | 67 | 67 | 1 | 1 |
| Delivery pass | 402 | 179 | 21 | 20 |
| Idle pass | 46 | 46 | 19 | 19 |
| View read | 11 | 11 | 0 | 0 |

## Verification scope

The native restart tests passed with and without telemetry. Under the same injected faults,
Memory conformance with and without recording matched in virtual time, scheduler steps,
journal and recorder entries. Rust 1.91 checks passed for the native and Worker fixtures.
The five local HTTP checks
covered panic rollback, read-after waits, overflow, rewrite authorization and watch refusal.
The local observation probe passed all ten checks. The local bank witness passed its refund,
lost acknowledgement, outage, recovery, row, alarm and privacy checks. It matched the
Worker row and alarm tallies against the independent console capture. This is not a live
account comparison. The full workspace and Docker matrix were not run for this checkpoint.
