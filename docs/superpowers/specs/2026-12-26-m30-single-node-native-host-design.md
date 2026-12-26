# M30 design: single-node native host

Status: approved 2026-12-26. [Roadmap](../../PLAN.md). [Host contracts](../../milestones/m29-portable-object-host-contracts.md).

Start the bank, pay an account that never opens and wait for the debit. Kill the process.
Leave it down past the refund deadline. Restart it on the same directory. Send no request to
any object involved. The payment must refund once. Reuse the command id within retention and
get the original receipt. Resume a watch from the last client cursor and see the refund.

The proof has two parts. A committed object must be discoverable after a kill. Its file must
say when to run it, even if the process died before notifying the scheduler or halfway through
a delivery. Neither proof can depend on a request, an orderly shutdown or the simulator.

## Boundary

One executable owns one model deployment in one private directory on a local filesystem.
A second process cannot serve it. Run on Linux and macOS with Rust 1.91, bundled SQLite and
unwinding enabled. Bind to loopback. A supervisor can restart the process. M30 does not
install one. No Cloudflare account, Node, Docker or IaC backend is needed for the default bank.

Keep the domain, `SqlConn`, object schema, event and token formats, lane names and public
HTTP contract. No import of Durable Object files, live migration between targets, replication,
placement, distributed locks, remote filesystem, online backup or public TLS endpoint.
Process exit is in scope. Losing the disk is not. A stopped copy must include the whole
stage and the matching secrets. Never serve two copies of a stage against the same sinks.

| Owner | Responsibility |
| --- | --- |
| `gesta-host` | M29 driver, object protocol and shared HTTP decisions. No executor, SQLite driver, socket or deployment dependency |
| `gesta-native` | Local `Domain` client and watches, files, scheduler, local calls, native I/O adapters and HTTP server |
| `gesta-deploy-native` | Resolve a native application plan, validate it with `gesta-deploy`, open a stage through `gesta-native`, resolve admin endpoints and inventory |
| `bank-native` | Private executable. Select the bank model, bind its stores, supply handlers, recorder, routes and authorization |
| Conformance native executable | Private fixture server using the same host as the bank. Test barriers exist only in test builds |

The application passes its actual `Model`, typed resource declarations, handlers and request
policy to the target. `check` validates without creating files or opening a listener. `serve`
checks again under the stage lock and starts the runtime. `admin` calls `gesta_deploy::admin::run_with`.
The runtime does not depend on either deployment crate. No `gesta-memory`, Worker SDK,
Cloudflare provider or state Worker in the normal native graph. Keep the existing wasm graph.

Proposed bank invocation, with secrets supplied separately:

```sh
cargo run -p bank-native -- check --data ./bank-data
cargo run -p bank-native -- serve --data ./bank-data --listen 127.0.0.1:8788 --recorder 127.0.0.1:8789
cargo run -p bank-native -- admin --data ./bank-data projection status Feed
```

`--data` names the stage, never a parent to search. The last command needs `GESTA_ADMIN=1`
on the server. Print readiness and bound addresses only after rebuilding the index, not after
all overdue work has drained. Allow port zero for tests. No implicit reset, destroy, secret
generation on reopen or fallback to another store. Keep credentials out of arguments, logs
and URLs.

## One owner and one writer

Acquire an exclusive, nonblocking OS file lock on a stable file in the directory before any
initialization or migration. Hold the descriptor until all writers stop. Never unlink it or
steal a lock by age or PID. A crash releases it. Reject symlinked storage entries, insecure
permissions, foreign directories and unsupported formats. Create private directories and files
with modes 0700 and 0600. The directory and executable are trusted, request data is not.

Run the model on one dedicated thread with a Tokio current-thread runtime and local tasks.
`Object`, handler futures and transaction callbacks need not be `Send`. Synchronous SQLite
turns serialize even unrelated objects. This is a throughput limit to measure. Do not wrap an
entire request or alarm in a mutex. Never wait for a pool permit, another address, a socket,
a timer or external I/O inside a turn. Bound SQLite lock waits. Run blocking external work on
bounded workers with owned inputs, never an object reference. Yield between bounded batches.

Index slots by canonical address within the stage. Validate with `Object::from_name` and
round-trip the name. Join concurrent cold opens before exposing a slot. Serialize reads too:
they can write. Pin a slot through outstanding calls, alarms, waiters and sockets. Evict only
idle slots by least recent use. Close the connection and discard caches together. A scheduled
deadline survives eviction. Bound open files, active requests, pending calls, concurrent passes,
watchers and queued bytes. Reserve room for background work. On saturation refuse new work
with overload, never wait for a slot pinned by the caller. Test a full cache and cyclic calls.

Local addressed calls enter the target in a new turn. Use `driver::delivery`, `DecisionCalls`,
the vault and history steps and `driver::run`, including empty completion. Release the source
before dispatch. An A to B to A call can run while A awaits B. No object mailbox waits for an
async handler to finish before accepting the next turn. Apply a report to its original plan
only. A timeout is not cancellation of a target commit. Do not retry inside the transport.
A disconnected HTTP client can lose its answer. It cannot cancel committed work.

## Files and identity

`stage.sqlite` holds a native format version, random namespace, model identity, wire revision,
resource identities, deployment evidence and an object catalog. A native format change does
not bump `gesta_host::SCHEMA_VERSION`. Refuse unknown newer formats. Keep the catalog out of
the object commit path after first allocation. It holds no job times or delivery state.

Use a stable 64-character lowercase hex id derived by SHA-256 over a versioned, length-delimited
namespace and canonical name. This is a routing id, not authorization. Shard paths by the first
two hex digits. Never use a key, stream, object name or URL segment as a path. Verify namespace,
id and name against file metadata and the protocol identity when present. Reject collisions,
swapped files, duplicates and missing registered databases. No create-on-open for an existing id.
`/id` can derive an id without allocating. An unknown opaque touch returns missing.

First allocation has a write-ahead boundary:

1. Reserve the id and identity as `creating` in the catalog. Initialize a file with native
   identity and an empty wake row. Close and sync it, then sync its directory. Publish the
   catalog entry as `ready`. Only now may a protocol transaction commit there.
2. A restart can finish an interrupted reservation. Recreate an incomplete file only for a
   proven unserved reservation. Initialize under a temporary name and atomically rename only
   a complete, closed database. A final file must match the reservation. Never initialize a
   second file for an address whose first file failed to open.
3. An allocation is not a domain write. A refused command can leave an empty file. Count it
   as empty in inventory. Do not allocate for bad names, missing id probes or read-only misses.
   For a known absent object, serve operations proven read-only on an empty database with
   the normal empty-state semantics. A path that can persist anything must reserve first.

Use SQLite rollback journals and `synchronous=FULL` on persistent connections. Recover hot
journals normally. Never copy just an open database file. Use the same binding conversions,
exact-integer check and live-page size calculation as Memory's `sqlite.rs`. Factor reusable
rusqlite code into a native-only leaf shared by both hosts, retaining Memory's public API and
keeping its process-wide allocator tuning out of the server. No `ATTACH` or cross-file commit.

Store the vault coordinator and each holder-index shard separately from domain objects.
`rotation::probe` and `visit` must work by opaque id even for a type absent in this build.
Relays have no durable state. Use separate stores for each logical projection database,
queue, archive and the bank recorder. Record stable binding-to-store identities. An empty
replacement for a missing ledger, queue, index or archive is data loss, not recovery.

## The wake is in the object file

The durable invariant is simple. If a ready object has autonomous work, it has a deadline or
a running pass. If it has a deadline, the scheduler knows about it or the process must stop.
The only gap allowed between commit and indexing is a synchronous, non-yielding publication
step. The scheduler owns pass tasks independently of request lifetimes.

Use a singleton native row outside the protocol tables. It has a nullable `due_ms` and a
`running` bit. The row is the durable registration, not a copy of a job. No serialized future,
plan, timer payload or socket cursor. The in-memory ordered set contains at most one deadline
per id, with a reverse lookup for replacement. Rebuild it before accepting requests.

| Transition | In the same SQLite transaction | After commit |
| --- | --- | --- |
| Ordinary turn | Run the callback once. Lower `due_ms` with `Applied::alarm`. `None` never clears it. Include a due-now obligation for a changed standing that must reach followers | Update the deadline index, wake the scheduler and publish `Committed` writes to waiters and watches |
| Begin pass | Check the current registration. If due, set `running` and consume `due_ms` into the pass, leaving it null for new arms | Set the live drain guard. Run the M29 driver without holding SQL |
| During pass | Each turn can install a new minimum. The running bit stays set across awaits | A second due wake sets `again`. Never dispatch the same plan twice |
| Finish | Under the writer, reconcile current jobs, follower retries, remaining work and interleaved arms. Apply the final latch. Replace `due_ms` and clear `running` together | Update the index and release the guard without yielding between them |
| Recover | A set `running` bit means an interrupted pass. Convert it to a pending wake at the earlier of now and any new arm | Replan from committed rows. No attempt is charged for the disappearance of a process |

Capture protocol writes before updating native metadata. A metadata write cannot trigger a
watch push or another follower wake. Use nonpublishing turns for watch planning and scheduler
maintenance. An early or stale wake checks current rows. A replaced timer never fires its old
payload. Only fresh reconciliation may clear or postpone an arm. Use `Object::next_due`, not
`Object::work`. A successful pass can discard its own superseded hints, never a new obligation
from another turn. Track external arms separately during the pass for this distinction.

For example, an alarm starts at 10 and awaits a delivery. A command arms 30. A second command
arms 15. The reply at 12 cannot replace 15 with its old plan's 40. A kill at 13 leaves either
a pending 15 or an interrupted pass that replans immediately. If the reply arrives at 16,
the scheduler must run again without waiting until 40. Test both orderings.

Use `driver::handoff` after the last await, including follower and watch work. On a failed pass
back off five seconds without spinning on its failed overdue head. Preserve earlier independent
arms and the late latch. If final registration fails, keep the durable running marker. Stop
serving and exit unsuccessfully if the supervisor cannot reestablish the obligation. Do the
same on an unexpected driver task exit or a failed postcommit index update. Never log and
continue with an unindexed committed wake. An ordinary domain panic rolls back only that turn.

On failure before commit, roll back and call `Object::rolled_back`. Schedule a staged refold
in a separate transaction via `after_rollback`. Failed arms roll back the domain change too.
If commit outcome is uncertain, discard the connection and caches, fail the request without
an acceptance claim and recover from disk before any new work. Never rerun the callback.

On startup page through the catalog with bounded open files. Inspect each registration, not
every event or outbox row. Retain files for undeclared consumers across a rollback. An
undeclared address cannot be instantiated to drain it. Keep its wake intact, report it as
blocked and reconsider on the next start with a declaring build. Existing sources still run
and apply the shared undeclared-consumer rules. A corrupt file or incomplete scan fails startup.
Reconstruct rotation from its coordinator and queue consumers from their own durable rows.
Cold followers start without acknowledgements. Reconcile partition reports and stale relay
subscriptions even if the last instance died between commit and notification.

This costs one open per object at startup and memory proportional to scheduled addresses.
A second scheduler database written after commit would need the same recovery scan. Do not
add one. Do not scan the directory on a periodic timer to compensate for missed notifications.

Use Unix milliseconds for persisted times and a monotonic clock for waits and I/O budgets.
Recheck wall time after waking and at least once a second while a deadline is pending. An
earlier insertion interrupts sleep without a lost-notification window. A backward jump must
not fire a timer early. An overdue job does not wait for a new request. Leave stamps and drift
checks to the protocol. Rotate equal-deadline work fairly and yield after a bounded pass.
Socket-only deadlines live in memory and can wake a pass without creating an object file.

## Native deployment and bank resources

Validate the manifest of the exact model being served with `requirements::validate`. Preserve
all diagnostics, including duplicate extras, `used_by`, dialect and reserved names. Then check
resolved values, handler and keeper coverage, queue consumers, limits and listener conflicts.
Reject unsupported capabilities. A URL is not a database dialect. No fake endpoint, silent
missing handler or skipped projection. Resolve everything before mutating a stage.

Record the target format, model, namespace, split counts, binding identities, migration prefix
and nonsecret key identities. Keep split counts even when a view temporarily disappears.
Compare against the last successful deployment, not just the current manifest. Allow additive
consumers and the existing rollback protocol. Never infer retirement or delete storage from a
missing declaration. Reject a different model, incompatible wire revision, changed partition
count or a rebind that strands data. Do not require an identical manifest hash on each start.

Write a pending plan identity before provisioning local stores. Resume the same plan after a
kill, using per-store migration records. Reject a conflicting pending plan with a diagnostic.
Mark it active after storage checks and recovery, before executing jobs or accepting traffic.
A restart of an active plan revalidates the files and keys. No claim of atomic rollback across
stores. Only compatible migrations can be rolled back to an older executable.

| Bank requirement | Native binding and commit point |
| --- | --- |
| `LEDGER` | Separate SQLite file. Apply `bank_domain::MIGRATIONS` with `gesta-sqlite-migrations` in order. Record each with its SQL in one transaction. Reject changed or reordered applied migrations. Use `projections::Database` and existing fences, setup and breakers |
| `PG` with `postgres` | Direct Postgres connection, not Hyperdrive. Same dialect, transaction fences, setup lock and outage mapping. Bound calls and require an explicit connection configuration |
| `ALERTS` | Commit `Queued` envelopes to a SQLite spool before answering the source. A single bounded consumer records each alert by id in the ledger before deleting its spool row. Retry with persisted backoff. Crash between the commits repeats the insert harmlessly |
| `ARCHIVE` | SQLite blob store keyed by the exact archive key. Check the supplied digest, accept identical retries and reject conflicting bytes. Commit before seal. Verify reads and make deletion idempotent. Keep `BringForward` pages in a separate key space indexed by stream and first position. Recall removes the stream's retained pages |
| `Feed`, optional `Audit` | Existing bank handlers over native `Fetch`. A second loopback listener implements the recorder in persistent SQLite. Preserve refusal controls, arrival order, entry keys, rewrites, recall and deletion. Commit each accepted batch before responding |

Reject oversized queue bodies before accepting them. Keep id and correlation across lost
answers. Do not count a spool acknowledgement as a consumer acknowledgement. Keep failed
consumer rows visible and retryable. No exactly-once claim for arbitrary external handlers.
Use outbound timeouts, bounded responses and no credential forwarding across redirects.

Require explicit, stable `BANK_TOKEN_KEY`, `BANK_VAULT_ROOT` and `BANK_ACCESS_KEY` for the
bank. Resolve the signing key to `GESTA_TOKEN_KEY` and support older signing keys. Validate
with `TokenKeys::new`. Reject signing and vault key reuse. Never generate replacements when a
secret is missing. Refuse a signing change without overlap. Use OS entropy for sealing. Never
persist plaintext secrets in the deployment record or log command bodies, tokens or key ids.

Index holders from the first key. Use the shared registration rollback and shard fencing.
Support `vault-overlap` and `BANK_VAULT_OLDER`. Require retention of the previous active root
when changing it. Drop an older root only in a separate deployment with an unchanged active
root and fresh completed rotation evidence for this model, namespace, run, epoch and target.
Read the coordinator under the stage lock. Persist the consumed epoch with activation. Refuse
missing coverage, stale evidence and vault removal. No raw holder list from a caller as proof.

For admin commands use the stage's authenticated endpoint. For `directory seed` and `vault
inventory`, the owner provides a private, permission-restricted local control socket in the
stage directory. Page through a stable high-water mark of catalog allocations, not live slots.
Include empty counts. Reject truncated pages, mismatched model or namespace and a changed
owner mid-listing. New allocations follow normal directory and vault registration. Pass the
result as `Listing` to the existing executor. Do not expose inventory or internal delivery on
public HTTP. An explicit URL cannot borrow a different stage's inventory or bearer.

## HTTP and WebSockets

Extract one route matcher and request policy path from `gesta-cloudflare/src/router.rs` into
`gesta_host::http`. Keep the Worker `Router` API, its hooks on the original request and its
generated reference tables. The adapters supply request parts, bounded body reads, hook calls,
`Domain` and admin operations, and upgrade handling. Share path and query decoding, validation
order, header interpretation, status and error bodies, retry headers and response encoding.
Do not route local calls through JSON. Keep `gesta-client` as an independent consumer.

Authenticate before custom queries, admin routes and upgrades. Compare bearer credentials in
constant time. No default-open bank. Admin requires explicit opt-in. Verify signed tokens for
the model before consulting stream permissions. Preserve public token merge and the existing
command metadata rules. Reject oversized streamed requests even without `Content-Length`.
Keep waiters outside SQL. Check, subscribe and recheck the point under the writer to avoid a
lost wake. Remove waiters on cancellation or timeout.

Share bank policy and query definitions between adapters. Keep accounts, alerts, movements,
holder reveal, compacted pages and optional Postgres reads. Only `Payments` gets view reveal,
only `Account` gets aggregate watches and only account deletion passes the rewrite hook. Keep
view event watches off. The fixture instead supplies its own `/id`, recorder, Postgres reads,
refusals, hidden streams and watch restrictions. Do not put fixture routes into the bank.

Validate authorization, cursor, target and `after` before 101. Reserve the subscription before
releasing the opening turn. Replan after the upgrade if the point changed. Use the shared
watch driver for state, events, live frames, relay joins and replay. `Channel::send` accepts a
whole batch into a bounded FIFO for one socket or fails. Advance the volatile attachment only
after acceptance. Close on overflow, write failure or attachment failure. Never drop a frame
and keep the connection. Recheck the current socket and segment generation after archive I/O.
Handle protocol ping, unsupported messages and the 4001 age limit, including idle sockets.

A process exit loses every socket and server attachment. It does not advance the client's
cursor. Reconnect with credentials and the last received cursor, not the original `after`.
The existing watcher drops covered frames. Test both a retained watcher and a new client
restoring a saved cursor. No claim that clients receive every intermediate state snapshot.

## Build order and exit criteria

1. Share SQLite conversions and HTTP policy. Keep Memory, Cloudflare, the client wire suite,
   generated references and wasm dependency checks green before adding a third adapter.
2. Build the locked stage, file identity, transactions and registration index. Demonstrate
   restart of a timer without HTTP or a scan of work tables. Add local delivery, decisions,
   vault, projections, archive, followers and all remaining driver families.
3. Serve the conformance fixture directly and over HTTP. Bind the bank through the native
   target, including its recorder and admin listing. Exercise an installed external consumer
   without any Cloudflare dependency. Document startup, upgrades, secret recovery and limits.
4. Add bounded subprocess tests to offline CI. Rehearse packaging and rustdoc for new public
   crates. Follow the existing first-publication rules separately. No release in this design.

### Hard-kill matrix

Use a parent process, fresh directories, real files and a test-only inherited pipe. The child
signals a named barrier and blocks. The parent kills it without unwinding, waits for exit,
then starts a new executable on the same directory. No graceful flush, injected startup
request, private crash route or simulator alarm. Repeat at each boundary and compare with an
uninterrupted run. Use a bounded parent timeout and capture redacted diagnostics on failure.

| Kill or fault | Required observation |
| --- | --- |
| Reserve, create, publish, migrate, activate | Resume the same plan. No duplicate store, repeated migration or unregistered commit. Concurrent open fails before mutation |
| Before SQL commit, failed arm, panic | No accepted event, receipt or new deadline. Previous registration survives. Panic costs one request |
| After commit before response, index update or push | Timer reaches a separate observer without contacting the source. Only then resend the command. Same receipt, one event |
| After claim, during last await, before and after replacement | Running marker recovers. Earlier concurrent wake wins. Cancelled, early and duplicate wakes cause no duplicate effect |
| Target applied, source not completed | No attempt for the kill. Replan in order. One view application, SQL effect, recorded alert and saga outcome. Compare a returned timeout separately |
| Participant prepared, primary committed, verdict lost | Resolve holds and intents. Balances agree, no partial ordered view, original decision receipt remains valid |
| Segment put before seal, rewrite swap before garbage collection, keeper before floor | Read full history, verify generations and recall, finish cleanup. Never skip a missing segment |
| Registration, rotation visit, queue accept, ledger insert, recorder commit | No lost holder, stale root retirement, lost alert or duplicated logical entry |
| Watch replay, archived fetch, send before attachment, live disconnection | Same client resumes. No event gaps, duplicate application or regressing state. Slow reader cannot stall another object |

Include the opening bank refund with no calls until the recorder or an independent observer
reports completion. Test zero and future delays, downtime across expiry, clock jumps, eviction,
file exhaustion, full disk, failed rearm, broken catalog, wrong keys and restart with a removed
then restored consumer. Check shutdown during active work without relying on graceful exit.
Mutation-check losing a committed arm, clearing `running` at claim, deleting a queue row before
its effect and advancing a cursor past a failed send. Record the named failing witnesses.

### Platform comparison

- Implement `Harness` for a native fixture using the local client. Its waits yield to the real
  scheduler. Never call a simulator's `settle` or force a drain to prove autonomous progress.
  Run `gesta_conformance::run_all` in Memory, directly on native and through `gesta-client`
  against the native fixture and local workerd. Run `tests/http.rs` unchanged,
  including panic, token waits, watch and authorization tests. Run ordinary, faulted and
  Postgres builds. Exercise `fed`, `refused`, `erased` over retained storage on each host.
- Run the bank suites against both targets with their required feature sets. Include moves,
  payment deadlines, sealing, replay and skip, late consumers, compaction, split views,
  WebSocket reconnects and Postgres agreement. Verify a new stage and a restart with no Worker
  tooling. Check the admin path with evicted objects and an interrupted listing.
- Measure cold recovery for idle and due populations at 1, 100 and 1,000 objects. Record
  files opened, peak open descriptors, index entries, bytes per idle object, time to ready,
  first overdue effect and lateness under one hot stream. Prove idle operation performs no
  recurring object scan. Report synchronous write stalls rather than promising a throughput.
- Run the repository's offline and local Worker checks. Any live Cloudflare comparison needs
  separate approval, a fresh local write estimate and inventory cleanup. No account access
  is needed to design or run the native host.
