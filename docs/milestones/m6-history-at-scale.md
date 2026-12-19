# M6: History at scale (large journals)

✅ Done 2026-12-11.

*Why.* An object failed long before 10 GB. A `STATE_REV` bump refolded the whole log in one transaction, a view's
`REV` bump read its whole inbox, and nothing stopped a write at the platform's limit.

What shipped:
- **Commit guards.** Over a cap, a commit fails with `HostError::TooLarge` → 413, and nothing is written. The caps
  (`Limits`):
  - each stored value (state, event, reply): `max_value_bytes`, 4 MB;
  - each outbox message: `max_message_bytes`, 7 MB;
  - the storage one commit adds: `max_commit_bytes`, 500 MB (`GESTA_MAX_COMMIT_BYTES`). It is measured with
    `databaseSize` before and after, inside the transaction, so it counts what the platform counts, indexes
    included;
  - D1 projection statements: D1's 100 KB per statement and 2 MB per value (`D1_MAX_SQL_BYTES`,
    `D1_MAX_VALUE_BYTES`).

  Lanes are cut by bytes as well as rows (`lane_bytes`, 8 MB).
- **Storage watermarks.** The budget is `storage_budget`: 9 × 10⁹ bytes, `GESTA_STORAGE_BUDGET`.
  - It is checked before each command and delivery. At or above it, `StorageFull` → 507 + `Retry-After: 30`, and
    senders retry without counting an attempt. Reads, drains and archiving carry on.
  - The soft mark is 70% of the budget. Above it, archiving runs at once, and the kept tail goes too.
  - A commit admitted below the budget can cross it by at most `max_commit_bytes`. Budget plus cap must stay under
    10 GB (the defaults make 9.5 GB), so `SQLITE_FULL` is never reached inside a commit.
  - The admin route `storage` and `Client::storage` report an object's size.
- **Upcasters** live on the event type: `#[event(rev = 3, upcast = [v1_to_v2, v2_to_v3])]`, or
  `Event::upcasters`.
  - They chain from the stored revision in `decode_stored`. That is the one place stored events are decoded, so the
    fold, consumers and refold (archived segments included) all see the current shape.
  - The model refuses to build when a revision has no path to the current one.
  - Storage is never rewritten. History reads return events exactly as stored, with their `rev`.
  - Stories gain `given_stored(kind, rev, json)`.
- **Bounded refold.** A `STATE_REV` or view `REV` bump refolds inline only when the log fits in one page and
  nothing of it is archived, as before. Otherwise:
  - a staged row (`gesta_refold`: rev, through, state) is advanced by the alarm, up to `refold_pages` (16) pages
    per alarm;
  - a page is up to `segment_rows` local rows or one archived segment. The segment is fetched outside the
    transaction (`RefoldStep::{Idle, More, Fetch, Done}`);
  - then the staged state is swapped in.

  Until the swap, commands, deliveries and reads answer `Refolding{through, of}` → 503 + `Retry-After: 5`, with
  the progress in the message. A deploy of a newer revision during a refold restarts it.
- **R2 archive**, opt-in per model with `ModelBuilder::archive(Binding<R2>)`. It covers aggregate events and view
  inboxes.
  - Segment format: JSON Lines, a `segment-v1` header (object, log, range), then rows exactly as stored.
  - Key: `{model}/{sha256(object)[..32]}/{log}-{first:020}-{last:020}.jsonl`.
  - Three steps, each a transaction or one call:
    1. `plan_archive` writes a pending `gesta_segments` row (range, key, sha256, bytes, count);
    2. the platform PUTs the bytes with their sha256, which R2 checks;
    3. `seal_segment` marks the row sealed and deletes the rows.

    A crash anywhere converges. A pending segment's bytes are rebuilt from its rows and must hash the same.
  - When it runs: after a commit, once `archive_keep` (1,000) + `segment_rows` (10,000) rows are local, or at once
    above the soft mark. Segments are also capped at `segment_bytes` (16 MB).
- **History reader.** An async `Archive` trait (put, get) has two implementations:
  - memory: `MemoryArchive`, with `ArchiveFaults` (lost put acks, failed puts, failed or corrupt gets);
  - Cloudflare: `R2Archive`.

  It reads segments, then the local tail, a page at a time. Each segment's checksum, header and range are
  verified. A missing or corrupt segment is an error that is retried, never skipped. Refold uses it, and so does
  the admin `events` route (`GET /_gesta/events/{aggregate}/{id}?after=SEQ`, paged). Nothing async enters the
  commit section.
- **Hybrid logical clocks.**
  - Encoding: `ms << 10 | counter`. 1,024 stamps per millisecond; the counter carries into the milliseconds part.
  - Each object keeps its clock in `gesta_meta`. A commit stamps its events consecutively, from
    `hlc::next(now, own, incoming)`.
  - Stamps travel with what is sent:
    - deliveries carry their event's stamp, and consumers advance their clocks on every delivery;
    - policy commands carry their trigger's stamp;
    - receipts and consistency tokens (now `ct2.`) carry the commit's.
  - A client sends a token back (`SendMeta::hlc`, or the router's `gesta-after: TOKEN` header) to be stamped
    after it. A stamp more than `max_drift` (60 s) ahead of the object's clock is refused.
  - Exposed as `Envelope::hlc`. Object schema v3 adds the column. Events stored earlier read as
    `hlc::from_millis(at)`.
- **IaC.**
  - `R2Bucket` provider (`named`, `location_hint`, `force_destroy`). A name or location change is a replace.
  - Deleting a non-empty bucket is refused unless `force_destroy` is set. It then empties the bucket through the
    REST list and bulk-delete endpoints (1,000 keys a request). If a late writer lands an object (10008), it
    empties again, up to 5 rounds, 2 s apart.
  - `Binding<R2>`, and `.r2(BINDING, &bucket)` on `WorkerScript` and `DomainWorker`. `dev` renders `r2_buckets`
    (local R2).
  - `Stack::protect(&handle)` is persisted in state (`ResourceState.protected`). Plans refuse to replace, delete or
    destroy a protected resource. A deploy without `protect` lifts it, and so does `unprotect ID`.
  - `BuildOptions.features` passes cargo features to worker-build.

Results:
- **Offline.** The workspace's tests pass, native and wasm clippy is clean, and the 200k run is opt-in.
  - Long streams under tiny budgets: 10k events by default (~2 s), and 200k opt-in (6.6 s in release, 3 MB
    budget). Storage stays under the budget, and each log seals 40 segments. A rev bump refolds the aggregate and
    its hot view key (`Sum`) in bounded alarm turns, and history reads return exactly what was committed.
  - Upcasters apply over archived rev-1 and rev-2 history.
  - Crashes: each of the 42 steps of an archive-then-refold script was crashed before and after it took effect (84
    runs). Every run converges to the same state and the same archive keys.
  - Archive faults (lost acks, failed puts, failed or corrupt gets) converge or wait, and never yield wrong history.
  - Effects are stamped after their causes across clocks skewed both ways. A client that passes its receipt gets
    a later stamp.
  - Pressure archives the kept tail. An oversized commit is refused whole.
  - Mutation checks, all caught:

    | Mutation | Caught by |
    |---|---|
    | rows deleted before the PUT | 2 tests |
    | the checksum skipped | 1 test |
    | a refold skipping a segment | 6 tests |
    | `incoming` dropped from the stamp | 2 tests |
    | `force_destroy` not emptying | 4 provider tests |
- **Under `wrangler dev`** (the conformance Worker, `X_LOCAL_OBSERVABILITY=false`):
  - **1M events** (1 KB memos, 1,000 a command) into one ledger key and the two view keys it feeds, under a 200 MB
    budget. Sending took 409 s and the views had applied everything by 429 s, with no 507s. Each object stayed at
    ~14 MB throughout; the rest went to local R2.
  - **Redeploy with `rev2`** (`STATE_REV` and view `REV` bumped): the ledger refolded 1M events in 9 s, and the
    activity view by 20 s. Reads answered 503 with progress meanwhile.
  - **Tight budgets**: 100k events under 8 MB peaked at 5.6 MB. Under 3 MB, with 8 senders of 2,000-event commands,
    28 commands got 507 and the peak was 11.3 MB: one commit over the budget. That commit measured 11.2 MB, which
    led to `max_commit_bytes`. With a 1 MB cap the same command got 413 on Durable Object SQLite, and nothing was
    written.
  - HTTP conformance passes 3/3. Bank e2e passes 7/7 under `bank-infra dev`, including the new long-history test.
- **Real account** (stage `m6`, archive knobs `keep = 5`, `segment = 10`):
  - Deploy: 5 creates, including the R2 bucket and its binding.
  - Long history: 62 events were read back across 5 event segments, and the bucket listing showed 5 inbox
    segments too.
  - A `rev2` redeploy was 1 Worker update. Reads answered 503 "0 of 62 folded", then 200 with the refolded
    summary, and the 62 events were read back again.
  - `destroy` was refused because the archive is protected. After `unprotect archive`, it made 5 deletes, the
    bucket emptied by `force_destroy`. The REST API lists no `bank-m6` scripts, databases, queues or buckets.

Decisions and deviations:
- **The HLC counter is 10 bits, not 16.** Durable Object SQLite hands integers to JavaScript as doubles, which are
  exact only below 2^53. Ten bits keep stamps exact until 2248.
- **Upcasters live on the event type**, not in a builder registry. History reads return stored events: they are
  for replay and audit, and decoding upcasts anyway.
- **Tokens changed.** They carry a stamp, so tokens became `ct2.`. Commands take one through the `gesta-after`
  header.
- **No compression yet.** Segments are plain JSONL. Bank wasm grew from 1.48 MB to 2.04 MB (sha2, archive, HLC,
  upcasting).
- **Refold reuses the archive's knobs.** Pages are bounded by `segment_rows` and `segment_bytes`, plus
  `refold_pages` per alarm.
- **`archive_keep` is a preference, not a promise.** Above the soft mark the whole log can be archived. A memory
  test showed that a kept tail larger than the budget fills the object for good.
- **`max_commit_bytes` came from measurement.** A 1 KB event costs ~5.6 KB of storage: the event row, a delivery
  message to each view, the receipt and the indexes.
- **Protect is persisted, with `unprotect`.** This pulls part of M11 forward; retain stays there.
- **New tooling:**
  - the admin `storage` route;
  - memory `crash_at(step, Crash::{Before, After})` and `steps()`;
  - the `state_rev` macro argument accepts const expressions, for feature-switched revisions.
- **Bank:**
  - an `ARCHIVE` bucket;
  - a `rev2` feature;
  - knobs `BANK_FEATURES`, `BANK_ARCHIVE_KEEP`, `BANK_SEGMENT_ROWS`;
  - a protected bucket that is force-destroyable outside `prod`.
- **Conformance fixture:** a `Bulk` command, an archive, a `rev2` feature, and `tests/scale.rs` (`fill` with
  `SCALE_*` knobs and concurrent senders, and `refold`).
- **SQLite performance.** A lone `MIN(x)` or `MAX(x)` is one index seek, but `SELECT MIN(x), MAX(x)` scans the
  table. Splitting it made the 200k run 7× faster.
- **Local tracing.** wrangler's local trace store (`X_LOCAL_OBSERVABILITY`, on by default) wrote 303 MB in a small
  run and slowed it ~3×. Turn it off for scale runs.
- Known limits:
  - `force_destroy` does not abort in-progress multipart uploads.
  - While the archive is unreachable, refolds wait and retry. Commands only wait once storage is full.
  - A hot view key still takes one inbox row per event. Archiving bounds its storage, not its throughput.
