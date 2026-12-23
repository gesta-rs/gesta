# M16 design: the real account on the free plan

Status: approved 2026-12-19; built. Plan: [`docs/superpowers/plans/2026-12-19-m16-real-account.md`](../plans/2026-12-19-m16-real-account.md).
Roadmap entry: `docs/PLAN.md`, **M16**. This spec refines that entry; where they differ, this spec wins and
PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| Scope | Measuring the rows a run writes (the host's count, `dev`'s tally), observing them on the account (`usage`), and the six runs PLAN.md lists. ~~No change to how many rows the runtime writes.~~ New objects' schema is cut first ([`2026-12-19-m16-lazy-schema-design.md`](2026-12-19-m16-lazy-schema-design.md)), after the base suites measured about 165,000 rows. |
| How a count leaves an object | One log line per object call, behind `GESTA_ROW_LOG`. No rows, no response headers, no isolate state read from outside. |
| What counts | Every cursor's `rowsWritten`, committed or rolled back, and one row per `setAlarm`. |
| Who sums the lines | `dev`. It pipes wrangler's output, passes every line through, and keeps totals in `.gesta/dev/{stage}/rows.json` (approach A). |
| What the account observed | `usage`, a Cloudflare command over the GraphQL Analytics API, for one UTC day. |
| Size of a run | At most 50,000 measured rows. A day's runs together stay at or under 50,000. |
| Postgres | The user's Neon project. |
| The bank's base suites | Run once, in the watches run. Every other run runs only its own suites. |
| A bug the account finds | Fixed in M16, with an offline regression test where the fakes or memory can show it. The affected run is repeated on a later day. |
| Stages | `m16w`, `m16pg`, `m16st`, `m16rw`, `m16bf`. The live tests make their own. |
| Branch | `m16-real-account`. |

Facts that shaped these (2026-12-19):

- Every write the Cloudflare host makes is a statement on a `DoSql`. The host builds one in
  `transact`, one to schedule a refold after a rollback, and one in `Object::stored` on an
  object's first touch, which may create or upgrade its schema. `DoSql` already sums each cursor's
  `rowsWritten` per transaction, and `transact` uses the sum to decide whether a push pass runs.
- The host sets alarms only through `tx::set_alarm`: inside `transaction`, and when it re-arms
  after a failed alarm. It never uses the key-value storage API.
- The state Worker's `transact` builds its own `DoSql` (its `sql` module) for each request.
- Cloudflare bills `setAlarm` as one row written. It bills the key-value API (`get`, `put`,
  `delete`, `list`) as rows of a hidden table, and deletes as rows written. The Durable Object docs
  do not say whether index updates count. D1's docs say an index adds one row to every write that
  touches its column.
- Free plan, per day, reset at 00:00 UTC: Durable Objects 100,000 rows written and 5 million read;
  D1 100,000 written and 5 million read; Hyperdrive 100,000 queries. Past the Durable Object
  limit, writes answer 503 for the rest of the day (M8).
- The GraphQL Analytics API is `POST /client/v4/graphql` and needs the token permission Account
  Analytics: Read. The Durable Object datasets are `durableObjectsInvocationsAdaptiveGroups`,
  `durableObjectsPeriodicGroups`, `durableObjectsStorageGroups` and
  `durableObjectsSubrequestsAdaptiveGroups`. The docs name no rows field for them and say to find
  fields by introspection. D1's `d1AnalyticsAdaptiveGroups` has `rowsRead` and `rowsWritten`, by
  `date` and `databaseId`. Analytics are kept 31 days.
- M8 measured the bank at about 36 rows a command, 360 an account (788,392 rows in one day).
- `dev` runs `wrangler dev` with inherited stdin, stdout and stderr (`dev.rs`).
- `reference/limits.mdx` already states that a watch writes no rows per frame or connect, and one
  per `setAlarm`.

Found while building (2026-12-19, by introspection: `the_analytics_schema_on_cloudflare`):

- `durableObjectsPeriodicGroups` sums `rowsWritten` and `rowsRead` (and `storageDeletes`,
  `storageWriteUnits`, `storageReadUnits`), with `namespaceId` and `date` dimensions and filters.
- `d1AnalyticsAdaptiveGroups` sums `rowsWritten` and `rowsRead`, by `databaseId` and `date`.
- `hyperdriveQueriesAdaptiveGroups` gives `count`, by `configId` and `date`; it also has `isFree`.
- The token already had Account Analytics: Read.
- The account's days before M16: from 2026-12-03 to 12-12 about 8,100 Durable Object rows written
  a day, account-wide, from whatever ran then; since 12-13, almost none. A day's gate
  reads `usage` first for that reason.

## Part 1: measuring

### The host's count

`CloudflareHost` holds a shared counter, `Rc<RowCount>`, with two cells: `rows` and `alarms`.
Every `DoSql` the host builds adds each cursor's `rowsWritten` to `rows`, as well as to its own
per-transaction sum, which the push pass keeps using. Every `tx::set_alarm` call adds 1 to
`alarms`. A rolled-back transaction's rows are counted too: its statements ran, and the account's
figures will show whether Cloudflare bills them.

The host also keeps `fresh: Cell<bool>`, true from construction until the first call ends.

When `fetch`, `alarm`, `websocket_message`, `websocket_close` or `websocket_error` ends, the host
takes the counter (resetting it to zero). If `GESTA_ROW_LOG` is set and the call wrote rows, set
an alarm, or was the instance's first, it logs one line:

```text
{"gesta":"rows","object":"Bank.view:Balances/a-1","on":"alarm","rows":14,"alarms":1,"fresh":false}
```

`on` is `fetch`, `alarm` or `socket`. The billed estimate is `rows + alarms`. A pure function in
`gesta-cloudflare` formats the line, with a native unit test.

An object's calls can interleave across awaits. Each row is logged once, by whichever call ends
first after it was written, so totals are exact. Which entry point a row is attributed to is
approximate while calls interleave.

`GESTA_ROW_LOG` is off by default and costs nothing when off. Any non-empty value other than `0`
or `false` turns it on. It goes in `Config`'s table: "log one line per object call that wrote rows
(`{"gesta":"rows",…}`), for measuring a run; `dev` turns it on".

### The state Worker

The state Worker counts the same way in its `transact`, behind the same var, and logs the same
line with `object` set to the stage's object name. It runs under plain `wrangler dev`, not `dev`,
so its lines are summed from wrangler's output by hand. Its run was estimated at about 1,500 rows.

### The tally (`dev`)

`dev` sets `GESTA_ROW_LOG=1` on wrangler (through `--var`, beside the user's own). It pipes
wrangler's stdout and stderr, keeps stdin inherited, and writes every line through unchanged. A
line containing `{"gesta":"rows"` is parsed from that point to its end. A malformed one passes
through uncounted.

A new module, `crates/gesta-iac-cloudflare/src/rows.rs`, holds the tally. It groups by the part
of the object name between the model's `.` and the first `/` (`agg:Account`, `view:Balances`,
`dir:Account`, `run:rewrite`, `key:s`, `proj:Recorder`), then by `on`:

```json
{
  "rows": 41250, "alarms": 1630, "calls": 5120, "fresh": 812,
  "by": {
    "agg:Account": {
      "fetch": {"rows": 12000, "alarms": 400, "calls": 900},
      "alarm": {"rows": 9000, "alarms": 300, "calls": 700}
    }
  }
}
```

`dev` writes the totals to `rows.json` in the Worker's dev directory: at most once a second while
lines arrive, and once more when wrangler exits. Each `dev` start resets the file. On Ctrl-C, `dev`
waits for wrangler to exit, writes the file and prints the totals as a table, largest group first.
It exits with wrangler's status. Reading the file between suites gives each suite's figure. A run
that changes builds adds up its sessions.

## Part 2: observing (`usage`)

```text
bank-infra usage [--date YYYY-MM-DD] [--stage STAGE] [--state STORE] [--color WHEN]
```

A Cloudflare command in `gesta-iac-cloudflare` (`src/usage.rs`), dispatched beside `directory`,
`backfill`, `rewrite` and `projection`. It reads `CLOUDFLARE_API_TOKEN` and
`CLOUDFLARE_ACCOUNT_ID` from the environment or a secret source, as the other commands do, and
queries the GraphQL Analytics API for one UTC day: today unless `--date` names another of the
last 31.

```text
Usage on 2026-12-19 (UTC), read at 14:32. Analytics trail by a few minutes.

                                   used    free plan        left
Durable Objects  rows written    12,345      100,000      87,655
                 rows read      234,567    5,000,000   4,765,433
D1               rows written     1,234      100,000      98,766
                 rows read       45,678    5,000,000   4,954,322
Hyperdrive       queries            321      100,000      99,679

Stage m16w       Durable Objects rows written 10,000; D1 rows written 1,000
```

- Hyperdrive's line appears only if a dataset exposes its queries.
- The stage's line appears with `--stage`, which reads the stage's state for its namespaces and
  databases. It covers each product whose dataset can be grouped by namespace or database.
  Introspection during the build settles which fields exist. A product it cannot group says so.
- It prints figures only, never an account id, a namespace or database id, the account's
  subdomain or another resource's name.
- A token without Account Analytics: Read gets an error naming the permission. It exits 1 on any
  failure.

A run's observed figure is the day's reading after it minus the reading before it. Both are taken
once the figures have stopped moving. The account holds unrelated Workers, so the stage's line,
where the datasets give one, is the cleaner figure.

`usage` is tested offline through the API's `Transport` with canned GraphQL answers, and against
the account in `live.rs` (`usage_reads_the_day_on_cloudflare`, read only).

## Part 3: the runs

### Rules

- **Measured first.** Each run is rehearsed under `bank-infra dev` on fresh local state, with
  exactly the knobs it will use on the account, and `rows.json` gives its figure. A run over 50,000
  rows has its size knobs lowered until it fits (`BANK_NOTES_ACCOUNTS`, `BANK_BACKFILL_OWNERS`,
  `BANK_BACKFILL_ROUNDS`, `BANK_WATCH_DEPOSITS`).
- **Packed by the figures.** A day's runs add up to at most 50,000 measured rows. The tentative
  packing is: day 1 runs 1 and 2; day 2 run 3; day 3 runs 4 and 5; day 4 run 6.
- **Gated by `usage`.** A day starts with a `usage` reading. If the day's Durable Object rows
  written are already 10,000 or more, the day's runs wait for the next day. This leaves at least
  40,000 rows for the gap between measured and observed figures, and for anything else on the
  account. Each day needs the user's go-ahead.
- **Observed after.** `usage` is read again once the figures settle, and the run's measured and
  observed rows go in the record.
- **Cleaned up the same day** (see Verification).

### 1. Class lifecycle (M17)

`durable_object_classes_keep_their_data` in `tests/live.rs`, on its own fresh stage. It is extended
to print what settles the four questions M17's record leaves to the real API:

- what the API answers to a repeated `transferred` tombstone after its commit (stale, or
  `transferred_pending_not_found`);
- whether a source may send `transferred` while its code still exports the class;
- whether a binding with `script_name` to the target is accepted in the upload that commits;
- at each deploy, the `removable_entries` Cloudflare lists, and whether a tombstone is listed
  while its class is still in code.

The fake account is changed to match wherever the real API differs. The counter's `storage.put`
writes about a hundred rows, so this run rides with run 2.

### 2. Watches (M14), stage `m16w`

Deploy with `BANK_ARCHIVE_KEEP=4`, `BANK_SEGMENT_ROWS=5`, `BANK_WATCH_MAX_SOCKETS=200`, and the
row log on (a new bank knob, `BANK_ROW_LOG`). Run the watch suite and the base suites: `bank`,
`moves`, `payments` and `sealing`.

- **How long an idle object lasts.** `wrangler tail --format json` on the stage's Worker shows
  each object's `fresh` lines. The gap between an object's last call and its next fresh one bounds
  when it was evicted.
- **What a deploy does to sockets.** A test holds watches open while the stage is redeployed with
  `BANK_WATCH_MAX_AGE_MS=3000`, and records whether they close with 1001 or drop with 1006. The
  watch suite's resume test then runs against the new deploy.
- **Rows watches write.** None by design: the `socket` lines in the tail must show none.
- **Measured on the account.** The tail's rows lines give a second measured figure for this run,
  beside `dev`'s and the observed one. Tail may sample under load, so its sum is a lower bound.

### 3. Postgres on Neon (M15), stage `m16pg`

Needs the Neon connection string (`BANK_POSTGRES_URL`) and Hyperdrive edit on the token. Deploy
with the recorder and Hyperdrive to Neon. Run the projections suite with `--features postgres`,
which signs in with SCRAM through Hyperdrive.

- **The origin unreachable.** The user cuts the Neon endpoint off on cue, for about a minute. The
  record gives what Hyperdrive answers, and the `pg:` lane must count no attempt while it lasts.
  If Neon can only refuse credentials (a password changed and changed back), that answer is
  recorded as well, with how the lane treats it.
- **The Hyperdrive API.** A new live test, `hyperdrive_configs_on_cloudflare`, needs
  `GESTA_LIVE_POSTGRES_URL`. It runs a config's create, read and update, a create under a taken
  name, a read of a deleted config and a delete of a bound one. It records each answer's code,
  and the fake is changed to match.
- **Past 6 connections.** The same test's small JS Worker opens seven sockets through the
  Hyperdrive binding in one request, and reports whether the seventh opens, waits or fails.
- The run's tables are dropped in Neon afterwards.

### 4. Remote state (M9), stage `m16st`

M9's record lists the steps:

- `state init --state cloudflare:m16` deploys `gesta-state-m16`;
- the bank deployed on it, with `bank.rs` against it;
- a second plan refused while the first holds the lease;
- `bank-ops` deployed and its e2e run, which settles `global_fetch_strictly_public` between two
  workers.dev Workers;
- `state history`, a restore and its undo;
- `state migrate` to local and back;
- `destroy` for both stacks, then `state destroy`.

The state Worker's own rows are measured under `wrangler dev` and summed by hand.

### 5. Rewriting history (M18), stage `m16rw`

- Deploy the base build with `BANK_FEATURES=late-consumers` and archive knobs 4 and 5. Phase one
  of `rewrites.rs` opens about 25 accounts with notes (`BANK_NOTES_ACCOUNTS=25`).
- Deploy the `sealed-notes` build. Phase two runs the `SealNotes` run and the delete. `bank.rs`
  runs past the run's window.
- D1's tables and R2's objects are scanned through the REST API, as the retrofitting-sealing guide
  shows for a deployed stage: no row or file holds the marker, and the control is found. Durable
  Object storage cannot be read through the REST API. The suite's own checks read every account's
  history back through `/_gesta/events`.

### 6. Backfill (M8), stage `m16bf`

- Deploy the base build with archive knobs 4 and 5 and the recorder. Phase one of `backfill.rs`
  writes about 50 accounts (`BANK_BACKFILL_OWNERS=14`), most of their history archived.
- Wait for Cloudflare's listing to settle (up to about 25 minutes), then run `directory seed`
  again until it reports nothing new.
- Deploy the `late-consumers` build. One consumer's run is started by `backfill start --wait`.
  Traffic starts the others.
- Every late consumer, `Audit` included, must equal a replay of the stored history.
- The record gives rows per backfilled event for each consumer, on the stream path and the merge
  path, from `rows.json`'s groups.

## Verification

### Offline

- `rows.rs`:
  - picks rows lines out of mixed wrangler output, with or without a prefix;
  - passes malformed lines through uncounted;
  - groups by `{kind}:{Name}` and `on`;
  - writes `rows.json` at most once a second and at exit.
- `dev`:
  - writes wrangler's lines through unchanged;
  - exits with wrangler's status;
  - passes `GESTA_ROW_LOG` on to wrangler beside the user's own vars.
- The host's line format, in a native unit test in `gesta-cloudflare`.
- `usage`, through the API's `Transport` with canned GraphQL answers:
  - each product's figures;
  - a day with no data;
  - the stage's share;
  - a token without the permission, whose error names it;
  - output holding no account, namespace or database id.
- The offline rung, as AGENTS.md gives it.
- M16 adds no safety mechanism, so it has no mutation checks.

### Under `wrangler dev`

- The bank's base suites under `bank-infra dev`:
  - `rows.json` is non-zero;
  - its `socket` entries are zero;
  - rows per command are close to M8's 36;
  - wrangler's hotkeys still work with stdout piped. If they do not, the record says so.
- The conformance suite passes under `wrangler dev` with `GESTA_ROW_LOG` on and off.
- Two quick checks on known statements, under `wrangler dev`, for the record:
  - an insert into a table with one index: whether the cursor counts 1 row or 2;
  - a `CREATE TABLE`: whether it counts any rows.
- Every run's rehearsal, as Part 3's rules give it.

### On the real account

- Every run's checks pass. Every late consumer equals a replay of the stored history.
- Each run's measured and observed rows are recorded.
- After each day:
  - every stage the day used is destroyed: `bank`, `bank-ops`, and `gesta-state-m16` through
    `state destroy`;
  - each stage's `nuke` dry run lists nothing;
  - a REST listing confirms nothing with the day's prefixes remains in scripts, D1 databases,
    queues, R2 buckets, Hyperdrive configs or Durable Object namespaces;
  - the run's Neon tables are dropped.
- Nothing printed names the account, its subdomain, a token or an id.

### Prerequisites from the user

Each is asked for when its run comes up:

- Account Analytics: Read on `CLOUDFLARE_API_TOKEN`, from the start;
- Hyperdrive edit on the token, before run 3;
- `BANK_ACCESS_KEY`;
- the Neon connection string, before run 3;
- the go-ahead for each day.

## Docs

- `Config`'s table gains `GESTA_ROW_LOG`, then `UPDATE_DOCS=1 cargo test -p gesta-docs`.
- The Cloudflare commands' usage text gains `usage`, and `dev`'s text gains `rows.json`, both
  regenerated.
- `infrastructure/local-dev.mdx` explains `rows.json` and the totals `dev` prints.
- A new guide, `guides/free-plan.mdx`: measure a run under `dev`, gate a day with `usage`, read
  the observed figures, and the daily limits.
- `reference/limits.mdx` gains the free plan's daily limits and what is billed as a row.
- The record, `docs/milestones/m16-real-account.md`:
  - each run's results;
  - its measured and observed rows, broken down by group;
  - rows per command, and per backfilled event on the stream and merge paths;
  - why measured and observed differ, if they do (alarms, rollbacks, hidden tables, indexes);
  - the answers the earlier records left open;
  - decisions, deviations and known limits.
- The "Real account: not run" bullets of M8, M9, M14, M15, M17 and M18 each gain one link to M16's
  record. They are history and stay as written.
- PLAN.md:
  - M16 moves to "Milestones done" as two lines that link the record;
  - top risk 1 is rewritten from what the runs found;
  - the findings join Platform facts: what is billed as a row, how long an idle object lasts, the
    code a deploy closes sockets with, Hyperdrive's error codes;
  - a decision is added: real-account runs are measured with `GESTA_ROW_LOG` and observed with
    `usage`.
- The README's status line.

## Build order

1. The branch `m16-real-account`, and this spec committed on it.
2. The host's count, its line and `GESTA_ROW_LOG`; the state Worker's count.
3. `rows.rs` and `dev`'s tally.
4. `usage`: introspect the GraphQL schema first (a read, with the user's token), then the command.
5. The live tests: the class lifecycle test's prints, `hyperdrive_configs_on_cloudflare` and
   `usage_reads_the_day_on_cloudflare`. The bank knob `BANK_ROW_LOG`, and the test that holds
   watches across a deploy.
6. The docs for the code; the offline rung and `website` checks green.
7. Every run rehearsed under `wrangler dev`; the days packed from the figures.
8. The real-account days, one at a time, each with the user's go-ahead.
9. The record, PLAN.md, the earlier records' links and the README.

## To verify while building

- Whether wrangler prefixes a Durable Object's `console.log` lines, and whether its hotkeys
  survive stdout being piped.
- ~~The Durable Object datasets' rows fields, and whether they group by namespace.~~ Settled:
  see the facts found while building.
- ~~Whether Hyperdrive has a queries dataset.~~ Settled: `hyperdriveQueriesAdaptiveGroups`.
- Whether the cursor's `rowsWritten` counts index rows and schema statements.
- Whether Cloudflare bills a rolled-back transaction's rows. This is seen only on the account, by
  comparing measured and observed figures.
