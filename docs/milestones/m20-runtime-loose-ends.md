# M20: Runtime loose ends

Done 2026-12-19. Spec: `docs/superpowers/specs/2026-12-19-m20-runtime-loose-ends-design.md`.

## Projection outages

A source reports an outage when a retry still finds the store unavailable after 60 seconds.
`GESTA_PROJECTION_OUTAGE_MS=0` reports the first failure. The Worker logs each transition.
The source waits for a confirmed application before reporting recovery. A skip does not count.
An outage can overlap a stop or an open breaker, so it has a separate list and count.
Idle lanes do not probe the store.

## Closing a rewrite run

`rewrite close NAME --run ID --wait` removes the input from every directory node. A node stops
sending late pokes when it receives the close. The run says `closed` only after all descendants
acknowledge. The original counts, failures and finish time remain. Closing cannot retract a poke
already sent. An old instance first listed after close misses the run.

Schema 11 adds both features. Existing backoff counts do not establish when an outage began.
Existing completed rewrite runs stay open until explicitly closed.

## Verification

- The five memory suites for backfill, breakers, rewrites, runtime and sinks passed 187 tests.
  One scale test stayed ignored. All 13 Postgres tests and 20 client wire tests passed.
  The crash sweeps covered both sides of each new durable step. The explorer exercised both
  orders of a listing racing close.
- Native and wasm Clippy, formatting, generated references and the site build passed.
  All seven HTTP tests passed under `wrangler dev` with Postgres.
- With Postgres stopped, credits of 2, 3 and 5 produced one outage. After restart the Worker
  logged one recovery. The ledger held three entries totalling 10. Repeated CLI and HTTP closes
  returned the same finish and close times.
- The combined outage and close check wrote 54,923 SQL rows at first. Initialising the full
  schema at 256 empty leaves accounted for most of them. Creating only the close table there
  reduced the count to 17,949 across 796 writing transactions. These are local cursor counts,
  not billing figures. No real account was used.

## Mutation checks

| Change | Test that failed |
|---|---|
| Treat a skip as recovery | `a_database_that_only_records_a_skip_has_not_recovered` |
| Replace the outage with a stop | `a_reported_outage_survives_a_stop_replay_and_skip_until_a_write_applies` |
| Ignore the close marker on a delayed pass | `a_delayed_pass_cannot_reopen_a_closed_empty_leaf` |
| Acknowledge before the last child answers | `close_waits_for_the_last_split_descendant_and_purges_every_input` |
