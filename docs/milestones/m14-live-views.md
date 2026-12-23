# M14: Live views over hibernatable WebSockets

✅ Done 2026-12-15.
Spec: `docs/superpowers/specs/2026-12-15-m14-live-views-design.md` (approved 2026-12-15).

*Why.* A client learned of a change only by reading again. A screen that shows a balance polled,
and between polls it was stale.

What shipped:
- **Routes.** `GET /watch/view/{view}/{key}` and `GET /watch/aggregate/{aggregate}/{id}`, each with
  `mode=state|events` (state by default), `cursor=` and, for a view's state watch, `after=TOKEN`.
  Both need `Upgrade: websocket` (426 without). Aggregate watches are off until the Router sets
  `watch_aggregates(hook)`, and events watches of view keys until it sets
  `watch_view_events(hook)`: 404 without the hook, 403 when it refuses. A view key's state watch
  needs none. The Worker front checks the request and its hook, then passes the upgrade to the
  object with the mode, cursor and token it parsed.
- **Frames**, JSON text tagged by `type`: `state {rev, version, state, merging, caught_up?}`, `events
  {entries}` (at most 100 entries or 1 MiB past the first) and `live {position}`.
- **Cursors.** `{rev}.{version}` in state mode, a position in events mode. A watch opened from a
  cursor sends only what came after it. Frames are at least once; `gesta_host::watch::Reader` drops
  what a watcher's cursor covers, for every client.
- **The push pass** (`gesta_host::watch`, shared by both platforms). After every committed
  transaction that wrote, the platform reads the object's point and each socket's attachment, plans
  at most one push per socket, sends it, then writes the attachment. It never runs inside the
  transaction. It also wakes read waiters, which only `/deliver` woke before, so a read after a token
  now returns when a release from parking or a merge step applies the event it waits for.
- **Events watches** replay an aggregate's events or a view key's inbox, archived segments included
  (fetched between transactions), then send `live`, then follow.
- **Hibernation.** A socket's cursor, mode, deadline and `caught_up` live in its attachment, so a watch
  writes no rows. The object answers `ping` with `pong` through the runtime's auto-response, without
  waking. `export_model!` implements all three socket handlers; anything but `ping` closes with 1003.
  Every socket call goes through bindings that return `Result`.
- **The alarm** re-arms at the earliest of the object's due work, now (a socket behind) and the
  earliest socket deadline, and calls `setAlarm` only when that time changes. At a deadline it closes
  with 4001 every socket due within a tenth of the maximum age. `DoSql` counts `rowsWritten`, and
  `Host::tx` runs the pass only after a transaction that wrote.
- **Limits.** `GESTA_WATCH_MAX_SOCKETS` (1,000 per object; past it 503 `TooManyWatchers`,
  `Retry-After: 1`) and `GESTA_WATCH_MAX_AGE_MS` (1 h, 1,000 to 86,400,000). Refusals: 400
  `BadWatch`, 404 `NotWatchable`, 503 `Refolding`.
- **Clients.** `Watch`, `Watcher`, `WatchExt` and `WatcherExt` in `gesta_host::watch`, beside `Domain`.
  `Memory` implements them, and so does `gesta-client`'s `Http` with `HttpWatcher` on
  tokio-tungstenite: it pings every 30 s, resumes from its cursor on 4001, 1001, 1006 and 1011 (100 ms
  doubling to 5 s, a 503's `Retry-After` honoured), and ends on any other close or refusal. The
  Worker's `Client::watch` forwards an upgrade to the object.
- **Stories and the explorer.** `Story::watch_view::<V>(key)` and `Then::then_watched::<V>(key,
  states)`. The explorer's `World::watch`, `disconnect` and `reconnect` actions, with checks after
  every step: frames in cursor order, each state equal to the key's at its point, never part of a
  decision, and no gap.
- **Conformance.** 5 scenarios, 35 in all, and an HTTP test of the router's refusals.
  `Harness: Domain + Watch` adds `send_on_watch`.
- **The bank** allows `Account` watches and passes `BANK_WATCH_MAX_AGE_MS` and
  `BANK_WATCH_MAX_SOCKETS` on. A story and an e2e suite (6 tests).
- **Docs.** New pages: concepts/live-views, how-it-works/watching, guides/watching and
  tutorial/watching. Updated: views, aggregates and consistency tokens; the clients and stories
  guides; local development; limits and status codes (with close codes); the generated configuration
  and HTTP references; AGENTS.md (watch, frame, cursor, push pass, point).

Results:
- **The spike** (`spikes/ws-hibernate`, under `wrangler dev`): a socket outlived its object's eviction
  (twice in 75 s), and the next instance found it with its attachment and pushed to it; the
  auto-response answered pings without building the object; an alarm 75 s out pushed; 20 MB frames
  arrived whole; every raw socket call returned `Ok`. See `spikes/FINDINGS.md`.
- **Offline.** `cargo fmt --check` and clippy (native, and wasm for the five wasm crates,
  bank-worker with and without `late-consumers`) are clean. `cargo test --workspace`: 832 passed,
  60 ignored, in 28 min 23 s, beside another session's build. The site builds: 89 pages, every
  internal link valid, rustdoc for 11 crates.
  - New suites: `gesta-memory`'s watch suite (20 tests), `gesta-client`'s (5, against a scripted
    WebSocket server), 5 unit tests of the `Reader`, 2 of the config, the bank's watch story, and 4
    snippet tests behind concepts/live-views.
  - Crashing before and after every watch step (sends and attachment writes, segment fetches)
    converges: no entry lost, none repeated.
  - The explorer (debug):

    | Search | Schedules | Time |
    |---|---|---|
    | watchers of a decision's keys disconnecting and reconnecting | 677 (46 pruned), up to 30 steps | 27.9 s |
    | events watches replaying archived history while commands race them | 510 (193 pruned), up to 23 steps | 26.0 s |

  - Mutation checks, every file restored with a fresh modification time:

    | Mutation | Caught by |
    |---|---|
    | the alarm closing only the earliest deadline, not its batch | `sockets_close_at_their_maximum_age_in_batches_and_a_watcher_resumes_from_its_cursor` |
    | no socket cap | `an_object_refuses_a_watcher_past_its_most_with_503` |
    | a watcher keeping repeated entries | `crashes_around_every_watch_step_lose_no_entry_and_repeat_none`, once memory sent and attached in separate steps: it first survived, since memory did both in one |
    | sockets never closed at their deadline | `sockets_close_at_their_maximum_age_in_batches_…` |
    | a cursor covering a frame of another revision | `a_deploy_drops_sockets_and_a_watcher_back_on_a_new_revision_hears_it_whatever_its_version` |
    | a group's members applied as they arrive | `watchers_see_whole_decisions_and_resume_without_a_gap_under_every_schedule` |
    | a page losing its first entry | the same search |
    | a state socket sent one frame and no more | the same search |
    | `then_watched` accepting anything | `a_story_fails_when_a_watch_showed_other_states` |
    | `HttpWatcher` reconnecting without its cursor | `a_watch_resumes_from_its_cursor_after_4001_and_a_dropped_socket_and_drops_repeats` |
    | 4001 ending the watch | the same test, and the 503 test |
    | a 503's `Retry-After` ignored | `a_503_on_reconnect_waits_its_retry_after_and_a_refusal_ends_the_watch` |
    | a dropped socket ending the watch | the resume test |
    | repeated frames kept | the resume test |
    | no push pass after a transaction (Cloudflare) | `worker_conforms`, under `wrangler dev` (2 scenarios starved) |
    | `after` claimed caught up without waiting (Cloudflare) | `worker_conforms`, once its token scenario forged a mark the key never reaches: it first survived |
    | anything answered `pong` (Cloudflare) | `worker_conforms` |
    | the aggregate hook ignored | `the_router_refuses_watches_it_cannot_serve` |
    | the view events hook ignored | the same test |
    | every request counted as an upgrade | the same test (workerd refuses the 101: 503, not 426) |
    | `export_model!` without `websocket_message` | `worker_conforms` (no answer to a frame other than `ping`) |
- **Under `wrangler dev`.**
  - Conformance (35 scenarios), 5 HTTP tests: 37.5 s calm, and 31.2 s after the view events gate.
    With 30% failed deliveries and 30% lost acks, 3/3 runs (40.9, 46.9 and 44.5 s). The only dead
    letters were the fixture's deliberate stuck causes, one per run, and the only panics its
    deliberate ones.
  - The bank under `bank-infra dev`, archive knobs 4 and 5 (most history archived), with
    `BANK_WATCH_MAX_SOCKETS=200`. Calm: base 7/7 in 4.2 s, payments 6/6 in 54.7 s, sealing 4/4 in
    2.3 s, moves 4/4 in 8.6 s and watch 6/6 in 8.2 s. With 30% failed deliveries and 30% lost acks:
    7/7, 6/6, 4/4, 4/4 and 6/6, in 4.6, 54.6, 2.2, 6.5 and 6.1 s.
    - A summary watched while 20 deposits flowed: 23 frames for 22 versions, each balance at least
      the last, the last equal to a read.
    - 152 events of one account replayed across archived segments, then followed: 31 frames in 45
      to 76 ms.
    - An owner's balance watched while 24 moves ran: 10 to 22 frames, every one whole.
    - 200 watchers of one key opened in 171 to 264 ms, and a deposit reached all of them in 12 to
      39 ms; the 201st was refused with 503, retryable, `Retry-After: 1`.
  - With `BANK_WATCH_MAX_AGE_MS=3000`: the watch suite 6/6 calm and under chaos. A watch held
    across 25 deposits closed with 4001 and resumed without a gap (26 frames calm, 24 under chaos).
  - No Worker log showed a dead letter, a panic, a failed push pass or a closed socket. Each run
    logged workerd's own `NOSENTRY` alarm warnings, two a run.
- **Real account: not run.** The account's 100,000 Durable Object rows for 2026-12-15 were spent by
  M13. Still to run, on a day with quota (stage `m14`): deploy, the bank's watch e2e and the other
  suites, the rows the watches wrote (from the account's analytics), how soon an object is evicted,
  whether a deploy closes sockets with 1001 or drops them with 1006, then destroy and check that
  nothing with the prefix remains. It ran on 2026-12-20 and passed, and a deploy neither closes nor
  drops a socket: [M16's record](m16-real-account.md).

Decisions and deviations:
- **Chosen with the user:** snapshots and event streams both; no reveal in M14; a maximum age with
  reconnect instead of re-authorizing on the socket; views and aggregates both; a design that writes
  no rows per push or connect.
- **The pass runs only after a transaction that wrote.** `DoSql` counts `rowsWritten`, and a read-only
  transaction (a pull, a status read) pushes nothing.
- **Two hints, no rows.** The Cloudflare host keeps `floor` (the earliest socket deadline) and `armed`
  (the alarm it set last) in the instance, rebuilt when unknown, so an alarm is set only when its
  time changes, and the pass skips an object known to hold no sockets.
- **Only open sockets are planned.** `getWebSockets()` returns closing ones too; the host keeps those
  whose `readyState` is open.
- **`ping`, `pong`, the close codes and the reconnect set live in `gesta_host::watch`**, shared by
  memory, the Cloudflare host and `gesta-client`. `RECONNECT` is 4001, 1001, 1006 and 1011: the
  spike saw a `wrangler dev` reload drop a socket with 1006, without a close frame.
- **`HttpWatcher` sends `after` only on its first socket**: a resume already has a cursor past it.
  `closed()` keeps the last close across resumes. Errors name the `/watch/…` path without its host or
  cursor.
- **tokio-tungstenite 0.30 with `rustls-tls-native-roots`** adds tungstenite, sha1 and data-encoding.
  It shares reqwest's rustls (0.23, aws-lc-rs), so no second crypto provider is installed.
- **`gesta_core::decode_stored` is public**, so a client decodes an events frame's entries with the
  event type's upcasters (`WatcherExt::next_events`).
- **The HTTP conformance harness times each frame out after 30 s**; real watchers wait as long as it
  takes.

Findings:
- **The commit's security review found an events watch of a view key ungated.** A key's inbox holds
  its sources' events as stored, so `GET /watch/view/AccountSummary/{id}?mode=events` streamed an
  account's whole history past `watch_aggregates`. Events watches of view keys now need
  `Router::watch_view_events`; the router test failed without it (`unwrap_err` on an open watch) and
  passes with it. The router checks every hook after parsing the mode, refuses a kind it has no hook
  for, and sends the object the parsed mode, so a repeated `mode=` cannot reach the object past the
  check.
- **A refused upgrade's body can arrive after its head.** workerd sent the 503 `TooManyWatchers`
  body in a second chunk, and tungstenite keeps only the bytes read with the head, so the client
  saw a 503 without its `retryable` flag: the bank's cap test failed 4 of 4 runs with 200 watchers.
  `HttpWatcher` now counts every 503, and any refusal with `Retry-After`, as retryable;
  `a_503_whose_body_comes_after_its_head_is_still_retryable` sends the body 50 ms late.
- **The sealing suite paid before the payer had money.** Its payer's only money is the welcome
  bonus, which a policy deposits after `Open`. Under chaos the saga's debit once reached the payer
  first: refused, the payment failed, and its timeline never grew past `PaymentRequested`
  (the payer's log: `Opened`, `PaymentRequested`, `Deposited 10`). The suite now pays once the
  payer's summary shows the bonus. Repeated under chaos, the suite failed 1 of 2 runs before
  the fix and passed 13 of 13 after it (2.4 to 8.1 s).

Known limits:
- A browser cannot set `Authorization` on a WebSocket: a Worker that watches from browsers checks a
  cookie or a token in the query before the router.
- Every pass reads each socket's attachment, so one object holds 1,000 watchers by default. Fan-out
  for hot keys stays deferred.
- A state frame shows the key when the pass ran: changes applied in one alarm's transactions can
  arrive as one frame.
- Policies, sagas, D1 projections and queues cannot be watched.
