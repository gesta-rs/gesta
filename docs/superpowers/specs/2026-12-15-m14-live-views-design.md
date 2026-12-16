# M14 design: live views and aggregates over hibernatable WebSockets

Status: approved 2026-12-15. Roadmap entry: `docs/PLAN.md`, **M14**. This spec refines that
entry; where they differ, this spec wins and PLAN.md is updated to match.

## Decisions

| Question | Decision |
|---|---|
| What a watcher receives | State snapshots or event streams, chosen per socket (`mode=state` or `mode=events`). |
| What can be watched | View keys, and aggregate instances. Aggregate watches are opt-in at the Router, as reveals are. |
| Sealed values | Pushes carry boxes, as stored. A watch cannot reveal in M14. |
| Long-lived authorization | Each socket closes after a maximum age (`GESTA_WATCH_MAX_AGE_MS`, 1 h) with code `4001`. The client reconnects through the Worker front's auth check and resumes from its cursor. |
| Where pushes come from | One push pass after every transaction on a watched object, not one hook per path that changes state. |
| What a watch writes | No SQLite rows. A socket's cursor and deadline live in its attachment. Only the alarm costs a row (`setAlarm`), and closing is batched. |
| Delivery | At least once, in cursor order. Clients drop frames at or below their cursor. |

Facts from the code that shaped these (2026-12-15):

- A view key's `version` counts the events it applied; its inbox ids are its versions, contiguous from
  1. An aggregate's `version` is its last `seq`. Both refold paths rewrite `state` and `state_rev` and
  keep `version`, and an inline refold can run inside a read.
- Seven paths change a view key's state: delivery, parking release, decision groups, merge steps, the
  stream path of `keyed_by_source()` views (as delivery), inline refold, and the staged refold's swap.
  Only `/deliver` wakes read waiters today.
- `#[durable_object]` already exports the three socket handlers, and their default bodies are
  `unimplemented!()`. `State`'s socket methods `unwrap()`; the worker-sys bindings behind
  `state.as_raw()` return `Result`.
- `protocol::call` drops request headers and reads the body as text, so it cannot carry an upgrade.
- `/view/V/k/watch` is already a read of key `k/watch`: keys may contain `/`.

## Part 1: the surface

### Routes

| Route | Who |
|---|---|
| `GET /watch/view/{view}/{key}` | anyone the Worker front lets through, as `GET /view/{view}/{key}` |
| `GET /watch/aggregate/{aggregate}/{id}` | only with `Router::watch_aggregates(hook)`: `404` without it, `403` when the hook refuses |

The hook is `Fn(&Request, &str, &str) -> bool` (request, aggregate, id), the shape of `reveal_views`.
Both routes need `Upgrade: websocket`; without it they answer `426`.

Query parameters:

- `mode=state|events`, default `state`;
- `cursor=…`, the last cursor the client holds (below);
- `after=TOKEN`, a consistency token, for state watches of a view only (`400` otherwise).

### Frames

Text frames, one JSON object each, tagged by `type`:

```json
{"type":"state","rev":2,"version":41,"state":{"balance":25},"merging":false}
{"type":"state","rev":2,"version":41,"state":{"balance":25},"merging":false,"caught_up":true}
{"type":"events","entries":[{"position":40,"source":{"aggregate":"Account","id":"a-1"},"event":{"seq":7,"kind":"Deposited","rev":1,"payload":{"amount":5},"meta":{"command_id":"c-9","correlation_id":"c-9","at":1765800000000,"hlc":1808179200000000}}}]}
{"type":"live","position":41}
```

- **state**: the key's state after a transaction that moved its point, with its `rev` and `version`.
  `merging` is true while a backfill merge is filling the key. A watch opened with `after=TOKEN`
  always gets a first frame, even when its cursor is current, and that frame carries `caught_up`.
- **events**: entries past the socket's cursor, oldest first: at most 100 entries, and at most 1 MiB
  past the first entry (an entry larger than 1 MiB goes alone).
  Each entry is `{position, source, event}`: `source` is the stream (`{aggregate, id}`), and
  `event` is a `StoredEvent` as `GET /_gesta/events` returns it (`seq`, `kind`, `rev`, `payload`,
  and `meta` with the command id, correlation id, `at`, `hlc` and `decision`), not upcast. For an
  aggregate, `source` is the aggregate itself and `position` is the `seq`.
- **live**: sent once in events mode, when the socket's cursor first reaches the key's version. From
  then on, entries arrive as they commit.

### Cursors

- State mode: `{rev}.{version}`, for example `2.41`.
- Events mode: a position, for example `41`: the inbox version of a view key, or the `seq` of an
  aggregate.

A client resumes by sending back the last cursor it received. Without one, state mode starts with the
current state, and events mode starts at position 0: the whole log, archived segments included.

A state cursor that differs from the key's point in any way gets the current state. An events cursor
past the log's end is refused with `400`.

A key never written has point `{rev}.0`: its initial state at version 0, under the current `rev`.
Watching it creates no storage: a state watch receives the initial state, and an events watch receives
`live` at position 0.

### Guarantees

- A watcher's frames arrive in cursor order. A frame can repeat after a crash between its send and the
  attachment write; clients drop every frame at or below their cursor.
- State frames show only what the key applied, so a state watch inherits the key's guarantees: causal
  order along chains (M10) and whole decisions (M13). A parked event is pushed when it is applied.
- An events watch receives every entry past its cursor, exactly once after the client's dedupe, with
  no gaps.
- States between two frames can be skipped: a frame carries the state after a transaction, and one
  transaction can apply many events (a group, a release pass, a merge step).

### Refusals and close codes

| Code | When |
|---|---|
| `400` | a bad mode, cursor or token; an events cursor past the log's end; `after` outside a view's state watch |
| `403` | the aggregate hook refuses |
| `404` | the target is a policy, saga or other object; aggregate watches not enabled |
| `426` | no `Upgrade: websocket` |
| `503` + `Retry-After: 5` | a staged refold is running (`Refolding`) |
| `503` + `Retry-After: 1` | the object holds `GESTA_WATCH_MAX_SOCKETS` sockets (`TooManyWatchers`) |
| close `4001` `reauthorize` | the socket reached its maximum age; reconnect with the cursor |
| close `1003` | the client sent a frame other than `ping` |
| close `1011` | a send failed or the push pass failed; reconnect with the cursor |

A client's `ping` is answered `pong` by the runtime (`setWebSocketAutoResponse`), without waking the
object.

## Part 2: the object

### The point

`Object::watch_point(conn) -> Point { rev, version }` reads `gesta_meta` (`state_rev`, `version`), or
answers version 0 under the current `rev` for an object never written. It is one read of one row.

### Planning (`gesta_host::watch`)

Planning is pure, over `SqlConn`, so memory and Cloudflare share it as they share commits.

- `Socket` is the attachment: `{v: 1, mode, cursor, deadline, live, caught_up}`, well under 16 KB.
- `plan(object, conn, sockets, now, limits) -> Vec<Push>` gives each socket at most one push:
  - **state**: if the socket's cursor differs from the point, or the socket still owes its
    `caught_up` frame, a state frame with the current snapshot. The snapshot is read once per pass.
  - **events**: if the cursor is below the point, the next page from `Object::history_page`. Sockets
    at the same cursor share a page. If the next entry is archived, the push is `Fetch(segment)`: the
    platform fetches it between transactions and pages from it with `Object::read_segment`. When the
    cursor reaches the point and the socket is not yet `live`, a `live` frame.
  - **deadline**: a socket whose deadline is due gets `Close(4001)` instead.
- `behind(sockets, point)` says whether any socket still has something to receive, and
  `next_deadline(sockets, max_age)` when the alarm must close sockets next (below).
- `Limits` gains `watch_page_rows` (100) and `watch_page_bytes` (1 MiB).

### The push pass

The platform runs a pass after every transaction it runs on a view or aggregate object that has
sockets, once that transaction has committed: never inside it, so a rolled-back state is never pushed.
On Cloudflare this is `Host::tx`; in memory, `Slot::run`'s post-commit block.

1. Read the point and the sockets' attachments.
2. Plan.
3. For each push: send the frame, then write the socket's new attachment. A failed send closes the
   socket with `1011`.
4. If a socket is still behind, or a push is a `Fetch`, arm the alarm now.

The same pass wakes read waiters (`Deliveries::applied`) whenever the point moved. Today only `/deliver`
wakes them, so a `read_after` waiting on an event released from parking, or applied by a merge step,
sleeps out its whole wait and answers `202`.

### Connecting

The object's `GET /watch?mode=&cursor=&after=`, reached by the client's own upgrade request:

1. Refuse what is not a view or aggregate object (`404`), a bad query (`400`), a staged refold (`503`),
   and a full object (`503`).
2. With `after`, wait as `read_after` does, up to `GESTA_READ_WAIT_MS`.
3. Make a `WebSocketPair`. Accept the server end with `acceptWebSocket(server, [mode])` and attach
   `{mode, cursor, deadline: now + max_age, live: false, caught_up}`.
4. Run a push pass for the new socket, so its first frame is queued before the handshake completes.
5. Answer `101` with the client end.

### The alarm

Re-arming takes the earliest of three times:

- what it considers today (due jobs and outbox rows);
- now, if any socket is behind;
- the earliest socket deadline.

`setAlarm` is called only when the time changes: each call is a row written.

The alarm's watch step:

1. Close, with `4001`, every socket whose deadline falls within `max_age / 10` of the earliest
   deadline. An object therefore wakes to close sockets at most about 10 times per `max_age`, however
   many watchers it has.
2. For each socket whose next entry is archived, fetch the segment (one fetch per segment per step)
   and send the socket one page from it.
3. Run a push pass for everything else that is behind.

### Hibernation

Nothing about a socket lives in isolate memory. Its cursor and deadline are in its attachment, and its
pending work is derived from the attachments and the point. A woken object finds its sockets with
`getWebSockets()`. `setWebSocketAutoResponse("ping", "pong")` is set when the object is built.

### Socket calls that cannot panic

- `export_model!` implements all three handlers:
  - `websocket_message`: anything but `ping` (which the runtime answers) closes the socket with `1003`;
  - `websocket_close`: answers the close;
  - `websocket_error`: logs.
- Every socket call goes through the worker-sys bindings of `state.as_raw()`, which return `Result`.
  `State::accept_web_socket`, `get_websockets` and the other `State` socket methods are never called.

### Limits

| Limit | Value |
|---|---|
| `GESTA_WATCH_MAX_SOCKETS` | 1,000 per object (the platform allows 32,768; every pass reads each socket's attachment) |
| `GESTA_WATCH_MAX_AGE_MS` | 3,600,000 (1 h); 1,000 to 86,400,000 |
| events frame | 100 entries or 1 MiB, past its first entry |
| state frame | a value under `max_value_bytes` (4 MB); WebSocket messages may be 32 MiB |
| rows written | none per push and none per connect; one per `setAlarm` |

Fan-out for hot keys stays deferred.

## Part 3: platforms and clients

### Shared types (`gesta-host`)

`WatchTarget::{View { view, key }, Aggregate { aggregate, id }}`, `WatchMode::{State, Events}`,
`Cursor::{State { rev, version }, Events(u64)}` (with `Display` and `FromStr` for the query form),
`Frame::{State {…}, Events { entries }, Live { position }}` and `Entry { position, source, event }`.

Two traits, beside `Domain` (a watch is a stream, not a request and a reply):

```rust
pub trait Watch {
    type Watcher: Watcher;
    async fn watch(&self, target: &WatchTarget, mode: WatchMode, cursor: Option<Cursor>,
                   after: Option<&Token>) -> Result<Self::Watcher, WatchError>;
}
pub trait Watcher {
    async fn next(&mut self) -> Option<Result<Frame, WatchError>>;
    fn cursor(&self) -> Option<&Cursor>;
}
```

A `Watcher` drops frames at or below its cursor, so callers never see a repeat.

### Memory (`gesta-memory`)

- `Memory` implements `Watch`. A watcher holds its socket state (the same `Socket`) and a buffer of
  frames. `next()` runs alarms until a frame is buffered, as `read_after` does.
- `Slot::run` runs the push pass after each commit; the alarm's watch step is an alarm step like any
  other, so `advance` closes old sockets, and `crash_at` covers the pass and the fetch.
- `Memory::disconnect(watcher)` drops a watcher, as a lost connection or a deploy would.
- An oracle for tests: after each commit, memory records each watched object's state at its point, so
  a check can compare any state frame with the state the key had at that `(rev, version)`.
- Stories: `Story::watch` opens a watcher; a `Then` assertion checks the frames it received.
- The explorer gains client actions (watch, disconnect, reconnect with the cursor) and invariants
  checked after every step:
  - each watcher's cursors only increase;
  - every state frame equals the oracle's state at its `(rev, version)`;
  - no state frame shows a strict subset of a decision's group at that key;
  - a watcher's events, concatenated, are exactly its log from where it started;
  - at settle, every connected watcher holds the current point.

### Cloudflare (`gesta-cloudflare`)

- `protocol::forward(stub, request, path)` sends the client's request to the object with its
  `Upgrade` and `Sec-WebSocket-*` headers and returns the object's response untouched.
- `Client::watch(target, mode, cursor, after, &Request) -> Result<Response>`, for the Router and for
  Workers with their own routes.
- `Router` serves both routes, and `watch_aggregates(hook)` enables the second.
- The object route, the pass in `Host::tx`, the alarm's re-arm and watch step, the handlers in
  `export_model!`, and the socket bindings, as Part 2 describes.

### Native client (`gesta-client`)

- `Http` implements `Watch` over `tokio-tungstenite` with rustls, the workspace's first WebSocket
  dependency. It sends the bearer key on the upgrade and pings every 30 s.
- It reconnects from its cursor after `4001`, `1001`, `1006` and `1011`, waiting 100 ms doubling to
  5 s. A refused upgrade (`400`, `403`, `404`, `426`) ends the watch with an error; a `503` is retried
  after its `Retry-After`.
- `WatchExt`, typed helpers: `watch_view::<V>(key)` yields `Versioned<V::State>` for each state frame;
  `watch_events::<A>(id)` decodes an aggregate's stored events through its upcasters. A view's events
  watch yields untyped entries: a view can have several sources.

### Conformance

`Harness` adds `Watch`. New scenarios, run in memory and over HTTP:

- a state watch on a view sees each change, and resumes from its cursor after a disconnect;
- an events watch replays a view key's inbox, sends `live`, then follows new entries;
- an aggregate watch, in both modes, only where enabled;
- `after=TOKEN` makes the first frame `caught_up`;
- a frame other than `ping` closes with `1003`, and `ping` is answered.

### Browsers

Nothing from gesta: a plain `WebSocket`, `JSON.parse`, and the cursor kept for the reconnect. The
guide shows it.

## Part 4: the bank

- `bank-worker` calls `.watch_aggregates(|_, aggregate, _| aggregate == Account::NAME)`, behind its
  access key like every other route.
- A `watch` e2e suite through `gesta-client` (below). No new domain code.

## Verification

### Offline

- A `watch` suite in `gesta-memory`:
  - state mode: one frame per transaction that moves the point; a `REV` bump's refold arrives as a new
    `rev` at the same version; `merging` during a backfill; a decision arrives whole in one frame; a
    parked event is pushed when it is applied; a key never written gets its initial state and no
    storage;
  - events mode: a local replay; a replay through archived segments, under `ArchiveFaults`; the page
    bounds; `live`; a cursor past the end refused;
  - aggregates, in both modes;
  - `after=TOKEN`: `caught_up` true, and false when the wait runs out;
  - the maximum age closes sockets on a quiet key, batched within `max_age / 10`, and the watcher
    resumes without a gap;
  - the socket cap; policies and sagas refused;
  - the alarm is not re-armed when its time is unchanged;
  - read waiters wake on alarm-side changes.
- Crashes before and after every watch step (the pass, the alarm's watch step, the segment fetch)
  converge: no gaps, and every repeat dropped by the watcher.
- Explorer searches with watchers that disconnect and reconnect: a key fed by a decision and by a
  policy chain under faults; a merging key during a backfill; an aggregate through a refold. The
  invariants of Part 3 run after every step.
- Mutation checks, each caught by a named test:
  - the pass skipped after alarm-side transactions;
  - the cursor without `rev`;
  - an events page off by one;
  - the attachment written even when the send fails;
  - a watcher that keeps repeats;
  - the alarm not re-armed for the next deadline;
  - read waiters not woken by alarm-side changes;
  - the aggregate route served without its hook;
  - `export_model!` without the socket handlers (caught over HTTP).

### Spike first: hibernation under `wrangler dev`

Before building on it: a watch idles until workerd evicts the object, then a deposit is pushed over
the same socket, and a count of `Host::new` calls shows the object was built again. If local workerd
does not hibernate, the spike records it and the real account covers hibernation.

### Under `wrangler dev`

- Conformance over HTTP, calm and with 30% failed deliveries and 30% lost acks.
- The bank's `watch` e2e suite under `bank-infra dev`:
  - watch an account's summary while deposits flow: balances only increase and the last frame equals
    a read;
  - replay an account's events across archived segments (`BANK_ARCHIVE_KEEP`, `BANK_SEGMENT_ROWS`),
    then `live`, then new events;
  - drop the connection mid-stream and resume without a gap;
  - a short `GESTA_WATCH_MAX_AGE_MS` closes with `4001`, and the client resumes;
  - watch `OwnerBalance` while 24 moves run: every frame shows the owner's whole balance.
- The same under chaos.
- 200 watchers on one key; the cap's `503`.

### Real account (stage `m14`)

On a day with Durable Object quota to spare: deploy; the base and `watch` e2e suites; hibernation,
after idling past eviction; the maximum age; destroy; then nothing with the `bank-m14-` prefix remains
in scripts, D1 databases, queues, R2 buckets or Durable Object namespaces. The rows written, from the
account's analytics, go in the done section.

## Docs

- New pages: `concepts/live-views` (modes, cursors, guarantees); `how-it-works/watching` (the push
  pass, attachments, hibernation, the alarm, why frames are at least once); `guides/watching` (the
  native client, browser JavaScript, reconnects, close codes); `tutorial/watching` (watch an account).
- Updated: concepts (views, aggregates, consistency tokens); guides (clients, local development);
  reference (limits, status codes with close codes, the generated HTTP and configuration references);
  AGENTS.md (watch, frame, cursor, push pass).

## Build order

1. The spike: hibernation under `wrangler dev`, with the raw socket bindings and the auto-response.
2. Host: the types, `Cursor`, `watch_point`, the planning module, the limits.
3. Memory: watchers, the pass in `Slot::run`, the alarm's watch step, crash steps, the oracle; the
   `watch` suite.
4. The explorer: actions, invariants, searches.
5. Cloudflare: bindings, handlers, the object route, the pass in `Host::tx`, the alarm, `forward`,
   `Client::watch`, the Router; read waiters woken by the pass.
6. Clients: the traits, `Http` over `tokio-tungstenite`, conformance.
7. The bank, the docs, `wrangler dev`, the real account.

## To verify while building

- Whether local workerd evicts a hibernatable object (and after how long), and keeps its attachments.
- Whether a deploy closes hibernated sockets, and with which code, so the client's reconnect list is
  right.
- Whether workerd answers a client's close itself at the bank's compatibility date, or the handler
  must.
- Whether `setWebSocketAutoResponse` lasts across hibernation or must be set each time the object is
  built.
- That an alarm handler can send to sockets accepted by an earlier instance.
- That a 4 MB state frame goes out: the 32 MiB limit is documented for received messages.
- Which `tokio-tungstenite` release matches the workspace's rustls 0.23.
