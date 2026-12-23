# M16: the real account on the free plan — implementation plan

> For the agent carrying this out: work task by task, in order, and tick each step (`- [ ]`) as it
> passes. Steps that touch the real Cloudflare account need the user's go-ahead in chat, each day.

**Goal:** Measure the Durable Object rows every run writes, observe what the account was billed,
and run each unverified milestone's checks on the real account within the free plan's quota.

**Architecture:**
- The Cloudflare host counts each cursor's `rowsWritten` and each `setAlarm`. With
  `GESTA_ROW_LOG` on, it logs one JSON line per object call.
- `dev` turns the var on, relays wrangler's output and keeps totals in `rows.json`.
- A new `usage` command reads one UTC day from the GraphQL Analytics API.
- Six runs on the account, each rehearsed and measured under `wrangler dev` first.

**Tech stack:**
- Rust: workers-rs on wasm; tokio, reqwest and serde_json natively.
- wrangler 4, the GraphQL Analytics API, Neon Postgres through Hyperdrive.

**Spec:** [`docs/superpowers/specs/2026-12-19-m16-real-account-design.md`](../specs/2026-12-19-m16-real-account-design.md).

## Conventions for this plan

- **Branch** `m16-real-account`, in the worktree. All paths are relative to the worktree root.
- **Commits:** AGENTS.md says to commit only when asked. Phase B ends with a checkpoint that asks
  the user whether to commit the code. The milestone lands as `M16: The real account on the free
  plan`.
- **Tests first** wherever code can be tested natively: write the test, see it fail, write the
  code, see it pass.
- **Nothing printed may name the account, its subdomain, a token or an id.** Every REST call below
  goes through `cf`, which passes the URL and token to curl on stdin. Every jq filter prints only
  names with the run's prefix. Bash state does not persist between tool calls, so define `cf` in
  each command that uses it:

  ```bash
  cf() { printf 'url = "https://api.cloudflare.com/client/v4/accounts/%s%s"\nheader = "Authorization: Bearer %s"\n' \
      "$CLOUDFLARE_ACCOUNT_ID" "$1" "$CLOUDFLARE_API_TOKEN" | curl -sS -K -; }
  ```

- **Deploy output** prints the workers.dev URL. Pipe every `deploy` and `outputs` through
  `mask`:

  ```bash
  mask() { sed -E 's#[a-z0-9-]+\.workers\.dev#<subdomain>.workers.dev#g'; }
  ```

  Keep a stage's URL in `$SCRATCH/<stage>.url` (mode 600), never echoed. `$SCRATCH` is the
  session's scratchpad.

## File map

| File | Change |
|---|---|
| `crates/gesta-cloudflare/src/config.rs` | `GESTA_ROW_LOG` → `Config::row_log`, and its row in the table |
| `crates/gesta-cloudflare/src/rows.rs` | **new**: `RowCount`, `On`, `row_line` |
| `crates/gesta-cloudflare/src/sql.rs` | `DoSql::counted` adds every statement's rows to the host's count |
| `crates/gesta-cloudflare/src/host.rs`, `host/watch.rs` | the count, alarms, and one line per call |
| `crates/gesta-cloudflare/src/lib.rs` | `mod rows;` |
| `crates/gesta-state-worker/src/{sql.rs,lib.rs}`, `Cargo.toml` | the same count and line |
| `examples/bank/bank-infra/recorder/index.js` | the recorder counts its rows and logs the same line |
| `crates/gesta-iac-cloudflare/src/rows.rs` | **new**: `Tally`, `RowsFile`, `pipe` |
| `crates/gesta-iac-cloudflare/src/dev.rs` | wrangler through `pipe`, the var, colour, Ctrl-C, exit status, usage text |
| `crates/gesta-iac-cloudflare/Cargo.toml` | tokio's `signal` feature |
| `crates/gesta-iac-cloudflare/src/api.rs` | `Body::GraphQl`, `Request::graphql`, the GraphQL URL and body |
| `crates/gesta-iac-cloudflare/src/usage.rs` | **new**: the `usage` command, `read_usage` |
| `crates/gesta-iac-cloudflare/src/admin.rs` | `read_state` becomes `pub(crate)` |
| `crates/gesta-iac-cloudflare/src/lib.rs` | `mod rows; mod usage;`, exports |
| `crates/gesta-iac-cloudflare/tests/live.rs` | the class test's recording transport; four new live tests |
| `examples/bank/bank-infra/src/main.rs` | `BANK_ROW_LOG` on the bank and the recorder |
| `examples/bank/bank-e2e/tests/watch.rs` | `watches_resume_across_a_redeploy` |
| `website/snippets/src/lib.rs`, `reference/cli.mdx` | the `usage` region |
| `website/src/content/docs/…` | local-dev, the free-plan guide, limits, configuration (generated) |
| `docs/milestones/m16-real-account.md` | **new**: the record |
| `docs/PLAN.md`, the M8, M9, M14, M15, M17 and M18 records, `README.md` | closing |

---

## Phase A: measuring and observing

### Task 1: `GESTA_ROW_LOG` in `Config`

**Files:**
- Modify: `crates/gesta-cloudflare/src/config.rs`

- [ ] **Step 1: Write the failing test** at the end of `mod tests`:

```rust
    #[test]
    fn the_row_log_is_off_unless_a_var_turns_it_on() {
        let cases = [
            ("1", true),
            ("yes", true),
            (" true ", true),
            ("", false),
            (" ", false),
            ("0", false),
            ("false", false),
            ("FALSE", false),
        ];
        for (value, on) in cases {
            let config = Config::from_vars(|name| (name == "GESTA_ROW_LOG").then(|| value.into()));
            assert_eq!(config.row_log, on, "{value:?}");
        }
        assert!(!Config::default().row_log);
    }
```

- [ ] **Step 2: See it fail.**
  Run `cargo test -p gesta-cloudflare the_row_log`. Expected: it does not compile (`no field
  row_log`).

- [ ] **Step 3: Implement.**
  - Add the table row after `GESTA_FAULT_TARGETS`:
    ```rust
    /// | `GESTA_ROW_LOG` | (off) | log one line per object call that wrote rows (`{"gesta":"rows",…}`), for measuring a run; any value but empty, `0` or `false` turns it on. `dev` turns it on |
    ```
  - Add the field `/// Log one line per object call that wrote rows ([`GESTA_ROW_LOG`]). pub row_log: bool,`.
  - Default it to `row_log: false`.
  - In `from_vars`, set:
    ```rust
    row_log: read("GESTA_ROW_LOG").is_some_and(|value| {
        let value = value.trim();
        !value.is_empty() && value != "0" && !value.eq_ignore_ascii_case("false")
    }),
    ```

- [ ] **Step 4: See it pass.**
  Run `cargo test -p gesta-cloudflare config`. Expected: 3 passed.

### Task 2: the line format

**Files:**
- Create: `crates/gesta-cloudflare/src/rows.rs`
- Modify: `crates/gesta-cloudflare/src/lib.rs` (add `mod rows;` between `mod router;` and `mod secrets;`)

- [ ] **Step 1: Write the module with its tests.** Write the tests first, and stub `row_line`
  as `None` so they fail:

```rust
//! The row log (`GESTA_ROW_LOG`): what each call into an object wrote, one line per call, for
//! measuring a run. Every [`crate::DoSql`] the host builds adds its statements' rows to a
//! [`RowCount`], and every `setAlarm` adds one alarm. At the end of each call the host takes the
//! count and logs [`row_line`]. Totals are exact. Attribution to an entry point is approximate
//! when calls interleave across awaits.

use std::cell::Cell;

use serde::Serialize;

/// Rows written and alarms set since the count was last taken.
#[derive(Debug, Default)]
pub(crate) struct RowCount {
    rows: Cell<u64>,
    alarms: Cell<u64>,
}

impl RowCount {
    pub(crate) fn add_rows(&self, rows: u64) {
        self.rows.set(self.rows.get().saturating_add(rows));
    }

    pub(crate) fn add_alarm(&self) {
        self.alarms.set(self.alarms.get().saturating_add(1));
    }

    /// The rows and alarms so far, reset to zero.
    pub(crate) fn take(&self) -> (u64, u64) {
        (self.rows.replace(0), self.alarms.replace(0))
    }
}

/// The entry point a call came through.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum On {
    Fetch,
    Alarm,
    Socket,
}

/// Field order is the line's: `gesta` first, which `dev` looks for.
#[derive(Serialize)]
struct RowLine<'a> {
    gesta: &'static str,
    object: &'a str,
    on: On,
    rows: u64,
    alarms: u64,
    fresh: bool,
}

/// The line a call logs: `None` when it wrote no rows, set no alarm and was not the instance's
/// first.
pub(crate) fn row_line(object: &str, on: On, (rows, alarms): (u64, u64), fresh: bool) -> Option<String> {
    if rows == 0 && alarms == 0 && !fresh {
        return None;
    }
    serde_json::to_string(&RowLine { gesta: "rows", object, on, rows, alarms, fresh }).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_call_that_wrote_logs_one_json_line() {
        let line = row_line("Bank.view:Balances/a-1", On::Alarm, (14, 1), false);
        let expected = r#"{"gesta":"rows","object":"Bank.view:Balances/a-1","on":"alarm","rows":14,"alarms":1,"fresh":false}"#;
        assert_eq!(line.as_deref(), Some(expected));
    }

    #[test]
    fn a_quiet_call_logs_nothing_unless_it_is_the_instances_first() {
        assert_eq!(row_line("Bank.agg:Account/a", On::Fetch, (0, 0), false), None);
        let first = row_line("Bank.agg:Account/a", On::Socket, (0, 0), true).unwrap();
        assert!(first.ends_with(r#""on":"socket","rows":0,"alarms":0,"fresh":true}"#), "{first}");
    }

    #[test]
    fn a_name_is_escaped() {
        let line = row_line("Bank.agg:Account/a\"b", On::Fetch, (1, 0), false).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(parsed["object"], "Bank.agg:Account/a\"b");
    }

    #[test]
    fn taking_the_count_resets_it() {
        let count = RowCount::default();
        count.add_rows(3);
        count.add_rows(4);
        count.add_alarm();
        assert_eq!(count.take(), (7, 1));
        assert_eq!(count.take(), (0, 0));
    }
}
```

- [ ] **Step 2: See the stubbed version fail, then restore the body above and see it pass.**
  Run `cargo test -p gesta-cloudflare rows`. Expected: 4 passed. `RowCount` and `On` are unused
  outside tests until Task 3, so a warning is expected and clears then.

### Task 3: the host's count and its line

**Files:**
- Modify: `crates/gesta-cloudflare/src/sql.rs`
- Modify: `crates/gesta-cloudflare/src/host.rs`
- Modify: `crates/gesta-cloudflare/src/host/watch.rs`

The host runs only on wasm, so this task is checked by wasm clippy here and under
`wrangler dev` in Task 14. The line's format is tested in Task 2.

- [ ] **Step 1: `DoSql` adds its rows to an optional count.** In `sql.rs`:

```rust
use crate::rows::RowCount;

/// [`SqlConn`] over a Durable Object's SQLite storage (`ctx.storage.sql`).
pub struct DoSql {
    sql: SqlStorage,
    written: Rc<Cell<u64>>,
    /// The host's count for the row log, when the host built it.
    count: Option<Rc<RowCount>>,
}

impl DoSql {
    pub fn new(sql: SqlStorage) -> Self {
        Self { sql, written: Rc::default(), count: None }
    }

    /// Like [`DoSql::new`], adding each statement's rows to `count` as well.
    pub(crate) fn counted(sql: SqlStorage, count: Rc<RowCount>) -> Self {
        Self { sql, written: Rc::default(), count: Some(count) }
    }
```

  In `query`, after `self.written.set(…)`:

```rust
        if let Some(count) = &self.count {
            count.add_rows(written);
        }
```

- [ ] **Step 2: The host's fields.** In `host.rs`:
  - Import `rows::{On, RowCount, row_line}` in the `crate::{…}` list, and `console_log` in the
    `worker::{…}` list.
  - Add to `Host`:
    ```rust
    /// Rows and alarms since the last call ended, for the row log ([`crate::rows`]).
    rows: Rc<RowCount>,
    /// True until the instance's first call ends.
    fresh: Cell<bool>,
    ```
  - Initialise them in `new`: `rows: Rc::default(), fresh: Cell::new(true)`.
  - Add to the unwind-safety comment: `- \`rows\` and \`fresh\` only count: a panic misattributes
    at most one call's rows.`

- [ ] **Step 3: Every connection the host builds counts.** Add beside `raw_storage`:

```rust
    /// A connection to the object's database whose statements count toward the row log.
    fn sql(&self) -> DoSql {
        DoSql::counted(self.state.storage().sql(), self.rows.clone())
    }
```

  Replace each of the three `DoSql::new(self.state.storage().sql())` with `self.sql()`: in
  `transact`, in its refold schedule, and in `object_if_any`. Check with
  `grep -n "DoSql::new" crates/gesta-cloudflare/src/host.rs`, which must print nothing.

- [ ] **Step 4: Every alarm the host sets counts.** Make these three changes:
  - in `transact`'s `map`, `if let Some(at) = alarm { self.rows.add_alarm(); self.armed.set(Some(Some(at))); }`;
  - in the refold schedule, `Ok((_, Some(at))) => { self.rows.add_alarm(); self.armed.set(Some(Some(at))) }`;
  - in `alarm`'s re-arm, `Ok(()) => { self.rows.add_alarm(); self.armed.set(Some(Some(at))) }`.

  An alarm set inside a transaction that rolls back is not counted: `transaction` returns `Err`
  and the alarm is gone with it.

- [ ] **Step 5: One line per call.** Add beside `label`:

```rust
    /// The object's name for the row log: its id's name, else, for an instance reached by id,
    /// the name its database holds once loaded.
    fn row_name(&self) -> String {
        match self.object.borrow().as_ref() {
            Some(object) => object.name().to_owned(),
            None => self.label(),
        }
    }

    /// Take what this call wrote and, with `GESTA_ROW_LOG` on, log it.
    fn log_rows(&self, on: On) {
        let counted = self.rows.take();
        let fresh = self.fresh.replace(false);
        if self.config.row_log
            && let Some(line) = row_line(&self.row_name(), on, counted, fresh)
        {
            console_log!("{line}");
        }
    }
```

  Wrap `fetch`:

```rust
    pub async fn fetch(&self, mut req: Request) -> worker::Result<Response> {
        let response = match self.dispatch(&mut req).await {
            Ok(response) => Ok(response),
            Err(failure) => failure.respond(),
        };
        self.log_rows(On::Fetch);
        response
    }
```

  Rename the body of `alarm` to `async fn drain_alarm(&self) -> worker::Result<Response>`, keeping
  its doc comment, and add:

```rust
    /// Drain the outbox ([`Host::drain_alarm`]), then log what the alarm wrote.
    pub async fn alarm(&self) -> worker::Result<Response> {
        let response = self.drain_alarm().await;
        self.log_rows(On::Alarm);
        response
    }
```

- [ ] **Step 6: The socket handlers log too.** In `host/watch.rs`, import
  `crate::rows::On`.
  - In `websocket_message`, bind the `match` to `let answered = match message { … };`, then
    `self.log_rows(On::Socket); answered`.
  - In `websocket_close` and `websocket_error`, call `self.log_rows(On::Socket);` before `Ok(())`.

- [ ] **Step 7: Build for wasm.**
  Run:
  ```bash
  cargo clippy -p gesta-cloudflare -p bank-worker -p gesta-conformance-worker --target wasm32-unknown-unknown --all-targets -- -D warnings
  ```
  Expected: no warnings. Then run `cargo test -p gesta-cloudflare`. Expected: every test
  passes.

### Task 4: the state Worker's count

**Files:**
- Modify: `crates/gesta-state-worker/Cargo.toml` (add `serde_json = { workspace = true }`)
- Modify: `crates/gesta-state-worker/src/sql.rs`
- Modify: `crates/gesta-state-worker/src/lib.rs`

- [ ] **Step 1: Write the failing test** at the end of `lib.rs`:

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_that_wrote_logs_the_hosts_line() {
        assert_eq!(
            row_line("bank/m16st", 6, false).as_deref(),
            Some(r#"{"gesta":"rows","object":"bank/m16st","on":"fetch","rows":6,"alarms":0,"fresh":false}"#)
        );
        assert_eq!(row_line("index", 0, false), None);
        assert!(row_line("index", 0, true).is_some());
    }

    #[test]
    fn the_row_log_var_is_read_as_the_hosts() {
        for (value, on) in [("1", true), ("0", false), ("false", false), ("", false)] {
            assert_eq!(row_log_on(Some(value)), on, "{value:?}");
        }
        assert!(!row_log_on(None));
    }
}
```

- [ ] **Step 2: See it fail.**
  Run `cargo test -p gesta-state-worker`. Expected: it does not compile.

- [ ] **Step 3: Implement.**
  - In `sql.rs`, give `DoSql` the same `written: Rc<Cell<u64>>` as the host's: sum
    `cursor.rows_written()` after reading the rows, and add `pub(crate) fn written(&self) ->
    Rc<Cell<u64>>`.
  - In `lib.rs`:

```rust
/// Logs one line per object request that wrote rows, as the domain host does (`GESTA_ROW_LOG`).
pub const ROW_LOG_VAR: &str = "GESTA_ROW_LOG";

fn row_log_on(value: Option<&str>) -> bool {
    value.map(str::trim).is_some_and(|v| !v.is_empty() && v != "0" && !v.eq_ignore_ascii_case("false"))
}

/// The domain host's row line (`gesta-cloudflare`'s `rows.rs`), for one request.
fn row_line(object: &str, rows: u64, fresh: bool) -> Option<String> {
    if rows == 0 && !fresh {
        return None;
    }
    let object = serde_json::to_string(object).ok()?;
    Some(format!(
        r#"{{"gesta":"rows","object":{object},"on":"fetch","rows":{rows},"alarms":0,"fresh":{fresh}}}"#
    ))
}
```

  - Give `StateStage` and `StateIndex` a `fresh: Cell<bool>`, set to `true` in `new`.
  - Pass `transact` the object's name, its `fresh: &Cell<bool>` and a `log: bool`, read once per
    request with `row_log_on(env.var(ROW_LOG_VAR).ok().map(|v| v.to_string()).as_deref())`.
    - In `transact`, keep `let written = db.written();` before moving `db`.
    - After the transaction:

    ```rust
    let fresh = fresh.replace(false);
    if log && let Some(line) = row_line(name, written.get(), fresh) {
        worker::console_log!("{line}");
    }
    ```
  - The name is `self.state.id().name()`, else `"index"` for the index and `"stage"` for a stage.
  - Mention the var in the crate docs' list of vars.

- [ ] **Step 4: See it pass, then build for wasm.**
  Run `cargo test -p gesta-state-worker`. Expected: 2 passed. Then run
  `cargo clippy -p gesta-state -p gesta-state-worker --target wasm32-unknown-unknown --all-targets -- -D warnings`.
  Expected: no warnings.

### Task 5: the recorder's count

**Files:**
- Modify: `examples/bank/bank-infra/recorder/index.js`

The recorder is a JavaScript Durable Object that every bank stage deploys, and `Feed` writes to
it. Its rows count toward the day's quota, so it logs the same line.

- [ ] **Step 1: Count through one `exec`.**
  - Change the constructor to `constructor(state, env)`.
  - Add `this.log = !["", "0", "false"].includes(String(env.GESTA_ROW_LOG ?? "").trim().toLowerCase()); this.written = 0; this.fresh = true;`.
  - Run its three `CREATE TABLE`s through `this.exec`.
  - Add:

```js
  // Runs a statement and counts the rows it wrote, for the row log.
  exec(query, ...params) {
    const cursor = this.sql.exec(query, ...params);
    const rows = cursor.toArray();
    this.written += cursor.rowsWritten;
    return rows;
  }

  // One line per request that wrote rows (or the instance's first), as gesta's objects log.
  logRows() {
    const [rows, fresh] = [this.written, this.fresh];
    [this.written, this.fresh] = [0, false];
    if (this.log && (rows > 0 || fresh)) {
      console.log(JSON.stringify({ gesta: "rows", object: "recorder", on: "fetch", rows, alarms: 0, fresh }));
    }
  }
```

- [ ] **Step 2: Route every statement through it.**
  - Rename `fetch(request)` to `route(request)`.
  - Add `async fetch(request) { try { return await this.route(request); } finally { this.logRows(); } }`.
  - Replace every `this.sql.exec(…)` with `this.exec(…)`.
  - Drop each `.toArray()` after such a call. Replace `.one().n` with `[0].n`.
  - Add a line to the header comment: `With GESTA_ROW_LOG on, it logs the rows each request wrote.`

- [ ] **Step 3: Check it.**
  Run `node --check examples/bank/bank-infra/recorder/index.js`. Expected: no output. The recorder
  runs under `dev` in Task 14.

### Task 6: the tally

**Files:**
- Create: `crates/gesta-iac-cloudflare/src/rows.rs`
- Modify: `crates/gesta-iac-cloudflare/src/lib.rs` (`mod rows;` and `pub use rows::{Counts, ROWS_FILE, Tally};`)

- [ ] **Step 1: Write the failing tests** (module `tests` at the end of `rows.rs`; stub the
  functions with `todo!()` until they fail as expected):

```rust
#[cfg(test)]
mod tests {
    use super::*;

    const LINE: &str = r#"{"gesta":"rows","object":"Bank.view:Balances/a-1","on":"alarm","rows":14,"alarms":1,"fresh":false}"#;

    #[test]
    fn rows_lines_are_found_with_or_without_a_prefix() {
        let mut tally = Tally::default();
        assert!(tally.add_line(LINE));
        assert!(tally.add_line(&format!("[wrangler:info] {LINE}")));
        assert!(tally.add_line(&format!("\u{1b}[2m{LINE}\u{1b}[0m")));
        assert_eq!((tally.rows, tally.alarms, tally.calls, tally.fresh), (42, 3, 3, 0));
    }

    #[test]
    fn other_and_malformed_lines_are_not_counted() {
        let mut tally = Tally::default();
        assert!(!tally.add_line("GET /read 200 OK (12ms)"));
        assert!(!tally.add_line(r#"{"gesta":"rows","object":"Bank.agg:Account/a","#));
        assert!(!tally.add_line(r#"{"gesta":"rows","object":"x","on":"fetch","rows":-1,"alarms":0,"fresh":false}"#));
        assert_eq!(tally, Tally::default());
    }

    #[test]
    fn lines_group_by_kind_and_name_then_entry_point() {
        let mut tally = Tally::default();
        for (object, on, rows) in [
            ("Bank.agg:Account/a-1", "fetch", 10),
            ("Bank.agg:Account/a-2", "fetch", 5),
            ("Bank.agg:Account/a-1", "alarm", 7),
            ("recorder", "fetch", 2),
        ] {
            let line = format!(r#"{{"gesta":"rows","object":"{object}","on":"{on}","rows":{rows},"alarms":0,"fresh":true}}"#);
            assert!(tally.add_line(&line));
        }
        assert_eq!(tally.by["agg:Account"]["fetch"], Counts { rows: 15, alarms: 0, calls: 2 });
        assert_eq!(tally.by["agg:Account"]["alarm"], Counts { rows: 7, alarms: 0, calls: 1 });
        assert_eq!(tally.by["recorder"]["fetch"].rows, 2);
        assert_eq!(tally.fresh, 4);
    }

    #[test]
    fn a_name_groups_by_what_lies_between_the_model_and_its_key() {
        assert_eq!(group("Bank.view:Balances/a-1"), "view:Balances");
        assert_eq!(group("Bank.run:rewrite/SealNotes.default"), "run:rewrite");
        assert_eq!(group("Bank.key:s/alice"), "key:s");
        assert_eq!(group("recorder"), "recorder");
        assert_eq!(group("bank/m16st"), "bank");
    }

    #[test]
    fn the_table_puts_the_largest_group_first() {
        let mut tally = Tally::default();
        for (object, rows) in [("Bank.agg:Account/a", 5), ("Bank.view:Balances/b", 900)] {
            let line = format!(r#"{{"gesta":"rows","object":"{object}","on":"fetch","rows":{rows},"alarms":0,"fresh":false}}"#);
            tally.add_line(&line);
        }
        let table = tally.table();
        let (views, accounts) = (table.find("view:Balances").unwrap(), table.find("agg:Account").unwrap());
        assert!(views < accounts, "{table}");
        assert!(table.contains("905 rows"), "{table}");
    }

    #[test]
    fn thousands_are_separated() {
        assert_eq!(thousands(0), "0");
        assert_eq!(thousands(999), "999");
        assert_eq!(thousands(1_000), "1,000");
        assert_eq!(thousands(4_765_433), "4,765,433");
    }

    #[test]
    fn the_file_is_written_only_when_a_line_was_counted() {
        let dir = std::env::temp_dir().join(format!("gesta-rows-{}", std::process::id()));
        let mut file = RowsFile::create(&dir).unwrap();
        let read = || serde_json::from_str::<Tally>(&std::fs::read_to_string(dir.join(ROWS_FILE)).unwrap()).unwrap();
        assert_eq!(read(), Tally::default());
        assert!(!file.flush().unwrap());
        file.add_line("nothing here");
        assert!(!file.flush().unwrap());
        file.add_line(LINE);
        assert!(file.flush().unwrap());
        assert_eq!(read().rows, 14);
        assert!(!file.flush().unwrap());
        // A new start resets the file.
        RowsFile::create(&dir).unwrap();
        assert_eq!(read(), Tally::default());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
```

- [ ] **Step 2: See them fail.**
  Run `cargo test -p gesta-iac-cloudflare rows::`. Expected: they panic at `todo!()`.

- [ ] **Step 3: Implement** the top of `rows.rs`:

```rust
//! The row log's tally. With `GESTA_ROW_LOG` on, every call into a Durable Object that writes
//! rows logs a line, `{"gesta":"rows","object":…,"on":…,"rows":…,"alarms":…,"fresh":…}`. `dev`
//! turns the var on, relays wrangler's output through [`pipe`], and keeps the lines' totals in
//! `rows.json` beside the rendered config.

use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// The var that turns the row log on.
pub const ROW_LOG_VAR: &str = "GESTA_ROW_LOG";
/// Where a rows line starts within a line of output.
const MARKER: &str = r#"{"gesta":"rows""#;
/// The file `dev` keeps the totals in, in the Worker's dev directory.
pub const ROWS_FILE: &str = "rows.json";
/// How often `rows.json` is written while lines arrive.
const WRITE_EVERY: Duration = Duration::from_secs(1);
/// The longest line kept for counting; a longer one still passes through.
const MAX_LINE: usize = 64 * 1024;

#[derive(Deserialize)]
struct Line {
    object: String,
    on: String,
    rows: u64,
    alarms: u64,
    fresh: bool,
}

/// Rows, alarms and calls of one group and entry point.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    pub rows: u64,
    pub alarms: u64,
    pub calls: u64,
}

impl Counts {
    /// What the log says Cloudflare bills: the rows, and one per alarm set.
    pub fn billed(&self) -> u64 {
        self.rows.saturating_add(self.alarms)
    }
}

/// The totals of the rows lines seen so far.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tally {
    pub rows: u64,
    pub alarms: u64,
    pub calls: u64,
    /// Calls that were their instance's first: each one a new instance, after a deploy, an
    /// eviction or hibernation.
    pub fresh: u64,
    /// By [`group`], then by entry point (`fetch`, `alarm`, `socket`).
    pub by: BTreeMap<String, BTreeMap<String, Counts>>,
}

impl Tally {
    /// Count the rows line in `text`, if it holds one; whether it did.
    pub fn add_line(&mut self, text: &str) -> bool {
        let Some(at) = text.find(MARKER) else { return false };
        let rest = text.get(at..).unwrap_or_default();
        let mut values = serde_json::Deserializer::from_str(rest).into_iter::<Line>();
        let Some(Ok(line)) = values.next() else { return false };
        self.rows = self.rows.saturating_add(line.rows);
        self.alarms = self.alarms.saturating_add(line.alarms);
        self.calls = self.calls.saturating_add(1);
        self.fresh = self.fresh.saturating_add(u64::from(line.fresh));
        let counts = self.by.entry(group(&line.object).to_owned()).or_default();
        let counts = counts.entry(line.on).or_default();
        counts.rows = counts.rows.saturating_add(line.rows);
        counts.alarms = counts.alarms.saturating_add(line.alarms);
        counts.calls = counts.calls.saturating_add(1);
        true
    }

    /// The totals as a table: the largest group first, then its largest entry point.
    pub fn table(&self) -> String {
        let billed = |ons: &BTreeMap<String, Counts>| ons.values().map(Counts::billed).sum::<u64>();
        let mut groups: Vec<_> = self.by.iter().collect();
        groups.sort_by(|a, b| billed(b.1).cmp(&billed(a.1)).then(a.0.cmp(b.0)));
        let mut out = format!(
            "Rows written: {} rows and {} alarms ({} billed), over {} calls ({} an instance's first).\n\n",
            thousands(self.rows),
            thousands(self.alarms),
            thousands(self.rows.saturating_add(self.alarms)),
            thousands(self.calls),
            thousands(self.fresh),
        );
        out.push_str(&format!("{:<28} {:<6} {:>12} {:>8} {:>10}\n", "group", "on", "rows", "alarms", "calls"));
        for (group, ons) in groups {
            let mut ons: Vec<_> = ons.iter().collect();
            ons.sort_by(|a, b| b.1.billed().cmp(&a.1.billed()).then(a.0.cmp(b.0)));
            for (on, counts) in ons {
                out.push_str(&format!(
                    "{group:<28} {on:<6} {:>12} {:>8} {:>10}\n",
                    thousands(counts.rows),
                    thousands(counts.alarms),
                    thousands(counts.calls),
                ));
            }
        }
        out
    }
}

/// The group an object counts under: its kind and type, between the model's `.` and the first
/// `/` (`Bank.view:Balances/a-1` is `view:Balances`). A name of another shape (`recorder`, a
/// state Worker's `bank/m16st`) is its own group, up to its first `/`.
pub fn group(object: &str) -> &str {
    let head = object.split('/').next().unwrap_or(object);
    match head.split_once('.') {
        Some((_, kind)) if kind.contains(':') => kind,
        _ => head,
    }
}

/// `n` with a comma between each group of three digits.
pub(crate) fn thousands(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// The tally and the file it is kept in.
pub struct RowsFile {
    path: PathBuf,
    tally: Tally,
    dirty: bool,
}

impl RowsFile {
    /// Start `dir`'s `rows.json` afresh, with nothing counted.
    pub fn create(dir: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let file = Self { path: dir.join(ROWS_FILE), tally: Tally::default(), dirty: false };
        file.write()?;
        Ok(file)
    }

    pub fn add_line(&mut self, text: &str) {
        if self.tally.add_line(text) {
            self.dirty = true;
        }
    }

    /// Write the file if a line was counted since it was last written; whether it wrote.
    pub fn flush(&mut self) -> std::io::Result<bool> {
        if !self.dirty {
            return Ok(false);
        }
        self.write()?;
        self.dirty = false;
        Ok(true)
    }

    pub fn tally(&self) -> &Tally {
        &self.tally
    }

    /// Through a temporary file and a rename, so a reader never sees half of it.
    fn write(&self) -> std::io::Result<()> {
        let text = serde_json::to_string_pretty(&self.tally).map_err(std::io::Error::other)?;
        let temporary = self.path.with_extension("json.tmp");
        std::fs::write(&temporary, text + "\n")?;
        std::fs::rename(&temporary, &self.path)
    }
}
```

- [ ] **Step 4: See them pass.**
  Run `cargo test -p gesta-iac-cloudflare rows::`. Expected: 7 passed.

### Task 7: `dev` relays wrangler and keeps the tally

**Files:**
- Modify: `crates/gesta-iac-cloudflare/src/rows.rs` (add `pipe`)
- Modify: `crates/gesta-iac-cloudflare/src/dev.rs`
- Modify: `crates/gesta-iac-cloudflare/Cargo.toml` (tokio features `["time", "rt", "signal"]`)

- [ ] **Step 1: Write the failing test** (unix only; in `rows.rs`'s tests):

```rust
    /// A writer tests can read back.
    #[derive(Clone, Default)]
    struct Shared(Arc<Mutex<Vec<u8>>>);

    impl Write for Shared {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Shared {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    #[cfg(unix)]
    #[test]
    fn output_passes_through_unchanged_and_the_status_is_the_commands() {
        let dir = std::env::temp_dir().join(format!("gesta-pipe-{}", std::process::id()));
        let script = format!(
            "printf 'ready\\n'; printf '[wrangler:info] %s\\n' '{LINE}'; printf 'oops\\n' >&2; printf 'no newline'; exit 3"
        );
        let mut command = Command::new("sh");
        command.args(["-c", &script]);
        let (out, err) = (Shared::default(), Shared::default());
        let (status, tally) = pipe(command, &dir, out.clone(), err.clone()).unwrap();
        assert_eq!(status.code(), Some(3));
        assert_eq!(out.text(), format!("ready\n[wrangler:info] {LINE}\nno newline"));
        assert_eq!(err.text(), "oops\n");
        assert_eq!((tally.rows, tally.alarms, tally.calls), (14, 1, 1));
        let file: Tally = serde_json::from_str(&std::fs::read_to_string(dir.join(ROWS_FILE)).unwrap()).unwrap();
        assert_eq!(file, tally);
        std::fs::remove_dir_all(&dir).unwrap();
    }
```

- [ ] **Step 2: See it fail.**
  Run `cargo test -p gesta-iac-cloudflare output_passes_through`. Expected: it does not compile
  (`pipe` missing).

- [ ] **Step 3: Implement `pipe`:**

```rust
/// Run `command` with stdin inherited. Relay its stdout to `out` and its stderr to `err` as they
/// arrive, unchanged, and count the rows lines among them into `dir`'s `rows.json`. The file is
/// written each [`WRITE_EVERY`] while lines arrive, and once more when the command exits.
pub(crate) fn pipe(
    mut command: Command,
    dir: &Path,
    out: impl Write + Send + 'static,
    err: impl Write + Send + 'static,
) -> std::io::Result<(ExitStatus, Tally)> {
    let file = Arc::new(Mutex::new(RowsFile::create(dir)?));
    let mut child =
        command.stdin(Stdio::inherit()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
    let relays: Vec<JoinHandle<()>> = [
        child.stdout.take().map(|from| relay(from, out, file.clone())),
        child.stderr.take().map(|from| relay(from, err, file.clone())),
    ]
    .into_iter()
    .flatten()
    .collect();
    let (stop, stopped) = mpsc::channel::<()>();
    let ticker = {
        let file = file.clone();
        thread::spawn(move || {
            while let Err(mpsc::RecvTimeoutError::Timeout) = stopped.recv_timeout(WRITE_EVERY) {
                // A failed write is tried again at the next tick and at the end.
                let _ = lock(&file).flush();
            }
        })
    };
    let status = child.wait();
    for relay in relays {
        let _ = relay.join();
    }
    drop(stop);
    let _ = ticker.join();
    let status = status?;
    let mut file = lock(&file);
    file.flush()?;
    Ok((status, file.tally().clone()))
}

fn lock(file: &Mutex<RowsFile>) -> MutexGuard<'_, RowsFile> {
    file.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Copy `from` to `to` as it arrives, counting each whole line.
fn relay(
    mut from: impl Read + Send + 'static,
    mut to: impl Write + Send + 'static,
    file: Arc<Mutex<RowsFile>>,
) -> JoinHandle<()> {
    thread::spawn(move || {
        let (mut buffer, mut line) = ([0u8; 8192], Vec::new());
        let count = |line: &[u8]| {
            if !line.is_empty() {
                lock(&file).add_line(&String::from_utf8_lossy(line));
            }
        };
        loop {
            let read = match from.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => read,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(_) => break,
            };
            let chunk = buffer.get(..read).unwrap_or_default();
            // Passed on at once, so prompts and partial lines show as they come.
            let _ = to.write_all(chunk).and_then(|()| to.flush());
            for &byte in chunk {
                if byte == b'\n' {
                    count(&line);
                    line.clear();
                } else if line.len() < MAX_LINE {
                    line.push(byte);
                }
            }
        }
        count(&line);
    })
}
```

- [ ] **Step 4: Use it in `dev`.** Replace the final `wrangler(&["dev", …]).status()` in
  `dev.rs`'s `dev` with:

```rust
    let mut command = wrangler(&["dev", "--port", &args.port]);
    command.args(wrangler_dev_args(&args.wrangler)).envs(connections);
    // Piped, wrangler sees no terminal: tell it whether to colour, as we would.
    let lookup = |name: &str| std::env::var(name).ok();
    let colour = args.color.enabled(&lookup, std::io::stdout().is_terminal());
    let choice = if colour { ColorChoice::Always } else { ColorChoice::Never };
    command.envs(choice.child_env().iter().copied());
    // Ctrl-C reaches wrangler as well as this process: wrangler stops, and dev reports after it.
    // Without a signal driver, Ctrl-C ends dev at once; rows.json is then at most a second old.
    #[cfg(unix)]
    let _interrupts =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).ok();
    #[cfg(windows)]
    let _interrupts = tokio::signal::windows::ctrl_c().ok();
    let (status, tally) = crate::rows::pipe(command, &dir, std::io::stdout(), std::io::stderr())
        .map_err(|e| format!("cannot run npx: {e}"))?;
    if tally.calls > 0 {
        println!("\n{}\nTotals in {}", tally.table(), dir.join(ROWS_FILE).display());
    }
    Ok(status.code().and_then(|code| u8::try_from(code).ok()).map_or(ExitCode::FAILURE, ExitCode::from))
```

  Import `crate::rows::{ROW_LOG_VAR, ROWS_FILE}` and `gesta_iac::style::ColorChoice`, if it is
  not imported already.

- [ ] **Step 5: Test the var.** Step 4's `wrangler_dev_args` puts the row log var before the
  user's own arguments, so a `--var GESTA_ROW_LOG:0` of theirs wins. The `wrangler` closure
  already places `dev --port P --config … --persist-to …` first. Add it to `dev.rs`:

```rust
/// What `dev` adds to `wrangler dev`'s arguments: the row log on, then the user's own, which win.
fn wrangler_dev_args(user: &[String]) -> Vec<String> {
    let mut args = vec!["--var".to_owned(), format!("{ROW_LOG_VAR}:1")];
    args.extend(user.iter().cloned());
    args
}
```

  Then add to `dev.rs`'s tests:

```rust
    #[test]
    fn wrangler_gets_the_row_log_before_the_users_own_args() {
        let user = vec!["--var".to_string(), "GESTA_FAULT_DELIVER:0.3".to_string()];
        assert_eq!(
            wrangler_dev_args(&user),
            ["--var", "GESTA_ROW_LOG:1", "--var", "GESTA_FAULT_DELIVER:0.3"]
        );
    }
```

  Check by hand, in Task 14, that wrangler takes the last of two `--var`s of one name. If it
  takes the first, the record says so, and the guide tells users to turn the log off through
  their own `--var`.

- [ ] **Step 6: Document it in `USAGE`.** Add this paragraph before the `--color` sentence:

```text
wrangler runs with GESTA_ROW_LOG on: each Durable Object call that writes rows logs a line, and
dev keeps their totals in rows.json beside the rendered config, by object type and entry point,
written each second while lines arrive. Ctrl-C stops wrangler, then dev prints the totals and
exits with wrangler's status.
```

- [ ] **Step 7: See it pass.**
  Run `cargo test -p gesta-iac-cloudflare` and `cargo clippy -p gesta-iac-cloudflare --all-targets -- -D warnings`.
  Expected: all pass, no warnings. The usage text's generated copy is refreshed in Task 13.

### Task 8: GraphQL through the API client

**Files:**
- Modify: `crates/gesta-iac-cloudflare/src/api.rs`

- [ ] **Step 1: Write the failing tests** in `api.rs`'s tests:

```rust
    #[test]
    fn a_graphql_query_goes_to_the_analytics_endpoint_with_the_accounts_tag() {
        let http = Http::new(Some("t".into()), Some("acct".into()));
        let query = Request::graphql("query ($accountTag: string!) { viewer { __typename } }", json!({ "date": "2026-12-19" }));
        assert_eq!(query.path, "/graphql");
        assert_eq!(http.url("acct", &query), format!("{API_BASE}/graphql"));
        assert_eq!(http.url("acct", &Request::get("/queues")), format!("{API_BASE}/accounts/acct/queues"));
        let Body::GraphQl { query: text, variables } = &query.body else { panic!("{query:?}") };
        let body = graphql_body(text, variables, "acct");
        assert_eq!(body["variables"], json!({ "date": "2026-12-19", "accountTag": "acct" }));
        assert_eq!(body["query"], json!(text));
    }

    #[test]
    fn a_query_that_names_no_account_gets_no_tag() {
        let body = graphql_body("{ __schema { types { name } } }", &json!({}), "acct");
        assert_eq!(body["variables"], json!({}));
    }
```

- [ ] **Step 2: See them fail.**
  Run `cargo test -p gesta-iac-cloudflare graphql`. Expected: it does not compile.

- [ ] **Step 3: Implement.**
  - Add `Body::GraphQl { query: String, variables: Json }`. Its doc comment:
    `/// A query to the GraphQL Analytics API. The transport adds the account's tag as \`accountTag\` when the query uses it.`
  - Add the constructor:

```rust
    /// A query to the GraphQL Analytics API (`POST /client/v4/graphql`, not account-scoped).
    /// A query that declares `$accountTag` gets the account's tag from the transport, so the
    /// account id never appears in the request, its errors or its logs.
    pub fn graphql(query: impl Into<String>, variables: Json) -> Self {
        Self::new(Method::Post, "/graphql", Body::GraphQl { query: query.into(), variables })
    }
```

  - In `Http`, add `fn url(&self, account: &str, request: &Request) -> String`. It returns
    `{base}/graphql` for `Body::GraphQl`, and the account-scoped URL otherwise. Use it in
    `exchange`.
  - Add the free function:

```rust
/// A GraphQL request body, with the account's tag added when the query declares it.
fn graphql_body(query: &str, variables: &Json, account: &str) -> Json {
    let mut variables = if variables.is_object() { variables.clone() } else { serde_json::json!({}) };
    if query.contains("$accountTag") {
        set(&mut variables, "accountTag", Json::String(account.to_owned()));
    }
    serde_json::json!({ "query": query, "variables": variables })
}
```

  - In `exchange`'s body `match`, add the `Body::GraphQl { query, variables }` arm. It sends
    `graphql_body(query, variables, account)` as JSON.
  - `Api::send` already returns a 200 body as is. GraphQL reports errors inside it, in
    `errors`, and `usage` reads them there.

- [ ] **Step 4: See them pass.**
  Run `cargo test -p gesta-iac-cloudflare`. Expected: all pass. The fake account's `_ =>` arm
  already ignores the new body.

### Task 9: read the Analytics schema (reads only; needs the user's token)

**Files:**
- Modify: `crates/gesta-iac-cloudflare/tests/live.rs`

- [ ] **Step 1: Ask the user** to add **Account Analytics: Read** to `CLOUDFLARE_API_TOKEN`.
  This test and every `usage` call need it. It writes nothing.

- [ ] **Step 2: Write the test.** It prints the fields of every analytics type for Durable
  Objects, D1 and Hyperdrive:

```rust
/// The Analytics API's types for Durable Objects, D1 and Hyperdrive, with their fields and
/// filter fields: what `usage` may query. Reads only.
#[tokio::test(flavor = "current_thread")]
#[ignore = "reads a real Cloudflare account's analytics schema"]
async fn the_analytics_schema_on_cloudflare() {
    let api = Api::from_env();
    let all = api.send(&Request::graphql("{ __schema { types { name } } }", json!({}))).await.unwrap();
    let types = all.pointer("/data/__schema/types").and_then(Json::as_array).expect("types");
    let wanted = |name: &str| {
        let name = name.to_ascii_lowercase();
        name.starts_with("account") && ["durableobjects", "d1", "hyperdrive"].iter().any(|p| name.contains(p))
    };
    let query = "query ($name: String!) { __type(name: $name) { fields { name } inputFields { name } } }";
    for name in types.iter().filter_map(|t| t["name"].as_str()).filter(|n| wanted(n)) {
        let found = api.send(&Request::graphql(query, json!({ "name": name }))).await.unwrap();
        let names = |key: &str| -> Vec<String> {
            found.pointer(&format!("/data/__type/{key}")).and_then(Json::as_array).into_iter().flatten()
                .filter_map(|f| f["name"].as_str().map(str::to_owned)).collect()
        };
        println!("{name}: {} {}", names("fields").join(" "), names("inputFields").join(" "));
    }
}
```

- [ ] **Step 3: Run it.**
  ```bash
  cargo test -p gesta-iac-cloudflare --test live the_analytics_schema -- --ignored --nocapture
  ```

- [ ] **Step 4: Record the findings in the spec's Facts list and in Task 10's `QUERY`.** Settle:
  - Which Durable Object dataset has rows written and rows read. Expected:
    `durableObjectsPeriodicGroups` with `sum { rowsWritten rowsRead }`.
  - Whether it has a `namespaceId` dimension.
  - D1's `d1AnalyticsAdaptiveGroups` `sum { rowsWritten rowsRead }`, with the `databaseId`
    dimension.
  - Whether a Hyperdrive dataset counts queries (expected: `hyperdriveQueriesAdaptiveGroups`,
    with `count` and a `configId` dimension).
  - Each one's date filter field (`date`, or `date_geq` and `date_leq`).

  Every name that differs from Task 10's code changes in `QUERY`, in `read_usage`'s pointers and
  in the test fixtures together.

### Task 10: the `usage` command

**Files:**
- Create: `crates/gesta-iac-cloudflare/src/usage.rs`
- Modify: `crates/gesta-iac-cloudflare/src/lib.rs` (`mod usage;`; `pub use usage::{Figures, Usage, read_usage, today_utc};`)
- Modify: `crates/gesta-iac-cloudflare/src/dev.rs` (`Runner::run` dispatches `usage`; the docs list it)
- Modify: `crates/gesta-iac-cloudflare/src/admin.rs` (`read_state` → `pub(crate)`)

- [ ] **Step 1: Write the failing tests** (module `tests` in `usage.rs`). A canned transport
  answers the one GraphQL request, and the namespace listing for `--stage`:

```rust
#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::future::LocalBoxFuture;
    use serde_json::json;

    use super::*;
    use crate::{Response, Retry, Transport};

    struct Canned(Json);

    impl Transport for Canned {
        fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
            let body = match request.path.as_str() {
                "/graphql" => self.0.clone(),
                "/workers/durable_objects/namespaces" => json!({ "success": true, "result": [
                    { "id": "ns-ours-0001", "script": "bank-m16w-api-x1", "class": "BankDomain" },
                    { "id": "ns-other-0002", "script": "someone-else", "class": "Thing" },
                ], "result_info": { "total_pages": 1 } }),
                other => panic!("unexpected request {other}"),
            };
            Box::pin(async move { Ok(Response { status: 200, body, retry_after: None }) })
        }
        fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    fn api(answer: Json) -> Api {
        Api::with_retry(Canned(answer), Retry::none())
    }

    fn day() -> Json {
        json!({ "data": { "viewer": { "accounts": [{
            "durableObjects": [
                { "sum": { "rowsWritten": 10_000, "rowsRead": 200_000 }, "dimensions": { "namespaceId": "ns-ours-0001" } },
                { "sum": { "rowsWritten": 2_345, "rowsRead": 34_567 }, "dimensions": { "namespaceId": "ns-other-0002" } },
            ],
            "d1": [
                { "sum": { "rowsWritten": 1_000, "rowsRead": 45_000 }, "dimensions": { "databaseId": "db-ours-0003" } },
                { "sum": { "rowsWritten": 234, "rowsRead": 678 }, "dimensions": { "databaseId": "db-other-0004" } },
            ],
            "hyperdrive": [{ "count": 321, "dimensions": { "configId": "hd-ours-0005" } }],
        }] } }, "errors": null })
    }

    #[test]
    fn each_products_figures_are_summed_for_the_day() {
        let usage = pollster::block_on(read_usage(&api(day()), "2026-12-19")).unwrap();
        assert_eq!(usage.durable_objects, Figures { rows_written: 12_345, rows_read: 234_567 });
        assert_eq!(usage.d1, Figures { rows_written: 1_234, rows_read: 45_678 });
        assert_eq!(usage.hyperdrive, Some(321));
    }

    #[test]
    fn a_day_with_no_data_is_all_zero() {
        let empty = json!({ "data": { "viewer": { "accounts": [{ "durableObjects": [], "d1": [], "hyperdrive": [] }] } } });
        let usage = pollster::block_on(read_usage(&api(empty), "2026-12-19")).unwrap();
        assert_eq!((usage.durable_objects, usage.d1, usage.hyperdrive), (Figures::default(), Figures::default(), Some(0)));
    }

    #[test]
    fn the_table_shows_the_limits_and_whats_left_and_no_ids() {
        let api = api(day());
        let usage = pollster::block_on(read_usage(&api, "2026-12-19")).unwrap();
        let ids = Ids {
            namespaces: ["ns-ours-0001".to_owned()].into(),
            databases: ["db-ours-0003".to_owned()].into(),
            configs: ["hd-ours-0005".to_owned()].into(),
        };
        let text = render(&usage, "14:32", Some(("m16w", &share(&usage, &ids))));
        assert!(text.contains("Usage on 2026-12-19 (UTC), read at 14:32."), "{text}");
        assert!(text.contains("12,345") && text.contains("100,000") && text.contains("87,655"), "{text}");
        assert!(text.contains("4,765,433"), "{text}");
        assert!(text.contains("Stage m16w") && text.contains("10,000") && text.contains("1,000"), "{text}");
        for id in ["ns-ours", "ns-other", "db-ours", "db-other", "hd-ours", "bank-m16w-api"] {
            assert!(!text.contains(id), "{id} in {text}");
        }
    }

    #[test]
    fn a_token_without_analytics_gets_an_error_naming_the_permission() {
        let refused = json!({ "data": null, "errors": [{
            "message": "not authorized for that account", "path": ["viewer", "accounts"],
            "extensions": { "code": "authz" },
        }] });
        let error = pollster::block_on(read_usage(&api(refused), "2026-12-19")).unwrap_err();
        assert!(error.contains("Account Analytics: Read"), "{error}");
    }

    #[test]
    fn the_stages_ids_come_from_its_state_and_the_namespace_listing() {
        let rows = vec![
            row(WorkerScript::TYPE, json!({ "name": "bank-m16w-api-x1", "durable_object_classes": ["BankDomain"] })),
            row(D1Database::TYPE, json!({ "id": "db-ours-0003", "name": "bank-m16w-ledger-x2" })),
            row(Hyperdrive::TYPE, json!({ "id": "hd-ours-0005", "name": "bank-m16w-pg-x3" })),
        ];
        let ids = pollster::block_on(stage_ids(&api(day()), &rows)).unwrap();
        assert_eq!(ids.namespaces, ["ns-ours-0001".to_owned()].into());
        assert_eq!(ids.databases, ["db-ours-0003".to_owned()].into());
        assert_eq!(ids.configs, ["hd-ours-0005".to_owned()].into());
    }

    #[test]
    fn dates_count_days_and_refuse_what_is_not_a_date() {
        assert_eq!(days_of("1970-01-01"), Some(0));
        assert_eq!(days_of("2027-01-01").zip(days_of("2026-12-31")).map(|(a, b)| a - b), Some(1));
        assert_eq!(days_of("2024-03-01").zip(days_of("2024-02-28")).map(|(a, b)| a - b), Some(2));
        assert_eq!(date_of(days_of("2026-12-19").unwrap()), "2026-12-19");
        for bad in ["2026-02-30", "2026-13-01", "26-12-19", "2026-12-1", "today"] {
            assert_eq!(days_of(bad), None, "{bad}");
        }
    }
}
```

  `row(type, attrs)` builds a `ResourceState` with that type and attrs. Build it as the other
  tests in this crate do: `grep -rn "ResourceState {" crates/gesta-iac-cloudflare/src` shows how.
  The attrs JSON must decode as `WorkerScriptAttrs`, `D1DatabaseAttrs` and `HyperdriveAttrs`, so
  add their required fields as defaults where `serde` needs them.

- [ ] **Step 2: See them fail.**
  Run `cargo test -p gesta-iac-cloudflare usage::`. Expected: it does not compile.

- [ ] **Step 3: Implement** `usage.rs`. Its parts, in order:
  - **Module docs:** what `usage` prints, and that it never prints an id.
  - **`const USAGE`:**

```text
usage: <program> usage [--date YYYY-MM-DD] [--stage STAGE] [--state STORE] [--color WHEN]

Print what the account used on one UTC day: today, unless --date names another of the last 31.
It gives Durable Object and D1 rows written and read, and Hyperdrive queries, each beside the free
plan's daily limit and what is left. Cloudflare's analytics trail by a few minutes. --stage adds
the stage's share, from the namespaces, databases and configs its state records (read from the
store --state or GESTA_STATE names). It needs CLOUDFLARE_API_TOKEN, with Account Analytics: Read,
and CLOUDFLARE_ACCOUNT_ID. It prints figures only, never an id.
```

  - **The limits**, as `pub const`s with docs:
    - `FREE_DURABLE_OBJECT_ROWS_WRITTEN = 100_000`, `FREE_DURABLE_OBJECT_ROWS_READ = 5_000_000`;
    - `FREE_D1_ROWS_WRITTEN = 100_000`, `FREE_D1_ROWS_READ = 5_000_000`;
    - `FREE_HYPERDRIVE_QUERIES = 100_000`.
  - **`const QUERY`**, with Task 9's names. Expected shape:

```graphql
query Usage($accountTag: string!, $date: Date!) {
  viewer { accounts(filter: { accountTag: $accountTag }) {
    durableObjects: durableObjectsPeriodicGroups(limit: 10000, filter: { date: $date }) {
      sum { rowsWritten rowsRead } dimensions { namespaceId }
    }
    d1: d1AnalyticsAdaptiveGroups(limit: 10000, filter: { date: $date }) {
      sum { rowsWritten rowsRead } dimensions { databaseId }
    }
    hyperdrive: hyperdriveQueriesAdaptiveGroups(limit: 10000, filter: { date: $date }) {
      count dimensions { configId }
    }
  } }
}
```

  If Task 9 found no Hyperdrive dataset, the `hyperdrive` alias is left out, and `usage.hyperdrive`
  stays `None`, so its line is not printed.
  - **The types:**

```rust
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Figures {
    pub rows_written: u64,
    pub rows_read: u64,
}

/// One UTC day's usage, account-wide.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub date: String,
    pub durable_objects: Figures,
    pub d1: Figures,
    /// `None` when no dataset gives Hyperdrive's queries.
    pub hyperdrive: Option<u64>,
    by_namespace: BTreeMap<String, Figures>,
    by_database: BTreeMap<String, Figures>,
    by_config: BTreeMap<String, u64>,
}

/// A stage's namespaces, databases and configs.
#[derive(Debug, Default)]
pub(crate) struct Ids { pub namespaces: BTreeSet<String>, pub databases: BTreeSet<String>, pub configs: BTreeSet<String> }

/// A stage's share of the day's rows written (Hyperdrive: queries). `None`: the dataset cannot
/// be grouped by that id.
#[derive(Debug, Default)]
pub(crate) struct Share { durable_objects: Option<u64>, d1: Option<u64>, hyperdrive: Option<u64> }
```

  - **`pub async fn read_usage(api: &Api, date: &str) -> Result<Usage, String>`:**
    - Send `Request::graphql(QUERY, json!({ "date": date }))`. On an HTTP 403, or code 10000 or
      9109, return [`PERMISSION`].
    - A non-empty `errors` array: if any message mentions "authoriz", or any
      `extensions.code` is `"authz"`, return [`PERMISSION`]. Otherwise return the messages joined
      by `; `, scrubbed of `CLOUDFLARE_ACCOUNT_ID`'s value (`<account>`).
    - Read `/data/viewer/accounts/0`. If it is missing: "the Analytics API returned no account:
      check CLOUDFLARE_ACCOUNT_ID".
    - Sum each alias's groups into the totals and into the `by_*` maps by their dimension.
    - `hyperdrive` is `Some` exactly when the account object has the `hyperdrive` key.
    - The message:
      `const PERMISSION: &str = "the token cannot read analytics: give CLOUDFLARE_API_TOKEN the permission Account Analytics: Read";`
  - **`pub(crate) async fn stage_ids(api: &Api, rows: &[ResourceState]) -> Result<Ids, String>`:**
    - Collect the names of the WorkerScript rows that have Durable Object classes.
    - List `/workers/durable_objects/namespaces`, and keep the ids whose `script` is one of those
      names.
    - Collect the D1 rows' `D1DatabaseAttrs.id` and the Hyperdrive rows' `HyperdriveAttrs.id`.
  - **`pub(crate) fn share(usage: &Usage, ids: &Ids) -> Share`:**
    - It sums `by_*` over `ids`.
    - The Durable Object share is `None` when `by_namespace` is empty but the account-wide rows
      written are not zero: the dataset was not grouped by namespace. D1 and Hyperdrive work the
      same way.
  - **`pub(crate) fn render(usage: &Usage, read_at: &str, stage: Option<(&str, &Share)>) -> String`:**
    - The spec's layout, with `crate::rows::thousands` and `left = limit.saturating_sub(used)`.
    - The stage line: `Stage {name}       Durable Objects rows written {n}; D1 rows written {n}`,
      plus `; Hyperdrive queries {n}` when there is one.
    - A `None` share reads `Durable Objects: not grouped by namespace`, and so on for the others.
  - **Dates, without a date crate** (Howard Hinnant's civil-days algorithms):

```rust
/// Days since 1970-01-01 of a `YYYY-MM-DD` date, or `None` if it is not one.
fn days_of(date: &str) -> Option<i64> {
    let bytes = date.as_bytes();
    if bytes.len() != 10 || bytes.get(4) != Some(&b'-') || bytes.get(7) != Some(&b'-') {
        return None;
    }
    let number = |range: std::ops::Range<usize>| date.get(range)?.parse::<i64>().ok();
    let (y, m, d) = (number(0..4)?, number(5..7)?, number(8..10)?);
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    // 2026-02-30 counts on into March: it is no date.
    (date_of(days) == date).then_some(days)
}

/// The `YYYY-MM-DD` of a day number.
fn date_of(days: i64) -> String {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

/// Today's day number in UTC, and the time as `HH:MM`.
fn now_utc() -> (i64, String) {
    let secs = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let secs = i64::try_from(secs).unwrap_or(i64::MAX);
    let (day, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    (day, format!("{:02}:{:02}", rest / 3600, rest % 3600 / 60))
}

/// Today's UTC date, `YYYY-MM-DD`: the day `usage` reads by default.
pub fn today_utc() -> String {
    date_of(now_utc().0)
}
```

  - **`pub(crate) fn handles(command: &str) -> bool { command == "usage" }`.**
  - **`pub(crate) async fn run(stack, args, env, sources, default) -> ExitCode`:**
    - Parse `--date`, `--stage`, `--state` (and `--state=`) and `--color` (and `--color=`), as
      `admin.rs` does.
    - A bad argument prints `{e}\n\n{USAGE}` and exits 2.
    - A date not of the last 31 days (`today - 30 ..= today`) is refused, naming the range.
    - Read the usage. With `--stage`:
      `StageId::new(stack, stage)`, then `Secrets::for_stage`, then
      `crate::admin::read_state(&stage, &secrets, &api, store, default)`, then `stage_ids` and
      `share`.
    - Print `render(…)` and exit 0. On failure print `error: {e}`, styled as `admin` does, and
      exit 1.
  - **Dispatch:** in `Runner::run` (`dev.rs`), beside the admin dispatch:

```rust
        if args.first().is_some_and(|command| crate::usage::handles(command)) {
            let env = self.env_source.then(Env::process);
            let sources = self.sources.as_deref();
            return crate::usage::run(&self.stack, &args, env, sources, &self.state).await;
        }
```

    Add `usage` to `Runner`'s doc comment list.

- [ ] **Step 4: See them pass.**
  Run `cargo test -p gesta-iac-cloudflare` and `cargo clippy -p gesta-iac-cloudflare --all-targets -- -D warnings`.
  Expected: all pass, no warnings.

- [ ] **Step 5: Read today on the account** (reads only):
  ```bash
  cargo run -p bank-infra -- usage
  ```
  Expected: the table, with the account's figures.

### Task 11: the live tests

**Files:**
- Modify: `crates/gesta-iac-cloudflare/tests/live.rs`

- [ ] **Step 1: The class test prints what Cloudflare answered to each upload.**
  - Add a transport that wraps `Http` and records each answer to a Worker upload:

```rust
/// Wraps the real transport and keeps what Cloudflare answered to each Worker upload (a
/// multipart `PUT /workers/scripts/{name}`): its `exports_reconciliation`, or its errors.
struct Uploads {
    http: gesta_iac_cloudflare::Http,
    answers: std::rc::Rc<std::cell::RefCell<Vec<String>>>,
}

impl gesta_iac_cloudflare::Transport for Uploads {
    fn send<'a>(&'a self, request: &'a Request) -> futures_util::future::LocalBoxFuture<'a, Result<gesta_iac_cloudflare::Response, String>> {
        Box::pin(async move {
            let answer = self.http.send(request).await;
            let upload = matches!(request.body, gesta_iac_cloudflare::Body::Multipart(_))
                && request.path.starts_with("/workers/scripts/")
                && request.path.matches('/').count() == 3;
            if let (true, Ok(response)) = (upload, &answer) {
                let script = request.path.rsplit('/').next().unwrap_or_default();
                let reconciliation = response.body.pointer("/result/exports_reconciliation").cloned().unwrap_or(Json::Null);
                let errors = response.body.get("errors").cloned().unwrap_or(Json::Null);
                self.answers.borrow_mut().push(format!("{script}: HTTP {} exports_reconciliation={reconciliation} errors={errors}", response.status));
            }
            answer
        })
    }
    fn sleep(&self, duration: Duration) -> futures_util::future::LocalBoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}
```

  - In `durable_object_classes_keep_their_data`, build the API as
    `Api::new(Uploads { http: Http::from_env(), answers: answers.clone() })`.
  - Print `answers` after each deploy, in `classes_checks`, labelled with the phase and the
    deploy number. Pass `&answers` in, and drain it after each deploy.
  - Add `futures-util` to the crate's dev-dependencies if the test needs it. It is a normal
    dependency already, so it may not.
  - The script names printed are the stage's own (`smoke-c{now}-…`).
  - Before the run, write the four M17 questions into the test's doc comment. Each is answered
    by the printed lines.

- [ ] **Step 2: `usage_reads_the_day_on_cloudflare`.**

```rust
/// `usage`'s query against the account: the schema must accept it. Reads only.
#[tokio::test(flavor = "current_thread")]
#[ignore = "reads a real Cloudflare account's analytics"]
async fn usage_reads_the_day_on_cloudflare() {
    let today = gesta_iac_cloudflare::today_utc();
    let usage = gesta_iac_cloudflare::read_usage(&Api::from_env(), &today).await.unwrap();
    println!(
        "{today}: Durable Objects {:?}, D1 {:?}, Hyperdrive {:?}",
        usage.durable_objects, usage.d1, usage.hyperdrive
    );
}
```

  `today_utc` is exported in Task 10.

- [ ] **Step 3: `hyperdrive_configs_on_cloudflare`.**
  - It needs `GESTA_LIVE_POSTGRES_URL` (the Neon string). Without it, it prints "skipped" and
    returns.
  - It runs on a fresh stage `smoke-h{now}`, with an `Engine` over a `MemoryStore`, like the
    other tests.
  - **The program:** a `Hyperdrive::from_url(&url)` config `pg`, and a JS Worker `hd`. The
    Worker binds `pg` as `PG` (`WorkerScript::hyperdrive`), has the access secret and is on
    workers.dev. Its code is `SOCKETS_JS`:

```js
import { connect } from "cloudflare:sockets";
export default {
  async fetch(request, env) {
    // The same access check as counter_js.
    const sockets = [], outcomes = [];
    for (let i = 0; i < 7; i++) {
      const socket = connect({ hostname: env.PG.host, port: env.PG.port });
      sockets.push(socket);
      outcomes.push(Promise.race([
        socket.opened.then(() => "opened", (e) => `failed: ${e.message}`),
        new Promise((done) => setTimeout(() => done("waiting after 5 s"), 5000)),
      ]));
    }
    const seen = await Promise.all(outcomes);
    await Promise.all(sockets.map((s) => s.close().catch(() => {})));
    return Response.json(seen);
  },
};
```

  - **Then, recording each answer's HTTP status and error codes** (`ApiError`'s `status` and
    `errors`, or the result):
    1. deploy, and fetch the Worker: print the seven outcomes;
    2. `GET /hyperdrive/configs/{id}`, where the id comes from the stage's state through
       `engine.read(&stage)`;
    3. `PATCH /hyperdrive/configs/{id}` with `{"caching": {"disabled": true}}`;
    4. `POST /hyperdrive/configs` with the same name and origin: the taken name;
    5. `DELETE /hyperdrive/configs/{id}` while `hd` binds it;
    6. destroy the stage;
    7. `GET /hyperdrive/configs/{id}` again: the deleted config;
    8. `leftovers`, extended with Hyperdrive configs, is empty.
  - The origin's password never prints. Build the body from `reqwest::Url`'s parts, and print
    only statuses, codes and messages.

- [ ] **Step 4: `nothing_is_left_under_the_prefixes`.**
  - It reads `GESTA_LIVE_PREFIXES`, a comma-separated list. Each prefix must start with `bank-`,
    `bank-ops-`, `smoke-` or `gesta-state-`; it refuses any other.
  - It lists these, keeping only names that start with a prefix:
    - scripts (`id`), D1 databases (`name`) and queues (`queue_name`);
    - R2 buckets, through the `bucket_leftovers` helper;
    - Hyperdrive configs (`/hyperdrive/configs`, `name`);
    - Durable Object namespaces (`/workers/durable_objects/namespaces`, `script`).
  - It prints the matches, and asserts there are none.
  - Extend `leftovers` with the Hyperdrive and namespace listings too.

- [ ] **Step 5: Document the new tests** in the file's doc comment, each with its command, as
  the existing ones are.

- [ ] **Step 6: Build.**
  Run `cargo test -p gesta-iac-cloudflare --test live` (all ignored; it must compile) and
  `cargo clippy -p gesta-iac-cloudflare --all-targets -- -D warnings`. Expected: compiles, no
  warnings.

### Task 12: the bank's knob and the redeploy test

**Files:**
- Modify: `examples/bank/bank-infra/src/main.rs`
- Modify: `examples/bank/bank-e2e/tests/watch.rs`

- [ ] **Step 1: `BANK_ROW_LOG`.** After the `watch-knobs` anchor in `main.rs`, add:

```rust
    // ANCHOR: row-log
    // Measuring a run on the account: every object call that writes rows logs a line.
    if let Ok(value) = std::env::var("BANK_ROW_LOG") {
        worker = worker.var("GESTA_ROW_LOG", value);
    }
    // ANCHOR_END: row-log
```

  Give the recorder the same var where it is built: `recorder = recorder.var("GESTA_ROW_LOG",
  value)` under the same `if let`. In the module docs, add a paragraph: "For measuring a run:
  `BANK_ROW_LOG=1` turns on `GESTA_ROW_LOG` in the bank and the recorder. `dev` turns it on
  without it."

- [ ] **Step 2: The redeploy test.** Add to `watch.rs`, and add its knob to the header's list:

```rust
/// A summary watch and an events watch held while the stage is deployed again
/// (`BANK_WATCH_REDEPLOY`: the seconds to wait for it). Prints each close the watchers saw, in
/// order (1001 going away, 1006 dropped, 4001 aged out), and checks every deposit made meanwhile
/// reached both, without a gap.
#[tokio::test]
#[ignore = "needs the bank Worker running, and a deploy while it runs"]
async fn watches_resume_across_a_redeploy() {
    let Some(wait) = knob("BANK_WATCH_REDEPLOY") else {
        println!("skipped: BANK_WATCH_REDEPLOY is not set");
        return;
    };
    let bank = bank();
    let id = opened(&bank, "redeploy").await;
    let mut state = bank.watch_view::<AccountSummary>(&id).await.unwrap();
    let mut events = bank.watch_events::<Account>(&id).await.unwrap();
    let mut versions = vec![next_state::<Summary>(&mut state).await.version];
    let (mut seen, _, _) = events_until(&mut events, |events, _| events.len() >= 2).await;
    println!("watching {id}: deploy the stage again now (waiting up to {wait} s)");
    let deadline = Instant::now() + Duration::from_secs(wait);
    let (mut closes, mut deposits) = (Vec::new(), 0u64);
    // Done once each watcher has seen a close that is not its maximum age's.
    let redeployed = |closes: &[(String, u16, String)]| {
        ["state", "events"]
            .iter()
            .all(|label| closes.iter().any(|(seen, code, _)| seen == label && *code != 4001))
    };
    while Instant::now() < deadline && !redeployed(&closes) {
        deposit(&bank, &id, 1).await;
        deposits += 1;
        versions.push(next_state::<Summary>(&mut state).await.version);
        let through = 2 + deposits;
        let (more, _, _) = events_until(&mut events, |events, _| {
            events.last().is_some_and(|(position, _)| *position >= through)
        })
        .await;
        seen.extend(more);
        note(&mut closes, "state", state.closed());
        note(&mut closes, "events", events.closed());
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    println!("closes seen, in order: {closes:?}");
    assert!(versions.windows(2).all(|w| w[0] < w[1]), "{versions:?}");
    assert_contiguous(&seen, 0);
    assert_eq!(seen.last().map(|(position, _)| *position), Some(2 + deposits));
}

/// Note a watcher's latest close, unless it is the one already noted for that watcher.
fn note(closes: &mut Vec<(String, u16, String)>, label: &str, closed: Option<(u16, &str)>) {
    let Some((code, reason)) = closed else { return };
    let close = (label.to_owned(), code, reason.to_owned());
    if closes.iter().rev().find(|(seen, _, _)| seen == label) != Some(&close) {
        closes.push(close);
    }
}
```

  `events_until`'s `done` sees only the events of the current call. This is why `through` is
  checked against the last event's position rather than a count. `seen` keeps every event
  across calls, and `assert_contiguous(&seen, 0)` checks them from the first, as
  `a_dropped_watch_resumes_from_its_cursor_without_a_gap` does. A watch that never closes is
  itself a finding: the test still checks every deposit arrived, and prints no redeploy close.

- [ ] **Step 3: Build.**
  Run `cargo clippy -p bank-infra -p bank-e2e --all-targets -- -D warnings` and
  `cargo test -p bank-e2e --test watch` (all ignored; it must compile). Expected: no warnings.

### Task 13: the docs

**Files:**
- Modify: `website/snippets/src/lib.rs`, `website/src/content/docs/reference/cli.mdx`
- Modify: `website/src/content/docs/infrastructure/local-dev.mdx`
- Create: `website/src/content/docs/guides/free-plan.mdx`
- Modify: `website/src/content/docs/reference/limits.mdx`
- Generated: `website/src/content/docs/reference/configuration.mdx`, `reference/cli.mdx`

- [ ] **Step 1: The `usage` region.**
  - In `website/snippets/src/lib.rs`, add
    `const USAGE_RS: &str = include_str!("../../../crates/gesta-iac-cloudflare/src/usage.rs");`
  - Add `region("reference/cli.mdx", "usage", fenced(&usage(USAGE_RS)?)),` after the admin
    region.
  - In `cli.mdx`, after the Backfill section, add a `## Usage on the free plan` section. It has
    one sentence, then `{/* generated:begin usage */}` and `{/* generated:end usage */}`. After
    them, add one sentence linking `/guides/free-plan/`.

- [ ] **Step 2: Regenerate.**
  Run `UPDATE_DOCS=1 cargo test -p gesta-docs`, then `cargo test -p gesta-docs`. Expected:
  configuration gains `GESTA_ROW_LOG`, the CLI page gains `dev`'s paragraph and `usage`; the
  second run passes.

- [ ] **Step 3: `local-dev.mdx`.** Add `## Rows written`:
  - what `dev` turns on;
  - `rows.json`'s shape, with the spec's example;
  - the table printed at the end;
  - reading the file between suites;
  - that the recorder and other Workers run by their own `dev` keep their own file
    (`.gesta/dev/STAGE/workers/FQN/rows.json`).

- [ ] **Step 4: `guides/free-plan.mdx`** (`sidebar.order: 15`). Write one concept per section:
  - **The daily limits.** Link `/reference/limits/#free-plan`.
  - **Measure a run under `dev`.** The run's suites against `bank-infra dev`, then `rows.json`.
  - **Make a run fit.** The size knobs.
  - **Gate the day with `usage`.**
  - **Read what the account observed.** After minus before; the stage's line.
  - **Why measured and observed differ.**

  Use the bank's commands. Include the `row-log` anchor from `bank-infra/src/main.rs` as a
  snippet.

- [ ] **Step 5: `limits.mdx`.** Add `## Free plan`:
  - a table of the daily limits (Durable Objects 100,000 written and 5,000,000 read; D1 the same;
    Hyperdrive 100,000 queries), reset at 00:00 UTC;
  - what is billed as a row written: each row a statement writes, one per `setAlarm`, each
    key-value API call, and deletes;
  - that past the Durable Object limit writes answer 503 until the next day.

  Task 14's index finding is added here once known.

- [ ] **Step 6: Run the site's checks.**
  Run `(cd website && npm run check)`. Expected: passes.

---

## Phase B: under `wrangler dev`

### Task 14: the measurement works

- [ ] **Step 1: The ladder's offline rung.** Run each command AGENTS.md gives, including the
  wasm clippy line and `cargo test --workspace`. Expected: all green.

- [ ] **Step 2: The bank's base suites, with the recorder.** Use a fresh stage `m16dev` and
  `X_LOCAL_OBSERVABILITY=false`. Start these in the background:
  ```bash
  cargo run -p bank-infra -- dev --stage m16dev --port 8788
  cargo run -p bank-infra -- dev --stage m16dev --worker recorder --port 8789
  ```
  Then run:
  ```bash
  BANK_URL=http://127.0.0.1:8788 cargo test -p bank-e2e --test bank --test moves --test payments --test sealing -- --ignored
  ```
  Expected:
  - every test passes;
  - `.gesta/dev/m16dev/rows.json` is non-zero, and its `socket` entries are zero;
  - the recorder's file is under `.gesta/dev/m16dev/workers/recorder/`;
  - rows per command are close to M8's 36. Divide `agg:Account` and every group its commands
    feed by the commands the suites sent.

- [ ] **Step 3: wrangler under the pipe.**
  - Look at the output relayed by `dev`: does wrangler prefix `console.log` lines?
  - Do the hotkeys (`b`, `d`, `x`) still answer?
  - Does Ctrl-C stop wrangler, then print the table, then exit with wrangler's status?
  - Does a user's `-- --var GESTA_ROW_LOG:0` turn the log off, the last `--var` of a name
    winning?

  Write the answers in the record. If the hotkeys are gone, the record says so; it changes
  nothing.

- [ ] **Step 4: Watches write nothing.**
  Run `cargo test -p bank-e2e --test watch -- --ignored` against the same `dev`. Expected:
  - it passes;
  - `rows.json`'s `socket` entries show no rows (`fresh` lines may show calls).

- [ ] **Step 5: The conformance suite with the log on and off.**
  ```bash
  (cd crates/gesta-conformance/worker && npx wrangler@4 dev --port 8787 --var GESTA_ROW_LOG:1)
  cargo test -p gesta-conformance --test http -- --ignored
  ```
  Then the same without the `--var`. Expected: both pass. With it on, wrangler's output shows
  rows lines.

- [ ] **Step 6: Two probes for the record.** Write a throwaway JS Worker in `$SCRATCH/probe/`
  (not committed) with one SQLite Durable Object. Its fetch runs these statements and returns
  each statement's `rowsWritten`:
  - `CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT)`;
  - `CREATE INDEX t_b ON t (b)`;
  - `INSERT INTO t VALUES (1, 'x')`;
  - `UPDATE t SET b = 'y' WHERE a = 1`;
  - `DELETE FROM t WHERE a = 1`.

  Run it under `npx wrangler@4 dev`. Record:
  - whether the insert into an indexed table counts 1 row or 2;
  - whether `CREATE TABLE` and `CREATE INDEX` count any.

  Add the finding to `limits.mdx`'s free-plan section.

- [ ] **Step 7: The state Worker's line.**
  ```bash
  (cd crates/gesta-state-worker && npx wrangler@4 dev --port 8797 --var GESTA_STATE_TOKEN:$GESTA_STATE_TOKEN --var GESTA_ROW_LOG:1)
  GESTA_STATE_URL=http://127.0.0.1:8797 cargo test -p gesta-iac-cloudflare --test store -- --ignored --test-threads 1
  ```
  Expected: it passes, and wrangler's output shows rows lines named after stages.

### Task 15: rehearse every run, and pack the days

Each rehearsal uses a fresh dev stage and exactly the knobs the account run will use. Its figure
is `rows.json`'s `rows + alarms`, summed over the bank's and the recorder's files and over any
rebuild. Record each figure in the draft record (`docs/milestones/m16-real-account.md`) as it
comes.

- [x] **Run 1, class lifecycle.**
  - The live test cannot run locally. Estimate it from its seven deploys: the counter's fetches
    under `fetch_until`, each one `storage.put` row plus its reads.
  - Record "about 100".

- [x] **Run 2, `m16w`:**
  - `dev` with `BANK_ARCHIVE_KEEP=4`, `BANK_SEGMENT_ROWS=5` and `BANK_WATCH_MAX_SOCKETS=200`;
  - the watch suite (`BANK_WATCH_MAX_SOCKETS=200`), then `bank`, `moves`, `payments` and
    `sealing`;
  - then `a_watch_resumes_past_its_maximum_age_without_a_gap` against a second `dev` with
    `BANK_WATCH_MAX_AGE_MS=3000`.

  The redeploy test cannot be rehearsed: `dev` has no deploy. Add its deposits, about 30 at 2 s
  over a minute, at the rows per command from Task 14.

- [x] **Run 3, `m16pg`:**
  - Postgres in Docker, `BANK_POSTGRES_LOCAL` set;
  - `dev` and the recorder;
  - `cargo test -p bank-e2e --features postgres --test projections -- --ignored`.

  The Hyperdrive live test writes about ten rows; add 20.

- [x] **Run 4, `m16st`:**
  - The bank's suite `bank.rs` under `dev`.
  - `bank-ops`'s e2e, if it runs under `dev`. M17's record says it needs a deployed `bank-ops`.
    If it does not run, estimate it from its requests at Task 14's rows per command.
  - The state Worker's own rows. A rehearsal must not deploy to the account, so they come from
    Task 14 Step 7's run of the store suite. Save wrangler's output to `$SCRATCH/state-worker.log`
    and sum its lines:
    ```bash
    grep -o '{"gesta":"rows".*' "$SCRATCH/state-worker.log" | jq -s 'map(.rows) | add'
    ```
    Divide by the suite's requests for rows per request. Check M9's estimate for the run, about
    1,500 rows, against it.

- [x] **Run 5, `m16rw`:**
  - `BANK_FEATURES=late-consumers`, archive 4 and 5, `BANK_NOTES_ACCOUNTS=25`;
  - phase one of `rewrites.rs`;
  - then `dev` again with `BANK_FEATURES=late-consumers,sealed-notes`, and phase two;
  - then `bank.rs`.

  Sum both sessions' files. The rewrites suite's header gives the exact phase commands.

- [x] **Run 6, `m16bf`:**
  - archive 4 and 5, the recorder, `BANK_BACKFILL_OWNERS=14`;
  - phase one of `backfill.rs`;
  - then `BANK_FEATURES=late-consumers`, `backfill start view/… --wait --url http://127.0.0.1:8788`
    for one consumer, and phase two.

  Record rows per backfilled event for each consumer: its groups' rows over its events. Split
  them by the stream path (projections, `keyed_by_source` views) and the merge path (other
  views).

- [x] **Shrink what does not fit.** Lower a run's size knob and rehearse again until it is under
  50,000 rows. The size knobs are `BANK_NOTES_ACCOUNTS`, `BANK_BACKFILL_OWNERS`,
  `BANK_BACKFILL_ROUNDS` and `BANK_WATCH_DEPOSITS`.

- [x] **Pack the days.** A day's runs must add up to at most 50,000 rows. Start from the spec's
  tentative packing (1+2, 3, 4+5, 6) and move runs between days as the figures require. Write
  the packing in the draft record. The draft record's "The days" gives the packing and each run's knobs.

- [ ] **Checkpoint: ask the user** whether to commit Phase A and B now, on the branch only (for
  example `M16: measure rows written and read the account's usage`), or to keep everything for
  the milestone commit.

---

## Phase C: the real account

### Task 16: each day's procedure

Every day follows these steps. Days 1 to 4 (Tasks 17 to 20) give each day's runs.

- [ ] **Go-ahead.** Ask the user for the day's go-ahead, naming its runs and their measured
  rows. Do not start without it.

- [ ] **Gate.** Read the day's usage before any run:
  ```bash
  cargo run -q -p bank-infra -- usage
  ```
  - If Durable Object rows written are already 10,000 or more, stop: the day's runs wait for
    tomorrow (UTC).
  - Otherwise note the "before" figures in the draft record.
  - The Durable Object figure reads low, even 0, while writes are fresh (day 1: 0 for 20
    minutes after the runs wrote). Read the gate before anything runs that day, or after an hour
    with no writes.
  - It also leaves out every stage destroyed since (day 3). If a stage was destroyed today, add
    its rows from the draft record.

- [ ] **Run.** Follow the day's task.

- [ ] **Observe.** Read the day's rows grouped by namespace and by five minutes until the two
  totals agree. Two equal reads of one grouping are not enough: on day 3 one held a wrong figure
  for 27 minutes. Record observed = after − before, account-wide and for each stage (`--stage`),
  beside the measured figure. They agreed about 15 minutes after the last write on day 1, and 57
  on day 3. Read `--stage` before the stage is destroyed: its share needs the stage's namespaces.

- [ ] **Clean up.** For every stage the day used:
  1. Run `destroy --stage S --yes`. A bank stage first needs
     `unprotect archive --stage S --yes`. Run 4 also destroys `bank-ops`.
  2. Run `nuke --stage S`: the dry run must list nothing.
  3. Run the leftovers check with the day's prefixes:
     ```bash
     GESTA_LIVE_PREFIXES=bank-S-,bank-ops-S-,gesta-state-m16 cargo test -p gesta-iac-cloudflare --test live nothing_is_left -- --ignored --nocapture
     ```
  4. On run 3's day, drop the run's tables in Neon (Task 18).
  5. A stage migrated back from local leaves a moved marker in `.gesta/state/{stack}/{stage}/`
     that refuses `nuke --state local`. Once the leftovers check finds nothing, remove that
     directory.

- [ ] **Bugs.** A bug the account finds is fixed in M16, with an offline regression test where
  the fakes or memory can show it. The affected run is repeated on a later day.

### Task 17: day 1, runs 1 and 2

- [x] **Run 1, the class lifecycle.**
  ```bash
  cargo test -p gesta-iac-cloudflare --test live durable_object_classes -- --ignored --nocapture
  ```
  - Expected: the counts grow at every deploy, destroy succeeds, and nothing is left.
  - Record the printed upload answers against M17's four questions.
  - Where the real API differs from the fake (`tests/support/mod.rs`), change the fake to
    match, and run `cargo test -p gesta-iac-cloudflare --test providers`.

- [x] **Run 2, deploy `m16w`.**
  ```bash
  mask() { sed -E 's#[a-z0-9-]+\.workers\.dev#<subdomain>.workers.dev#g'; }
  BANK_ARCHIVE_KEEP=4 BANK_SEGMENT_ROWS=5 BANK_WATCH_MAX_SOCKETS=200 BANK_ROW_LOG=1 \
    cargo run -p bank-infra -- deploy --stage m16w --yes 2>&1 | mask
  cargo run -q -p bank-infra -- outputs --stage m16w | sed -n 's/^  url = "\(.*\)"$/\1/p' > "$SCRATCH/m16w.url"
  chmod 600 "$SCRATCH/m16w.url"
  ```

- [x] **Tail the stage's Worker** in the background, to a file that is never printed:
  ```bash
  cf() { printf 'url = "https://api.cloudflare.com/client/v4/accounts/%s%s"\nheader = "Authorization: Bearer %s"\n' "$CLOUDFLARE_ACCOUNT_ID" "$1" "$CLOUDFLARE_API_TOKEN" | curl -sS -K -; }
  script=$(cf /workers/scripts | jq -r '.result[].id | select(startswith("bank-m16w-api-"))')
  npx wrangler@4 tail "$script" --format json > "$SCRATCH/m16w-tail.jsonl" 2> "$SCRATCH/m16w-tail.err"
  ```

- [x] **Run the suites.** Read the URL from the file, without echoing it, and take
  `BANK_ACCESS_KEY` from `.env`:
  ```bash
  set -a; . ./.env; set +a; export BANK_URL=$(cat "$SCRATCH/m16w.url")
  BANK_WATCH_MAX_SOCKETS=200 BANK_WATCH_DEPOSITS=30 BANK_PAYMENTS=3 BANK_STRANDED=5 \
    BANK_HISTORY_DEPOSITS=30 \
    cargo test -p bank-e2e --test watch --test bank --test payments --test sealing -- --ignored
  ```
  `moves` runs on day 2, on run 4's stage: with it, run 2 comes too close to 50,000 rows.

- [x] **Hold watches across a redeploy.**
  - Start the test in the background:
    ```bash
    BANK_WATCH_REDEPLOY=600 cargo test -p bank-e2e --test watch watches_resume_across_a_redeploy -- --ignored --nocapture
    ```
  - When it prints "deploy the stage again now", deploy with `BANK_WATCH_MAX_AGE_MS=3000` added
    to the knobs above, through `mask`.
  - Record the closes it prints.
  - On the account no close comes: a deploy keeps the sockets, and the test deposits until its
    window ends (282 deposits in 600 s on day 1). A repeat there uses `BANK_WATCH_REDEPLOY=120`.

- [x] **Resume past the maximum age.**
  ```bash
  BANK_WATCH_MAX_AGE_MS=3000 cargo test -p bank-e2e --test watch a_watch_resumes_past_its_maximum_age -- --ignored
  ```

- [x] **Read the tail** once activity stops (`$SCRATCH/m16w-tail.jsonl`). Print aggregates only.
  - The rows lines:
    ```bash
    jq -r '.logs[]?.message[]? | strings | select(startswith("{\"gesta\":\"rows\""))' "$SCRATCH/m16w-tail.jsonl" \
      | jq -s '{rows: (map(.rows) | add), alarms: (map(.alarms) | add), calls: length,
                fresh: (map(select(.fresh)) | length), socket_rows: (map(select(.on == "socket") | .rows) | add)}'
    ```
    `socket_rows` must be 0. Record the sum as the tail's measured figure, a lower bound.
  - Idle lifetimes:
    ```bash
    jq -c '{t: .eventTimestamp, line: (.logs[]?.message[]? | strings | select(startswith("{\"gesta\":\"rows\"")) | fromjson)}' \
      "$SCRATCH/m16w-tail.jsonl" > "$SCRATCH/m16w-lines.jsonl"
    ```
    Then, per object, sort by `t`. Each `fresh` line after the object's first marks a new
    instance. The gap since the object's previous line bounds how long it lasted idle. Print
    the gaps' minimum, median and maximum, not the objects.

- [x] **Observe and clean up** (Task 16), for stage `m16w` and the class test's prefix.

### Task 18: day 2, runs 3 (Postgres on Neon) and 4 (remote state)

- [x] **Prerequisites.** Ask the user for:
  - Hyperdrive edit on the token;
  - the Neon connection string, as `BANK_POSTGRES_URL` and `GESTA_LIVE_POSTGRES_URL` in `.env`.
    Never print it. Use Neon's direct string (no `-pooler` in the host), as Cloudflare's Neon
    guide asks: Hyperdrive pools connections itself.
  - Neon's string holds `&` (`?sslmode=require&channel_binding=require`), so `. ./.env` fails.
    Load `.env` line by line instead:
    `while IFS= read -r line; do case "$line" in [A-Z_]*=*) export "$line";; esac; done < .env`.

- [x] **The Hyperdrive API.**
  ```bash
  set -a; . ./.env; set +a
  cargo test -p gesta-iac-cloudflare --test live hyperdrive_configs -- --ignored --nocapture
  ```
  - Record each step's code and the seven sockets' outcomes.
  - Where the fake differs, change it to match (`tests/support/mod.rs`'s Hyperdrive routes), and
    run `--test providers`.

- [x] **Deploy `m16pg`** with the recorder, Hyperdrive to Neon and `BANK_ROW_LOG=1`, through
  `mask`. Keep the URL in `$SCRATCH/m16pg.url`.

- [x] **The projections suite:**
  `cargo test -p bank-e2e --features postgres --test projections -- --ignored`. It signs in with
  SCRAM through Hyperdrive. Its stop test waits out a deployed stage's backoff, about 8.5 minutes
  per stop: the suite takes about 17 minutes there.

- [x] **The origin unreachable.**
  - Ask the user to cut the Neon endpoint off for about a minute (suspend its compute, or an IP
    allow list that excludes Cloudflare). On Neon's free plan neither works: a suspended
    compute wakes on a connection, and IP Allow is a paid feature. Neon's API disables the
    endpoint: `PATCH /api/v2/projects/{project}/endpoints/{endpoint}` with
    `{"endpoint":{"disabled":true}}`, then `false`.
  - Meanwhile send a few deposits.
  - Read `/_gesta/pending` and `/_gesta/dead` for an account the deposits reached, with the query
    `Router`'s docs give. The `pg:` lane must show the entry pending with no attempt counted and
    no dead letter.
  - Record what Hyperdrive answered (the lane's last error).
  - After the user restores Neon, check `PgAccounts` catches up: the projections suite's check
    again.
  - If Neon can only refuse credentials (a password changed, then changed back), record that
    answer and whether the lane counted attempts for it.

- [x] **Drop the run's tables in Neon** after destroy: `pg_accounts`, `gesta_projections`,
  `gesta_rewritten`, `gesta_guard` and `gesta_skipped`. Use `psql "$BANK_POSTGRES_URL"`, or ask
  the user to run the drop in Neon's console. List the tables first, and drop only these.

- [x] **Run 4, `m16st`.** Each command takes `--state cloudflare:m16` (or `GESTA_STATE=cloudflare:m16`):
  1. `cargo run -p bank-infra -- state init --state cloudflare:m16 --write .env --yes`
     (`GESTA_STATE_TOKEN` is appended to `.env`, never printed);
  2. set the Postgres lines of `.env` aside (comment them out), or the bank deploys with
     Hyperdrive. Deploy the bank `--stage m16st`, through `mask`, and run `bank.rs` and `moves.rs` against it
     (`BANK_HISTORY_DEPOSITS=30 cargo test -p bank-e2e --test bank --test moves -- --ignored`);
  3. start `cargo run -p bank-infra -- deploy --stage m16st` without `--yes` and leave it at its
     prompt. Meanwhile, `plan --stage m16st` must be refused for the lease. Answer the prompt `n`.
     A deploy with nothing to change asks nothing: give it a change (`BANK_ROW_LOG=1`), and its
     answer through a FIFO;
  4. `bank-ops` reads the bank's `access_key` output, which a sealed bank stage publishes only
     for a key it generated. So first `state keygen --write .env`, `state seal --stage m16st`,
     set `BANK_ACCESS_KEY` aside, and deploy the bank again. Then deploy `bank-ops` (`cargo run -p bank-ops -- deploy --stage m16st --yes`) and run its e2e
     (`cargo test -p bank-e2e --test ops -- --ignored`), which settles
     `global_fetch_strictly_public` between two workers.dev Workers;
  5. `state history --stage m16st`, then `state restore --stage m16st --to SEQ` to an earlier
     entry, then restore again to the entry before the first restore (the undo). After each,
     `drift --stage m16st` is as expected;
  6. `state migrate --stage m16st --to local`, then `--to cloudflare:m16` back. A run against the
     old store is refused by its moved marker;
  7. destroy `bank-ops` and the bank (`unprotect archive` first), then
     `state destroy --state cloudflare:m16 --yes`.

- [x] **Observe and clean up** (Task 16), for `m16pg`, the live test's prefix, `m16st` and
  `gesta-state-m16`.

### Task 19: day 3, run 5 (rewrites)

- [x] **Run 5, `m16rw`.**
  - Set the Postgres lines of `.env` aside first, as for run 4.
  - Deploy with `BANK_FEATURES=late-consumers`, `BANK_ARCHIVE_KEEP=4`, `BANK_SEGMENT_ROWS=5` and
    `BANK_ROW_LOG=1`.
  - Run phase one of `rewrites.rs` with `BANK_NOTES_ACCOUNTS=10`.
  - Deploy `BANK_FEATURES=late-consumers,sealed-notes`. Run phase two: the `SealNotes` run
    (`rewrite start SealNotes --wait`) and the delete.
  - Run `bank.rs` past the run's window, with `BANK_HISTORY_DEPOSITS=30`.
  - Scan D1 and R2 for the marker, as the retrofitting-sealing guide shows for a deployed stage,
    through the REST API, once after phase one (it must find the plain notes) and once after the
    run:
    - D1 through `POST /d1/database/{id}/query`;
    - R2 through `GET /r2/buckets/{bucket}/objects`, then each object by its key.

    No row or file may hold the marker, and the control must be found. Print counts only.

- [x] **Observe and clean up** (Task 16), for `m16rw`.

### Task 20: day 4, run 6 (backfill)

- [x] **Deploy `m16bf`** with archive 4 and 5, the recorder and `BANK_ROW_LOG=1`. Run phase one
  of `backfill.rs` with `BANK_BACKFILL_OWNERS=7`.
- [x] **Wait for the listing.** Up to about 25 minutes. Then run
  `cargo run -p bank-infra -- directory seed --stage m16bf` until it reports nothing new.
- [x] **Deploy the `late-consumers` build.** Start one consumer with
  `backfill start view/NAME --stage m16bf --wait`; traffic starts the others. Run phase two.
  - Every late consumer, `Audit` included, must equal a replay of the stored history: the
    suite's checks.
  - Record the time to complete.
- [x] **Rows per backfilled event**, stream path and merge path, from the tail (as in Task 17)
  and from the rehearsal's `rows.json`.
- [x] **Observe and clean up** (Task 16), for `m16bf`.

---

## Phase D: closing

### Task 21: the record and the plan

**Files:**
- Create: `docs/milestones/m16-real-account.md`
- Modify: `docs/PLAN.md`, `README.md`
- Modify: the records `m8-explorer-backfill.md`, `m9-remote-state.md`, `m14-live-views.md`,
  `m15-external-projections.md`, `m17-do-class-lifecycle.md`, `m18-rewriting-history.md`
- Modify: `docs/superpowers/specs/2026-12-19-m16-real-account-design.md` (status)

- [x] **The record**, in the earlier records' shape:
  - what shipped;
  - each run's results;
  - measured (`dev`, and the tail for run 2) and observed rows, broken down by group;
  - rows per command; rows per backfilled event, on the stream and merge paths;
  - why measured and observed differ, if they do (alarms, rollbacks, hidden tables, indexes);
  - the answers the earlier records left open;
  - the probes' findings;
  - decisions, deviations and known limits.
- [x] **The earlier records.** Each "Real account: not run" or "pending" bullet of M8, M9, M14,
  M15, M17 and M18 gains one sentence linking `m16-real-account.md`. The bullets themselves
  stay as written.
- [x] **PLAN.md.**
  - M16 moves to "Milestones done" as two lines that link the record.
  - Rewrite top risk 1 from what the runs found.
  - Add the findings to Platform facts: what is billed as a row; how long an idle object lasts;
    the code a deploy closes sockets with; Hyperdrive's error codes and its seventh connection.
  - Add a decision: real-account runs are measured with `GESTA_ROW_LOG` under `dev` and observed
    with `usage`, and a day's runs stay at or under 50,000 measured rows.
- [x] **README** status line.
- [x] **The spec's status line:** "approved 2026-12-19; built".
- [x] **The full ladder once more.** Run the offline rung, `cargo test --workspace`, and
  `(cd website && npm run check && npm run build)`. Expected: all green.
- [x] **Open a pull request** against `main` (`M16: The real account on the free plan`), which now moves
  only through them: crates affected, changes users see, stored-data compatibility, checks run.

---

## Spec coverage

| Spec section | Tasks |
|---|---|
| The host's count, the line, `GESTA_ROW_LOG` | 1, 2, 3 |
| The state Worker | 4, 14 (Step 7), 15 (run 4) |
| The tally (`dev`) | 6, 7 |
| `usage` | 8, 9, 10, 11 (Step 2) |
| Rules: measured first, packed, gated, observed, cleaned up | 15, 16 |
| Runs 1 to 6 | 17, 18, 19, 20 |
| Verification, offline | 1–13, 14 (Step 1) |
| Verification, under `wrangler dev` | 14, 15 |
| Verification, on the account | 16–20 |
| Docs | 13, 21 |
| To verify while building | 9, 14 (Steps 3 and 6), 21 |

Beyond the spec, the plan adds three things:
- **The recorder's count** (Task 5). The recorder writes rows on every bank stage.
- **The `nothing_is_left_under_the_prefixes` check** (Task 11). It covers the daily REST listing.
- **`the_analytics_schema_on_cloudflare`** (Task 9). Run again, it shows schema drift.
