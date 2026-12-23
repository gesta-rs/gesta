//! The row log's tally. With `GESTA_ROW_LOG` on, every call into a Durable Object that writes
//! rows logs a line, `{"gesta":"rows","object":…,"on":…,"rows":…,"alarms":…,"fresh":…}`. `dev`
//! turns the var on, relays wrangler's output through [`pipe`], and keeps the lines' totals in
//! `rows.json` beside the rendered config.

use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use std::thread;
use std::time::{Duration, Instant};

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
/// How long the relays may take to finish once the command has exited. A process the command
/// started may outlive it and hold its output open; `dev` ends without waiting for it.
const RELAY_GRACE: Duration = Duration::from_secs(5);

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
    /// By group (`agg:Account`, `view:Balances`, `recorder`), then by entry point (`fetch`,
    /// `alarm`, `socket`).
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
        let ons = self.by.entry(group(&line.object).to_owned()).or_default();
        let counts = ons.entry(line.on).or_default();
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
            "Rows written: {} rows and {} alarms ({} billed), over {} calls ({} an instance's \
             first).\n\n",
            thousands(self.rows),
            thousands(self.alarms),
            thousands(self.rows.saturating_add(self.alarms)),
            thousands(self.calls),
            thousands(self.fresh),
        );
        out.push_str(&format!(
            "{:<28} {:<6} {:>12} {:>8} {:>10}\n",
            "group", "on", "rows", "alarms", "calls"
        ));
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
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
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

/// Run `command` with stdin inherited. Relay its stdout to `out` and its stderr to `err` as they
/// arrive, unchanged, and count the rows lines among them into `dir`'s `rows.json`. The file is
/// written each [`WRITE_EVERY`] while lines arrive, and once more when the command exits.
pub(crate) fn pipe(
    command: Command,
    dir: &Path,
    out: impl Write + Send + 'static,
    err: impl Write + Send + 'static,
) -> std::io::Result<(ExitStatus, Tally)> {
    pipe_with_grace(command, dir, out, err, RELAY_GRACE)
}

/// [`pipe`], waiting at most `grace` for the relays once the command has exited.
fn pipe_with_grace(
    mut command: Command,
    dir: &Path,
    out: impl Write + Send + 'static,
    err: impl Write + Send + 'static,
    grace: Duration,
) -> std::io::Result<(ExitStatus, Tally)> {
    let file = Arc::new(Mutex::new(RowsFile::create(dir)?));
    let mut child =
        command.stdin(Stdio::inherit()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
    let (finished, relays_done) = mpsc::channel::<()>();
    let relays = [
        child.stdout.take().map(|from| relay(from, out, file.clone(), finished.clone())),
        child.stderr.take().map(|from| relay(from, err, file.clone(), finished.clone())),
    ]
    .into_iter()
    .flatten()
    .count();
    drop(finished);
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
    // Each relay reports when its stream ends. One still open after `grace` is left running.
    let deadline = Instant::now() + grace;
    for _ in 0..relays {
        let left = deadline.saturating_duration_since(Instant::now());
        if relays_done.recv_timeout(left).is_err() {
            break;
        }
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

/// Copy `from` to `to` as it arrives, counting each whole line; send on `finished` at the end.
fn relay(
    mut from: impl Read + Send + 'static,
    mut to: impl Write + Send + 'static,
    file: Arc<Mutex<RowsFile>>,
    finished: mpsc::Sender<()>,
) {
    // Detached: `pipe` waits for `finished`, never for the thread.
    let _detached = thread::spawn(move || {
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
        let _ = finished.send(());
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    const LINE: &str = r#"{"gesta":"rows","object":"Bank.view:Balances/a-1","on":"alarm","rows":14,"alarms":1,"fresh":false}"#;

    fn line(object: &str, on: &str, rows: u64, fresh: bool) -> String {
        format!(
            r#"{{"gesta":"rows","object":"{object}","on":"{on}","rows":{rows},"alarms":0,"fresh":{fresh}}}"#
        )
    }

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
        assert!(
            !tally.add_line(&line("x", "fetch", 1, false).replace("\"rows\":1", "\"rows\":-1"))
        );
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
            assert!(tally.add_line(&line(object, on, rows, true)));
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
            tally.add_line(&line(object, "fetch", rows, false));
        }
        let table = tally.table();
        let views = table.find("view:Balances").unwrap();
        let accounts = table.find("agg:Account").unwrap();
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
        let read = || {
            let text = std::fs::read_to_string(dir.join(ROWS_FILE)).unwrap();
            serde_json::from_str::<Tally>(&text).unwrap()
        };
        let mut file = RowsFile::create(&dir).unwrap();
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
    fn a_grandchild_holding_the_pipe_open_does_not_hold_up_the_end() {
        let dir = std::env::temp_dir().join(format!("gesta-grace-{}", std::process::id()));
        let mut command = Command::new("sh");
        // The background `sleep` inherits stdout and keeps it open after `sh` exits.
        command.args(["-c", &format!("sleep 15 & printf '%s\\n' '{LINE}'; exit 0")]);
        let started = std::time::Instant::now();
        let (status, tally) = pipe_with_grace(
            command,
            &dir,
            Shared::default(),
            Shared::default(),
            Duration::from_millis(300),
        )
        .unwrap();
        assert!(started.elapsed() < Duration::from_secs(10), "{:?}", started.elapsed());
        assert!(status.success());
        assert_eq!(tally.rows, 14);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn output_passes_through_unchanged_and_the_status_is_the_commands() {
        let dir = std::env::temp_dir().join(format!("gesta-pipe-{}", std::process::id()));
        let script = format!(
            "printf 'ready\\n'; printf '[wrangler:info] %s\\n' '{LINE}'; printf 'oops\\n' >&2; \
             printf 'no newline'; exit 3"
        );
        let mut command = Command::new("sh");
        command.args(["-c", &script]);
        let (out, err) = (Shared::default(), Shared::default());
        let (status, tally) = pipe(command, &dir, out.clone(), err.clone()).unwrap();
        assert_eq!(status.code(), Some(3));
        assert_eq!(out.text(), format!("ready\n[wrangler:info] {LINE}\nno newline"));
        assert_eq!(err.text(), "oops\n");
        assert_eq!((tally.rows, tally.alarms, tally.calls), (14, 1, 1));
        let text = std::fs::read_to_string(dir.join(ROWS_FILE)).unwrap();
        assert_eq!(serde_json::from_str::<Tally>(&text).unwrap(), tally);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
