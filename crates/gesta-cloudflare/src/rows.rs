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
pub(crate) fn row_line(
    object: &str,
    on: On,
    (rows, alarms): (u64, u64),
    fresh: bool,
) -> Option<String> {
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
