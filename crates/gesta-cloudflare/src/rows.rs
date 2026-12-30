//! The row log (`GESTA_ROW_LOG`): what each call into an object wrote, one line per call, for
//! measuring a run. Every [`crate::DoSql`] the host builds adds its statements' rows to a
//! [`RowCount`], and every `setAlarm` adds one alarm. At the end of each call the host takes the
//! count and logs [`row_line`]. Totals are exact. Attribution to an entry point is approximate
//! when calls interleave across awaits.

use std::cell::Cell;

use gesta_core::{Address, Model, ObjectKind};
use gesta_host::observe::Declared;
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
    target: Option<(&Model, &Address)>,
    on: On,
    (rows, alarms): (u64, u64),
    fresh: bool,
) -> Option<String> {
    if rows == 0 && alarms == 0 && !fresh {
        return None;
    }
    // Never derive this label from a platform ID or by slicing the object name.
    let group = target.map(|(model, address)| {
        let name = match address.kind {
            ObjectKind::Directory => Declared::aggregate(model, &address.name).map(Declared::name),
            ObjectKind::Projection => {
                Declared::projection(model, &address.name).map(Declared::name)
            }
            ObjectKind::Relay => {
                model.consumer(ObjectKind::View, &address.name).map(|kit| kit.name())
            }
            _ => Declared::target(model, address).map(Declared::name),
        };
        format!("{}:{}", address.kind, name.unwrap_or("unknown"))
    });
    let object = group.as_deref().unwrap_or("unknown");
    serde_json::to_string(&RowLine { gesta: "rows", object, on, rows, alarms, fresh }).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_call_that_wrote_logs_one_json_line() {
        let line = row_line(None, On::Alarm, (14, 1), false);
        let expected = r#"{"gesta":"rows","object":"unknown","on":"alarm","rows":14,"alarms":1,"fresh":false}"#;
        assert_eq!(line.as_deref(), Some(expected));
    }

    #[test]
    fn a_quiet_call_logs_nothing_unless_it_is_the_instances_first() {
        assert_eq!(row_line(None, On::Fetch, (0, 0), false), None);
        let first = row_line(None, On::Socket, (0, 0), true).unwrap();
        assert!(first.ends_with(r#""on":"socket","rows":0,"alarms":0,"fresh":true}"#), "{first}");
    }

    #[test]
    fn hostile_names_and_keys_share_one_group() {
        let model = Model::builder("Probe").build().unwrap();
        for key in ["private-key", "private/key?after=secret"] {
            let target = Address::new(ObjectKind::Aggregate, "private-type", key);
            let line = row_line(Some((&model, &target)), On::Fetch, (1, 0), false).unwrap();
            let parsed: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_eq!(parsed["object"], "agg:unknown");
            assert!(!line.contains("private"));
        }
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
