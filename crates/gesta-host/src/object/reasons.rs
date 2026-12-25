//! What is said of an error that can quote an event, in fixed words.
//!
//! Why a rewrite failed: [`stopped`], [`refused`] and [`dead_letter`].
//!
//! A rewrite's input, and the error of one that fails, can quote what it was to erase: a panic's
//! text, a value that does not decode, a view key. Once it has ended, only the instance keeps the
//! error, in its own record, for the retention window. What outlives that and no erasure reaches
//! (dead letters, a run's report) is told in the words below.
//!
//! Why an event was not delivered: a consumer's error can quote the event, or any other it holds.
//! One that holds events of other instances, a view key or a saga, keeps its words to itself: the
//! source hears [`IN_LOG`]. Of any other, only the source keeps the error. Copies elsewhere say
//! [`AT_SOURCE`], and a rewrite of the source's history leaves [`LEFT_OUT`] in its place.

use gesta_core::{Control, Json, KitError, LaneEvent, Message, Outcome, RewriteFailure};

use crate::HostError;

/// How the error of a rewrite that a panic stopped begins. The panic's own text follows.
pub(super) const PANICKED: &str = "the rewrite panicked: ";

/// How the error of a rewrite that this build cannot finish ends: it does not declare a consumer
/// or a compaction whose copies have to be told.
pub(super) const SEND_AGAIN: &str = "then send this again under a new id";

/// What refuses a delete of an aggregate not declared `.deletable()`.
pub(super) const NOT_DELETABLE: &str = "a delete: it is not deletable";

/// In place of an error about a source's events, once a rewrite changed its history.
pub(super) const LEFT_OUT: &str = "left out: the history was rewritten since";

/// What a projection's status object is told of a database that refuses a rewrite's or a delete's
/// batch. The database's own words can quote what is to be erased, and it holds that still.
pub(super) const NOT_ERASED: &str = "the database refused a rewrite's or a delete's batch, and \
     still holds what it erases: see the Worker's log";

/// The words databases say of any SQL, kept by [`not_erased`].
const SAID: [&str; 48] = [
    "a",
    "already",
    "ambiguous",
    "argument",
    "arguments",
    "at",
    "bad",
    "check",
    "column",
    "columns",
    "constraint",
    "d1_error",
    "does",
    "duplicate",
    "error",
    "exist",
    "exists",
    "failed",
    "for",
    "foreign",
    "function",
    "has",
    "in",
    "input",
    "invalid",
    "json",
    "key",
    "missing",
    "named",
    "near",
    "no",
    "not",
    "null",
    "number",
    "of",
    "offset",
    "operator",
    "or",
    "path",
    "relation",
    "sqlite_error",
    "such",
    "syntax",
    "table",
    "type",
    "unique",
    "value",
    "violates",
];

/// What the log is told of `error`, a database's refusal of the batch of `item` (as
/// [`crate::projections`] names it) that erases something: logs are kept where no erasure reaches.
/// Any error can quote a value, one about the SQL too (`syntax error in tsquery: "…"`). So only
/// words of the batch's own SQL (`sql`, which holds no value: they are bound) and of [`SAID`] are
/// kept, and the code a `postgres` error starts with. What is not about `item` is the platform's.
pub(super) fn not_erased(item: &str, error: &str, sql: &[&str], postgres: bool) -> String {
    let Some(said) = error.strip_prefix(item).and_then(|rest| rest.strip_prefix(": ")) else {
        return error.into();
    };
    let part = |c: char| c.is_alphanumeric() || c == '_';
    let known: std::collections::BTreeSet<String> =
        sql.iter().flat_map(|sql| sql.split(|c| !part(c))).map(str::to_lowercase).collect();
    let mut kept = format!("{item}: ");
    let mut said = said;
    if postgres
        && let Some((code, rest)) = said.split_once(": ")
        && code.len() == 5
        && code.chars().all(|c| c.is_ascii_digit() || c.is_ascii_uppercase())
    {
        kept.push_str(code);
        kept.push_str(": ");
        said = rest;
    }
    // Words, and what is between them, in turn.
    while !said.is_empty() {
        let (word, rest) = said.split_at(said.find(|c| !part(c)).unwrap_or(said.len()));
        let (between, next) = rest.split_at(rest.find(part).unwrap_or(rest.len()));
        let lower = word.to_lowercase();
        match word.is_empty() || SAID.contains(&lower.as_str()) || known.contains(&lower) {
            true => kept.push_str(word),
            false => kept.push('…'),
        }
        kept.extend(between.chars().map(|c| if c.is_ascii() { c } else { '…' }));
        said = next;
    }
    kept
}

/// In place of an event's dead letter's error, wherever else it is told that the event never came.
pub(super) const AT_SOURCE: &str = "see its source's dead letters";

/// In place of an error that can quote another instance than the one it is told
/// ([`super::Object::refusal`]), or that a view key's own dead letter would keep
/// ([`super::Object::take_refused`]).
pub(super) const IN_LOG: &str = "refused: see the Worker's log";

/// Whether the refusal of a delivery at `object` can quote an event or a state. Not one that
/// names only parts of the model, `object` itself and numbers. An error not listed here can.
pub(super) fn quotes(object: &str, error: &HostError) -> bool {
    match error {
        HostError::Identity { .. }
        | HostError::SchemaTooNew { .. }
        | HostError::Kit(
            KitError::UnknownSource { .. }
            | KitError::Revision { .. }
            | KitError::UndeclaredSagaSend { .. }
            | KitError::UndeclaredDecision { .. }
            | KitError::UndeclaredRewrite { .. },
        ) => false,
        HostError::UnknownObject(named)
        | HostError::WrongMessage { object: named, .. }
        | HostError::SplitChanged { object: named, .. }
        | HostError::NotSplit { object: named, .. } => named != object,
        // Its state or its commit, and not a message to another object, whose key can be data.
        HostError::TooLarge { what, .. } => !what.starts_with(object),
        _ => true,
    }
}

/// What [`stopped`] says.
const REASONS: [&str; 4] = [
    "a handler panicked",
    "an event would move to other view keys",
    "a consumer that may hold copies is not declared",
    "an event could not be rewritten",
];

/// Any refusal whose own text may not be kept.
const REFUSED: &str = "it was refused, with an error that can quote its input";

/// Why `rewrite` stopped with `error`, or with what this said of it before.
pub(super) fn stopped(rewrite: &str, error: &str) -> &'static str {
    let [panicked, moved, undeclared, other] = REASONS;
    // First: a panic's text can be anything, the other forms included.
    if error.starts_with(PANICKED) {
        panicked
    } else if error.starts_with(&format!("rewrite {rewrite} moves event ")) {
        moved
    } else if error.ends_with(SEND_AGAIN) {
        undeclared
    } else {
        REASONS.into_iter().find(|reason| *reason == error).unwrap_or(other)
    }
}

/// Take out the error `message` tells another object of: that a lane is in trouble, or that an
/// event never came. Whether there was one.
pub(super) fn blank(message: &mut Message) -> bool {
    let (error, words) = match message {
        Message::Lane {
            event: LaneEvent::Stopped { error, .. } | LaneEvent::BreakerOpened { error },
            ..
        } => (error, LEFT_OUT),
        // Only a build before this one put the error itself in it.
        Message::Skipped { error, .. } => (error, AT_SOURCE),
        _ => return false,
    };
    if error == words {
        return false;
    }
    *error = words.into();
    true
}

/// Why a rewrite was refused before it began. An error that names only parts of the model and the
/// instance says so itself.
pub(super) fn refused(error: &HostError) -> String {
    match error {
        HostError::Undeclared { .. }
        | HostError::WrongMessage { .. }
        | HostError::UnknownObject(_)
        | HostError::Kit(KitError::UnknownRewrite { .. }) => error.to_string(),
        _ => REFUSED.into(),
    }
}

/// What a dead letter keeps of `body`, which `target` failed to take with `error`, and of that
/// error, if it is a rewrite, the outcome of one or a rewrite run's pass: neither its input nor an
/// error that can quote it. `None` for any other message, which is kept whole. A `retryable`
/// failure is the platform's, and so is its text.
pub(super) fn dead_letter(
    target: &str,
    body: &str,
    error: &str,
    retryable: bool,
) -> Option<(Message, String)> {
    let (message, reason) = match serde_json::from_str(body).ok()? {
        Message::Rewrite { rewrite, id, .. } => {
            let reason = refusal(target, &rewrite, error);
            (Message::Rewrite { rewrite, input: Json::Null, id }, reason)
        }
        Message::Outcome { command, payload, outcome } => {
            let rewrite = gesta_core::rewrite_of_outcome(&command)?;
            let outcome = match outcome {
                Outcome::Rejected { rejection } => {
                    let failure = serde_json::from_value::<RewriteFailure>(rejection).ok();
                    let error = failure.as_ref().map_or("", |failure| &failure.error);
                    let changed = failure.as_ref().map_or(0, |failure| failure.changed);
                    let error = stopped(rewrite, error);
                    let rejection = serde_json::json!({ "error": error, "changed": changed });
                    Outcome::Rejected { rejection }
                }
                accepted => accepted,
            };
            let payload = serde_json::json!({ "id": payload.get("id"), "input": Json::Null });
            let reason = unheard(error).to_string();
            (Message::Outcome { command, payload, outcome }, reason)
        }
        Message::Control {
            control: Control::Pass { target: consumer, pass, from, go, input: _, served },
        } => {
            // A backfill's pass has no input.
            let (rewrite, _) = gesta_core::rewrite_of_target(&consumer)?;
            let reason = refusal(target, rewrite, error);
            let input = Json::Null;
            let control = Control::Pass { target: consumer, pass, from, go, input, served };
            (Message::Control { control }, reason)
        }
        // Listed one by one, so that a new message is decided on here. A `Recall` holds a
        // rewrite's input too, and is sent until it is taken (`Object::must_retry`).
        Message::Event { .. }
        | Message::Command { .. }
        | Message::Decide { .. }
        | Message::Forget { .. }
        | Message::Enqueue { .. }
        | Message::Project { .. }
        | Message::RewriteProject { .. }
        | Message::Sink { .. }
        | Message::RewriteSink { .. }
        | Message::Lane { .. }
        | Message::Skipped { .. }
        | Message::Control { .. }
        | Message::Timeout { .. }
        | Message::Decided { .. }
        | Message::Rewritten { .. }
        | Message::Recall { .. } => return None,
    };
    Some((message, if retryable { error.to_string() } else { reason }))
}

/// [`refused`], of an error that crossed the wire as text: kept only if it is, word for word, one
/// that names no data.
fn refusal(target: &str, rewrite: &str, error: &str) -> String {
    let plain = [
        HostError::Kit(KitError::UnknownRewrite { rewrite: rewrite.into() }),
        HostError::UnknownObject(target.into()),
        HostError::WrongMessage { object: target.into(), message: NOT_DELETABLE },
    ];
    match plain.iter().any(|plain| plain.to_string() == error) {
        true => error.into(),
        false => REFUSED.into(),
    }
}

/// Why a saga's step failed that was to hear a rewrite's outcome.
fn unheard(error: &str) -> &'static str {
    match error.starts_with("panicked: ") {
        true => "the saga's handler panicked",
        false => "the saga could not hear the outcome",
    }
}

#[cfg(test)]
mod tests {
    use gesta_core::SendMeta;
    use serde_json::json;

    use super::*;

    const TARGET: &str = "Test.agg:Ledger/a";

    /// Whatever kind of error it is, a word of it is kept only if the SQL or gesta's own list has it.
    #[test]
    fn a_refused_erasure_is_logged_without_any_word_of_a_value() {
        let item = "Rows event 1 of Jar/a: no such column: b";
        let sql = ["UPDTE rows SET n = n - ?2 WHERE totl = ?1", "UPDATE rows SET v = f($1)"];
        for (postgres, error, logged) in [
            (false, "no such column: totl", "no such column: totl"),
            (
                false,
                "D1_ERROR: no such column: totl at offset 9: SQLITE_ERROR",
                "D1_ERROR: no such column: totl at offset …: SQLITE_ERROR",
            ),
            (false, "near \"UPDTE\": syntax error", "near \"UPDTE\": syntax error"),
            (false, "no such column: secret", "no such column: …"),
            (false, "bad JSON path: 'secret-é😀7'", "bad JSON path: '…-………'"),
            (
                true,
                "42703: column \"totl\" does not exist",
                "42703: column \"totl\" does not exist",
            ),
            (true, "42601: syntax error in tsquery: \"secret\"", "42601: syntax error in …: \"…\""),
            (false, "42601: secret", "…: …"),
        ] {
            let said = super::not_erased(item, &format!("{item}: {error}"), &sql, postgres);
            assert_eq!(said, format!("{item}: {logged}"));
        }
        let platform = "D1 binding DB: missing";
        assert_eq!(super::not_erased(item, platform, &sql, false), platform);
    }

    /// Each way a rewrite stops has its own words, and none quotes the error.
    #[test]
    fn a_stopped_rewrites_reason_is_one_of_four_fixed_sentences() {
        let moves = KitError::RewriteMovesEvent {
            rewrite: "Redact".into(),
            stream: "Ledger/a".into(),
            seq: 7,
            from: vec!["view:ByEmail/ann@example.com".into()],
            to: vec![],
        };
        let absent = format!("view:Late may hold copies: declare or retire it, {SEND_AGAIN}");
        for (error, reason) in [
            (format!("{PANICKED}a note holds secret"), "a handler panicked"),
            (format!("{PANICKED}secret, {SEND_AGAIN}"), "a handler panicked"),
            (moves.to_string(), "an event would move to other view keys"),
            (absent, "a consumer that may hold copies is not declared"),
            (undecodable().to_string(), "an event could not be rewritten"),
            (String::new(), "an event could not be rewritten"),
        ] {
            assert_eq!(stopped("Redact", &error), reason, "{error}");
            assert_eq!(stopped("Redact", reason), reason, "said again");
        }
    }

    /// What domain code says and what does not decode is withheld, and so is an error that names
    /// another object. The rest says what is wrong with the model or the object.
    #[test]
    fn a_refusal_that_names_only_the_model_and_the_object_quotes_nothing() {
        const KEY: &str = "Test.view:Notes/all";
        let source = KitError::UnknownSource { consumer: "Notes".into(), aggregate: "Jar".into() };
        let send = KitError::UndeclaredSagaSend {
            saga: "Move".into(),
            aggregate: "Jar".into(),
            command: "Put".into(),
        };
        let large = |what: &str| HostError::TooLarge { what: what.into(), bytes: 2, limit: 1 };
        let wrong =
            |object: &str| HostError::WrongMessage { object: object.into(), message: "a command" };
        for (error, quoting) in [
            (HostError::Panicked("at secret".into()), true),
            (HostError::Corrupt("column 1: invalid type: string \"secret\"".into()), true),
            (undecodable(), true),
            (HostError::Kit(KitError::InvalidTimerKey { key: "secret".into(), bytes: 300 }), true),
            (large("a message to Test.agg:Jar/secret"), true),
            (wrong("Test.agg:Jar/secret"), true),
            (large("Test.view:Notes/all state"), false),
            (wrong(KEY), false),
            (HostError::UnknownObject(KEY.into()), false),
            (HostError::Kit(source), false),
            (HostError::Kit(send), false),
        ] {
            assert_eq!(quotes(KEY, &error), quoting, "{error}");
        }
    }

    fn undecodable() -> HostError {
        HostError::Kit(KitError::Decode {
            what: "Redact input".into(),
            error: "invalid type: string \"secret\", expected u64".into(),
        })
    }

    /// A refusal is kept as it is only if it names no data, given as an error or as its text.
    #[test]
    fn a_refusal_is_kept_only_if_it_names_no_data() {
        let body = |rewrite: &str| {
            let input = json!({ "word": "secret" });
            serde_json::to_string(&Message::Rewrite {
                rewrite: rewrite.into(),
                input,
                id: "1".into(),
            })
            .unwrap()
        };
        for (error, kept) in [
            (HostError::Kit(KitError::UnknownRewrite { rewrite: "Redact".into() }), true),
            (HostError::UnknownObject(TARGET.into()), true),
            (HostError::WrongMessage { object: TARGET.into(), message: NOT_DELETABLE }, true),
            (undecodable(), false),
            (HostError::Panicked("no rewrite Redact: secret".into()), false),
        ] {
            let text = error.to_string();
            let expected = if kept { text.as_str() } else { REFUSED };
            assert_eq!(refused(&error), expected);
            let (message, reason) = dead_letter(TARGET, &body("Redact"), &text, false).unwrap();
            assert_eq!(reason, expected);
            assert!(!format!("{message:?}").contains("secret"), "{message:?}");
        }
        // The platform's own failures are told as they are.
        let (_, reason) = dead_letter(TARGET, &body("Redact"), "unreachable", true).unwrap();
        assert_eq!(reason, "unreachable");
    }

    /// A saga's step: what it was to hear is kept, but for the input and the failure's text.
    #[test]
    fn a_dead_outcome_keeps_the_instance_and_the_count() {
        let command = gesta_core::outcome_name("Ledger", "Redact");
        let payload = json!({ "id": "a", "input": { "word": "secret" } });
        let rejection = json!({ "error": format!("{PANICKED}secret"), "changed": 3 });
        let done = json!({ "stream": "Ledger/a", "rewrite_id": "1", "changed": 4 });
        for (outcome, kept) in [
            (
                Outcome::Rejected { rejection },
                json!({ "type": "rejected",
                        "rejection": { "error": "a handler panicked", "changed": 3 } }),
            ),
            (
                Outcome::Accepted { reply: done.clone(), hlc: 0, marks: Vec::new() },
                json!({ "type": "accepted", "reply": done }),
            ),
        ] {
            let sent =
                Message::Outcome { command: command.clone(), payload: payload.clone(), outcome };
            let body = serde_json::to_string(&sent).unwrap();
            for (error, words) in [
                ("panicked: at secret", "the saga's handler panicked"),
                ("cannot decode Heard state: \"secret\"", "the saga could not hear the outcome"),
            ] {
                let (message, reason) =
                    dead_letter("Test.saga:Sweeper/s", &body, error, false).unwrap();
                assert_eq!(reason, words);
                let message = serde_json::to_value(message).unwrap();
                assert_eq!(message["payload"], json!({ "id": "a", "input": null }));
                assert_eq!(message["outcome"], kept);
            }
        }
    }

    /// A rewrite run's pass: what it asked of whom is kept, but for the input. A backfill's pass has
    /// none, and is kept whole.
    #[test]
    fn a_dead_pass_of_a_rewrite_run_keeps_no_input() {
        let pass = |target: &str, input: Json| {
            let from = "Test.dir:Ledger/".into();
            let (pass, go, served) = (1, false, 7);
            let control = Control::Pass { target: target.into(), pass, from, go, input, served };
            Message::Control { control }
        };
        let sent = pass("rewrite:Redact.r1", json!({ "word": "secret" }));
        let body = serde_json::to_string(&sent).unwrap();
        for (error, retryable, words) in [
            ("injected fault: acknowledgement lost", true, "injected fault: acknowledgement lost"),
            ("panicked: at secret", false, REFUSED),
        ] {
            let kept = dead_letter(TARGET, &body, error, retryable).unwrap();
            assert_eq!(kept, (pass("rewrite:Redact.r1", Json::Null), words.into()));
        }
        let backfill = serde_json::to_string(&pass("view:Notes", Json::Null)).unwrap();
        assert_eq!(dead_letter(TARGET, &backfill, "panicked: plain", false), None);
    }

    /// What tells another object of an error loses it, once, whichever build stored it. What
    /// carries none is as it was.
    #[test]
    fn an_error_told_to_another_object_is_taken_out_once() {
        let source = gesta_core::StreamId::new("Ledger", "a");
        let lane = |event| Message::Lane {
            projection: "Index".into(),
            source: source.clone(),
            lane: "d1:DB".into(),
            event,
            at: 7,
        };
        let skipped = |error: &str| Message::Skipped {
            source: source.clone(),
            seq: 1,
            error: error.into(),
            projection: None,
        };
        let quoting = || "panicked: at secret".to_string();
        let left_out = || LEFT_OUT.to_string();
        for (mut message, blanked) in [
            (
                lane(LaneEvent::Stopped { seq: 1, error: quoting() }),
                lane(LaneEvent::Stopped { seq: 1, error: left_out() }),
            ),
            (
                lane(LaneEvent::BreakerOpened { error: quoting() }),
                lane(LaneEvent::BreakerOpened { error: left_out() }),
            ),
            (skipped(&quoting()), skipped(AT_SOURCE)),
        ] {
            assert!(blank(&mut message));
            assert_eq!(message, blanked);
            assert!(!blank(&mut message), "there is nothing left to take out");
        }
        let mut resumed = lane(LaneEvent::Resumed);
        assert!(!blank(&mut resumed));
        assert_eq!(resumed, lane(LaneEvent::Resumed));
    }

    /// Any other message is kept whole: it is sent again from its dead letter.
    #[test]
    fn a_command_and_its_outcome_are_kept_whole() {
        let payload = json!({ "text": "plain" });
        let command = Message::Command {
            command: "Note".into(),
            payload: payload.clone(),
            meta: SendMeta::default(),
        };
        let outcome = Outcome::Rejected { rejection: json!("no") };
        let heard = Message::Outcome { command: "Note".into(), payload, outcome };
        for message in [command, heard] {
            let body = serde_json::to_string(&message).unwrap();
            assert_eq!(dead_letter(TARGET, &body, "panicked: plain", false), None);
        }
        assert_eq!(dead_letter(TARGET, "not JSON", "corrupt", false), None);
    }
}
