//! A lane is addressed and answered against the same plan. Only the receiver can split a
//! rolled-back batch into singles. A missing reply never triggers a second send here.

use gesta_core::{BindingKind, Dialect, Message, Millis, Model, Target};
use serde::Serialize;

use crate::{
    DeliverItem, DeliverResponse, HostError, ItemOutcome, Lane, LaneFailure, LaneReport, Note,
    Object, Refusal,
};

/// One platform effect for a planned lane.
pub enum Route<'a> {
    Object(Call<'a>),
    Queue(String),
    Sqlite(String),
    Postgres(String),
    Sink,
    Keeper,
    Unknown,
}

/// Resolve with the sender's build, which may differ from the receiver's during a rollout.
pub fn route<'a>(model: &Model, from: &'a str, lane: &'a Lane) -> Route<'a> {
    match model.parse_target(&lane.target) {
        Some(Target::Object(_)) => Route::Object(Call { from, lane }),
        Some(Target::Binding { kind: BindingKind::Queue, name }) => Route::Queue(name),
        Some(Target::Binding { kind: BindingKind::Sql(Dialect::Sqlite), name }) => {
            Route::Sqlite(name)
        }
        Some(Target::Binding { kind: BindingKind::Sql(Dialect::Postgres), name }) => {
            Route::Postgres(name)
        }
        Some(Target::Sink(_)) => Route::Sink,
        Some(Target::Keeper(_)) => Route::Keeper,
        Some(Target::Binding { kind: BindingKind::BlobStore | BindingKind::Secret, .. }) | None => {
            Route::Unknown
        }
    }
}

pub fn unknown(lane: &Lane) -> LaneReport {
    LaneReport::failed(lane, format!("unknown target {}", lane.target), false)
}

/// A borrowed [`crate::DeliverRequest`]. In-process calls read the lane directly.
#[derive(Serialize)]
pub struct Request<'a> {
    from: &'a str,
    items: &'a [DeliverItem],
}

pub struct Call<'a> {
    pub from: &'a str,
    pub lane: &'a Lane,
}

/// A refusal is an answer. Overload, lost transport and invalid replies are not.
#[derive(Debug)]
pub enum CallError {
    Refused { status: u16, error: String, retryable: bool, defer: Option<Millis> },
    Overloaded(String),
    Transport(String),
    Invalid(String),
}

impl Call<'_> {
    pub fn request(&self) -> Request<'_> {
        Request { from: self.from, items: &self.lane.items }
    }

    /// `from_outcomes` pairs in plan order and stops at either the first failure or the end
    /// of the request. An unanswered suffix supplies neither acknowledgements nor saga replies.
    pub fn report(self, result: Result<DeliverResponse, CallError>) -> LaneReport {
        match result {
            Ok(response) => LaneReport::from_outcomes(self.lane, &response.outcomes),
            Err(CallError::Overloaded(error)) => LaneReport::unavailable(self.lane, error),
            Err(CallError::Transport(error)) => LaneReport::failed(self.lane, error, true),
            Err(CallError::Invalid(error)) => LaneReport::failed(self.lane, error, false),
            Err(CallError::Refused { status, error, retryable, defer }) => {
                let outcome = ItemOutcome::Failed {
                    error: format!("{error} (status {status})"),
                    retryable,
                    defer,
                };
                LaneReport::from_outcomes(self.lane, &[outcome])
            }
        }
    }

    /// A transport may lose the next answer after a prefix reached the sender. Unlike a
    /// refusal, the interruption says nothing about what the receiver committed.
    pub fn interrupted(self, prefix: DeliverResponse, error: String) -> LaneReport {
        let mut report = LaneReport::from_outcomes(self.lane, &prefix.outcomes);
        if report.failure.is_none()
            && let Some(item) = self.lane.items.get(report.delivered.len())
        {
            report.failure = Some(LaneFailure {
                id: item.id,
                error,
                retryable: true,
                defer: None,
                unavailable: false,
                answered: false,
            });
        }
        report
    }
}

/// The receiver owns the prefix. No storage borrow survives a step, so a decision can await
/// other objects before recording its answer.
pub struct Receive<'a> {
    remaining: &'a [DeliverItem],
    outcomes: Vec<ItemOutcome>,
}

impl<'a> Receive<'a> {
    /// `batch` runs one local transaction. An error must mean rollback, except for Memory's
    /// post-commit diagnostic. A transport error belongs on the sending side, never here.
    pub fn start(
        items: &'a [DeliverItem],
        takes_batches: bool,
        batch: impl FnOnce(&[DeliverItem]) -> Result<Vec<Note>, HostError>,
    ) -> Self {
        let mut receive = Self { remaining: items, outcomes: Vec::with_capacity(items.len()) };
        if takes_batches && items.len() > 1 {
            match batch(items) {
                Ok(notes) => {
                    for note in notes {
                        if receive.next_item().is_none() {
                            break;
                        }
                        receive.accept(note);
                    }
                    // A transport can have sent only a prefix. Do not apply the rest as singles.
                    receive.remaining = &[];
                }
                Err(error @ HostError::Healed { .. }) => {
                    receive.push(ItemOutcome::from_error(&error));
                }
                Err(_) => {} // Rolled back: start again with the first item.
            }
        }
        receive
    }

    pub fn next_item(&self) -> Option<&'a DeliverItem> {
        self.remaining.first()
    }

    pub fn accept(&mut self, note: Note) {
        self.push(ItemOutcome::from_note(note));
    }

    /// Return only the withheld diagnostic for the local log or journal.
    pub fn refuse(
        &mut self,
        object: Result<&Object, &HostError>,
        error: &HostError,
    ) -> Option<String> {
        let item = self.next_item()?;
        let Refusal { outcome, withheld } = match object {
            Ok(object) => object.refusal(&item.message, error),
            Err(error) => Refusal { outcome: ItemOutcome::from_error(error), withheld: None },
        };
        self.push(outcome);
        withheld
    }

    fn push(&mut self, outcome: ItemOutcome) {
        let Some((_, rest)) = self.remaining.split_first() else { return };
        self.remaining = if matches!(outcome, ItemOutcome::Delivered { .. }) { rest } else { &[] };
        self.outcomes.push(outcome);
    }

    pub fn finish(self) -> DeliverResponse {
        DeliverResponse { outcomes: self.outcomes }
    }
}

/// Adapt the wire items to the contiguous message slice required by `Object::receive_batch`.
pub fn messages(items: &[DeliverItem]) -> Vec<Message> {
    items.iter().map(|item| item.message.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lane() -> Lane {
        Lane {
            target: "test.target".into(),
            items: [7, 12, 20]
                .map(|id| DeliverItem { id, message: Message::Forget { subject: id.to_string() } })
                .into(),
            narrow: false,
            rewrites: 5,
        }
    }

    fn rejected() -> ItemOutcome {
        ItemOutcome::from_note(Note::Rejected { command: "buy".into(), rejection: false.into() })
    }

    #[test]
    fn borrowed_request_has_the_existing_delivery_wire_format() {
        let lane = lane();
        let call = Call { from: "sender", lane: &lane };
        let bytes = serde_json::to_vec(&call.request()).unwrap();
        let request: crate::DeliverRequest = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(request.from, call.from);
        assert_eq!(request.items, lane.items);
    }

    #[test]
    fn short_batch_reply_does_not_reapply_unanswered_suffix() {
        let lane = lane();
        let receive = Receive::start(&lane.items, true, |_| Ok(vec![Note::Applied]));
        assert!(receive.next_item().is_none());
        let report = Call { from: "sender", lane: &lane }.report(Ok(receive.finish()));
        assert_eq!(report.delivered, [7]);
        assert!(report.failure.is_none());
    }

    #[test]
    fn replies_after_failure_cannot_stage_saga_answers() {
        let lane = lane();
        let outcomes = vec![rejected(), ItemOutcome::failed("busy", true), rejected()];
        let report = Call { from: "sender", lane: &lane }.report(Ok(DeliverResponse { outcomes }));
        assert_eq!(report.delivered, [7]);
        assert_eq!(report.outcomes.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [7]);
        let failure = report.failure.unwrap();
        assert_eq!(failure.id, 12);
        assert!(failure.answered);
        assert_eq!(report.rewrites, 5);
    }

    #[test]
    fn excess_answers_cannot_acknowledge_future_rows() {
        let lane = lane();
        let outcomes = vec![rejected(); 4];
        let report = Call { from: "sender", lane: &lane }.report(Ok(DeliverResponse { outcomes }));
        assert_eq!(report.delivered, [7, 12, 20]);
        assert_eq!(report.outcomes.len(), 3);
    }

    #[test]
    fn rollback_restarts_at_head_and_loss_is_not_a_refusal() {
        let lane = lane();
        let mut receive = Receive::start(&lane.items, true, |_| Err(HostError::InvalidToken));
        assert_eq!(receive.next_item().unwrap().id, 7);
        receive.accept(Note::Duplicate);
        let report =
            Call { from: "sender", lane: &lane }.interrupted(receive.finish(), "lost".into());
        assert_eq!(report.delivered, [7]);
        let failure = report.failure.unwrap();
        assert_eq!(failure.id, 12);
        assert!(!failure.answered && failure.retryable);
    }
}
