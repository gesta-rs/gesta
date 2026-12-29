//! In-process object delivery. The source owns the plan; only the receiver can decide
//! whether a failed batch rolled back and can be retried as individual messages.

use gesta_core::{Control, Message, ObjectKind};
use gesta_host::{
    DeliverResponse, HostError, ItemOutcome, LaneReport, Note, Object,
    driver::delivery::{self, Call, Receive},
};

use crate::{Native, Pass, barrier, failure, now};

fn overloaded(error: &HostError) -> bool {
    matches!(error, HostError::Answered { status: 503, defer: Some(_), .. })
}

// Unlike a protocol refusal, capacity exhaustion and a lost commit answer are not
// answers from the target. Preserve any earlier answers, including saga outcomes.
fn interrupted(call: Call<'_>, mut prefix: DeliverResponse, error: HostError) -> LaneReport {
    if overloaded(&error) {
        prefix.outcomes.push(ItemOutcome::Unavailable { error: error.to_string() });
        call.report(Ok(prefix))
    } else {
        call.interrupted(prefix, error.to_string())
    }
}

impl Native {
    pub(crate) fn receive_one(
        &self,
        object: &Object,
        message: &Message,
    ) -> Result<Note, HostError> {
        let address = object.address();
        // An unlisted leaf answers a pass in the reply. Close still needs a durable fence.
        if address.kind == ObjectKind::Directory
            && matches!(message, Message::Control { control: Control::Pass { .. } })
            && !self.limits.directory.is_inner(&address.key)
            && !self.stage.allocated(object.name())?
        {
            return self.inspect_unallocated(object, |db, object| {
                let answer = object.receive(db, message, now())?;
                if answer.alarm.is_some() {
                    return Err(failure("unallocated directory leaf requested an alarm"));
                }
                Ok(answer.value)
            });
        }
        self.tx(object.name(), |db, object| object.receive(db, message, now()))
    }
}

impl Pass {
    pub(crate) async fn deliver_object(&self, call: Call<'_>) -> LaneReport {
        let target = &call.lane.target;
        let object = match self.host.object(target) {
            Ok(object) => object,
            Err(HostError::UnknownObject(name)) => {
                return call.report(Ok(DeliverResponse {
                    outcomes: vec![ItemOutcome::not_hosted(&name)],
                }));
            }
            Err(error) => {
                return interrupted(call, DeliverResponse { outcomes: Vec::new() }, error);
            }
        };
        let mut interruption = None;
        let mut receive = Receive::start(&call.lane.items, object.takes_batches(), |items| {
            let messages = delivery::messages(items);
            match self.host.tx(target, |db, object| object.receive_batch(db, &messages, now())) {
                Ok(notes) => {
                    barrier("target-applied");
                    Ok(notes)
                }
                Err(error)
                    if overloaded(&error) || matches!(error, HostError::Unreachable { .. }) =>
                {
                    // Returning a short batch stops Receive from replaying an uncertain commit.
                    interruption = Some(error);
                    Ok(Vec::new())
                }
                Err(error) => Err(error),
            }
        });
        if let Some(error) = interruption {
            return interrupted(call, receive.finish(), error);
        }
        while let Some(item) = receive.next_item() {
            let received = match &item.message {
                Message::Decide { decision, payload, meta } => {
                    self.host.deliver_decide(target, decision, payload, meta).await
                }
                message => self.host.receive_one(&object, message),
            };
            match received {
                Ok(note) => {
                    if matches!(item.message, Message::Decided { .. }) {
                        barrier("verdict-applied");
                    }
                    barrier("target-applied");
                    receive.accept(note);
                }
                Err(error)
                    if overloaded(&error) || matches!(error, HostError::Unreachable { .. }) =>
                {
                    return interrupted(call, receive.finish(), error);
                }
                Err(error) => {
                    if receive.refuse(Ok(&object), &error).is_some() {
                        // A fold error may contain another stream's event or command body.
                        eprintln!(
                            "{target}: refused delivery {} from {}; diagnostic withheld",
                            item.id, call.from
                        );
                    }
                }
            }
        }
        call.report(Ok(receive.finish()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gesta_host::{DeliverItem, Lane};

    #[test]
    fn interrupted_prefix_keeps_saga_reply_and_only_overload_waives_attempt() {
        let lane = Lane {
            target: "target".into(),
            items: [3, 9, 10]
                .map(|id| DeliverItem { id, message: Message::Forget { subject: id.to_string() } })
                .into(),
            narrow: false,
            rewrites: 2,
        };
        let busy = HostError::Answered {
            object: lane.target.clone(),
            status: 503,
            error: "busy".into(),
            retryable: true,
            defer: Some(1000),
        };
        let lost = HostError::Unreachable { object: lane.target.clone(), error: "lost".into() };
        for (error, unavailable) in [(busy, true), (lost, false)] {
            let prefix = DeliverResponse {
                outcomes: vec![ItemOutcome::from_note(Note::Rejected {
                    command: "send".into(),
                    rejection: false.into(),
                })],
            };
            let report = interrupted(Call { from: "source", lane: &lane }, prefix, error);
            assert_eq!(report.delivered, [3]);
            assert_eq!(report.outcomes.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [3]);
            let failure = report.failure.unwrap();
            assert_eq!(failure.id, 9);
            assert!(failure.retryable && !failure.answered);
            assert_eq!(failure.unavailable, unavailable);
        }
    }
}
