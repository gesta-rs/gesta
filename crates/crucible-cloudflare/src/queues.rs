//! Queues: how an object's drain sends what policies enqueued, and how a Worker consumes it.
//!
//! A policy's `effects.enqueue(ALERTS, &alert)` stages a row in the policy object's outbox, in the
//! transaction that applies the event. The object's alarm sends the `queue:ALERTS` lane with
//! `send_batch`, deleting rows once the queue accepts them, so a message is sent at least once;
//! when an acknowledgement is lost it is sent again with the same [`Queued::id`]. Consumers dedupe
//! on that id ([`consume`] hands it to the handler for that).

use std::{future::Future, ops::Range, pin::pin, time::Duration};

use crucible_core::{Message, Queued};
use crucible_host::{ItemOutcome, Lane, LaneReport, Note};
use futures_util::future::{Either, select};
use serde::de::DeserializeOwned;
use worker::{Delay, Env, MessageBatch, MessageExt, console_error};

/// Most messages one `send_batch` takes.
const BATCH_MESSAGES: usize = 100;
/// Most bytes of message bodies one `send_batch` takes (the platform's limit is 256 KB; the margin
/// covers per-message overhead).
const BATCH_BYTES: usize = 240 * 1024;
/// Largest body sent (the platform's limit is 128 KB a message).
const MESSAGE_BYTES: usize = 120 * 1024;

/// Send `lane` (every item a [`Message::Enqueue`]) to the queue bound as `queue`, in as few
/// batches as the platform's limits allow, stopping at the first batch that fails.
pub(crate) async fn send_lane(
    env: &Env,
    queue: &str,
    lane: &Lane,
    timeout: Duration,
) -> LaneReport {
    let binding = match env.queue(queue) {
        Ok(binding) => binding,
        // A missing binding is a deployment mistake; retry, so fixing the binding recovers.
        Err(error) => {
            return LaneReport::failed(lane, format!("queue binding {queue}: {error}"), true);
        }
    };
    let mut messages = Vec::with_capacity(lane.items.len());
    let mut sizes = Vec::with_capacity(lane.items.len());
    for item in &lane.items {
        let Message::Enqueue { id, body, correlation_id } = &item.message else {
            return LaneReport::failed(lane, "a queue takes only enqueued messages", false);
        };
        let message =
            Queued { id: id.clone(), body: body.clone(), correlation_id: correlation_id.clone() };
        sizes.push(serde_json::to_string(&message).map_or(usize::MAX, |text| text.len()));
        messages.push(message);
    }
    let mut outcomes = Vec::with_capacity(messages.len());
    for range in batches(&sizes) {
        let Some(batch) = messages.get(range.clone()) else { break };
        if range.len() == 1 && sizes.get(range.start).is_some_and(|size| *size > MESSAGE_BYTES) {
            outcomes.push(ItemOutcome::Failed {
                error: format!("message too large for a queue (over {MESSAGE_BYTES} bytes)"),
                retryable: false,
            });
            break;
        }
        let send = binding.send_batch(batch.to_vec());
        match select(pin!(send), pin!(Delay::from(timeout))).await {
            Either::Left((Ok(()), _)) => {
                outcomes.extend(batch.iter().map(|_| ItemOutcome::Delivered { note: Note::Sent }));
            }
            Either::Left((Err(error), _)) => {
                outcomes.push(ItemOutcome::Failed {
                    error: format!("{queue}: {error}"),
                    retryable: true,
                });
                break;
            }
            Either::Right(((), _)) => {
                outcomes.push(ItemOutcome::Failed {
                    error: format!("{queue}: no answer in {} ms", timeout.as_millis()),
                    retryable: true,
                });
                break;
            }
        }
    }
    LaneReport::from_outcomes(lane, &outcomes)
}

/// Split messages of these sizes into consecutive batches within the platform's limits. A message
/// over the per-message limit gets a batch of its own (and is then refused, not sent).
fn batches(sizes: &[usize]) -> Vec<Range<usize>> {
    let mut batches = Vec::new();
    let (mut start, mut bytes) = (0, 0usize);
    for (index, size) in sizes.iter().enumerate() {
        let full = index - start == BATCH_MESSAGES || bytes.saturating_add(*size) > BATCH_BYTES;
        if index > start && (full || *size > MESSAGE_BYTES) {
            batches.push(start..index);
            (start, bytes) = (index, 0);
        }
        bytes = bytes.saturating_add(*size);
        if *size > MESSAGE_BYTES {
            batches.push(index..index + 1);
            (start, bytes) = (index + 1, 0);
        }
    }
    if start < sizes.len() {
        batches.push(start..sizes.len());
    }
    batches
}

/// Handle a batch of messages that policies enqueued, one at a time: a message is acknowledged
/// once `handle` succeeds and retried (by the queue, with its backoff) when it fails. A message
/// that does not decode as a [`Queued<M>`] is logged and acknowledged: retrying cannot fix it.
///
/// Queues deliver at least once, so `handle` may see a message again; [`Queued::id`] is the same
/// each time. Make the handler idempotent with it, e.g. `INSERT … ON CONFLICT (id) DO NOTHING`.
///
/// ```ignore
/// #[event(queue)]
/// async fn queue(batch: MessageBatch<serde_json::Value>, env: Env, _: Context) -> Result<()> {
///     crucible_cloudflare::consume(batch, |alert: Queued<Alert>| record(&env, alert)).await;
///     Ok(())
/// }
/// ```
pub async fn consume<M, F, Fut, E>(batch: MessageBatch<serde_json::Value>, handle: F)
where
    M: DeserializeOwned,
    F: Fn(Queued<M>) -> Fut,
    Fut: Future<Output = Result<(), E>>,
    E: std::fmt::Display,
{
    let queue = batch.queue();
    let messages = match batch.messages() {
        Ok(messages) => messages,
        Err(error) => {
            console_error!("{queue}: cannot read the batch: {error}");
            batch.retry_all();
            return;
        }
    };
    for message in messages {
        let queued = match serde_json::from_value::<Queued<M>>(message.body().clone()) {
            Ok(queued) => queued,
            Err(error) => {
                console_error!("{queue}: dropping message {}: {error}", message.id());
                message.ack();
                continue;
            }
        };
        let id = queued.id.clone();
        match handle(queued).await {
            Ok(()) => message.ack(),
            Err(error) => {
                console_error!("{queue}: message {id} failed (will retry): {error}");
                message.retry();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(clippy::single_range_in_vec_init)]
    fn batches_respect_count_and_size_limits() {
        assert_eq!(batches(&[]), Vec::<Range<usize>>::new());
        assert_eq!(batches(&[10; 3]), [0..3]);
        assert_eq!(batches(&[10; 128]), [0..100, 100..128]);
        // 100 KB each: two fit in 240 KB, a third does not.
        let kb = 1024;
        assert_eq!(batches(&[100 * kb; 5]), [0..2, 2..4, 4..5]);
        // An oversized message is alone, so the ones around it still go.
        assert_eq!(batches(&[10, 200 * kb, 10, 10]), [0..1, 1..2, 2..4]);
        assert_eq!(batches(&[200 * kb]), [0..1]);
    }
}
