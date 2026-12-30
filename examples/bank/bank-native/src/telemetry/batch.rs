//! The SDK batch processors don't expose rejected records. Own admission so a full
//! queue can be distinguished from a batch the receiver never acknowledged.

use std::{
    sync::{
        Arc, OnceLock,
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError},
    },
    thread,
    time::{Duration, Instant},
};

use opentelemetry::{Context, InstrumentationScope};
use opentelemetry_sdk::{
    Resource,
    error::{OTelSdkError, OTelSdkResult},
    logs::{LogBatch, LogExporter, LogProcessor, SdkLogRecord},
    trace::{Span, SpanData, SpanExporter, SpanProcessor},
};

use super::{EXPORT, Loss, SHUTDOWN, scope};

const QUEUE: usize = 2048;
const BATCH: usize = 512;
const DELAY: Duration = Duration::from_secs(1);

enum Message<T> {
    Record(T),
    Flush { done: SyncSender<()>, stop: bool },
}

#[derive(Debug)]
pub(super) struct Processor<T> {
    tx: SyncSender<Message<T>>,
    loss: Arc<Loss>,
    last_start: Arc<OnceLock<Instant>>,
}

impl<T: Send + 'static> Processor<T> {
    fn new(
        loss: Arc<Loss>,
        export: impl FnMut(Vec<T>) -> OTelSdkResult + Send + 'static,
    ) -> Result<Self, String> {
        let (tx, rx) = mpsc::sync_channel(QUEUE);
        let worker = loss.clone();
        let last_start = Arc::new(OnceLock::new());
        let deadline = last_start.clone();
        thread::Builder::new()
            .name("bank-otlp".into())
            .spawn(move || drain(rx, &worker, &deadline, export))
            .map_err(|_| "cannot start telemetry exporter")?;
        Ok(Self { tx, loss, last_start })
    }

    fn enqueue(&self, data: T) {
        match self.tx.try_send(Message::Record(data)) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => self.loss.full(),
            Err(TrySendError::Disconnected(_)) => self.loss.abandoned(1),
        }
    }

    // Only the shutdown coordinator sends barriers. Never wait on a producer.
    fn flush(&self, timeout: Duration, stop: bool) -> OTelSdkResult {
        let deadline = Instant::now() + timeout;
        if stop {
            // Leave enough time for the last blocking request to finish.
            let _ = self.last_start.set(deadline - EXPORT);
        }
        let (done, ack) = mpsc::sync_channel(1);
        self.tx.send(Message::Flush { done, stop }).map_err(|_| OTelSdkError::AlreadyShutdown)?;
        ack.recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|_| OTelSdkError::Timeout(timeout))
    }
}

fn drain<T>(
    rx: Receiver<Message<T>>,
    loss: &Loss,
    last_start: &OnceLock<Instant>,
    mut export: impl FnMut(Vec<T>) -> OTelSdkResult,
) {
    let _suppress = Context::enter_telemetry_suppressed_scope();
    let mut batch = Vec::new();
    let mut deadline = Instant::now();
    loop {
        let next = if batch.is_empty() {
            rx.recv().map_err(|_| RecvTimeoutError::Disconnected)
        } else {
            rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
        };
        let barrier = match next {
            Ok(Message::Record(record)) => {
                if batch.is_empty() {
                    deadline = Instant::now() + DELAY;
                }
                batch.push(record);
                if batch.len() < BATCH && Instant::now() < deadline {
                    continue;
                }
                None
            }
            Ok(Message::Flush { done, stop }) => Some((done, stop)),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => return,
        };
        let count = batch.len();
        if count != 0 {
            if last_start.get().is_some_and(|limit| Instant::now() >= *limit) {
                loss.abandoned(count);
                batch.clear();
            } else if export(std::mem::take(&mut batch)).is_err() {
                loss.failed_batch(count);
            }
        }
        if let Some((done, stop)) = barrier {
            let _ = done.send(());
            if stop {
                return;
            }
        }
    }
}

pub(super) fn spans(
    mut exporter: opentelemetry_otlp::SpanExporter,
    resource: &Resource,
    loss: Arc<Loss>,
) -> Result<Processor<SpanData>, String> {
    exporter.set_resource(resource);
    Processor::new(loss, move |batch| pollster::block_on(exporter.export(batch)))
}

impl SpanProcessor for Processor<SpanData> {
    fn on_start(&self, _: &mut Span, _: &Context) {}

    fn on_end(&self, data: SpanData) {
        // A write or active step renames the provisional transaction span at
        // completion. Don't enqueue read-only probes for every job on every alarm.
        if data.span_context.is_sampled() && data.name != "gesta.object.transaction" {
            self.enqueue(data);
        }
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.flush(SHUTDOWN, false)
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.flush(timeout, true)
    }
}

pub(super) fn logs(
    mut exporter: opentelemetry_otlp::LogExporter,
    resource: &Resource,
    loss: Arc<Loss>,
) -> Result<Processor<SdkLogRecord>, String> {
    exporter.set_resource(resource);
    // The bridge supplies an anonymous logger. Only Gesta events pass its filter.
    let scope = scope();
    Processor::new(loss, move |batch| {
        let records: Vec<_> = batch.iter().map(|record| (record, &scope)).collect();
        pollster::block_on(exporter.export(LogBatch::new(&records)))
    })
}

impl LogProcessor for Processor<SdkLogRecord> {
    fn emit(&self, record: &mut SdkLogRecord, _: &InstrumentationScope) {
        self.enqueue(record.clone());
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.flush(SHUTDOWN, false)
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.flush(timeout, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stalled_export_drops_only_rejected_records_then_counts_terminal_failure_once() {
        let loss = Arc::new(Loss::default());
        let (started, stalled) = mpsc::sync_channel(1);
        let (resume, wait) = mpsc::sync_channel(1);
        let mut first = true;
        let processor = Processor::new(loss.clone(), move |batch| {
            assert!(batch.len() <= BATCH);
            if std::mem::take(&mut first) {
                started.send(batch.len()).unwrap();
                wait.recv_timeout(SHUTDOWN).unwrap();
                return Err(OTelSdkError::InternalFailure("unavailable".into()));
            }
            Ok(())
        })
        .unwrap();
        for _ in 0..BATCH {
            processor.enqueue(());
        }
        assert_eq!(stalled.recv_timeout(SHUTDOWN).unwrap(), BATCH);
        for _ in 0..QUEUE + 3 {
            processor.enqueue(());
        }
        assert_eq!(loss.snapshot(), (3, 0, 0));
        resume.send(()).unwrap();
        processor.flush(SHUTDOWN, true).unwrap();
        assert_eq!(loss.snapshot(), (3, BATCH as u64, 1));
    }
}
