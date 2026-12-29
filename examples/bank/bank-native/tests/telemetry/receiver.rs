//! Loopback OTLP/HTTP collector. A blocking SDK flush must not starve the receiver.

use std::{cell::RefCell, net::TcpListener, rc::Rc, thread};

use gesta_native::http::{Request, Response, body, error, serve};
use opentelemetry_proto::tonic::{
    collector::{
        logs::v1::ExportLogsServiceRequest, metrics::v1::ExportMetricsServiceRequest,
        trace::v1::ExportTraceServiceRequest,
    },
    logs::v1::LogRecord,
    metrics::v1::Metric,
    resource::v1::Resource,
    trace::v1::Span,
};
use prost::Message;
use tokio::{runtime::Builder, sync::oneshot, task::LocalSet};

#[derive(Default)]
pub struct Records {
    pub spans: Vec<Span>,
    pub logs: Vec<LogRecord>,
    pub metrics: Vec<Metric>,
    pub resources: Vec<Resource>,
    pub wire: Vec<Vec<u8>>,
    invalid: bool,
}

impl Records {
    fn decode(&mut self, path: &str, bytes: &[u8]) -> Option<()> {
        match path {
            "/v1/traces" => {
                for batch in ExportTraceServiceRequest::decode(bytes).ok()?.resource_spans {
                    self.resources.push(batch.resource?);
                    for scope in batch.scope_spans {
                        self.spans.extend(scope.spans);
                    }
                }
            }
            "/v1/logs" => {
                for batch in ExportLogsServiceRequest::decode(bytes).ok()?.resource_logs {
                    self.resources.push(batch.resource?);
                    for scope in batch.scope_logs {
                        self.logs.extend(scope.log_records);
                    }
                }
            }
            "/v1/metrics" => {
                for batch in ExportMetricsServiceRequest::decode(bytes).ok()?.resource_metrics {
                    self.resources.push(batch.resource?);
                    for scope in batch.scope_metrics {
                        self.metrics.extend(scope.metrics);
                    }
                }
            }
            _ => return None,
        }
        Some(())
    }
}

async fn collect(mut req: Request, records: Rc<RefCell<Records>>) -> Response {
    let Ok(bytes) = body(&mut req, 16 * 1024 * 1024).await else {
        records.borrow_mut().invalid = true;
        return error(400, "bad export body");
    };
    let mut records = records.borrow_mut();
    if req.method() != "POST"
        || req.headers().get("content-type").is_none_or(|v| v != "application/x-protobuf")
        || records.decode(req.uri().path(), &bytes).is_none()
    {
        records.invalid = true;
        return error(400, "invalid OTLP request");
    }
    records.wire.push(bytes);
    // An empty protobuf message is a full success response for all three services.
    let mut response = Response::default();
    response.headers_mut().insert("content-type", "application/x-protobuf".parse().unwrap());
    response
}

pub struct Receiver {
    address: std::net::SocketAddr,
    stop: oneshot::Sender<()>,
    thread: thread::JoinHandle<Records>,
}

impl Receiver {
    pub fn start() -> Self {
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        socket.set_nonblocking(true).unwrap();
        let address = socket.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let thread = thread::spawn(move || {
            let runtime = Builder::new_current_thread().enable_all().build().unwrap();
            let records = Rc::new(RefCell::new(Records::default()));
            let sink = records.clone();
            LocalSet::new().block_on(&runtime, async move {
                let listener = tokio::net::TcpListener::from_std(socket).unwrap();
                tokio::select! {
                    _ = stopped => (),
                    _ = serve(listener, move |req| collect(req, sink.clone())) => {
                        panic!("collector stopped unexpectedly")
                    }
                }
            });
            records.take()
        });
        Self { address, stop, thread }
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.address)
    }

    /// Call after the exporter has flushed, not after an arbitrary sleep.
    pub fn finish(self) -> Records {
        self.stop.send(()).unwrap();
        let records = self.thread.join().unwrap();
        assert!(!records.invalid, "invalid OTLP export");
        records
    }
}
