//! Measuring how long each call takes and how it ends, named as OpenTelemetry's conventions for
//! gRPC servers ask.

use std::{
    collections::HashSet,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
    time::Instant,
};

use http::{HeaderMap, Request, Response};
use http_body::{Body, Frame, SizeHint};
use opentelemetry::{KeyValue, metrics::Histogram};
use tonic::{Code, Status};
use tonic_health::pb::health_server;
use tower_layer::Layer;
use tower_service::Service;
use tracing::{Instrument, Span, field::Empty, info_span};

use crate::service_of;

/// The method recorded for a path the protocol does not have, so that callers cannot add to the
/// metrics by making paths up.
const OTHER_METHOD: &str = "_OTHER";

/// Measures every call that passes through it.
#[derive(Debug, Clone)]
pub struct CallsLayer {
    /// The duration of each call, in seconds.
    duration: Histogram<f64>,
    /// Every method of the protocol, as `package.Service/Method`.
    methods: Arc<HashSet<String>>,
}

impl CallsLayer {
    /// A layer recording into `duration` the calls of `methods`, each a `package.Service/Method`.
    pub fn new(duration: Histogram<f64>, methods: HashSet<String>) -> Self {
        Self {
            duration,
            methods: Arc::new(methods),
        }
    }

    /// A call to `path`, starting now.
    fn call(&self, path: &str) -> Call {
        let method = path
            .strip_prefix('/')
            .and_then(|path| self.methods.get(path))
            .map_or(OTHER_METHOD, String::as_str)
            .to_owned();
        // A span named after no method is named after the system, as the conventions ask.
        let name = if method == OTHER_METHOD {
            "grpc"
        } else {
            &method
        };
        let span = info_span!(
            "call",
            otel.name = name,
            otel.kind = "server",
            otel.status_code = Empty,
            rpc.system.name = "grpc",
            rpc.method = method,
            rpc.status_code = Empty,
            error.type = Empty,
        );
        Call {
            duration: self.duration.clone(),
            method,
            started: Instant::now(),
            status: Code::Cancelled,
            span,
        }
    }
}

impl<S> Layer<S> for CallsLayer {
    type Service = Calls<S>;

    fn layer(&self, inner: S) -> Self::Service {
        Calls {
            inner,
            layer: self.clone(),
        }
    }
}

/// The service behind [`CallsLayer`].
#[derive(Debug, Clone)]
pub struct Calls<S> {
    inner: S,
    layer: CallsLayer,
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for Calls<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>>,
    S::Future: Send + 'static,
{
    type Response = Response<Measured<ResBody>>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: Request<ReqBody>) -> Self::Future {
        let path = request.uri().path();
        // Health checks arrive every few seconds and would bury the calls players make.
        let mut call =
            (service_of(path) != Some(health_server::SERVICE_NAME)).then(|| self.layer.call(path));
        let span = call
            .as_ref()
            .map_or_else(Span::none, |call| call.span.clone());
        let response = self.inner.call(request).instrument(span);
        Box::pin(async move {
            let response = response.await?;
            // A refused call has its status in its headers, and no trailers follow.
            if call
                .as_mut()
                .is_some_and(|call| call.read_status(response.headers()))
            {
                call = None;
            }
            Ok(response.map(|body| Measured { body, call }))
        })
    }
}

/// A call under way. Dropping it records it: as cancelled, unless a status was read.
#[derive(Debug)]
struct Call {
    duration: Histogram<f64>,
    method: String,
    started: Instant,
    status: Code,
    /// Traces the call, and names it on whatever is logged during it.
    span: Span,
}

impl Call {
    /// Takes the status `headers` carry, if any. Returns whether they carry one.
    fn read_status(&mut self, headers: &HeaderMap) -> bool {
        let status = Status::from_header_map(headers);
        if let Some(status) = &status {
            self.status = status.code();
        }
        status.is_some()
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        let status = status_name(self.status);
        self.span.record("rpc.status_code", status);
        let mut attributes = vec![
            KeyValue::new("rpc.system.name", "grpc"),
            KeyValue::new("rpc.method", self.method.clone()),
            KeyValue::new("rpc.status_code", status),
        ];
        if is_server_error(self.status) {
            attributes.push(KeyValue::new("error.type", status));
            self.span.record("error.type", status);
            self.span.record("otel.status_code", "ERROR");
        }
        self.duration
            .record(self.started.elapsed().as_secs_f64(), &attributes);
    }
}

/// A response body whose call is recorded when its trailers or its end are reached.
#[derive(Debug)]
pub struct Measured<B> {
    body: B,
    /// The call, until it is recorded.
    call: Option<Call>,
}

impl<B: Body + Unpin> Body for Measured<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let frame = ready!(Pin::new(&mut self.body).poll_frame(context));
        let trailers = frame
            .as_ref()
            .and_then(|frame| frame.as_ref().ok())
            .and_then(Frame::trailers_ref);
        if let Some(trailers) = trailers
            && let Some(mut call) = self.call.take()
        {
            call.read_status(trailers);
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

/// Whether `status` means the server failed, rather than the call.
const fn is_server_error(status: Code) -> bool {
    matches!(
        status,
        Code::Unknown
            | Code::DeadlineExceeded
            | Code::Unimplemented
            | Code::Internal
            | Code::Unavailable
            | Code::DataLoss
    )
}

/// The name gRPC gives `status`.
const fn status_name(status: Code) -> &'static str {
    match status {
        Code::Ok => "OK",
        Code::Cancelled => "CANCELLED",
        Code::Unknown => "UNKNOWN",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::PermissionDenied => "PERMISSION_DENIED",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        Code::Aborted => "ABORTED",
        Code::OutOfRange => "OUT_OF_RANGE",
        Code::Unimplemented => "UNIMPLEMENTED",
        Code::Internal => "INTERNAL",
        Code::Unavailable => "UNAVAILABLE",
        Code::DataLoss => "DATA_LOSS",
        Code::Unauthenticated => "UNAUTHENTICATED",
    }
}
