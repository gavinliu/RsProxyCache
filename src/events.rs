//! Structured playback proxy events and per-request measurements.
use std::{
    io,
    pin::Pin,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

pub use crate::event_queue::EventReceiver;
use crate::event_queue::{Hub, RequestSlot};
use bytes::Bytes;
use http::{Response, header};
use hyper::body::{Body, Frame, SizeHint};
use ring::{hmac, rand::SystemRandom};
use serde::Serialize;
use serde_json::{Value, json};

use crate::playback;

static EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);
static RESOURCE_KEY: LazyLock<Option<hmac::Key>> =
    LazyLock::new(|| hmac::Key::generate(hmac::HMAC_SHA256, &SystemRandom::new()).ok());

/// A versioned event. Durations are milliseconds; byte rates are bytes/second.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    pub version: u8,
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub source_url: Option<Arc<str>>,
    pub source_id: Option<Arc<str>>,
    pub url: Option<Arc<str>>,
    pub resource_id: Option<Arc<str>>,
    pub request_id: Option<String>,
    pub timestamp_monotonic_ms: u64,
    pub payload: Value,
}

pub(crate) static MOBILE: LazyLock<Hub> = LazyLock::new(Hub::default);

/// Subscribe to the process-wide embedded proxy, including playback URL failures
/// before startup. The subscription remains active across proxy restarts.
pub fn subscribe_mobile_events() -> EventReceiver {
    MOBILE.subscribe()
}

pub(crate) fn event_gap(skipped_events: u64, skipped_requests: u64) -> Event {
    Event {
        version: 1,
        kind: "event_gap",
        source_url: None,
        source_id: None,
        url: None,
        resource_id: None,
        request_id: None,
        timestamp_monotonic_ms: millis(EPOCH.elapsed()),
        payload: json!({"skippedEvents": skipped_events, "skippedRequests": skipped_requests}),
    }
}

pub(crate) fn playback_url_failed(source: Option<&str>, failure: Failure, elapsed: Duration) {
    if !MOBILE.has_receivers() {
        return;
    }
    let source = source.and_then(event_resource);
    MOBILE.error(Event {
        version: 1,
        kind: "error",
        source_url: source.as_ref().map(|source| source.origin.clone()),
        source_id: source.as_ref().map(|source| source.id.clone()),
        url: source.as_ref().map(|source| source.origin.clone()),
        resource_id: source.map(|source| source.id),
        request_id: None,
        timestamp_monotonic_ms: millis(EPOCH.elapsed()),
        payload: json!({
            "operation": "playback_url", "code": failure.code, "stage": failure.stage,
            "httpStatus": null, "retryable": failure.retryable, "elapsedMs": millis(elapsed),
        }),
    });
}

tokio::task_local! {
    pub(crate) static CURRENT: Option<Arc<RequestEvents>>;
}

pub(crate) fn record(f: impl FnOnce(&RequestEvents)) {
    let _ = CURRENT.try_with(|request| {
        if let Some(request) = request {
            f(request);
        }
    });
}

#[derive(Default)]
struct State {
    sent_at: Option<Instant>,
    origin: u64,
    local: u64,
    reported_origin: u64,
    reported_local: u64,
    failure: Option<Failure>,
    headers_at: Option<Instant>,
    origin_body_elapsed: Option<Duration>,
    finished: bool,
    slots: Vec<RequestSlot>,
}

#[derive(Clone, Copy)]
pub(crate) struct Failure {
    pub code: &'static str,
    pub stage: &'static str,
    pub status: Option<u16>,
    pub retryable: bool,
}

pub(crate) struct RequestEvents {
    id: u64,
    next_origin_attempt: AtomicU64,
    source: Option<EventResource>,
    resource: Option<EventResource>,
    started: Instant,
    state: Mutex<State>,
}

impl RequestEvents {
    pub(crate) fn new(
        hub: &Hub,
        id: u64,
        source: Option<EventResource>,
        resource: Option<EventResource>,
        payload: Value,
    ) -> Option<Arc<Self>> {
        let mut request = Self {
            id,
            next_origin_attempt: AtomicU64::new(1),
            source,
            resource,
            started: Instant::now(),
            state: Mutex::new(State::default()),
        };
        let interval = hub.interval();
        let slots = hub.start(request.make_event("request_started", payload));
        if slots.is_empty() {
            return None;
        }
        request.state.get_mut().unwrap().slots = slots;
        let request = Arc::new(request);
        let weak = Arc::downgrade(&request);
        tokio::spawn(async move {
            let mut ticker =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let Some(request) = weak.upgrade() else { break };
                let mut state = request.state.lock().unwrap();
                if state.finished {
                    break;
                }
                request.flush(&mut state);
            }
        });
        Some(request)
    }

    pub(crate) fn next_origin_attempt_id(&self) -> u64 {
        self.next_origin_attempt.fetch_add(1, Ordering::Relaxed)
    }

    fn make_event(&self, kind: &'static str, payload: Value) -> Event {
        Event {
            version: 1,
            kind,
            source_url: self.source.as_ref().map(|source| source.origin.clone()),
            source_id: self.source.as_ref().map(|source| source.id.clone()),
            url: self.resource.as_ref().map(|resource| resource.origin.clone()),
            resource_id: self.resource.as_ref().map(|resource| resource.id.clone()),
            request_id: Some(self.id.to_string()),
            timestamp_monotonic_ms: millis(EPOCH.elapsed()),
            payload,
        }
    }

    fn emit(&self, state: &State, kind: &'static str, payload: Value) {
        let event = self.make_event(kind, payload);
        for slot in &state.slots {
            slot.progress(&event);
        }
    }

    pub(crate) fn event(&self, kind: &'static str, payload: Value) {
        let state = self.state.lock().unwrap();
        if !state.finished {
            self.emit(&state, kind, payload);
        }
    }

    pub(crate) fn note_failure(&self, failure: Failure) {
        self.state.lock().unwrap().failure = Some(failure);
    }

    pub(crate) fn note_failure_if_unset(&self, failure: Failure) {
        self.state.lock().unwrap().failure.get_or_insert(failure);
    }

    pub(crate) fn add_origin_body_elapsed(&self, elapsed: Duration) {
        let mut state = self.state.lock().unwrap();
        if !state.finished {
            let total = state.origin_body_elapsed.get_or_insert(Duration::ZERO);
            *total = total.saturating_add(elapsed);
        }
    }

    pub(crate) fn bytes(&self, from_origin: bool, count: usize) {
        let mut state = self.state.lock().unwrap();
        if !state.finished {
            let total = if from_origin {
                &mut state.origin
            } else {
                &mut state.local
            };
            *total = total.saturating_add(count as u64);
        }
    }

    fn flush(&self, state: &mut State) {
        let now = Instant::now();
        let origin = state.origin - state.reported_origin;
        let local = state.local - state.reported_local;
        let seconds = now
            .duration_since(state.sent_at.unwrap_or(self.started))
            .as_secs_f64();
        if origin != 0 {
            self.emit(
                state,
                "origin_bytes",
                json!({
                    "deltaBytes": origin,
                    "totalBytes": state.origin,
                    "bytesPerSecond": (seconds > 0.0).then(|| origin as f64 / seconds),
                }),
            );
        }
        if local != 0 {
            self.emit(
                state,
                "local_bytes",
                json!({"deltaBytes": local, "totalBytes": state.local}),
            );
        }
        state.reported_origin = state.origin;
        state.reported_local = state.local;
        state.sent_at = Some(now);
    }

    fn finish(&self, outcome: &'static str, fallback: Option<Failure>) {
        let mut state = self.state.lock().unwrap();
        if state.finished {
            return;
        }
        state.finished = true;
        self.flush(&mut state);
        let now = Instant::now();
        let elapsed = millis(now.duration_since(self.started));
        let body_elapsed = state.headers_at.map(|at| millis(now.duration_since(at)));
        let origin_body_elapsed = state.origin_body_elapsed.map(millis);
        let error = state
            .failure
            .or(fallback)
            .filter(|_| outcome == "failed")
            .map(|failure| {
                self.make_event(
                "error",
                json!({
                    "operation": "playback_request", "code": failure.code, "stage": failure.stage,
                    "httpStatus": failure.status,
                    "retryable": failure.retryable, "elapsedMs": elapsed,
                    "bodyElapsedMs": body_elapsed, "originBodyElapsedMs": origin_body_elapsed,
                }),
            )
            });
        let terminal = self.make_event(
            "request_finished",
            json!({
                "reason": outcome, "elapsedMs": elapsed, "bodyElapsedMs": body_elapsed,
                "originBodyElapsedMs": origin_body_elapsed,
                "originBytes": state.origin, "localBytes": state.local,
            }),
        );
        for slot in &mut state.slots {
            slot.finish(error.as_ref(), &terminal);
        }
    }
}

pub(crate) fn millis(duration: Duration) -> u64 {
    duration.as_millis().min(u64::MAX as u128) as u64
}

/// Reports a cancelled request even if Hyper drops its service future before headers.
pub(crate) struct InFlight(pub(crate) Option<Arc<RequestEvents>>);

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(request) = &self.0 {
            request.finish("cancelled", None);
        }
    }
}

impl InFlight {
    pub(crate) fn observe(
        mut self,
        response: Response<playback::Body>,
    ) -> Response<playback::Body> {
        let Some(request) = self.0.take() else {
            return response;
        };
        let headers = response.headers();
        let status = response.status();
        let length = headers
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok());
        let headers_at = Instant::now();
        let origin_body_elapsed = {
            let mut state = request.state.lock().unwrap();
            state.headers_at = Some(headers_at);
            state.origin_body_elapsed.map(millis)
        };
        request.event(
            "response",
            json!({
                "httpStatus": status.as_u16(),
                "contentLength": length,
                "contentRange": headers.get(header::CONTENT_RANGE).and_then(|v| v.to_str().ok()),
                "contentType": headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                "headersElapsedMs": millis(headers_at.duration_since(request.started)),
                "originBodyElapsedMs": origin_body_elapsed,
            }),
        );
        if status.is_client_error() || status.is_server_error() {
            request.finish(
                "failed",
                Some(Failure {
                    code: "http_error",
                    stage: "response",
                    status: Some(status.as_u16()),
                    retryable: status.is_server_error(),
                }),
            );
            return response;
        }
        response.map(|inner| {
            if length == Some(0) || inner.is_end_stream() {
                request.finish("success", None);
                inner
            } else {
                ObservedBody {
                    inner,
                    request,
                    remaining: length,
                    status: status.as_u16(),
                }
                .boxed()
            }
        })
    }
}

struct ObservedBody {
    inner: playback::Body,
    request: Arc<RequestEvents>,
    remaining: Option<u64>,
    status: u16,
}

impl ObservedBody {
    fn boxed(self) -> playback::Body {
        use http_body_util::BodyExt;
        self.boxed_unsync()
    }
}

impl Body for ObservedBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        let frame = Pin::new(&mut self.inner).poll_frame(cx);
        match &frame {
            Poll::Ready(Some(Err(error))) => self.request.finish(
                "failed",
                Some(Failure {
                    code: if error.kind() == io::ErrorKind::TimedOut {
                        "body_timeout"
                    } else {
                        "body_read_failed"
                    },
                    stage: "body",
                    status: Some(self.status),
                    retryable: error.kind() != io::ErrorKind::InvalidData,
                }),
            ),
            Poll::Ready(None) => self.request.finish("success", None),
            Poll::Ready(Some(Ok(frame))) => {
                if let Some((remaining, data)) = self.remaining.as_mut().zip(frame.data_ref()) {
                    *remaining = remaining.saturating_sub(data.len() as u64);
                }
                if self.remaining == Some(0) || self.inner.is_end_stream() {
                    self.request.finish("success", None);
                }
            }
            _ => {}
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for ObservedBody {
    fn drop(&mut self) {
        self.request.finish("cancelled", None);
    }
}

/// Only the origin is exposed. Credentials can also appear in the path and query.
pub(crate) fn event_origin(source: &str) -> Option<Arc<str>> {
    let parsed = url::Url::parse(source).ok()?;
    (matches!(parsed.scheme(), "http" | "https")
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && !source.contains(['#', '\\']))
    .then(|| Arc::from(parsed.origin().ascii_serialization()))
}

#[derive(Clone)]
pub(crate) struct EventResource {
    pub(crate) origin: Arc<str>,
    pub(crate) id: Arc<str>,
}

pub(crate) fn event_resource(source: &str) -> Option<EventResource> {
    use std::fmt::Write;

    let origin = event_origin(source)?;
    let tag = hmac::sign(RESOURCE_KEY.as_ref()?, source.as_bytes());
    let mut id = String::with_capacity(tag.as_ref().len() * 2);
    for byte in tag.as_ref() {
        write!(&mut id, "{byte:02x}").unwrap();
    }
    Some(EventResource {
        origin,
        id: id.into(),
    })
}
