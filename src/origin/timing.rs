use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};

use bytes::Bytes;
use hyper::body::{Body, Frame, Incoming, SizeHint};
use serde_json::json;

use crate::events::{self, RequestEvents};

#[derive(Clone, Copy, Default)]
pub(super) enum Phase {
    Dns,
    #[default]
    AddressFilter,
    Tcp,
    Tls,
    RequestHeaders,
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::Dns => "dns",
            Self::AddressFilter => "address_filter",
            Self::Tcp => "tcp",
            Self::Tls => "tls",
            Self::RequestHeaders => "request_headers",
        }
    }
}

#[derive(Default)]
pub(super) struct Timing {
    phase: Phase,
    phase_started: Option<Instant>,
    dns: Option<u64>,
    tcp: Option<u64>,
    tls: Option<u64>,
    request_headers: Option<u64>,
}

impl Timing {
    pub(super) async fn measure<T>(&mut self, phase: Phase, work: impl Future<Output = T>) -> T {
        self.phase = phase;
        self.phase_started = Some(Instant::now());
        let result = work.await;
        self.finish_phase();
        result
    }

    pub(super) fn finish_phase(&mut self) {
        // The outer timeout can cancel measure while it is still awaiting the phase.
        let Some(started) = self.phase_started.take() else {
            return;
        };
        let elapsed = Some(events::millis(started.elapsed()));
        match self.phase {
            Phase::Dns => self.dns = elapsed,
            Phase::Tcp => self.tcp = elapsed,
            Phase::Tls => self.tls = elapsed,
            Phase::RequestHeaders => self.request_headers = elapsed,
            Phase::AddressFilter => {}
        }
    }

    pub(super) fn set_phase(&mut self, phase: Phase) {
        self.phase = phase;
    }
}

#[derive(Clone)]
pub(super) struct Attempt {
    request: Arc<RequestEvents>,
    id: u64,
    hop: u32,
    url: Option<Arc<str>>,
    started: Instant,
}

impl Attempt {
    pub(super) fn new(source: &str, hop: u32, started: Instant) -> Option<Self> {
        let request = events::CURRENT.try_with(Clone::clone).ok().flatten()?;
        Some(Self {
            id: request.next_origin_attempt_id(),
            request,
            hop,
            url: events::event_origin(source),
            started,
        })
    }

    fn base_payload(&self, timing: &Timing) -> serde_json::Value {
        json!({
            "url": self.url, "hop": self.hop, "originAttemptId": self.id,
            "dnsElapsedMs": timing.dns, "tcpElapsedMs": timing.tcp,
            "tlsElapsedMs": timing.tls, "requestHeadersElapsedMs": timing.request_headers,
        })
    }

    pub(super) fn report_response(&self, timing: &Timing, elapsed: u64, status: u16) {
        let mut payload = self.base_payload(timing);
        payload["httpStatus"] = json!(status);
        payload["headersElapsedMs"] = json!(elapsed);
        self.request.event("origin_response", payload);
    }

    pub(super) fn report_failure(&self, timing: &Timing, elapsed: u64, timed_out: bool) {
        let mut payload = self.base_payload(timing);
        payload["elapsedMs"] = json!(elapsed);
        payload["stage"] = json!(timing.phase.name());
        payload["timedOut"] = json!(timed_out);
        self.request.event("origin_timing_failed", payload);
    }

    fn report_first_byte(self) {
        self.request.event(
            "origin_first_byte",
            json!({
                "url": self.url, "hop": self.hop, "originAttemptId": self.id,
                "firstByteElapsedMs": events::millis(self.started.elapsed()),
            }),
        );
    }
}

pub(crate) struct OriginBody {
    inner: Incoming,
    attempt: Option<Attempt>,
}

impl OriginBody {
    pub(super) fn new(inner: Incoming, attempt: Option<Attempt>) -> Self {
        Self { inner, attempt }
    }
}

impl Body for OriginBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let frame = Pin::new(&mut self.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &frame
            && frame.data_ref().is_some_and(|data| !data.is_empty())
            && let Some(attempt) = self.attempt.take()
        {
            attempt.report_first_byte();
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
