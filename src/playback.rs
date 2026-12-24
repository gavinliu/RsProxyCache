use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    io,
    ops::Range,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::stream;
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full, Limited, StreamBody, combinators::UnsyncBoxBody};
use hyper::body::{Frame, Incoming};
use ring::hmac;
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, SeekFrom},
    sync::{OwnedMutexGuard, mpsc, watch},
    time::{timeout, timeout_at},
};

use tracing::Instrument;

use crate::{
    cache::{self, Cache, CacheVersion, Entry, IntervalWriter, Metadata, Piece, WholeWriter},
    event_queue::Hub,
    events::{self, EventReceiver, Failure, InFlight, RequestEvents},
    hls::{self, Resource},
    origin::{FinalTarget, FinalUrl, Origin, OriginBody, TIMEOUT},
    range::{self, Requested},
};

pub(crate) type Body = UnsyncBoxBody<Bytes, io::Error>;
type Sender = mpsc::Sender<io::Result<Frame<Bytes>>>;

/// Path every playback, HLS and offline request starts with. The `rpc` segment
/// keeps this proxy recognisable when a host runs other services or cache
/// libraries on the same loopback address.
pub(crate) const PREFIX: &str = "/rpc/v1/";
pub(crate) const PROBE_PATH: &str = "/__rpc_probe";
pub(crate) const PROBE_HEADER: &str = "x-rpc-probe";

pub(crate) fn probe_signature(key: &hmac::Key, nonce: &str) -> String {
    let tag = hmac::sign(key, nonce.as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in tag.as_ref() {
        use std::fmt::Write;
        write!(hex, "{byte:02x}").unwrap();
    }
    hex
}

/// Marks an internal offline-download request. Such requests must always write
/// to the cache and never contend for the player-oriented request lock, so a
/// concurrent playback stream cannot turn a download into a cache bypass.
#[derive(Clone)]
pub(crate) struct OfflineFetch;

#[derive(Clone, Copy)]
enum PlaylistEntry<'a> {
    Root(&'a str),
    Child(Option<&'a str>),
}

pub struct Playback {
    pub(crate) downloads: crate::offline::Downloads,
    recent_variants: Mutex<HashMap<String, String>>,
    hls_entries: Mutex<hls::Entries>,
    events: Hub,
    pub cache: Arc<Cache>,
    pub origin: Origin,
    pub(crate) signing_key: Option<ring::hmac::Key>,
    /// Absolute proxy origin prefixed to rewritten HLS URIs. Needed on OHOS,
    /// whose player resolves relative URIs against a base path containing an
    /// embedded `://` into malformed URLs; other platforms keep relative URIs.
    pub(crate) proxy_base: Mutex<Option<String>>,
    pub(crate) probe_key: Option<Arc<hmac::Key>>,
    request_locks: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    gaps: Mutex<HashMap<GapKey, Weak<GapFlight>>>,
    whole_flights: Mutex<HashMap<String, Weak<WholeFlight>>>,
    whole_stall_limit: Duration,
}

enum BodyWriter {
    Interval(IntervalWriter),
    Whole(WholeWriter),
}

enum Prepared {
    Parts(Vec<Part>),
    Failure(Response<Body>),
    CappedGap,
    Retry,
}

enum Part {
    Local {
        span: Range<u64>,
        entry: Arc<Entry>,
    },
    Gap {
        span: Range<u64>,
        version: Arc<CacheVersion>,
    },
    RemoteRange {
        body: OriginBody,
        span: Range<u64>,
        version: Option<Arc<CacheVersion>>,
        flight: Option<GapLeader>,
    },
    RemoteWhole {
        body: OriginBody,
        length: Option<u64>,
        writer: Option<Box<WholeWriter>>,
        flight: Option<WholeLeader>,
    },
    Passthrough {
        body: OriginBody,
        length: Option<u64>,
    },
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct GapKey {
    version: u64,
    span: Range<u64>,
}

#[derive(Clone, Copy)]
enum GapOutcome {
    Ready,
    Retry,
    Capped,
    Failed,
    OriginHttpError(StatusCode),
}

struct GapFlight {
    completion: watch::Sender<Option<GapOutcome>>,
    superseded: watch::Sender<bool>,
    lease: Arc<cache::QuotaLease>,
}

struct GapLeader(Arc<GapFlight>);

impl GapLeader {
    fn finish(&self, outcome: GapOutcome) {
        self.0.finish(outcome);
    }

    fn is_superseded(&self) -> bool {
        self.0.lease.is_revoked()
    }

    fn subscribe_superseded(&self) -> watch::Receiver<bool> {
        self.0.superseded.subscribe()
    }

    fn quota_lease(&self) -> Arc<cache::QuotaLease> {
        self.0.lease.clone()
    }
}

impl Drop for GapLeader {
    fn drop(&mut self) {
        self.finish(GapOutcome::Retry);
    }
}

impl GapFlight {
    fn finish(&self, outcome: GapOutcome) {
        self.completion.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(outcome);
            true
        });
    }

    fn supersede(&self) {
        self.lease.revoke();
        self.superseded.send_replace(true);
    }
}

const GAP_WAIT_LIMIT: Duration = Duration::from_secs(5);
const MAX_GAP_RETRIES: u8 = 8;

#[derive(Clone, Copy)]
enum GapPolicy {
    EagerAll,
    DeferAfterLeading,
}

enum GapResolution {
    Leader(GapLeader),
    Finished(GapOutcome),
}

enum GapClaim {
    Leader(GapLeader),
    Waiting(watch::Receiver<Option<GapOutcome>>),
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum WholeState {
    Writing(u64),
    Done,
}

/// Tracks an in-flight whole-file cache write so concurrent requests for the
/// same representation do not stage duplicate copies against the capacity.
struct WholeFlight {
    metadata: Metadata,
    state: watch::Sender<WholeState>,
}

struct WholeLeader(Arc<WholeFlight>);

impl WholeLeader {
    fn note_progress(&self) {
        self.0.state.send_modify(|state| {
            if let WholeState::Writing(count) = state {
                *count = count.wrapping_add(1);
            }
        });
    }
}

impl Drop for WholeLeader {
    fn drop(&mut self) {
        self.0.state.send_replace(WholeState::Done);
    }
}

impl Playback {
    pub fn new(cache: Arc<Cache>, origin: Origin) -> Self {
        Self {
            cache,
            origin,
            downloads: Default::default(),
            recent_variants: Mutex::default(),
            hls_entries: Mutex::default(),
            events: Hub::default(),
            signing_key: None,
            proxy_base: Mutex::new(None),
            probe_key: None,
            request_locks: Mutex::default(),
            gaps: Mutex::default(),
            whole_flights: Mutex::default(),
            whole_stall_limit: TIMEOUT,
        }
    }

    /// Subscribe to playback events and explicit overload notifications.
    pub fn subscribe_events(&self) -> EventReceiver {
        self.events.subscribe()
    }

    /// Use a 500 ms reporting interval instead of the default 1000 ms.
    pub fn with_fast_metrics(self) -> Self {
        self.events.set_fast_metrics(true);
        self
    }

    /// Override how long `wait_whole` tolerates zero progress from an active whole-file writer.
    pub fn with_whole_stall_limit(mut self, limit: Duration) -> Self {
        self.whole_stall_limit = limit;
        self
    }

    pub(crate) fn with_event_sender(mut self, sender: Hub) -> Self {
        self.events = sender;
        self
    }

    fn routed_source<'a>(&self, uri: &'a http::Uri) -> Option<&'a str> {
        let source = uri.path_and_query()?.as_str().strip_prefix(PREFIX)?;
        match &self.signing_key {
            Some(key) => crate::mobile::verify(key, source),
            None => Some(source),
        }
    }

    pub async fn request(
        self: Arc<Self>,
        request: Request<Incoming>,
    ) -> Result<Response<Body>, Infallible> {
        static NEXT_REQUEST: AtomicU64 = AtomicU64::new(1);
        let request_id = NEXT_REQUEST.fetch_add(1, Ordering::Relaxed);
        let span = tracing::warn_span!("playback", request_id, cache_key = tracing::field::Empty);
        let started = Instant::now();
        let method = request.method().clone();
        let telemetry = if self.events.has_receivers() {
            self.routed_source(request.uri())
                .filter(|source| !source.starts_with("offline/"))
                .and_then(|source| {
                    let (resource, entry, source) = hls::playback_route(source);
                    let event_resource = events::event_resource(source);
                    let category = resource.map(Resource::name).unwrap_or_else(|| {
                        if source.split('?').next().is_some_and(hls::playlist_path) {
                            "playlist"
                        } else {
                            "media"
                        }
                    });
                    let range = request
                        .headers()
                        .get(header::RANGE)
                        .and_then(|value| value.to_str().ok())
                        .and_then(Requested::parse)
                        .map(|range| range.upstream());
                    let entry = match entry {
                        Some(id) => self.hls_entries.lock().unwrap().lookup(id).map(|origin| {
                            events::EventResource { origin, id: Arc::from(id) }
                        }),
                        None if resource.is_none() => event_resource.clone(),
                        None => None,
                    };
                    RequestEvents::new(
                        &self.events,
                        request_id,
                        entry,
                        event_resource,
                        serde_json::json!({
                            "method": method.as_str(), "category": category, "range": range,
                        }),
                    )
                })
        } else {
            None
        };
        let guard = InFlight(telemetry.clone());
        let response = events::CURRENT.scope(telemetry, async {
            let response = match self.handle(request).await {
                Ok(response) => response,
                Err(error) => {
                    events::record(|event| event.note_failure_if_unset(Failure {
                        code: "playback_request_failed", stage: "prepare", status: None, retryable: true,
                    }));
                    tracing::warn!(error = %format_args!("{error:#}"), "playback request failed");
                    plain(StatusCode::BAD_GATEWAY, "origin or cache request failed")
                }
            };
            tracing::debug!(%method, status = response.status().as_u16(), elapsed_ms = started.elapsed().as_millis(), "response headers ready");
            response
        }.instrument(span)).await;
        Ok(guard.observe(response))
    }

    pub(crate) fn recent_variant(&self, source: &str) -> Option<String> {
        self.recent_variants.lock().unwrap().get(source).cloned()
    }

    pub(crate) async fn handle(
        self: &Arc<Self>,
        request: Request<impl Sized>,
    ) -> Result<Response<Body>> {
        if let Some(key) = &self.probe_key
            && request.method() == Method::HEAD
            && request.uri().path() == PROBE_PATH
            && let Some(nonce) = request
                .headers()
                .get(PROBE_HEADER)
                .and_then(|value| value.to_str().ok())
                .filter(|value| !value.is_empty())
        {
            return Ok(Response::builder()
                .status(StatusCode::NO_CONTENT)
                .header(PROBE_HEADER, probe_signature(key, nonce))
                .body(empty())
                .unwrap());
        }
        let Some(source) = self.routed_source(request.uri()) else {
            return Ok(plain(StatusCode::NOT_FOUND, "unknown playback path"));
        };
        if self.signing_key.is_none()
            && let Some(source) = source.strip_prefix("offline/")
        {
            return self.download_request(&request, source);
        }
        let (resource, entry, source) = hls::playback_route(source);
        let entry = match resource {
            None => PlaylistEntry::Root(source),
            Some(_) => PlaylistEntry::Child(entry),
        };
        let uri = match self.origin.validate(source) {
            Ok(uri) => uri,
            Err(error) => {
                events::record(|event| {
                    event.note_failure(crate::origin::validation_failure(&error))
                });
                return Ok(plain(
                    StatusCode::BAD_REQUEST,
                    "invalid or disallowed source URL",
                ));
            }
        };
        let head = request.method() == Method::HEAD;
        if !head && request.method() != Method::GET {
            let mut response = plain(StatusCode::METHOD_NOT_ALLOWED, "use GET or HEAD");
            response
                .headers_mut()
                .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
            return Ok(response);
        }
        if !head
            && resource == Some(Resource::Playlist)
            && let Some(parent) = self.downloads.note_variant_request(source)
        {
            let mut recent = self.recent_variants.lock().unwrap();
            if recent.len() >= 128 {
                recent.clear();
            }
            recent.insert(parent, source.to_owned());
        }
        if matches!(resource, None | Some(Resource::Playlist))
            && let Some(playlist) = self.cache.published_playlist(source)
        {
            if !head {
                events::record(|event| event.bytes(false, playlist.len()));
            }
            return self.playlist_response(entry, &playlist, head);
        }
        if resource == Some(Resource::Playlist)
            || (resource.is_none() && hls::playlist_path(uri.path()))
        {
            let origin = self.origin.fetch_observed(source, Method::GET, None).await?;
            return self.playlist(entry, source, origin, head).await;
        }
        if resource == Some(Resource::Key) {
            let origin = self
                .origin
                .fetch_observed(source, request.method().clone(), None)
                .await?;
            return self.key(origin, head).await;
        }
        let requested = if head {
            Requested::Whole
        } else {
            let mut ranges = request.headers().get_all(header::RANGE).iter();
            match ranges.next() {
                None => Requested::Whole,
                Some(value) => match value.to_str().ok().and_then(Requested::parse) {
                    Some(range) if ranges.next().is_none() => range,
                    _ => return Ok(plain(StatusCode::BAD_REQUEST, "expected one bytes range")),
                },
            }
        };
        let key = cache::key(source);
        tracing::Span::current().record("cache_key", &key);
        tracing::debug!(range = %requested.upstream(), "playback request");

        let offline = request.extensions().get::<OfflineFetch>().is_some();
        let guard = if head || offline {
            None
        } else {
            let lock_key = format!("{key}:{}", requested.upstream());
            let wait = match requested {
                Requested::Whole | Requested::From(_, None) => Duration::from_millis(75),
                Requested::From(_, Some(_)) | Requested::Suffix(_) => Duration::from_millis(500),
            };
            timeout(wait, self.lock(&lock_key)).await.ok()
        };
        // A player may open a new connection before draining an earlier response.
        // After a bounded wait, relay a fresh response without competing for its cache writes.
        let bypass_cache = !head && !offline && guard.is_none();
        let generation = self.cache.refresh();
        let previous = self.cache.metadata(&key);
        if head {
            if let Some(metadata) = previous {
                tracing::debug!("cached metadata hit");
                return media_response(requested, 0..metadata.size, &metadata, empty());
            }
            let origin = self.origin.fetch_observed(source, Method::HEAD, None).await?;
            if resource.is_none()
                && origin.status().is_success()
                && hls::playlist_type(origin.headers())
            {
                let origin = self.origin.fetch_observed(source, Method::GET, None).await?;
                return self.playlist(entry, source, origin, true).await;
            }
            return relay_headers(origin.status(), origin.headers(), empty());
        }

        let mut without_range = false;
        if let Some(metadata) = &previous
            && !bypass_cache
        {
            if let Some(span) = requested.resolve(metadata.size) {
                let gap_policy = match requested {
                    Requested::Whole => GapPolicy::EagerAll,
                    Requested::From(..) | Requested::Suffix(..) => GapPolicy::DeferAfterLeading,
                };
                match self.prepare(source, &key, span.clone(), metadata, gap_policy).await? {
                    Prepared::Parts(parts) => {
                        let hold = if parts.iter().all(|part| matches!(part, Part::Local { .. })) {
                            None
                        } else {
                            guard
                        };
                        let body =
                            self.stream(parts, hold, Some((source.to_owned(), metadata.clone())));
                        return media_response(requested, span, metadata, body);
                    }
                    Prepared::Failure(response) => return Ok(response),
                    Prepared::CappedGap if matches!(requested, Requested::Whole) => {
                        // No response bytes have been sent. Discard the mixed
                        // plan and fetch a complete representation from scratch.
                        without_range = true;
                    }
                    Prepared::CappedGap => anyhow::bail!("unexpected origin byte range"),
                    Prepared::Retry => {}
                }
            } else if matches!(requested, Requested::Suffix(0)) {
                return unsatisfiable(metadata.size);
            }
        }

        tracing::debug!("cache miss");
        let upstream = requested.upstream();
        let mut origin = self
            .origin
            .fetch_observed(
                source,
                Method::GET,
                (!without_range).then_some(upstream.as_str()),
            )
            .await?;
        let retry_without_range = !without_range
            && matches!(requested, Requested::Whole)
            && match origin.status() {
                StatusCode::RANGE_NOT_SATISFIABLE => true,
                StatusCode::PARTIAL_CONTENT => {
                    let (span, metadata) = partial_metadata(&origin)?;
                    // Some redirect targets cap bytes=0-. Do not stitch this
                    // response to another target or return it as a whole body.
                    span.start == 0 && span.end < metadata.size
                }
                _ => false,
            };
        if retry_without_range {
            origin = self.origin.fetch_observed(source, Method::GET, None).await?;
            without_range = true;
        }

        if resource.is_none()
            && hls::playlist_type(origin.headers())
            && origin.status().is_success()
        {
            if !without_range && origin.status() == StatusCode::PARTIAL_CONTENT {
                // A source can cap an open-ended Range response. Fetch the complete manifest.
                let (span, metadata) = partial_metadata(&origin)?;
                if span != (0..metadata.size) {
                    origin = self.origin.fetch_observed(source, Method::GET, None).await?;
                }
            }
            return self.playlist(entry, source, origin, false).await;
        }

        match origin.status() {
            StatusCode::PARTIAL_CONTENT => {
                let (span, metadata) = partial_metadata(&origin)?;
                ensure!(
                    requested.resolve(metadata.size).as_ref() == Some(&span),
                    "unexpected origin byte range"
                );
                let version = if bypass_cache {
                    None
                } else {
                    self.cache.adopt(source, metadata.clone(), generation)
                };
                let part = Part::RemoteRange {
                    body: origin.into_body(),
                    version,
                    span: span.clone(),
                    flight: None,
                };
                let body = self.stream(vec![part], guard, None);
                media_response(requested, span, &metadata, body)
            }
            StatusCode::OK if matches!(requested, Requested::Whole) => {
                identity(origin.headers())?;
                let status = origin.status();
                let headers = origin.headers().clone();
                let length = content_length(&headers)?;
                let part = if !bypass_cache
                    && (offline
                        || resource == Some(Resource::Media)
                        || uri
                            .path()
                            .as_bytes()
                            .last_chunk::<4>()
                            .is_some_and(|suffix| suffix.eq_ignore_ascii_case(b".mp4"))
                        || headers
                            .get(header::CONTENT_TYPE)
                            .and_then(|value| value.to_str().ok())
                            .is_some_and(|value| value.starts_with("video/")))
                {
                    let metadata = origin_metadata(&origin, length.unwrap_or_default())?;
                    let flight = self.claim_whole(&key, &metadata);
                    let writer = flight
                        .as_ref()
                        .and_then(|_| {
                            self.cache
                                .whole_writer(source.to_owned(), metadata, length, generation)
                        })
                        .map(Box::new);
                    Part::RemoteWhole {
                        body: origin.into_body(),
                        length,
                        writer,
                        flight,
                    }
                } else {
                    Part::Passthrough {
                        body: origin.into_body(),
                        length,
                    }
                };
                let body = self.stream(vec![part], guard, None);
                relay_headers(status, &headers, body)
            }
            StatusCode::OK => anyhow::bail!("origin ignored Range"),
            status if status.is_client_error() || status.is_server_error() => {
                relay_headers(status, origin.headers(), empty())
            }
            _ => anyhow::bail!("unexpected origin response"),
        }
    }

    async fn key(&self, origin: Response<OriginBody>, head: bool) -> Result<Response<Body>> {
        let status = origin.status();
        let headers = origin.headers().clone();
        let body = if status.is_success() {
            ensure!(status == StatusCode::OK, "unexpected HLS key status");
            identity(&headers)?;
            if content_length(&headers)?.is_some_and(|length| length != 16) {
                return Err(invalid_hls_key_length(status, "response"));
            }
            if head {
                empty()
            } else {
                let bytes = collect_limited(origin, 16).await?;
                if bytes.len() != 16 {
                    return Err(invalid_hls_key_length(status, "body"));
                }
                full(bytes)
            }
        } else {
            empty()
        };
        let mut response = relay_headers(status, &headers, body)?;
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        Ok(response)
    }

    async fn playlist(
        &self,
        entry: PlaylistEntry<'_>,
        source: &str,
        origin: Response<OriginBody>,
        head: bool,
    ) -> Result<Response<Body>> {
        if !origin.status().is_success() {
            return relay_headers(origin.status(), origin.headers(), empty());
        }
        let canonical = self.canonical_playlist(origin).await?;
        self.downloads.note_playlist(source, &canonical);
        if !head {
            self.cache.observe_playlist(source, canonical.clone());
        }
        self.playlist_response(entry, &canonical, head)
    }

    pub(crate) async fn canonical_playlist(&self, origin: Response<OriginBody>) -> Result<String> {
        identity(origin.headers())?;
        if origin.status() == StatusCode::PARTIAL_CONTENT {
            let (span, metadata) = partial_metadata(&origin)?;
            ensure!(span == (0..metadata.size), "incomplete HLS playlist");
        } else {
            ensure!(
                origin.status() == StatusCode::OK,
                "unexpected HLS playlist status"
            );
        }
        let base = url::Url::parse(
            &origin
                .extensions()
                .get::<FinalUrl>()
                .context("missing playlist URL")?
                .0,
        )?;
        let body = collect_limited(origin, hls::MAX_PLAYLIST_BYTES).await?;
        hls::rewrite(std::str::from_utf8(&body)?, |_, reference| {
            let address = hls::resolve(&base, reference)?;
            self.validate_playlist_source(&address)?;
            Ok(address)
        })
    }

    fn validate_playlist_source(&self, source: &str) -> Result<()> {
        self.origin.validate(source).map(|_| ()).inspect_err(|error| {
            events::record(|event| event.note_failure(crate::origin::validation_failure(error)));
        })
    }

    fn playlist_response(
        &self,
        entry: PlaylistEntry<'_>,
        canonical: &str,
        head: bool,
    ) -> Result<Response<Body>> {
        let entry = match entry {
            PlaylistEntry::Root(source) => events::event_resource(source).map(|root| {
                self.hls_entries.lock().unwrap().remember(root.origin, root.id.to_string())
            }),
            PlaylistEntry::Child(entry) => entry.map(str::to_owned),
        };
        // HarmonyOS needs an absolute proxy base for rewritten playback URLs.
        let base = self.proxy_base.lock().unwrap().clone().unwrap_or_default();
        let rewrite = |entry: Option<&str>| {
            hls::rewrite(canonical, |resource, source| {
                self.validate_playlist_source(source)?;
                let kind = resource.name();
                let path = match entry {
                    Some(id) => format!("hls/{kind}/entry-id/{id}/{source}"),
                    None => format!("hls/{kind}/{source}"),
                };
                Ok(match &self.signing_key {
                    Some(key) => format!("{base}{PREFIX}{}", crate::mobile::sign(key, &path)),
                    None => format!("{base}{PREFIX}{path}"),
                })
            })
        };
        let playlist = match rewrite(entry.as_deref()) {
            Err(error) if entry.is_some() && error.is::<hls::RewrittenPlaylistTooLarge>() => {
                rewrite(None)?
            }
            result => result?,
        };
        Ok(Response::builder()
            .header(header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
            .header(header::CONTENT_LENGTH, playlist.len())
            .header(header::CACHE_CONTROL, "no-store")
            .body(if head { empty() } else { full(playlist.into()) })?)
    }

    async fn lock(&self, key: &str) -> OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.request_locks.lock().unwrap();
            locks.retain(|_, lock| lock.strong_count() > 0);
            if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
                lock
            } else {
                let lock = Arc::new(tokio::sync::Mutex::new(()));
                locks.insert(key.to_owned(), Arc::downgrade(&lock));
                lock
            }
        };
        lock.lock_owned().await
    }

    fn claim_gap(
        &self,
        key: &GapKey,
        expired: Option<&watch::Receiver<Option<GapOutcome>>>,
    ) -> GapClaim {
        let mut gaps = self.gaps.lock().unwrap();
        gaps.retain(|_, flight| flight.strong_count() > 0);
        if let Some(flight) = gaps.get(key).and_then(Weak::upgrade)
            && flight.completion.borrow().is_none()
        {
            let current = flight.completion.subscribe();
            if !expired.is_some_and(|expired| expired.same_channel(&current)) {
                return GapClaim::Waiting(current);
            }
            // Only replace the flight this waiter actually timed out on.
            // Its owner may still finish streaming to its own client.
            flight.supersede();
            flight.finish(GapOutcome::Retry);
        }
        let flight = Arc::new(GapFlight {
            completion: watch::channel(None).0,
            superseded: watch::channel(false).0,
            lease: cache::QuotaLease::new(),
        });
        gaps.insert(key.clone(), Arc::downgrade(&flight));
        GapClaim::Leader(GapLeader(flight))
    }

    async fn resolve_gap(&self, key: &GapKey) -> Result<GapResolution> {
        let mut completion = match self.claim_gap(key, None) {
            GapClaim::Leader(flight) => return Ok(GapResolution::Leader(flight)),
            GapClaim::Waiting(completion) => completion,
        };
        for round in 0..2 {
            if let Ok(result) = timeout(GAP_WAIT_LIMIT, async {
                completion.wait_for(Option::is_some).await.map(|outcome| *outcome)
            })
            .await
            {
                return Ok(GapResolution::Finished(
                    result?.context("missing gap outcome")?,
                ));
            }
            match self.claim_gap(key, Some(&completion)) {
                GapClaim::Leader(flight) => return Ok(GapResolution::Leader(flight)),
                GapClaim::Waiting(next) if round == 0 => completion = next,
                GapClaim::Waiting(_) => return Ok(GapResolution::Finished(GapOutcome::Retry)),
            }
        }
        Ok(GapResolution::Finished(GapOutcome::Retry))
    }

    /// Only one whole-file write per cache key and representation at a time.
    /// A different representation may take over; its adoption retires the old
    /// version so the previous writer stops reserving capacity.
    fn claim_whole(&self, key: &str, metadata: &Metadata) -> Option<WholeLeader> {
        let mut flights = self.whole_flights.lock().unwrap();
        flights.retain(|_, flight| flight.strong_count() > 0);
        if let Some(flight) = flights.get(key).and_then(Weak::upgrade)
            && *flight.state.borrow() != WholeState::Done
            && flight.metadata == *metadata
        {
            return None;
        }
        let flight = Arc::new(WholeFlight {
            metadata: metadata.clone(),
            state: watch::channel(WholeState::Writing(0)).0,
        });
        flights.insert(key.to_owned(), Arc::downgrade(&flight));
        Some(WholeLeader(flight))
    }

    pub async fn wait_whole(&self, key: &str) -> bool {
        let receiver = {
            let mut flights = self.whole_flights.lock().unwrap();
            flights.retain(|_, flight| flight.strong_count() > 0);
            flights
                .get(key)
                .and_then(Weak::upgrade)
                .map(|flight| flight.state.subscribe())
        };
        let Some(mut receiver) = receiver else {
            return true;
        };
        loop {
            if *receiver.borrow_and_update() == WholeState::Done {
                return true;
            }
            match timeout(self.whole_stall_limit, receiver.changed()).await {
                Ok(Ok(())) => continue,
                Ok(Err(_)) => return true,
                Err(_) => return false,
            }
        }
    }

    async fn prepare(
        &self,
        source: &str,
        key: &str,
        span: Range<u64>,
        metadata: &Metadata,
        gap_policy: GapPolicy,
    ) -> Result<Prepared> {
        let plan = loop {
            let plan = self.cache.plan(key, span.clone(), metadata);
            let entries: Vec<_> = plan
                .iter()
                .filter_map(|piece| match piece {
                    Piece::Cached(entry, span) => Some((entry.clone(), span.clone())),
                    Piece::Missing(_) => None,
                })
                .collect();
            if self.entries_readable(entries).await {
                break plan;
            }
        };
        if !plan.iter().any(|piece| matches!(piece, Piece::Cached(..))) {
            return Ok(Prepared::Retry);
        }
        let version = if plan.iter().any(|piece| matches!(piece, Piece::Missing(_))) {
            let Some(version) = self.cache.version_for_patch(key, metadata) else {
                return Ok(Prepared::Retry);
            };
            Some(version)
        } else {
            None
        };

        tracing::debug!(
            start = span.start,
            end_exclusive = span.end,
            partial = version.is_some(),
            "cache hit"
        );
        let mut pending = VecDeque::from(plan);
        let mut parts = Vec::with_capacity(pending.len());
        let mut retries = 0_u8;
        // Acquire gaps in increasing byte order, even when a gap has split after waiting.
        while let Some(piece) = pending.pop_front() {
            match piece {
                Piece::Cached(entry, span) => parts.push(Part::Local { span, entry }),
                Piece::Missing(span) => {
                    let version = version.as_ref().context("missing cache version")?;
                    if !self.cache.is_current(version) {
                        return Ok(Prepared::Retry);
                    }
                    if matches!(gap_policy, GapPolicy::DeferAfterLeading) && !parts.is_empty() {
                        parts.push(Part::Gap { span, version: version.clone() });
                        continue;
                    }
                    let gap = GapKey { version: version.id(), span: span.clone() };
                    let flight = match self.resolve_gap(&gap).await? {
                        GapResolution::Leader(flight) => flight,
                        GapResolution::Finished(outcome) => {
                            match outcome {
                                GapOutcome::OriginHttpError(status) => {
                                    note_origin_http_error(status);
                                    return Ok(Prepared::Failure(plain(
                                        status,
                                        "shared origin request failed",
                                    )));
                                }
                                GapOutcome::Failed => {
                                    return Ok(Prepared::Failure(plain(
                                        StatusCode::BAD_GATEWAY,
                                        "shared origin request failed",
                                    )));
                                }
                                GapOutcome::Retry => {
                                    retries += 1;
                                    if retries >= MAX_GAP_RETRIES {
                                        return Ok(Prepared::Retry);
                                    }
                                    let plan = self.cache.plan(key, span, metadata);
                                    for piece in plan.into_iter().rev() {
                                        pending.push_front(piece);
                                    }
                                    continue;
                                }
                                GapOutcome::Capped => return Ok(Prepared::CappedGap),
                                GapOutcome::Ready => {
                                    retries = 0;
                                    let plan = self.cache.plan(key, span, metadata);
                                    for piece in plan.into_iter().rev() {
                                        pending.push_front(piece);
                                    }
                                    continue;
                                }
                            }
                        }
                    };
                    let current = self.cache.plan(key, span.clone(), metadata);
                    if current
                        .iter()
                        .any(|piece| matches!(piece, Piece::Cached(..)))
                    {
                        flight.finish(GapOutcome::Ready);
                        for piece in current.into_iter().rev() {
                            pending.push_front(piece);
                        }
                        continue;
                    }
                    let response = self.gap_response(source, &span, &flight).await?;
                    let status = response.status();
                    if status == StatusCode::RANGE_NOT_SATISFIABLE {
                        return Ok(Prepared::Retry);
                    }
                    if status.is_client_error() || status.is_server_error() {
                        return Ok(Prepared::Failure(relay_headers(
                            status,
                            response.headers(),
                            empty(),
                        )?));
                    }
                    let (actual_span, actual) = partial_metadata(&response).inspect_err(|_| {
                        flight.finish(GapOutcome::Failed);
                    })?;
                    if actual != *metadata {
                        tracing::info!("origin representation changed");
                        self.invalidate_version(version.clone(), &flight).await;
                        return Ok(Prepared::Retry);
                    }
                    if actual_span.start == span.start && actual_span.end < span.end {
                        flight.finish(GapOutcome::Capped);
                        return Ok(Prepared::CappedGap);
                    }
                    if actual_span != span {
                        flight.finish(GapOutcome::Failed);
                        anyhow::bail!("unexpected origin byte range");
                    }
                    parts.push(Part::RemoteRange {
                        body: response.into_body(),
                        version: Some(version.clone()),
                        span,
                        flight: Some(flight),
                    });
                }
            }
        }
        if version
            .as_ref()
            .is_some_and(|version| !self.cache.is_current(version))
        {
            return Ok(Prepared::Retry);
        }
        let entries: Vec<_> = parts
            .iter()
            .filter_map(|part| match part {
                Part::Local { span, entry } => Some((entry.clone(), span.clone())),
                _ => None,
            })
            .collect();
        if !self.entries_readable(entries).await {
            return Ok(Prepared::Retry);
        }
        Ok(Prepared::Parts(parts))
    }

    async fn gap_response(
        &self,
        source: &str,
        span: &Range<u64>,
        flight: &GapLeader,
    ) -> Result<Response<OriginBody>> {
        let result = self
            .origin
            .fetch_observed(source, Method::GET, Some(&range::upstream(span)))
            .await;
        match result.as_ref().map(Response::status) {
            Ok(StatusCode::RANGE_NOT_SATISFIABLE | StatusCode::PARTIAL_CONTENT) => {}
            Ok(status) if status.is_client_error() || status.is_server_error() => {
                flight.finish(GapOutcome::OriginHttpError(status));
            }
            _ => {
                flight.finish(GapOutcome::Failed);
                ensure!(result.is_err(), "origin ignored Range");
            }
        }
        result
    }

    fn stream(
        self: &Arc<Self>,
        parts: Vec<Part>,
        guard: Option<OwnedMutexGuard<()>>,
        local_context: Option<(String, Metadata)>,
    ) -> Body {
        let (sender, receiver) = mpsc::channel(4);
        let playback = self.clone();
        let failure = cache::DOWNLOAD_CACHE_FAILURE
            .try_with(Clone::clone)
            .ok()
            .flatten();
        let telemetry = events::CURRENT.try_with(Clone::clone).ok().flatten();
        tokio::spawn(cache::DOWNLOAD_CACHE_FAILURE.scope(failure, events::CURRENT.scope(telemetry, async move {
            let _guard = guard;
            for part in parts {
                let result = match part {
                    Part::Local { span, entry } => {
                        match playback.open_local_entry(entry, span.clone()).await {
                            Ok((file, offset)) => {
                                send_local(&sender, file, offset, span.end - span.start).await
                            }
                            Err(_) => {
                                let (source, metadata) = local_context.as_ref().expect("local playback context");
                                playback.recover_stream_range(&sender, source, metadata, span).await
                            }
                        }
                    }
                    Part::Gap { span, version } => {
                        let (source, metadata) = local_context.as_ref().expect("gap playback context");
                        playback.stream_gap(&sender, source, metadata, version, span).await
                    }
                    Part::RemoteRange {
                        body,
                        span,
                        version,
                        flight,
                    } => {
                        let length = span.end - span.start;
                        let writer = version.and_then(|version| {
                            playback.cache.writer_with_lease(
                                version,
                                span,
                                flight.as_ref().map(GapLeader::quota_lease),
                            )
                        });
                        let result = send_remote(
                            &sender,
                            body,
                            Some(length),
                            writer.map(BodyWriter::Interval),
                            flight.as_ref(),
                            None,
                        )
                        .await;
                        if let Some(flight) = flight {
                            flight.finish(if sender.is_closed() {
                                GapOutcome::Retry
                            } else if result.is_ok() {
                                GapOutcome::Ready
                            } else {
                                GapOutcome::Failed
                            });
                        }
                        result
                    }
                    Part::RemoteWhole { body, length, writer, flight } => {
                        let result = send_remote(
                            &sender,
                            body,
                            length,
                            writer.map(|writer| BodyWriter::Whole(*writer)),
                            None,
                            flight.as_ref(),
                        )
                        .await;
                        drop(flight);
                        result
                    }
                    Part::Passthrough { body, length } => {
                        send_remote(&sender, body, length, None, None, None).await
                    }
                };
                if let Err(error) = result {
                    if sender.is_closed() {
                        tracing::debug!("client closed playback response");
                    } else {
                        tracing::warn!(error = %format_args!("{error:#}"), "playback stream interrupted");
                        let kind = if error.downcast_ref::<tokio::time::error::Elapsed>().is_some() {
                            io::ErrorKind::TimedOut
                        } else {
                            io::ErrorKind::Other
                        };
                        let _ = sender.send(Err(io::Error::new(kind, error))).await;
                    }
                    break;
                }
            }
        }.in_current_span())));
        StreamBody::new(stream::unfold(receiver, |mut receiver| async {
            receiver.recv().await.map(|frame| (frame, receiver))
        }))
        .boxed_unsync()
    }
    async fn open_local_entry(
        &self,
        entry: Arc<Entry>,
        span: Range<u64>,
    ) -> Result<(std::fs::File, u64)> {
        let cache = self.cache.clone();
        tokio::task::spawn_blocking(move || {
            let (file, offset) = cache.open_entry(&entry, &span)?;
            entry.touch(&file);
            Ok((file, offset))
        })
        .await?
    }

    async fn entries_readable(&self, entries: Vec<(Arc<Entry>, Range<u64>)>) -> bool {
        if entries.is_empty() {
            return true;
        }
        let cache = self.cache.clone();
        tokio::task::spawn_blocking(move || {
            entries
                .into_iter()
                .all(|(entry, span)| cache.open_entry(&entry, &span).is_ok())
        })
        .await
        .unwrap_or(false)
    }

    async fn invalidate_version(&self, version: Arc<CacheVersion>, flight: &GapLeader) {
        if flight.is_superseded() {
            return;
        }
        let cache = self.cache.clone();
        let superseded = flight.subscribe_superseded();
        let _ = tokio::task::spawn_blocking(move || {
            if !*superseded.borrow() {
                cache.invalidate(&version);
            }
        })
        .await;
    }

    async fn stream_gap(
        &self,
        sender: &Sender,
        source: &str,
        metadata: &Metadata,
        version: Arc<CacheVersion>,
        span: Range<u64>,
    ) -> Result<()> {
        let key = cache::key(source);
        let mut retries = 0_u8;
        let mut pending = VecDeque::from([Piece::Missing(span)]);
        while let Some(piece) = pending.pop_front() {
            if sender.is_closed() {
                return Ok(());
            }
            let span = match piece {
                Piece::Cached(entry, span) => {
                    if let Ok((file, offset)) = self.open_local_entry(entry, span.clone()).await {
                        retries = 0;
                        send_local(sender, file, offset, span.end - span.start).await?;
                        continue;
                    }
                    span
                }
                Piece::Missing(span) => span,
            };
            ensure!(self.cache.is_current(&version), "cache representation changed during playback");
            let gap = GapKey { version: version.id(), span: span.clone() };
            let resolution = tokio::select! {
                biased;
                _ = sender.closed() => return Ok(()),
                result = self.resolve_gap(&gap) => result?,
            };
            let flight = match resolution {
                GapResolution::Leader(flight) => flight,
                GapResolution::Finished(GapOutcome::Ready) => {
                    retries = 0;
                    let plan = self.cache.plan(&key, span, metadata);
                    for piece in plan.into_iter().rev() {
                        pending.push_front(piece);
                    }
                    continue;
                }
                GapResolution::Finished(GapOutcome::Retry) => {
                    retries += 1;
                    ensure!(retries < MAX_GAP_RETRIES, "gap retry limit exceeded");
                    let plan = self.cache.plan(&key, span, metadata);
                    for piece in plan.into_iter().rev() {
                        pending.push_front(piece);
                    }
                    continue;
                }
                GapResolution::Finished(GapOutcome::OriginHttpError(status)) => {
                    note_origin_http_error(status);
                    anyhow::bail!("shared origin request failed with {status}");
                }
                GapResolution::Finished(GapOutcome::Failed | GapOutcome::Capped) => {
                    anyhow::bail!("shared origin request failed");
                }
            };
            let plan = self.cache.plan(&key, span.clone(), metadata);
            if plan.iter().any(|piece| matches!(piece, Piece::Cached(..))) {
                flight.finish(GapOutcome::Ready);
                for piece in plan.into_iter().rev() {
                    pending.push_front(piece);
                }
                continue;
            }
            let result = self.send_gap(sender, source, metadata, &version, span, &flight).await;
            flight.finish(if sender.is_closed() {
                GapOutcome::Retry
            } else if result.is_ok() {
                GapOutcome::Ready
            } else {
                GapOutcome::Failed
            });
            result?;
        }
        Ok(())
    }

    async fn send_gap(
        &self,
        sender: &Sender,
        source: &str,
        metadata: &Metadata,
        version: &Arc<CacheVersion>,
        span: Range<u64>,
        flight: &GapLeader,
    ) -> Result<()> {
        let response = tokio::select! {
            biased;
            _ = sender.closed() => return Ok(()),
            result = self.gap_response(source, &span, flight) => result?,
        };
        let status = response.status();
        note_origin_http_error(status);
        if status == StatusCode::RANGE_NOT_SATISFIABLE {
            self.invalidate_version(version.clone(), flight).await;
            flight.finish(GapOutcome::Retry);
        }
        ensure!(status == StatusCode::PARTIAL_CONTENT, "origin did not return the missing stream range");
        let (actual_span, actual) = partial_metadata(&response)?;
        if actual != *metadata {
            self.invalidate_version(version.clone(), flight).await;
            flight.finish(GapOutcome::Retry);
            anyhow::bail!("origin representation changed during playback");
        }
        if actual_span.start == span.start && actual_span.end < span.end {
            flight.finish(GapOutcome::Capped);
        }
        ensure!(actual_span == span, "unexpected origin byte range");
        ensure!(self.cache.is_current(version), "cache representation changed during playback");
        let length = span.end - span.start;
        let writer = self
            .cache
            .writer_with_lease(version.clone(), span, Some(flight.quota_lease()))
            .map(BodyWriter::Interval);
        send_remote(sender, response.into_body(), Some(length), writer, Some(flight), None).await
    }

    async fn recover_stream_range(
        &self,
        sender: &Sender,
        source: &str,
        metadata: &Metadata,
        span: Range<u64>,
    ) -> Result<()> {
        ensure!(
            metadata.etag.is_some(),
            "cannot recover stream without a strong ETag"
        );
        let upstream = range::upstream(&span);
        let response = tokio::select! {
            biased;
            _ = sender.closed() => return Ok(()),
            result = self.origin.fetch_observed(source, Method::GET, Some(&upstream)) => result?,
        };
        note_origin_http_error(response.status());
        ensure!(
            response.status() == StatusCode::PARTIAL_CONTENT,
            "origin did not return the missing stream range"
        );
        let (actual_span, actual) = partial_metadata(&response)?;
        ensure!(
            actual_span == span && actual == *metadata,
            "origin representation changed during playback"
        );
        let length = span.end - span.start;
        // Another request may already have adopted a newer version.
        let writer = self
            .cache
            .version_for_patch(&cache::key(source), metadata)
            .and_then(|version| self.cache.writer(version, span));
        send_remote(
            sender,
            response.into_body(),
            Some(length),
            writer.map(BodyWriter::Interval),
            None,
            None,
        )
        .await
    }
}

async fn send_local(
    sender: &Sender,
    file: std::fs::File,
    offset: u64,
    mut remaining: u64,
) -> Result<()> {
    let mut file = File::from_std(file);
    file.seek(SeekFrom::Start(offset)).await?;
    let mut buffer = vec![0; 64 * 1024];
    while remaining > 0 {
        let size = (remaining.min(buffer.len() as u64)) as usize;
        let size = file.read(&mut buffer[..size]).await?;
        ensure!(size != 0, "cache file ended early");
        events::record(|event| event.bytes(false, size));
        sender
            .send(Ok(Frame::data(Bytes::copy_from_slice(&buffer[..size]))))
            .await?;
        remaining -= size as u64;
    }
    Ok(())
}

async fn send_remote(
    sender: &Sender,
    mut body: OriginBody,
    length: Option<u64>,
    mut writer: Option<BodyWriter>,
    flight: Option<&GapLeader>,
    whole_flight: Option<&WholeLeader>,
) -> Result<()> {
    let mut received = 0_u64;
    let mut last = None;
    let mut superseded = flight.map(GapLeader::subscribe_superseded);
    let mut frame_wait: Option<(Instant, tokio::time::Instant)> = None;
    let disconnected = loop {
        if writer.is_some() && flight.is_some_and(GapLeader::is_superseded) {
            writer = None;
        }
        let (started, deadline) = *frame_wait.get_or_insert_with(|| {
            (Instant::now(), tokio::time::Instant::now() + TIMEOUT)
        });
        let frame = tokio::select! {
            _ = sender.closed() => break true,
            _ = async {
                if let Some(superseded) = superseded.as_mut() {
                    let _ = superseded.wait_for(|value| *value).await;
                }
            }, if writer.is_some() && superseded.is_some() => {
                writer = None;
                continue;
            }
            frame = timeout_at(deadline, body.frame()) => frame,
        };
        frame_wait = None;
        events::record(|event| event.add_origin_body_elapsed(started.elapsed()));
        let Some(frame) = frame? else { break false };
        let Ok(data) = frame?.into_data() else {
            continue;
        };
        if data.is_empty() {
            continue;
        }
        if let Some(whole) = whole_flight {
            whole.note_progress();
        }
        events::record(|event| event.bytes(true, data.len()));
        received = received
            .checked_add(data.len() as u64)
            .context("body too large")?;
        ensure!(
            length.is_none_or(|length| received <= length),
            "origin exceeded declared length"
        );
        if flight.is_some_and(GapLeader::is_superseded) {
            writer = None;
        }
        match &mut writer {
            Some(BodyWriter::Interval(writer)) => writer.write(&data).await,
            Some(BodyWriter::Whole(whole)) => {
                let retained = whole.write(&data).await.is_some();
                if !retained {
                    writer = None;
                }
            }
            None => {}
        }
        // Hold the final bytes until length is verified and the completed interval is published.
        if length == Some(received) {
            last = Some(data);
        } else if sender.send(Ok(Frame::data(data))).await.is_err() {
            break true;
        }
    };
    if flight.is_some_and(GapLeader::is_superseded) {
        writer = None;
    }
    if disconnected {
        // Reading the declared byte count does not prove the origin response ended:
        // a 206 without Content-Length is delimited by chunked framing or by closing
        // the connection. Publish only when the origin also ends cleanly in time.
        let complete =
            length == Some(received) && writer.is_some() && origin_ended(&mut body).await;
        match writer {
            Some(BodyWriter::Interval(writer)) if complete => writer.finish().await,
            Some(BodyWriter::Interval(writer)) => writer.finish_interrupted().await,
            Some(BodyWriter::Whole(writer)) if complete => writer.finish().await,
            _ => {}
        }
        return Ok(());
    }
    ensure!(
        length.is_none_or(|length| received == length),
        "origin ended early"
    );
    match writer {
        Some(BodyWriter::Interval(writer)) => writer.finish().await,
        Some(BodyWriter::Whole(writer)) => writer.finish().await,
        None => {}
    }
    if let Some(last) = last {
        sender.send(Ok(Frame::data(last))).await?;
    }
    Ok(())
}

/// How long a playback that already left waits for the origin to end a response
/// whose declared bytes have been received.
const END_OF_RESPONSE: std::time::Duration = std::time::Duration::from_secs(2);

/// Waits a bounded time for the origin body to end on its own. Further data, a
/// timeout, or a transport and framing error leaves the response unconfirmed.
async fn origin_ended(body: &mut OriginBody) -> bool {
    loop {
        let Ok(frame) = timeout(END_OF_RESPONSE, body.frame()).await else {
            return false;
        };
        let frame = match frame {
            // The origin ended its response.
            None => return true,
            // A transport or framing error, such as an unfinished chunked body.
            Some(Err(_)) => return false,
            Some(Ok(frame)) => frame,
        };
        if frame.into_data().is_ok_and(|data| !data.is_empty()) {
            return false;
        }
    }
}

fn partial_metadata(response: &Response<OriginBody>) -> Result<(Range<u64>, Metadata)> {
    let headers = response.headers();
    identity(headers)?;
    let (span, size) = headers
        .get(header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .and_then(range::content_range)
        .context("invalid Content-Range")?;
    ensure!(
        content_length(headers)?.is_none_or(|length| length == span.end - span.start),
        "invalid origin length"
    );
    Ok((span, origin_metadata(response, size)?))
}

fn origin_metadata(response: &Response<OriginBody>, size: u64) -> Result<Metadata> {
    let headers = response.headers();
    let target = response
        .extensions()
        .get::<FinalTarget>()
        .context("missing origin target")?;
    let etag = headers
        .get(header::ETAG)
        .and_then(|value| value.to_str().ok())
        .filter(|value| {
            value.len() >= 2
                && value.starts_with('"')
                && value.ends_with('"')
                && !value[1..value.len() - 1].contains('"')
        })
        .map(str::to_owned);
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    Ok(Metadata {
        target: target.0.clone(),
        size,
        etag,
        content_type,
    })
}

fn invalid_hls_key_length(status: StatusCode, stage: &'static str) -> anyhow::Error {
    events::record(|event| event.note_failure_if_unset(Failure {
        code: "invalid_hls_key_length",
        stage,
        status: Some(status.as_u16()),
        retryable: false,
    }));
    anyhow::anyhow!("invalid AES-128 key length")
}

async fn collect_limited(origin: Response<OriginBody>, limit: usize) -> Result<Bytes> {
    let status = origin.status().as_u16();
    let body = origin.into_body().map_frame(|frame| {
        if let Some(data) = frame.data_ref() {
            events::record(|event| event.bytes(true, data.len()));
        }
        frame
    });
    let started = Instant::now();
    let result = match timeout(TIMEOUT, Limited::new(body, limit).collect()).await {
        Ok(result) => result.map_err(anyhow::Error::from_boxed).map(|body| body.to_bytes()),
        Err(error) => Err(error.into()),
    };
    events::record(|event| event.add_origin_body_elapsed(started.elapsed()));
    result.inspect_err(|error| {
        events::record(|event| event.note_failure_if_unset(Failure {
            code: if error.is::<tokio::time::error::Elapsed>() {
                "body_timeout"
            } else {
                "body_read_failed"
            },
            stage: "body",
            status: Some(status),
            retryable: !error.is::<http_body_util::LengthLimitError>(),
        }));
    })
}

fn content_length(headers: &HeaderMap) -> Result<Option<u64>> {
    headers
        .get(header::CONTENT_LENGTH)
        .map(|value| Ok(value.to_str()?.parse()?))
        .transpose()
}

fn identity(headers: &HeaderMap) -> Result<()> {
    ensure!(
        headers
            .get(header::CONTENT_ENCODING)
            .is_none_or(|value| { value.as_bytes().eq_ignore_ascii_case(b"identity") }),
        "origin encoded the representation"
    );
    Ok(())
}

fn media_response(
    requested: Requested,
    span: Range<u64>,
    metadata: &Metadata,
    body: Body,
) -> Result<Response<Body>> {
    let mut response = Response::builder()
        .header(header::CONTENT_LENGTH, span.end - span.start)
        .header(header::ACCEPT_RANGES, "bytes");
    if !matches!(requested, Requested::Whole) {
        response = response.status(StatusCode::PARTIAL_CONTENT).header(
            header::CONTENT_RANGE,
            format!("bytes {}-{}/{}", span.start, span.end - 1, metadata.size),
        );
    }
    if let Some(content_type) = &metadata.content_type {
        response = response.header(header::CONTENT_TYPE, content_type);
    }
    if let Some(etag) = &metadata.etag {
        response = response.header(header::ETAG, etag);
    }
    Ok(response.body(body)?)
}

fn note_origin_http_error(status: StatusCode) {
    if status.is_client_error() || status.is_server_error() {
        events::record(|event| event.note_failure_if_unset(Failure {
            code: "origin_http_error",
            stage: "response",
            status: Some(status.as_u16()),
            retryable: status.is_server_error(),
        }));
    }
}

fn relay_headers(status: StatusCode, headers: &HeaderMap, body: Body) -> Result<Response<Body>> {
    note_origin_http_error(status);
    let mut response = Response::builder().status(status);
    if status.is_success() {
        for name in [
            header::CONTENT_LENGTH,
            header::CONTENT_TYPE,
            header::ACCEPT_RANGES,
            header::ETAG,
            header::LAST_MODIFIED,
        ] {
            if let Some(value) = headers.get(&name) {
                response = response.header(name, value);
            }
        }
    } else if status == StatusCode::RANGE_NOT_SATISFIABLE
        && let Some(value) = headers.get(header::CONTENT_RANGE)
    {
        response = response.header(header::CONTENT_RANGE, value);
    }
    Ok(response.body(body)?)
}

fn unsatisfiable(size: u64) -> Result<Response<Body>> {
    Ok(Response::builder()
        .status(StatusCode::RANGE_NOT_SATISFIABLE)
        .header(header::CONTENT_RANGE, format!("bytes */{size}"))
        .body(empty())?)
}

pub(crate) fn plain(status: StatusCode, message: &'static str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(full(Bytes::from_static(message.as_bytes())))
        .unwrap()
}

fn empty() -> Body {
    full(Bytes::new())
}

pub(crate) fn full(bytes: Bytes) -> Body {
    Full::new(bytes)
        .map_err(|never| match never {})
        .boxed_unsync()
}

#[cfg(test)]
#[test]
fn large_signed_playlist_remains_playable_with_shorter_urls() {
    let root = tempfile::tempdir().unwrap();
    let cache = Cache::open(root.path().to_owned(), 1024 * 1024, "").unwrap();
    let origin = Origin::new(Origin::parse_hosts("media.example.com").unwrap(), false).unwrap();
    let mut playback = Playback::new(cache, origin);
    playback.signing_key = Some(
        ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &[1; 32]),
    );
    let _events = playback.subscribe_events();
    let source = "https://media.example.com/main.m3u8";
    let segment = "#EXTINF:1,\nhttps://media.example.com/segment.ts\n";
    let manifest = format!("#EXTM3U\n{}#EXT-X-ENDLIST\n", segment.repeat(50_000));
    assert!(manifest.len() < hls::MAX_PLAYLIST_BYTES);
    assert!(playback.playlist_response(PlaylistEntry::Root(source), &manifest, true).is_ok());
}
