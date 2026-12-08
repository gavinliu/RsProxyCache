use std::{
    collections::HashSet,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, Uri, header};
use http_body_util::Empty;
use hyper::{body::Incoming, client::conn::http1};
use hyper_util::rt::TokioIo;
use rustls::{ClientConfig, pki_types::ServerName};
#[cfg(not(any(target_os = "android", target_env = "ohos")))]
use rustls_platform_verifier::ConfigVerifierExt;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpStream, lookup_host},
    time::timeout,
};
use tokio_rustls::TlsConnector;

use crate::events::{self, Failure};

mod timing;
pub(crate) use timing::OriginBody;
use timing::{Attempt, Phase, Timing};

#[derive(Debug)]
struct OriginHostDenied;

impl std::fmt::Display for OriginHostDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("source host is not allowed")
    }
}

impl std::error::Error for OriginHostDenied {}

pub(crate) fn validation_failure(error: &anyhow::Error) -> Failure {
    let code = if error.is::<OriginHostDenied>() {
        "origin_host_denied"
    } else if error.is::<OriginAddressDenied>() {
        "origin_address_denied"
    } else {
        "invalid_source_url"
    };
    Failure {
        code,
        stage: "validate",
        status: None,
        retryable: false,
    }
}

pub const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub(crate) struct OriginAddressDenied;

impl std::fmt::Display for OriginAddressDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("no permitted origin address")
    }
}

impl std::error::Error for OriginAddressDenied {}

#[derive(Clone)]
pub struct FinalTarget(pub String);

#[derive(Clone)]
pub(crate) struct FinalUrl(pub String);

/// Headers the proxy manages per request or per connection. Configured
/// origin headers must not override them: Host and Range follow the validated
/// target and the requested bytes, Accept-Encoding must stay identity for the
/// byte cache, conditional headers would change response semantics, and the
/// rest are hop-by-hop.
const MANAGED_HEADERS: &[&str] = &[
    "host",
    "range",
    "accept-encoding",
    "if-match",
    "if-none-match",
    "if-modified-since",
    "if-unmodified-since",
    "if-range",
    "connection",
    "content-length",
    "transfer-encoding",
    "keep-alive",
    "te",
    "trailer",
    "upgrade",
    "expect",
    "proxy-authenticate",
    "proxy-authorization",
];

/// Fixed headers bound to one explicit HTTPS origin (host and port). The
/// allowlist decides which origins may be fetched; a binding separately
/// decides which origins may receive credentials.
pub struct OriginHeaders {
    host: String,
    port: u16,
    headers: HeaderMap,
}

/// Explicit opt-in rule allowing redirected responses from a known entry host
/// to share one verifiable cache target across rotating CDN target hosts and
/// ephemeral dispatch query parameters.
///
/// The canonical asset identity still binds the rule, scheme, final URL path,
/// and all non-ignored query parameters; changing the path or any other query
/// parameter produces a distinct target even when ETag and size match.
pub struct RedirectAssetRule {
    entry_hosts: HostRules,
    target_hosts: HostRules,
    ignore_query: HashSet<String>,
    fingerprint: String,
}

/// Origin host allowlist rules: exact hosts, leftmost-label wildcards
/// (`*.example.com` matches subdomains at any depth on dot boundaries, not
/// the apex), or a standalone `*` allowing every host. Rules only decide
/// which hosts may be fetched; the public-address filter still applies.
pub struct HostRules {
    exact: HashSet<String>,
    /// Stored with a leading dot so `ends_with` enforces the dot boundary.
    suffixes: HashSet<String>,
    any: bool,
}

impl HostRules {
    pub fn is_empty(&self) -> bool {
        !self.any && self.exact.is_empty() && self.suffixes.is_empty()
    }

    /// Whether the rules allow every host (`*`). The standalone service
    /// rejects combining this with private origins: that would widen a
    /// deployment's limited private authorization to every network target.
    pub fn is_any(&self) -> bool {
        self.any
    }

    pub fn len(&self) -> usize {
        usize::from(self.any) + self.exact.len() + self.suffixes.len()
    }

    fn allows(&self, host: &str) -> bool {
        self.any
            || self.exact.contains(host)
            || self
                .suffixes
                .iter()
                .any(|suffix| host.ends_with(suffix.as_str()))
    }
    fn canonical_entries(&self) -> Vec<String> {
        let mut items: Vec<String> = self
            .exact
            .iter()
            .cloned()
            .chain(self.suffixes.iter().map(|suffix| format!("*{suffix}")))
            .collect();
        items.sort_unstable();
        items
    }
}

pub struct Origin {
    hosts: HostRules,
    allow_private: bool,
    headers: Vec<OriginHeaders>,
    redirect_assets: Vec<RedirectAssetRule>,
    tls: TlsConnector,
}

impl Origin {
    /// Parses a comma-separated host rule list, as accepted by
    /// `RPC_ORIGIN_HOSTS` and the mobile SDK startup configuration. Entries
    /// are case-insensitive: an exact host, `*.suffix` for subdomains only,
    /// or a standalone `*`. An empty list parses to empty rules; callers
    /// decide whether that is an error.
    pub fn parse_hosts(hosts: &str) -> Result<HostRules> {
        let mut rules = HostRules {
            exact: HashSet::new(),
            suffixes: HashSet::new(),
            any: false,
        };
        for entry in hosts.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            let entry = entry.to_ascii_lowercase();
            if entry == "*" {
                rules.any = true;
            } else if let Some(suffix) = entry.strip_prefix("*.") {
                ensure!(
                    !suffix.is_empty()
                        && !suffix.starts_with('.')
                        && !suffix.ends_with('.')
                        && !suffix.contains("..")
                        && suffix
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.'),
                    "invalid wildcard host rule {entry:?}"
                );
                rules.suffixes.insert(format!(".{suffix}"));
            } else {
                ensure!(
                    !entry.bytes().any(|b| b.is_ascii_whitespace()
                        || matches!(b, b'*' | b'/' | b'\\' | b'@' | b'#' | b'?')),
                    "invalid host rule {entry:?}"
                );
                rules.exact.insert(entry);
            }
        }
        ensure!(
            !rules.any || (rules.exact.is_empty() && rules.suffixes.is_empty()),
            "`*` must be the only host rule"
        );
        Ok(rules)
    }

    pub fn new(hosts: HostRules, allow_private: bool) -> Result<Self> {
        #[cfg(not(any(target_os = "android", target_env = "ohos")))]
        let tls = ClientConfig::with_platform_verifier()?;
        #[cfg(any(target_os = "android", target_env = "ohos"))]
        let tls = ClientConfig::builder()
            .with_root_certificates(rustls::RootCertStore::from_iter(
                webpki_roots::TLS_SERVER_ROOTS.iter().cloned(),
            ))
            .with_no_client_auth();
        Ok(Self::with_client_config(hosts, allow_private, tls))
    }

    fn with_client_config(hosts: HostRules, allow_private: bool, tls: ClientConfig) -> Self {
        Self {
            hosts,
            allow_private,
            headers: Vec::new(),
            redirect_assets: Vec::new(),
            tls: TlsConnector::from(Arc::new(tls)),
        }
    }

    /// Parses a JSON object keyed by explicit HTTPS origin (`https://host` or
    /// `https://host:port`), each value an object of header names to values.
    /// This is the format of `RPC_ORIGIN_HEADERS` and the mobile SDK startup
    /// configuration.
    pub fn parse_headers(json: &str) -> Result<Vec<OriginHeaders>> {
        let object: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json)
            .context("origin headers must be a JSON object keyed by https origin")?;
        let mut bindings: Vec<OriginHeaders> = Vec::with_capacity(object.len());
        for (origin, fields) in object {
            let uri: Uri = origin
                .parse()
                .with_context(|| format!("invalid origin header binding {origin:?}"))?;
            ensure!(
                uri.scheme_str() == Some("https"),
                "origin header binding {origin:?} must use https"
            );
            ensure!(
                !origin.contains(['#', '\\', '@']),
                "invalid origin header binding {origin:?}"
            );
            ensure!(
                uri.path() == "/" && uri.query().is_none(),
                "origin header binding {origin:?} must contain only scheme, host and port"
            );
            let host = host(&uri)?.to_ascii_lowercase();
            let port = uri.port_u16().unwrap_or(443);
            ensure!(
                !bindings
                    .iter()
                    .any(|binding| binding.host == host && binding.port == port),
                "duplicate origin header binding {origin:?}"
            );
            let fields = fields
                .as_object()
                .with_context(|| format!("headers for {origin:?} must be a JSON object"))?;
            let mut headers = HeaderMap::with_capacity(fields.len());
            for (name, value) in fields {
                let value = value
                    .as_str()
                    .context("origin header values must be strings")?;
                let name = HeaderName::from_bytes(name.as_bytes())
                    .with_context(|| format!("invalid origin header name {name:?}"))?;
                ensure!(
                    !MANAGED_HEADERS.contains(&name.as_str()),
                    "origin header {name} is managed by the proxy"
                );
                let value = HeaderValue::from_str(value)
                    .with_context(|| format!("invalid value for origin header {name:?}"))?;
                headers.insert(name, value);
            }
            bindings.push(OriginHeaders {
                host,
                port,
                headers,
            });
        }
        Ok(bindings)
    }

    /// Binds fixed headers to their explicit HTTPS origins. Every request and
    /// every redirect hop is re-matched; targets without a binding, and any
    /// plain HTTP target, receive none of these headers. Values may be
    /// credentials; they are never logged.
    pub fn with_headers(mut self, bindings: Vec<OriginHeaders>) -> Self {
        self.headers = bindings;
        self
    }

    /// Parses a JSON array of explicit redirect asset rules (`RPC_REDIRECT_ASSET_RULES`):
    /// `[{"entryHosts": ["entry.example.com"], "targetHosts": ["*.cdn.example"], "ignoreQuery": ["token"]}]`.
    /// Wildcard `*` is rejected for both `entryHosts` and `targetHosts`.
    pub fn parse_redirect_asset_rules(json: &str) -> Result<Vec<RedirectAssetRule>> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields, rename_all = "camelCase")]
        struct RawRule {
            entry_hosts: Vec<String>,
            target_hosts: Vec<String>,
            #[serde(default)]
            ignore_query: Vec<String>,
        }

        let raw: Vec<RawRule> = serde_json::from_str(json)
            .context("redirect asset rules must be a JSON array of rule objects")?;
        let mut rules = Vec::with_capacity(raw.len());
        for item in raw {
            ensure!(
                !item.entry_hosts.is_empty(),
                "redirect asset rule entryHosts must not be empty"
            );
            ensure!(
                !item.target_hosts.is_empty(),
                "redirect asset rule targetHosts must not be empty"
            );
            let entry_hosts = Self::parse_hosts(&item.entry_hosts.join(","))
                .context("invalid redirect asset rule entryHosts")?;
            ensure!(
                !entry_hosts.is_any(),
                "redirect asset rule entryHosts must not use *"
            );
            let target_hosts = Self::parse_hosts(&item.target_hosts.join(","))
                .context("invalid redirect asset rule targetHosts")?;
            ensure!(
                !target_hosts.is_any(),
                "redirect asset rule targetHosts must not use *"
            );
            let mut ignore_query = HashSet::with_capacity(item.ignore_query.len());
            for name in item.ignore_query {
                ensure!(
                    !name.is_empty() && !name.contains(['&', '=', '\0']),
                    "redirect asset rule ignoreQuery contains invalid parameter name"
                );
                ignore_query.insert(name);
            }
            let fingerprint =
                Self::redirect_rule_fingerprint(&entry_hosts, &target_hosts, &ignore_query);
            rules.push(RedirectAssetRule {
                entry_hosts,
                target_hosts,
                ignore_query,
                fingerprint,
            });
        }
        Ok(rules)
    }

    fn redirect_rule_fingerprint(
        entry_hosts: &HostRules,
        target_hosts: &HostRules,
        ignore_query: &HashSet<String>,
    ) -> String {
        let mut ignored: Vec<&str> = ignore_query.iter().map(String::as_str).collect();
        ignored.sort_unstable();
        let canonical = format!(
            "redirect-rule-v1\0entry:{}\0target:{}\0ignore:{}",
            entry_hosts.canonical_entries().join(","),
            target_hosts.canonical_entries().join(","),
            ignored.join("\x1f")
        );
        crate::cache::key(&canonical)
    }

    /// Enables explicit redirect asset normalization rules. Unmatched requests
    /// keep strict full-URL target isolation.
    pub fn with_redirect_asset_rules(mut self, rules: Vec<RedirectAssetRule>) -> Self {
        self.redirect_assets = rules;
        self
    }

    fn final_target(
        &self,
        entry_host: &str,
        final_url: &str,
        final_uri: &Uri,
        redirected: bool,
    ) -> String {
        if !redirected || self.redirect_assets.is_empty() {
            return crate::cache::key(final_url);
        }
        let Ok(target_host) = host(final_uri).map(str::to_ascii_lowercase) else {
            return crate::cache::key(final_url);
        };
        let Some(scheme) = final_uri.scheme_str() else {
            return crate::cache::key(final_url);
        };
        let Some(rule) = self.redirect_assets.iter().find(|rule| {
            rule.entry_hosts.allows(entry_host) && rule.target_hosts.allows(&target_host)
        }) else {
            return crate::cache::key(final_url);
        };
        let port = final_uri
            .port_u16()
            .unwrap_or(if scheme == "https" { 443 } else { 80 });
        // Preserve the exact wire path and raw non-ignored query segments from
        // the validated URI without decoding or re-encoding.
        let kept_query = final_uri
            .query()
            .map(|raw| {
                raw.split('&')
                    .filter(|segment| {
                        let name = segment.split_once('=').map_or(*segment, |(key, _)| key);
                        !rule.ignore_query.contains(name)
                    })
                    .collect::<Vec<_>>()
                    .join("&")
            })
            .unwrap_or_default();
        let canonical = format!(
            "redirect-asset-v1\0{}\0{scheme}\0{port}\0{}\0{kept_query}",
            rule.fingerprint,
            final_uri.path(),
        );
        crate::cache::key(&canonical)
    }

    fn headers_for(&self, uri: &Uri) -> Option<&HeaderMap> {
        if uri.scheme_str() != Some("https") {
            return None;
        }
        let host = host(uri).ok()?.to_ascii_lowercase();
        let port = uri.port_u16().unwrap_or(443);
        self.headers
            .iter()
            .find(|binding| binding.host == host && binding.port == port)
            .map(|binding| &binding.headers)
    }

    pub fn validate(&self, source: &str) -> Result<Uri> {
        let uri: Uri = source.parse().context("invalid source URI")?;
        ensure!(
            matches!(uri.scheme_str(), Some("http" | "https")),
            "invalid source scheme"
        );
        ensure!(!source.contains(['#', '\\']), "invalid source URI");
        let authority = uri.authority().context("missing source authority")?;
        ensure!(!authority.as_str().contains('@'), "userinfo is forbidden");
        ensure!(
            self.hosts.allows(&host(&uri)?.to_ascii_lowercase()),
            OriginHostDenied
        );
        Ok(uri)
    }

    pub async fn fetch(
        &self,
        source: &str,
        method: Method,
        range: Option<&str>,
    ) -> Result<Response<Incoming>> {
        let result = self.fetch_inner(source, method, range, TIMEOUT).await;
        if let Err(error) = &result {
            events::record(|event| {
                let failure = if error.is::<OriginHostDenied>() || error.is::<OriginAddressDenied>()
                {
                    validation_failure(error)
                } else {
                    Failure {
                        code: if error.is::<tokio::time::error::Elapsed>() {
                            "origin_timeout"
                        } else {
                            "origin_request_failed"
                        },
                        stage: "origin",
                        status: None,
                        retryable: true,
                    }
                };
                event.note_failure_if_unset(failure);
            });
        }
        result
    }

    pub(crate) async fn fetch_observed(
        &self,
        source: &str,
        method: Method,
        range: Option<&str>,
    ) -> Result<Response<OriginBody>> {
        let mut response = self.fetch(source, method, range).await?;
        let attempt = response.extensions_mut().remove::<Attempt>();
        Ok(response.map(|body| OriginBody::new(body, attempt)))
    }

    async fn fetch_inner(
        &self,
        source: &str,
        method: Method,
        range: Option<&str>,
        headers_timeout: Duration,
    ) -> Result<Response<Incoming>> {
        let entry_host = host(&self.validate(source)?).map(str::to_ascii_lowercase)?;
        let mut source = source.to_owned();
        for hop in 0..=5 {
            let started = Instant::now();
            let uri = self.validate(&source)?;
            let attempt = Attempt::new(&source, hop, started);
            let mut timing = Timing::default();
            let result = timeout(
                headers_timeout,
                self.send(&uri, method.clone(), range, &mut timing),
            )
            .await;
            timing.finish_phase();
            let elapsed_ms = events::millis(started.elapsed());
            if let Some(attempt) = &attempt {
                match result.as_ref().ok().and_then(|res| res.as_ref().ok()).map(|r| r.status().as_u16()) {
                    Some(status) => attempt.report_response(&timing, elapsed_ms, status),
                    None => attempt.report_failure(&timing, elapsed_ms, result.is_err()),
                }
            }
            let mut response = result
                .context("origin headers timed out")?
                .context("origin request failed")?;
            let status = response.status().as_u16();
            if response.status().is_client_error() || response.status().is_server_error() {
                tracing::warn!(
                    status,
                    hop,
                    range,
                    elapsed_ms,
                    "origin returned an error status"
                );
            } else {
                tracing::debug!(status, hop, range, elapsed_ms, "origin response headers");
            }
            if !matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
                let target = self.final_target(&entry_host, &source, &uri, hop > 0);
                response.extensions_mut().insert(FinalTarget(target));
                response.extensions_mut().insert(FinalUrl(source));
                if let Some(attempt) = attempt {
                    response.extensions_mut().insert(attempt);
                }
                return Ok(response);
            }
            let location = response.headers().get(header::LOCATION);
            let target = (|| -> Result<String> {
                let value = location.context("redirect without Location")?.to_str()?;
                ensure!(!value.is_empty(), "empty redirect Location");
                if value.starts_with("https://") || value.starts_with("http://") {
                    Ok(value.to_owned())
                } else {
                    Ok(url::Url::parse(&source)?.join(value)?.to_string())
                }
            })();
            let validation = target.as_deref().ok().map(|next| self.validate(next));
            events::record(|event| {
                let next = target.as_deref().ok();
                let to_url = next.and_then(events::event_origin);
                event.event(
                    "redirect",
                    serde_json::json!({
                        "httpStatus": status, "hop": hop + 1,
                        "fromUrl": events::event_origin(&source),
                        "toUrl": to_url,
                        "targetHost": to_url.as_deref().and_then(|url| url.parse::<Uri>().ok())
                            .and_then(|uri| uri.host().map(str::to_owned)),
                        "allowed": matches!(validation, Some(Ok(_))),
                    }),
                );
            });
            let redirect_failure = |code| {
                events::record(|event| event.note_failure(Failure {
                    code, stage: "redirect", status: Some(status), retryable: false,
                }));
            };
            let next = target.inspect_err(|_| {
                redirect_failure(if location.is_none() {
                    "redirect_missing_location"
                } else {
                    "redirect_invalid_location"
                });
            })?;
            if let Some(Err(error)) = validation {
                let mut failure = validation_failure(&error);
                if failure.code == "origin_host_denied" {
                    failure.status = Some(status);
                    events::record(|event| event.note_failure(failure));
                } else {
                    redirect_failure("redirect_invalid_location");
                }
                return Err(error);
            }
            if hop == 5 {
                redirect_failure("redirect_limit_exceeded");
                break;
            }
            source = next;
        }
        bail!("too many redirects")
    }

    async fn send(
        &self,
        uri: &Uri,
        method: Method,
        range: Option<&str>,
        timing: &mut Timing,
    ) -> Result<Response<Incoming>> {
        let host = host(uri)?;
        let https = uri.scheme_str() == Some("https");
        let port = uri.port_u16().unwrap_or(if https { 443 } else { 80 });

        // Resolve once and connect directly to an approved address.
        let mut addresses = match host.parse::<IpAddr>() {
            Ok(ip) => vec![SocketAddr::new(ip, port)],
            Err(_) => timing
                .measure(Phase::Dns, lookup_host((host, port)))
                .await
                .context("resolve origin host")?
                .collect(),
        };
        timing.set_phase(Phase::AddressFilter);
        addresses.retain(|address| self.allow_private || public(address.ip()));
        if addresses.is_empty() {
            return Err(OriginAddressDenied.into());
        }
        let stream = timing
            .measure(Phase::Tcp, TcpStream::connect(addresses.as_slice()))
            .await
            .context("connect to origin")?;
        timing.set_phase(Phase::RequestHeaders);
        let target = uri.path_and_query().map_or("/", |value| value.as_str());
        let target = if target.starts_with('?') {
            format!("/{target}")
        } else {
            target.to_owned()
        };
        let mut request = Request::builder()
            .method(method)
            .uri(target)
            .header(
                header::HOST,
                uri.authority().context("missing authority")?.as_str(),
            )
            .header(header::ACCEPT_ENCODING, "identity");
        if let Some(range) = range {
            request = request.header(header::RANGE, range);
        }
        if let Some(headers) = self.headers_for(uri) {
            for (name, value) in headers {
                request = request.header(name, value);
            }
        }
        let request = request.body(Empty::new())?;
        if https {
            let stream = timing
                .measure(Phase::Tls, async {
                    let name = ServerName::try_from(host.to_owned())?;
                    self.tls
                        .connect(name, stream)
                        .await
                        .context("origin TLS handshake")
                })
                .await?;
            timing
                .measure(Phase::RequestHeaders, send(stream, request))
                .await
        } else {
            timing
                .measure(Phase::RequestHeaders, send(stream, request))
                .await
        }
    }
}

async fn send<T>(stream: T, request: Request<Empty<bytes::Bytes>>) -> Result<Response<Incoming>>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(connection);
    Ok(sender.send_request(request).await?)
}

fn host(uri: &Uri) -> Result<&str> {
    Ok(uri
        .host()
        .context("missing host")?
        .trim_start_matches('[')
        .trim_end_matches(']'))
}

fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !matches!(
                (a, b, c),
                (0 | 10 | 127 | 224..=255, _, _)
                    | (100, 64..=127, _)
                    | (169, 254, _)
                    | (172, 16..=31, _)
                    | (192, 0, 0 | 2)
                    | (192, 88, 99)
                    | (192, 168, _)
                    | (198, 18 | 19, _)
                    | (198, 51, 100)
                    | (203, 0, 113)
            )
        }
        IpAddr::V6(ip) => {
            if let Some(v4) = ip.to_ipv4_mapped() {
                return public(IpAddr::V4(v4));
            }
            let [first, second, ..] = ip.segments();
            // Global unicast only, excluding special-use allocations and transition ranges.
            first & 0xe000 == 0x2000
                && !(first == 0x2001 && (second < 0x0200 || second == 0x0db8))
                && first != 0x2002
                && first & 0xfff0 != 0x3ff0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn origin(json: &str) -> Origin {
        Origin::new(Origin::parse_hosts("media.example.com").unwrap(), false)
            .unwrap()
            .with_headers(Origin::parse_headers(json).unwrap())
    }

    fn rules(config: &str) -> HostRules {
        Origin::parse_hosts(config).unwrap()
    }

    #[test]
    fn exact_rules_match_one_host_case_insensitively() {
        let origin = Origin::new(rules("Media.Example.com"), false).unwrap();
        assert!(origin.validate("https://MEDIA.EXAMPLE.COM/v.mp4").is_ok());
        assert!(
            origin
                .validate("https://sub.media.example.com/v.mp4")
                .is_err()
        );
        assert!(origin.validate("https://example.com/v.mp4").is_err());
    }

    #[test]
    fn wildcard_rules_match_subdomains_on_dot_boundaries() {
        let origin = Origin::new(rules("*.example.test"), false).unwrap();
        assert!(origin.validate("https://a.example.test/v.mp4").is_ok());
        assert!(origin.validate("https://a.b.example.test/v.mp4").is_ok());
        assert!(origin.validate("https://A.EXAMPLE.TEST/v.mp4").is_ok());
        // The apex and lookalike hosts are not subdomains.
        assert!(origin.validate("https://example.test/v.mp4").is_err());
        assert!(origin.validate("https://evilexample.test/v.mp4").is_err());
        assert!(origin.validate("https://example.test.other.test/v.mp4").is_err());
    }

    #[test]
    fn wildcard_and_exact_rules_combine() {
        let origin = Origin::new(rules("example.test,*.example.test"), false).unwrap();
        assert!(origin.validate("https://example.test/v.mp4").is_ok());
        assert!(origin.validate("https://a.example.test/v.mp4").is_ok());
        assert!(origin.validate("https://example.invalid/v.mp4").is_err());
    }

    #[test]
    fn star_allows_every_host_but_keeps_uri_checks() {
        assert!(rules("*").is_any());
        assert!(!rules("a.com,*.b.com").is_any());
        let origin = Origin::new(rules("*"), false).unwrap();
        assert!(origin.validate("https://any.random.host/v.mp4").is_ok());
        // The address filter is separate from host rules.
        assert!(origin.validate("http://127.0.0.1/v.mp4").is_ok());
        assert!(origin.validate("ftp://any.host/v.mp4").is_err());
        assert!(origin.validate("https://user@any.host/v.mp4").is_err());
    }

    #[test]
    fn star_must_be_the_only_rule() {
        for config in ["*,a.com", "a.com,*", "*.a.com,*"] {
            assert!(Origin::parse_hosts(config).is_err(), "{config}");
        }
        assert!(Origin::parse_hosts(" * ").unwrap().allows("a.com"));
    }

    #[test]
    fn rejects_malformed_host_rules() {
        for config in [
            "*.",
            "*..com",
            "*.com.",
            "*.*.com",
            "*.a b.com",
            "*.a/b.com",
            "a*.com",
            "a.*.com",
            "a b.com",
            "a/b.com",
            "a\\b.com",
            "user@a.com",
            "a.com#x",
        ] {
            assert!(Origin::parse_hosts(config).is_err(), "{config}");
        }
    }

    #[test]
    fn empty_config_parses_to_empty_rules_and_duplicates_collapse() {
        let empty = Origin::parse_hosts(" , ").unwrap();
        assert!(empty.is_empty());
        assert_eq!(empty.len(), 0);
        assert!(!empty.allows("a.com"));
        assert_eq!(rules("a.com,A.COM,*.b.com,*.B.COM").len(), 2);
    }

    #[test]
    fn parses_headers_bound_to_explicit_https_origins() {
        let bindings = Origin::parse_headers(
            r#"{"https://media.example.com":{"Referer":"https://app.example/play"},
                "https://cdn.example.com:8443":{"Cookie":"session=a/b"}}"#,
        )
        .unwrap();
        assert_eq!(bindings.len(), 2);
        let media = bindings
            .iter()
            .find(|binding| binding.host == "media.example.com")
            .unwrap();
        assert_eq!(media.port, 443);
        let cdn = bindings
            .iter()
            .find(|binding| binding.host == "cdn.example.com")
            .unwrap();
        assert_eq!(cdn.port, 8443);
        assert_eq!(cdn.headers.get("cookie").unwrap(), "session=a/b");
    }

    #[test]
    fn empty_object_configures_no_bindings() {
        assert!(Origin::parse_headers("{}").unwrap().is_empty());
    }

    #[test]
    fn rejects_malformed_binding_config() {
        for json in [
            "[]",
            "\"headers\"",
            "{",
            // Plain HTTP must never receive credentials.
            r#"{"http://media.example.com":{"Cookie":"x"}}"#,
            // Bindings are origins, not URLs or authorities with userinfo.
            r#"{"https://media.example.com/path":{"Cookie":"x"}}"#,
            r#"{"https://media.example.com?q=1":{"Cookie":"x"}}"#,
            r#"{"https://user@media.example.com":{"Cookie":"x"}}"#,
            r#"{"media.example.com":{"Cookie":"x"}}"#,
            r#"{"https://media.example.com":{"Cookie":1}}"#,
            r#"{"https://media.example.com":[]}"#,
            r#"{"https://media.example.com":{"Bad Header":"x"}}"#,
            "{\"https://media.example.com\":{\"X-Value\":\"line\\nbreak\"}}",
            // The same host and port must not be bound twice.
            r#"{"https://media.example.com":{},"https://media.example.com:443":{}}"#,
        ] {
            assert!(Origin::parse_headers(json).is_err(), "{json}");
        }
    }

    #[test]
    fn rejects_managed_origin_headers() {
        for name in [
            "Host",
            "range",
            "Accept-Encoding",
            "If-Range",
            "If-None-Match",
            "Connection",
            "Content-Length",
            "Transfer-Encoding",
            "Expect",
        ] {
            let json = format!("{{\"https://media.example.com\":{{\"{name}\":\"x\"}}}}");
            assert!(Origin::parse_headers(&json).is_err(), "{name}");
        }
    }

    #[test]
    fn headers_match_only_the_bound_https_origin() {
        let origin = origin(
            r#"{"https://media.example.com":{"Cookie":"session=a"},
                "https://cdn.example.com:8443":{"Cookie":"session=b"}}"#,
        );
        let matched = |target: &str| {
            origin
                .headers_for(&target.parse().unwrap())
                .and_then(|headers| headers.get("cookie"))
                .map(|value| value.to_str().unwrap().to_owned())
        };
        assert_eq!(
            matched("https://media.example.com/v.mp4").as_deref(),
            Some("session=a")
        );
        // Host matching ignores case; the default port is explicit 443.
        assert_eq!(
            matched("https://MEDIA.example.com:443/v.mp4").as_deref(),
            Some("session=a")
        );
        assert_eq!(
            matched("https://cdn.example.com:8443/v.mp4").as_deref(),
            Some("session=b")
        );
        // A different port, host, or plain HTTP receives nothing.
        assert_eq!(matched("https://media.example.com:8443/v.mp4"), None);
        assert_eq!(matched("https://other.example.com/v.mp4"), None);
        assert_eq!(matched("https://cdn.example.com/v.mp4"), None);
        assert_eq!(matched("http://media.example.com/v.mp4"), None);
        assert_eq!(matched("http://media.example.com:443/v.mp4"), None);
    }

    #[test]
    fn unconfigured_origin_matches_nothing() {
        let origin = origin("{}");
        assert!(
            origin
                .headers_for(&"https://media.example.com/v.mp4".parse().unwrap())
                .is_none()
        );
    }

    /// Test-only loopback PKI (valid until 2126): a CA trusted by the client
    /// and a server leaf with IP SAN 127.0.0.1, used only by the HTTPS test.
    const LOOPBACK_CA: &[u8] = include_bytes!("../tests/fixtures/https-loopback-ca.der");
    const LOOPBACK_CERT: &[u8] = include_bytes!("../tests/fixtures/https-loopback-cert.der");
    const LOOPBACK_KEY: &[u8] = include_bytes!("../tests/fixtures/https-loopback-key.der");

    /// Spawns a real TLS origin on loopback that records received headers.
    /// `/redirect` answers 302 to `redirect` when one is configured.
    async fn spawn_https_origin(
        redirect: Option<String>,
    ) -> (u16, Arc<std::sync::Mutex<Vec<(String, HeaderMap)>>>) {
        let cert = rustls::pki_types::CertificateDer::from(LOOPBACK_CERT.to_vec());
        let key = rustls::pki_types::PrivateKeyDer::try_from(LOOPBACK_KEY).unwrap();
        let config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let records = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = records.clone();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                let log = log.clone();
                let redirect = redirect.clone();
                tokio::spawn(async move {
                    let Ok(stream) = acceptor.accept(stream).await else {
                        return;
                    };
                    let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                        let log = log.clone();
                        let redirect = redirect.clone();
                        async move {
                            let path = request.uri().path().to_owned();
                            log.lock()
                                .unwrap()
                                .push((path.clone(), request.headers().clone()));
                            let response = if path == "/redirect" {
                                Response::builder()
                                    .status(302)
                                    .header(header::LOCATION, redirect.unwrap())
                                    .body(http_body_util::Full::new(bytes::Bytes::new()))
                                    .unwrap()
                            } else {
                                Response::builder()
                                    .status(200)
                                    .header(header::CONTENT_LENGTH, 2)
                                    .body(http_body_util::Full::new(bytes::Bytes::from_static(
                                        b"ok",
                                    )))
                                    .unwrap()
                            };
                            Ok::<_, std::convert::Infallible>(response)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        (port, records)
    }

    #[tokio::test]
    async fn https_origin_receives_bound_headers_and_redirects_rematch() {
        let (other_port, other_log) = spawn_https_origin(None).await;
        let (port, log) =
            spawn_https_origin(Some(format!("https://127.0.0.1:{other_port}/final"))).await;
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(rustls::pki_types::CertificateDer::from(
                LOOPBACK_CA.to_vec(),
            ))
            .unwrap();
        let origin = Origin::with_client_config(
            Origin::parse_hosts("127.0.0.1").unwrap(),
            true,
            ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        )
        .with_headers(
            Origin::parse_headers(&format!(
                "{{\"https://127.0.0.1:{port}\":{{\"Cookie\":\"session=abc\"}}}}"
            ))
            .unwrap(),
        );

        // A direct fetch over real TLS delivers the bound credential.
        let response = origin
            .fetch(
                &format!("https://127.0.0.1:{port}/v.mp4"),
                Method::GET,
                None,
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        {
            let entries = log.lock().unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].1.get("cookie").unwrap(), "session=abc");
        }

        // The redirect hop carries the credential to the bound origin only;
        // the unbound port on the same host receives none of it.
        let hub = crate::event_queue::Hub::default();
        let mut events = hub.subscribe();
        let telemetry = events::RequestEvents::new(&hub, 1, None, None, serde_json::json!({}));
        let source = format!("https://127.0.0.1:{port}/redirect");
        let response = events::CURRENT
            .scope(telemetry, origin.fetch_observed(&source, Method::GET, None))
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        use http_body_util::BodyExt;
        assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), "ok");
        assert_eq!(events.try_recv().unwrap().kind, "request_started");
        let first_hop = events.try_recv().unwrap();
        assert_eq!(events.try_recv().unwrap().kind, "redirect");
        let second_hop = events.try_recv().unwrap();
        for (response, hop, status) in [(first_hop, 0, 302), (second_hop, 1, 200)] {
            assert_eq!(response.kind, "origin_response");
            assert_eq!(response.payload["hop"], hop);
            assert_eq!(response.payload["originAttemptId"], hop + 1);
            assert_eq!(response.payload["httpStatus"], status);
            assert!(response.payload["tlsElapsedMs"].is_number());
        }
        let first_byte = events.try_recv().unwrap();
        assert_eq!(first_byte.kind, "origin_first_byte");
        assert_eq!(first_byte.payload["hop"], 1);
        assert_eq!(first_byte.payload["originAttemptId"], 2);
        {
            let entries = log.lock().unwrap();
            assert_eq!(entries.len(), 2);
            assert_eq!(entries[1].0, "/redirect");
            assert_eq!(entries[1].1.get("cookie").unwrap(), "session=abc");
        }
        let other = other_log.lock().unwrap();
        assert_eq!(other.len(), 1);
        assert_eq!(other[0].0, "/final");
        assert!(other[0].1.get("cookie").is_none());
    }

    #[tokio::test]
    async fn origin_headers_timeout_reports_the_incomplete_phase() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source = format!("http://{}/video", listener.local_addr().unwrap());
        let upstream = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let origin = Origin::new(Origin::parse_hosts("127.0.0.1").unwrap(), true).unwrap();
        let hub = crate::event_queue::Hub::default();
        let mut receiver = hub.subscribe();
        let telemetry = events::RequestEvents::new(&hub, 1, None, None, serde_json::json!({}));
        let result = events::CURRENT
            .scope(
                telemetry,
                origin.fetch_inner(&source, Method::GET, None, Duration::from_millis(150)),
            )
            .await;
        assert!(result.unwrap_err().is::<tokio::time::error::Elapsed>());
        assert_eq!(receiver.try_recv().unwrap().kind, "request_started");
        let failure = receiver.try_recv().unwrap();
        assert_eq!(failure.kind, "origin_timing_failed");
        assert_eq!(failure.payload["stage"], "request_headers");
        assert_eq!(failure.payload["timedOut"], true);
        assert!(failure.payload["requestHeadersElapsedMs"].is_number());
        upstream.abort();
    }

    #[test]
    fn redirect_asset_rules_reject_wildcards_and_normalize_only_matching_targets() {
        assert!(
            Origin::parse_redirect_asset_rules(
                r#"[{"entryHosts":["*"],"targetHosts":["*.cdn.example"]}]"#
            )
            .is_err()
        );
        assert!(
            Origin::parse_redirect_asset_rules(
                r#"[{"entryHosts":["entry.example"],"targetHosts":["*"]}]"#
            )
            .is_err()
        );
        assert!(
            Origin::parse_redirect_asset_rules(
                r#"[{"entryHosts":["entry.example"],"targetHosts":["*.cdn.example"],"ignoreQuery":[""]}]"#
            )
            .is_err()
        );
        assert!(
            Origin::parse_redirect_asset_rules(
                r#"[{"entryHosts":["entry.example"],"targetHosts":["*.cdn.example"],"ignoreQuery":["a=b"]}]"#
            )
            .is_err()
        );

        let rules = Origin::parse_redirect_asset_rules(
            r#"[{"entryHosts":["entry.example"],"targetHosts":["*.cdn.example"],"ignoreQuery":["rkey"]}]"#,
        )
        .unwrap();
        let origin = Origin::new(Origin::parse_hosts("*").unwrap(), false)
            .unwrap()
            .with_redirect_asset_rules(rules);

        let node_a = "https://node-a.cdn.example:8889/entry.example/v.mp4?rkey=111";
        let node_b = "https://node-b.cdn.example:8889/entry.example/v.mp4?rkey=222";
        let default_port = "https://node-a.cdn.example/entry.example/v.mp4?rkey=111";
        let explicit_443 = "https://node-b.cdn.example:443/entry.example/v.mp4?rkey=222";
        let other_port = "https://node-b.cdn.example:8443/entry.example/v.mp4?rkey=222";
        let diff_path = "https://node-b.cdn.example:8889/entry.example/other.mp4?rkey=222";
        let encoded_path = "https://node-b.cdn.example:8889/entry.example%2Fv.mp4?rkey=222";
        let diff_query = "https://node-b.cdn.example:8889/entry.example/v.mp4?v=2&rkey=222";
        let raw_q_encoded = "https://node-a.cdn.example:8889/entry.example/v.mp4?v=a%2Fb&rkey=111";
        let raw_q_literal = "https://node-b.cdn.example:8889/entry.example/v.mp4?v=a/b&rkey=222";
        let raw_q_plus = "https://node-a.cdn.example:8889/entry.example/v.mp4?v=a+b&rkey=111";
        let raw_q_space = "https://node-b.cdn.example:8889/entry.example/v.mp4?v=a%20b&rkey=222";
        let other_host = "https://node-c.other.example/entry.example/v.mp4?rkey=222";

        let target = |origin: &Origin, entry: &str, url: &str, redirected: bool| {
            let uri: Uri = url.parse().unwrap();
            origin.final_target(entry, url, &uri, redirected)
        };

        assert_eq!(
            target(&origin, "entry.example", node_a, true),
            target(&origin, "entry.example", node_b, true)
        );
        assert_eq!(
            target(&origin, "entry.example", default_port, true),
            target(&origin, "entry.example", explicit_443, true)
        );
        assert_ne!(
            target(&origin, "entry.example", node_a, true),
            target(&origin, "entry.example", default_port, true)
        );
        assert_ne!(
            target(&origin, "entry.example", node_a, true),
            target(&origin, "entry.example", other_port, true)
        );
        assert_ne!(
            target(&origin, "entry.example", node_a, true),
            target(&origin, "entry.example", diff_path, true)
        );
        assert_ne!(
            target(&origin, "entry.example", node_a, true),
            target(&origin, "entry.example", encoded_path, true)
        );
        assert_ne!(
            target(&origin, "entry.example", node_a, true),
            target(&origin, "entry.example", diff_query, true)
        );
        assert_ne!(
            target(&origin, "entry.example", raw_q_encoded, true),
            target(&origin, "entry.example", raw_q_literal, true)
        );
        assert_ne!(
            target(&origin, "entry.example", raw_q_plus, true),
            target(&origin, "entry.example", raw_q_space, true)
        );
        assert_ne!(
            target(&origin, "entry.example", node_a, true),
            target(&origin, "entry.example", other_host, true)
        );
        assert_ne!(
            target(&origin, "other.example", node_a, true),
            target(&origin, "other.example", node_b, true)
        );
        assert_ne!(
            target(&origin, "entry.example", node_a, false),
            target(&origin, "entry.example", node_b, false)
        );

        // Rule fingerprint is stable across array reordering and changes when
        // rule contents change.
        let reordered = Origin::parse_redirect_asset_rules(
            r#"[
                {"entryHosts":["other.example"],"targetHosts":["*.other.example"],"ignoreQuery":["sig"]},
                {"entryHosts":["entry.example"],"targetHosts":["*.cdn.example"],"ignoreQuery":["rkey"]}
            ]"#,
        )
        .unwrap();
        let reordered_origin = Origin::new(Origin::parse_hosts("*").unwrap(), false)
            .unwrap()
            .with_redirect_asset_rules(reordered);
        assert_eq!(
            target(&origin, "entry.example", node_a, true),
            target(&reordered_origin, "entry.example", node_a, true)
        );

        let modified = Origin::parse_redirect_asset_rules(
            r#"[{"entryHosts":["entry.example"],"targetHosts":["*.cdn.example"],"ignoreQuery":["rkey","extra"]}]"#,
        )
        .unwrap();
        let modified_origin = Origin::new(Origin::parse_hosts("*").unwrap(), false)
            .unwrap()
            .with_redirect_asset_rules(modified);
        assert_ne!(
            target(&origin, "entry.example", node_a, true),
            target(&modified_origin, "entry.example", node_a, true)
        );
    }
}
