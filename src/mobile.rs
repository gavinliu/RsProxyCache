use std::{
    net::Ipv4Addr,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use ring::{hmac, rand::SecureRandom};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    runtime::Runtime,
    task::JoinHandle,
    time::timeout,
};

use crate::{
    cache::Cache,
    events::{self, Failure},
    mobile_log,
    origin::Origin,
    playback::Playback,
};

static INSTANCE: Mutex<Option<Instance>> = Mutex::new(None);
static NEEDS_HEALTH_CHECK: AtomicBool = AtomicBool::new(false);
const PROBE_TIMEOUT: Duration = Duration::from_millis(250);
const IDLE_PROBE_AFTER: Duration = Duration::from_secs(30);

struct Listener {
    server: JoinHandle<std::io::Result<()>>,
    port: u16,
}

struct Instance {
    _runtime: Runtime,
    listener: Option<Listener>,
    playback: Arc<Playback>,
    probe_key: Arc<hmac::Key>,
    last_verified_at: Instant,
}

fn random_probe_nonce() -> Result<String> {
    let mut bytes = [0u8; 16];
    ring::rand::SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| anyhow::anyhow!("could not generate probe nonce"))?;
    let mut nonce = String::with_capacity(32);
    for byte in bytes {
        use std::fmt::Write;
        write!(nonce, "{byte:02x}").unwrap();
    }
    Ok(nonce)
}

fn verify_probe_signature(key: &hmac::Key, nonce: &str, signature: &str) -> bool {
    if signature.len() != 64 || !signature.is_ascii() {
        return false;
    }
    let mut tag = [0u8; 32];
    for (index, byte) in tag.iter_mut().enumerate() {
        let Ok(parsed) = u8::from_str_radix(&signature[index * 2..index * 2 + 2], 16) else {
            return false;
        };
        *byte = parsed;
    }
    hmac::verify(key, nonce.as_bytes(), &tag).is_ok()
}

fn bind_listener(runtime: &Runtime, playback: &Arc<Playback>) -> Result<Listener> {
    let listener = runtime.block_on(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))?;
    let port = listener.local_addr()?.port();
    #[cfg(target_env = "ohos")]
    {
        *playback.proxy_base.lock().unwrap() = Some(format!("http://127.0.0.1:{port}"));
    }
    let server = runtime.spawn(crate::serve(listener, playback.clone()));
    Ok(Listener { server, port })
}

fn stop_listener(runtime: &Runtime, listener: Listener) {
    listener.server.abort();
    let _ = runtime.block_on(listener.server);
}

fn probe_listener(runtime: &Runtime, port: u16, key: &hmac::Key) -> bool {
    let Ok(nonce) = random_probe_nonce() else {
        return false;
    };
    runtime.block_on(async {
        timeout(PROBE_TIMEOUT, async {
            let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
            let request = format!(
                "HEAD {} HTTP/1.1\r\nHost: 127.0.0.1\r\n{}: {nonce}\r\nConnection: close\r\n\r\n",
                crate::playback::PROBE_PATH,
                crate::playback::PROBE_HEADER
            );
            stream.write_all(request.as_bytes()).await?;
            let mut buf = [0u8; 512];
            let mut read = 0;
            while read < buf.len() {
                let n = stream.read(&mut buf[read..]).await?;
                if n == 0 {
                    break;
                }
                read += n;
                if buf[..read].windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let Ok(text) = std::str::from_utf8(&buf[..read]) else {
                return Ok::<bool, std::io::Error>(false);
            };
            let matched = text.starts_with("HTTP/1.1 204 ")
                && text.lines().any(|line| {
                    line.split_once(':').is_some_and(|(name, value)| {
                        name.trim().eq_ignore_ascii_case(crate::playback::PROBE_HEADER)
                            && verify_probe_signature(key, &nonce, value.trim())
                    })
                });
            Ok::<bool, std::io::Error>(matched)
        })
        .await
        .ok()
        .and_then(|res| res.ok())
        .unwrap_or(false)
    })
}

impl Instance {
    fn ensure_listener(&mut self, force_probe: bool) -> Result<u16> {
        let marked = NEEDS_HEALTH_CHECK.swap(false, Ordering::AcqRel);
        let check = force_probe || marked || self.last_verified_at.elapsed() >= IDLE_PROBE_AFTER;
        if let Some(listener) = self.listener.as_ref() {
            if !listener.server.is_finished() {
                if !check {
                    return Ok(listener.port);
                }
                if probe_listener(&self._runtime, listener.port, &self.probe_key) {
                    self.last_verified_at = Instant::now();
                    return Ok(listener.port);
                }
                tracing::warn!(
                    port = listener.port,
                    "embedded proxy listener failed health check; rebinding"
                );
            } else {
                tracing::warn!(
                    port = listener.port,
                    "embedded proxy listener stopped unexpectedly; rebinding"
                );
            }
        }
        if let Some(stale) = self.listener.take() {
            stop_listener(&self._runtime, stale);
        }
        let fresh = match bind_listener(&self._runtime, &self.playback) {
            Ok(fresh) => fresh,
            Err(error) => {
                NEEDS_HEALTH_CHECK.store(true, Ordering::Release);
                return Err(error);
            }
        };
        let port = fresh.port;
        tracing::info!(port, "embedded proxy listener bound");
        self.listener = Some(fresh);
        self.last_verified_at = Instant::now();
        Ok(port)
    }
}

fn start(dir: PathBuf, capacity: u64, hosts: &str, headers: &str, scope: &str) -> Result<()> {
    let _dispatch = mobile_log::enter();
    let mut instance = INSTANCE.lock().unwrap();
    ensure!(instance.is_none(), "proxy is already started");
    let hosts = Origin::parse_hosts(hosts).context("invalid source hosts")?;
    ensure!(!hosts.is_empty(), "source hosts are required");
    ensure!(dir.is_absolute(), "cache path must be absolute");
    let bindings = if headers.trim().is_empty() {
        Vec::new()
    } else {
        Origin::parse_headers(headers).context("invalid origin headers")?
    };
    ensure!(
        bindings.is_empty() || !scope.is_empty(),
        "a cache scope is required when origin headers are configured"
    );
    let origin = Origin::new(hosts, false)?.with_headers(bindings);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .on_thread_start(mobile_log::enter_runtime_thread)
        .on_thread_stop(mobile_log::leave_runtime_thread)
        .enable_all()
        .build()?;
    let probe_key = Arc::new(
        hmac::Key::generate(hmac::HMAC_SHA256, &ring::rand::SystemRandom::new())
            .map_err(|_| anyhow::anyhow!("could not generate probe key"))?,
    );
    let mut playback = Playback::new(Cache::open_recoverable(dir, capacity, scope)?, origin)
        .with_event_sender(events::MOBILE.clone());
    playback.signing_key = Some(
        hmac::Key::generate(hmac::HMAC_SHA256, &ring::rand::SystemRandom::new())
            .map_err(|_| anyhow::anyhow!("could not generate playback signing key"))?,
    );
    playback.probe_key = Some(probe_key.clone());
    let playback = Arc::new(playback);
    let listener = bind_listener(&runtime, &playback)?;
    NEEDS_HEALTH_CHECK.store(false, Ordering::Release);
    *instance = Some(Instance {
        _runtime: runtime,
        listener: Some(listener),
        playback,
        probe_key,
        last_verified_at: Instant::now(),
    });
    Ok(())
}

fn playback_url(source: Result<&str>) -> Option<String> {
    let _dispatch = mobile_log::enter();
    let started = Instant::now();
    let unavailable = Failure {
        code: "proxy_unavailable",
        stage: "startup",
        status: None,
        retryable: true,
    };
    let result = (|| {
        let source = source.as_ref().map_err(crate::origin::validation_failure)?;
        let mut instance = INSTANCE.lock().unwrap();
        let instance = instance.as_mut().ok_or(unavailable)?;
        instance
            .playback
            .origin
            .validate(source)
            .map_err(|error| crate::origin::validation_failure(&error))?;
        let port = instance.ensure_listener(false).map_err(|_| unavailable)?;
        let key = instance.playback.signing_key.as_ref().unwrap();
        Ok(format!(
            "http://127.0.0.1:{port}{}{}",
            crate::playback::PREFIX,
            sign(key, source)
        ))
    })();
    match result {
        Ok(url) => Some(url),
        Err(failure) => {
            events::playback_url_failed(source.ok(), failure, started.elapsed());
            None
        }
    }
}

pub(crate) fn sign(key: &hmac::Key, source: &str) -> String {
    let tag = hmac::sign(key, source.as_bytes());
    let signature = tag
        .as_ref()
        .iter()
        .fold(String::with_capacity(64), |mut text, byte| {
            use std::fmt::Write;
            write!(text, "{byte:02x}").unwrap();
            text
        });
    format!("{signature}/{source}")
}

pub(crate) fn verify<'a>(key: &hmac::Key, path: &'a str) -> Option<&'a str> {
    let (signature, source) = path.split_once('/')?;
    if signature.len() != 64 || !signature.is_ascii() {
        return None;
    }
    let mut tag = [0; 32];
    for (index, byte) in tag.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&signature[index * 2..index * 2 + 2], 16).ok()?;
    }
    hmac::verify(key, source.as_bytes(), &tag).ok()?;
    Some(source)
}

fn suspend_listener() {
    let _dispatch = mobile_log::enter();
    let mut instance = INSTANCE.lock().unwrap();
    if let Some(instance) = instance.as_mut() {
        NEEDS_HEALTH_CHECK.store(true, Ordering::Release);
        if let Some(listener) = instance.listener.take() {
            tracing::info!(port = listener.port, "suspending embedded proxy listener");
            stop_listener(&instance._runtime, listener);
        }
    }
}

fn resume_listener() -> Result<()> {
    let _dispatch = mobile_log::enter();
    let mut instance = INSTANCE.lock().unwrap();
    if let Some(instance) = instance.as_mut() {
        instance.ensure_listener(true).map(|_| ()).inspect_err(|error| {
            tracing::error!(error = %format_args!("{error:#}"), "failed to resume embedded proxy listener");
        })
    } else {
        Ok(())
    }
}

fn mark_listener_check_needed() {
    NEEDS_HEALTH_CHECK.store(true, Ordering::Release);
}

fn close() {
    let _dispatch = mobile_log::enter();
    NEEDS_HEALTH_CHECK.store(false, Ordering::Release);
    // Keep startup serialized until the previous runtime has released its cache.
    let mut instance = INSTANCE.lock().unwrap();
    if let Some(mut running) = instance.take() {
        if let Some(listener) = running.listener.take() {
            stop_listener(&running._runtime, listener);
        }
        drop(running);
    }
}

mod ffi {
    use super::*;
    use std::{
        ffi::{CStr, CString, c_char},
        ptr,
    };

    unsafe fn input<'a>(value: *const c_char) -> Result<&'a str> {
        ensure!(!value.is_null(), "missing string");
        Ok(unsafe { CStr::from_ptr(value) }.to_str()?)
    }

    fn output(value: String) -> *mut c_char {
        CString::new(value)
            .expect("output contains no NUL")
            .into_raw()
    }

    /// Opt-in acceptance logging (OHOS only) from the proxy's scoped dispatcher.
    #[cfg(target_env = "ohos")]
    #[unsafe(no_mangle)]
    unsafe extern "C" fn rpc_ohos_enable_acceptance_log() {
        crate::ohos_log::enable();
    }

    /// Starts the process-wide proxy. `headers` is an optional JSON object
    /// keyed by explicit HTTPS origin, each value an object of fixed headers;
    /// NULL or an empty string configures none. `scope` is a non-sensitive
    /// cache scope label, required when headers are configured; NULL means
    /// the empty scope.
    #[unsafe(no_mangle)]
    unsafe extern "C" fn rpc_start(
        directory: *const c_char,
        capacity: u64,
        hosts: *const c_char,
        headers: *const c_char,
        scope: *const c_char,
    ) -> *mut c_char {
        let result = (|| {
            let headers = if headers.is_null() {
                ""
            } else {
                unsafe { input(headers)? }
            };
            let scope = if scope.is_null() {
                ""
            } else {
                unsafe { input(scope)? }
            };
            start(
                unsafe { input(directory)? }.into(),
                capacity,
                unsafe { input(hosts)? },
                headers,
                scope,
            )
        })();
        match result {
            Ok(()) => ptr::null_mut(),
            Err(error) => output(format!("{error:#}").replace('\0', "\\0")),
        }
    }

    #[unsafe(no_mangle)]
    unsafe extern "C" fn rpc_playback_url(source: *const c_char) -> *mut c_char {
        playback_url(unsafe { input(source) })
            .map(output)
            .unwrap_or(ptr::null_mut())
    }

    #[unsafe(no_mangle)]
    pub(super) unsafe extern "C" fn rpc_cache_status(source: *const c_char) -> *mut c_char {
        let _dispatch = mobile_log::enter();
        let status = (|| {
            let source = unsafe { input(source) }.ok()?;
            let instance = INSTANCE.lock().unwrap();
            let instance = instance.as_ref()?;
            instance.playback.origin.validate(source).ok()?;
            let complete = instance.playback.cache.is_published(source)?;
            let source_id = events::event_resource(source).map(|resource| resource.id);
            Some(serde_json::json!({"complete": complete, "sourceId": source_id}))
        })();
        status
            .map(|status| output(status.to_string()))
            .unwrap_or(ptr::null_mut())
    }

    #[unsafe(no_mangle)]
    unsafe extern "C" fn rpc_download_start(source: *const c_char, bandwidth: u64) -> *mut c_char {
        let _dispatch = mobile_log::enter();
        let result = (|| -> Result<String> {
            let source = unsafe { input(source)? };
            let instance = INSTANCE.lock().unwrap();
            let instance = instance.as_ref().context("proxy is closed")?;
            let _context = instance._runtime.enter();
            let (status, progress) = instance
                .playback
                .start_download(source, (bandwidth != 0).then_some(bandwidth))?;
            let mut response = serde_json::to_value(progress)?;
            response["conflict"] = (status == http::StatusCode::CONFLICT).into();
            Ok(response.to_string())
        })();
        result.map(output).unwrap_or(ptr::null_mut())
    }

    fn download_progress(source: &str, cancel: bool) -> Option<String> {
        let _dispatch = mobile_log::enter();
        let instance = INSTANCE.lock().unwrap();
        let instance = instance.as_ref()?;
        let progress = instance.playback.download_progress(source, cancel)?;
        serde_json::to_string(&progress).ok()
    }

    #[unsafe(no_mangle)]
    unsafe extern "C" fn rpc_download_progress(source: *const c_char) -> *mut c_char {
        unsafe { input(source) }
            .ok()
            .and_then(|source| download_progress(source, false))
            .map(output)
            .unwrap_or(ptr::null_mut())
    }

    #[unsafe(no_mangle)]
    unsafe extern "C" fn rpc_download_cancel(source: *const c_char) -> *mut c_char {
        unsafe { input(source) }
            .ok()
            .and_then(|source| download_progress(source, true))
            .map(output)
            .unwrap_or(ptr::null_mut())
    }

    /// Offline maintenance for one directory and scope. Call after closing the proxy.
    #[unsafe(no_mangle)]
    unsafe extern "C" fn rpc_clear_all_cache(
        directory: *const c_char,
        scope: *const c_char,
    ) -> *mut c_char {
        let _dispatch = mobile_log::enter();
        let result = (|| {
            let directory = std::path::Path::new(unsafe { input(directory)? });
            ensure!(directory.is_absolute(), "cache path must be absolute");
            let scope = if scope.is_null() { "" } else { unsafe { input(scope)? } };
            let instance = INSTANCE.lock().unwrap();
            ensure!(instance.is_none(), "close the proxy before clearing the cache");
            Cache::clear_all(directory, scope)
        })();
        result.err().map_or(ptr::null_mut(), |error| {
            output(format!("{error:#}").replace('\0', "\\0"))
        })
    }

    #[unsafe(no_mangle)]
    extern "C" fn rpc_suspend_listener() {
        suspend_listener();
    }

    #[unsafe(no_mangle)]
    extern "C" fn rpc_resume_listener() -> *mut c_char {
        resume_listener()
            .err()
            .map_or(ptr::null_mut(), |error| {
                output(format!("{error:#}").replace('\0', "\\0"))
            })
    }

    #[unsafe(no_mangle)]
    extern "C" fn rpc_mark_listener_check_needed() {
        mark_listener_check_needed();
    }

    #[unsafe(no_mangle)]
    extern "C" fn rpc_close() {
        close();
    }

    #[unsafe(no_mangle)]
    pub(super) unsafe extern "C" fn rpc_free_string(value: *mut c_char) {
        if !value.is_null() {
            drop(unsafe { CString::from_raw(value) });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Tests here drive the process-wide proxy singleton, so they run one at a time.
    static PROXY_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn lock_proxy() -> std::sync::MutexGuard<'static, ()> {
        PROXY_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[test]
    fn embedded_proxy_does_not_expose_standalone_offline_http_route() {
        use std::io::{Read, Write};
        use std::net::TcpStream;
        use std::time::Duration;

        let _serialized = lock_proxy();
        let directory = tempfile::tempdir().unwrap();
        start(directory.path().to_owned(), 4096, "example.com", "", "").unwrap();
        let address = playback_url(Ok("https://example.com/movie.mp4")).unwrap();
        let endpoint = address
            .strip_prefix("http://")
            .unwrap()
            .split('/')
            .next()
            .unwrap();
        let mut connection = TcpStream::connect(endpoint).unwrap();
        connection
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        connection.write_all(b"POST /rpc/v1/offline/https://example.com/movie.mp4 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").unwrap();
        let mut response = String::new();
        connection.read_to_string(&mut response).unwrap();
        close();
        assert!(response.starts_with("HTTP/1.1 404 "), "{response}");
    }

    #[test]
    fn unavailable_embedded_proxy_reports_playback_url_failure() {
        let _serialized = lock_proxy();
        let mut events = crate::events::subscribe_mobile_events();
        let source = "https://example.com/movie.mp4";
        assert!(playback_url(Ok(source)).is_none());
        let event = events.try_recv().unwrap();
        assert_eq!(event.kind, "error");
        assert_eq!(event.source_url.as_deref(), Some("https://example.com"));
        assert_eq!(event.source_id.as_deref().map(str::len), Some(64));
        assert_eq!(event.request_id, None);
        assert_eq!(event.payload["operation"], "playback_url");
        assert_eq!(event.payload["code"], "proxy_unavailable");
    }

    #[test]
    fn playback_signature_covers_the_exact_source() {
        let key = hmac::Key::new(hmac::HMAC_SHA256, &[1; 32]);
        let other_key = hmac::Key::new(hmac::HMAC_SHA256, &[2; 32]);
        let source = "https://example.com//movie.mp4?token=a%2Fb&expires=123";
        let signature: String = hmac::sign(&key, source.as_bytes())
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let path = format!("{signature}/{source}");
        assert_eq!(verify(&key, &path), Some(source));
        assert_eq!(verify(&other_key, &path), None);
        assert_eq!(verify(&key, &path.replace("%2F", "%2f")), None);
        assert_eq!(verify(&key, source), None);
    }

    struct ProxyGuard;
    impl Drop for ProxyGuard {
        fn drop(&mut self) {
            close();
        }
    }

    fn http_head_root(endpoint: &str) -> std::io::Result<String> {
        use std::io::{Read, Write};
        use std::net::TcpStream;
        use std::time::Duration;

        let mut connection = TcpStream::connect(endpoint)?;
        connection.set_read_timeout(Some(Duration::from_secs(2)))?;
        connection.write_all(b"HEAD / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")?;
        let mut response = String::new();
        let _ = connection.read_to_string(&mut response);
        Ok(response)
    }

    fn endpoint_of(url: &str) -> &str {
        url.strip_prefix("http://").unwrap().split('/').next().unwrap()
    }

    #[test]
    fn suspend_and_resume_listener_closes_old_port_and_rebinds() {
        let _serialized = lock_proxy();
        let _guard = ProxyGuard;
        let directory = tempfile::tempdir().unwrap();
        let source = "https://example.com/movie.mp4";
        start(directory.path().to_owned(), 4096, "example.com", "", "").unwrap();

        let url1 = playback_url(Ok(source)).unwrap();
        let endpoint1 = endpoint_of(&url1).to_owned();
        let resp1 = http_head_root(&endpoint1).unwrap();
        assert!(resp1.starts_with("HTTP/1.1 404 "), "{resp1}");

        suspend_listener();
        assert!(
            std::net::TcpStream::connect(&endpoint1).is_err(),
            "old port {endpoint1} should be closed after suspend"
        );
        {
            let guard = INSTANCE.lock().unwrap();
            let instance = guard.as_ref().unwrap();
            assert!(instance.playback.cache.is_published(source).is_some());
        }

        resume_listener().unwrap();
        let url2 = playback_url(Ok(source)).unwrap();
        let endpoint2 = endpoint_of(&url2);
        let resp2 = http_head_root(endpoint2).unwrap();
        assert!(resp2.starts_with("HTTP/1.1 404 "), "{resp2}");
    }

    #[test]
    fn playback_url_lazily_rebinds_suspended_listener() {
        let _serialized = lock_proxy();
        let _guard = ProxyGuard;
        let directory = tempfile::tempdir().unwrap();
        let source = "https://example.com/movie.mp4";
        start(directory.path().to_owned(), 4096, "example.com", "", "").unwrap();

        suspend_listener();
        let url = playback_url(Ok(source)).unwrap();
        let resp = http_head_root(endpoint_of(&url)).unwrap();
        assert!(resp.starts_with("HTTP/1.1 404 "), "{resp}");
    }

    fn install_zombie_listener(port: u16, idle_age: Option<Duration>) {
        let mut guard = INSTANCE.lock().unwrap();
        let instance = guard.as_mut().unwrap();
        if let Some(old) = instance.listener.take() {
            stop_listener(&instance._runtime, old);
        }
        let zombie = instance
            ._runtime
            .spawn(std::future::pending::<std::io::Result<()>>());
        instance.listener = Some(Listener {
            server: zombie,
            port,
        });
        if let Some(age) = idle_age {
            NEEDS_HEALTH_CHECK.store(false, Ordering::Release);
            instance.last_verified_at = Instant::now() - age;
        }
    }

    #[test]
    fn health_check_rebinds_unresponsive_zombie_listener() {
        let _serialized = lock_proxy();
        let _guard = ProxyGuard;
        let directory = tempfile::tempdir().unwrap();
        let source = "https://example.com/movie.mp4";
        start(directory.path().to_owned(), 4096, "example.com", "", "").unwrap();

        let unused_port = {
            let std_listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            std_listener.local_addr().unwrap().port()
        };
        install_zombie_listener(unused_port, None);

        mark_listener_check_needed();
        let url = playback_url(Ok(source)).unwrap();
        let new_port: u16 = endpoint_of(&url).split(':').nth(1).unwrap().parse().unwrap();
        assert_ne!(new_port, unused_port);
        let resp = http_head_root(endpoint_of(&url)).unwrap();
        assert!(resp.starts_with("HTTP/1.1 404 "), "{resp}");
    }

    #[test]
    fn healthy_resume_keeps_port_and_emits_no_playback_events() {
        let _serialized = lock_proxy();
        let _guard = ProxyGuard;
        let mut events = crate::events::subscribe_mobile_events();
        let directory = tempfile::tempdir().unwrap();
        let source = "https://example.com/movie.mp4";
        start(directory.path().to_owned(), 4096, "example.com", "", "").unwrap();

        let url1 = playback_url(Ok(source)).unwrap();
        resume_listener().unwrap();
        let url2 = playback_url(Ok(source)).unwrap();
        assert_eq!(url1, url2);
        assert!(
            events.try_recv().is_err(),
            "health probe should not emit playback or error events"
        );
    }

    #[test]
    fn suspend_and_resume_when_stopped_are_safe_noops() {
        let _serialized = lock_proxy();
        let _guard = ProxyGuard;
        suspend_listener();
        mark_listener_check_needed();
        resume_listener().unwrap();
        assert!(INSTANCE.lock().unwrap().is_none());
    }

    #[test]
    fn probe_rejects_foreign_http_server_reusing_port() {
        use std::io::{Read, Write};

        let _serialized = lock_proxy();
        let _guard = ProxyGuard;
        let directory = tempfile::tempdir().unwrap();
        let source = "https://example.com/movie.mp4";
        start(directory.path().to_owned(), 4096, "example.com", "", "").unwrap();

        let foreign = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let foreign_port = foreign.local_addr().unwrap().port();
        let handle = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = foreign.accept() {
                let mut buf = [0u8; 256];
                let _ = stream.read(&mut buf);
                let _ = stream.write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n");
            }
        });

        install_zombie_listener(foreign_port, None);

        mark_listener_check_needed();
        let url = playback_url(Ok(source)).unwrap();
        let new_port: u16 = endpoint_of(&url).split(':').nth(1).unwrap().parse().unwrap();
        assert_ne!(new_port, foreign_port);
        let resp = http_head_root(endpoint_of(&url)).unwrap();
        assert!(resp.starts_with("HTTP/1.1 404 "), "{resp}");
        let _ = handle.join();
    }

    #[test]
    fn cache_status_remains_available_while_listener_suspended() {
        use std::ffi::{CStr, CString};

        let _serialized = lock_proxy();
        let _guard = ProxyGuard;
        let directory = tempfile::tempdir().unwrap();
        let source = "https://example.com/movie.mp4";
        start(directory.path().to_owned(), 4096, "example.com", "", "").unwrap();

        suspend_listener();
        let c_source = CString::new(source).unwrap();
        let ptr = unsafe { super::ffi::rpc_cache_status(c_source.as_ptr()) };
        assert!(!ptr.is_null());
        let json = unsafe { CStr::from_ptr(ptr) }.to_str().unwrap().to_owned();
        unsafe { super::ffi::rpc_free_string(ptr) };
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(value["complete"], false);
        assert_eq!(value["sourceId"].as_str().map(str::len), Some(64));
    }

    #[test]
    fn idle_window_triggers_health_check_and_rebinds_zombie_listener() {
        let _serialized = lock_proxy();
        let _guard = ProxyGuard;
        let directory = tempfile::tempdir().unwrap();
        let source = "https://example.com/movie.mp4";
        start(directory.path().to_owned(), 4096, "example.com", "", "").unwrap();

        let zombie_listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let zombie_port = zombie_listener.local_addr().unwrap().port();
        drop(zombie_listener);

        install_zombie_listener(zombie_port, Some(IDLE_PROBE_AFTER + Duration::from_secs(1)));

        let url = playback_url(Ok(source)).unwrap();
        let new_port: u16 = endpoint_of(&url).split(':').nth(1).unwrap().parse().unwrap();
        assert_ne!(new_port, zombie_port);
        let resp = http_head_root(endpoint_of(&url)).unwrap();
        assert!(resp.starts_with("HTTP/1.1 404 "), "{resp}");
    }

    #[test]
    fn probe_rejects_foreign_http_server_echoing_probe_header() {
        use std::io::{Read, Write};

        let _serialized = lock_proxy();
        let _guard = ProxyGuard;
        let directory = tempfile::tempdir().unwrap();
        let source = "https://example.com/movie.mp4";
        start(directory.path().to_owned(), 4096, "example.com", "", "").unwrap();

        let foreign = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let foreign_port = foreign.local_addr().unwrap().port();
        let handle = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = foreign.accept() {
                let mut buf = [0u8; 512];
                let n = stream.read(&mut buf).unwrap_or(0);
                let req = std::str::from_utf8(&buf[..n]).unwrap_or("");
                let echoed = req
                    .lines()
                    .find_map(|line| {
                        line.split_once(':').and_then(|(name, value)| {
                            name.trim()
                                .eq_ignore_ascii_case(crate::playback::PROBE_HEADER)
                                .then(|| value.trim().to_owned())
                        })
                    })
                    .unwrap_or_default();
                let response = format!(
                    "HTTP/1.1 204 No Content\r\n{}: {echoed}\r\nConnection: close\r\n\r\n",
                    crate::playback::PROBE_HEADER
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });

        install_zombie_listener(foreign_port, None);
        mark_listener_check_needed();
        let url = playback_url(Ok(source)).unwrap();
        let new_port: u16 = endpoint_of(&url).split(':').nth(1).unwrap().parse().unwrap();
        assert_ne!(new_port, foreign_port);
        let resp = http_head_root(endpoint_of(&url)).unwrap();
        assert!(resp.starts_with("HTTP/1.1 404 "), "{resp}");
        let _ = handle.join();
    }

    #[test]
    fn immediate_foreground_check_rebinds_under_30s_zombie_and_retries_after_invalid_source() {
        let _serialized = lock_proxy();
        let _guard = ProxyGuard;
        let directory = tempfile::tempdir().unwrap();
        let source = "https://example.com/movie.mp4";
        start(directory.path().to_owned(), 4096, "example.com", "", "").unwrap();

        let zombie_listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let zombie_port = zombie_listener.local_addr().unwrap().port();
        drop(zombie_listener);

        install_zombie_listener(zombie_port, None);
        mark_listener_check_needed();

        assert!(playback_url(Ok("https://disallowed.example/movie.mp4")).is_none());

        let url = playback_url(Ok(source)).unwrap();
        let new_port: u16 = endpoint_of(&url).split(':').nth(1).unwrap().parse().unwrap();
        assert_ne!(new_port, zombie_port);
        let resp = http_head_root(endpoint_of(&url)).unwrap();
        assert!(resp.starts_with("HTTP/1.1 404 "), "{resp}");
    }
}
