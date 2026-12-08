use std::{
    net::Ipv4Addr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use ring::hmac;
use tokio::{net::TcpListener, runtime::Runtime, task::JoinHandle};

use crate::{
    cache::Cache,
    events::{self, Failure},
    mobile_log,
    origin::Origin,
    playback::Playback,
};

static INSTANCE: Mutex<Option<Instance>> = Mutex::new(None);

struct Instance {
    _runtime: Runtime,
    server: JoinHandle<std::io::Result<()>>,
    playback: Arc<Playback>,
    port: u16,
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
    let listener = runtime.block_on(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))?;
    let port = listener.local_addr()?.port();
    let mut playback = Playback::new(Cache::open_recoverable(dir, capacity, scope)?, origin)
        .with_event_sender(events::MOBILE.clone());
    playback.signing_key = Some(
        hmac::Key::generate(hmac::HMAC_SHA256, &ring::rand::SystemRandom::new())
            .map_err(|_| anyhow::anyhow!("could not generate playback signing key"))?,
    );
    #[cfg(target_env = "ohos")]
    {
        playback.proxy_base = Some(format!("http://127.0.0.1:{port}"));
    }
    let playback = Arc::new(playback);
    let server = runtime.spawn(crate::serve(listener, playback.clone()));
    *instance = Some(Instance {
        _runtime: runtime,
        server,
        playback,
        port,
    });
    Ok(())
}

fn playback_url(source: Result<&str>) -> Option<String> {
    let started = Instant::now();
    let unavailable = Failure {
        code: "proxy_unavailable",
        stage: "startup",
        status: None,
        retryable: true,
    };
    let result = (|| {
        let source = source.as_ref().map_err(crate::origin::validation_failure)?;
        let instance = INSTANCE.lock().unwrap();
        let instance = instance.as_ref().ok_or(unavailable)?;
        if instance.server.is_finished() {
            return Err(unavailable);
        }
        instance
            .playback
            .origin
            .validate(source)
            .map_err(|error| crate::origin::validation_failure(&error))?;
        let key = instance.playback.signing_key.as_ref().unwrap();
        Ok(format!(
            "http://127.0.0.1:{}{}{}",
            instance.port,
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

fn close() {
    let _dispatch = mobile_log::enter();
    // Keep startup serialized until the previous runtime has released its cache.
    let mut instance = INSTANCE.lock().unwrap();
    drop(instance.take());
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
    unsafe extern "C" fn rpc_cache_status(source: *const c_char) -> *mut c_char {
        let _dispatch = mobile_log::enter();
        let status = (|| {
            let source = unsafe { input(source) }.ok()?;
            let instance = INSTANCE.lock().unwrap();
            let instance = instance.as_ref()?;
            if instance.server.is_finished() {
                return None;
            }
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
            ensure!(!instance.server.is_finished(), "proxy stopped unexpectedly");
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
    extern "C" fn rpc_close() {
        close();
    }

    #[unsafe(no_mangle)]
    unsafe extern "C" fn rpc_free_string(value: *mut c_char) {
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
}
