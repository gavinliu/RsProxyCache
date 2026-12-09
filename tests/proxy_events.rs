use std::{collections::HashSet, sync::Arc, time::Duration};

use rs_proxy_cache::{cache::Cache, origin::Origin, playback::Playback};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

#[tokio::test]
async fn cold_hot_and_mixed_ranges_report_actual_bytes() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        for (range, content_range, bytes) in [("0-3", "0-3/8", "abcd"), ("4-7", "4-7/8", "efgh")] {
            let (mut socket, _) = upstream.accept().await.unwrap();
            let headers = read_headers(&mut socket).await;
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains(&format!("range: bytes={range}\r\n")),
                "{headers}"
            );
            let response = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {content_range}\r\nContent-Length: 4\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n{bytes}"
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let directory = tempfile::tempdir().unwrap();
    let playback = Arc::new(Playback::new(
        Cache::open(directory.path().to_owned(), 1024 * 1024, "").unwrap(),
        Origin::new(Origin::parse_hosts("127.0.0.1").unwrap(), true).unwrap(),
    ));
    let mut events = playback.subscribe_events();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(rs_proxy_cache::serve(listener, playback));

    for (range, expected, origin_bytes, local_bytes) in [
        ("0-3", "abcd", 4, 0),
        ("0-7", "abcdefgh", 4, 4),
        ("0-7", "abcdefgh", 0, 8),
    ] {
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("GET /rpc/v1/{source} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nRange: bytes={range}\r\n\r\n").as_bytes()).await.unwrap();
        let mut response = String::new();
        timeout(Duration::from_secs(5), socket.read_to_string(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.ends_with(expected), "{response}");
        let mut sequence = Vec::new();
        loop {
            let event = timeout(Duration::from_secs(2), events.recv())
                .await
                .unwrap()
                .unwrap();
            let event = serde_json::to_value(event).unwrap();
            assert_eq!(event["sourceUrl"], url::Url::parse(&source).unwrap().origin().ascii_serialization());
            assert_eq!(event["sourceId"], event["resourceId"]);
            assert_eq!(event["sourceId"].as_str().map(str::len), Some(64));
            let done = event["type"] == "request_finished";
            sequence.push(event);
            if done {
                break;
            }
        }
        assert_eq!(sequence[0]["type"], "request_started");
        let terminal = &sequence.last().unwrap()["payload"];
        assert_eq!(terminal["reason"], "success");
        assert_eq!(
            terminal["originBodyElapsedMs"].is_number(),
            origin_bytes != 0
        );
        let id = &sequence[0]["requestId"];
        assert!(sequence.iter().all(|event| &event["requestId"] == id));
        let headers = sequence
            .iter()
            .find(|event| event["type"] == "origin_response");
        let first_byte = sequence
            .iter()
            .find(|event| event["type"] == "origin_first_byte");
        if origin_bytes == 0 {
            assert!(headers.is_none());
            assert!(first_byte.is_none());
        } else {
            let headers = &headers.unwrap()["payload"];
            assert_eq!(headers["hop"], 0);
            assert!(headers["dnsElapsedMs"].is_null()); // IP literal
            assert!(headers["tcpElapsedMs"].is_number(), "{headers}");
            assert!(headers["tlsElapsedMs"].is_null()); // plain HTTP
            assert!(headers["requestHeadersElapsedMs"].is_number());
            let first_byte = &first_byte.unwrap()["payload"];
            assert_eq!(first_byte["hop"], 0);
            assert_eq!(first_byte["originAttemptId"], headers["originAttemptId"]);
            assert_eq!(headers["originAttemptId"], 1);
            assert!(
                first_byte["firstByteElapsedMs"].as_u64().unwrap()
                    >= headers["headersElapsedMs"].as_u64().unwrap()
            );
        }
        for (kind, expected) in [("origin_bytes", origin_bytes), ("local_bytes", local_bytes)] {
            let bytes: u64 = sequence
                .iter()
                .filter(|event| event["type"] == kind)
                .map(|event| event["payload"]["deltaBytes"].as_u64().unwrap())
                .sum();
            assert_eq!(bytes, expected, "{sequence:?}");
        }
    }
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn origin_timing_reports_attempt_that_ends_before_headers() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = upstream.local_addr().unwrap().port();
    let source = format!("http://localhost:{port}/private.mp4?token=secret");
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        // Close the connection before writing response headers.
    });
    let (_dir, address, mut events, server) = start_proxy_for_hosts("localhost").await;
    let mut socket = request(address, &source).await;
    assert!(read_response(&mut socket).await.starts_with("HTTP/1.1 502"));

    let mut timing_failure = None;
    loop {
        let event = timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(event.kind, "origin_response");
        assert_ne!(event.kind, "origin_first_byte");
        if event.kind == "origin_timing_failed" {
            timing_failure = Some(event.payload);
        } else if event.kind == "request_finished" {
            break;
        }
    }
    let failure = timing_failure.expect("timing for the failed origin attempt");
    assert_eq!(failure["url"], format!("http://localhost:{port}"));
    assert_eq!(failure["hop"], 0);
    assert_eq!(failure["stage"], "request_headers");
    assert_eq!(failure["timedOut"], false);
    assert!(failure["dnsElapsedMs"].is_number());
    assert!(failure["tcpElapsedMs"].is_number());
    assert!(failure["tlsElapsedMs"].is_null());
    assert!(failure["requestHeadersElapsedMs"].is_number());
    origin.await.unwrap();
    server.abort();
}

async fn read_headers(socket: &mut tokio::net::TcpStream) -> String {
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        headers.push(socket.read_u8().await.unwrap());
    }
    String::from_utf8(headers).unwrap()
}

async fn write_gap_range(socket: &mut TcpStream, span: &str, data: &str) {
    let response = format!(
        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {span}/16\r\nContent-Length: {}\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n{data}",
        data.len()
    );
    socket.write_all(response.as_bytes()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_range_sends_headers_before_the_origin_gap_responds() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (release, wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        let (mut seed, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut seed).await.contains("bytes=0-7"));
        write_gap_range(&mut seed, "0-7", "abcdefgh").await;
        let (mut gap, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut gap).await.contains("bytes=8-15"));
        wait.await.unwrap();
        write_gap_range(&mut gap, "8-15", "ijklmnop").await;
    });
    let (_dir, address, _events, server) = start_proxy().await;
    let mut seed = request_with_range(address, &source, Some("0-7")).await;
    assert!(read_response(&mut seed).await.ends_with("abcdefgh"));

    let mut socket = request_with_range(address, &source, Some("2-")).await;
    let headers = timeout(Duration::from_secs(1), read_headers(&mut socket))
        .await
        .expect("206 headers must not wait for the origin gap");
    assert!(headers.starts_with("HTTP/1.1 206"));
    assert!(headers.to_ascii_lowercase().contains("content-range: bytes 2-15/16"));
    release.send(()).unwrap();
    assert_eq!(read_response(&mut socket).await, "cdefghijklmnop");
    origin.await.unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overlapping_open_ranges_recover_after_the_gap_leader_disconnects() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (leader_entered, leader_wait) = tokio::sync::oneshot::channel();
    let (follower_entered, follower_wait) = tokio::sync::oneshot::channel();
    let (release, wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        let (mut seed, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut seed).await.contains("bytes=0-7"));
        write_gap_range(&mut seed, "0-7", "abcdefgh").await;

        let (mut stalled, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut stalled).await.contains("bytes=8-15"));
        leader_entered.send(()).unwrap();
        let (mut replacement, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut replacement).await.contains("bytes=8-15"));
        follower_entered.send(()).unwrap();
        wait.await.unwrap();
        write_gap_range(&mut replacement, "8-15", "ijklmnop").await;
        drop(stalled);
    });
    let (_dir, address, _events, server) = start_proxy().await;
    let mut seed = request_with_range(address, &source, Some("0-7")).await;
    assert!(read_response(&mut seed).await.ends_with("abcdefgh"));

    let mut first = request_with_range(address, &source, Some("1-")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut first)).await.unwrap().starts_with("HTTP/1.1 206"));
    timeout(Duration::from_secs(1), leader_wait).await.unwrap().unwrap();
    let mut second = request_with_range(address, &source, Some("2-")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut second)).await.unwrap().starts_with("HTTP/1.1 206"));
    drop(first);
    timeout(Duration::from_secs(2), follower_wait).await.unwrap().unwrap();

    let mut third = request_with_range(address, &source, Some("3-")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut third)).await.unwrap().starts_with("HTTP/1.1 206"));
    release.send(()).unwrap();
    assert_eq!(read_response(&mut second).await, "cdefghijklmnop");
    assert_eq!(read_response(&mut third).await, "defghijklmnop");
    origin.await.unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_range_follower_takes_over_when_connected_leader_stalls_past_gap_wait_limit() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (stalled_entered, stalled_wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        let (mut seed, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut seed).await.contains("bytes=0-7"));
        write_gap_range(&mut seed, "0-7", "abcdefgh").await;

        // First leader stalls without responding while its client stays connected.
        let (mut stalled, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut stalled).await.contains("bytes=8-15"));
        stalled_entered.send(()).unwrap();

        // After GAP_WAIT_LIMIT (5s), the follower becomes leader and fetches 8-15.
        let (mut replacement, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut replacement).await.contains("bytes=8-15"));
        write_gap_range(&mut replacement, "8-15", "ijklmnop").await;
        drop(stalled);
    });
    let (_dir, address, _events, server) = start_proxy().await;
    let mut seed = request_with_range(address, &source, Some("0-7")).await;
    assert!(read_response(&mut seed).await.ends_with("abcdefgh"));

    let mut first = request_with_range(address, &source, Some("1-")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut first))
        .await
        .unwrap()
        .starts_with("HTTP/1.1 206"));
    timeout(Duration::from_secs(1), stalled_wait).await.unwrap().unwrap();

    let mut second = request_with_range(address, &source, Some("2-")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut second))
        .await
        .unwrap()
        .starts_with("HTTP/1.1 206"));
    let second_body = timeout(Duration::from_secs(8), async {
        let mut body = Vec::new();
        second.read_to_end(&mut body).await.unwrap();
        String::from_utf8(body).unwrap()
    })
    .await
    .expect("follower must take over after GAP_WAIT_LIMIT");
    assert_eq!(second_body, "cdefghijklmnop");
    drop(first);
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn open_range_streams_multiple_gaps_lazily_in_order() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (first_gap_seen, first_gap_wait) = tokio::sync::oneshot::channel();
    let (release_first_gap, first_gap_release_wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        for (range, data) in [("0-3", "abcd"), ("8-11", "ijkl")] {
            let (mut socket, _) = upstream.accept().await.unwrap();
            assert!(read_headers(&mut socket).await.contains(&format!("bytes={range}")));
            write_gap_range(&mut socket, range, data).await;
        }

        let (mut gap1, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut gap1).await.contains("bytes=4-7"));
        first_gap_seen.send(()).unwrap();
        first_gap_release_wait.await.unwrap();
        // Second gap must not be requested before the first gap is streamed.
        assert!(timeout(Duration::from_millis(100), upstream.accept()).await.is_err());
        write_gap_range(&mut gap1, "4-7", "efgh").await;

        let (mut gap2, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut gap2).await.contains("bytes=12-15"));
        write_gap_range(&mut gap2, "12-15", "mnop").await;
    });
    let (_dir, address, _events, server) = start_proxy().await;
    for (range, expected) in [("0-3", "abcd"), ("8-11", "ijkl")] {
        let mut seed = request_with_range(address, &source, Some(range)).await;
        assert!(read_response(&mut seed).await.ends_with(expected));
    }

    let mut open = request_with_range(address, &source, Some("0-")).await;
    let headers = timeout(Duration::from_secs(1), read_headers(&mut open))
        .await
        .expect("206 headers must not wait for origin gaps");
    assert!(headers.starts_with("HTTP/1.1 206"));
    timeout(Duration::from_secs(1), first_gap_wait).await.unwrap().unwrap();
    release_first_gap.send(()).unwrap();
    assert_eq!(
        timeout(Duration::from_secs(2), read_response(&mut open)).await.unwrap(),
        "abcdefghijklmnop"
    );

    let mut cached = request_with_range(address, &source, Some("0-")).await;
    assert!(read_response(&mut cached).await.ends_with("abcdefghijklmnop"));
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn open_range_stream_gap_etag_change_invalidates_and_recovers() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        let (mut seed, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut seed).await.contains("bytes=0-7"));
        write_gap_range(&mut seed, "0-7", "abcdefgh").await;

        let (mut changed, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut changed).await.contains("bytes=8-15"));
        changed.write_all(
            b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 8-15/16\r\nContent-Length: 8\r\nETag: \"v2\"\r\nConnection: close\r\n\r\nIJKLMNOP",
        ).await.unwrap();

        let (mut recovery, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut recovery).await.contains("bytes=0-"));
        recovery.write_all(
            b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-15/16\r\nContent-Length: 16\r\nETag: \"v2\"\r\nConnection: close\r\n\r\nABCDEFGHIJKLMNOP",
        ).await.unwrap();
    });
    let (_dir, address, _events, server) = start_proxy().await;
    let mut seed = request_with_range(address, &source, Some("0-7")).await;
    assert!(read_response(&mut seed).await.ends_with("abcdefgh"));

    let mut first = request_with_range(address, &source, Some("0-")).await;
    let headers = read_headers(&mut first).await;
    assert!(headers.starts_with("HTTP/1.1 206"));
    let mut partial = Vec::new();
    let _ = first.read_to_end(&mut partial).await;
    assert_eq!(partial, b"abcdefgh");

    let mut second = request_with_range(address, &source, Some("0-")).await;
    assert!(read_response(&mut second).await.ends_with("ABCDEFGHIJKLMNOP"));
    origin.await.unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_range_follower_takes_over_when_connected_leader_stalls_past_gap_wait_limit() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (stalled_headers_sent, stalled_wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        for (range, bytes) in [("0-3", "abcd"), ("8-11", "ijkl")] {
            let (mut socket, _) = upstream.accept().await.unwrap();
            assert!(read_headers(&mut socket).await.contains(&format!("bytes={range}")));
            socket.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {range}/12\r\nContent-Length: 4\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n{bytes}").as_bytes()).await.unwrap();
        }
        // First leader receives 206 headers for 4-7, then its body stalls while connected.
        let (mut stalled, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut stalled).await.contains("bytes=4-7"));
        stalled.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 4-7/12\r\nContent-Length: 4\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n").await.unwrap();
        stalled_headers_sent.send(()).unwrap();

        // After GAP_WAIT_LIMIT (5s), the bounded-range follower takes over and fetches 4-7.
        let (mut replacement, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut replacement).await.contains("bytes=4-7"));
        replacement.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 4-7/12\r\nContent-Length: 4\r\nETag: \"v1\"\r\nConnection: close\r\n\r\nefgh").await.unwrap();
        drop(stalled);
    });
    let (_dir, address, _events, server) = start_proxy().await;
    for (range, expected) in [("0-3", "abcd"), ("8-11", "ijkl")] {
        let mut seed = request_with_range(address, &source, Some(range)).await;
        assert!(read_response(&mut seed).await.ends_with(expected));
    }

    let mut first = request_with_range(address, &source, Some("1-8")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut first)).await.unwrap().starts_with("HTTP/1.1 206"));
    timeout(Duration::from_secs(1), stalled_wait).await.unwrap().unwrap();

    let mut second = request_with_range(address, &source, Some("2-9")).await;
    let second_headers = timeout(Duration::from_secs(1), read_headers(&mut second))
        .await
        .expect("bounded range with cached prefix must return 206 before gap takeover");
    assert!(second_headers.starts_with("HTTP/1.1 206"), "{second_headers}");
    let second_body = timeout(Duration::from_secs(8), async {
        let mut body = Vec::new();
        second.read_to_end(&mut body).await.unwrap();
        String::from_utf8(body).unwrap()
    })
    .await
    .expect("bounded-range follower must take over after GAP_WAIT_LIMIT");
    assert_eq!(second_body, "cdefghij");
    drop(first);
    origin.await.unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_waiters_do_not_cascade_takeover_a_fresh_gap_leader() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (stalled_entered, stalled_wait) = tokio::sync::oneshot::channel();
    let (release_replacement, replacement_wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        let (mut seed, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut seed).await.contains("bytes=0-7"));
        write_gap_range(&mut seed, "0-7", "abcdefgh").await;

        let (mut stalled, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut stalled).await.contains("bytes=8-15"));
        stalled_entered.send(()).unwrap();

        // Only ONE replacement request should be sent for both waiting followers.
        let (mut replacement, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut replacement).await.contains("bytes=8-15"));
        replacement_wait.await.unwrap();
        assert!(timeout(Duration::from_millis(150), upstream.accept()).await.is_err());
        write_gap_range(&mut replacement, "8-15", "ijklmnop").await;
        drop(stalled);
    });
    let (_dir, address, _events, server) = start_proxy().await;
    let mut seed = request_with_range(address, &source, Some("0-7")).await;
    assert!(read_response(&mut seed).await.ends_with("abcdefgh"));

    let mut first = request_with_range(address, &source, Some("1-")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut first)).await.unwrap().starts_with("HTTP/1.1 206"));
    timeout(Duration::from_secs(1), stalled_wait).await.unwrap().unwrap();

    let mut second = request_with_range(address, &source, Some("2-")).await;
    let mut third = request_with_range(address, &source, Some("3-")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut second)).await.unwrap().starts_with("HTTP/1.1 206"));
    assert!(timeout(Duration::from_secs(1), read_headers(&mut third)).await.unwrap().starts_with("HTTP/1.1 206"));

    // Wait past GAP_WAIT_LIMIT so one waiter takes over, then let the new leader finish cleanly.
    tokio::time::sleep(Duration::from_millis(5300)).await;
    release_replacement.send(()).unwrap();

    let second_body = timeout(Duration::from_secs(4), async {
        let mut body = Vec::new();
        second.read_to_end(&mut body).await.unwrap();
        String::from_utf8(body).unwrap()
    })
    .await
    .unwrap();
    let third_body = timeout(Duration::from_secs(4), async {
        let mut body = Vec::new();
        third.read_to_end(&mut body).await.unwrap();
        String::from_utf8(body).unwrap()
    })
    .await
    .unwrap();
    assert_eq!(second_body, "cdefghijklmnop");
    assert_eq!(third_body, "defghijklmnop");
    drop(first);
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn bounded_range_with_cached_prefix_returns_206_before_first_gap() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (release_gap1, gap1_wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        for (range, data) in [("0-3", "abcd"), ("8-11", "ijkl")] {
            let (mut socket, _) = upstream.accept().await.unwrap();
            assert!(read_headers(&mut socket).await.contains(&format!("bytes={range}")));
            write_gap_range(&mut socket, range, data).await;
        }

        // First gap (4-7) is only opened after 206 headers reach the client;
        // second gap (12-15) must NOT be opened until gap1 finishes.
        let (mut gap1, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut gap1).await.contains("bytes=4-7"));
        gap1_wait.await.unwrap();
        assert!(timeout(Duration::from_millis(150), upstream.accept()).await.is_err());
        write_gap_range(&mut gap1, "4-7", "efgh").await;

        let (mut gap2, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut gap2).await.contains("bytes=12-15"));
        write_gap_range(&mut gap2, "12-15", "mnop").await;
    });
    let (_dir, address, _events, server) = start_proxy().await;
    for (range, expected) in [("0-3", "abcd"), ("8-11", "ijkl")] {
        let mut seed = request_with_range(address, &source, Some(range)).await;
        assert!(read_response(&mut seed).await.ends_with(expected));
    }

    let mut bounded = request_with_range(address, &source, Some("0-15")).await;
    let headers = timeout(Duration::from_secs(1), read_headers(&mut bounded))
        .await
        .expect("bounded range with cached prefix must return 206 before gap1 responds");
    assert!(headers.starts_with("HTTP/1.1 206"), "{headers}");
    release_gap1.send(()).unwrap();
    let mut body = Vec::new();
    timeout(Duration::from_secs(3), bounded.read_to_end(&mut body))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(String::from_utf8(body).unwrap(), "abcdefghijklmnop");
    origin.await.unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leading_gap_bounded_range_waits_for_origin_headers_and_waiters_follow_takeover() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (stalled_entered, stalled_wait) = tokio::sync::oneshot::channel();
    let (release_replacement, replacement_wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        let (mut seed, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut seed).await.contains("bytes=8-11"));
        write_gap_range(&mut seed, "8-11", "ijkl").await;

        // First leader stalls before sending headers for leading gap 4-7.
        let (mut stalled, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut stalled).await.contains("bytes=4-7"));
        stalled_entered.send(()).unwrap();

        // After GAP_WAIT_LIMIT, one replacement request fetches 4-7 and the 3rd waiter
        // follows it without issuing a duplicate full-range origin GET.
        let (mut replacement, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut replacement).await.contains("bytes=4-7"));
        replacement_wait.await.unwrap();
        assert!(timeout(Duration::from_millis(150), upstream.accept()).await.is_err());
        write_gap_range(&mut replacement, "4-7", "efgh").await;
        drop(stalled);
    });
    let (_dir, address, _events, server) = start_proxy().await;
    let mut seed = request_with_range(address, &source, Some("8-11")).await;
    assert!(read_response(&mut seed).await.ends_with("ijkl"));

    let mut first = request_with_range(address, &source, Some("4-11")).await;
    timeout(Duration::from_secs(1), stalled_wait).await.unwrap().unwrap();
    assert!(timeout(Duration::from_millis(150), read_headers(&mut first)).await.is_err());

    let mut second = request_with_range(address, &source, Some("4-10")).await;
    let mut third = request_with_range(address, &source, Some("4-9")).await;
    tokio::time::sleep(Duration::from_millis(5300)).await;
    release_replacement.send(()).unwrap();

    let second_body = read_response(&mut second).await;
    let third_body = read_response(&mut third).await;
    assert!(second_body.starts_with("HTTP/1.1 206") && second_body.ends_with("efghijk"), "{second_body}");
    assert!(third_body.starts_with("HTTP/1.1 206") && third_body.ends_with("efghij"), "{third_body}");
    drop(first);
    origin.await.unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn superseded_gap_leader_late_416_does_not_invalidate_new_cache() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (stalled_entered, stalled_wait) = tokio::sync::oneshot::channel();
    let (replacement_done, replacement_done_wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        let (mut seed, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut seed).await.contains("bytes=0-3"));
        write_gap_range(&mut seed, "0-3", "abcd").await;

        let (mut stalled, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut stalled).await.contains("bytes=4-7"));
        stalled_entered.send(()).unwrap();

        let (mut replacement, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut replacement).await.contains("bytes=4-7"));
        write_gap_range(&mut replacement, "4-7", "efgh").await;
        replacement_done_wait.await.unwrap();

        // Superseded leader finally returns 416; cache must stay intact.
        stalled
            .write_all(b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */8\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        assert!(timeout(Duration::from_millis(200), upstream.accept()).await.is_err());
    });
    let (_dir, address, _events, server) = start_proxy().await;
    let mut seed = request_with_range(address, &source, Some("0-3")).await;
    assert!(read_response(&mut seed).await.ends_with("abcd"));

    let mut first = request_with_range(address, &source, Some("1-7")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut first)).await.unwrap().starts_with("HTTP/1.1 206"));
    timeout(Duration::from_secs(1), stalled_wait).await.unwrap().unwrap();

    let mut second = request_with_range(address, &source, Some("2-7")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut second)).await.unwrap().starts_with("HTTP/1.1 206"));
    let second_body = timeout(Duration::from_secs(8), async {
        let mut body = Vec::new();
        second.read_to_end(&mut body).await.unwrap();
        String::from_utf8(body).unwrap()
    })
    .await
    .unwrap();
    assert_eq!(second_body, "cdefgh");
    replacement_done.send(()).unwrap();
    let mut leftover = Vec::new();
    let _ = timeout(Duration::from_secs(2), first.read_to_end(&mut leftover)).await;

    let mut third = request_with_range(address, &source, Some("0-7")).await;
    let third_response = read_response(&mut third).await;
    assert!(third_response.ends_with("\r\n\r\nabcdefgh"), "{third_response}");
    origin.await.unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn superseded_gap_leader_releases_quota_at_exact_file_capacity() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (stalled_first_byte, stalled_wait) = tokio::sync::oneshot::channel();
    let (replacement_done, replacement_done_wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        for (range, bytes) in [("0-3", "abcd"), ("8-11", "ijkl")] {
            let (mut socket, _) = upstream.accept().await.unwrap();
            assert!(read_headers(&mut socket).await.contains(&format!("bytes={range}")));
            socket.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {range}/12\r\nContent-Length: 4\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n{bytes}").as_bytes()).await.unwrap();
        }

        // First leader receives headers + first byte ("e"), creating a StagedInterval
        // that reserves 4 bytes at exact capacity 12, then stalls while connected.
        let (mut stalled, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut stalled).await.contains("bytes=4-7"));
        stalled
            .write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 4-7/12\r\nContent-Length: 4\r\nETag: \"v1\"\r\nConnection: close\r\n\r\ne")
            .await
            .unwrap();
        stalled_first_byte.send(()).unwrap();

        // Replacement leader takes over after GAP_WAIT_LIMIT, gets the freed quota,
        // and commits 4-7 while the old writer is still alive.
        let (mut replacement, _) = upstream.accept().await.unwrap();
        assert!(read_headers(&mut replacement).await.contains("bytes=4-7"));
        replacement
            .write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 4-7/12\r\nContent-Length: 4\r\nETag: \"v1\"\r\nConnection: close\r\n\r\nefgh")
            .await
            .unwrap();
        replacement_done_wait.await.unwrap();
        assert!(timeout(Duration::from_millis(200), upstream.accept()).await.is_err());
        drop(stalled);
    });
    let (_dir, address, _events, server) = start_proxy_with_capacity(12).await;
    for (range, expected) in [("0-3", "abcd"), ("8-11", "ijkl")] {
        let mut seed = request_with_range(address, &source, Some(range)).await;
        assert!(read_response(&mut seed).await.ends_with(expected));
    }

    let mut first = request_with_range(address, &source, Some("1-8")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut first)).await.unwrap().starts_with("HTTP/1.1 206"));
    timeout(Duration::from_secs(1), stalled_wait).await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut second = request_with_range(address, &source, Some("2-9")).await;
    assert!(timeout(Duration::from_secs(1), read_headers(&mut second)).await.unwrap().starts_with("HTTP/1.1 206"));
    let second_body = timeout(Duration::from_secs(8), async {
        let mut body = Vec::new();
        second.read_to_end(&mut body).await.unwrap();
        String::from_utf8(body).unwrap()
    })
    .await
    .unwrap();
    assert_eq!(second_body, "cdefghij");

    // While `first` is still open and stalled, `third` must hit cache completely.
    let mut third = request_with_range(address, &source, Some("0-11")).await;
    let third_response = read_response(&mut third).await;
    assert!(third_response.ends_with("\r\n\r\nabcdefghijkl"), "{third_response}");
    replacement_done.send(()).unwrap();
    drop(first);
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn concurrent_requests_charge_shared_origin_bytes_once() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (release, wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        for (range, bytes) in [("0-3", "abcd"), ("8-11", "ijkl"), ("4-7", "efgh")] {
            let (mut socket, _) = upstream.accept().await.unwrap();
            let headers = read_headers(&mut socket).await;
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains(&format!("range: bytes={range}\r\n")),
                "{headers}"
            );
            socket.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {range}/12\r\nContent-Length: 4\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
            if range == "4-7" {
                wait.await.unwrap();
                socket.write_all(bytes.as_bytes()).await.unwrap();
                return;
            }
            socket.write_all(bytes.as_bytes()).await.unwrap();
        }
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    for (range, expected) in [("0-3", "abcd"), ("8-11", "ijkl")] {
        let mut socket = request_with_range(address, &source, Some(range)).await;
        assert!(read_response(&mut socket).await.ends_with(expected));
        let _ = next_event(&mut events, "request_finished").await;
    }

    let mut first = request_with_range(address, &source, Some("1-8")).await;
    timeout(Duration::from_secs(3), read_headers(&mut first))
        .await
        .unwrap();
    let mut second = request_with_range(address, &source, Some("2-9")).await;
    let second_headers = timeout(Duration::from_secs(1), read_headers(&mut second))
        .await
        .unwrap();
    assert!(second_headers.starts_with("HTTP/1.1 206"), "{second_headers}");
    release.send(()).unwrap();
    assert_eq!(read_response(&mut first).await, "bcdefghi");
    assert_eq!(read_response(&mut second).await, "cdefghij");

    let mut totals = Vec::new();
    for _ in 0..2 {
        let finished = next_event(&mut events, "request_finished").await;
        assert_eq!(finished.payload["reason"], "success");
        totals.push((
            finished.payload["originBytes"].as_u64().unwrap(),
            finished.payload["localBytes"].as_u64().unwrap(),
        ));
    }
    totals.sort_unstable();
    assert_eq!(totals, [(0, 8), (4, 4)]);
    origin.await.unwrap();
    server.abort();
}

async fn read_response(socket: &mut tokio::net::TcpStream) -> String {
    let mut response = String::new();
    timeout(Duration::from_secs(3), socket.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    response
}

#[tokio::test]
async fn playback_events_omit_credentials_in_source_and_redirect_urls() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", upstream.local_addr().unwrap());
    let source = format!("{base}/source-path-secret/video.mp4?token=source-query-secret");
    let target = format!("{base}/cdn-path-secret/video.mp4?signature=cdn-query-secret");
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        let head = format!("HTTP/1.1 302 Found\r\nLocation: {target}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        socket.write_all(head.as_bytes()).await.unwrap();
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        socket.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    let mut socket = request(address, &source).await;
    let _ = read_response(&mut socket).await;
    let mut origin_responses = 0;
    let mut redirects = 0;
    let mut errors = 0;
    loop {
        let event = timeout(Duration::from_secs(2), events.recv()).await.unwrap().unwrap();
        let serialized = serde_json::to_string(&event).unwrap();
        for secret in ["source-path-secret", "source-query-secret", "cdn-path-secret", "cdn-query-secret"] {
            assert!(!serialized.contains(secret), "{serialized}");
        }
        match event.kind {
            "origin_response" => {
                origin_responses += 1;
                assert_eq!(event.payload["url"], base);
            }
            "redirect" => {
                redirects += 1;
                assert_eq!(event.payload["fromUrl"], base);
                assert_eq!(event.payload["toUrl"], base);
            }
            "error" => errors += 1,
            "request_finished" => break,
            _ => {}
        }
    }
    assert_eq!((origin_responses, redirects, errors), (2, 1, 1));
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn denied_redirect_reports_error_before_request_finished() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        socket.write_all(b"HTTP/1.1 302 Found\r\nLocation: http://denied.invalid/movie.mp4\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    let mut socket = request(address, &source).await;
    let mut response = String::new();
    timeout(Duration::from_secs(3), socket.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 502"));
    let redirect = next_event(&mut events, "redirect").await;
    assert_eq!(redirect.payload["allowed"], false);
    assert_eq!(redirect.payload["targetHost"], "denied.invalid");
    let error = next_event(&mut events, "error").await;
    assert_eq!(error.payload["code"], "origin_host_denied");
    assert_eq!(error.payload["stage"], "validate");
    let finished = next_event(&mut events, "request_finished").await;
    assert_eq!(finished.payload["reason"], "failed");
    assert_eq!(error.request_id, finished.request_id);
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn untagged_hls_child_does_not_create_a_playback_entry() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/child.m3u8", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        let playlist = "#EXTM3U\n#EXTINF:1,\nsegment.ts\n#EXT-X-ENDLIST\n";
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.apple.mpegurl\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{playlist}",
            playlist.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    let mut socket = request(address, &format!("hls/playlist/{source}")).await;
    let response = read_response(&mut socket).await;
    let started = next_event(&mut events, "request_started").await;
    assert_eq!(started.source_url, None);
    assert_eq!(started.source_id, None);
    let segment = response.lines().find(|line| line.starts_with("/rpc/v1/hls/media/")).unwrap();
    assert!(segment.starts_with("/rpc/v1/hls/media/http://"), "{segment}");
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn hls_reference_outside_allowlist_reports_non_retryable_denial() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.m3u8", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        let playlist = "#EXTM3U\n#EXTINF:1,\nhttps://denied.invalid/seg.ts\n#EXT-X-ENDLIST\n";
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.apple.mpegurl\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{playlist}",
            playlist.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    let mut socket = request(address, &source).await;
    assert!(read_response(&mut socket).await.starts_with("HTTP/1.1 502"));
    let error = next_event(&mut events, "error").await;
    assert_eq!(error.payload["code"], "origin_host_denied");
    assert_eq!(error.payload["stage"], "validate");
    assert_eq!(error.payload["retryable"], false);
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn reports_partial_bytes_during_stalled_origin_then_client_cancellation() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        socket.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-7/8\r\nContent-Length: 8\r\nETag: \"v1\"\r\n\r\nabcd").await.unwrap();
        std::future::pending::<()>().await;
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    let mut socket = request(address, &source).await;
    timeout(Duration::from_secs(3), read_headers(&mut socket))
        .await
        .unwrap();
    let mut partial = [0_u8; 4];
    socket.read_exact(&mut partial).await.unwrap();
    assert_eq!(&partial, b"abcd");
    let progress = next_event(&mut events, "origin_bytes").await;
    assert_eq!(progress.payload["totalBytes"], 4);
    assert!(progress.payload["bytesPerSecond"].as_f64().unwrap() > 0.0);
    drop(socket);
    let finished = next_event(&mut events, "request_finished").await;
    assert_eq!(finished.payload["reason"], "cancelled");
    assert_eq!(finished.payload["originBytes"], 4);
    origin.abort();
    server.abort();
}

async fn start_proxy() -> (
    tempfile::TempDir,
    std::net::SocketAddr,
    rs_proxy_cache::events::EventReceiver,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    start_proxy_for_hosts("127.0.0.1").await
}

async fn start_proxy_with_capacity(capacity: u64) -> (
    tempfile::TempDir,
    std::net::SocketAddr,
    rs_proxy_cache::events::EventReceiver,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    start_proxy_with("127.0.0.1", capacity).await
}

async fn start_proxy_for_hosts(hosts: &str) -> (
    tempfile::TempDir,
    std::net::SocketAddr,
    rs_proxy_cache::events::EventReceiver,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    start_proxy_with(hosts, 1024 * 1024).await
}

async fn start_proxy_with(hosts: &str, capacity: u64) -> (
    tempfile::TempDir,
    std::net::SocketAddr,
    rs_proxy_cache::events::EventReceiver,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let directory = tempfile::tempdir().unwrap();
    let playback = Arc::new(
        Playback::new(
            Cache::open(directory.path().to_owned(), capacity, "").unwrap(),
            Origin::new(Origin::parse_hosts(hosts).unwrap(), true).unwrap(),
        )
        .with_fast_metrics(),
    );
    let events = playback.subscribe_events();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(rs_proxy_cache::serve(listener, playback));
    (directory, address, events, server)
}

async fn request(address: std::net::SocketAddr, source: &str) -> tokio::net::TcpStream {
    request_with_range(address, source, None).await
}

async fn request_with_range(
    address: std::net::SocketAddr,
    source: &str,
    range: Option<&str>,
) -> tokio::net::TcpStream {
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let range = range
        .map(|range| format!("Range: bytes={range}\r\n"))
        .unwrap_or_default();
    socket.write_all(format!("GET /rpc/v1/{source} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n{range}\r\n").as_bytes()).await.unwrap();
    socket
}

async fn next_event(
    events: &mut rs_proxy_cache::events::EventReceiver,
    kind: &str,
) -> rs_proxy_cache::events::Event {
    timeout(Duration::from_secs(3), async {
        loop {
            let event = events.recv().await.unwrap();
            if event.kind == kind {
                return event;
            }
            assert_ne!(event.kind, "request_finished", "Missing {kind}: {event:?}");
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn lagging_listener_keeps_all_admitted_request_terminals() {
    let (_dir, address, mut events, server) = start_proxy().await;
    // The local 400 response produces three events and no network traffic.
    for _ in 0..100 {
        let mut socket = request(address, "http://denied.invalid/video.mp4").await;
        assert!(read_response(&mut socket).await.starts_with("HTTP/1.1 400"));
    }
    let mut started = HashSet::new();
    let mut finished = HashSet::new();
    loop {
        match events.try_recv() {
            Ok(event) if event.kind == "request_started" => {
                started.insert(event.request_id);
            }
            Ok(event) if event.kind == "request_finished" => {
                finished.insert(event.request_id);
            }
            Ok(_) | Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => {}
            Err(_) => break,
        }
    }
    assert_eq!(finished.len(), 100);
    assert_eq!(started, finished);
    server.abort();
}

#[tokio::test]
async fn malformed_redirect_emits_redirect_and_specific_error() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        socket
            .write_all(b"HTTP/1.1 302 Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    let mut socket = request(address, &source).await;
    assert!(read_response(&mut socket).await.starts_with("HTTP/1.1 502"));
    let redirect = next_event(&mut events, "redirect").await;
    assert_eq!(redirect.payload["allowed"], false);
    assert!(redirect.payload["toUrl"].is_null());
    let error = next_event(&mut events, "error").await;
    assert_eq!(error.payload["code"], "redirect_missing_location");
    assert_eq!(error.payload["httpStatus"], 302);
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn shared_hls_segment_keeps_each_entry_and_reuses_the_same_cache() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        for (media_type, text) in [
            (
                "application/vnd.apple.mpegurl",
                "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\n/shared.ts\n#EXT-X-ENDLIST\n",
            ),
            (
                "application/vnd.apple.mpegurl",
                "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\n/shared.ts\n#EXT-X-ENDLIST\n",
            ),
            ("video/mp2t", "abc"),
        ] {
            let (mut socket, _) = upstream.accept().await.unwrap();
            read_headers(&mut socket).await;
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: {media_type}\r\nConnection: close\r\n\r\n{text}", text.len()).as_bytes()).await.unwrap();
        }
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    let mut paths = Vec::new();
    let mut source_ids = Vec::new();
    for name in ["a.m3u8", "b.m3u8"] {
        let mut socket = request(address, &format!("{base}/{name}")).await;
        let response = read_response(&mut socket).await;
        let child = response
            .lines()
            .find(|line| line.starts_with("/rpc/v1/"))
            .unwrap();
        paths.push(child.strip_prefix("/rpc/v1/").unwrap().to_owned());
        let started = next_event(&mut events, "request_started").await;
        source_ids.push(started.source_id.unwrap());
        let _ = next_event(&mut events, "request_finished").await;
    }
    assert_ne!(source_ids[0], source_ids[1]);
    let mut segment_ids = Vec::new();
    for index in 0..paths.len() {
        let mut socket = request(address, &paths[index]).await;
        assert!(read_response(&mut socket).await.ends_with("abc"));
        let started = next_event(&mut events, "request_started").await;
        assert_eq!(started.source_url.as_deref(), Some(base.as_str()));
        assert_eq!(started.url.as_deref(), Some(base.as_str()));
        assert_eq!(started.source_id.as_ref(), Some(&source_ids[index]));
        segment_ids.push(started.resource_id.unwrap());
        let finished = next_event(&mut events, "request_finished").await;
        assert_eq!(
            finished.payload["originBytes"],
            if index == 0 { 3 } else { 0 }
        );
        assert_eq!(
            finished.payload["localBytes"],
            if index == 0 { 0 } else { 3 }
        );
    }
    assert_eq!(segment_ids[0], segment_ids[1]);
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn saturated_lifecycle_queue_reports_unadmitted_requests() {
    let (_dir, address, mut events, server) = start_proxy().await;
    for _ in 0..300 {
        let mut socket = request(address, "http://denied.invalid/video.mp4").await;
        assert!(read_response(&mut socket).await.starts_with("HTTP/1.1 400"));
    }
    let mut skipped = 0;
    let mut started = HashSet::new();
    let mut failed = HashSet::new();
    let mut finished = HashSet::new();
    while let Ok(event) = events.try_recv() {
        match event.kind {
            "event_gap" => skipped += event.payload["skippedRequests"].as_u64().unwrap() as usize,
            "request_started" => {
                started.insert(event.request_id);
            }
            "error" => {
                failed.insert(event.request_id);
            }
            "request_finished" => {
                finished.insert(event.request_id);
            }
            _ => {}
        }
    }
    assert!(skipped > 0);
    assert_eq!(started.len() + skipped, 300);
    assert_eq!(started, failed);
    assert_eq!(started, finished);
    server.abort();
}

#[tokio::test]
async fn hls_child_links_stay_short_for_long_signed_entries() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!(
        "http://{}/all.m3u8?token={}",
        upstream.local_addr().unwrap(),
        "a".repeat(8192)
    );
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        let playlist = format!(
            "#EXTM3U\n#EXT-X-TARGETDURATION:1\n{}#EXT-X-ENDLIST\n",
            "#EXTINF:1,\n/segment.ts\n".repeat(256)
        );
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/vnd.apple.mpegurl\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{playlist}", playlist.len()).as_bytes()).await.unwrap();
    });
    let (_dir, address, _events, server) = start_proxy().await;
    let mut socket = request(address, &source).await;
    let response = read_response(&mut socket).await;
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.1 200"));
    assert_eq!(
        body.lines()
            .filter(|line| line.starts_with("/rpc/v1/"))
            .count(),
        256
    );
    assert!(
        body.len() < 64 * 1024,
        "rewritten playlist has {} bytes",
        body.len()
    );
    assert!(!body.contains("token="));
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn truncated_hls_bodies_report_the_upstream_status_and_body_stage() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        for (kind, len) in [
            ("application/vnd.apple.mpegurl", 128),
            ("application/octet-stream", 16),
        ] {
            let (mut socket, _) = upstream.accept().await.unwrap();
            read_headers(&mut socket).await;
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {len}\r\nConnection: close\r\n\r\nshort").as_bytes()).await.unwrap();
        }
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    for source in [format!("{base}/video.m3u8"), format!("hls/key/{base}/key")] {
        let mut socket = request(address, &source).await;
        assert!(read_response(&mut socket).await.starts_with("HTTP/1.1 502"));
        let error = next_event(&mut events, "error").await;
        assert_eq!(error.payload["code"], "body_read_failed");
        assert_eq!(error.payload["stage"], "body");
        assert_eq!(error.payload["httpStatus"], 200);
        let finished = next_event(&mut events, "request_finished").await;
        assert_eq!(finished.payload["reason"], "failed");
    }
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn hls_reports_origin_body_wait_separately_from_proxy_output() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.m3u8", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        let playlist =
            "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\n/segment.ts\n#EXT-X-ENDLIST\n";
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/vnd.apple.mpegurl\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", playlist.len()).as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        socket.write_all(playlist.as_bytes()).await.unwrap();
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    let mut socket = request(address, &source).await;
    assert!(read_response(&mut socket).await.starts_with("HTTP/1.1 200"));
    let first_byte = next_event(&mut events, "origin_first_byte").await;
    assert!(first_byte.payload["firstByteElapsedMs"].as_u64().unwrap() >= 100);
    let response = next_event(&mut events, "response").await;
    let finished = next_event(&mut events, "request_finished").await;
    let origin_body_ms = finished.payload["originBodyElapsedMs"].as_u64().unwrap();
    assert!(origin_body_ms >= 100, "{finished:?}");
    assert_eq!(response.payload["originBodyElapsedMs"], origin_body_ms);
    assert!(finished.payload["bodyElapsedMs"].as_u64().is_some());
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn clean_eof_with_short_aes_key_reports_invalid_body_and_source_status() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("hls/key/http://{}/key", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nshort")
            .await
            .unwrap();
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    let mut socket = request(address, &source).await;
    assert!(read_response(&mut socket).await.starts_with("HTTP/1.1 502"));
    let error = next_event(&mut events, "error").await;
    assert_eq!(error.payload["stage"], "body");
    assert_eq!(error.payload["code"], "invalid_hls_key_length");
    assert_eq!(error.payload["httpStatus"], 200);
    assert_eq!(error.payload["retryable"], false);
    assert!(error.payload["originBodyElapsedMs"].is_number());
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn rejected_origin_address_is_distinct_from_rejected_host() {
    let directory = tempfile::tempdir().unwrap();
    let playback = Arc::new(Playback::new(
        Cache::open(directory.path().to_owned(), 1024 * 1024, "").unwrap(),
        Origin::new(Origin::parse_hosts("127.0.0.1").unwrap(), false).unwrap(),
    ));
    let mut events = playback.subscribe_events();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(rs_proxy_cache::serve(listener, playback));
    for (source, http_status, code) in [
        ("http://127.0.0.1/video.mp4", "502", "origin_address_denied"),
        (
            "http://denied.invalid/video.mp4",
            "400",
            "origin_host_denied",
        ),
    ] {
        let mut socket = request(address, source).await;
        assert!(
            read_response(&mut socket)
                .await
                .starts_with(&format!("HTTP/1.1 {http_status}"))
        );
        let error = next_event(&mut events, "error").await;
        assert_eq!(error.payload["code"], code);
        assert_eq!(error.payload["stage"], "validate");
        assert!(error.payload["httpStatus"].is_null());
        assert_eq!(
            next_event(&mut events, "request_finished").await.payload["reason"],
            "failed"
        );
    }
    server.abort();
}

#[tokio::test]
async fn origin_http_failures_are_distinct_from_proxy_responses() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let origin = tokio::spawn(async move {
        for status in ["403 Forbidden", "502 Bad Gateway"] {
            let (mut socket, _) = upstream.accept().await.unwrap();
            read_headers(&mut socket).await;
            socket
                .write_all(
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .unwrap();
        }
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    for status in [403, 502] {
        let mut socket = request(address, &source).await;
        assert!(
            read_response(&mut socket)
                .await
                .starts_with(&format!("HTTP/1.1 {status}"))
        );
        let error = next_event(&mut events, "error").await;
        assert_eq!(error.payload["code"], "origin_http_error");
        assert_eq!(error.payload["httpStatus"], status);
        assert_eq!(error.payload["retryable"], status >= 500);
        let _ = next_event(&mut events, "request_finished").await;
    }

    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST /rpc/v1/{source} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n").as_bytes()).await.unwrap();
    assert!(read_response(&mut socket).await.starts_with("HTTP/1.1 405"));
    let error = next_event(&mut events, "error").await;
    assert_eq!(error.payload["code"], "http_error");
    assert_eq!(error.payload["httpStatus"], 405);
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn send_remote_backpressure_does_not_count_as_origin_body_elapsed() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let chunk = "a".repeat(128 * 1024);
    let chunks = 64;
    let total = chunk.len() * chunks;
    let (write_finished, write_finished_rx) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {total}\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        for _ in 0..chunks {
            socket.write_all(chunk.as_bytes()).await.unwrap();
        }
        let _ = write_finished.send(std::time::Instant::now());
    });
    let (_dir, address, mut events, server) = start_proxy().await;
    let mut socket = request(address, &source).await;
    let headers = read_headers(&mut socket).await;
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    // Pause client reads for 450ms; 8 MiB exceeds socket/channel buffers so origin writes stall.
    tokio::time::sleep(Duration::from_millis(450)).await;
    let resume_at = std::time::Instant::now();
    let mut body = Vec::new();
    timeout(Duration::from_secs(5), socket.read_to_end(&mut body))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(body.len(), total);
    let write_done_at = write_finished_rx.await.unwrap();
    assert!(
        write_done_at >= resume_at,
        "origin write must be stalled by downstream backpressure until client resumes reading"
    );

    let finished = next_event(&mut events, "request_finished").await;
    assert_eq!(finished.payload["reason"], "success");
    let body_elapsed_ms = finished.payload["originBodyElapsedMs"].as_u64().unwrap();
    assert!(
        body_elapsed_ms < 250,
        "client backpressure must not inflate originBodyElapsedMs: {body_elapsed_ms}ms"
    );
    origin.await.unwrap();
    server.abort();
}

#[tokio::test]
async fn wait_whole_follows_active_writer_past_single_stall_window() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/video.mp4", upstream.local_addr().unwrap());
    let (headers_sent, headers_wait) = tokio::sync::oneshot::channel();
    let origin = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.unwrap();
        read_headers(&mut socket).await;
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        headers_sent.send(()).unwrap();
        // Drip 10 bytes over ~500ms (> 2x the 200ms stall limit) while making steady progress.
        for byte in b"0123456789" {
            tokio::time::sleep(Duration::from_millis(50)).await;
            socket.write_all(&[*byte]).await.unwrap();
        }
        assert!(timeout(Duration::from_millis(150), upstream.accept()).await.is_err());
    });
    let directory = tempfile::tempdir().unwrap();
    let playback = Arc::new(
        Playback::new(
            Cache::open(directory.path().to_owned(), 1024 * 1024, "").unwrap(),
            Origin::new(Origin::parse_hosts("127.0.0.1").unwrap(), true).unwrap(),
        )
        .with_fast_metrics()
        .with_whole_stall_limit(Duration::from_millis(200)),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = playback.clone();
    let server = tokio::spawn(rs_proxy_cache::serve(listener, app));

    let mut client = request(address, &source).await;
    assert!(read_headers(&mut client).await.starts_with("HTTP/1.1 200"));
    headers_wait.await.unwrap();

    // Concurrent wait_whole must keep waiting while the active writer makes progress.
    let waiter = playback.clone();
    let wait_source = source.clone();
    let wait_task = tokio::spawn(async move {
        waiter
            .wait_whole(&rs_proxy_cache::cache::key(&wait_source))
            .await
    });
    let mut body = Vec::new();
    client.read_to_end(&mut body).await.unwrap();
    assert_eq!(body, b"0123456789");
    assert!(
        wait_task.await.unwrap(),
        "wait_whole must succeed when the active writer makes steady progress"
    );
    origin.await.unwrap();
    server.abort();
}
