"""End-to-end checks using a real proxy process and a controlled HTTP origin."""

import concurrent.futures
import contextlib
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
import threading
import unittest


BINARY = Path(os.environ.get("RPC_TEST_BINARY", "target/debug/rs-proxy-cache")).resolve()
FFMPEG = None if os.environ.get("RPC_TEST_SKIP_FFMPEG") == "1" else shutil.which("ffmpeg")
SIGNED_PATH = "/video%2Emp4?token=a%2Fb&expires=123"


class Origin(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_HEAD(self):
        if self.server.head_unsupported:
            self.send_response(405)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.reply()

    def do_GET(self):
        self.reply()

    def reply(self):
        state = self.server
        requested = self.headers.get("Range")
        state.requests.append((self.command, self.path, requested))
        state.request_headers.append(self.headers)
        data, etag = state.data, state.etag
        if self.path == "/playable.mp4?sig=a%2Fb&z=1":
            data, etag = state.mp4, '"mp4"'
        if self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", SIGNED_PATH)
            self.end_headers()
            return
        if self.path == "/denied-redirect":
            self.send_response(302)
            self.send_header("Location", f"http://localhost:{state.server_port}{SIGNED_PATH}")
            self.end_headers()
            return
        if requested and requested == state.fail_range:
            self.send_response(503)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if requested is None and self.path == state.fail_whole_path:
            self.send_response(503)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if state.expired:
            self.send_error(403)
            return

        if self.path in state.redirects:
            target = state.redirects[self.path]
            if callable(target):
                target = target()
            self.send_response(302)
            self.send_header("Location", target)
            self.end_headers()
            return
        content_type, data = state.resources.get(self.path, ("video/mp4", data))
        total = len(data)
        status, start, end = 200, 0, total
        if requested and not state.ignore_range:
            left, right = re.fullmatch(r"bytes=(\d*)-(\d*)", requested).groups()
            start = int(left) if left else max(0, total - int(right))
            end = min(total, int(right) + 1) if left and right else total
            if self.path in state.range_caps:
                end = min(end, start + state.range_caps[self.path])
            if start >= end:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{total}")
                self.end_headers()
                return
            status = 206

        self.send_response(status)
        if self.command == "HEAD":
            self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Type", content_type)
        if self.path not in state.unsized:
            self.send_header("Content-Length", str(end - start))
        if etag is not None:
            self.send_header("ETag", etag)
        if status == 206:
            self.send_header("Content-Range", f"bytes {start}-{end - 1}/{total}")
        self.end_headers()
        if self.command == "GET":
            if state.delay:
                time.sleep(state.delay)
            try:
                if self.path == state.block_path or (state.block_range and requested == state.block_range):
                    state.release_range.wait(5)
                if requested and requested == state.pause_body_range:
                    middle = (start + end) // 2
                    self.wfile.write(data[start:middle])
                    self.wfile.flush()
                    state.release_range.wait(state.body_pause_seconds)
                    start = middle
                if requested and requested == state.hold_body_range:
                    # Send the whole range, then keep the response open so the
                    # proxy cannot learn that the origin body has ended.
                    written = self.wfile.write(data[start:end])
                    self.wfile.flush()
                    with state.transfer_lock:
                        state.transfers.append((self.path, requested, written))
                    state.release_range.wait(5)
                    return
                stop = (start + end) // 2 if state.truncate else end
                written = self.wfile.write(data[start:stop])
                with state.transfer_lock:
                    state.transfers.append((self.path, requested, written))
                if state.truncate:
                    self.close_connection = True
            except (BrokenPipeError, ConnectionResetError):
                pass



class PlaybackTests(unittest.TestCase):
    origin_handler = Origin

    def setUp(self):
        self.root = self.enterContext(tempfile.TemporaryDirectory())
        self.cache = Path(self.root) / "cache"
        origin = http.server.ThreadingHTTPServer(("127.0.0.1", 0), self.origin_handler)
        self.origin = origin
        self.addCleanup(origin.server_close)
        threading.Thread(target=origin.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        self.addCleanup(origin.shutdown)
        origin.unsized = set()
        origin.resources = {}
        origin.redirects = {}
        origin.range_caps = {}
        origin.requests = []
        origin.request_headers = []
        origin.transfers = []
        origin.transfer_lock = threading.Lock()
        origin.fail_range = None
        origin.fail_whole_path = None
        origin.data = bytes(range(200))
        origin.etag = '"one"'
        origin.expired = origin.ignore_range = origin.truncate = False
        origin.head_unsupported = False
        origin.delay = 0
        origin.block_range = origin.block_path = None
        origin.pause_body_range = None
        origin.hold_body_range = None
        origin.body_pause_seconds = 5
        origin.release_range = threading.Event()
        self.source = f"http://127.0.0.1:{origin.server_port}"
        self.proxy = None
        self.addCleanup(self.stop)

    def start(self, capacity=1024, private=True, log_level="info", parallelism=2, queue_capacity=16,
              origin_headers=None, scope=None, origin_hosts="127.0.0.1", redirect_asset_rules=None):
        self.proxy_log = Path(self.root) / "proxy.log"
        with self.proxy_log.open("wb") as log:
            self.proxy = subprocess.Popen(
                [BINARY],
                env={**os.environ, "RPC_LISTEN": "127.0.0.1:0",
                     "RPC_ORIGIN_HOSTS": origin_hosts,
                     "RPC_ALLOW_PRIVATE_ORIGINS": str(private).lower(),
                     "RPC_CACHE_DIR": str(self.cache), "RPC_CACHE_BYTES": str(capacity),
                     "RPC_LOG_LEVEL": log_level,
                     "RPC_ORIGIN_HEADERS": json.dumps(origin_headers) if origin_headers is not None else "",
                     "RPC_REDIRECT_ASSET_RULES": (
                         json.dumps(redirect_asset_rules) if redirect_asset_rules is not None else ""
                     ),
                     "RPC_CACHE_SCOPE": scope if scope is not None else "",
                     "RPC_DOWNLOAD_PARALLELISM": str(parallelism),
                     "RPC_DOWNLOAD_QUEUE_CAPACITY": str(queue_capacity)},
                stderr=log,
            )
        deadline = time.monotonic() + 5
        while True:
            logs = self.proxy_log.read_text(encoding="utf-8", errors="replace")
            ready = re.search(r"listening on configured address listen=127\.0\.0\.1:(\d+)", logs)
            if ready:
                self.port = int(ready[1])
                return
            if self.proxy.poll() is not None or time.monotonic() >= deadline:
                self.fail(f"Proxy failed to start (exit={self.proxy.poll()}):\n{logs}")
            time.sleep(0.01)

    def stop(self):
        if self.proxy is not None:
            if self.proxy.poll() is None:
                self.proxy.terminate()
            try:
                self.proxy.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proxy.kill()
                self.proxy.wait(timeout=5)
            self.proxy = None
            return self.proxy_log.read_text(encoding="utf-8", errors="replace")

    def get(self, spec=None, path=SIGNED_PATH, method="GET", headers_received=None, proxy_path=None):
        headers = {"Range": f"bytes={spec}"} if spec is not None else {}
        with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)) as conn:
            conn.request(method, proxy_path or "/rpc/v1/" + self.source + path, headers=headers)
            response = conn.getresponse()
            if headers_received is not None:
                headers_received.set()
            return response.status, response.headers, response.read()

    def transfers(self):
        with self.origin.transfer_lock:
            return self.origin.transfers.copy()

    def test_open_playback_on_origin_rejecting_finite_windows(self):
        self.start()
        self.origin.data = bytes(range(256)) * 4096
        for spec, start, status in [(None, 0, 200), ("4096-", 4096, 206)]:
            path = f"/open-{start}.mp4"
            self.origin.fail_range = f"bytes={start}-{start + 262143}"
            self.origin.requests.clear()
            actual, _, body = self.get(spec, path)
            self.assertEqual(actual, status)
            self.assertEqual(body, self.origin.data[start:])
            self.assertEqual(self.origin.requests, [("GET", path, f"bytes={start}-")])

    def test_mp4_published_at_source_path_only_after_both_ranges(self):
        self.start()
        path = "/movies/demo.mp4?token=secret"
        published = self.cache / "127.0.0.1" / "movies" / "demo.mp4"
        status, _, body = self.get("0-99", path=path)
        self.assertEqual((status, body), (206, self.origin.data[:100]))
        self.assertFalse(published.exists())

        status, _, body = self.get("100-199", path=path)
        self.assertEqual((status, body), (206, self.origin.data[100:]))
        deadline = time.monotonic() + 3
        while not published.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(published.is_file())
        self.assertEqual(published.read_bytes(), self.origin.data)

    def test_entry_requires_rpc_prefix(self):
        self.start()
        path = "/movies/demo.mp4"
        for prefix in ("/v1/", "/rpc/", "/rpc/v1", "/v1/rpc/"):
            with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)) as conn:
                conn.request("GET", prefix + self.source + path)
                response = conn.getresponse()
                self.assertEqual(response.status, 404, prefix)
                response.read()
        self.assertEqual(self.origin.requests, [])
        self.assertEqual(self.get(path=path)[:1], (200,))

    def start_error(self, env, message):
        log = Path(self.root) / "failure.log"
        with log.open("wb") as sink:
            proxy = subprocess.Popen(
                [BINARY],
                env={**os.environ, "RPC_LISTEN": "127.0.0.1:0",
                     "RPC_ORIGIN_HOSTS": "127.0.0.1",
                     "RPC_ALLOW_PRIVATE_ORIGINS": "true",
                     "RPC_CACHE_DIR": str(self.cache), **env},
                stderr=sink,
            )
            self.assertNotEqual(proxy.wait(timeout=5), 0, env)
        self.assertIn(message, log.read_text(encoding="utf-8", errors="replace"))

    def await_offline_completion(self, offline):
        deadline = time.monotonic() + 5
        while True:
            task = json.loads(self.get(proxy_path=offline)[2])
            if task["state"] != "running" or time.monotonic() >= deadline:
                break
            time.sleep(0.01)
        self.assertEqual(task["state"], "completed")

    def test_origin_headers_stay_off_plain_http_and_unbound_targets(self):
        # The allowlist permits this origin, but the bindings only authorize
        # HTTPS targets. Every fetch here is plain HTTP, so none may carry the
        # configured credentials, while playback and downloads still work.
        headers = {"X-Rpc-Session": "token/a+b", "Cookie": "session=abc"}
        bindings = {
            "https://127.0.0.1": headers,
            f"https://127.0.0.1:{self.origin.server_port}": headers,
        }
        self.start(origin_headers=bindings, scope="account-a")
        self.assertEqual(self.get("0-99", path="/redirect")[2], bytes(range(100)))
        self.assertEqual(self.get("100-199", path="/redirect")[2], bytes(range(100, 200)))
        self.assertEqual(self.get(path="/head.mp4", method="HEAD")[0], 200)
        offline = "/rpc/v1/offline/" + self.source + "/download/movie.mp4"
        self.assertEqual(self.get(method="POST", proxy_path=offline)[0], 202)
        self.await_offline_completion(offline)
        self.assertIn(("GET", SIGNED_PATH, "bytes=0-99"), self.origin.requests)
        self.assertGreaterEqual(len(self.origin.request_headers), 5)
        for received in self.origin.request_headers:
            for name in headers:
                self.assertIsNone(received.get(name))
            self.assertEqual(received.get("Accept-Encoding"), "identity")

    def test_hls_origin_headers_stay_off_plain_http(self):
        headers = {"Cookie": "session=abc"}
        self.start(origin_headers={f"https://127.0.0.1:{self.origin.server_port}": headers},
                   scope="account-a")
        self.origin.redirects["/show/entry.m3u8"] = "/show/index.m3u8"
        self.origin.resources["/show/index.m3u8"] = ("application/vnd.apple.mpegurl", b"""#EXTM3U
#EXT-X-TARGETDURATION:4
#EXT-X-KEY:METHOD=AES-128,URI="key?sig=x%2Fy",IV=0x00000000000000000000000000000001
#EXTINF:4,
clip.ts
#EXT-X-ENDLIST
""")
        self.origin.resources["/show/clip.ts"] = ("video/mp2t", b"segment")
        self.origin.resources["/show/key?sig=x%2Fy"] = ("application/octet-stream", b"0123456789abcdef")
        _, _, playlist = self.get(path="/show/entry.m3u8")
        key = re.findall(r'URI="([^"]+)"', playlist.decode())[0]
        self.assertEqual(self.get(proxy_path=key)[2], b"0123456789abcdef")
        self.assertEqual(self.get(proxy_path=playlist.decode().splitlines()[-2])[2], b"segment")
        paths = [path for _, path, _ in self.origin.requests]
        for expected in ("/show/entry.m3u8", "/show/index.m3u8", "/show/clip.ts", "/show/key?sig=x%2Fy"):
            self.assertIn(expected, paths)
        for received in self.origin.request_headers:
            self.assertIsNone(received.get("Cookie"))

    def test_invalid_origin_headers_fail_startup(self):
        binding = '{"https://127.0.0.1":{"Cookie":"session=abc"}}'
        for env, message in [
            ({"RPC_ORIGIN_HEADERS": '{"http://127.0.0.1":{"Cookie":"x"}}', "RPC_CACHE_SCOPE": "s"},
             "must use https"),
            ({"RPC_ORIGIN_HEADERS": '{"https://127.0.0.1/path":{"Cookie":"x"}}', "RPC_CACHE_SCOPE": "s"},
             "only scheme, host and port"),
            ({"RPC_ORIGIN_HEADERS": '{"https://127.0.0.1":{"Host":"evil"}}', "RPC_CACHE_SCOPE": "s"},
             "managed by the proxy"),
            ({"RPC_ORIGIN_HEADERS": 'not json', "RPC_CACHE_SCOPE": "s"}, "RPC_ORIGIN_HEADERS"),
            ({"RPC_ORIGIN_HEADERS": '{"https://127.0.0.1":{"Cookie":1}}', "RPC_CACHE_SCOPE": "s"},
             "strings"),
            ({"RPC_ORIGIN_HEADERS": binding, "RPC_CACHE_SCOPE": ""}, "RPC_CACHE_SCOPE"),
        ]:
            self.start_error(env, message)

    def test_cache_scope_switch_isolates_namespaces(self):
        self.start(scope="account-a")
        self.assertEqual(self.get("0-99")[2], bytes(range(100)))
        self.stop()
        self.assertTrue((self.cache / "scoped").is_dir())
        # Another account starts fresh in its own namespace and refetches.
        self.start(scope="account-b")
        self.origin.requests.clear()
        self.assertEqual(self.get("0-99")[2], bytes(range(100)))
        self.assertNotEqual(self.origin.requests, [])
        self.stop()
        # Returning to the first scope hits its own cached bytes.
        self.start(scope="account-a")
        self.origin.requests.clear()
        self.assertEqual(self.get("0-99")[2], bytes(range(100)))
        self.assertEqual(self.origin.requests, [])
        self.stop()
        # The root layout stays unscoped: an unscoped instance (or an older
        # loader reading the root) sees none of the scoped data.
        self.start()
        self.origin.requests.clear()
        self.assertEqual(self.get("0-99")[2], bytes(range(100)))
        self.assertNotEqual(self.origin.requests, [])

    def test_legacy_root_cache_stays_invisible_to_scoped_instance(self):
        self.start()
        self.assertEqual(self.get("0-99")[2], bytes(range(100)))
        self.stop()
        (self.cache / ".rpc" / "scope").unlink()
        # A scoped instance neither adopts nor removes the legacy root data.
        self.start(scope="account-a")
        self.origin.requests.clear()
        self.assertEqual(self.get("0-99")[2], bytes(range(100)))
        self.assertNotEqual(self.origin.requests, [])
        self.assertFalse((self.cache / ".rpc" / "scope").exists())
        self.stop()
        # The unscoped root keeps its legacy adoption rule and cached bytes.
        self.start()
        self.origin.requests.clear()
        self.assertEqual(self.get("0-99")[2], bytes(range(100)))
        self.assertEqual(self.origin.requests, [])

    def test_mp4_publishes_after_player_closes_first_range_early(self):
        self.start()
        path = "/movies/seek.mp4"
        published = self.cache / "127.0.0.1" / "movies" / "seek.mp4"
        self.origin.pause_body_range = "bytes=0-199"
        with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)) as conn:
            conn.request("GET", "/rpc/v1/" + self.source + path, headers={"Range": "bytes=0-199"})
            with conn.getresponse() as response:
                self.assertEqual(response.status, 206)
                self.assertEqual(response.read(100), self.origin.data[:100])
        try:
            deadline = time.monotonic() + 2
            while list((self.cache / ".rpc").glob(".rpc-stage-*")) and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertFalse(published.exists())
            self.assertEqual(self.get("100-199", path=path)[2], self.origin.data[100:])
            self.assertTrue(published.is_file())
            self.assertEqual(published.read_bytes(), self.origin.data)
        finally:
            self.origin.release_range.set()

    def leave_before_final_bytes(self, path):
        """Receives the response head of a range whose body the origin sends in full
        and then keeps open, and closes the connection without reading the body."""
        self.origin.unsized = {path}
        self.origin.hold_body_range = "bytes=0-99"
        with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)) as conn:
            conn.request("GET", "/rpc/v1/" + self.source + path, headers={"Range": "bytes=0-99"})
            response = conn.getresponse()
            self.assertEqual(response.status, 206)
            # The proxy has received the whole range and is holding its final bytes.
            deadline = time.monotonic() + 3
            while not self.transfers() and time.monotonic() < deadline:
                time.sleep(0.01)
            time.sleep(0.1)
        self.origin.hold_body_range = None

    def await_no_stage(self, timeout=8):
        deadline = time.monotonic() + timeout
        while list((self.cache / ".rpc").glob(".rpc-stage-*")) and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(list((self.cache / ".rpc").glob(".rpc-stage-*")), [])

    def test_fully_received_range_survives_player_leaving_before_final_bytes(self):
        self.start()
        path = "/movies/leave.mp4"
        self.leave_before_final_bytes(path)
        try:
            # Let the proxy observe the disconnect, then let the origin end its response.
            time.sleep(0.3)
            self.origin.release_range.set()
            self.await_no_stage()
        finally:
            self.origin.release_range.set()
        self.origin.requests.clear()
        status, _, body = self.get("0-99", path=path)
        self.assertEqual((status, body), (206, self.origin.data[:100]))
        self.assertEqual(self.origin.requests, [])

    def test_unended_origin_response_is_not_cached_after_player_leaves(self):
        self.start()
        path = "/movies/stalled.mp4"
        self.leave_before_final_bytes(path)
        try:
            # The origin keeps the response open, so its end cannot be confirmed.
            self.await_no_stage()
        finally:
            self.origin.release_range.set()
        self.origin.requests.clear()
        status, _, body = self.get("0-99", path=path)
        self.assertEqual((status, body), (206, self.origin.data[:100]))
        self.assertEqual([span for _, _, span in self.origin.requests], ["bytes=0-99"])

    def test_mp4_query_collision_preserves_both_files_and_evicts_whole_video(self):
        self.start(capacity=400)
        first = "/films/movie.mp4?token=first"
        second = "/films/movie.mp4?token=second"
        self.origin.resources[second] = ("video/mp4", b"B" * 200)
        directory = self.cache / "127.0.0.1" / "films"
        self.assertEqual(self.get(path=first)[2], self.origin.data)
        self.assertEqual(self.get(path=second)[2], b"B" * 200)
        original = directory / "movie.mp4"
        alternate, = directory.glob("movie~*.mp4")
        self.assertEqual(original.read_bytes(), self.origin.data)
        self.assertEqual(alternate.read_bytes(), b"B" * 200)
        self.stop()
        self.start(capacity=400)
        self.origin.expired = True
        self.assertEqual(self.get("10-19", path=second)[2], b"B" * 10)
        self.origin.expired = False
        self.assertEqual(self.get(path="/films/third.mp4")[2], self.origin.data)
        self.assertFalse(original.exists())
        self.assertEqual(alternate.read_bytes(), b"B" * 200)

    def test_whole_mp4_publishes_at_exact_capacity(self):
        self.start(capacity=len(self.origin.data))
        self.assertEqual(self.get(path="/quota/whole.mp4")[2], self.origin.data)
        published = self.cache / "127.0.0.1" / "quota" / "whole.mp4"
        self.assertEqual(published.read_bytes(), self.origin.data)

    def test_redirected_complete_206_publishes_at_exact_capacity(self):
        data = bytes(range(256)) * 4097  # larger than the 1 MiB interval size
        self.start(capacity=len(data))
        source = "/dispatch/movie.mp4"
        target = "/node/movie.mp4?token=one"
        self.origin.redirects[source] = target
        self.origin.resources[target] = ("video/mp4", data)

        status, _, body = self.get(path=source)
        self.assertEqual((status, body), (200, data))
        self.assertIn(("GET", target, "bytes=0-"), self.origin.requests)
        published = self.cache / "127.0.0.1" / "dispatch" / "movie.mp4"
        self.assertEqual(published.read_bytes(), data)
        self.assertEqual(list((self.cache / ".rpc").glob("*.part")), [])

        self.stop()
        self.start(capacity=len(data))
        self.origin.requests.clear()
        self.origin.expired = True
        self.assertEqual(self.get("10-19", path=source)[2], data[10:20])
        self.assertEqual(self.origin.requests, [])

    def test_offline_redirected_capped_range_retries_as_one_whole_response(self):
        self.start(capacity=len(self.origin.data))
        source = "/dispatch/movie.mp4"
        target = "/node/movie.mp4?token=one"
        self.origin.redirects[source] = target
        self.origin.range_caps[target] = 80
        self.origin.etag = None
        task = self.await_offline_task(source)
        self.assertEqual((task["state"], task["processed_bytes"]),
                         ("completed", len(self.origin.data)))
        self.assertIn(("GET", target, "bytes=0-"), self.origin.requests)
        self.assertIn(("GET", target, None), self.origin.requests)
        published = self.cache / "127.0.0.1" / "dispatch" / "movie.mp4"
        self.assertEqual(published.read_bytes(), self.origin.data)

    def test_offline_after_partial_playback_retries_a_capped_redirected_gap(self):
        self.start(capacity=len(self.origin.data))
        source = "/dispatch/warm.mp4"
        target = "/node/movie.mp4?token=one"
        self.origin.redirects[source] = target
        self.assertEqual(self.get("0-39", path=source)[2], self.origin.data[:40])
        self.origin.range_caps[target] = 80
        self.origin.requests.clear()

        # Explicit ranges with a cached prefix return 206 immediately and abort
        # when the deferred capped gap is encountered, without accepting a short gap.
        with self.assertRaises(http.client.IncompleteRead) as error:
            self.get("0-199", path=source)
        self.assertEqual(error.exception.partial, self.origin.data[:40])
        self.assertEqual(
            [span for method, path, span in self.origin.requests if method == "GET" and path == target],
            ["bytes=40-199"],
        )
        published = self.cache / "127.0.0.1" / "dispatch" / "warm.mp4"
        self.assertFalse(published.exists())
        self.origin.requests.clear()

        # An offline whole-file request can abandon the same gap and fetch a
        # single complete representation before returning any media bytes, even
        # when capacity fits only one full copy alongside the pinned warm range.
        task = self.await_offline_task(source)
        self.assertEqual((task["state"], task["processed_bytes"]),
                         ("completed", len(self.origin.data)))
        self.assertEqual(
            [span for method, path, span in self.origin.requests if method == "GET" and path == target],
            ["bytes=40-199", None],
        )
        self.assertEqual(published.read_bytes(), self.origin.data)
        self.assertEqual(list((self.cache / ".rpc").glob("*.part")), [])

    def test_failed_capped_gap_fallback_preserves_warm_cache(self):
        self.start(capacity=len(self.origin.data))
        source = "/dispatch/warm-fail.mp4"
        target = "/node/movie.mp4?token=one"
        self.origin.redirects[source] = target
        self.assertEqual(self.get("0-39", path=source)[2], self.origin.data[:40])
        self.origin.range_caps[target] = 80
        self.origin.fail_whole_path = target
        self.origin.requests.clear()

        task = self.await_offline_task(source)
        self.assertEqual(task["state"], "failed")
        self.assertEqual(
            [span for method, path, span in self.origin.requests if method == "GET" and path == target],
            ["bytes=40-199", None],
        )
        self.assertFalse((self.cache / "127.0.0.1" / "dispatch" / "warm-fail.mp4").exists())

        # A truncated fallback response that fits within remaining headroom also
        # leaves the cached prefix intact.
        self.origin.fail_whole_path = None
        self.origin.truncate = True
        self.origin.requests.clear()
        task = self.await_offline_task(source)
        self.assertEqual(task["state"], "failed")
        self.assertFalse((self.cache / "127.0.0.1" / "dispatch" / "warm-fail.mp4").exists())

        self.origin.requests.clear()
        self.origin.expired = True
        self.assertEqual(self.get("0-39", path=source)[2], self.origin.data[:40])
        self.assertEqual(self.origin.requests, [])

    def test_short_explicit_range_is_not_published_as_a_whole_file(self):
        self.start()
        source = "/dispatch/movie.mp4"
        target = "/node/movie.mp4?token=one"
        self.origin.redirects[source] = target
        self.origin.range_caps[target] = 80
        self.assertEqual(self.get("0-99", path=source)[0], 502)
        self.assertNotIn(("GET", target, None), self.origin.requests)
        self.assertFalse((self.cache / "127.0.0.1" / "dispatch" / "movie.mp4").exists())

    def test_default_redirect_targets_never_stitch_different_resources_with_same_etag(self):
        self.start()
        source = "/dispatch/isolated.mp4"
        other = bytes(b ^ 0xFF for b in self.origin.data)
        target_a = "/asset/a.mp4?rkey=1"
        target_b = "/asset/b.mp4?rkey=2"
        self.origin.resources[target_a] = ("video/mp4", self.origin.data)
        self.origin.resources[target_b] = ("video/mp4", other)
        self.origin.redirects[source] = target_a
        self.assertEqual(self.get("0-99", path=source)[2], self.origin.data[:100])

        # Without explicit redirect asset rules, distinct redirect targets with
        # identical strong ETag, size, and Content-Type must never stitch.
        self.origin.redirects[source] = target_b
        with self.assertRaises(http.client.IncompleteRead) as error:
            self.get("0-199", path=source)
        self.assertEqual(error.exception.partial, self.origin.data[:100])
        self.assertEqual(self.get("0-199", path=source)[2], other)
        published = self.cache / "127.0.0.1" / "dispatch" / "isolated.mp4"
        self.assertEqual(published.read_bytes(), other)

    def test_explicit_redirect_asset_rules_publish_same_asset_and_isolate_others(self):
        rules = [{
            "entryHosts": ["127.0.0.1"],
            "targetHosts": ["127.0.0.1"],
            "ignoreQuery": ["rkey"],
        }]
        self.start(redirect_asset_rules=rules)
        source = "/dispatch/rotating.mp4"
        targets = iter([
            "/cdn/movie.mp4?rkey=1",
            "/cdn/movie.mp4?rkey=2",
            "/cdn/movie.mp4?rkey=3",
        ])
        self.origin.redirects[source] = lambda: next(targets)

        self.assertEqual(self.get("0-1", path=source)[2], self.origin.data[:2])
        self.assertEqual(self.get("0-99", path=source)[2], self.origin.data[:100])
        self.assertEqual(self.get("100-199", path=source)[2], self.origin.data[100:])

        published = self.cache / "127.0.0.1" / "dispatch" / "rotating.mp4"
        self.assertEqual(published.read_bytes(), self.origin.data)
        self.assertEqual(list((self.cache / ".rpc").glob("*.part")), [])

        self.origin.requests.clear()
        self.origin.expired = True
        self.assertEqual(self.get("0-199", path=source)[2], self.origin.data)
        self.assertEqual(self.origin.requests, [])
        self.origin.expired = False

        # Even with redirect asset rules configured, a different path or
        # non-ignored query parameter with the exact same ETag and length must
        # never stitch bytes across resources.
        other = bytes(b ^ 0xFF for b in self.origin.data)
        source_path = "/dispatch/different-path.mp4"
        self.origin.resources["/cdn/a.mp4?rkey=1"] = ("video/mp4", self.origin.data)
        self.origin.resources["/cdn/b.mp4?rkey=2"] = ("video/mp4", other)
        self.origin.redirects[source_path] = "/cdn/a.mp4?rkey=1"
        self.assertEqual(self.get("0-99", path=source_path)[2], self.origin.data[:100])
        self.origin.redirects[source_path] = "/cdn/b.mp4?rkey=2"
        with self.assertRaises(http.client.IncompleteRead) as error:
            self.get("0-199", path=source_path)
        self.assertEqual(error.exception.partial, self.origin.data[:100])
        self.assertEqual(self.get("0-199", path=source_path)[2], other)
        self.assertEqual((self.cache / "127.0.0.1" / "dispatch" / "different-path.mp4").read_bytes(), other)

        source_query = "/dispatch/different-query.mp4"
        self.origin.resources["/cdn/v.mp4?v=0&rkey=1"] = ("video/mp4", self.origin.data)
        self.origin.resources["/cdn/v.mp4?v=1&rkey=2"] = ("video/mp4", other)
        self.origin.redirects[source_query] = "/cdn/v.mp4?v=0&rkey=1"
        self.assertEqual(self.get("0-99", path=source_query)[2], self.origin.data[:100])
        self.origin.redirects[source_query] = "/cdn/v.mp4?v=1&rkey=2"
        with self.assertRaises(http.client.IncompleteRead) as error:
            self.get("0-199", path=source_query)
        self.assertEqual(error.exception.partial, self.origin.data[:100])
        self.assertEqual(self.get("0-199", path=source_query)[2], other)
        self.assertEqual((self.cache / "127.0.0.1" / "dispatch" / "different-query.mp4").read_bytes(), other)

        # Raw query encoding differences in non-ignored parameters must also stay isolated.
        source_raw_q = "/dispatch/raw-query.mp4"
        self.origin.resources["/cdn/v.mp4?v=a%2Fb&rkey=1"] = ("video/mp4", self.origin.data)
        self.origin.resources["/cdn/v.mp4?v=a/b&rkey=2"] = ("video/mp4", other)
        self.origin.redirects[source_raw_q] = "/cdn/v.mp4?v=a%2Fb&rkey=1"
        self.assertEqual(self.get("0-99", path=source_raw_q)[2], self.origin.data[:100])
        self.origin.redirects[source_raw_q] = "/cdn/v.mp4?v=a/b&rkey=2"
        with self.assertRaises(http.client.IncompleteRead) as error:
            self.get("0-199", path=source_raw_q)
        self.assertEqual(error.exception.partial, self.origin.data[:100])
        self.assertEqual(self.get("0-199", path=source_raw_q)[2], other)
        self.assertEqual((self.cache / "127.0.0.1" / "dispatch" / "raw-query.mp4").read_bytes(), other)

        # Distinct target ports with identical host, path, and strong ETag must not stitch.
        other_origin = http.server.ThreadingHTTPServer(("127.0.0.1", 0), self.origin_handler)
        self.addCleanup(other_origin.server_close)
        threading.Thread(target=other_origin.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        self.addCleanup(other_origin.shutdown)
        other_origin.unsized = set()
        other_origin.resources = {"/cdn/port.mp4?rkey=2": ("video/mp4", other)}
        other_origin.redirects = {}
        other_origin.range_caps = {}
        other_origin.requests = []
        other_origin.request_headers = []
        other_origin.transfers = []
        other_origin.transfer_lock = threading.Lock()
        other_origin.fail_range = None
        other_origin.fail_whole_path = None
        other_origin.data = other
        other_origin.etag = self.origin.etag
        other_origin.expired = other_origin.ignore_range = other_origin.truncate = False
        other_origin.head_unsupported = False
        other_origin.delay = 0
        other_origin.block_range = other_origin.block_path = None
        other_origin.pause_body_range = None
        other_origin.hold_body_range = None
        other_origin.body_pause_seconds = 5
        other_origin.release_range = threading.Event()

        source_port = "/dispatch/different-port.mp4"
        self.origin.resources["/cdn/port.mp4?rkey=1"] = ("video/mp4", self.origin.data)
        self.origin.redirects[source_port] = "/cdn/port.mp4?rkey=1"
        self.assertEqual(self.get("0-99", path=source_port)[2], self.origin.data[:100])
        self.origin.redirects[source_port] = f"http://127.0.0.1:{other_origin.server_port}/cdn/port.mp4?rkey=2"
        with self.assertRaises(http.client.IncompleteRead) as error:
            self.get("0-199", path=source_port)
        self.assertEqual(error.exception.partial, self.origin.data[:100])
        self.assertEqual(self.get("0-199", path=source_port)[2], other)
        self.assertEqual((self.cache / "127.0.0.1" / "dispatch" / "different-port.mp4").read_bytes(), other)

        # Changing the rule contents across restart must not reuse persisted ranges
        # recorded under the old rule at the same array index.
        source_rule_change = "/dispatch/rule-change.mp4"
        self.origin.resources["/cdn/rule.mp4?rkey=1"] = ("video/mp4", self.origin.data)
        self.origin.redirects[source_rule_change] = "/cdn/rule.mp4?rkey=1"
        self.assertEqual(self.get("0-99", path=source_rule_change)[2], self.origin.data[:100])
        self.stop()
        updated_rules = [{
            "entryHosts": ["127.0.0.1"],
            "targetHosts": ["127.0.0.1"],
            "ignoreQuery": ["rkey", "extra"],
        }]
        self.start(redirect_asset_rules=updated_rules)
        self.origin.resources["/cdn/rule.mp4?rkey=2"] = ("video/mp4", other)
        self.origin.redirects[source_rule_change] = "/cdn/rule.mp4?rkey=2"
        with self.assertRaises(http.client.IncompleteRead) as error:
            self.get("0-199", path=source_rule_change)
        self.assertEqual(error.exception.partial, self.origin.data[:100])
        self.assertEqual(self.get("0-199", path=source_rule_change)[2], other)
        self.assertEqual((self.cache / "127.0.0.1" / "dispatch" / "rule-change.mp4").read_bytes(), other)

        # Without a strong ETag, even matching rules must not stitch across ranges.
        source_no_etag = "/dispatch/no-etag.mp4"
        self.origin.etag = None
        self.origin.redirects[source_no_etag] = "/cdn/movie.mp4?rkey=1"
        self.assertEqual(self.get("0-99", path=source_no_etag)[2], self.origin.data[:100])
        self.origin.redirects[source_no_etag] = "/cdn/movie.mp4?rkey=2"
        self.assertEqual(self.get("100-199", path=source_no_etag)[2], self.origin.data[100:])
        self.assertFalse((self.cache / "127.0.0.1" / "dispatch" / "no-etag.mp4").exists())

    def test_fragmented_mp4_publishes_at_exact_publication_capacity(self):
        self.start(capacity=2 * len(self.origin.data))
        path = "/quota/exact.mp4"
        self.assertEqual(self.get("0-99", path=path)[2], self.origin.data[:100])
        self.assertEqual(self.get("100-199", path=path)[2], self.origin.data[100:])
        published = self.cache / "127.0.0.1" / "quota" / "exact.mp4"
        self.assertEqual(published.read_bytes(), self.origin.data)
        self.assertEqual(list((self.cache / ".rpc").glob("*.part")), [])

    def test_fragmented_mp4_preserves_ranges_without_publication_headroom(self):
        self.start(capacity=2 * len(self.origin.data) - 1)
        path = "/quota/fragmented.mp4"
        self.assertEqual(self.get("0-99", path=path)[2], self.origin.data[:100])
        self.assertEqual(self.get("100-199", path=path)[2], self.origin.data[100:])
        self.assertFalse((self.cache / "127.0.0.1" / "quota" / "fragmented.mp4").exists())
        self.origin.expired = True
        self.assertEqual(self.get(path=path)[2], self.origin.data)

    def test_offline_queue_is_bounded_and_cancelled_work_never_fetches(self):
        self.start(parallelism=1, queue_capacity=1)
        self.origin.block_path = "/active.mp4"

        def task_request(source, method="GET"):
            status, _, body = self.get(method=method, proxy_path="/rpc/v1/offline/" + self.source + source)
            return status, json.loads(body)

        def await_state(source, state):
            deadline = time.monotonic() + 3
            while True:
                _, progress = task_request(source)
                if progress["state"] == state:
                    return
                self.assertLess(time.monotonic(), deadline, progress)
                time.sleep(0.01)

        self.assertFalse(task_request("/active.mp4", "POST")[1]["queued"])
        self.assertTrue(task_request("/cancelled.mp4", "POST")[1]["queued"])
        self.assertTrue(task_request("/cancelled.mp4", "POST")[1]["queued"])
        status, progress = task_request("/next.mp4", "POST")
        self.assertEqual((status, progress["error_code"]), (429, "queue_full"))
        task_request("/cancelled.mp4", "DELETE")
        await_state("/cancelled.mp4", "cancelled")
        self.assertTrue(task_request("/next.mp4", "POST")[1]["queued"])
        self.assertEqual(self.get(path="/playing.mp4")[2], self.origin.data)
        untouched = {"/cancelled.mp4", "/next.mp4"}
        self.assertFalse(any(path in untouched for _, path, _ in self.origin.requests))
        self.origin.release_range.set()
        await_state("/active.mp4", "completed")
        await_state("/next.mp4", "completed")
        self.assertFalse(any(path == "/cancelled.mp4" for _, path, _ in self.origin.requests))

    def test_offline_task_publishes_mp4_and_reports_completion(self):
        self.start()
        path = "/rpc/v1/offline/" + self.source + "/download/movie.mp4"
        status, _, body = self.get(method="POST", proxy_path=path)
        self.assertEqual(status, 202)
        self.assertEqual(json.loads(body)["state"], "running")
        deadline = time.monotonic() + 5
        while True:
            status, _, body = self.get(proxy_path=path)
            self.assertEqual(status, 200)
            task = json.loads(body)
            if task["state"] != "running" or time.monotonic() >= deadline:
                break
            time.sleep(0.01)
        self.assertEqual(task["state"], "completed")
        self.assertEqual(task["processed_bytes"], len(self.origin.data))
        published = self.cache / "127.0.0.1" / "download" / "movie.mp4"
        self.assertEqual(published.read_bytes(), self.origin.data)

    def test_offline_hls_without_suffix_handles_unsupported_head(self):
        self.start(capacity=8192)
        self.origin.head_unsupported = True
        self.origin.resources["/stream"] = (
            "application/vnd.apple.mpegurl",
            b"#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4,\nclip.ts\n#EXT-X-ENDLIST\n",
        )
        self.origin.resources["/clip.ts"] = ("video/mp2t", b"segment")
        self.assertEqual(self.get(path="/stream")[0], 200)
        self.assertEqual(self.await_offline_task("/stream")["state"], "completed")
        self.origin.expired = True
        status, _, playlist = self.get(path="/stream")
        self.assertEqual(status, 200)
        segment = next(line for line in playlist.decode().splitlines() if line.startswith("/"))
        self.assertEqual(self.get(proxy_path=segment)[2], b"segment")

    def test_offline_rejects_invalid_requests_with_bad_request(self):
        self.start()
        status, _, _ = self.get(
            method="POST", proxy_path="/rpc/v1/offline/https://example.com/video.mp4"
        )
        self.assertEqual(status, 400)
        path = "/rpc/v1/offline/" + self.source + "/video.mp4"
        for bandwidth in ("0", "invalid"):
            with self.subTest(bandwidth=bandwidth):
                with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)) as conn:
                    conn.request("POST", path, headers={"X-RPC-Bandwidth": bandwidth})
                    response = conn.getresponse()
                    self.assertEqual(response.status, 400)
                    response.read()
    def test_offline_download_completes_while_same_url_is_playing(self):
        self.start(capacity=64 * 1024 * 1024)
        self.origin.data = b"P" * (16 * 1024 * 1024)
        source = "/concurrent/movie.mp4"
        started = threading.Event()
        release = threading.Event()
        errors = []

        def player():
            try:
                with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)) as conn:
                    conn.request("GET", "/rpc/v1/" + self.source + source)
                    with conn.getresponse() as response:
                        self.assertEqual(response.status, 200)
                        response.read(1)
                        started.set()
                        release.wait(30)
                        self.assertEqual(len(response.read()), len(self.origin.data) - 1)
            except Exception as error:
                errors.append(error)
                started.set()

        thread = threading.Thread(target=player)
        thread.start()
        try:
            self.assertTrue(started.wait(5))
            self.assertEqual(self.await_offline_task(source, timeout=20)["state"], "completed")
        finally:
            release.set()
            thread.join(10)
        self.assertEqual(errors, [])
        published = self.cache / "127.0.0.1" / "concurrent" / "movie.mp4"
        self.assertEqual(published.read_bytes(), self.origin.data)

    def test_offline_download_caches_octet_stream_media(self):
        self.start()
        self.origin.ignore_range = True
        self.origin.resources["/media/clip.mkv"] = ("application/octet-stream", self.origin.data)
        self.assertEqual(self.await_offline_task("/media/clip.mkv")["state"], "completed")
        published = self.cache / "127.0.0.1" / "media" / "clip.mkv"
        self.assertEqual(published.read_bytes(), self.origin.data)

    def test_offline_waits_for_concurrent_whole_playback_at_single_file_capacity(self):
        data = b"W" * (16 * 1024 * 1024)
        self.start(capacity=len(data))
        self.origin.ignore_range = True
        self.origin.data = data
        source = "/whole-capacity/movie.mp4"
        started = threading.Event()
        release = threading.Event()
        errors = []

        def player():
            try:
                with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)) as conn:
                    conn.request("GET", "/rpc/v1/" + self.source + source)
                    with conn.getresponse() as response:
                        self.assertEqual(response.status, 200)
                        response.read(1)
                        started.set()
                        release.wait(30)
                        self.assertEqual(len(response.read()), len(data) - 1)
            except Exception as error:
                errors.append(error)
                started.set()

        thread = threading.Thread(target=player)
        thread.start()
        path = "/rpc/v1/offline/" + self.source + source
        try:
            self.assertTrue(started.wait(5))
            self.assertEqual(self.get(method="POST", proxy_path=path)[0], 202)
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                task = json.loads(self.get(proxy_path=path)[2])
                self.assertEqual(task["state"], "running")
                time.sleep(0.05)
        finally:
            release.set()
            thread.join(30)
        self.assertEqual(errors, [])
        deadline = time.monotonic() + 20
        while True:
            task = json.loads(self.get(proxy_path=path)[2])
            if task["state"] != "running":
                break
            self.assertLess(time.monotonic(), deadline, task)
            time.sleep(0.05)
        self.assertEqual(task["state"], "completed")
        published = self.cache / "127.0.0.1" / "whole-capacity" / "movie.mp4"
        self.assertEqual(published.read_bytes(), data)

    def test_stale_whole_playback_does_not_overwrite_newer_offline_version(self):
        self.start(capacity=64 * 1024 * 1024)
        self.origin.ignore_range = True
        old = b"A" * (16 * 1024 * 1024)
        new = b"B" * (16 * 1024 * 1024)
        self.origin.data = old
        source = "/whole-version/movie.mp4"
        started = threading.Event()
        release = threading.Event()
        errors = []

        def player():
            try:
                with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)) as conn:
                    conn.request("GET", "/rpc/v1/" + self.source + source)
                    with conn.getresponse() as response:
                        self.assertEqual(response.status, 200)
                        response.read(1)
                        started.set()
                        release.wait(30)
                        self.assertEqual(response.read(), old[1:])
            except Exception as error:
                errors.append(error)
                started.set()

        thread = threading.Thread(target=player)
        thread.start()
        try:
            self.assertTrue(started.wait(5))
            self.origin.data = new
            self.origin.etag = '"two"'
            self.assertEqual(self.await_offline_task(source, timeout=20)["state"], "completed")
        finally:
            release.set()
            thread.join(30)
        self.assertEqual(errors, [])
        published = self.cache / "127.0.0.1" / "whole-version" / "movie.mp4"
        self.assertEqual(published.read_bytes(), new)

    def test_offline_takes_over_after_player_disconnects_mid_whole_playback(self):
        data = b"T" * (16 * 1024 * 1024)
        self.start(capacity=len(data))
        self.origin.ignore_range = True
        self.origin.data = data
        source = "/takeover/movie.mp4"
        started = threading.Event()
        release = threading.Event()
        errors = []

        def player():
            try:
                with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)) as conn:
                    conn.request("GET", "/rpc/v1/" + self.source + source)
                    with conn.getresponse() as response:
                        self.assertEqual(response.status, 200)
                        response.read(1)
                        started.set()
                        release.wait(30)
                        # Disconnect abruptly; the staged whole write is abandoned.
            except Exception as error:
                errors.append(error)
                started.set()

        thread = threading.Thread(target=player)
        thread.start()
        path = "/rpc/v1/offline/" + self.source + source
        try:
            self.assertTrue(started.wait(5))
            self.assertEqual(self.get(method="POST", proxy_path=path)[0], 202)
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                task = json.loads(self.get(proxy_path=path)[2])
                self.assertEqual(task["state"], "running")
                time.sleep(0.05)
        finally:
            release.set()
            thread.join(30)
        self.assertEqual(errors, [])
        deadline = time.monotonic() + 20
        while True:
            task = json.loads(self.get(proxy_path=path)[2])
            if task["state"] != "running":
                break
            self.assertLess(time.monotonic(), deadline, task)
            time.sleep(0.05)
        self.assertEqual(task["state"], "completed")
        published = self.cache / "127.0.0.1" / "takeover" / "movie.mp4"
        self.assertEqual(published.read_bytes(), data)

    def test_new_etag_reclaims_capacity_held_by_stale_whole_writer(self):
        old = b"A" * (16 * 1024 * 1024)
        new = b"B" * (16 * 1024 * 1024)
        self.start(capacity=len(old))
        self.origin.ignore_range = True
        self.origin.data = old
        source = "/stale-capacity/movie.mp4"
        started = threading.Event()
        release = threading.Event()
        errors = []

        def player():
            try:
                with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)) as conn:
                    conn.request("GET", "/rpc/v1/" + self.source + source)
                    with conn.getresponse() as response:
                        self.assertEqual(response.status, 200)
                        response.read(1)
                        started.set()
                        release.wait(30)
                        self.assertEqual(len(response.read()), len(old) - 1)
            except Exception as error:
                errors.append(error)
                started.set()

        thread = threading.Thread(target=player)
        thread.start()
        try:
            self.assertTrue(started.wait(5))
            self.origin.data = new
            self.origin.etag = '"two"'
            self.assertEqual(self.await_offline_task(source, timeout=20)["state"], "completed")
        finally:
            release.set()
            thread.join(30)
        self.assertEqual(errors, [])
        published = self.cache / "127.0.0.1" / "stale-capacity" / "movie.mp4"
        self.assertEqual(published.read_bytes(), new)

    def test_offline_reports_capacity_write_and_publication_failures(self):
        self.start(capacity=400)

        self.origin.resources["/oversized.mp4"] = ("video/mp4", b"x" * 401)
        self.assertEqual(self.await_offline_task("/oversized.mp4")["state"], "insufficient_capacity")

        self.stop()
        self.cache = Path(self.root) / "write-failure-cache"
        self.start(capacity=400)
        store = self.cache / ".rpc"
        (store / "scope").unlink()
        store.rmdir()
        store.write_text("blocks staging", encoding="utf-8")
        try:
            task = self.await_offline_task("/write.mp4")
            self.assertEqual((task["state"], task["error_code"]), ("failed", "cache_write_failed"))
        finally:
            store.unlink()
            store.mkdir()
        self.assertEqual(self.await_offline_task("/write.mp4")["state"], "completed")

        self.stop()
        self.cache = Path(self.root) / "fragmented-cache"
        self.start(capacity=400)
        self.assertEqual(self.get("0-99", path="/blocked/movie.mp4")[2], self.origin.data[:100])
        folder = self.cache / "127.0.0.1" / "blocked"
        folder.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256((self.source + "/blocked/movie.mp4").encode()).hexdigest()[:12]
        blocker = folder / "movie.mp4"
        alternate = folder / f"movie~{digest}.mp4"
        for path in (blocker, alternate):
            path.write_text("blocks publishing", encoding="utf-8")
        task = self.await_offline_task("/blocked/movie.mp4")
        self.assertEqual((task["state"], task["error_code"]), ("failed", "publish_failed"))
        self.assertEqual(self.get(path="/blocked/movie.mp4")[2], self.origin.data)
        blocker.unlink()
        alternate.unlink()
        previous = len(self.origin.requests)
        self.assertEqual(self.await_offline_task("/blocked/movie.mp4")["state"], "completed")
        self.assertEqual(len(self.origin.requests), previous)

    @unittest.skipUnless(os.environ.get("RPC_TEST_DISK_FULL_ROOT"), "requires a small disposable test volume")
    def test_offline_reports_real_disk_full_and_retries(self):
        import errno

        volume = Path(os.environ["RPC_TEST_DISK_FULL_ROOT"]).resolve()
        self.assertTrue(volume.is_mount(), "use a dedicated mounted test volume")
        total = shutil.disk_usage(volume).total
        self.assertLessEqual(total, 48 * 1024 * 1024, "refusing to fill a large volume")
        folder = self.enterContext(tempfile.TemporaryDirectory(dir=volume))
        self.cache = Path(folder) / "cache"
        self.start(capacity=16 * 1024 * 1024)
        self.addCleanup(self.stop)
        source = "/disk-full.mp4"
        data = b"x" * (4 * 1024 * 1024)
        self.origin.resources[source] = ("video/mp4", data)

        filler = Path(folder) / "filler"
        try:
            with filler.open("wb", buffering=0) as stream:
                with self.assertRaises(OSError) as error:
                    block = bytes(64 * 1024)
                    while True:
                        stream.write(block)
                self.assertEqual(error.exception.errno, errno.ENOSPC)
                stream.truncate(max(0, stream.tell() - 256 * 1024))
            result = self.await_offline_task(source)
            self.assertEqual((result["state"], result["error_code"]), ("failed", "disk_full"))
            self.assertEqual(self.get(path=source)[2], data)
        finally:
            filler.unlink(missing_ok=True)
        self.assertEqual(self.await_offline_task(source)["state"], "completed")
        self.assertEqual((self.cache / "127.0.0.1" / "disk-full.mp4").read_bytes(), data)
        self.stop()

    def test_offline_reports_disallowed_origin_address(self):
        self.start(private=False)
        task = self.await_offline_task("/blocked-address.mp4")
        self.assertEqual((task["state"], task["error_code"]), ("failed", "origin_address_denied"))
        self.assertEqual(self.origin.requests, [])

    def test_offline_truncated_body_reports_failure_and_can_retry(self):
        self.start()
        source = "/offline-truncated.mp4"
        self.origin.truncate = True
        self.assertEqual(self.await_offline_task(source)["error_code"], "origin_body_failed")
        self.assertFalse((self.cache / "127.0.0.1" / "offline-truncated.mp4").exists())
        self.origin.truncate = False
        self.assertEqual(self.await_offline_task(source)["state"], "completed")

    @unittest.skipUnless(os.environ.get("RPC_TEST_FULL") == "1", "network timeout is checked in full verification")
    def test_offline_stalled_body_reports_origin_timeout(self):
        self.start()
        source = "/offline-timeout.mp4"
        self.origin.pause_body_range = "bytes=0-"
        self.origin.body_pause_seconds = 40
        try:
            result = self.await_offline_task(source, timeout=35)
            self.assertEqual((result["state"], result["error_code"]), ("failed", "origin_timeout"))
        finally:
            self.origin.release_range.set()
        self.assertFalse((self.cache / "127.0.0.1" / "offline-timeout.mp4").exists())
        self.assertEqual(self.await_offline_task(source)["state"], "completed")

    def await_offline_task(self, source, timeout=5):
        path = "/rpc/v1/offline/" + self.source + source
        self.assertEqual(self.get(method="POST", proxy_path=path)[0], 202)
        deadline = time.monotonic() + timeout
        while True:
            status, _, body = self.get(proxy_path=path)
            self.assertEqual(status, 200)
            task = json.loads(body)
            if task["state"] != "running":
                return task
            self.assertLess(time.monotonic(), deadline, task)
            time.sleep(0.05)

    def test_failed_offline_download_can_retry_and_publish(self):
        self.start()
        source = "/retry/movie.mp4"
        path = "/rpc/v1/offline/" + self.source + source
        published = self.cache / "127.0.0.1" / "retry" / "movie.mp4"
        self.assertEqual(self.get("0-99", path=source)[2], self.origin.data[:100])
        self.origin.fail_range = "bytes=100-199"

        def run_download():
            self.assertEqual(self.get(method="POST", proxy_path=path)[0], 202)
            deadline = time.monotonic() + 5
            while True:
                status, _, body = self.get(proxy_path=path)
                self.assertEqual(status, 200)
                task = json.loads(body)
                if task["state"] != "running":
                    return task
                self.assertLess(time.monotonic(), deadline, task)
                time.sleep(0.01)

        failure = run_download()
        self.assertEqual((failure["state"], failure["error_code"]), ("failed", "origin_response"))
        self.assertFalse(published.exists())
        self.origin.fail_range = None
        self.assertEqual(run_download()["state"], "completed")
        self.assertEqual(published.read_bytes(), self.origin.data)
        self.assertEqual([span for method, _, span in self.origin.requests if method == "GET"],
                         ["bytes=0-99", "bytes=100-199", "bytes=100-199"])

    def test_offline_task_adds_requested_hls_variant_to_existing_master(self):
        self.start(capacity=8192)
        self.origin.resources["/master.m3u8"] = ("application/vnd.apple.mpegurl", b"""#EXTM3U
#EXT-X-STREAM-INF:BANDWIDTH=100
low.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=500
high.m3u8
""")
        for variant in ("low", "high"):
            self.origin.resources[f"/{variant}.m3u8"] = (
                "application/vnd.apple.mpegurl",
                f"#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4,\n{variant}.ts\n#EXT-X-ENDLIST\n".encode(),
            )
            self.origin.resources[f"/{variant}.ts"] = ("video/mp2t", variant.encode())
        path = "/rpc/v1/offline/" + self.source + "/master.m3u8"
        published = self.cache / "127.0.0.1" / "master.m3u8"
        for bandwidth, expected in [(None, ["low.m3u8"]), (500, ["low.m3u8", "high.m3u8"])]:
            with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)) as conn:
                headers = {"X-RPC-Bandwidth": str(bandwidth)} if bandwidth else {}
                conn.request("POST", path, headers=headers)
                response = conn.getresponse()
                self.assertEqual(response.status, 202)
                response.read()
            deadline = time.monotonic() + 5
            while True:
                _, _, body = self.get(proxy_path=path)
                progress = json.loads(body)
                if progress["state"] != "running" or time.monotonic() >= deadline:
                    break
                time.sleep(0.01)
            self.assertEqual(progress["state"], "completed")
            self.assertEqual([line for line in published.read_text().splitlines()
                              if line and not line.startswith("#")], expected)

    def test_offline_cancel_preserves_previously_cached_range(self):
        self.start()
        source = "/cancel/movie.mp4"
        path = "/rpc/v1/offline/" + self.source + source
        self.assertEqual(self.get("0-99", path=source)[2], self.origin.data[:100])
        self.origin.block_range = "bytes=100-199"
        try:
            self.assertEqual(self.get(method="POST", proxy_path=path)[0], 202)
            deadline = time.monotonic() + 5
            while not any(request[2] == "bytes=100-199" for request in self.origin.requests):
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
            self.assertEqual(self.get(method="POST", proxy_path=path)[0], 202)
            self.assertEqual(self.get(method="DELETE", proxy_path=path)[0], 200)
            while json.loads(self.get(proxy_path=path)[2])["state"] != "cancelled":
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
        finally:
            self.origin.release_range.set()
        self.origin.expired = True
        self.assertEqual(self.get("0-99", path=source)[2], self.origin.data[:100])
        self.assertFalse((self.cache / "127.0.0.1" / "cancel" / "movie.mp4").exists())

    def test_hls_rewrites_redirected_playlist_using_final_url(self):
        self.start()
        self.origin.redirects["/stream"] = "/media/entry"
        self.origin.resources["/media/entry"] = (
            "application/vnd.apple.mpegurl",
            b"#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4,\nclip.ts?sig=a%2Fb&z=2\n#EXT-X-ENDLIST\n",
        )
        self.origin.resources["/media/clip.ts?sig=a%2Fb&z=2"] = ("video/mp2t", b"segment")
        status, headers, body = self.get(path="/stream")
        self.assertEqual((status, headers["Content-Type"]), (200, "application/vnd.apple.mpegurl"))
        segment = body.decode().splitlines()[3]
        self.assertTrue(segment.startswith("/"))
        self.assertEqual(self.get(proxy_path=segment)[2], b"segment")

    def test_hls_publishes_local_playlist_and_plays_after_restart(self):
        self.start()
        self.origin.resources["/show/index.m3u8"] = (
            "application/vnd.apple.mpegurl",
            b"#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4,\nclip.ts\n#EXT-X-ENDLIST\n",
        )
        self.origin.resources["/show/clip.ts"] = ("video/mp2t", b"segment")
        published = self.cache / "127.0.0.1" / "show" / "index.m3u8"
        _, _, playlist = self.get(path="/show/index.m3u8")
        self.assertFalse(published.exists())
        self.assertEqual(self.get(proxy_path=playlist.decode().splitlines()[3])[2], b"segment")
        deadline = time.monotonic() + 3
        while not published.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(published.is_file())
        self.assertEqual((published.parent / "clip.ts").read_bytes(), b"segment")
        self.assertIn("\nclip.ts\n", published.read_text())
        self.stop()
        self.origin.expired = True
        self.origin.requests.clear()
        self.start()
        status, _, playlist = self.get(path="/show/index.m3u8")
        self.assertEqual(status, 200)
        self.assertEqual(self.get(proxy_path=playlist.decode().splitlines()[3])[2], b"segment")
        self.assertEqual(self.origin.requests, [])

    def test_hls_master_routes_variants_audio_and_subtitles_through_proxy(self):
        self.start()
        self.origin.resources["/master.m3u8"] = ("text/plain", b"""#EXTM3U
#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio",NAME="English, stereo",URI="audio"
#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID="subs",NAME="English",URI="subs"
#EXT-X-STREAM-INF:BANDWIDTH=100000,AUDIO="audio",SUBTITLES="subs"
low
#EXT-X-STREAM-INF:BANDWIDTH=500000,AUDIO="audio",SUBTITLES="subs"
high
""")
        for rendition in ("audio", "subs", "low", "high"):
            self.origin.resources[f"/{rendition}"] = (
                "text/plain",
                f"#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4,\n{rendition}.bin\n#EXT-X-ENDLIST\n".encode(),
            )
        status, _, body = self.get(path="/master.m3u8")
        self.assertEqual(status, 200)
        lines = body.decode().splitlines()
        self.assertIn('NAME="English, stereo"', lines[1])
        urls = re.findall(r'URI="([^"]+)"', body.decode()) + [lines[4], lines[6]]
        for url, rendition in zip(urls, ("audio", "subs", "low", "high"), strict=True):
            status, _, playlist = self.get(proxy_path=url)
            self.assertEqual(status, 200)
            self.assertIn(f"/{rendition}.bin".encode(), playlist)

    def test_hls_publishes_only_referenced_bytes_of_incomplete_resource(self):
        self.start()
        self.origin.resources["/show/range.m3u8"] = ("application/vnd.apple.mpegurl", b"""#EXTM3U
#EXT-X-VERSION:4
#EXT-X-TARGETDURATION:4
#EXTINF:4,
#EXT-X-BYTERANGE:4@2
shared.ts
#EXT-X-ENDLIST
""")
        self.origin.resources["/show/shared.ts"] = ("video/mp2t", b"12abcd78")
        _, _, playlist = self.get(path="/show/range.m3u8")
        self.assertEqual(self.get("2-5", proxy_path=playlist.decode().splitlines()[-2])[2], b"abcd")
        published = self.cache / "127.0.0.1" / "show" / "range.m3u8"
        deadline = time.monotonic() + 3
        while not published.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(published.is_file())
        self.assertFalse((published.parent / "shared.ts").exists())
        segment = published.read_text().splitlines()[-2]
        self.assertEqual((published.parent / segment).read_bytes(), b"abcd")
        self.origin.expired = True
        _, _, offline = self.get(path="/show/range.m3u8")
        self.assertEqual(self.get("2-5", proxy_path=offline.decode().splitlines()[-2])[2], b"abcd")

    def test_clear_hls_releases_exclusive_segments_and_preserves_shared_segments(self):
        self.start(capacity=4096)
        directory = self.cache / "127.0.0.1"
        for name in ("one", "two"):
            self.origin.resources[f"/{name}.m3u8"] = (
                "application/vnd.apple.mpegurl",
                f"#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4,\nshared.ts\n"
                f"#EXTINF:4,\n{name}.ts\n#EXT-X-ENDLIST\n".encode(),
            )
            _, _, playlist = self.get(path=f"/{name}.m3u8")
            for line in playlist.decode().splitlines():
                if line.startswith("/"):
                    self.assertEqual(self.get(proxy_path=line)[0], 200)
            self.assertTrue((directory / f"{name}.m3u8").is_file())
        self.stop()
        subprocess.run([BINARY, "clear", self.source + "/one.m3u8"], check=True,
                       env={**os.environ, "RPC_CACHE_DIR": str(self.cache)})
        self.assertFalse((directory / "one.m3u8").exists())
        self.assertFalse((directory / "one.ts").exists())
        self.assertTrue((directory / "two.m3u8").is_file())
        self.assertTrue((directory / "shared.ts").is_file())

    def test_hls_fmp4_ranges_and_aes_key_use_their_own_cache_policies(self):
        self.start()
        self.origin.resources["/movie.m3u8"] = ("text/plain", b"""#EXTM3U
#EXT-X-VERSION:7
#EXT-X-TARGETDURATION:4
#EXT-X-MAP:URI="shared.mp4",BYTERANGE="4@0"
#EXT-X-KEY:METHOD=AES-128,URI="key?sig=x%2Fy",IV=0x00000000000000000000000000000001
#EXTINF:4,
#EXT-X-BYTERANGE:6@4
shared.mp4
#EXT-X-ENDLIST
""")
        self.origin.resources["/shared.mp4"] = ("video/mp4", b"initabcdef")
        self.origin.resources["/key?sig=x%2Fy"] = ("application/octet-stream", b"0123456789abcdef")

        def play():
            status, _, body = self.get(path="/movie.m3u8")
            self.assertEqual(status, 200)
            init, key = re.findall(r'URI="([^"]+)"', body.decode())
            segment = body.decode().splitlines()[-2]
            self.assertEqual(init, segment)
            self.assertEqual(self.get("0-3", proxy_path=init)[2], b"init")
            self.assertEqual(self.get("4-9", proxy_path=segment)[2], b"abcdef")
            return self.get(proxy_path=key)[2]

        self.assertEqual(play(), b"0123456789abcdef")
        self.stop()
        self.start()
        self.origin.resources["/key?sig=x%2Fy"] = ("application/octet-stream", b"fedcba9876543210")
        self.origin.requests.clear()
        self.assertEqual(play(), b"fedcba9876543210")
        self.assertEqual(self.origin.requests, [
            ("GET", "/movie.m3u8", None), ("GET", "/key?sig=x%2Fy", None),
        ])

    def test_hls_whole_segments_are_reused_when_origin_ignores_ranges(self):
        self.start()
        self.origin.ignore_range = True
        self.origin.unsized.add("/unsized.ts")
        self.origin.resources["/movie.m3u8"] = ("text/plain", b"""#EXTM3U
#EXT-X-TARGETDURATION:4
#EXTINF:4,
clip.ts
#EXTINF:4,
unsized.ts
#EXT-X-ENDLIST
""")
        self.origin.resources["/clip.ts"] = ("video/mp2t", b"known-length")
        self.origin.resources["/unsized.ts"] = ("video/mp2t", b"unknown-length")
        _, _, playlist = self.get(path="/movie.m3u8")
        sized, unsized = (line for line in playlist.decode().splitlines() if line.startswith("/"))
        self.assertEqual(self.get(proxy_path=sized)[2], b"known-length")
        self.assertEqual(self.get(proxy_path=unsized)[2], b"unknown-length")
        self.stop()
        self.start()
        self.origin.expired = True
        self.assertEqual(self.get(proxy_path=sized)[2], b"known-length")
        self.assertEqual(self.get(proxy_path=unsized)[2], b"unknown-length")

    def test_hls_truncated_whole_segment_is_not_reused(self):
        self.start()
        self.origin.ignore_range = True
        self.origin.resources["/movie.m3u8"] = (
            "text/plain",
            b"#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4,\nclip.ts\n#EXT-X-ENDLIST\n",
        )
        self.origin.resources["/clip.ts"] = ("video/mp2t", b"old-segment")
        _, _, playlist = self.get(path="/movie.m3u8")
        segment = playlist.decode().splitlines()[-2]
        self.origin.truncate = True
        with self.assertRaises(http.client.IncompleteRead):
            self.get(proxy_path=segment)
        self.stop()
        self.start()
        self.origin.truncate = False
        self.origin.resources["/clip.ts"] = ("video/mp2t", b"new-segment")
        self.assertEqual(self.get(proxy_path=segment)[2], b"new-segment")

    def test_hls_rejects_live_drm_and_disallowed_resource_urls(self):
        self.start()
        for name, tags, reference, end in (
            ("live", b"", b"clip.ts", b""),
            ("drm", b'#EXT-X-KEY:METHOD=SAMPLE-AES,URI="key"\n', b"clip.ts", b"#EXT-X-ENDLIST\n"),
            ("host", b"", b"https://localhost/clip.ts", b"#EXT-X-ENDLIST\n"),
            ("scheme", b"", b"file:///clip.ts", b"#EXT-X-ENDLIST\n"),
        ):
            with self.subTest(name=name):
                path = f"/{name}.m3u8"
                self.origin.resources[path] = (
                    "application/vnd.apple.mpegurl",
                    b"#EXTM3U\n#EXT-X-TARGETDURATION:4\n" + tags + b"#EXTINF:4,\n" + reference + b"\n" + end,
                )
                self.assertEqual(self.get(path=path)[0], 502)

    @unittest.skipUnless(FFMPEG, "requires FFmpeg")
    def test_ffmpeg_decodes_and_seeks_hls_ts_and_fmp4(self):
        self.start(capacity=8 * 1024 * 1024)
        for segment_type in ("mpegts", "fmp4"):
            with self.subTest(segment_type=segment_type):
                directory = Path(self.root) / segment_type
                directory.mkdir()
                subprocess.run([
                    FFMPEG, "-v", "error", "-f", "lavfi", "-i",
                    "testsrc2=size=160x90:rate=10", "-t", "6", "-c:v", "libx264",
                    "-g", "10", "-sc_threshold", "0", "-hls_time", "1",
                    "-hls_playlist_type", "vod", "-hls_segment_type", segment_type,
                    str(directory / "movie.m3u8"),
                ], check=True, timeout=20)
                for asset in directory.iterdir():
                    self.origin.resources[f"/{segment_type}/{asset.name}"] = (
                        "application/vnd.apple.mpegurl" if asset.suffix == ".m3u8"
                        else "video/mp2t" if asset.suffix == ".ts" else "video/mp4",
                        asset.read_bytes(),
                    )
                def decode(address, input_seek=True):
                    seek = ["-ss", "4"]
                    source_args = ["-i", str(address)]
                    args = seek + source_args if input_seek else source_args + seek
                    result = subprocess.run([
                        FFMPEG, "-v", "error", *args, "-frames:v", "4",
                        "-f", "framehash", "-",
                    ], check=True, timeout=20, capture_output=True)
                    return re.findall(rb"(?m)^0,.*", result.stdout)

                fixture = directory / "movie.m3u8"
                expected = decode(fixture)
                input_seek = True
                if segment_type == "fmp4" and not expected:
                    # FFmpeg 5.1 can fail to seek even in its own local fMP4 HLS output.
                    # Select the decode mode with the original files before using the proxy.
                    input_seek = False
                    expected = decode(fixture, input_seek)
                self.assertEqual(len(expected), 4)
                url = f"http://127.0.0.1:{self.port}/rpc/v1/{self.source}/{segment_type}/movie.m3u8"
                decoded = decode(url, input_seek)
                self.assertEqual(decoded, expected)
                self.assertTrue(any(item[1].startswith(f"/{segment_type}/movie4")
                                    for item in self.origin.requests))
                offline = f"/rpc/v1/offline/{self.source}/{segment_type}/movie.m3u8"
                self.assertEqual(self.get(method="POST", proxy_path=offline)[0], 202)
                deadline = time.monotonic() + 5
                while True:
                    progress = json.loads(self.get(proxy_path=offline)[2])
                    if progress["state"] != "running" or time.monotonic() >= deadline:
                        break
                    time.sleep(0.01)
                self.assertEqual(progress["state"], "completed")
                published = self.cache / "127.0.0.1" / segment_type / "movie.m3u8"
                self.origin.expired = True
                try:
                    local = decode(published, input_seek)
                finally:
                    self.origin.expired = False
                self.assertEqual(local, decoded)

    def test_ranges_hits_restart_expiry_and_clear(self):
        self.start()
        status, headers, body = self.get("80-99")
        self.assertEqual((status, headers["Content-Range"], body),
                         (206, "bytes 80-99/200", self.origin.data[80:100]))
        self.assertEqual(self.origin.requests, [("GET", SIGNED_PATH, "bytes=80-99")])
        self.assertEqual(self.transfers(), [(SIGNED_PATH, "bytes=80-99", 20)])
        self.assertEqual(self.get("90-94")[2], self.origin.data[90:95])
        self.assertEqual(self.transfers(), [(SIGNED_PATH, "bytes=80-99", 20)])
        self.assertEqual(self.get(method="HEAD")[1]["Content-Length"], "200")
        self.stop()
        self.origin.expired = True
        self.start()
        self.assertEqual(self.get("80-99")[2], self.origin.data[80:100])
        self.assertEqual(len(self.origin.requests), 1)
        status, headers, _ = self.get("-0")
        self.assertEqual((status, headers["Content-Range"]), (416, "bytes */200"))
        self.assertEqual(len(self.origin.requests), 1)
        self.assertEqual(self.get("75-90")[0], 403)
        self.assertEqual(self.origin.requests[-1][2], "bytes=75-79")
        self.stop()
        subprocess.run([BINARY, "clear", self.source + SIGNED_PATH], check=True,
                       env={**os.environ, "RPC_CACHE_DIR": str(self.cache)})
        self.start()
        self.assertEqual(self.get("80-99")[0], 403)

    def test_out_of_range_seek_revalidates_extended_replacement(self):
        self.start()
        self.assertEqual(self.get("0-99")[0], 206)
        self.stop()
        self.origin.data = bytes(range(240))
        self.origin.etag = '"two"'
        self.start()
        status, headers, body = self.get("200-239")
        self.assertEqual(
            (status, headers["Content-Range"], body),
            (206, "bytes 200-239/240", self.origin.data[200:240]),
        )
        self.assertEqual(self.origin.requests[-1], ("GET", SIGNED_PATH, "bytes=200-239"))
        previous = len(self.origin.requests)
        self.assertEqual(self.get("200-239")[2], self.origin.data[200:240])
        self.assertEqual(len(self.origin.requests), previous)

    def test_deleted_interval_is_refilled_and_hits_again(self):
        self.start(log_level="debug")
        self.get("40-59")
        self.get("60-79")
        next(path for path in (self.cache / ".rpc").glob("*.part")
             if path.read_bytes() == self.origin.data[40:60]).unlink()
        self.assertEqual(self.get("40-79")[2], self.origin.data[40:80])
        self.assertEqual(self.get("40-79")[2], self.origin.data[40:80])
        self.assertEqual([item[2] for item in self.origin.requests],
                         ["bytes=40-59", "bytes=60-79", "bytes=40-59"])
        logs = self.stop()
        for field in ("read_interval", "request_id=", "cache_key=", "cache hit", "elapsed_ms="):
            self.assertIn(field, logs)
        self.assertNotIn(SIGNED_PATH, logs)
        self.assertNotIn("token=a%2Fb", logs)

    def test_directory_recovery_discards_inflight_old_writes(self):
        self.start()
        self.get("0-9")
        self.origin.block_range = "bytes=20-39"
        headers_received = threading.Event()
        with concurrent.futures.ThreadPoolExecutor() as executor:
            inflight = executor.submit(self.get, "20-39", SIGNED_PATH, "GET", headers_received)
            try:
                self.assertTrue(headers_received.wait(5))
                shutil.rmtree(self.cache)
                self.assertEqual(self.get("0-9")[2], self.origin.data[:10])
                self.assertEqual(self.get("0-9")[2], self.origin.data[:10])
            finally:
                self.origin.release_range.set()
            self.assertEqual(inflight.result()[2], self.origin.data[20:40])
        self.assertEqual(self.get("20-39")[2], self.origin.data[20:40])
        self.assertEqual(self.get("20-39")[2], self.origin.data[20:40])
        self.assertEqual([item[2] for item in self.origin.requests],
                         ["bytes=0-9", "bytes=20-39", "bytes=0-9", "bytes=20-39"])
        self.assertIn("cache directory recovered", self.stop())

    @unittest.skipUnless(os.name == "posix", "requires POSIX flock")
    def test_recovery_waits_for_exclusive_directory_lock(self):
        import fcntl

        self.start()
        self.get("0-9")
        shutil.rmtree(self.cache)
        self.cache.mkdir()
        with (self.cache / ".lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.assertEqual(self.get("0-9")[2], self.origin.data[:10])
            self.assertEqual(self.get("0-9")[2], self.origin.data[:10])
            self.assertEqual(list((self.cache / ".rpc").glob("*.part")), [])
        self.assertEqual(self.get("0-9")[2], self.origin.data[:10])
        self.assertEqual(self.get("0-9")[2], self.origin.data[:10])
        self.assertEqual(len(self.origin.requests), 4)
        logs = self.stop()
        self.assertEqual(logs.count('operation="recover_directory"'), 1)
        self.assertIn("cache directory recovered", logs)

    def test_staging_failure_keeps_playing_and_later_caches(self):
        self.start()
        store = self.cache / ".rpc"
        (store / "scope").unlink()
        store.rmdir()
        store.write_text("blocks staging", encoding="utf-8")
        try:
            for _ in range(2):
                status, _, body = self.get("20-39")
                self.assertEqual((status, body), (206, self.origin.data[20:40]))
        finally:
            store.unlink()
            store.mkdir()

        self.assertEqual(self.get("20-39")[2], self.origin.data[20:40])
        self.assertEqual(self.get("20-39")[2], self.origin.data[20:40])
        self.assertEqual([span for _, _, span in self.origin.requests], ["bytes=20-39"] * 3)
        self.assertIn("stage_interval", self.stop())

    def test_restart_cleans_up_interrupted_write_and_caches_on_retry(self):
        self.start()
        self.origin.pause_body_range = "bytes=20-39"
        store = self.cache / ".rpc"
        with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)) as conn:
            conn.request("GET", "/rpc/v1/" + self.source + SIGNED_PATH, headers={"Range": "bytes=20-39"})
            response = conn.getresponse()
            self.assertEqual(response.status, 206)
            self.assertEqual(response.read(10), self.origin.data[20:30])
            self.assertTrue(list(store.glob(".rpc-stage-*")))
            self.proxy.kill()
            self.proxy.wait(timeout=5)
        self.stop()
        self.origin.release_range.set()
        self.origin.pause_body_range = None

        self.start()
        self.assertFalse(list(store.glob(".rpc-stage-*")))
        self.assertEqual(self.get("20-39")[2], self.origin.data[20:40])
        self.assertEqual(self.get("20-39")[2], self.origin.data[20:40])
        self.assertEqual([span for _, _, span in self.origin.requests], ["bytes=20-39"] * 2)

    def test_deleted_interval_after_headers_requires_same_version(self):
        self.start()
        for expected_same_version in (True, False):
            with self.subTest(same_version=expected_same_version):
                self.get("0-9")
                self.get("20-29")
                self.origin.block_range = "bytes=10-19"
                self.origin.release_range.clear()
                headers_received = threading.Event()
                with concurrent.futures.ThreadPoolExecutor() as executor:
                    inflight = executor.submit(self.get, "0-29", SIGNED_PATH, "GET", headers_received)
                    try:
                        self.assertTrue(headers_received.wait(5))
                        next(path for path in (self.cache / ".rpc").glob("*.part")
                             if path.read_bytes() == self.origin.data[20:30]).unlink()
                        if not expected_same_version:
                            self.origin.etag = '"replacement"'
                    finally:
                        self.origin.release_range.set()
                    if expected_same_version:
                        self.assertEqual(inflight.result()[2], self.origin.data[:30])
                        self.assertEqual(self.origin.requests[-1][2], "bytes=20-29")
                        self.origin.block_range = None
                        self.stop()
                        shutil.rmtree(self.cache)
                        self.start()
                    else:
                        with self.assertRaises(http.client.IncompleteRead) as error:
                            inflight.result()
                        self.assertIn(error.exception.partial, (self.origin.data[:10], self.origin.data[:20]))

    def test_fill_only_gaps_then_replace_representation(self):
        self.start()
        self.get("40-59")
        self.assertEqual(self.get("30-69")[2], self.origin.data[30:70])
        self.assertEqual([item[2] for item in self.origin.requests],
                         ["bytes=40-59", "bytes=30-39", "bytes=60-69"])
        self.assertCountEqual(self.transfers(),
                              [(SIGNED_PATH, "bytes=40-59", 20),
                               (SIGNED_PATH, "bytes=30-39", 10),
                               (SIGNED_PATH, "bytes=60-69", 10)])
        self.origin.etag = '"two"'
        self.origin.data = bytes(reversed(range(150)))
        with self.assertRaises(http.client.IncompleteRead) as error:
            self.get("40-199")
        self.assertEqual(error.exception.partial, bytes(range(200))[40:70])
        self.assertEqual(self.get("40-199")[2], self.origin.data[40:])
        self.assertEqual(self.get("-10")[2], self.origin.data[-10:])
        self.assertEqual(len(self.origin.requests), 5)

    def test_detected_replacement_invalidates_old_ranges_even_if_retry_fails(self):
        self.start()
        self.assertEqual(self.get("40-59")[0], 206)
        self.origin.etag = '"two"'
        self.origin.data = bytes(reversed(range(200)))
        self.origin.fail_range = "bytes=40-69"
        with self.assertRaises(http.client.IncompleteRead) as error:
            self.get("40-69")
        self.assertEqual(error.exception.partial, bytes(range(200))[40:60])
        self.assertEqual(self.get("40-69")[0], 503)
        self.assertEqual(self.get("40-59")[2], self.origin.data[40:60])
        self.assertEqual([item[2] for item in self.origin.requests],
                         ["bytes=40-59", "bytes=60-69", "bytes=40-69", "bytes=40-59"])

    def test_persistent_lru(self):
        self.start(capacity=40)
        self.get("0-19")
        self.get("20-39")
        self.get("0-19")
        self.stop()
        self.start(capacity=40)
        self.get("40-59")
        self.get("0-19")
        self.assertEqual(len(self.origin.requests), 3)
        self.get("20-39")
        self.assertEqual(len(self.origin.requests), 4)

    def test_concurrent_identical_ranges(self):
        self.start()
        self.origin.delay = 0.2
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(self.get, ["40-59", "40-59"]))
        self.assertEqual([result[2] for result in results], [self.origin.data[40:60]] * 2)
        self.assertEqual(len(self.origin.requests), 1)

    def test_reopened_range_does_not_wait_for_previous_response_to_drain(self):
        self.start(capacity=1024)
        self.origin.block_range = "bytes=0-"
        # The first response has headers, but no bytes and no completed cache reservation.
        with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=3)) as conn:
            conn.request("GET", "/rpc/v1/" + self.source + SIGNED_PATH, headers={"Range": "bytes=0-"})
            self.assertEqual(conn.getresponse().status, 206)
            with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=3)) as reopened:
                reopened.request("GET", "/rpc/v1/" + self.source + SIGNED_PATH, headers={"Range": "bytes=0-"})
                try:
                    self.assertEqual(reopened.getresponse().status, 206)
                    self.assertEqual(len(self.origin.requests), 2)
                finally:
                    self.origin.release_range.set()

    def test_different_playback_ranges_share_the_same_gap(self):
        self.start()
        self.get("0-39")
        self.get("60-99")
        self.origin.block_range = "bytes=40-59"
        headers_received = threading.Event()
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(self.get, "20-79", headers_received=headers_received)
            try:
                self.assertTrue(headers_received.wait(3))
                second = pool.submit(self.get, "30-89")
                with self.assertRaises(concurrent.futures.TimeoutError):
                    second.result(timeout=0.2)
                self.assertEqual([line[2] for line in self.origin.requests].count("bytes=40-59"), 1)
            finally:
                self.origin.release_range.set()
            self.assertEqual(first.result(timeout=3)[2], self.origin.data[20:80])
            self.assertEqual(second.result(timeout=3)[2], self.origin.data[30:90])
        self.assertEqual([line for line in self.transfers() if line[1] == "bytes=40-59"],
                         [(SIGNED_PATH, "bytes=40-59", 20)])

    def test_failed_shared_gap_can_be_retried(self):
        self.start()
        self.get("0-39")
        self.get("60-99")
        self.origin.block_range = "bytes=40-59"
        self.origin.truncate = True
        headers_received = threading.Event()
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(self.get, "20-79", headers_received=headers_received)
            try:
                self.assertTrue(headers_received.wait(3))
                second = pool.submit(self.get, "30-89")
                with self.assertRaises(concurrent.futures.TimeoutError):
                    second.result(timeout=0.2)
            finally:
                self.origin.release_range.set()
            with self.assertRaises(http.client.IncompleteRead):
                first.result(timeout=3)
            with self.assertRaises(http.client.IncompleteRead) as error:
                second.result(timeout=3)
            self.assertEqual(error.exception.partial, self.origin.data[30:40])
        self.assertEqual([line[2] for line in self.origin.requests].count("bytes=40-59"), 1)
        self.origin.truncate = False
        self.assertEqual(self.get("30-89")[2], self.origin.data[30:90])

    def test_seek_does_not_wait_for_existing_download(self):
        self.start()
        self.origin.block_range = "bytes=0-99"
        headers_received = threading.Event()
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(self.get, "0-99", headers_received=headers_received)
            try:
                self.assertTrue(headers_received.wait(3))
                second = pool.submit(self.get, "150-159")
                self.assertEqual(second.result(timeout=3)[2], self.origin.data[150:160])
            finally:
                self.origin.release_range.set()
            self.assertEqual(first.result(timeout=3)[2], self.origin.data[:100])

    def test_inflight_old_version_cannot_repopulate_cache(self):
        self.start()
        self.origin.block_range = "bytes=0-99"
        original = self.origin.data
        headers_received = threading.Event()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            first = pool.submit(self.get, "0-99", headers_received=headers_received)
            try:
                self.assertTrue(headers_received.wait(3))
                self.origin.etag = '"two"'
                self.origin.data = bytes(reversed(range(200)))
                self.assertEqual(self.get("150-159")[2], self.origin.data[150:160])
            finally:
                self.origin.release_range.set()
            self.assertEqual(first.result(timeout=3)[2], original[:100])
        self.assertEqual(self.get("0-99")[2], self.origin.data[:100])
        self.assertEqual(len(self.origin.requests), 3)

    def test_head_whole_and_ignored_ranges(self):
        self.start()
        self.assertEqual(self.get(method="HEAD")[1]["Content-Length"], "200")
        status, _, body = self.get()
        self.assertEqual((status, body), (200, self.origin.data))
        self.assertEqual(self.get("199-")[2], self.origin.data[-1:])
        self.assertEqual(self.get("200-")[0], 416)
        self.assertEqual(self.get("1-2,4-5")[0], 400)
        self.origin.ignore_range = True
        self.assertEqual(self.get("1-2", path="/other")[0], 502)
        self.assertEqual(self.get(path="/other")[2], self.origin.data)

    def test_no_strong_etag_fetches_whole_request_on_partial_hit(self):
        self.start()
        self.origin.etag = 'W/"one"'
        self.get("40-59")
        self.get("45-54")
        self.assertEqual(len(self.origin.requests), 1)
        self.get("30-49")
        self.assertEqual(self.origin.requests[-1][2], "bytes=30-49")

    def test_truncated_body_is_not_published(self):
        self.start()
        self.origin.truncate = True
        with self.assertRaises(http.client.IncompleteRead):
            self.get("40-59")
        self.origin.truncate = False
        self.assertEqual(self.get("40-59")[2], self.origin.data[40:60])
        self.assertEqual(len(self.origin.requests), 2)

    def test_redirect_is_checked_and_private_addresses_are_blocked_by_default(self):
        self.start(private=False)
        self.assertEqual(self.get("0-9")[0], 502)
        self.assertEqual(self.origin.requests, [])
        self.stop()
        self.start()
        self.assertEqual(self.get("0-9", path="/redirect")[2], self.origin.data[:10])
        self.assertEqual(self.get("0-9", path="/denied-redirect")[0], 502)
        self.assertEqual([item[1] for item in self.origin.requests],
                         ["/redirect", SIGNED_PATH, "/denied-redirect"])

    def test_wildcard_host_rules_do_not_match_ip_hosts(self):
        self.start(origin_hosts="*.example.test")
        # The entry host fails validation before any origin request.
        self.assertEqual(self.get("0-9")[0], 400)
        self.assertEqual(self.origin.requests, [])

    def test_star_blocks_private_addresses_and_rejects_private_combination(self):
        self.start(origin_hosts="*", private=False)
        self.assertEqual(self.get("0-9")[0], 502)
        self.assertEqual(self.origin.requests, [])
        self.stop()
        # Standalone startup refuses `*` together with private origins,
        # before any network request: a limited private authorization must
        # not widen to every network destination.
        self.start_error({"RPC_ORIGIN_HOSTS": "*"}, "cannot be combined")

    def test_invalid_host_rules_fail_startup(self):
        for hosts, message in (
            ("*,127.0.0.1", "must be the only host rule"),
            ("a*.example.test", "invalid host rule"),
            ("*.", "invalid wildcard host rule"),
            ("*.*.com", "invalid wildcard host rule"),
            ("", "must contain at least one host"),
            # start_error defaults RPC_ALLOW_PRIVATE_ORIGINS=true.
            ("*", "cannot be combined"),
        ):
            self.start_error({"RPC_ORIGIN_HOSTS": hosts}, message)

    @unittest.skipUnless(FFMPEG, "requires FFmpeg")
    def test_ffmpeg_decodes_and_seeks_a_real_mp4(self):
        self.start(capacity=2 * 1024 * 1024)
        mp4 = Path(self.root) / "generated.mp4"
        subprocess.run([FFMPEG, "-v", "error", "-f", "lavfi", "-i",
                        "testsrc2=size=640x360:rate=24", "-t", "12", "-c:v", "mpeg4",
                        "-g", "12", "-q:v", "3", "-movflags", "+faststart", str(mp4)], check=True, timeout=20)
        self.origin.mp4 = mp4.read_bytes()
        path = "/playable.mp4?sig=a%2Fb&z=1"
        url = f"http://127.0.0.1:{self.port}/rpc/v1/{self.source}{path}"
        subprocess.run([FFMPEG, "-v", "error", "-ss", "9", "-short_seek_size", "0", "-i", url,
                        "-frames:v", "4", "-f", "null", "-"], check=True, timeout=20)
        self.assertTrue(all(item[1] == path for item in self.origin.requests))
        self.assertTrue(any(item[2] and item[2] != "bytes=0-" for item in self.origin.requests))


if __name__ == "__main__":
    unittest.main()
