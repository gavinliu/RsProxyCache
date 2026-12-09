package cn.gavinliu.rpcacceptance;

import android.app.ActivityManager;
import android.content.Context;
import android.os.SystemClock;
import androidx.test.ext.junit.runners.AndroidJUnit4;
import androidx.test.platform.app.InstrumentationRegistry;
import androidx.test.filters.SdkSuppress;
import cn.gavinliu.rsproxycache.ProxyCacheClient;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.TimeUnit;
import org.json.JSONObject;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import static org.junit.Assert.*;

@RunWith(AndroidJUnit4.class)
public class EventServiceTest {
    private final Context app = InstrumentationRegistry.getInstrumentation().getTargetContext();
    private final String directory = "event-test-" + System.nanoTime();
    // Pass -e origin <controlled HTTP origin> to also exercise origin byte accounting.
    private final String origin = InstrumentationRegistry.getArguments().getString("origin");
    private final String source = (origin == null ? "https://example.org" : origin) + "/video.mp4";
    private final List<JSONObject> received = Collections.synchronizedList(new ArrayList<>());

    @Before public void configureService() throws IOException {
        received.clear();
        SampleApplication.configure(app, directory, Collections.singletonList(android.net.Uri.parse(source).getHost()));
    }

    private void record(String eventJson) {
        try {
            received.add(new JSONObject(eventJson));
        } catch (org.json.JSONException malformed) {
            System.err.println("Malformed proxy event: " + eventJson);
        }
    }

    private JSONObject await(String type, long millis) throws Exception {
        long deadline = SystemClock.elapsedRealtime() + millis;
        while (SystemClock.elapsedRealtime() < deadline) {
            synchronized (received) {
                for (JSONObject event : received) {
                    if (type.equals(event.optString("type"))) {
                        assertEquals(1, event.getInt("version"));
                        return event;
                    }
                }
            }
            Thread.sleep(20);
        }
        return null;
    }

    private static String describe(List<JSONObject> events) {
        StringBuilder text = new StringBuilder();
        synchronized (events) {
            for (JSONObject event : events) text.append(event.optString("type")).append(' ');
        }
        return text.toString();
    }

    // A failing origin still produces the request lifecycle, so these checks run without a controlled origin.
    private void readRange(String address) {
        try {
            HttpURLConnection http = (HttpURLConnection)new URL(address).openConnection();
            http.setConnectTimeout(1500);
            http.setReadTimeout(5000);
            http.setRequestProperty("Range", "bytes=0-31");
            try {
                if (http.getResponseCode() == 206) new DataInputStream(http.getInputStream()).readFully(new byte[32]);
            } finally {
                http.disconnect();
            }
        } catch (IOException originUnavailable) {
            // Reported through the event stream instead.
        }
    }

    @Test public void logAcknowledgementsReleaseTheNextDelivery() throws Exception {
        CountDownLatch logs = new CountDownLatch(2);
        try (ProxyCacheClient client = new ProxyCacheClient(app)) {
            client.setLogListener(ProxyCacheClient.LogLevel.DEBUG, log -> logs.countDown());
            readRange(client.playbackUrl(source));
            assertTrue("The log stream must continue after the first acknowledgement",
                    logs.await(10, TimeUnit.SECONDS));
        }
    }

    @Test
    @SdkSuppress(minSdkVersion = 29)
    public void bindingCanCompleteWhileAppMainThreadIsWaiting() {
        ExecutorService callers = Executors.newSingleThreadExecutor();
        try {
            InstrumentationRegistry.getInstrumentation().runOnMainSync(() -> {
                Future<String> address = callers.submit(() -> {
                    try (ProxyCacheClient client = new ProxyCacheClient(app)) {
                        return client.playbackUrl(source);
                    }
                });
                try {
                    assertTrue(address.get(3, TimeUnit.SECONDS).startsWith("http://127.0.0.1:"));
                } catch (Exception failure) {
                    throw new AssertionError("Service binding depended on the app main thread", failure);
                } finally {
                    address.cancel(true);
                }
            });
        } finally {
            callers.shutdownNow();
        }
    }

    @Test public void clearAllCacheStopsTheProxyAndRemovesItsStagingFiles() throws Exception {
        try (ProxyCacheClient client = new ProxyCacheClient(app)) {
            client.clearAllCache();
            String first = client.playbackUrl(source);
            File internal = new File(new File(app.getCacheDir(), directory), ".rpc");
            File staged = new File(internal, ".rpc-stage-acceptance");
            assertTrue(staged.createNewFile());

            client.clearAllCache();

            assertFalse(staged.exists());
            assertNotEquals(first, client.playbackUrl(source));
        }
    }

    @Test public void listenerReceivesRequestLifecycleAcrossProcesses() throws Exception {
        try (ProxyCacheClient client = new ProxyCacheClient(app)) {
            client.setEventListener(this::record);
            readRange(client.playbackUrl(source));
            JSONObject started = await("request_started", 10000);
            assertNotNull("Expected request_started, saw " + describe(received), started);
            assertEquals(started.getString("sourceUrl"), started.getString("url"));
            assertEquals(new JSONObject(client.cacheStatus(source)).getString("sourceId"),
                    started.getString("sourceId"));
            assertEquals(started.getString("sourceId"), started.getString("resourceId"));
            JSONObject payload = started.getJSONObject("payload");
            assertEquals("GET", payload.getString("method"));
            assertEquals("media", payload.getString("category"));
            assertEquals("bytes=0-31", payload.getString("range"));
            String requestId = started.getString("requestId");
            JSONObject finished = await("request_finished", 10000);
            assertNotNull("Expected request_finished, saw " + describe(received), finished);
            assertEquals(requestId, finished.getString("requestId"));
            JSONObject terminal = finished.getJSONObject("payload");
            String reason = terminal.getString("reason");
            assertTrue(Arrays.asList("success", "cancelled", "failed").contains(reason));
            assertTrue(reason + " reported " + terminal,
                    "success".equals(reason) == terminal.getLong("originBytes") + terminal.getLong("localBytes") >= 32);
            if (origin != null) {
                JSONObject bytes = await("origin_bytes", 10000);
                assertNotNull("Expected origin_bytes, saw " + describe(received), bytes);
                assertEquals(requestId, bytes.getString("requestId"));
                assertEquals(32L, bytes.getJSONObject("payload").getLong("deltaBytes"));
                assertTrue(bytes.getJSONObject("payload").getDouble("bytesPerSecond") > 0);
                assertEquals("success", reason);
                assertTrue(terminal.getString("originBytes"), terminal.getLong("originBytes") >= 32);
            }
        }
    }

    @Test public void oneListenerPerClientAndSubscriptionReopensOnClear() throws Exception {
        try (ProxyCacheClient client = new ProxyCacheClient(app)) {
            client.setEventListener(this::record);
            try {
                client.setEventListener(this::record);
                fail("Expected a duplicate listener to be rejected");
            } catch (IllegalStateException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("already registered"));
            }
            client.clearEventListener();
            received.clear();
            client.setEventListener(this::record);
            readRange(client.playbackUrl(source));
            assertNotNull("Expected events after re-registering, saw " + describe(received),
                    await("request_started", 10000));
        }
    }

    @Test public void oneSubscriptionPerCacheProcessAcrossClients() throws Exception {
        try (ProxyCacheClient player = new ProxyCacheClient(app);
             ProxyCacheClient observer = new ProxyCacheClient(app)) {
            player.setEventListener(this::record);
            try {
                observer.setEventListener(this::record);
                fail("Expected the second client to be rejected");
            } catch (IllegalStateException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("already registered"));
            }
            player.clearEventListener();
            observer.setEventListener(this::record);
            readRange(observer.playbackUrl(source));
            assertNotNull("Expected the replacement client to receive events, saw " + describe(received),
                    await("request_started", 10000));
        }
    }

    @Test public void closingListenerOwnerAllowsAnAlreadyBoundClientToRegister() throws Exception {
        try (ProxyCacheClient owner = new ProxyCacheClient(app);
             ProxyCacheClient observer = new ProxyCacheClient(app)) {
            owner.setEventListener(this::record);
            observer.playbackUrl(source); // Ensure the service stays bound after owner closes.
            owner.close();
            observer.setEventListener(this::record);
        }
    }

    @Test public void concurrentRegistrationSelectsExactlyOneOwner() throws Exception {
        ExecutorService racers = Executors.newFixedThreadPool(2);
        try (ProxyCacheClient first = new ProxyCacheClient(app);
             ProxyCacheClient second = new ProxyCacheClient(app)) {
            first.playbackUrl(source);
            second.playbackUrl(source);
            CountDownLatch start = new CountDownLatch(1);
            Future<Boolean> a = racers.submit(() -> registerAfter(start, first));
            Future<Boolean> b = racers.submit(() -> registerAfter(start, second));
            start.countDown();
            assertNotEquals(a.get(10, TimeUnit.SECONDS), b.get(10, TimeUnit.SECONDS));
        } finally {
            racers.shutdownNow();
        }
    }

    private boolean registerAfter(CountDownLatch start, ProxyCacheClient client) throws Exception {
        assertTrue(start.await(5, TimeUnit.SECONDS));
        try {
            client.setEventListener(this::record);
            return true;
        } catch (IllegalStateException duplicate) {
            assertTrue(duplicate.toString(), duplicate.getMessage().contains("already registered"));
            return false;
        }
    }

    @Test public void malformedPlaybackSourcesReportValidationErrors() throws Exception {
        try (ProxyCacheClient client = new ProxyCacheClient(app)) {
            client.setEventListener(this::record);
            for (String invalid : Arrays.asList(null, source + '\0' + "suffix")) {
                received.clear();
                try {
                    client.playbackUrl(invalid);
                    fail("Expected invalid source to be rejected");
                } catch (IllegalArgumentException | NullPointerException expected) {
                    // Listener still receives the structured error from Rust.
                }
                JSONObject error = await("error", 5000);
                assertNotNull(error);
                assertTrue(error.isNull("requestId"));
                JSONObject payload = error.getJSONObject("payload");
                assertEquals("playback_url", payload.getString("operation"));
                assertEquals("invalid_source_url", payload.getString("code"));
                assertTrue(payload.isNull("httpStatus"));
            }
        }
    }

    @Test public void clearingListenerDropsEventsQueuedBehindAnInflightCallback() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger callbacks = new AtomicInteger();
        try (ProxyCacheClient client = new ProxyCacheClient(app)) {
            client.setEventListener(event -> {
                if (callbacks.incrementAndGet() != 1) return;
                entered.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            try {
                readRange(client.playbackUrl(source));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                // Queue more events while the first callback is in flight.
                for (int i = 0; i < 3; i++) {
                    try {
                        client.playbackUrl("not-a-url");
                        fail("Expected invalid source");
                    } catch (IllegalArgumentException expected) {}
                }
                SystemClock.sleep(150);
                client.clearEventListener();
            } finally {
                release.countDown();
            }
            assertFalse("Cleared bridge invoked its listener again",
                    awaitAdditionalCallback(callbacks, 500));
        }
    }

    @Test public void slowBinderListenerReceivesGapFromTheBoundedQueue() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger callbacks = new AtomicInteger();
        try (ProxyCacheClient client = new ProxyCacheClient(app)) {
            client.setEventListener(event -> {
                if (callbacks.incrementAndGet() == 1) {
                    entered.countDown();
                    try {
                        release.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
                record(event);
            });
            try {
                emitInvalidSource(client);
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                for (int i = 0; i < 800; i++) emitInvalidSource(client);
                assertEquals(1, callbacks.get());
            } finally {
                release.countDown();
            }
            JSONObject gap = await("event_gap", 5000);
            assertNotNull("Expected a gap after filling the Rust event queue", gap);
            assertTrue(gap.getJSONObject("payload").getLong("skippedEvents") > 0);
        }
    }

    private static void emitInvalidSource(ProxyCacheClient client) {
        try {
            client.playbackUrl("bad" + '\0' + "source");
            fail("Expected invalid source");
        } catch (IllegalArgumentException expected) {}
    }

    private static boolean awaitAdditionalCallback(AtomicInteger callbacks, long millis) {
        long deadline = SystemClock.elapsedRealtime() + millis;
        while (SystemClock.elapsedRealtime() < deadline && callbacks.get() == 1) {
            SystemClock.sleep(10);
        }
        return callbacks.get() != 1;
    }

    @Test public void restartedCacheProcessKeepsDeliveringEvents() throws Exception {
        CountDownLatch rebound = new CountDownLatch(1);
        try (ProxyCacheClient client = new ProxyCacheClient(app, rebound::countDown)) {
            client.setEventListener(this::record);
            readRange(client.playbackUrl(source));
            assertNotNull("Expected events before the restart, saw " + describe(received),
                    await("request_started", 10000));
            ActivityManager am = app.getSystemService(ActivityManager.class);
            String process = app.getPackageName() + ":rsproxycache";
            int pid = 0;
            for (ActivityManager.RunningAppProcessInfo info : am.getRunningAppProcesses()) {
                if (process.equals(info.processName)) pid = info.pid;
            }
            assertTrue(pid > 0);
            android.os.Process.killProcess(pid);
            assertTrue(rebound.await(20, TimeUnit.SECONDS));
            received.clear();
            readRange(client.playbackUrl(source));
            JSONObject started = await("request_started", 15000);
            assertNotNull("Expected events after the cache process restarted, saw " + describe(received), started);
            assertEquals(new JSONObject(client.cacheStatus(source)).getString("sourceId"),
                    started.getString("sourceId"));
        }
    }
}
