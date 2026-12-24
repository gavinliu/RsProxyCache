package cn.gavinliu.rsproxycache;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import android.app.Activity;
import android.app.Application;
import android.content.ComponentCallbacks;
import android.content.ComponentCallbacks2;
import android.content.ComponentName;
import android.content.Context;
import android.content.Intent;
import android.content.ServiceConnection;
import android.os.IBinder;
import android.os.IInterface;
import android.os.RemoteException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Test;

public final class ProxyCacheClientForegroundTest {
    private final List<ProxyCacheClient> clients = new ArrayList<>();

    @After public void tearDown() {
        for (ProxyCacheClient client : clients) {
            client.close();
        }
        clients.clear();
    }

    private ProxyCacheClient track(ProxyCacheClient client) {
        clients.add(client);
        return client;
    }

    @Test public void connectedServiceRebindsUnder30sZombieOnFirstForegroundPlaybackUrl() {
        TestApplication app = new TestApplication();
        FakeProxyService service = new FakeProxyService();
        ProxyCacheClient client = track(new ProxyCacheClient(app));
        ServiceConnection conn = app.awaitConnection();
        conn.onServiceConnected(new ComponentName("cn.gavinliu.test", "ProxyCacheService"), service);

        assertEquals("http://127.0.0.1:10001/rpc/v1/sig/a", client.playbackUrl("https://example.com/a.mp4"));
        assertEquals(1, service.calls.size());
        assertFalse(service.calls.get(0).verifyListener);

        app.dispatchBackground();
        service.injectUnder30sZombie();
        app.dispatchForeground();

        String recovered = client.playbackUrl("https://example.com/a.mp4");
        assertEquals("http://127.0.0.1:10002/rpc/v1/sig/a", recovered);
        assertEquals(2, service.calls.size());
        assertTrue(service.calls.get(1).verifyListener);

        String steady = client.playbackUrl("https://example.com/b.mp4");
        assertEquals("http://127.0.0.1:10002/rpc/v1/sig/b", steady);
        assertEquals(3, service.calls.size());
        assertFalse(service.calls.get(2).verifyListener);
    }

    @Test public void reconnectedServicePreservesForegroundCheckAndRebindsOnFirstPlaybackUrl()
            throws Exception {
        TestApplication app = new TestApplication();
        FakeProxyService firstService = new FakeProxyService();
        ProxyCacheClient client = track(new ProxyCacheClient(app));
        ServiceConnection conn = app.awaitConnection();
        conn.onServiceConnected(new ComponentName("cn.gavinliu.test", "ProxyCacheService"), firstService);

        assertEquals("http://127.0.0.1:10001/rpc/v1/sig/a", client.playbackUrl("https://example.com/a.mp4"));

        // Disconnect before background/foreground transitions happen.
        conn.onServiceDisconnected(new ComponentName("cn.gavinliu.test", "ProxyCacheService"));
        app.dispatchBackground();
        FakeProxyService reconnectedService = new FakeProxyService();
        reconnectedService.injectUnder30sZombie();
        app.dispatchForeground();

        FutureTask<String> pendingPlayback = new FutureTask<>(
                () -> client.playbackUrl("https://example.com/a.mp4"));
        Thread worker = new Thread(pendingPlayback, "test-playback-worker");
        worker.start();

        // Give the worker a moment to block in awaitService(), then reconnect.
        Thread.sleep(50);
        conn.onServiceConnected(new ComponentName("cn.gavinliu.test", "ProxyCacheService"), reconnectedService);

        String recovered = pendingPlayback.get(5, TimeUnit.SECONDS);
        assertEquals("http://127.0.0.1:10002/rpc/v1/sig/a", recovered);
        assertEquals(1, reconnectedService.calls.size());
        assertTrue(reconnectedService.calls.get(0).verifyListener);
        assertNotEquals("http://127.0.0.1:10001/rpc/v1/sig/a", recovered);
    }

    @Test public void failedForegroundPlaybackUrlRetriesVerificationUntilSuccess() {
        TestApplication app = new TestApplication();
        FakeProxyService service = new FakeProxyService();
        ProxyCacheClient client = track(new ProxyCacheClient(app));
        ServiceConnection conn = app.awaitConnection();
        conn.onServiceConnected(new ComponentName("cn.gavinliu.test", "ProxyCacheService"), service);

        app.dispatchBackground();
        service.injectUnder30sZombie();
        app.dispatchForeground();

        service.nextFailure = new RemoteException("transient binder failure");
        try {
            client.playbackUrl("https://example.com/a.mp4");
            fail("Expected RemoteException-backed IllegalStateException");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getCause() instanceof RemoteException);
        }

        service.nextRuntimeFailure = new IllegalArgumentException("disallowed source");
        try {
            client.playbackUrl("https://bad.example/a.mp4");
            fail("Expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            // Expected failure before confirmation; pending foreground check must remain.
        }

        String recovered = client.playbackUrl("https://example.com/a.mp4");
        assertEquals("http://127.0.0.1:10002/rpc/v1/sig/a", recovered);
        assertEquals(3, service.calls.size());
        assertTrue(service.calls.get(0).verifyListener);
        assertTrue(service.calls.get(1).verifyListener);
        assertTrue(service.calls.get(2).verifyListener);
    }

    @Test public void secondForegroundTransitionDuringInFlightPlaybackUrlStillTriggersNextVerification()
            throws Exception {
        TestApplication app = new TestApplication();
        FakeProxyService service = new FakeProxyService();
        ProxyCacheClient client = track(new ProxyCacheClient(app));
        ServiceConnection conn = app.awaitConnection();
        conn.onServiceConnected(new ComponentName("cn.gavinliu.test", "ProxyCacheService"), service);

        app.dispatchBackground();
        service.injectUnder30sZombie();
        app.dispatchForeground();

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        service.blockNextCall(entered, release);

        FutureTask<String> firstCall = new FutureTask<>(
                () -> client.playbackUrl("https://example.com/a.mp4"));
        new Thread(firstCall, "test-inflight-worker").start();
        assertTrue(entered.await(5, TimeUnit.SECONDS));

        // Another background + foreground cycle happens while the first call is in-flight.
        app.dispatchBackground();
        service.injectUnder30sZombie();
        app.dispatchForeground();

        release.countDown();
        assertEquals("http://127.0.0.1:10002/rpc/v1/sig/a", firstCall.get(5, TimeUnit.SECONDS));

        String nextRecovered = client.playbackUrl("https://example.com/a.mp4");
        assertEquals("http://127.0.0.1:10003/rpc/v1/sig/a", nextRecovered);
        assertEquals(2, service.calls.size());
        assertTrue(service.calls.get(0).verifyListener);
        assertTrue(service.calls.get(1).verifyListener);
    }

    @Test public void lateCompletionFromClosedClientDoesNotSuppressNewClientsForegroundCheck()
            throws Exception {
        TestApplication app = new TestApplication();
        FakeProxyService firstService = new FakeProxyService();
        ProxyCacheClient firstClient = track(new ProxyCacheClient(app));
        ServiceConnection firstConn = app.awaitConnection();
        firstConn.onServiceConnected(new ComponentName("cn.gavinliu.test", "ProxyCacheService"), firstService);

        // Advance firstClient to generation 2 and block an in-flight verification call.
        app.dispatchBackground();
        app.dispatchForeground();
        app.dispatchBackground();
        firstService.injectUnder30sZombie();
        app.dispatchForeground();

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        firstService.blockNextCall(entered, release);
        FutureTask<String> staleCall = new FutureTask<>(
                () -> firstClient.playbackUrl("https://example.com/a.mp4"));
        new Thread(staleCall, "test-stale-client-worker").start();
        assertTrue(entered.await(5, TimeUnit.SECONDS));

        // Close the only client while its old-epoch call is still in-flight, then start a new client.
        firstClient.close();
        clients.remove(firstClient);

        FakeProxyService secondService = new FakeProxyService();
        ProxyCacheClient secondClient = track(new ProxyCacheClient(app));
        ServiceConnection secondConn = app.awaitConnection();
        secondConn.onServiceConnected(new ComponentName("cn.gavinliu.test", "ProxyCacheService"), secondService);

        app.dispatchBackground();
        secondService.injectUnder30sZombie();
        app.dispatchForeground();

        // Release the late completion from the closed client before the new client resolves.
        release.countDown();
        assertEquals("http://127.0.0.1:10002/rpc/v1/sig/a", staleCall.get(5, TimeUnit.SECONDS));

        String recovered = secondClient.playbackUrl("https://example.com/a.mp4");
        assertEquals("http://127.0.0.1:10002/rpc/v1/sig/a", recovered);
        assertEquals(1, secondService.calls.size());
        assertTrue(secondService.calls.get(0).verifyListener);
    }

    private static final class TestApplication extends Application {
        private final List<ActivityLifecycleCallbacks> lifecycleCallbacks = new ArrayList<>();
        private final List<ComponentCallbacks2> trimCallbacks = new ArrayList<>();
        private final AtomicReference<ServiceConnection> connection = new AtomicReference<>();

        @Override public Context getApplicationContext() {
            return this;
        }

        @Override public void registerActivityLifecycleCallbacks(ActivityLifecycleCallbacks callback) {
            lifecycleCallbacks.add(callback);
        }

        @Override public void unregisterActivityLifecycleCallbacks(ActivityLifecycleCallbacks callback) {
            lifecycleCallbacks.remove(callback);
        }

        @Override public void registerComponentCallbacks(ComponentCallbacks callback) {
            if (callback instanceof ComponentCallbacks2) {
                trimCallbacks.add((ComponentCallbacks2) callback);
            }
        }

        @Override public void unregisterComponentCallbacks(ComponentCallbacks callback) {
            if (callback instanceof ComponentCallbacks2) {
                trimCallbacks.remove(callback);
            }
        }

        @Override public boolean bindService(Intent service, ServiceConnection conn, int flags) {
            connection.set(conn);
            return true;
        }

        @Override public boolean bindService(Intent service, int flags, Executor executor, ServiceConnection conn) {
            connection.set(conn);
            return true;
        }

        @Override public void unbindService(ServiceConnection conn) {
            connection.compareAndSet(conn, null);
        }

        ServiceConnection awaitConnection() {
            ServiceConnection conn = connection.get();
            assertNotNull(conn);
            return conn;
        }

        void dispatchBackground() {
            for (ComponentCallbacks2 callback : new ArrayList<>(trimCallbacks)) {
                callback.onTrimMemory(ComponentCallbacks2.TRIM_MEMORY_UI_HIDDEN);
            }
        }

        void dispatchForeground() {
            Activity activity = new Activity();
            for (ActivityLifecycleCallbacks callback : new ArrayList<>(lifecycleCallbacks)) {
                callback.onActivityStarted(activity);
            }
        }
    }

    private static final class FakeProxyService extends IProxyCache.Stub {
        static final class PlaybackCall {
            final String source;
            final boolean verifyListener;

            PlaybackCall(String source, boolean verifyListener) {
                this.source = source;
                this.verifyListener = verifyListener;
            }
        }

        final List<PlaybackCall> calls = new ArrayList<>();
        final AtomicBoolean zombie = new AtomicBoolean(false);
        int port = 10001;
        RemoteException nextFailure;
        RuntimeException nextRuntimeFailure;
        private CountDownLatch enteredLatch;
        private CountDownLatch releaseLatch;

        void injectUnder30sZombie() {
            zombie.set(true);
        }

        void blockNextCall(CountDownLatch entered, CountDownLatch release) {
            this.enteredLatch = entered;
            this.releaseLatch = release;
        }

        @Override public IInterface queryLocalInterface(String descriptor) {
            return this;
        }

        @Override public IBinder asBinder() {
            return this;
        }

        @Override public boolean isBinderAlive() {
            return true;
        }

        @Override public String playbackUrl(String source, boolean verifyListener) throws RemoteException {
            calls.add(new PlaybackCall(source, verifyListener));
            if (nextFailure != null) {
                RemoteException failure = nextFailure;
                nextFailure = null;
                throw failure;
            }
            if (nextRuntimeFailure != null) {
                RuntimeException failure = nextRuntimeFailure;
                nextRuntimeFailure = null;
                throw failure;
            }
            if (verifyListener && zombie.compareAndSet(true, false)) {
                port++;
            }
            CountDownLatch entered = enteredLatch;
            CountDownLatch release = releaseLatch;
            if (entered != null && release != null) {
                enteredLatch = null;
                releaseLatch = null;
                entered.countDown();
                try {
                    assertTrue(release.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            String suffix = source.contains("/b.mp4") ? "b" : "a";
            return "http://127.0.0.1:" + port + "/rpc/v1/sig/" + suffix;
        }

        @Override public String startDownload(String source, long bandwidth) { return null; }
        @Override public String downloadProgress(String source) { return null; }
        @Override public String cancelDownload(String source) { return null; }
        @Override public String setMetricsIntervalMs(int intervalMs) { return null; }
        @Override public String setEventListener(IProxyCacheEvents listener) { return null; }
        @Override public String clearEventListener(IProxyCacheEvents listener) { return null; }
        @Override public String cacheStatus(String source) { return null; }
        @Override public void acknowledgeEvent(IProxyCacheEvents listener, long deliveryId) {}
        @Override public String setLogListener(String minimumLevel, IProxyCacheLogs listener) { return null; }
        @Override public String clearLogListener(IProxyCacheLogs listener) { return null; }
        @Override public void acknowledgeLog(IProxyCacheLogs listener, long deliveryId) {}
        @Override public String clearAllCache() { return null; }
    }
}
