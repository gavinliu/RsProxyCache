package cn.gavinliu.rpcacceptance;

import android.content.ComponentName;
import android.content.Context;
import android.content.ContextWrapper;
import android.content.Intent;
import android.content.ServiceConnection;
import android.os.DeadObjectException;
import androidx.test.ext.junit.runners.AndroidJUnit4;
import androidx.test.platform.app.InstrumentationRegistry;
import cn.gavinliu.rsproxycache.IProxyCache;
import cn.gavinliu.rsproxycache.IProxyCacheEvents;
import cn.gavinliu.rsproxycache.IProxyCacheLogs;
import cn.gavinliu.rsproxycache.ProxyCacheClient;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.Test;
import org.junit.runner.RunWith;
import static org.junit.Assert.*;

@RunWith(AndroidJUnit4.class)
public class ProxyCacheReconnectTest {
    @Test public void playbackWaitsForEventSubscriptionToBeRestored() throws Exception {
        Binding binding = new Binding();
        Endpoint replacement = new Endpoint();
        replacement.allowRegister = new CountDownLatch(1);
        ExecutorService callers = Executors.newSingleThreadExecutor();
        try (ProxyCacheClient client = new ProxyCacheClient(binding)) {
            binding.connect(new Endpoint(), false);
            client.setEventListener(event -> {});
            binding.connect(replacement, true);
            try {
                assertTrue(replacement.registerEntered.await(5, TimeUnit.SECONDS));
                Future<String> playback = callers.submit(() -> client.playbackUrl("source"));
                try {
                    playback.get(200, TimeUnit.MILLISECONDS);
                    fail("Playback was released while registration was still in progress");
                } catch (TimeoutException expected) {}
                replacement.allowRegister.countDown();
                assertEquals("ready", playback.get(5, TimeUnit.SECONDS));
            } finally {
                replacement.allowRegister.countDown();
            }
        } finally {
            callers.shutdownNow();
        }
    }

    @Test public void rejectedRestorationLeavesTheListenerAvailableForRegistration() throws Exception {
        Binding binding = new Binding();
        Endpoint replacement = new Endpoint();
        replacement.rejectRegistration = true;
        CountDownLatch reconnected = new CountDownLatch(1);
        try (ProxyCacheClient client = new ProxyCacheClient(binding, reconnected::countDown)) {
            binding.connect(new Endpoint(), false);
            client.setEventListener(event -> {});
            binding.connect(replacement, true);
            assertTrue(reconnected.await(5, TimeUnit.SECONDS));
            assertEquals("Subscription already owned", client.getEventSubscriptionError());
            replacement.rejectRegistration = false;
            client.setEventListener(event -> {});
            assertNull(client.getEventSubscriptionError());
            assertEquals("ready", client.playbackUrl("source"));
        }
    }

    @Test public void anotherReconnectRestoresTheOriginalListener() throws Exception {
        Binding binding = new Binding();
        Endpoint interrupted = new Endpoint();
        interrupted.allowRegister = new CountDownLatch(1);
        interrupted.disconnectOnRegister = true;
        try (ProxyCacheClient client = new ProxyCacheClient(binding)) {
            binding.connect(new Endpoint(), false);
            client.setEventListener(event -> {});
            binding.connect(interrupted, true);
            try {
                assertTrue(interrupted.registerEntered.await(5, TimeUnit.SECONDS));
                binding.connect(new Endpoint(), true);
            } finally {
                interrupted.allowRegister.countDown();
            }
            assertEquals("ready", client.playbackUrl("source"));
            assertNull(client.getEventSubscriptionError());
        }
    }

    @Test public void failedClearDoesNotPreventRegistrationAfterReconnect() {
        Binding binding = new Binding();
        Endpoint original = new Endpoint();
        try (ProxyCacheClient client = new ProxyCacheClient(binding)) {
            binding.connect(original, false);
            client.setEventListener(event -> {});
            original.disconnectOnClear = true;
            try {
                client.clearEventListener();
                fail("Expected the old connection to fail during clear");
            } catch (IllegalStateException expected) {}
            binding.connect(new Endpoint(), true);
            client.setEventListener(event -> {});
            assertEquals("ready", client.playbackUrl("source"));
        }
    }

    @Test public void logRestoreTransportFailureLeavesPlaybackAvailable() throws Exception {
        Binding binding = new Binding();
        Endpoint replacement = new Endpoint();
        replacement.failNextLogRegistration = true;
        replacement.playbackReadyWithoutEvents = true;
        CountDownLatch reconnected = new CountDownLatch(1);
        try (ProxyCacheClient client = new ProxyCacheClient(binding, reconnected::countDown)) {
            binding.connect(new Endpoint(), false);
            client.setLogListener(ProxyCacheClient.LogLevel.DEBUG, log -> {});
            binding.connect(replacement, true);

            assertTrue("A log-only transport error blocked reconnection",
                    reconnected.await(5, TimeUnit.SECONDS));
            assertEquals("ready", client.playbackUrl("source"));
            assertNotNull(client.getLogSubscriptionError());
            client.setLogListener(ProxyCacheClient.LogLevel.DEBUG, log -> {});
            assertNull(client.getLogSubscriptionError());
        }
    }

    @Test public void closeRetriesRejectedLogClearWhileAnotherClientKeepsServiceBound() throws Exception {
        Binding ownerBinding = new Binding();
        Binding otherBinding = new Binding();
        Endpoint endpoint = new Endpoint();
        try (ProxyCacheClient owner = new ProxyCacheClient(ownerBinding);
                ProxyCacheClient other = new ProxyCacheClient(otherBinding)) {
            ownerBinding.connect(endpoint, false);
            otherBinding.connect(endpoint, false);
            owner.setLogListener(ProxyCacheClient.LogLevel.DEBUG, log -> {});
            endpoint.failNextLogClear = true;

            owner.close();

            assertTrue("The old log subscription still owns the service slot",
                    endpoint.logCleared.await(5, TimeUnit.SECONDS));
            other.setLogListener(ProxyCacheClient.LogLevel.DEBUG, log -> {});
        }
    }

    private static final class Binding extends ContextWrapper {
        private final ComponentName component;
        private ServiceConnection connection;

        Binding() {
            super(InstrumentationRegistry.getInstrumentation().getTargetContext());
            component = new ComponentName(getPackageName(), "TestProxy");
        }

        @Override public Context getApplicationContext() { return this; }

        @Override public boolean bindService(Intent intent, ServiceConnection callback, int flags) {
            connection = callback;
            return true;
        }

        @Override public boolean bindService(Intent intent, int flags, Executor executor,
                ServiceConnection callback) {
            return bindService(intent, callback, flags);
        }

        @Override public void unbindService(ServiceConnection callback) {}

        void connect(Endpoint endpoint, boolean replace) {
            InstrumentationRegistry.getInstrumentation().runOnMainSync(() -> {
                if (replace) connection.onServiceDisconnected(component);
                connection.onServiceConnected(component, endpoint);
            });
        }
    }

    private static final class Endpoint extends IProxyCache.Stub {
        final CountDownLatch registerEntered = new CountDownLatch(1);
        CountDownLatch allowRegister = new CountDownLatch(0);
        volatile boolean rejectRegistration;
        boolean disconnectOnRegister;
        boolean disconnectOnClear;
        private volatile boolean registered;
        final CountDownLatch logCleared = new CountDownLatch(1);
        boolean playbackReadyWithoutEvents;
        volatile boolean failNextLogRegistration;
        volatile boolean failNextLogClear;
        private IProxyCacheLogs logOwner;

        @Override public String setEventListener(IProxyCacheEvents listener) throws DeadObjectException {
            registerEntered.countDown();
            try {
                if (!allowRegister.await(5, TimeUnit.SECONDS)) return "Registration timed out";
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return "Registration interrupted";
            }
            if (disconnectOnRegister) throw new DeadObjectException();
            if (rejectRegistration) return "Subscription already owned";
            registered = true;
            return null;
        }

        @Override public String clearEventListener(IProxyCacheEvents listener) throws DeadObjectException {
            if (disconnectOnClear) throw new DeadObjectException();
            registered = false;
            return null;
        }

        @Override public String playbackUrl(String source) { return registered || playbackReadyWithoutEvents ? "ready" : "not registered"; }
        @Override public String startDownload(String source, long bandwidth) { return null; }
        @Override public String downloadProgress(String source) { return null; }
        @Override public String cancelDownload(String source) { return null; }
        @Override public String setMetricsIntervalMs(int intervalMs) { return null; }
        @Override public String cacheStatus(String source) { return null; }
        @Override public String clearAllCache() { return null; }
        @Override public void acknowledgeEvent(IProxyCacheEvents listener, long deliveryId) {}
        @Override public synchronized String setLogListener(String minimumLevel, IProxyCacheLogs listener)
                throws DeadObjectException {
            if (failNextLogRegistration) {
                failNextLogRegistration = false;
                throw new DeadObjectException();
            }
            if (logOwner != null) return "Log subscription already owned";
            logOwner = listener;
            return null;
        }

        @Override public synchronized String clearLogListener(IProxyCacheLogs listener)
                throws DeadObjectException {
            if (failNextLogClear) {
                failNextLogClear = false;
                throw new DeadObjectException();
            }
            if (logOwner == listener) {
                logOwner = null;
                logCleared.countDown();
            }
            return null;
        }
        @Override public void acknowledgeLog(IProxyCacheLogs listener, long deliveryId) {}
    }
}
