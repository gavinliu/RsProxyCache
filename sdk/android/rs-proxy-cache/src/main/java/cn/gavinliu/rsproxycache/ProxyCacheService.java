package cn.gavinliu.rsproxycache;

import android.app.Service;
import android.content.Intent;
import android.os.IBinder;
import android.os.RemoteCallbackList;
import android.os.RemoteException;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.json.JSONException;
import org.json.JSONObject;

/** Private bound service in :rsproxycache. Start, signing and teardown run in lifecycle order. */
public final class ProxyCacheService extends Service {
    private static final ExecutorService WORKER = Executors.newSingleThreadExecutor();
    /** Sole owner of the native event subscription: reader handles are only used on this thread. */
    private static final ScheduledExecutorService EVENTS = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "rsproxycache-events");
        thread.setDaemon(true);
        return thread;
    });
    private static final ScheduledExecutorService LOGS = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "rsproxycache-logs");
        thread.setDaemon(true);
        return thread;
    });
    private Endpoint endpoint;

    private final class Endpoint extends IProxyCache.Stub {
        volatile boolean detached;
        ProxyCacheConfig activeConfig;
        private final RemoteCallbackList<IProxyCacheEvents> eventCallbacks = new RemoteCallbackList<>();
        private IProxyCacheEvents eventOwner; // Only accessed on EVENTS.
        private long eventReader;
        private ScheduledFuture<?> eventPump;
        private long nextDeliveryId;
        private long pendingDeliveryId;
        private long skippedEvents;
        private long skippedRequests;
        private long gapTimestamp;
        private final RemoteCallbackList<IProxyCacheLogs> logCallbacks = new RemoteCallbackList<>();
        private IProxyCacheLogs logOwner; // Only accessed on LOGS.
        private long logReader;
        private ScheduledFuture<?> logPump;
        private long nextLogDeliveryId;
        private long pendingLogDeliveryId;

        @Override public String playbackUrl(String source, boolean verifyListener) {
            final byte[] encoded;
            try {
                encoded = NativeProxy.utf8(source);
            } catch (IllegalArgumentException | NullPointerException invalid) {
                NativeProxy.nativePlaybackUrl(null);
                throw invalid;
            }
            return run(true, () -> {
                if (verifyListener) {
                    NativeProxy.markListenerCheckNeeded();
                }
                return requireSource(NativeProxy.nativePlaybackUrl(encoded));
            });
        }

        @Override public String startDownload(String source, long bandwidth) {
            if (bandwidth < 0) throw new IllegalArgumentException("Negative HLS bandwidth");
            return run(true, () -> requireSource(NativeProxy.nativeDownloadStart(NativeProxy.utf8(source), bandwidth)));
        }

        @Override public String cacheStatus(String source) {
            if (source == null || source.indexOf(0) >= 0) return null;
            return run(false, () -> NativeProxy.nativeCacheStatus(NativeProxy.utf8(source)));
        }

        @Override public String clearAllCache() {
            return onWorker(() -> {
                ProxyCacheConfig config = configuration();
                byte[] directory = NativeProxy.utf8(config.directory);
                byte[] scope = NativeProxy.utf8(config.scope);
                if (activeConfig != null) {
                    NativeProxy.close();
                    activeConfig = null;
                }
                return NativeProxy.nativeClearAllCache(directory, scope);
            });
        }

        @Override public String downloadProgress(String source) {
            return run(false, () -> NativeProxy.nativeDownloadProgress(NativeProxy.utf8(source)));
        }

        @Override public String cancelDownload(String source) {
            return run(false, () -> NativeProxy.nativeDownloadCancel(NativeProxy.utf8(source)));
        }

        @Override public String setMetricsIntervalMs(int intervalMs) {
            return NativeProxy.nativeSetMetricsIntervalMs(intervalMs);
        }

        @Override public String setEventListener(IProxyCacheEvents listener) {
            if (listener == null) return "An event listener is required";
            return updateEvents(() -> {
                if (detached) return "Proxy connection closed";
                if (eventCallbacks.getRegisteredCallbackCount() != 0)
                    return "An event listener is already registered";
                // A dead client's reader may still hold events for its old subscription.
                stopEvents();
                if (!eventCallbacks.register(listener)) return "Event listener is unavailable";
                eventOwner = listener;
                eventReader = NativeProxy.nativeOpenEventReader();
                if (eventReader == 0) {
                    stopEvents();
                    return "Could not open the event subscription";
                }
                eventPump = EVENTS.scheduleWithFixedDelay(this::pumpEvents, 25, 25, TimeUnit.MILLISECONDS);
                return null;
            }, () -> clearEvents(listener));
        }

        @Override public String clearEventListener(IProxyCacheEvents listener) {
            return updateEvents(() -> {
                clearEvents(listener);
                return null;
            }, null);
        }

        @Override public void acknowledgeEvent(IProxyCacheEvents listener, long deliveryId) {
            EVENTS.execute(() -> {
                if (deliveryId != 0 && pendingDeliveryId == deliveryId && ownsEvents(listener)) {
                    pendingDeliveryId = 0;
                    pumpEvents();
                }
            });
        }

        private String updateEvents(Callable<String> change, Runnable onFailure) {
            Future<String> pending = EVENTS.submit(change);
            try {
                return pending.get(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                rollbackRegistration(pending, onFailure);
                return "Interrupted while updating the event subscription";
            } catch (ExecutionException | TimeoutException busy) {
                rollbackRegistration(pending, onFailure);
                return "Event subscription is busy";
            }
        }

        private void rollbackRegistration(Future<String> pending, Runnable rollback) {
            if (rollback != null) {
                pending.cancel(false);
                EVENTS.execute(rollback);
            }
        }

        private void clearEvents(IProxyCacheEvents listener) {
            if (ownsEvents(listener)) stopEvents();
        }

        private boolean ownsEvents(IProxyCacheEvents listener) {
            return eventOwner != null && listener != null && eventOwner.asBinder().equals(listener.asBinder());
        }

        private void stopEvents() {
            if (eventOwner != null) {
                eventCallbacks.unregister(eventOwner);
                eventOwner = null;
            }
            if (eventPump != null) {
                eventPump.cancel(false);
                eventPump = null;
            }
            if (eventReader != 0) {
                NativeProxy.nativeCloseEventReader(eventReader);
                eventReader = 0;
            }
            pendingDeliveryId = 0;
            skippedEvents = 0;
            skippedRequests = 0;
            gapTimestamp = 0;
        }

        /** Keep one Binder delivery in flight so the Rust queue can account for a slow listener. */
        private void pumpEvents() {
            if (detached || eventCallbacks.getRegisteredCallbackCount() == 0) {
                stopEvents();
                return;
            }
            if (pendingDeliveryId != 0) return;
            boolean reportGap = skippedEvents != 0 || skippedRequests != 0;
            String event = reportGap
                    ? "{\"version\":1,\"type\":\"event_gap\",\"sourceUrl\":null,\"sourceId\":null,"
                            + "\"url\":null,\"resourceId\":null,"
                            + "\"requestId\":null,\"timestampMonotonicMs\":" + gapTimestamp
                            + ",\"payload\":{\"skippedEvents\":" + skippedEvents
                            + ",\"skippedRequests\":" + skippedRequests + "}}"
                    : NativeProxy.nativePollEventReader(eventReader);
            if (event == null) return;
            long deliveryId = ++nextDeliveryId;
            try {
                eventOwner.onEvent(deliveryId, event);
                pendingDeliveryId = deliveryId;
                if (reportGap) {
                    skippedEvents = 0;
                    skippedRequests = 0;
                }
            } catch (RemoteException undelivered) {
                if (!eventOwner.asBinder().isBinderAlive()) {
                    stopEvents();
                } else if (!reportGap) {
                    recordUndeliveredEvent(event);
                }
            }
        }

        private void recordUndeliveredEvent(String event) {
            try {
                JSONObject message = new JSONObject(event);
                gapTimestamp = message.getLong("timestampMonotonicMs");
                if ("event_gap".equals(message.getString("type"))) {
                    JSONObject payload = message.getJSONObject("payload");
                    skippedEvents = payload.getLong("skippedEvents");
                    skippedRequests = payload.getLong("skippedRequests");
                    return;
                }
            } catch (JSONException malformed) {
                // Count the failed delivery even if the JSON could not be read.
            }
            skippedEvents = 1;
        }

        /** Drops the client callbacks and releases the native subscription on the event thread. */
        void closeEvents() {
            EVENTS.execute(this::stopEvents);
        }

        @Override public String setLogListener(String minimumLevel, IProxyCacheLogs listener) {
            if (listener == null) return "A log listener is required";
            if (minimumLevel == null) return "minimumLevel is required";
            final byte[] encodedLevel;
            try {
                encodedLevel = NativeProxy.utf8(minimumLevel);
            } catch (IllegalArgumentException invalid) {
                return "Invalid minimumLevel";
            }
            return updateLogs(() -> {
                if (detached) return "Proxy connection closed";
                if (logCallbacks.getRegisteredCallbackCount() != 0)
                    return "A log listener is already registered";
                stopLogs();
                if (!logCallbacks.register(listener)) return "Log listener is unavailable";
                logOwner = listener;
                logReader = NativeProxy.nativeOpenLogReader(encodedLevel);
                if (logReader == 0) {
                    stopLogs();
                    return "Invalid minimumLevel or log subscription unavailable";
                }
                logPump = LOGS.scheduleWithFixedDelay(this::pumpLogs, 25, 25, TimeUnit.MILLISECONDS);
                return null;
            }, () -> clearLogs(listener));
        }

        @Override public String clearLogListener(IProxyCacheLogs listener) {
            return updateLogs(() -> {
                clearLogs(listener);
                return null;
            }, null);
        }

        @Override public void acknowledgeLog(IProxyCacheLogs listener, long deliveryId) {
            LOGS.execute(() -> {
                if (deliveryId != 0 && pendingLogDeliveryId == deliveryId && ownsLogs(listener)) {
                    NativeProxy.nativeCommitLogDelivery(logReader);
                    pendingLogDeliveryId = 0;
                    pumpLogs();
                }
            });
        }

        private String updateLogs(Callable<String> change, Runnable onFailure) {
            Future<String> pending = LOGS.submit(change);
            try {
                return pending.get(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                rollbackLogRegistration(pending, onFailure);
                return "Interrupted while updating the log subscription";
            } catch (ExecutionException | TimeoutException busy) {
                rollbackLogRegistration(pending, onFailure);
                return "Log subscription is busy";
            }
        }

        private void rollbackLogRegistration(Future<String> pending, Runnable rollback) {
            if (rollback != null) {
                pending.cancel(false);
                LOGS.execute(rollback);
            }
        }

        private void clearLogs(IProxyCacheLogs listener) {
            if (ownsLogs(listener)) stopLogs();
        }

        private boolean ownsLogs(IProxyCacheLogs listener) {
            return logOwner != null && listener != null && logOwner.asBinder().equals(listener.asBinder());
        }

        private void stopLogs() {
            if (logOwner != null) {
                logCallbacks.unregister(logOwner);
                logOwner = null;
            }
            if (logPump != null) {
                logPump.cancel(false);
                logPump = null;
            }
            if (logReader != 0) {
                NativeProxy.nativeCloseLogReader(logReader);
                logReader = 0;
            }
            pendingLogDeliveryId = 0;
        }

        private void pumpLogs() {
            if (detached || logCallbacks.getRegisteredCallbackCount() == 0) {
                stopLogs();
                return;
            }
            if (pendingLogDeliveryId != 0) return;
            String log = NativeProxy.nativePollLogReader(logReader);
            if (log == null) return;
            long deliveryId = ++nextLogDeliveryId;
            try {
                logOwner.onLog(deliveryId, log);
                pendingLogDeliveryId = deliveryId;
            } catch (RemoteException undelivered) {
                if (!logOwner.asBinder().isBinderAlive()) {
                    stopLogs();
                }
            }
        }

        void closeLogs() {
            LOGS.execute(this::stopLogs);
        }

        private String requireSource(String result) {
            if (result == null) throw new IllegalArgumentException("Proxy unavailable or source invalid or disallowed");
            return result;
        }

        private ProxyCacheConfig configuration() {
            if (detached) throw new IllegalStateException("Proxy connection closed");
            if (!(getApplication() instanceof ProxyCacheConfig.Provider)) {
                throw new IllegalStateException("Application must implement ProxyCacheConfig.Provider");
            }
            ProxyCacheConfig config = ((ProxyCacheConfig.Provider)getApplication()).proxyCacheConfig();
            if (activeConfig != null && !activeConfig.matches(config)) {
                throw new IllegalStateException("Proxy configuration changed; release all cache clients and rebind");
            }
            return config;
        }

        private String run(boolean start, Callable<String> operation) {
            return onWorker(() -> {
                ProxyCacheConfig config = configuration();
                if (activeConfig == null && start) {
                    String error = NativeProxy.nativeStart(NativeProxy.utf8(config.directory), config.capacity,
                            NativeProxy.utf8(config.hosts), NativeProxy.utf8(config.headers),
                            NativeProxy.utf8(config.scope));
                    if (error != null) throw new IllegalStateException(error);
                    activeConfig = config;
                }
                return activeConfig == null ? null : operation.call();
            });
        }

        private String onWorker(Callable<String> work) {
            try {
                return WORKER.submit(work).get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while opening proxy");
            } catch (ExecutionException e) {
                if (e.getCause() instanceof RuntimeException) throw (RuntimeException)e.getCause();
                throw new IllegalStateException("Native proxy unavailable");
            }
        }
    }

    @Override public IBinder onBind(Intent intent) {
        endpoint = new Endpoint();
        return endpoint;
    }

    private void detach() {
        Endpoint old = endpoint;
        if (old == null) return;
        if (old.detached) return;
        old.detached = true;
        old.closeEvents();
        old.closeLogs();
        WORKER.execute(() -> {
            if (old.activeConfig != null) {
                NativeProxy.close();
                old.activeConfig = null;
            }
        });
    }

    @Override public boolean onUnbind(Intent intent) {
        detach();
        return true;
    }

    @Override public void onRebind(Intent intent) {
        endpoint.detached = false;
    }

    @Override public void onDestroy() {
        detach();
        super.onDestroy();
    }
}
