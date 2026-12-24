package cn.gavinliu.rsproxycache;

import cn.gavinliu.rsproxycache.IProxyCacheEvents;
import cn.gavinliu.rsproxycache.IProxyCacheLogs;

interface IProxyCache {
    String playbackUrl(String source);
    String startDownload(String source, long bandwidth);
    @nullable String downloadProgress(String source);
    @nullable String cancelDownload(String source);
    @nullable String setMetricsIntervalMs(int intervalMs);
    @nullable String setEventListener(IProxyCacheEvents listener);
    @nullable String clearEventListener(IProxyCacheEvents listener);
    @nullable String cacheStatus(@nullable String source);
    oneway void acknowledgeEvent(IProxyCacheEvents listener, long deliveryId);
    @nullable String setLogListener(String minimumLevel, IProxyCacheLogs listener);
    @nullable String clearLogListener(IProxyCacheLogs listener);
    oneway void acknowledgeLog(IProxyCacheLogs listener, long deliveryId);
    oneway void markListenerCheckNeeded();
    @nullable String clearAllCache();
}
