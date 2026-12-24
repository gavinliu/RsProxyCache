import { ApplicationStateChangeCallback, common } from '@kit.AbilityKit';
import { backgroundTaskManager } from '@kit.BackgroundTasksKit';
import rpc from 'librsproxycache_napi.so';

export type EventListener = (eventJson: string) => void;
export type EventClearedListener = () => void;
export type LogLevel = 'ERROR' | 'WARN' | 'INFO' | 'DEBUG';
export type LogListener = (logJson: string) => void;
export type LogClearedListener = () => void;

/** Process-wide proxy. Perform startup and shutdown off the UI thread. */
export class ProxyCache {
  private static appContext: common.ApplicationContext | null = null;
  private static lifecycleCallback: ApplicationStateChangeCallback | null = null;
  private static suspendDelayId: number | null = null;

  private constructor() {}

  /**
   * Opt-in acceptance logging (OHOS). Sends the proxy's DEBUG logs and above
   * to hilog (tag RpcProxy) alongside any registered log callback.
   */
  static enableAcceptanceLog(): void {
    rpc.enableAcceptanceLog();
  }

  /**
   * Starts the proxy. originHeaders optionally binds fixed headers to explicit
   * HTTPS origins ("https://host" or "https://host:port"); every request and
   * redirect hop is re-matched, and plain HTTP or unbound targets receive none
   * of them. Values may be credentials; keep them out of logs. Headers managed
   * by the proxy (Host, Range, Accept-Encoding, conditional and hop-by-hop
   * headers) are rejected.
   *
   * cacheScope is a non-sensitive label (for example an account id) bound to
   * the cache directory; it is required when originHeaders is non-empty.
   * Reusing a directory under a different scope fails startup instead of
   * serving content fetched under previous credentials.
   */
  static start(cacheDirectory: string, capacityBytes: number, originHosts: string[],
               originHeaders?: Record<string, Record<string, string>>, cacheScope?: string): void {
    if (capacityBytes < 0) {
      throw new Error('Negative cache capacity');
    }
    for (const host of originHosts) {
      if (host.includes(',')) {
        throw new Error('Expected individual hosts');
      }
    }
    const headers: string = JSON.stringify(originHeaders ?? {});
    const error: string | null =
      rpc.start(cacheDirectory, capacityBytes, originHosts.join(','), headers, cacheScope ?? '');
    if (error !== null) {
      throw new Error(error);
    }
  }

  static playbackUrl(source: string): string {
    const url: string | null = rpc.playbackUrl(source);
    if (url === null) {
      throw new Error('Proxy unavailable or source invalid or disallowed');
    }
    return url;
  }

  /** Queries the published cache for a source URL. Call off the UI thread. */
  static cacheStatus(source: string): string | null {
    return rpc.cacheStatus(source);
  }

  /**
   * Registers process-wide foreground/background lifecycle observers on the
   * application context so the local listener suspends cleanly when background
   * time expires and re-verifies on foreground return. Must be called on the
   * UI/Ability thread; pair with detachLifecycle() on the same thread because
   * ArkTS Worker/TaskPool threads do not share heap state with the UI thread.
   */
  static attachLifecycle(context: common.Context): void {
    const appContext = context.getApplicationContext();
    if (ProxyCache.lifecycleCallback !== null && ProxyCache.appContext === appContext) {
      return;
    }
    ProxyCache.detachLifecycle();
    const callback: ApplicationStateChangeCallback = {
      onApplicationForeground(): void {
        ProxyCache.onForeground();
      },
      onApplicationBackground(): void {
        ProxyCache.onBackground();
      }
    };
    appContext.on('applicationStateChange', callback);
    ProxyCache.appContext = appContext;
    ProxyCache.lifecycleCallback = callback;
  }

  /** Unregisters lifecycle observers from the current ArkTS thread. */
  static detachLifecycle(): void {
    if (ProxyCache.appContext !== null && ProxyCache.lifecycleCallback !== null) {
      try {
        ProxyCache.appContext.off('applicationStateChange', ProxyCache.lifecycleCallback);
      } catch (_err) {
      }
    }
    ProxyCache.appContext = null;
    ProxyCache.lifecycleCallback = null;
    ProxyCache.endSuspendDelay();
  }

  private static onBackground(): void {
    if (ProxyCache.suspendDelayId === null) {
      try {
        const info = backgroundTaskManager.requestSuspendDelay('RsProxyCache', () => {
          rpc.suspendListener();
          ProxyCache.endSuspendDelay();
        });
        ProxyCache.suspendDelayId = info.requestId;
      } catch (_err) {
        rpc.suspendListener();
      }
    }
  }

  private static onForeground(): void {
    ProxyCache.endSuspendDelay();
    rpc.markListenerCheckNeeded();
  }

  private static endSuspendDelay(): void {
    const id = ProxyCache.suspendDelayId;
    if (id === null) {
      return;
    }
    ProxyCache.suspendDelayId = null;
    try {
      backgroundTaskManager.cancelSuspendDelay(id);
    } catch (_err) {
    }
  }

  static close(): void {
    ProxyCache.detachLifecycle();
    rpc.close();
  }

  /** Clears the specified scope after closing the proxy. Call off the UI thread. */
  static clearAllCache(cacheDirectory: string, cacheScope?: string): void {
    const error: string | null = rpc.clearAllCache(cacheDirectory, cacheScope ?? '');
    if (error !== null) {
      throw new Error(error);
    }
  }

  private static eventTimer: number | undefined;
  private static clearingEvents: boolean = false;
  private static logTimer: number | undefined;
  private static clearingLogs: boolean = false;

  /** Sets the reporting interval for new requests. Accepts 500 or 1000 ms. */
  static setMetricsIntervalMs(intervalMs: number): void {
    const error: string | null = rpc.setMetricsIntervalMs(intervalMs);
    if (error !== null) {
      throw new Error(error);
    }
  }

  /** Register before start if startup errors are needed. Callbacks run in this ArkTS environment. */
  static setEventListener(listener: EventListener): void {
    if (ProxyCache.eventTimer !== undefined || ProxyCache.clearingEvents) {
      throw new Error('An event listener is already registered or clearing');
    }
    rpc.openEventReader();
    try {
      const timer: number = setInterval(() => {
        for (let i: number = 0; i < 32; i++) {
          if (ProxyCache.clearingEvents || ProxyCache.eventTimer !== timer) {
            return;
          }
          const eventJson: string | null = rpc.pollEventReader();
          if (eventJson === null) {
            return;
          }
          try {
            listener(eventJson);
          } catch (error) {
            console.warn('RsProxyCache event listener threw an exception');
          }
        }
      }, 25);
      ProxyCache.eventTimer = timer;
    } catch (error) {
      rpc.closeEventReader();
      throw new Error('Could not start the event dispatcher');
    }
  }

  /** Call from the registering ArkTS environment. Completion follows the current callback. */
  static clearEventListener(onCleared?: EventClearedListener): void {
    rpc.assertEventReaderOwner();
    const timer: number | undefined = ProxyCache.eventTimer;
    if (timer !== undefined) {
      ProxyCache.clearingEvents = true;
      clearInterval(timer);
      ProxyCache.eventTimer = undefined;
      setTimeout(() => {
        rpc.closeEventReader();
        ProxyCache.clearingEvents = false;
        if (onCleared !== undefined) {
          onCleared();
        }
      }, 0);
    } else if (onCleared !== undefined) {
      setTimeout(() => onCleared(), 0);
    }
  }

  /** Register before start if startup logs are needed. Callbacks run in this ArkTS environment. */
  static setLogListener(minimumLevel: LogLevel, listener: LogListener): void {
    if (ProxyCache.logTimer !== undefined || ProxyCache.clearingLogs) {
      throw new Error('A log listener is already registered or clearing');
    }
    rpc.openLogReader(minimumLevel);
    try {
      const timer: number = setInterval(() => {
        for (let i: number = 0; i < 32; i++) {
          if (ProxyCache.clearingLogs || ProxyCache.logTimer !== timer) {
            return;
          }
          const logJson: string | null = rpc.pollLogReader();
          if (logJson === null) {
            return;
          }
          try {
            listener(logJson);
          } catch (error) {
            console.warn('RsProxyCache log listener threw an exception');
          }
        }
      }, 25);
      ProxyCache.logTimer = timer;
    } catch (error) {
      rpc.closeLogReader();
      throw new Error('Could not start the log dispatcher');
    }
  }

  /** Call from the registering ArkTS environment. Completion follows the current callback. */
  static clearLogListener(onCleared?: LogClearedListener): void {
    rpc.assertLogReaderOwner();
    const timer: number | undefined = ProxyCache.logTimer;
    if (timer !== undefined) {
      ProxyCache.clearingLogs = true;
      clearInterval(timer);
      ProxyCache.logTimer = undefined;
      setTimeout(() => {
        rpc.closeLogReader();
        ProxyCache.clearingLogs = false;
        if (onCleared !== undefined) {
          onCleared();
        }
      }, 0);
    } else if (onCleared !== undefined) {
      setTimeout(() => onCleared(), 0);
    }
  }

  /** Starts or joins an offline cache task and returns its JSON status. */
  static startDownload(source: string, bandwidth: number): string {
    if (bandwidth < 0) {
      throw new Error('Negative HLS bandwidth');
    }
    const status: string | null = rpc.downloadStart(source, bandwidth);
    if (status === null) {
      throw new Error('Proxy unavailable or source invalid or disallowed');
    }
    return status;
  }

  /** Returns the task's JSON status, or null if there is no task. */
  static downloadProgress(source: string): string | null {
    return rpc.downloadProgress(source);
  }

  /** Requests cancellation and returns the current JSON status, or null if there is no task. */
  static cancelDownload(source: string): string | null {
    return rpc.downloadCancel(source);
  }
}
