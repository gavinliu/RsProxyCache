#pragma once
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* NULL means success. Release any returned error with rpc_free_string.
 * headers_json is an optional JSON object keyed by explicit HTTPS origin
 * ("https://host" or "https://host:port"), each value an object of fixed
 * headers; pass NULL to configure none. cache_scope is a non-sensitive label
 * bound to the cache directory, required when headers are configured; pass
 * NULL for the empty scope. */
char * _Nullable rpc_start(const char * _Nonnull directory, uint64_t capacity,
                           const char * _Nonnull hosts,
                           const char * _Nullable headers_json,
                           const char * _Nullable cache_scope);
/* NULL means the proxy is unavailable or the source is invalid or disallowed. */
char * _Nullable rpc_playback_url(const char * _Nonnull source);
/* Returns JSON with complete and sourceId, or NULL if the status is unavailable.
 * Query using the original source URL. Free the result with rpc_free_string. */
char * _Nullable rpc_cache_status(const char * _Nonnull source);
/* Download calls return JSON owned by the caller. Free it with rpc_free_string. */
/* Pass zero bandwidth to select the default HLS variant. */
char * _Nullable rpc_download_start(const char * _Nonnull source, uint64_t bandwidth);
char * _Nullable rpc_download_progress(const char * _Nonnull source);
char * _Nullable rpc_download_cancel(const char * _Nonnull source);
typedef void (*rpc_event_callback)(const char * _Nonnull event_json,
                                   void * _Nullable context);
typedef void (*rpc_event_cleared_callback)(void * _Nullable context);

/* NULL means success. Free errors with rpc_free_string. The single listener
 * persists across rpc_close. Callbacks are serial on an SDK thread; copy
 * event_json before returning if you need it later. */
char * _Nullable rpc_set_event_callback(rpc_event_callback _Nonnull callback,
                                       void * _Nullable context);

/* Drops pending events and notifies after any in-flight callback returns.
 * Completion can run inline when there is no listener. The caller can release
 * the old context at completion. Never synchronously wait in an event callback. */
void rpc_clear_event_callback(rpc_event_cleared_callback _Nullable on_cleared,
                              void * _Nullable completion_context);
typedef void (*rpc_log_callback)(const char * _Nonnull log_json,
                                 void * _Nullable context);
typedef void (*rpc_log_cleared_callback)(void * _Nullable context);

/* NULL means success. Free errors with rpc_free_string. minimum_level accepts
 * "ERROR", "WARN", "INFO", or "DEBUG". The single listener persists across
 * rpc_close. Callbacks are serial on an SDK thread; copy log_json before
 * returning if you need it later. */
char * _Nullable rpc_set_log_callback(const char * _Nonnull minimum_level,
                                      rpc_log_callback _Nonnull callback,
                                      void * _Nullable context);

/* Drops pending logs and notifies after any in-flight callback returns.
 * Completion can run inline when there is no listener. The caller can release
 * the old context at completion. Never synchronously wait in a log callback. */
void rpc_clear_log_callback(rpc_log_cleared_callback _Nullable on_cleared,
                            void * _Nullable completion_context);
/* Select 500 or 1000 ms for new requests. NULL means success.
 * The default is 1000 ms. Free errors with rpc_free_string. */
char * _Nullable rpc_set_metrics_interval_ms(uint32_t interval_ms);
/* Suspend the loopback TCP listener without closing the cache or runtime
 * (e.g. before iOS app suspension). Safe to call when stopped or already suspended. */
void rpc_suspend_listener(void);
/* Ensure the loopback TCP listener is accepting connections, probing and
 * rebinding if suspended or unhealthy. NULL means success or proxy not started.
 * Free errors with rpc_free_string. */
char * _Nullable rpc_resume_listener(void);
/* Mark the listener to be health-checked on the next playback URL request. */
void rpc_mark_listener_check_needed(void);
void rpc_close(void);
/* Clear one stopped cache scope. NULL scope means unscoped. Free errors with rpc_free_string. */
char * _Nullable rpc_clear_all_cache(const char * _Nonnull directory,
                                     const char * _Nullable scope);
void rpc_free_string(char * _Nullable value);

#ifdef __cplusplus
}
#endif
