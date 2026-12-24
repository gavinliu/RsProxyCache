#include <jni.h>
#include <stdint.h>
#include <string.h>

extern char *rpc_start(const char *, uint64_t, const char *, const char *, const char *);
extern char *rpc_playback_url(const char *);
extern char *rpc_download_start(const char *, uint64_t);
extern char *rpc_download_progress(const char *);
extern char *rpc_cache_status(const char *);
extern char *rpc_clear_all_cache(const char *, const char *);
extern char *rpc_download_cancel(const char *);
extern void rpc_close(void);
extern void rpc_mark_listener_check_needed(void);
extern void rpc_free_string(char *);

extern char *rpc_set_metrics_interval_ms(uint32_t);
extern void *rpc_open_event_reader(void);
extern char *rpc_poll_event_reader(void *);
extern void rpc_close_event_reader(void *);
extern void *rpc_open_log_reader(const char *);
extern char *rpc_poll_log_reader(void *);
extern void rpc_commit_log_delivery(void *);
extern void rpc_close_log_reader(void *);

/* Rust returns standard UTF-8. NewStringUTF only accepts modified UTF-8 and
 * rejects supplementary characters, so decode through String(byte[], UTF-8). */
static jstring java_string(JNIEnv *env, char *value) {
    if (!value) return NULL;
    jstring result = NULL;
    jsize length = (jsize)strlen(value);
    jbyteArray bytes = (*env)->NewByteArray(env, length);
    if (bytes) {
        (*env)->SetByteArrayRegion(env, bytes, 0, length, (const jbyte *)value);
        jclass class = (*env)->FindClass(env, "java/lang/String");
        jstring charset = (*env)->NewStringUTF(env, "UTF-8");
        if (class && charset) {
            jmethodID constructor =
                    (*env)->GetMethodID(env, class, "<init>", "([BLjava/lang/String;)V");
            if (constructor) {
                result = (jstring)(*env)->NewObject(env, class, constructor, bytes, charset);
            }
        }
        if (class) (*env)->DeleteLocalRef(env, class);
        if (charset) (*env)->DeleteLocalRef(env, charset);
        (*env)->DeleteLocalRef(env, bytes);
    }
    rpc_free_string(value);
    return result;
}

JNIEXPORT jstring JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeStart(
        JNIEnv *env, jclass type, jbyteArray directory, jlong capacity, jbyteArray hosts,
        jbyteArray headers, jbyteArray scope) {
    jbyte *path = (*env)->GetByteArrayElements(env, directory, NULL);
    if (!path) return NULL;
    jbyte *list = (*env)->GetByteArrayElements(env, hosts, NULL);
    jbyte *extra = headers ? (*env)->GetByteArrayElements(env, headers, NULL) : NULL;
    jbyte *label = scope ? (*env)->GetByteArrayElements(env, scope, NULL) : NULL;
    char *error = NULL;
    if (list) {
        error = rpc_start((const char *)path, (uint64_t)capacity, (const char *)list,
                          (const char *)extra, (const char *)label);
    }
    if (label) (*env)->ReleaseByteArrayElements(env, scope, label, JNI_ABORT);
    if (extra) (*env)->ReleaseByteArrayElements(env, headers, extra, JNI_ABORT);
    if (list) (*env)->ReleaseByteArrayElements(env, hosts, list, JNI_ABORT);
    (*env)->ReleaseByteArrayElements(env, directory, path, JNI_ABORT);
    return java_string(env, error);
}

JNIEXPORT jstring JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativePlaybackUrl(
        JNIEnv *env, jclass type, jbyteArray source) {
    if (!source) return java_string(env, rpc_playback_url(NULL));
    jbyte *bytes = (*env)->GetByteArrayElements(env, source, NULL);
    if (!bytes) return NULL;
    char *url = rpc_playback_url((const char *)bytes);
    (*env)->ReleaseByteArrayElements(env, source, bytes, JNI_ABORT);
    return java_string(env, url);
}

JNIEXPORT void JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_close(JNIEnv *env, jclass type) {
    rpc_close();
}

JNIEXPORT void JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_markListenerCheckNeeded(
        JNIEnv *env, jclass type) {
    rpc_mark_listener_check_needed();
}

JNIEXPORT jstring JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeClearAllCache(
        JNIEnv *env, jclass type, jbyteArray directory, jbyteArray scope) {
    if (!directory) return NULL;
    jbyte *path = (*env)->GetByteArrayElements(env, directory, NULL);
    if (!path) return NULL;
    jbyte *label = scope ? (*env)->GetByteArrayElements(env, scope, NULL) : NULL;
    char *error = (!scope || label) ? rpc_clear_all_cache((const char *)path, (const char *)label) : NULL;
    if (label) (*env)->ReleaseByteArrayElements(env, scope, label, JNI_ABORT);
    (*env)->ReleaseByteArrayElements(env, directory, path, JNI_ABORT);
    return java_string(env, error);
}

JNIEXPORT jstring JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeDownloadStart(
        JNIEnv *env, jclass type, jbyteArray source, jlong bandwidth) {
    jbyte *bytes = (*env)->GetByteArrayElements(env, source, NULL);
    if (!bytes) return NULL;
    char *result = rpc_download_start((const char *)bytes, (uint64_t)bandwidth);
    (*env)->ReleaseByteArrayElements(env, source, bytes, JNI_ABORT);
    return java_string(env, result);
}

static jstring source_call(JNIEnv *env, jbyteArray source, char *(*operation)(const char *)) {
    jbyte *bytes = (*env)->GetByteArrayElements(env, source, NULL);
    if (!bytes) return NULL;
    char *result = operation((const char *)bytes);
    (*env)->ReleaseByteArrayElements(env, source, bytes, JNI_ABORT);
    return java_string(env, result);
}

JNIEXPORT jstring JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeCacheStatus(
        JNIEnv *env, jclass type, jbyteArray source) {
    return source_call(env, source, rpc_cache_status);
}

JNIEXPORT jstring JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeDownloadProgress(
        JNIEnv *env, jclass type, jbyteArray source) {
    return source_call(env, source, rpc_download_progress);
}

JNIEXPORT jstring JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeDownloadCancel(
        JNIEnv *env, jclass type, jbyteArray source) {
    return source_call(env, source, rpc_download_cancel);
}

JNIEXPORT jstring JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeSetMetricsIntervalMs(
        JNIEnv *env, jclass type, jint interval_ms) {
    return java_string(env, rpc_set_metrics_interval_ms((uint32_t)interval_ms));
}

JNIEXPORT jlong JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeOpenEventReader(
        JNIEnv *env, jclass type) {
    return (jlong)(uintptr_t)rpc_open_event_reader();
}

JNIEXPORT jstring JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativePollEventReader(
        JNIEnv *env, jclass type, jlong reader) {
    return java_string(env, rpc_poll_event_reader((void *)(uintptr_t)reader));
}

JNIEXPORT void JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeCloseEventReader(
        JNIEnv *env, jclass type, jlong reader) {
    rpc_close_event_reader((void *)(uintptr_t)reader);
}

JNIEXPORT jlong JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeOpenLogReader(
        JNIEnv *env, jclass type, jbyteArray minimum_level) {
    if (!minimum_level) return 0;
    jbyte *bytes = (*env)->GetByteArrayElements(env, minimum_level, NULL);
    if (!bytes) return 0;
    void *reader = rpc_open_log_reader((const char *)bytes);
    (*env)->ReleaseByteArrayElements(env, minimum_level, bytes, JNI_ABORT);
    return (jlong)(uintptr_t)reader;
}

JNIEXPORT jstring JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativePollLogReader(
        JNIEnv *env, jclass type, jlong reader) {
    return java_string(env, rpc_poll_log_reader((void *)(uintptr_t)reader));
}

JNIEXPORT void JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeCommitLogDelivery(
        JNIEnv *env, jclass type, jlong reader) {
    rpc_commit_log_delivery((void *)(uintptr_t)reader);
}

JNIEXPORT void JNICALL Java_cn_gavinliu_rsproxycache_NativeProxy_nativeCloseLogReader(
        JNIEnv *env, jclass type, jlong reader) {
    rpc_close_log_reader((void *)(uintptr_t)reader);
}
