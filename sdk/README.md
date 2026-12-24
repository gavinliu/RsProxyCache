# RsProxyCache SDK

[移动端 SDK 的日志接入与分发决策](../docs/adr/0012-mobile-sdk-distribution-and-logging.md) · [移动端监听器生命周期与探活重建](../docs/adr/0013-mobile-listener-lifecycle.md)

移动端 SDK 共用 Rust 的按需播放缓存，支持单文件 MP4 和 HLS 点播。Android 的播放器绑定同一个 App 私有 Service。iOS 和 HarmonyOS 在宿主进程内运行代理。请使用 App 私有缓存目录，并将所有重定向目标纳入源站白名单。`originHosts` 支持精确主机名、`*.example.com` 子域通配（不含裸域），或单独一个 `*` 放行全部主机。内嵌代理按实例校验播放地址的签名。具体语义见[主 README](../README.md#启动)。

在后台线程进行代理启停。启动成功后才生成代理播放地址，并直接把返回值交给播放器。代理重启后用原始源地址重新生成地址。源地址和代理播放地址可能包含凭据，应避免写入日志。

明确指定首尾的 Range 只回源所请求的区间或其中缺失的部分。开放区间和无 Range 的播放请求沿用单流读取，播放器断开时停止读取。播放器主动缓冲以及 HTTP/TCP 在途数据仍会产生流量。播放到末尾可以自然收齐整个文件。HLS 只读取播放器实际请求的列表、分片和密钥。 三端 SDK 默认按需播放，也可以由宿主显式发起离线下载。播放器读取完整视频后，符合条件的缓存仍可发布为本地可播放文件。

## 播放事件和统计

[设计决策与统计口径](../docs/adr/0011-playback-events-and-metrics.md)

在获取代理播放地址前注册监听器。事件采用同一份 JSON，包含代理请求、
回源、重定向、错误、请求终态，以及回源和本地缓存读取的字节统计。
通过 `requestId` 关联一次请求。`sourceId` 标识播放入口，`resourceId` 标识实际请求的资源。
同一原始地址在同一缓存进程内使用相同的资源标识，进程重启后会重新生成。
`sourceUrl`、`url` 和重定向地址只包含源站的协议、主机和端口，省略路径、查询参数、片段和用户信息。
iOS 和 HarmonyOS 的监听器属于进程，注册可早于 `start` 并跨 `close` 保留。
Android 的监听器属于一个 `ProxyCacheClient` 绑定，由缓存进程采集后经 Binder 转发。

| 平台 | 注册 | 注销 | 派发线程 |
|---|---|---|---|
| iOS CocoaPods | `client.setEventListener(_:callbackQueue:)` | `client.clearEventListener(completion:)` | 指定队列或 SDK 专用线程 |
| iOS C 接口 | `rpc_set_event_callback(callback, context)` | `rpc_clear_event_callback(on_cleared, completion_context)` | SDK 专用线程 |
| Android | `client.setEventListener(listener)` | `client.clearEventListener()` | 客户端 Binder 线程 |
| HarmonyOS | `ProxyCache.setEventListener(listener)` | `ProxyCache.clearEventListener(onCleared)` | 注册监听的 ArkTS 环境 |

重复注册会报错。Android 的注册与注销同步生效：`setEventListener` 返回时订阅已就位，`clearEventListener` 返回时订阅已释放。
Android 同一时间只有一个绑定持有订阅，其余注册请求报错。清除监听或关闭持有者都会释放订阅，
其他仍绑定的客户端可以接手。注销会拦截已排队的旧回调，已经开始的回调可以执行完毕。
主线程调用 `close()` 会在后台释放监听。需要等到释放后再注册时，从工作线程调用 `close()`
或 `clearEventListener()`。缓存进程重连后，客户端先尝试恢复订阅，再放行等待中的调用。
若恢复失败，可用 `getEventSubscriptionError()` 获取原因，然后重新注册。
iOS 和 HarmonyOS 注销会丢弃排队事件。使用 iOS C 接口、未指定队列的 iOS CocoaPods 回调或 HarmonyOS 回调时，
注销完成通知会等待在途回调返回。指定 iOS 回调队列时，已开始的业务回调可在完成通知后继续运行。
收到完成通知后可替换监听器。各端均可从监听回调发起注销，无需同步等待完成。
iOS C 接口如需留存事件 JSON，应在回调返回前复制。宿主管理回调 context，在注销完成后释放。
注册返回的错误字符串用 `rpc_free_string` 释放。没有监听器时，iOS 注销完成回调可能同步执行。
HarmonyOS 要求在注册监听器的 ArkTS 环境中调用注销。从其他 Worker 调用时会抛出异常，
也不会调用完成回调。
Android 在回调返回并确认后发送下一条。HarmonyOS 每轮最多派发 32 条，两端空闲时每 25 ms 检查一次。

队列为已接纳请求保留开始、错误和终态的空间。消费过慢时会收到 `event_gap`。
`payload.skippedEvents` 是跳过的独立事件数量，包含 Android 桥接转发失败的事件。`payload.skippedRequests` 是
因队列容量不足而未接纳的新请求数量。

监听回调应尽快返回，解析、日志和上报交给后台任务。Rust 队列合并同一 `requestId`、同一类型
尚未派发的字节事件。进度取最新的 `totalBytes`，合并后的 `deltaBytes` 为这批更新的增量之和，
`bytesPerSecond` 为最新采样速率。默认统计周期为 1000 ms。

收到 `event_gap` 后，可在后台用当前关注的源地址补查已发布缓存。Android 调用
`client.cacheStatus(source)`，HarmonyOS 调用 `ProxyCache.cacheStatus(source)`，
iOS CocoaPods 调用 `client.cacheStatus(for: source)`（Objective-C 为 `cacheStatusForSource:`），
iOS C 接口调用 `rpc_cache_status(source)` 并用 `rpc_free_string` 释放结果。三端返回 JSON，
`complete` 表示缓存是否完成，`sourceId` 可用于关联事件。查询不可用、源地址无效或不在白名单时返回空值。
HLS 的完成状态取决于本地已发布播放列表及它引用的资源。`request_finished` 的范围是一次代理请求。

| 事件 `type` | `payload` 主要字段 |
|---|---|
| `request_started` | `method`、`category`、`range` |
| `origin_response` | 一次回源的 `url`、`httpStatus`、`hop`、`originAttemptId`、`headersElapsedMs` 和分阶段耗时 |
| `origin_timing_failed` | 响应头前失败的 `url`、`hop`、`originAttemptId`、`stage`、`timedOut`、`elapsedMs` 和分阶段耗时 |
| `origin_first_byte` | 首次读取非空回源响应体的 `url`、`hop`、`originAttemptId`、`firstByteElapsedMs` |
| `redirect` | `httpStatus`、`hop`、`fromUrl`、`toUrl`、`targetHost`、`allowed` |
| `response` | 代理返回的 `httpStatus`、`contentLength`、`contentRange`、`contentType`、`headersElapsedMs`、`originBodyElapsedMs` |
| `origin_bytes` | `deltaBytes`、`totalBytes`、`bytesPerSecond` |
| `local_bytes` | `deltaBytes`、`totalBytes` |
| `error` | `operation`、`code`、`stage`、`httpStatus`、`retryable`、`elapsedMs`，以及可用的读体耗时 |
| `request_finished` | `reason`、`elapsedMs`、`bodyElapsedMs`、`originBodyElapsedMs`、`originBytes`、`localBytes` |
| `event_gap` | `skippedEvents`、`skippedRequests` |

`origin_host_denied` 表示域名不在白名单，`origin_address_denied` 表示解析地址不允许。
源站返回 4xx/5xx 时使用 `origin_http_error`，代理自身返回 HTTP 错误且无更具体的错误码时使用
`http_error`。播放地址参数无效时使用 `invalid_source_url`，代理未启动或停止时使用 `proxy_unavailable`。
`playback_url` 错误事件的 `requestId` 和 `httpStatus` 均为 `null`。

回源速率单位为字节/秒，耗时单位为毫秒。`originBodyElapsedMs` 是等待回源响应体的累计耗时，
`bodyElapsedMs` 从代理响应头就绪开始计时。终态和失败事件提供当时的累计值。响应事件只包含
在响应头就绪前已记录的回源读体耗时。未读取回源响应体时，`originBodyElapsedMs` 为 `null`。

`originAttemptId` 在同一 `requestId` 内从 1 开始递增，用于关联同一次回源的响应头和首字节。
`hop` 从 0 开始，每次重定向递增。回源阶段耗时包括 `dnsElapsedMs`（等待系统解析），
`tcpElapsedMs`（尝试连接已批准地址），`tlsElapsedMs`（TLS 握手）和
`requestHeadersElapsedMs`（HTTP 请求至响应头就绪）。未执行的阶段为 `null`，例如 IP 字面量
跳过 DNS，HTTP 跳过 TLS。系统可能从缓存返回 DNS 结果，耗时不足 1 ms 时为 0。

回源失败的 `stage` 为 `dns`、`address_filter`、`tcp`、`tls` 或 `request_headers`。
失败或超时的活动阶段记录截至失败的耗时。`headersElapsedMs` 和 `firstByteElapsedMs`
均从该次回源开始计时。实际读到响应体才发送首字节事件，纯缓存命中不产生回源事件。

默认每 1000 ms 汇总一次字节统计。
Android 调用 `client.setMetricsIntervalMs(500)`，HarmonyOS 调用 `ProxyCache.setMetricsIntervalMs(500)`，
iOS CocoaPods 调用 `client.setMetricsIntervalMs(500)`，iOS C 接口调用 `rpc_set_metrics_interval_ms(500)`。
这会将新请求改为每 500 ms 汇总。传 1000 恢复默认值。
iOS 和 HarmonyOS 的配置跨 `close` 保留，Android 的配置属于缓存进程并在重新连接后由客户端重新应用。
正在处理的请求沿用开始时的周期。iOS C 接口注册或配置返回的错误字符串
由调用方通过 `rpc_free_string` 释放。

## 诊断日志

要接收启动日志，请在启动代理前订阅。日志级别支持 `ERROR`、`WARN`、`INFO`、`DEBUG`，
订阅级别包含该级别及更严重的日志。每个代理进程只允许一个日志监听器。

| 平台 | 注册 | 注销 |
|---|---|---|
| iOS CocoaPods | `client.setLogListener(minimumLevel:callbackQueue:listener:)` | `client.clearLogListener(completion:)` |
| iOS C 接口 | `rpc_set_log_callback(minimum_level, callback, context)` | `rpc_clear_log_callback(on_cleared, completion_context)` |
| Android | `client.setLogListener(minimumLevel, listener)` | `client.clearLogListener()` |
| HarmonyOS | `ProxyCache.setLogListener(minimumLevel, listener)` | `ProxyCache.clearLogListener(onCleared)` |

日志是独立的 JSON 流。`version` 当前为 1，`timestampMs` 为 Unix 毫秒时间戳。
其余字段包括 `level`、`tag`、`code`、`message`，以及可为空的
`requestId`、`sourceUrl`、`url`、`host` 和 `errorCode`。队列积压时优先保留警告和错误，
丢弃计数会附在随后交付的日志消息中。iOS 和 HarmonyOS 的日志注销时机与事件回调相同。
Android 的注册与注销应在工作线程调用，日志在客户端 Binder 线程交付，
Service 重连时会尝试恢复订阅。恢复失败的原因可通过 `getLogSubscriptionError()` 查询。

## 前后台生命周期与监听探活

[设计决策与探活协议](../docs/adr/0013-mobile-listener-lifecycle.md)

Rust 核心将回环监听器的生命周期与代理实例（缓存索引、磁盘锁、签名密钥与运行时）解耦：当监听已挂起、被标记需检查，或距离上次绑定/成功探活已满 30 秒时，取址 `playbackUrl` 会先通过随机 nonce（`X-Rpc-Probe`）发起 `HEAD /__rpc_probe` 挑战-响应探活（250 ms 超时）并校验实例 HMAC 签名；健康则继续复用原端口，失效或已挂起则自动热重建监听并分配新端口，无须重启代理实例。

| 平台 | 生命周期接入 | 退后台行为 | 回前台与取址行为 |
|---|---|---|---|
| iOS CocoaPods | `RsProxyCacheClient.shared` 自动监听 `UIApplication` | 申请后台任务宽限，到期前挂起本地监听 | 结束宽限并探活/重建；`playbackUrl(for:)` 按需兜底 |
| iOS C 接口 | 宿主按需在后台线程调用 C 函数 | 到期前调用 `rpc_suspend_listener()` | 调用 `rpc_resume_listener()` 或 `rpc_mark_listener_check_needed()` |
| Android | `ProxyCacheClient` 自动注册进程级 `ForegroundMonitor`（`ComponentCallbacks2` + `ActivityLifecycleCallbacks`） | 不挂起 `:rsproxycache` 监听（保障后台下载与跨进程共享） | 标记前台代际，由下次 `playbackUrl()` 在同一 Service 工作任务内先标记后取址；30 秒闲置后自动探活 |
| HarmonyOS | 在 UI/Ability 线程配对调用 `ProxyCache.attachLifecycle(context)` / `detachLifecycle()` | 申请 `requestSuspendDelay`，到期或申请失败时挂起本地监听 | 取消宽限并标记探活；`playbackUrl()` 按需重建端口 |

监听器热重建后端口会发生变化，此前签发的旧代理播放地址随之失效。宿主在退后台恢复或重新起播时，应始终使用源地址重新调用 `playbackUrl` 获取最新代理播放地址。

## Android

在 Android Studio 打开 [sdk/android](android)。Gradle 根工程包含两个模块。

- `:app` 是可直接运行的示例。输入 HTTP(S) MP4 或 HLS 点播地址，点击 **Play through proxy**。无 `.m3u8` 后缀时可勾选 **Force HLS**。跨域重定向或 HLS 资源跨域时，在 **Additional origin hosts** 中以逗号分隔填写额外主机名。
- `:rs-proxy-cache` 是 Android library。示例通过 `implementation project(':rs-proxy-cache')` 直接依赖该模块。Gradle 构建时会编译 Rust 和 JNI，并将原生库打包到 APK 和 AAR。

示例中的 **Browse cache files** 可打开 App 私有缓存目录，逐级浏览文件名和大小。点击 **Refresh** 可查看最新落盘结果。

源码构建使用 macOS 或 Linux 上的 POSIX shell。首次构建需要 JDK 17 或更新版本、Android SDK 36、NDK `28.2.13676358`，以及 Rust 工具链。Gradle 默认使用 Android SDK 中配置的 NDK，也可用 `ANDROID_NDK_HOME` 指定 NDK 路径。以下命令从仓库根目录执行。

```sh
rustup target add aarch64-linux-android armv7-linux-androideabi x86_64-linux-android i686-linux-android
sdk/android/gradlew -p sdk/android :app:assembleDebug :rs-proxy-cache:assembleRelease
```

示例 APK 位于 `sdk/android/app/build/outputs/apk/debug/app-debug.apk`。AAR 位于 `sdk/android/rs-proxy-cache/build/outputs/aar/rs-proxy-cache-release.aar`，支持 arm64-v8a、armeabi-v7a、x86_64 和 x86，最低版本为 API 24。也可以执行 `sh sdk/android/build.sh`，将 release AAR 导出到 `target/sdk/rs-proxy-cache.aar`。HTTPS 回源使用随组件打包的 WebPKI 公共根证书。

将 AAR 加入宿主依赖，并在宿主的 Android 网络安全配置中允许播放器对 `127.0.0.1` 发起明文 HTTP 请求。AAR 声明了 `INTERNET` 权限。可参考 [示例 App 的网络配置](android/app/src/main/res/xml/network_security_config.xml)。

```kotlin
import androidx.media3.common.MediaItem
import cn.gavinliu.rsproxycache.ProxyCacheClient
import cn.gavinliu.rsproxycache.ProxyCacheConfig
import android.app.Application
import java.io.File
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext

// 在 AndroidManifest 的 application 上声明 android:name=".App"。
class App : Application(), ProxyCacheConfig.Provider {
    override fun proxyCacheConfig() = ProxyCacheConfig(
        File(cacheDir, "video"), 64L * 1024 * 1024, listOf("media.example.com")
    )
}

// 每个播放器持有一个 client。主进程和子进程都可以先绑定。
val client = ProxyCacheClient(context) {
    // Service 意外重启后，在此重新执行下方的取址和 prepare，恢复到保存的播放位置。
}
val address = withContext(Dispatchers.IO) { client.playbackUrl(sourceUrl) }
player.setMediaItem(MediaItem.fromUri(address))
player.prepare()
player.play()

// 播放器销毁时：
player.release()
client.close()
```

SDK 通过显式 Intent 和 `BIND_AUTO_CREATE` 绑定 App 私有的 `:rsproxycache` 进程。Service 在工作线程从本进程的 Application 读取配置。首次取址时启动 Rust 代理，后续签发地址时核对配置，配置变更会拒绝签发。各播放器只传源地址。账号或白名单变更时，释放所有旧缓存客户端，再用新配置绑定；固定请求头和账号状态需要能在 Service 进程内读取。签名地址经 Binder 返回，视频数据通过回环 HTTP 读取。播放器释放自己的绑定后，其余进程仍能播放。最后一个客户端解绑或退出时，Service 关闭代理并中断在途读取，已提交的区间留在磁盘。宿主需在重新连接回调中从原始源地址取址，旧 URL 随代理实例失效。完整代码见 [示例播放器](android/app/src/main/java/cn/gavinliu/rpcacceptance/SampleActivity.java)。

Media3 播放 HLS 需要加入与播放器版本一致的 `media3-exoplayer-hls`。如果源地址没有 `.m3u8` 后缀，使用 `MediaItem.Builder().setUri(address).setMimeType(MimeTypes.APPLICATION_M3U8)` 传给播放器。HLS 的子列表、分片和密钥如果来自其他域名，也需在启动时配置其源站白名单。

在协程以外使用时，可在工作线程直接调用 `client.playbackUrl(sourceUrl)`。服务启动或签发地址失败时该方法抛出异常，HTTP 播放错误由播放器报告。
Android 10（API 29）及以上版本在 SDK 后台线程处理 Service 绑定回调，重新连接通知仍在主线程交付。`ProxyCacheClient` 会自动监听宿主 `Application` 回到前台的生命周期并在下一次 `playbackUrl` 时同步触发 `:rsproxycache` 监听探活（详见 [前后台生命周期与监听探活](#前后台生命周期与监听探活)）。

### Media3 验收

示例 App 的 debug 版本包含独立的自动验收入口。安装 debug APK 后，运行 `adb shell am start -n cn.gavinliu.rpcacceptance/.PlaybackActivity --es source <URL>`，传入支持 Range 的 HTTPS MP4。验收 App 会起播并跳到中间位置，可观察 `RpcAcceptance` 日志。切到后台并返回验证恢复。跨重启复用时，先确认目标区间已缓存，然后强制停止 App，再使用同一源地址播放并核对源站请求计数。

HLS 使用相同的 `source` 参数。可加 `--ez hls true` 显式设置 Media3 的媒体类型，并加 `--ez verifyTracks true` 在跳转成功后切换到可用的其他视频、音轨和字幕轨道，通过 `EventLogger` 检查实际加载的格式。验收已发布的明文 HLS 时，断网重启 App，使用同一个源地址生成新的代理播放地址。AES-128 HLS 的播放列表和密钥仍需回源。

执行 `:app:connectedDebugAndroidTest` 检查双进程绑定、最后解绑、代理进程重启，以及事件订阅的注册冲突、释放和跨进程派发。提供 instrumentation 参数 `-e origin <受控源站地址>` 可同时验收网络流量与回源字节统计。源站的 `/video.mp4` 应只收到一次 `bytes=4000-4031`（32 字节）；用支持 Range、强 ETag 的大文件作为 `/slow.mp4`，限速发送以模拟播放中途解绑，并检查源站在发送完整文件前断开。

### Maven 制品

在 `sdk/android` 下执行 `./gradlew :rs-proxy-cache:publishReleasePublicationToMavenLocal`
可安装到本地 Maven 仓库。默认坐标为 `cn.gavinliu:rs-proxy-cache`，版本为 Cargo 版本加
`-SNAPSHOT`。可通过 `-PrsProxyCacheGroupId` 和 `-PrsProxyCacheVersion` 指定发布坐标。

发布到指定 Maven 仓库时，在 `publishReleasePublicationToDistributionRepository` 任务中
传入 `-PrsProxyCacheRepositoryUrl`。需要认证的仓库使用环境变量 `MAVEN_USERNAME`
和 `MAVEN_PASSWORD` 提供凭据。

## iOS

用 Xcode 和对应的 Rust Apple targets 构建。

```sh
sh sdk/ios/build.sh
sh sdk/ios/verify-link.sh
```

### iOS 示例 App

示例工程使用 `sdk/ios/RsProxyCacheCore.xcframework`。更新 Rust 代码后，在仓库根目录运行 `sh sdk/ios/build.sh` 重新生成该产物，再用 Xcode 打开 [RsProxyCacheExample.xcodeproj](ios/RsProxyCacheExample.xcodeproj)。选择模拟器运行；真机运行需要在 Xcode 中配置自己的签名团队。示例使用 AVPlayer，可输入 HTTP(S) MP4 或 HLS 点播地址，额外域名以逗号分隔。点击 **Play through proxy** 起播，可通过播放器控件跳转；页面提供离线下载、进度查询、取消及缓存文件浏览。重新播放会关闭并重新启动进程内代理，离线任务会随代理关闭；播放器切到后台时暂停。

模拟器无签名构建：

```sh
xcodebuild -project sdk/ios/RsProxyCacheExample.xcodeproj -scheme RsProxyCacheExample \
  -sdk iphonesimulator -configuration Debug CODE_SIGNING_ALLOWED=NO build
```

验证缓存复用时，使用同一源地址完整下载后，关闭模拟器网络并重新启动 App，重新输入相同地址播放、拖动。AES-128 HLS 的播放列表及密钥仍需回源；源站和所有跨域重定向、HLS 资源域名都要加入白名单。示例的缓存容量为 64 MiB，待下载资源须小于容量。页面展示的是本机缓存文件，包括内部索引；不应手动修改这些文件。

### CocoaPods 接入

宿主 Podfile 使用 `use_frameworks! :linkage => :dynamic`。

使用本地检出的 SDK 时，在宿主 Podfile 中加入：

```ruby
pod 'RsProxyCache', :path => '../RsProxyCache'
```

Pod 提供动态 `RsProxyCache.framework`，由宿主 App 嵌入一份，Rust 静态库在 Framework 内部链接。最低版本为 iOS 15，支持 arm64 真机与 arm64、x86_64 模拟器。Objective-C 使用 `#import <RsProxyCache/RsProxyCache-Swift.h>` 访问 `RsProxyCacheClient.shared`。

```swift
import Foundation
import RsProxyCache

let directory = FileManager.default.urls(for: .cachesDirectory, in: .userDomainMask)[0]
    .appendingPathComponent("video")
let client = RsProxyCacheClient.shared
try client.start(directory: directory.path, capacityBytes: 64 * 1024 * 1024,
                 originHosts: ["media.example.com"])
let playbackAddress = client.playbackUrl(for: sourceUrl)
```

事件和日志监听均可指定回调队列。每个监听器最多有一条消息交给该队列执行，其余由 Rust 的有界队列管理。注销完成后可重新注册。指定队列上已开始执行的业务回调可以继续执行。仅使用 C 接口的工程可单独链接 `sdk/ios/RsProxyCacheCore.xcframework`，并在 Xcode 选择 **Do Not Embed**。

`RsProxyCacheClient` 会自动管理 `UIApplication` 前后台生命周期并在后台宽限到期前挂起本地监听；仅使用 C 接口的工程可按需调用 `rpc_suspend_listener()`、`rpc_resume_listener()` 与 `rpc_mark_listener_check_needed()`（详见 [前后台生命周期与监听探活](#前后台生命周期与监听探活)）。

### 从旧版 C XCFramework 迁移

对于此前未采用 CocoaPods、直接消费 `sh sdk/ios/build.sh` 产物的旧工程，本次属于破坏性迁移：

- **默认输出路径变更**：由 `target/sdk/RsProxyCache.xcframework` 改为 `sdk/ios/RsProxyCacheCore.xcframework`。
- **Clang 模块名变更**：由 `RsProxyCache` 改为 `RsProxyCacheCore`（静态库仍选 **Do Not Embed**）：
  - Swift 工程需将 `import RsProxyCache` 改为 `import RsProxyCacheCore`；
  - Objective-C 工程需将 `#import <RsProxyCache/RsProxyCache.h>` 改为 `#import <RsProxyCacheCore/RsProxyCache.h>`。
- **迁移到 CocoaPods 动态库封装**：若改用 CocoaPods 接入，宿主 `Podfile` 使用 `use_frameworks! :linkage => :dynamic`，Swift 继续 `import RsProxyCache`（Objective-C 用 `#import <RsProxyCache/RsProxyCache-Swift.h>`），通过 `RsProxyCacheClient.shared` 调用高层接口，不再直接依赖 C 符号。

运行 `sh sdk/ios/prepare-release.sh 0.1.0 [DOWNLOAD_URL_BASE]` 可在 `target/sdk/ios-release/0.1.0` 生成二进制分发包 `RsProxyCache-0.1.0.zip`、`RsProxyCache-0.1.0.zip.sha256` 及带 `:http` 与 `:sha256` 的发布版 `RsProxyCache.podspec`。将 `.zip` 上传到 GitHub Releases（默认路径）或指定的 HTTP 制品库后，发布生成的 `RsProxyCache.podspec` 即可，源码仓库无需提交 `sdk/ios/RsProxyCacheCore.xcframework`。

`client.playbackUrl(for:)` 返回空值时，宿主可检查代理状态和源地址。关闭代理时调用 `client.close()`。
使用 C 接口时，对应函数为 `rpc_playback_url` 和 `rpc_close()`。

## HarmonyOS

用 DevEco Studio 打开 [sdk/harmony](harmony)。`rs-proxy-cache` 是 HAR 库模块，将 Rust 代理与 NAPI 桥接一起打包。

源码构建使用 macOS 或 Linux 上的 POSIX shell。首次构建需要 DevEco Studio 5.0 或更新版本（自带 HarmonyOS SDK 的 native 工具链、hvigor 与 Node.js），以及 Rust 工具链。以下命令从仓库根目录执行。

```sh
rustup target add aarch64-unknown-linux-ohos x86_64-unknown-linux-ohos
sh sdk/harmony/build.sh
```

构建脚本先交叉编译 Rust 核心与 NAPI 桥接，再用 hvigor 组装 HAR，导出到 `target/sdk/rs-proxy-cache.har`。支持 arm64-v8a 真机与 x86_64 模拟器，最低版本为 API 12（HarmonyOS NEXT 5.0）。DevEco 未安装在默认路径时用 `DEVECO_HOME` 指定，native 工具链可用 `OHOS_NATIVE_HOME` 单独覆盖。HTTPS 回源与 Android 一样使用随组件打包的 WebPKI 公共根证书。

将 HAR 加入宿主依赖（`ohpm install ./rs-proxy-cache.har` 或 file 依赖），并在宿主模块声明 `ohos.permission.INTERNET` 权限。

```typescript
import { ProxyCache } from 'rs-proxy-cache';

// 在 Ability / AbilityStage 主线程注册前后台生命周期监听（只需一次）。
ProxyCache.attachLifecycle(this.context);

// 在后台线程（TaskPool 或 Worker）初始化并取址。
ProxyCache.start(getContext(this).cacheDir + '/video', 64 * 1024 * 1024, ['media.example.com']);
const address = ProxyCache.playbackUrl(sourceUrl);

// 将 address 交给 AVPlayer 播放。
```

AVPlayer 可直接播放 HLS；源地址没有 `.m3u8` 后缀时由代理按源站内容类型识别。子列表、分片和密钥来自其他域名时，同样需要在启动时配置源站白名单。宿主关闭最后一个播放器后，可以在后台线程调用 `ProxyCache.close()`。启动或地址生成错误以异常抛出，由宿主管理；播放中的请求错误通过播放器报告。

由于 ArkTS 后台 Worker/TaskPool 与 UI 线程堆隔离，`ProxyCache.attachLifecycle(this.context)` 与 `ProxyCache.detachLifecycle()` 须在 UI/Ability 主线程（如 `onCreate` 与 `onDestroy`）配对调用，后台线程调用 `ProxyCache.close()` 不会自动反注册主线程的生命周期监听；具体机制见 [前后台生命周期与监听探活](#前后台生命周期与监听探活)。

## 固定回源请求头

源站要求 `Referer`、`User-Agent`、`Cookie` 或 `Authorization` 等固定请求头时，可在启动时把它们绑定到显式的 HTTPS 源站（`https://主机` 或 `https://主机:端口`）。每次请求和每一跳重定向都按 scheme、主机和端口重新匹配，只有精确命中的 HTTPS 源站才附加对应请求头；明文 HTTP 和未绑定目标一律不附加。命中目标的播放、HLS 播放列表、分片、密钥与缺口补齐携带同一组值，语义与独立服务的 `RPC_ORIGIN_HEADERS` 一致。

- Android：`ProxyCacheConfig(cacheDirectory, capacityBytes, originHosts, originHeaders, cacheScope)`，`originHeaders` 为 `Map<String, Map<String, String>>`（源站 → 请求头）；三参数构造函数使用空的回源请求头。
- HarmonyOS：`ProxyCache.start(cacheDirectory, capacityBytes, originHosts, originHeaders?, cacheScope?)`，`originHeaders` 为 `Record<string, Record<string, string>>`。
- iOS CocoaPods：`client.start(directory:capacityBytes:originHosts:originHeaders:cacheScope:)` 的 `originHeaders` 为 `[String: [String: String]]`。
- iOS C 接口：`rpc_start` 的 `headers_json` 传按源站绑定的 JSON 对象字符串，例如 `{"https://media.example.com":{"Referer":"https://app.example/"}}`。传 `NULL` 表示省略，请求头作用域由 `cache_scope` 指定。

`cacheScope` 是非敏感标签（例如账号标识）。非空作用域使用缓存根目录下的独立磁盘命名空间（`scoped/<作用域哈希>/`），缓存区间、整文件和已发布的离线内容都落在其中，与根目录布局和其他作用域互不可见，回滚到旧版 SDK 时旧加载器也看不到 scoped 数据。隔离以作用域标签为界：账号或授权范围变化（包括注销、移除凭据）时，宿主必须切换或清空 `cacheScope`，沿用原作用域不会自动失效，仍会命中旧凭据取回的内容；仅修改请求头配置也不会使同作用域的缓存失效。配置了请求头时必填。空作用域沿用根目录布局；无标记旧目录只能以空作用域继续复用。scoped 数据不会被旧版本自动清理，回收磁盘时手动删除对应命名空间目录。

`capacityBytes` 按当前作用域的命名空间计算，不是整个缓存根目录的总上限：每个作用域（含空作用域的根目录）各有独立配额和 LRU，多个作用域并存时磁盘总占用可达各配额之和。

请求头的值按凭据处理，避免写入日志。代理管理的请求头不可覆盖：`Host`、`Range`、`Accept-Encoding`、条件请求头（`If-*`）以及 `Connection`、`Content-Length`、`Transfer-Encoding` 等逐跳头，配置它们时启动失败。


## 清理磁盘缓存

清理范围是指定目录内的单个缓存作用域。已记录的缓存和未完成的暂存文件会被清除，其他作用域和非缓存文件会保留。

- Android 在工作线程调用 `client.clearAllCache()`。Service 会先停止当前代理和在途下载，再清理已配置的作用域。下一次取址会重新启动代理，之前签发的地址失效。
- iOS 先关闭代理，再在后台调用 `client.clearAllCache(directory:cacheScope:)`。C 接口为 `rpc_clear_all_cache(directory, scope)`，成功返回 `NULL`，错误字符串用 `rpc_free_string` 释放。
- HarmonyOS 先关闭代理，再在后台线程调用 `ProxyCache.clearAllCache(cacheDirectory, cacheScope?)`。

## 主动离线下载

宿主可在用户点击下载时调用下列接口，对每个视频传入完整源地址。播放接口只随播放器请求回源。下载任务会复用同一份缓存并尝试补齐剩余字节。HLS 的 `bandwidth` 可指定带宽，传 0 让代理选择。

| 操作 | Android | HarmonyOS | iOS CocoaPods | iOS C 接口 |
| --- | --- | --- | --- | --- |
| 发起 | `client.startDownload(source, bandwidth)` | `ProxyCache.startDownload(source, bandwidth)` | `client.startDownload(source:bandwidth:)` | `rpc_download_start(source, bandwidth)` |
| 查进度 | `client.downloadProgress(source)` | `ProxyCache.downloadProgress(source)` | `client.downloadProgress(for:)` | `rpc_download_progress(source)` |
| 取消 | `client.cancelDownload(source)` | `ProxyCache.cancelDownload(source)` | `client.cancelDownload(for:)` | `rpc_download_cancel(source)` |

Android 下载方应持有自己的 `ProxyCacheClient` 绑定，在工作线程调用接口，任务完成或取消后释放。播放器退出后仍有下载方绑定时，显式任务可以继续。最后一个缓存客户端释放绑定时，服务关闭，在途任务随之终止。iOS 和 HarmonyOS 的显式任务随各自代理实例运行。

批量下载时逐个提交视频。任务共用容量、并发数和队列上限，调用方根据返回的 JSON 状态查询或重试。iOS C 调用方需用 `rpc_free_string` 释放返回字符串。状态字段见[独立服务离线下载](../README.md#独立服务离线下载)。
