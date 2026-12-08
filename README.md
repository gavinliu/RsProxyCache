# RsProxyCache

用 Rust 实现的单文件视频和 HLS 点播代理缓存。播放器把完整源地址拼在代理的 `/rpc/v1/` 后面即可播放，路径中的 `rpc` 段用于在同一地址和端口上区分本代理与其他服务或缓存库：

```text
http://127.0.0.1:8080/rpc/v1/https://media.example.com/video.mp4?token=a%2Fb&expires=123
```

HLS 点播使用同一入口，例如 `/rpc/v1/https://media.example.com/movie.m3u8`。入口可通过 `.m3u8` 后缀或源站 HLS 内容类型识别。将主列表、子列表、媒体数据和密钥涉及的所有源站域名加入允许列表。

## 启动

需要 Rust 1.91 或更新版本。把示例域名换成实际源站域名：

```sh
RPC_ORIGIN_HOSTS=media.example.com,cdn.example.com cargo run --release --locked
```

| 环境变量 | 默认值 | 用途 |
| --- | --- | --- |
| `RPC_ORIGIN_HOSTS` | 必填 | 逗号分隔的源站主机规则：精确主机名、`*.example.com` 子域通配，或单独一个 `*` 放行全部主机；每次重定向都重新校验 |
| `RPC_LISTEN` | `127.0.0.1:8080` | 服务监听地址 |
| `RPC_CACHE_DIR` | `./cache` | 单实例独占的磁盘缓存目录 |
| `RPC_CACHE_BYTES` | `10737418240` | 缓存数据容量上限，单位为字节，按当前缓存作用域计 |
| `RPC_LOG_LEVEL` | `info` | 标准错误日志级别，支持 `error`、`warn`、`info`、`debug`、`trace`、`off` |
| `RPC_ALLOW_PRIVATE_ORIGINS` | `false` | 允许连接白名单内的非公网源站，例如内网 NAS；独立服务不允许与 `*` 同时启用 |
| `RPC_ORIGIN_HEADERS` | 空 | JSON 对象，按显式 HTTPS 源站绑定的固定回源请求头 |
| `RPC_CACHE_SCOPE` | 空 | 非敏感缓存作用域标签，绑定到缓存目录；配置固定回源请求头时必填 |

源站白名单支持三种主机规则，逗号分隔、忽略大小写：

- `media.example.com`：精确匹配单个主机名。
- `*.example.com`：按点边界匹配任意层级子域（`a.example.com`、`a.b.example.com`），不含裸域 `example.com`，也不会命中 `evilexample.com`；需要裸域时两条都配。通配只允许最左侧一个 `*.`，其余位置出现 `*` 会在启动时报错。
- `*`：放行全部主机，必须单独配置，不能与其他规则混写。

每一跳重定向都重新校验主机规则。`*` 只放宽主机白名单，scheme、userinfo 检查照常生效；公网地址过滤有条件生效：独立服务在启动时拒绝 `*` 与 `RPC_ALLOW_PRIVATE_ORIGINS=true` 的组合，避免把为少量精确私有源站开的授权扩大到所有网络目的地，因此配置 `*` 时只能连接公网地址，需要访问私有源站的实例保留精确或通配规则。独立部署时配置 `*` 意味着本机任何进程都能通过代理访问公网内容，请仅在受控入口或内嵌代理（播放地址带实例签名）场景使用。302 调度到不可枚举节点域名的 CDN 业务可配置 `*`。缓存行为注意：完整缓存的重播不回源、照常命中；补齐缺口时按重定向后的最终源地址与强 `ETag` 判定内容身份，落点签名变化会使部分缓存作废重下。

部分源站要求固定的请求头，例如 `Referer`、`User-Agent`、`Cookie` 或 `Authorization`。用 `RPC_ORIGIN_HEADERS` 把它们绑定到显式的 HTTPS 源站（`https://主机` 或 `https://主机:端口`），并同时配置一个非敏感的缓存作用域：

```sh
RPC_ORIGIN_HOSTS=media.example.com,cdn.example.com \
RPC_ORIGIN_HEADERS='{"https://media.example.com":{"Referer":"https://app.example/"},"https://cdn.example.com:8443":{"Cookie":"session=..."}}' \
RPC_CACHE_SCOPE=account-a \
cargo run --release --locked
```

源站允许列表决定可以回源哪些目标，绑定单独决定哪些目标可以收到凭据：每次请求和每一跳重定向都按 scheme、主机和端口重新匹配，只有精确命中的 HTTPS 源站才附加对应的请求头；明文 HTTP 和未绑定的目标（包括白名单内的其他 CDN 或端口）一律不附加。命中目标的播放、HLS 播放列表、分片、密钥、离线下载与缺口补齐携带同一组值。多个源站需要同一凭据时逐源显式配置。请求头的值按凭据处理，日志只记录绑定源站数量，不记录名称和值。代理管理的请求头不可覆盖：`Host`、`Range`、`Accept-Encoding`、条件请求头（`If-*`）以及 `Connection`、`Content-Length`、`Transfer-Encoding` 等逐跳头，配置它们会在启动时报错。

缓存作用域是非敏感标签（例如账号标识）。非空作用域使用缓存根目录下的独立磁盘命名空间（`scoped/<作用域哈希>/`），缓存区间、整文件和已发布的离线内容都落在其中，与根目录布局和其他作用域互不可见；回滚到旧版本时，旧版加载器只读根目录布局，同样看不到 scoped 数据。隔离以作用域标签为界：账号或授权范围变化（包括注销、移除凭据）时，调用方必须切换或清空作用域，沿用原作用域不会自动失效，仍会命中旧凭据取回的内容；仅修改请求头配置也不会使同作用域的缓存失效。配置了固定回源请求头时必须提供作用域。空作用域沿用根目录布局；旧版本创建的无标记目录只能以空作用域继续复用。`clear` 命令作用于当前 `RPC_CACHE_SCOPE` 对应的命名空间。scoped 数据不会被旧版本自动清理，回收磁盘时手动删除对应命名空间目录。

`RPC_CACHE_BYTES` 按当前作用域的命名空间计算，不是整个缓存根目录的总上限：每个作用域（含空作用域的根目录）各有独立配额和 LRU，多个作用域并存时磁盘总占用可达各配额之和。

通过受控内网或本机入口部署。经过反向代理时保留原始路径和查询串，尤其是源地址的双斜杠、百分号编码和签名参数。若需对外提供 HTTPS，可在入口终止 TLS。源地址和代理播放地址都可能包含签名，应按凭据处理。

## 缓存行为

- 支持无 Range 的渐进式 `GET`、单字节区间 `GET` 和 `HEAD`。源站忽略播放器的 Range 请求时返回 `502`。
- 完整命中的媒体数据直接从磁盘读取。更换签名会使用独立的缓存条目。
- 单文件视频收齐后按源地址的 `host/path` 发布，文件可直接打开。相同路径发生冲突时保留扩展名并加短后缀。尚未发布的数据和索引保存在缓存根目录的 `.rpc` 子目录中。
- 明文 HLS 点播在收齐一个可播放版本后发布本地 `m3u8`，用相对路径引用分片和其他依赖。原代理地址也可离线播放已发布版本。尚未发布的播放列表和 AES-128 密钥按请求回源。
- 缓存无 TTL，跨重启保留。待发布数据和已发布文件在当前缓存作用域内共用容量和 LRU。已发布 MP4 按整文件淘汰，已发布 HLS 按可播放条目淘汰。补齐缺口时，只有源站目标和强 `ETag` 一致才合并字节。
- 同一视频版本、同一缺失区间的并发请求共享回源，下载成功后从缓存读取该区间。缓存容量不足或写入失败时，等待的请求可能再次回源。

完整暂存文件可以直接发布。需要拼接缓存区间时，原区间和发布临时文件一起计入容量。配额不足时，已有效缓存的区间仍可用于代理播放。若进程在发布时被强停，重启会根据发布记录检查媒体文件和 HLS 依赖，清理未完成的暂存文件及已被完整文件覆盖的区间。

运行时发现缓存文件缺失，会移除失效索引并回源补齐。整个缓存目录丢失后，服务尝试重建并重新取得独占锁。磁盘或锁暂不可用时，请求仍可回源，后续请求会再次尝试恢复缓存。响应已经开始时，只在能确认目标与强 `ETag` 一致的情况下补齐缺失区间。

同一源地址换片后，如需立即清理旧版本，停止服务后在同一个缓存目录运行：

```sh
RPC_CACHE_DIR=./cache target/release/rs-proxy-cache clear 'https://media.example.com/video.mp4?token=a%2Fb&expires=123'
```

清理当前作用域的全部缓存时，同样先停止服务：

```sh
RPC_CACHE_DIR=./cache target/release/rs-proxy-cache clear-all
```

非空作用域需设置对应的 `RPC_CACHE_SCOPE`。清理会删除已记录的缓存和未完成的暂存文件，保留其他作用域和非缓存文件。

### 独立服务离线下载

使用 `POST /rpc/v1/offline/{完整源地址}` 开始任务，在同一路径用 `GET` 查询进度或用 `DELETE` 请求取消。HLS 可通过 `X-RPC-Bandwidth` 指定主播放列表中的带宽。

使用 HLS 主播放列表的 `BANDWIDTH` 指定清晰度。HTTP 请求省略 `X-RPC-Bandwidth` 时，优先选择最近播放的版本，首次选择带宽最低的版本。同一任务的并发请求共享进度。不同清晰度的请求在当前任务运行时收到 HTTP 409。

状态 JSON 包含 `state`、`processed_bytes` 和 `bandwidth`。处理字节数包括本地复用的数据。`state` 可为 `running`、`completed`、`cancelled`、`unsupported`、`insufficient_capacity` 或 `failed`。取消是异步的，可以继续查询直到任务结束。查询不存在的任务时，HTTP 返回 404。

只有缓存配额无法满足时才返回 `insufficient_capacity`。失败时可检查 `error_code`。磁盘写满为 `disk_full`，缓存写入或发布失败分别为 `cache_write_failed` 和 `publish_failed`。回源响应错误、超时和读取响应体失败分别为 `origin_response`、`origin_timeout` 和 `origin_body_failed`。若 DNS 解析结果全部被回源地址规则拒绝，则为 `origin_address_denied`。其他失败为 `download_failed`。

默认同时运行两个离线任务，另有 16 个等待名额。排队期间状态仍为 `running`，`queued` 为 `true`，可以取消。队列满时，HTTP 返回 429，同时返回 `state: "failed"` 和 `error_code: "queue_full"`，释放名额后可重试。独立服务可用 `RPC_DOWNLOAD_PARALLELISM` 和 `RPC_DOWNLOAD_QUEUE_CAPACITY` 调整这两个上限。

任务随代理进程结束，重新发起时复用有效数据。已发布的 MP4 和明文 HLS 优先按源地址的 `host/path` 保存在缓存根目录中，仍参与容量淘汰。需要长期保存时可复制媒体文件，复制 HLS 时需保留播放列表和资源之间的相对位置。

## 日志

服务向标准错误输出带时间、级别和键值字段的日志。默认记录启动配置、缓存目录恢复、磁盘故障、回源失败和播放流中断。同类磁盘故障每 10 秒最多报告一次。使用 `RPC_LOG_LEVEL=debug` 可查看请求区间、缓存命中、回源状态码和响应头耗时。请求相关事件带有请求 ID，解析出有效源地址后还会附上哈希缓存键。日志省略签名 URL、鉴权头和 Cookie。

## 播放事件和统计

Rust 代理提供请求事件、回源和本地读取字节数及耗时。Rust 调用方通过 `Playback::subscribe_events()` 订阅。 [SDK 接入](sdk/README.md#播放事件和统计) · [设计决策](docs/adr/0011-playback-events-and-metrics.md)

## 验证

开发机安装 Rust、Cargo 和 Python 3.11 或更新版本后，可运行：

```sh
sh tests/verify.sh          # Rust 单测和本机 HTTP 集成测试
sh tests/verify.sh --full   # 另跑真实媒体解码和跳转，需要 PATH 上的 FFmpeg
```

测试启动真实代理与受控源站，使用本机回环接口和临时缓存目录。Cargo 依赖已缓存时，可加 `CARGO_NET_OFFLINE=true` 完全离线运行。独占锁竞争用例使用 POSIX `flock`，在其他平台跳过。

完整模式生成 MP4、MPEG-TS HLS 和 fMP4 HLS，经代理验证解码与跳转，并等待一次真实的源站响应体读超时。实际播放器的接入验收见 [首版播放验收](docs/playback-acceptance.md)。

## 移动端 SDK

Android AAR、HarmonyOS HAR 和 iOS XCFramework 共用 Rust 代理与磁盘缓存。Android 通过 App 私有的绑定 Service 为各进程按需读取视频，最后一个缓存客户端解绑时停止回源。构建、接入及验收见 [移动端接入](sdk/README.md)。
