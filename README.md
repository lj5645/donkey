<p align="center">
  <img src="frontend/public/donkey-logo.webp" width="180" alt="Donkey logo" />
</p>

# Donkey

Donkey 是一个 Rust 编写的 OCI / Docker Registry 拉取代理。它支持多上游分片下载、Bearer 认证交换、内容缓存、CONNECT 隧道和 Web 管理界面。前端编译后嵌入二进制，运行时不需要 Node.js。

> 独立维护的仓库，镜像发布在 `ghcr.io/lj5645/donkey`。项目最初派生自 `ca-x/donkey` 的公开实现，2026-12 起由本仓库自行维护与发布，详见[项目沿革](#项目沿革与维护状态)。

> 设计上参考 KSpeeder 的公开功能说明，与 KSpeeder、LinkEase 和 Docker Inc. 无隶属关系，也不包含其闭源代码。

![暗色概览](docs/images/dashboard-dark.png)

<table>
  <tr>
    <td><img src="docs/images/nodes-light-zh.png" alt="浅色节点页面" /></td>
    <td width="300"><img src="docs/images/mobile-dark-zh.png" alt="移动端概览" /></td>
  </tr>
</table>

<table>
  <tr>
    <td><img src="docs/images/login-light-en.png" alt="独立登录页面" /></td>
    <td><img src="docs/images/image-tools-dark-zh.png" alt="暗色镜像工具页面" /></td>
  </tr>
</table>

<table>
  <tr>
    <td><img src="docs/images/mobile-login-light-en.png" alt="移动端登录页面" /></td>
    <td><img src="docs/images/mobile-image-tools-dark-zh.png" alt="移动端镜像工具" /></td>
    <td><img src="docs/images/mobile-nodes-dark-zh.png" alt="移动端加速节点" /></td>
  </tr>
</table>

## 功能

- Docker Registry V2 拉取代理，保留 manifest、Blob、ETag、Range 和 OCI digest 语义。
- 多源 Range 分片下载。节点失败后，未完成分片会转移到其他节点。
- `balanced` 与 `speed-first` 两种节点策略。速度优先按真实分片吞吐和当前连接数分配任务。
- 对不支持 Range、长度未知或编码不兼容的响应自动改用单源下载。
- SHA-256 完整性检查、同一 Blob 单次回源、文件流落盘和原子缓存写入。
- `balanced`、`lru`、`lfu` 三种缓存回收策略，以及高低水位和 TTL 参数。
- 自动处理上游 Bearer challenge。节点支持 Basic、Bearer 和自定义 Header 认证。
- 节点凭据使用 AES-256-GCM 加密后存入 SQLite。
- 可选 Registry Basic 认证，兼容 `docker login`。CONNECT 使用独立 Basic 认证和目标白名单。
- 独立登录页、本地 Argon2id 管理员、服务端会话和 OIDC Authorization Code + PKCE。
- 免拉取镜像信息预览、镜像内容浏览、单文件下载、Docker/OCI 离线包、跨 Registry 增量复制和 Cron 同步。
- React + Mantine 管理界面，中英文、浅色 / 暗色主题和移动端布局。
- Linux amd64 / arm64、Windows amd64、macOS arm64 二进制和多架构容器构建。
- 可按访问主机名首段选择 Registry：`ghcr.example.com/owner/image` 等价于 `registry.example.com/ghcr/owner/image`，不必再写自造命名空间前缀。

## 项目沿革与维护状态

- **来源**：代码库最早派生自 `ca-x/donkey` 的公开实现（MIT）。上游最后一条提交停在 2026-10-22，之后不再接受改动。
- **现状**：本仓库自 2026-12 起独立维护，`main` 是唯一发布线；镜像、文档、helper 脚本和 `Cargo.toml` 元数据都指向本仓库，不再依赖上游。
- **相对上游的差异**（截至 v0.4.1）：
  - 媒体类型降级（`DONKEY_MEDIA_TYPE_FALLBACK`）：只改写按 tag 取到的 manifest；按 digest 取时逐字节透传，改写后移除失效的 `ETag` 与 `Docker-Content-Digest`；多行 `Accept` 合并后转发。
  - 按访问主机名首段路由 Registry（`DONKEY_REGISTRY_HOST_SUFFIX`）。
  - 修掉缓存清理与「清空缓存」之间的锁序互等（配置 `DONKEY_CACHE_TTL` 时会撞上）。
  - CI 支持 `workflow_dispatch`，可用 `skip_audit` 只跑 fmt / clippy / test。
- **发布**：`main` 每次构建产出 `ghcr.io/lj5645/donkey:{版本}.{构建号}`，并更新 `latest`、`main` 两个标签。

## 版本与镜像

| 项 | 值 |
| --- | --- |
| 当前版本 | `0.4.1`（见 `Cargo.toml`） |
| 镜像 | `ghcr.io/lj5645/donkey:latest`、`:main`、`:0.4.1`、`:0.4.1.N` |
| 平台 | `linux/amd64`、`linux/arm64` |
| 二进制 | Release 按 tag 产出 Linux / Windows / macOS |

固定版本部署建议用 `:{版本}.{构建号}` 或 digest，避免 `latest` 漂移。

## Docker Compose

> **v0.2.0 数据要求：** 必须使用干净的 SQLite 数据库，不能原地复用 v0.1 的数据库。升级前先停止 Donkey 并备份 `/data`，然后使用新的空数据卷（或清空数据库文件）启动，再在管理界面重新配置用户、Registry 命名空间和节点。缓存文件可另行保留，但不要把旧 `donkey.db` 带入 v0.2.0。

```bash
git clone https://github.com/lj5645/donkey.git
cd donkey
cp .env.example .env
```

至少修改以下值：

```dotenv
DONKEY_INITIAL_ADMIN_USERNAME=admin
DONKEY_INITIAL_ADMIN_PASSWORD=replace-with-at-least-12-characters
DONKEY_CREDENTIAL_KEY=<64-character-hex-key>
```

Registry 客户端认证和 CONNECT 代理默认均未启用。只有明确需要时，才分别设置 `DONKEY_REGISTRY_AUTH` 或 `DONKEY_PROXY_AUTH`；未配置的 Registry 保持匿名访问，未配置认证的 CONNECT 则保持禁用，避免意外开放代理。

| 入口 | 未配置认证 | 明确配置认证后 |
| --- | --- | --- |
| 管理界面 | 非 loopback 监听必须配置本地管理员、OIDC 或旧 API Basic 之一 | 浏览器使用 `/login` 的本地会话或 OIDC；旧 API Basic 仅接受客户端主动凭据，不发送浏览器 challenge |
| Registry | 匿名访问，不返回 Basic challenge | 使用 `DONKEY_REGISTRY_AUTH`，按 Docker Registry 规范返回 Basic challenge |
| CONNECT | 默认禁用，返回 403 且不返回代理 challenge | 使用独立的 `DONKEY_PROXY_AUTH`，无效凭据返回 407 |

生成凭据加密主密钥：

```bash
openssl rand -hex 32
```

启动：

```bash
docker compose up -d
```

GHCR 首次创建的 package 默认可能是 private。仓库所有者可以在 GitHub Package settings 将 `lj5645/donkey` 改为 Public；修改前先执行 `docker login ghcr.io`，或保留 Compose 的本地 `build: .` 从源码构建。

管理界面默认位于 `http://127.0.0.1:5003/login`，Registry 默认监听 `5443`。初始化变量只在用户表为空时创建管理员；重启不会覆盖已有密码或角色。Compose 用 `DONKEY_ADMIN_EXTERNAL_LOOPBACK=true` 声明容器端口只映射到宿主 loopback；如果修改端口映射使管理端离开本机，必须删除该声明、通过 HTTPS 反向代理提供，并设置 `DONKEY_ADMIN_EXTERNAL_TLS=true`。

### 管理登录与 OIDC

本地密码使用 Argon2id 哈希，浏览器只保存 `HttpOnly` 会话 Cookie。`DONKEY_ADMIN_AUTH=user:password` 仅作为旧 API Basic 兼容入口保留，不再触发浏览器登录弹窗。

接入 OIDC 时同时设置：

```dotenv
DONKEY_OIDC_ISSUER=https://id.example.com/realms/donkey
DONKEY_OIDC_CLIENT_ID=donkey
DONKEY_OIDC_CLIENT_SECRET=replace-me
DONKEY_OIDC_REDIRECT_URL=https://donkey.example.com/api/auth/oidc/callback
DONKEY_OIDC_DISPLAY_NAME=Company SSO
DONKEY_ADMIN_EXTERNAL_TLS=true
```

OIDC 使用 Discovery、Authorization Code、PKCE、`state` 和 `nonce`。用户表为空时，第一个成功创建的本地或 OIDC 用户成为管理员；后续 OIDC 用户默认只有读取权限。生产部署最好先用本地初始化管理员完成所有权确认，再开放 OIDC 登录入口。

管理前端支持反向代理子路径。代理把外部前缀（例如 `/console`）剥离后转发到管理端口即可；前端会从脚本地址自动推导前缀，并同步用于静态资源、API、OIDC、文件下载和客户端路由。根路径部署仍保持原有 URL。

### TLS 与 `docker login`

Docker 客户端通常要求镜像源使用 HTTPS。把证书放到 `./certs`，然后设置：

```dotenv
DONKEY_TLS_CERT=/certs/fullchain.pem
DONKEY_TLS_KEY=/certs/privkey.pem
DONKEY_REGISTRY_AUTH=registry-user:registry-password
```

如果 TLS 在 Caddy、Traefik 或 Nginx 终止，设置 `DONKEY_REGISTRY_EXTERNAL_TLS=true`。不要在明文 HTTP 上启用 Registry Basic 认证。

```bash
docker login registry.example.com
```

Donkey 验证客户端凭据后会移除该 Authorization，再按节点配置向上游换取 Bearer token。Donkey 的登录密码不会发送给上游。

## 配置 Registry 命名空间与节点

「加速节点」页面把逻辑 Registry 与镜像端点分开管理。干净数据库会创建两个内置命名空间：Docker Hub 是根命名空间，GHCR 使用 `ghcr` 路径前缀。先选择「管理命名空间」，再为对应命名空间添加一个或多个镜像端点，例如：

```text
https://docker.1ms.run
https://mirror.czyt.eu.org
https://registry-1.docker.io
```

1ms 付费节点使用标准 Docker Basic 认证：认证方式选择 `Docker / HTTP Basic`，用户名填写 `1ms`，密钥填写 1ms 生成的 Docker secret。需要先设置 `DONKEY_CREDENTIAL_KEY`。

默认只接受解析到公开 IP 的 HTTPS 上游。内网 Registry 需要显式设置 `DONKEY_ALLOW_PRIVATE_UPSTREAMS=true`；HTTP 上游还需设置 `DONKEY_ALLOW_INSECURE_UPSTREAMS=true`。

节点的「优选连接类型」可以选择 IP 或域名。选择域名时，Donkey 解析该域名的 A/AAAA 记录作为连接地址，同时保留「镜像端点」的 Host 和 TLS SNI。例如镜像端点为 `https://box.w0x7ce.eu/` 时，可将优选域名设为 `saas.sin.fan`；也可以直接填写某个具体 IP。两种类型互斥，旧配置默认按 IP 处理。

客户端拉取示例（将域名替换为你的 Donkey Registry）：

```bash
# Docker Hub 默认命名空间
docker pull registry.example.com/library/alpine:latest

# GHCR 内置命名空间；对应上游 ghcr.io/owner/image:tag
docker pull registry.example.com/ghcr/owner/image:tag
```

自定义 Registry 也使用独立且唯一的路径前缀。内置命名空间可以编辑、启用或停用，但不能删除；仍被节点引用的自定义命名空间也不能删除。

### 按域名路由（可选，省掉路径前缀）

如果不想每次都写 `/ghcr` 这类前缀，可以给每个 Registry 配一个子域名，用主机名首段选路由：

```dotenv
DONKEY_REGISTRY_HOST_SUFFIX=example.com
```

```bash
# 主机名首段是路由 key：ghcr -> GHCR 路由，docker/hub -> Docker Hub
docker pull ghcr.example.com/owner/image:tag        # 等价于 registry.example.com/ghcr/owner/image:tag
docker pull hub.example.com/library/alpine:latest    # 走默认（Docker Hub）路由
```

- 只对配置了后缀的主机名生效；解析顺序仍然是**路径前缀优先**，所以 `registry.example.com/ghcr/...` 这种老写法不受影响。
- 只认单层子域名：`a.b.example.com` 和主机名本身等于后缀的情况不参与路由，避免把普通仓库路径误判成命名空间。
- 首段必须命中已存在的路由 key（内置为 `dockerhub`、`ghcr`；自定义命名空间的 key 同样可用），命不中则回落默认路由。
- 需要 DNS 把 `ghcr.example.com` 指向 Donkey，且证书覆盖 `*.example.com`（或用 `DONKEY_REGISTRY_EXTERNAL_TLS` 交给反代终止 TLS）。
- 主机名模式下仓库路径按上游原样透传。因为路径前缀仍然优先，`ghcr.example.com/ghcr/owner/image` 也能用（前缀会被剥掉），但两种写法混着来容易看花眼，建议只用其中一种。

## 镜像工具

「镜像工具」是单独页面，公共 `/v2` 拉取代理仍然只读。镜像工具支持：

- 免拉取查看镜像 digest、平台、压缩体积、layer 列表和原始配置；仅读取 manifest/config，不下载镜像层，也不创建任务或产物。
- 按平台解析镜像并浏览合并后的 rootfs，下载单个普通文件。
- 生成 Docker archive 或 OCI archive 离线包。
- 把镜像复制到 Aliyun ACR、CNB、GHCR、Harbor 等 OCI Registry。先检查目标 Blob，已有 layer 跳过下载和上传；缺失 layer 优先复用本地共享 Blob，否则逐层使用临时文件传输并立即清理，不保留完整复制布局。
- 用 Cron 和 IANA 时区定期检查 mutable tag；源 digest 未变化时跳过重复复制。
- 接受 `Idempotency-Key` 的 API 任务，支持取消、重试和重启恢复。

源 Registry、可选加速节点和目标 Registry 使用三套独立身份。源站不能直连时，在「拉取方式」选择 `docker.1ms.run`、`mirror.czyt.eu.org` 或自建节点；该节点的 Basic、Bearer 或自定义 Header 只由服务端使用，不会发送到目标 Registry，也不会在 API 回显。目标凭据必须与目标 Registry 主机完全匹配。

登录后可用同一会话调用任务 API：

```bash
read -rsp 'Donkey password: ' DONKEY_PASSWORD; printf '\n'
jq -n --arg username admin --arg password "$DONKEY_PASSWORD" \
  '{username: $username, password: $password}' \
  | curl -fsS -c cookie.txt -H 'Content-Type: application/json' \
      --data-binary @- http://127.0.0.1:5003/api/auth/login
unset DONKEY_PASSWORD

curl -b cookie.txt -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: alpine-export-1' \
  -d '{"kind":"export","source_ref":"docker.io/library/alpine:latest","source_node_id":null,"source_credential_id":null,"destination_ref":null,"destination_credential_id":null,"platform_os":"linux","platform_arch":"amd64","output_format":"oci"}' \
  http://127.0.0.1:5003/api/image-tools/jobs
```

信息预览也支持只读成员访问，可使用与管理界面相同的会话：

```bash
curl -b cookie.txt --get \
  --data-urlencode 'source_ref=docker.io/library/alpine:latest' \
  --data-urlencode 'platform_os=linux' \
  --data-urlencode 'platform_arch=amd64' \
  http://127.0.0.1:5003/api/image-tools/inspect
```

可选 `source_node_id` 或 `source_credential_id`，两者互斥。预览不受镜像总大小配额限制，因为不下载 layer；实际复制的单个缺失 layer 仍受 `DONKEY_MAX_EXPORT_BYTES` 限制。复制进度包含已确认存在的 Blob 字节，并非实际网络传输量。

镜像工具数据使用 `DONKEY_MAX_EXPORT_BYTES` 总配额和 `DONKEY_EXPORT_TTL` 保留期。共享 layer 按 digest 去重；过期任务目录和不再引用的共享 Blob 会回收。

## 配置 Docker

### 一键切换

Donkey 会按当前访问域名动态生成脚本：

```bash
curl -fsSL https://donkey.example.com/helper | sudo sh -s -- configure
```

```powershell
irm https://donkey.example.com/helper.win | iex
```

管理界面的「设置与部署」会显示替换成实际域名后的 Linux、macOS、Windows 和临时拉取命令。动态脚本不包含用户名、密码或 Token。

一键脚本只配置 Docker Hub 的 `registry-mirrors`，不会把 `ghcr.io`、Quay 等任意 Registry 地址自动改写，也不会安装 Docker 或保存 Registry 凭据。Linux 需要 root，macOS / Windows 需要 Docker Desktop。非 Docker Hub 镜像请使用 Donkey 命名空间：

```bash
docker pull donkey.example.com/ghcr/owner/image:tag
```

也可以直接使用 GitHub 上的通用脚本并显式传入地址：

Linux：

```bash
curl -fsSL https://raw.githubusercontent.com/lj5645/donkey/main/scripts/helper.sh \
  | sudo sh -s -- configure --url https://registry.example.com --username registry-user
```

macOS：

```bash
curl -fsSL https://raw.githubusercontent.com/lj5645/donkey/main/scripts/helper.sh \
  | sh -s -- configure --url https://registry.example.com --username registry-user
```

Windows PowerShell：

```powershell
$env:DONKEY_URL = 'https://registry.example.com'
$env:DONKEY_USERNAME = 'registry-user'
irm https://raw.githubusercontent.com/lj5645/donkey/main/scripts/helper.ps1 | iex
```

Helper 会先备份已有配置，只合并镜像源字段。可以先加 `--dry-run` 查看改动。Linux / macOS 使用以下命令恢复备份：

```bash
sh scripts/helper.sh restore --backup /path/to/daemon.json.donkey.TIMESTAMP.bak
```

直接执行网络脚本有供应链风险。更稳妥的方式是先下载脚本，核对仓库内容后再运行。

### 临时使用

不修改 Docker daemon 时，可以直接把 Donkey 当 Registry 使用：

```bash
docker login registry.example.com
docker pull registry.example.com/library/alpine:latest
```

Helper 也可以只输出临时命令：

```bash
curl -fsSL https://raw.githubusercontent.com/lj5645/donkey/main/scripts/helper.sh \
  | sh -s -- temporary --url https://registry.example.com
```

### 手工设置镜像源

Linux 的 `/etc/docker/daemon.json`：

```json
{
  "registry-mirrors": ["https://registry.example.com"]
}
```

Docker daemon 的 `registry-mirrors` 通常只接管 Docker Hub 拉取，不会自动代理 `ghcr.io` 等任意 Registry。Docker Hub 可以继续使用原镜像名（例如 `docker pull alpine`）；GHCR 请显式使用 Donkey 的命名空间地址，例如 `docker pull registry.example.com/ghcr/owner/image:tag`。

然后重启 Docker：

```bash
sudo systemctl restart docker
```

## CONNECT 模式

当宿主机不能直接映射 443 时，可以让 Docker daemon 连接管理端口的 CONNECT 代理，再把指定域名重映射到 Registry 端口：

```dotenv
DONKEY_PROXY_AUTH=proxy-user:proxy-password
DONKEY_CONNECT_REMAP=registry.example.com:443=127.0.0.1:5443
```

Docker daemon 代理：

```text
http://proxy-user:proxy-password@donkey-host:5003
```

非重映射 CONNECT 请求必须匹配 `DONKEY_CONNECT_ALLOW`。未配置认证时 CONNECT 默认禁用。

## 缓存参数

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DONKEY_MAX_CACHE_BYTES` | `53687091200` | 最大缓存 50 GiB |
| `DONKEY_CACHE_POLICY` | `balanced` | `balanced`、`lru` 或 `lfu` |
| `DONKEY_CACHE_HIGH_WATERMARK` | `0.90` | 达到该比例时开始回收 |
| `DONKEY_CACHE_LOW_WATERMARK` | `0.80` | 回收到该比例后停止 |
| `DONKEY_CACHE_TTL` | 空 | 可选，例如 `30d`、`12h` |
| `DONKEY_PUBLIC_BEARER_CACHE_ENABLED` | `false` | 显式允许未配置上游认证的公共命名空间跨 Bearer 令牌轮换复用 Blob；认证节点和不同命名空间始终隔离 |
| `DONKEY_CHUNK_SIZE` | `2097152` | 上游 Range 分片大小 |
| `DONKEY_ADAPTIVE_CHUNKING_ENABLED` | `true` | 根据 Blob 大小和节点容量在 2–8 MiB 内自动选择分片 |
| `DONKEY_CHUNK_CONCURRENCY` | `32` | 关闭自动并发计算后使用的单个 Blob 手动上限 |
| `DONKEY_AUTOMATIC_CONCURRENCY_ENABLED` | `true` | 自动汇总所有启用节点的并发容量，最高 64 |
| `DONKEY_PARALLEL_THRESHOLD` | `8388608` | 大于该值才启用分片 |
| `DONKEY_RESUMABLE_THRESHOLD` | `8388608` | 大于该值且上游支持 Range 时启用断点续传 |
| `DONKEY_SCHEDULER_POLICY` | `balanced` | `balanced` 或 `speed-first` |
| `DONKEY_SCHEDULER_ALGORITHM` | `current-balanced` | `current-balanced` 适合稳定节点；`projected-completion` 综合吞吐、延迟、成功率和在途负载，适合速度差异或波动明显的节点 |
| `DONKEY_UPSTREAM_TIMEOUT` | `30s` | 单个上游请求超时 |
| `DONKEY_STREAM_FALLBACK_TIMEOUT` | `10s` | 完整缓存下载超过该时间后切换流式响应 |
| `DONKEY_PARTIAL_TTL` | `1h` | 断点临时文件最长保留时间 |
| `DONKEY_MAX_EXPORT_BYTES` | `21474836480` | 镜像工具产物和共享 Blob 总配额 20 GiB |
| `DONKEY_EXPORT_TTL` | `7d` | 已完成镜像任务产物保留时间 |
| `DONKEY_PULL_LOGGING_ENABLED` | `true` | 是否记录并显示镜像拉取历史 |
| `DONKEY_PULL_LOG_RETENTION_DAYS` | `30` | 拉取历史保留天数 |
| `DONKEY_PULL_LOG_MAX_ENTRIES` | `10000` | 拉取历史最大条数 |
| `DONKEY_MEDIA_TYPE_FALLBACK` | `false` | 客户端未声明 OCI 能力时，补齐 Accept 并把响应媒体类型降级为 Docker 格式（用于 ghcr.io 这类只提供 OCI 且不做降级的上游）。只改写按 tag 取到的 manifest；按 digest 取 manifest 的请求逐字节透传，避免破坏客户端的内容寻址校验 |

节点分配使用真实下载吞吐、成功率和当前连接负载。`balanced` 按有效吞吐加权分配，`speed-first` 优先使用有效吞吐更高的节点；`projected-completion` 还结合请求大小与延迟估算完成时间。两种算法均保留约 1/8 的调度机会，优先试用空闲的未测速或刚恢复节点；已经在测速的节点不会持续获得额外探索请求。HEAD 等零字节探测不更新吞吐估计。

并行收益只汇总实际并发槽位能使用的 Range 源吞吐，并计入分片请求轮次的延迟，不把所有候选节点的带宽直接相加。没有吞吐观测的多源仍保守地先执行单源请求。

完整下载、流式下载、Range 分片、Registry 透传、节点探测和镜像工具的节点请求共享每节点并发上限及总计 64 个请求名额；探测额外共享 8 个名额。能力缓存命中不占探测名额，也不重复记录传输。首个可用源支持小 Blob 立即下载，大 Blob 最多额外等待 100ms 收集兼容源，不再等待所有慢节点。未完成探测的源保留为按需回退候选，不抢占可用的已确认源；每次换源仍严格校验范围、长度与摘要。未知长度的成功响应使用完整单源下载，在 EOF 后校验摘要再缓存。

流式 Blob 的内部数据缓冲按字节计账：单个 Blob 最多 64 MiB，所有流式 Blob 共享 256 MiB，覆盖在途分片、排序结果和下游队列；数据交给 HTTP body 消费端时释放额度，不包含 HTTP 栈和消费端自行保留的数据。已开始的 Range 读取独立运行，不因下游暂时停止读取而停止轮询；客户端断开会取消在途读取、续传和退避并释放名额。流式下载中受慢客户端或磁盘等待明显影响的样本不更新节点吞吐估计，仍记录健康状态和成功字节。

客户端持续不读数据时，按 `DONKEY_UPSTREAM_TIMEOUT` 终止停滞的流式响应，等待字节额度也受该时限约束；客户端停读或本地 I/O 失败不计为上游节点失败。连续 4 次无字节进展响应或达到 `min(DONKEY_UPSTREAM_TIMEOUT, 30s)` 的无进展时限后终止续传，真实偏移前进会刷新预算，不限制整个大文件的传输时长。429、408 和 5xx 的 Range 响应有限重试，`Retry-After` 支持秒数和 HTTP 日期，单次等待最高 2 秒；错误范围仍被拒绝。连接释放后唤醒等待任务，并保留低频状态重检。续传按已落盘长度计算偏移，持久分片按实际字节范围区分，避免调整分片大小后误用旧数据。

匿名公共 Blob 按 digest 去重。带上游 Authorization 的请求会加入不可逆授权作用域，避免私有内容跨凭据命中。

缓存、调度和续传参数也可以在管理界面的“运行时参数”中修改，保存到 SQLite，并在服务重启后恢复；环境变量仅作为首次启动默认值。

完整数据目录备份、SQLite 在线备份、恢复校验和 NAS 注意事项见 [备份与恢复](docs/BACKUP_AND_RECOVERY.md)。

## 本地开发

```bash
pnpm --dir frontend install --frozen-lockfile --ignore-scripts
pnpm --dir frontend build
pnpm --dir frontend dev
cargo run
```

生产构建必须先生成前端资源：

```bash
pnpm --dir frontend build
cargo build --release --locked
```

验证：

```bash
pnpm --dir frontend lint
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

## English summary

Donkey is a self-hosted Rust OCI Registry pull-through proxy, maintained in this repository (originally derived from `ca-x/donkey`; upstream is no longer active).

It provides multi-source Range downloads, digest verification, filesystem caching, encrypted Registry credentials, local/OIDC administration sessions, image extraction/export/copy tools, CONNECT tunneling, and an embedded React console. v0.2.0 requires a clean SQLite database. Docker Hub uses the root namespace (`registry.example.com/library/alpine`), while GHCR uses the built-in `/ghcr` namespace (`registry.example.com/ghcr/owner/image`); Docker daemon `registry-mirrors` normally applies only to Docker Hub. With `DONKEY_REGISTRY_HOST_SUFFIX` set, `ghcr.example.com/owner/image` also works and routes by host name instead of requiring the `/ghcr` path prefix. See `.env.example` for deployment settings.

## License

[MIT](LICENSE)

安全问题和已知依赖 advisory 处理见 [SECURITY.md](SECURITY.md)。
