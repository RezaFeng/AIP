# Y-Point 部署手册

本文用于将 Y-Point 纯后端（API + 独立 Worker）部署到本机 Docker 或单台 Linux 内网服务器。所有容器定义收敛在 `docker/` 目录（2 份 Compose 文件 + 2 份 Dockerfile），所有配置统一由仓库根目录单一 `.env` 文件驱动（12-Factor）。前端工作台由独立仓库 `nashu-aip` 单独部署并对接本服务。

[文档总览](README.md) · [项目首页](../README.md)

## 1. 目录资产与前提条件

宿主机需要安装并启动 **Docker Engine**（或 Docker Desktop）与 **Docker Compose 插件 v2.24+**，无需在宿主机安装 Python、uv、Node.js 或数据库。

`docker/` 目录清单：

| 文件 | 作用 |
| --- | --- |
| `docker/Dockerfile` | 精简 API / Worker 统一后端镜像（Python 3.12 + `uv.lock` 生产依赖含 OTLP，仅含 `ca-certificates` 与 `libstdc++6`，运行用户 `10001:10001`）。 |
| `docker/Dockerfile.code-sandbox` | 唯一代码执行沙箱镜像（预装 CJK/公文字体、办公/PDF 与联网 Python 库、`curl`/`wget`/`ping`/`dig`/`jq`/`7z`/`git`/`ripgrep`/`pandoc`/`ffmpeg`/`libreoffice-nogui` 等 CLI 工具与 `sandbox/yp_fs.py`）。 |
| `docker/docker-compose.yml` | 主编排文件：包含 `db`（PostgreSQL 16）、`redis`（Redis 7.4）、`rustfs`（RustFS S3 对象存储，Apache 2.0，端口 `9000` S3 API / `9001` Console）、`migrate`、`api`、`worker`，以及可选 `--profile sandbox`（OpenSandbox 控制面）与 `--profile observability`（离线 Arize Phoenix）。 |
| `docker/docker-compose.local.yml` | 本地开发热挂载覆盖文件：仅构建 `runtime-base` 依赖层并只读挂载 `app`、`migrations`、`sandbox`、`docker` 与 `alembic.ini`。 |
| `docker/entrypoint.sh`、`docker/preflight.py` | 容器启动前自动执行安全预检：校验密钥强度与纯 S3 凭据（拒绝生产默认 `rustfsadmin`），幂等自动创建 S3 存储桶并按 `ALLOW_ORIGINS` 配置 Bucket CORS，同时安全清理 `/tmp/yp-*` 遗留临时文件。 |
| `docker/healthcheck.py` | `api`（校验 `/health/live`）与 `worker`（逐进程核对数据库心跳）探针。 |
| `docker/redis-entrypoint.sh` | 从环境变量动态生成 Redis tmpfs 配置（开启 AOF、拒绝命令行明文密码）。 |
| `docker/opensandbox.toml.example` | OpenSandbox 控制面配置模板（供 `--profile sandbox` 使用）。 |

## 2. 快速部署（两步启动）

在仓库根目录准备 `.env` 并启动核心栈：

```bash
cp .env.example .env
```

编辑 `.env`，至少修改以下生产必填项（`docker/preflight.py` 会在容器启动前强制校验）：

```dotenv
ENV=production
DEBUG=False
DOCS_ENABLE=False

# 至少 32 字符随机密钥
SECRET_KEY=<32位以上随机密钥>
# 有效 Fernet 密钥（用于加密供应商与 MCP 凭据）
CREDENTIAL_ENCRYPTION_KEY=<Fernet密钥>

# 数据库与 Redis 密码（由容器与后端共同读取；REDIS_PWD 仅允许字母/数字/_/-）
POSTGRES_USER=postgres
POSTGRES_PASSWORD=<数据库强密码>
POSTGRES_DB=y_point
REDIS_PWD=<Redis强密码>

# 纯 S3 对象存储凭据（默认同时被配套 rustfs 容器与后端读取；生产禁止保留默认 rustfsadmin）
ARTIFACT_S3_BUCKET=y-point
ARTIFACT_S3_ACCESS_KEY_ID=<独立S3访问键>
ARTIFACT_S3_SECRET_ACCESS_KEY=<独立S3密钥>
# 如需切换为外部企业 Ceph RGW / OBS / OSS（而非配套 rustfs 容器），额外设置：
# DOCKER_ARTIFACT_S3_ENDPOINT_URL=https://s3.example.internal

# 如需内网其他机器直接访问，修改监听地址与端口（默认 127.0.0.1:18080）
YPOINT_BIND_IP=0.0.0.0
YPOINT_HTTP_PORT=18080
# 若前端经纯 HTTP 访问且使用浏览器 Cookie 会话，显式关闭 Secure：
# STREAM_COOKIE_SECURE=False
```

生成随机密钥与 Fernet 密钥（在具备 Python 环境或容器内均可执行）：

```bash
python3 -c "import secrets; print(secrets.token_urlsafe(48))"
docker run --rm python:3.12-slim python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

启动核心服务栈并等待健康检查通过（因 Compose 文件位于 `docker/` 而 `.env` 位于仓库根目录，需显式携带 `--env-file .env` 使 Compose 的 `${VAR}` 变量插值生效）：

```bash
docker compose --env-file .env -f docker/docker-compose.yml up -d
docker compose --env-file .env -f docker/docker-compose.yml ps
```

启动顺序：`db` 与 `rustfs` 健康 -> `migrate` 执行预检（自动确保 S3 桶存在）并运行 `alembic upgrade head`（单一基线 `migrations/versions/001_initial.py`）后退出 0 -> `redis` 健康 -> `api` 与 `worker` 就绪。RustFS 默认同时在 `127.0.0.1:9000`（S3 API）与 `127.0.0.1:9001`（Web Console）提供服务。

## 3. 创建首位管理员

仅在新数据库首次部署时执行一次，交互输入两次密码：

```bash
docker compose --env-file .env -f docker/docker-compose.yml exec api python -m app.ops create-admin admin
```

核对健康探针：

```bash
curl -s http://127.0.0.1:18080/health/live
curl -s http://127.0.0.1:18080/health/ready
```

`/health/ready` 在数据库可达且存在活跃 `worker` 心跳时返回 HTTP 200。

## 4. 可选 Profile 与本地热挂载

### 启用独立代码沙箱（`--profile sandbox`）

当需要 `execute_python`、`run_command` 及会话级有状态容器沙箱时，先构建唯一代码沙箱镜像 `docker/Dockerfile.code-sandbox`：

```bash
docker build -f docker/Dockerfile.code-sandbox -t y-point-code-sandbox:1 .
```

准备 OpenSandbox 配置文件（不要直接在线上沿用示例密码），例如复制 `docker/opensandbox.toml.example` 为仓库外或被忽略的 `opensandbox.toml` 并修改 `api_key`，然后在 `.env` 中配置：

```dotenv
CODE_SANDBOX_ENABLED=True
SANDBOX_BACKEND=opensandbox
SANDBOX_SERVICE_URL=http://sandbox:8090
SANDBOX_SERVICE_API_KEY=<与 opensandbox.toml 中一致的 api_key>
CODE_SANDBOX_IMAGE=y-point-code-sandbox:1
OPENSANDBOX_CONFIG=/absolute/path/to/opensandbox.toml
# Linux 宿主机需将宿主机 docker 组 GID 传入（stat -c '%g' /var/run/docker.sock）
# YPOINT_DOCKER_GID=999
```

启动核心栈与独立沙箱控制面：

```bash
docker compose --env-file .env -f docker/docker-compose.yml --profile sandbox up -d
```

开启 `--profile sandbox` 时，Compose 会自动创建独立的自定义桥接网络 `y-point-sandbox`（可通过 `YPOINT_SANDBOX_NETWORK` 覆盖，默认 `enable_icc=false`）。沙箱默认配置 `SANDBOX_NETWORK_DENY_DEFAULT=False`，接入 `y-point-sandbox` 后经 Docker 内嵌 DNS `127.0.0.11` 继承宿主机 DNS 与出网策略，同时与 `backend` 内部服务及沙箱间横向直连隔离；如需严格断网隔离，请在 `.env` 中设置 `SANDBOX_NETWORK_DENY_DEFAULT=True` 并将 `opensandbox.toml` 的 `[docker].network_mode` 改回 `"bridge"`（OpenSandbox 1.3.0 的 egress sidecar 仅支持 `"bridge"` 模式）。

业务容器 `api` 与 `worker` 始终不挂载宿主 `/var/run/docker.sock`、不安装 `docker-cli`，控制面/数据面分离设计详见 [独立沙箱与工具架构规范](sandbox-architecture-spec-261209.md)。

### 启用离线 Arize Phoenix 遥测（`--profile observability`）

Y-Point 内置原生 Pydantic AI OpenTelemetry OTLP/HTTP 导出（[app/core/telemetry.py](../app/core/telemetry.py)），支持一键拉起离线 Arize Phoenix 看板（默认监听 `127.0.0.1:6006`）：

1. 在 `.env` 中设置：
   ```dotenv
   OTEL_EXPORTER_OTLP_ENDPOINT=http://phoenix:6006/v1/traces
   OTEL_SERVICE_NAME=y-point
   ```
2. 启动含 `observability` Profile 的服务栈：
   ```bash
   docker compose --env-file .env -f docker/docker-compose.yml --profile observability up -d
   ```
3. 浏览器打开 `http://127.0.0.1:6006` 即可按 W3C Trace 树查看主运行、模型调用、工具调用及跨 Worker 子代理全链路追踪。留空 `OTEL_EXPORTER_OTLP_ENDPOINT` 时零开销关闭。

### 同时启用所有可选 Profile 或本地热挂载

```bash
# 同时启用沙箱 + 离线 Phoenix
docker compose --env-file .env -f docker/docker-compose.yml --profile sandbox --profile observability up -d

# 本地源码热挂载开发（修改 app/ 后直接 restart api worker 生效，无需重打完整镜像）
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml restart api worker
```

## 5. 反向代理与 HTTPS

`docker/docker-compose.yml` 仅暴露纯 HTTP 后端 API（默认 `127.0.0.1:18080`）。生产对外暴露建议在前端网关（Nginx / Caddy / 企业 SLB）终止 HTTPS 并反向代理至 `api`：

- 为 `/api/v2/sessions/*/runs` 与 `/api/v2/runs/*/stream` 关闭响应缓冲（如 Nginx `proxy_buffering off; proxy_cache off;`）并设置充足读超时，避免截断 SSE 长流。
- 正确传递 `Host`、`X-Forwarded-Proto` 与 `X-Forwarded-For`（`uvicorn` 已默认开启 `--proxy-headers`）。
- 外部网关终止 HTTPS 时，在 `.env` 保持 `STREAM_COOKIE_SECURE=True`（生产默认）；内网纯 HTTP 时按需设置 `STREAM_COOKIE_SECURE=False`。
- `api` 容器自带 CORS 配置（`ALLOW_ORIGINS`、`ALLOW_CREDENTIALS`），与独立前端 `nashu-aip` 跨域联调时按需在 `.env` 收敛允许来源。

### 内网离线使用 Swagger UI

在允许查看接口文档的环境启用 `DOCS_ENABLE=True`。浏览器只需能访问后端，网关需同时转发 `/docs`、`/api/v2/openapi.json` 和 `/static/`。生产环境按访问策略限制这些路径。

部署时保留 `app/static/` 下的 `swagger-ui-bundle.js`、`swagger-ui.css` 和 `favicon.png`。FastAPI 使用 bundle 内置的 `SwaggerUIStandalonePreset`，无需外部 CDN。断开公网后用无缓存浏览器打开 `/docs`，展开一个接口即可验证。

## 6. 纯 S3 存储、多实例直传部署与日常运维

- **持久化数据卷与容器 `/tmp` 磁盘卷**：`postgres-data`（PostgreSQL 业务库与 `yp_run_step_snapshot`）、`redis-data`（Redis AOF）、`rustfs-data`（配套 RustFS 对象存储数据卷，保存全部产物、Skill 不可变包、派生缓存与沙箱休眠快照）、`phoenix-data`（Phoenix 本地数据）。业务容器 `api` 与 `worker` 全程以只读根文件系统（`read_only: true`）无状态运行，无本地持久化产物卷；两者的 `/tmp` 均挂载独立本地磁盘卷（`api-tmp:/tmp` 与 `worker-tmp:/tmp`，不再使用内存 `tmpfs`），以安全承载最大 100 MiB 单文件的预签名完成校验与临时解包，避免挤占容器内存（启动时 `docker/preflight.py` 会自动清理异常崩溃残留的 `/tmp/yp-*` 文件）。
- **多实例生产部署：S3 预签名直传两种接入模式**：
  客户端上传统一走 `POST /api/v2/artifacts/uploads/init` → 浏览器直传 `PUT` S3 预签名 URL → `POST /api/v2/artifacts/uploads/{artifact_id}/complete`，生产网关按网络拓扑二选一配置：
  1. **独立 S3 域名模式（推荐）**：在 `.env` 显式设置 `ARTIFACT_S3_PUBLIC_ENDPOINT_URL=https://s3.example.com`（与内部高速访问地址 `DOCKER_ARTIFACT_S3_ENDPOINT_URL` 解耦）。浏览器直连该独立域名完成 `PUT` 上传，零流量经过应用网关；需确保对象存储桶放行前端来源的 CORS（`docker/preflight.py` 已按 `ALLOW_ORIGINS` 自动调用 `PutBucketCors` 配置 `PUT`/`GET`/`HEAD` 与 `ExposeHeaders: ["ETag"]`；外部云厂商对象存储若未授予 `PutBucketCors` 权限，请在云控制台手工配置等效 CORS 规则）。
  2. **Nginx / Ingress `/<bucket>/` 同源反代模式**：当内网仅开放单一入口域名且无法为对象存储单独开放公网/内网端口时，保持 `ARTIFACT_S3_PUBLIC_ENDPOINT_URL` 留空（或设为网关同源地址如 `https://app.example.com`）。后端会基于当前请求 origin 签发 path-style 预签名 URL（如 `https://app.example.com/y-point/y-point/artifacts/<key>?X-Amz-...`），在 Nginx / Kubernetes Ingress 中按桶名前缀将 `/<bucket>/` 反向代理至后端 S3 服务（如 `http://rustfs:9000`）：
     ```nginx
     location /y-point/ {
         proxy_pass http://rustfs:9000;
         proxy_http_version 1.1;
         proxy_request_buffering off;
         proxy_buffering off;
         client_max_body_size 110m;
         # 保持与后端签发 SigV4 URL 时一致的 Host，避免 SignatureDoesNotMatch
         proxy_set_header Host $http_host;
     }
     ```
     注意：若后端以 `https://app.example.com` 签名，则 `proxy_set_header Host $http_host;` 必须与签名时的主机名和端口完全一致，且 `client_max_body_size` 需略大于 `ARTIFACT_UPLOAD_MAX_BYTES`（默认 100 MiB，建议至少 `110m`）。
- **Kubernetes 多副本部署 `/tmp` 卷规范**：
  在 Kubernetes Deployment 中为 `api` 与 `worker` Pod 挂载节点本地盘 `emptyDir` 到 `/tmp`（**严禁设置 `medium: Memory`**，防止大文件校验或并发上传撑爆 Pod 内存触发 OOMKilled），并显式限制容量上限：
  ```yaml
  volumes:
    - name: app-tmp
      emptyDir:
        sizeLimit: 4Gi
  volumeMounts:
    - name: app-tmp
      mountPath: /tmp
  ```
- **切换至外部企业 S3（Ceph RGW / 华为云 OBS / 阿里云 OSS 等）**：
  1. 在 `.env` 中设置 `DOCKER_ARTIFACT_S3_ENDPOINT_URL`（以及宿主机访问用的 `ARTIFACT_S3_ENDPOINT_URL`、按需设置 `ARTIFACT_S3_PUBLIC_ENDPOINT_URL`）、`ARTIFACT_S3_BUCKET`、`ARTIFACT_S3_REGION`、`ARTIFACT_S3_ACCESS_KEY_ID`、`ARTIFACT_S3_SECRET_ACCESS_KEY`；
  2. `docker/preflight.py` 会在容器启动前自动校验 S3 连通性、幂等确保目标桶存在并尝试下发 Bucket CORS 规则；
  3. 如不再需要内置 RustFS，可在部署时只启动外部依赖对应的业务服务或对接企业现有对象存储集群。
- **高并发 SSE 水平扩容说明**：`api` 容器启用 `REDIS_ENABLED=true` 后，每进程仅复用 **1 条** 共享 Redis Pub/Sub 连接（`yp:stream:notify`）多路唤醒所有并发 SSE 客户端，并将数据库鉴权复核周期收敛至 30 秒（配合零 DB 内存 JWT 过期即断），可直接横向扩展多台 `api` 承载万级长连接。
- **日常命令**：
  ```bash
  # 查看状态与近期日志（容器默认按 20m x 5 压缩轮转）
  docker compose --env-file .env -f docker/docker-compose.yml ps
  docker compose --env-file .env -f docker/docker-compose.yml logs --tail 100 -f api worker

  # 更新镜像并自动执行数据库迁移（停机维护窗口前务必先备份 postgres-data、rustfs-data 与 .env）
  docker compose --env-file .env -f docker/docker-compose.yml build
  docker compose --env-file .env -f docker/docker-compose.yml up -d

  # 优雅停止（保留全部数据卷，切勿随意加 -v）
  docker compose --env-file .env -f docker/docker-compose.yml down
  ```

## 7. 常见排查

| 现象 | 检查与处理 |
| --- | --- |
| `migrate` / `api` / `worker` 启动即退出 | 执行 `docker compose --env-file .env -f docker/docker-compose.yml logs migrate api` 查看 `docker/preflight.py` 报错，确认 `ENV=production`（或 `staging`）、`DEBUG=False`、`SECRET_KEY >= 32`、`CREDENTIAL_ENCRYPTION_KEY` 为合法 Fernet 密钥，且 `ARTIFACT_S3_ACCESS_KEY_ID` / `ARTIFACT_S3_SECRET_ACCESS_KEY` 已替换为非 `rustfsadmin` 的强凭据。 |
| `rustfs` 不健康或对象读写失败 | 查看 `docker compose --env-file .env -f docker/docker-compose.yml logs rustfs` 核对 `http://127.0.0.1:9000/health/ready`，并确认 `.env` 中 `ARTIFACT_S3_ACCESS_KEY_ID` / `ARTIFACT_S3_SECRET_ACCESS_KEY` 在初始化 `rustfs-data` 卷后保持一致。 |
| `redis` 容器不健康或报错密码非法 | 核对 `.env` 中 `REDIS_PWD` 仅含字母、数字、下划线或短横线，且不要在初始化卷后随意改动导致前后端不匹配。 |
| `/health/ready` 返回 503 | 查看 `worker` 日志确认进程正常心跳且未因数据库、Redis 或 S3 连接异常退出。 |
| 独立沙箱不可用 | 确认启动命令携带 `--profile sandbox`，已构建 `y-point-code-sandbox:1` 镜像，`.env` 中 `SANDBOX_SERVICE_URL=http://sandbox:8090` 与 `opensandbox.toml` 密钥一致，且 `YPOINT_DOCKER_GID` 拥有宿主机 Docker socket 访问权。 |
| Phoenix 看不到 Trace | 确认启动携带 `--profile observability` 且 `.env` 已配置 `OTEL_EXPORTER_OTLP_ENDPOINT=http://phoenix:6006/v1/traces` 并重启 `api` 与 `worker`。 |
