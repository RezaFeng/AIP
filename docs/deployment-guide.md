# 部署手册

[文档总览](README.md) · [项目首页](../README.md)

本手册说明如何用 Docker Compose 在本机或 Linux 内网服务器一键部署 Loom 统一前后端（API + 独立 Worker + Web 前端）。所有容器配置放在 `docker/` 目录，环境变量集中放在仓库根目录的 `.env` 文件。

## 1. 需要什么前提

宿主机安装并启动 Docker Engine（或 Docker Desktop）与 Docker Compose v2.24+ 即可，不需要在宿主机装 Python、uv、Node.js 或数据库。

`docker/` 目录说明：

| 文件 | 用途 |
| --- | --- |
| `docker/Dockerfile` | API / Worker 统一后端镜像（Python 3.12 + 生产依赖，运行用户 `10001:10001` `loom`）。 |
| `docker/Dockerfile.web`、`docker/Dockerfile.web.dockerignore` | 前端 `web/` 构建与非特权 Nginx 托管镜像（`deps` 阶段供本地热挂载复用，最终 `runtime` 阶段运行用户 `101:101`，只读根文件系统）。 |
| `docker/nginx.web.conf` | Nginx 同源反代配置：静态资源、`/api/`（关闭缓冲支持 SSE）、`/loom/`（透传 `Host` 支持 S3 SigV4 直传）。 |
| `docker/Dockerfile.code-sandbox` | 代码沙箱镜像（预装 CJK 字体、文档/PDF 库、常用 CLI 工具和 `sandbox/loom_fs.py`）。 |
| `docker/docker-compose.yml` | 主编排：`db`（PostgreSQL 16 + pgvector）、`redis`（Redis 7.4）、`rustfs`（S3 对象存储）、`phoenix`（Arize Phoenix OTLP 追踪看板，默认必选）、`migrate`、`api`、`worker`、`web`，以及可选 `--profile sandbox`。 |
| `docker/docker-compose.local.yml` | 本地开发全栈热挂载覆盖文件：后端改代码后直接重启 `api` / `worker`，前端 `web` 以 Vite HMR 实时热更新（仅依赖锁文件变更时需重打基础镜像）。 |
| `docker/entrypoint.sh`、`docker/preflight.py` | 启动预检：检查密钥强度与 S3 凭据，自动建桶并配置 Bucket CORS，清理 `/tmp/loom-*` 遗留临时文件。 |
| `docker/healthcheck.py` | `api`（`/health/live`）与 `worker`（数据库心跳）健康探针。 |
| `docker/redis-entrypoint.sh` | 从环境变量生成 Redis 配置（开启 AOF，不把密码放命令行）。 |
| `docker/opensandbox.toml.example` | OpenSandbox 控制面配置模板。 |

## 2. 两步启动核心栈

先复制配置模板：

```bash
cp .env.example .env
```

编辑 `.env`，至少修改以下生产必填项（启动预检会强制校验）：

```dotenv
ENV=production
DEBUG=False
DOCS_ENABLE=False

SECRET_KEY=<32位以上随机密钥>
CREDENTIAL_ENCRYPTION_KEY=<合法 Fernet 密钥>

POSTGRES_USER=postgres
POSTGRES_PASSWORD=<数据库强密码>
POSTGRES_DB=loom
REDIS_PWD=<Redis强密码，仅允许字母/数字/_/- >

# 生产禁止保留默认 rustfsadmin
ARTIFACT_S3_BUCKET=loom
ARTIFACT_S3_ACCESS_KEY_ID=<独立S3访问键>
ARTIFACT_S3_SECRET_ACCESS_KEY=<独立S3密钥>
# 切换外部企业 Ceph RGW / OBS / OSS 时取消注释：
# DOCKER_ARTIFACT_S3_ENDPOINT_URL=https://s3.example.internal

LOOM_BIND_IP=0.0.0.0
LOOM_WEB_PORT=5180
LOOM_HTTP_PORT=18080
```

生成随机密钥与 Fernet 密钥：

```bash
python3 -c "import secrets; print(secrets.token_urlsafe(48))"
docker run --rm python:3.12-slim python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

启动服务（因为 Compose 文件在 `docker/` 目录而 `.env` 在根目录，需要显式加 `--env-file .env`）：

```bash
docker compose --env-file .env -f docker/docker-compose.yml up -d
docker compose --env-file .env -f docker/docker-compose.yml ps
```

启动顺序：`db` 与 `rustfs` 就绪 → `migrate` 执行预检并跑 `alembic upgrade head`（单一基线 `migrations/versions/001_initial.py`）后退出 → `redis` 就绪 → `api` 与 `worker` 上线 → `web` 托管前端并反代 `/api/` 与 `/loom/`（默认 `http://127.0.0.1:5180`）。

## 3. 创建首位管理员并检查健康

仅首次部署执行一次：

```bash
docker compose --env-file .env -f docker/docker-compose.yml exec api python -m app.ops create-admin admin
docker compose --env-file .env -f docker/docker-compose.yml exec api python -m app.ops sync-platform-skills
curl -s http://127.0.0.1:18080/health/live
curl -s http://127.0.0.1:18080/health/ready
```

`/health/ready` 在数据库可达且存在活跃 `worker` 心跳时返回 `200`。

## 4. 按需启用可选组件

### 启用独立代码沙箱（`COMPOSE_PROFILES=sandbox`）

先构建沙箱镜像，再复制 `docker/opensandbox.toml.example` 到仓库外并修改 `api_key`：

```bash
docker build -f docker/Dockerfile.code-sandbox -t loom-code-sandbox:1 .
```

在 `.env` 里补充（推荐直接配置 `COMPOSE_PROFILES=sandbox`，后续 `up -d` / `restart` / `ps` / `down` 都会自动包含 `sandbox`，无需每次手敲 `--profile sandbox`）：

```dotenv
COMPOSE_PROFILES=sandbox
CODE_SANDBOX_ENABLED=True
SANDBOX_BACKEND=opensandbox
SANDBOX_SERVICE_URL=http://sandbox:8090
SANDBOX_SERVICE_API_KEY=<与 opensandbox.toml 一致的 api_key>
CODE_SANDBOX_IMAGE=loom-code-sandbox:1
OPENSANDBOX_CONFIG=/absolute/path/to/opensandbox.toml
# Linux 宿主机传入 docker 组 GID（stat -c '%g' /var/run/docker.sock）
# LOOM_DOCKER_GID=999
```

启动（如未在 `.env` 中设置 `COMPOSE_PROFILES=sandbox`，也可按次传入 `--profile sandbox`）：

```bash
docker compose --env-file .env -f docker/docker-compose.yml up -d
```

Compose 会创建独立网络 `loom-sandbox`（默认 `enable_icc=false`）。如需完全禁止沙箱出网，设置 `SANDBOX_NETWORK_DENY_DEFAULT=True` 并把 `opensandbox.toml` 的 `[docker].network_mode` 改回 `"bridge"`。业务容器 `api` 与 `worker` 始终不挂 `docker.sock`，详见 [沙箱与工作区](sandbox-and-workspace.md)。

### Arize Phoenix 追踪看板（默认必选）

Compose 默认启动 `phoenix`（监听 `http://127.0.0.1:6006`）并自动为 `api` 与 `worker` 注入 `OTEL_EXPORTER_OTLP_ENDPOINT=http://phoenix:6006/v1/traces`，无需额外传 `--profile observability`；如需对接外部 OTLP 后端，在 `.env` 显式覆盖 `OTEL_EXPORTER_OTLP_ENDPOINT` 即可。

### 本地源码热挂载与日常重启

前端 `web` 在热挂载模式下以 Vite HMR 实时生效；后端源码通过只读 bind mount 挂入容器，仅执行 `up -d` 不会重启已在运行的 `api` / `worker`，改完后端代码请直接 `restart api worker`（`.env` 已设 `COMPOSE_PROFILES=sandbox` 时会自动带上沙箱）：

```bash
# 拉起全栈热挂载栈
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d
# 修改后端源码后快速重启
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml restart api worker
# 新增数据库迁移后先跑 migrate 再重启后端（migrate 跑完显示 Exited (0) 为正常现象）
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d migrate && \
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml restart api worker
```

## 5. 反向代理、HTTPS 与离线 Swagger

- 给 `/api/v2/sessions/*/runs` 和 `/api/v2/runs/*/stream` 关闭响应缓冲（如 Nginx `proxy_buffering off; proxy_cache off;`）并调大读超时，避免截断 SSE 长连接。
- 透传 `Host`、`X-Forwarded-Proto` 和 `X-Forwarded-For`。
- 允许查看文档的环境打开 `DOCS_ENABLE=True`，网关需转发 `/docs`、`/api/v2/openapi.json` 和 `/static/`。`app/static/` 已内置 Swagger 资源，断网也能直接打开。

## 6. 对象存储直传与多副本运维

- **持久化卷与 `/tmp` 磁盘卷**：`postgres-data`、`redis-data`、`rustfs-data`、`phoenix-data` 保存持久化数据。`api` 与 `worker` 以只读根文件系统无状态运行，`/tmp` 挂载独立本地磁盘卷（不要用内存 `tmpfs` 或 Kubernetes `emptyDir.medium: Memory`），以免大文件校验撑爆内存。
- **S3 预签名直传两种接法**：
  1. **独立 S3 域名（推荐）**：设置 `ARTIFACT_S3_PUBLIC_ENDPOINT_URL=https://s3.example.com`，浏览器直连对象存储，不经应用网关。
  2. **同源反代 `/<bucket>/`**：留空或填网关同源地址，在 Nginx 按桶名前缀反代到 `http://rustfs:9000`，保留原始 `Host` 头并把 `client_max_body_size` 设到至少 `110m`：
     ```nginx
     location /loom/ {
         proxy_pass http://rustfs:9000;
         proxy_http_version 1.1;
         proxy_request_buffering off;
         proxy_buffering off;
         client_max_body_size 110m;
         proxy_set_header Host $http_host;
     }
     ```
- **日常命令**：
  ```bash
  docker compose --env-file .env -f docker/docker-compose.yml ps
  docker compose --env-file .env -f docker/docker-compose.yml logs --tail 100 -f api worker
  docker compose --env-file .env -f docker/docker-compose.yml build && docker compose --env-file .env -f docker/docker-compose.yml up -d
  docker compose --env-file .env -f docker/docker-compose.yml down
  ```

## 7. 常见排查

| 现象 | 排查方向 |
| --- | --- |
| `migrate` / `api` / `worker` 启动即退出 | 看 `logs migrate api` 中 `docker/preflight.py` 报错，核对 `ENV`、`DEBUG`、`SECRET_KEY`、Fernet 密钥以及 S3 凭据是否仍是 `rustfsadmin`。 |
| `rustfs` 不健康或读写报错 | 检查 `http://127.0.0.1:9000/health/ready`，确认初始化卷后没随意改动 S3 密钥。 |
| `redis` 报错密码非法 | 核对 `REDIS_PWD` 只包含字母、数字、下划线或短横线。 |
| `/health/ready` 返回 `503` | 看 `worker` 日志确认心跳正常且数据库、Redis、S3 可达。 |
| 沙箱不可用 | 确认 `.env` 已设 `COMPOSE_PROFILES=sandbox`（或启动带了 `--profile sandbox`）、已构建 `loom-code-sandbox:1`、密钥与 `opensandbox.toml` 一致，且 `LOOM_DOCKER_GID` 有权限访问 `docker.sock`。 |
| Phoenix 没数据 | 确认 `phoenix` 容器处于 `healthy`，且 `.env` 未将 `OTEL_EXPORTER_OTLP_ENDPOINT` 覆盖为空或不可达地址，修改 `.env` 后需重新 `up -d` 使 `api`、`worker` 生效。 |
