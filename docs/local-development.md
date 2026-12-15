# 本地开发

准备纯后端 Python 开发环境并启动本地 FastAPI 服务与独立 Worker。前端工作台维护在独立仓库 `nashu-aip`，启动本后端后即可将前端代理指向本地 API 地址联调。

[文档总览](README.md) · [项目首页](../README.md)

## 1. 环境与依赖

需要 **Python 3.12+** 与 **`uv`**（无需安装 Node.js）。在仓库根目录安装全部应用与测试依赖；若本机启用 `bubblewrap`（`bwrap`）本地代码沙箱并需运行离线文档生成脚本，一并安装 `--extra local-sandbox`：

```bash
uv sync --locked --group dev
# 如需本地 bwrap 沙箱文档工具库（reportlab / pdfplumber / markdown / docxtpl）：
uv sync --locked --group dev --extra local-sandbox
```

## 2. 准备 `.env` 配置

Y-Point 遵循 12-Factor 配置规则（实现见 [app/core/config.py](../app/core/config.py) 的 `resolve_env_files`）：优先读取环境变量 `ENV_FILE` 指定的路径，否则读取仓库根目录 `.env`，若均不存在则直接使用进程环境变量与代码默认值。

从唯一模板 `.env.example` 复制一份本地 `.env`（已被 `.gitignore` 忽略，切勿提交到 Git）：

```bash
cp .env.example .env
```

本地开发建议修改 `.env` 中的以下几项：

1. **数据库**：若本机无 PostgreSQL，可将 `DB_BACKEND=sqlite`（默认使用仓库根目录 `y_point.db`）；若使用 PostgreSQL，保持 `DB_BACKEND=postgresql` 并填写连接参数（推荐直接用 Docker 启动 `db`、`redis` 与 `rustfs`）。
2. **纯 S3 对象存储（RustFS）**：所有上传文件、交付产物、Skill 包与沙箱休眠快照统一通过 S3 协议读写（无本地持久化磁盘模式）。本地开发通过 `docker compose --env-file .env -f docker/docker-compose.yml up -d db redis rustfs` 启动默认 RustFS（`127.0.0.1:9000` S3 API / `127.0.0.1:9001` Console），与 `.env.example` 中默认 `ARTIFACT_S3_ENDPOINT_URL=http://127.0.0.1:9000` 及 `rustfsadmin`/`rustfsadmin` 开箱匹配；首次使用前可执行 `uv run python -c "from app.core.config import get_config; from app.services.artifacts.blob import ensure_s3_bucket; ensure_s3_bucket(get_config().to_artifact_settings())"` 自动创建 `y-point` 桶（也可在 `http://127.0.0.1:9001` 控制台查看）。自动化测试由 `tests/conftest.py` 自动注入离线内存 S3 客户端，无需启动外部 RustFS。
3. **安全密钥**：替换 `SECRET_KEY`（至少 32 字符）并填入有效的 Fernet `CREDENTIAL_ENCRYPTION_KEY`：
   ```bash
   uv run python -c "import secrets; print('SECRET_KEY=' + secrets.token_urlsafe(48))"
   uv run python -c "from cryptography.fernet import Fernet; print('CREDENTIAL_ENCRYPTION_KEY=' + Fernet.generate_key().decode())"
   ```
4. **Redis（可选）**：单机快速开发可保持 `REDIS_ENABLED=False`（SSE 使用进程内局部 `asyncio.Event` 总线与数据库轮询，并发限流自动降级为进程内 `Semaphore`）；多 Worker 或高并发 SSE 联调建议开启 `REDIS_ENABLED=True`（启用共享每进程 **O(1)** Redis Pub/Sub 唤醒通道）。
5. **本地代码沙箱（可选）**：Linux 本机若已安装 `bubblewrap`（`bwrap`），保持 `SANDBOX_BACKEND=auto` 即可在无 Docker 时自动使用 `LocalBwrapBackend`；若使用 OpenSandbox 容器，配置 `SANDBOX_SERVICE_URL` 与 `SANDBOX_SERVICE_API_KEY`。

## 3. 初始化数据库与管理员

应用单一基线迁移（`migrations/versions/001_initial.py`）并创建首位管理员（已有管理员时跳过第二条命令）：

```bash
uv run alembic upgrade head
uv run python -m app.ops create-admin admin
```

拉取新代码后可通过以下命令核对数据库结构状态：

```bash
uv run alembic current
uv run alembic heads
uv run alembic check
```

## 4. 启动 API 与独立 Worker

API 进程只受理 HTTP/SSE 请求并读写数据库，所有 Agent 执行、子代理委派与自动化调度均由独立 Worker 进程完成。在两个终端中分别启动：

```bash
# 终端 1：启动 API 服务（热重载，端口 7769）
uv run uvicorn app.main:app --host 0.0.0.0 --port 7769 --reload

# 终端 2：启动独立 Worker 执行器
uv run python -m app.worker
```

- 在线 OpenAPI / Swagger UI：`http://127.0.0.1:7769/docs`（JSON Schema：`http://127.0.0.1:7769/api/v2/openapi.json`）。
- 健康探针：`GET /health/live`（API 存活）、`GET /health/ready`（数据库连通且存在有效 Worker 心跳，否则返回 503）。
- 单轮调试模式：可执行 `uv run python -m app.worker --once` 仅处理一轮排队任务与运维任务后退出。

### Worker 日志管理

本地运行且 `WORKER_LOG_STDOUT=False`（默认）时，Worker 标准输出与错误流会按容量循环写入 `.logs/worker.log`（默认上限 `WORKER_LOG_MAX_BYTES=52428800`，即 50 MiB），可用以下命令实时查看：

```bash
tail -f .logs/worker.log
```

如需直接在终端打印 Worker 日志，在 `.env` 或启动命令中设置 `WORKER_LOG_STDOUT=True` 即可。

## 5. 混合容器开发模式

若希望在本地联调完整 PostgreSQL + Redis + RustFS + 可选 OpenSandbox / 离线 Arize Phoenix，可使用 `docker/docker-compose.local.yml` 源码热挂载模式：

```bash
# 仅启动数据库、Redis 与 RustFS 对象存储，本机跑 uvicorn 与 worker
docker compose --env-file .env -f docker/docker-compose.yml up -d db redis rustfs

# 或容器内热挂载全栈运行（修改 app/ 后 restart api worker 立即生效）
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d
```

## 6. 日常验证

修改代码后的快速验证入口见 [数据库迁移与测试](testing.md)：

```bash
uv run pytest -q tests/test_architecture_imports.py
uv run pytest -q -m "not e2e and not slow"
uv run ruff check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
```
