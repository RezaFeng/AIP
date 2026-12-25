# 本地开发

[文档总览](README.md) · [项目首页](../README.md)

本手册说明如何在本机跑起 Loom 统一仓库的后端（FastAPI + 独立 Worker）与前端（`web/`）。

## 1. 安装依赖

后端需要 **Python 3.12+** 与 **`uv`**，前端需要 **Node.js 22+** 与 **`pnpm`**：

```bash
uv sync --locked --group dev
# 如需本机 bwrap 沙箱离线文档脚本库（reportlab / pdfplumber / markdown / docxtpl）：
uv sync --locked --group dev --extra local-sandbox

pnpm --dir web install --frozen-lockfile
```

## 2. 准备 `.env`

复制模板文件（已被 `.gitignore` 忽略）：

```bash
cp .env.example .env
```

本地主要关注这几项：

1. **数据库 / Redis / RustFS**：推荐直接用 Docker 启动这三个基础依赖，默认端口与 `.env.example` 匹配。
2. **安全密钥**：生成至少 32 字符的 `SECRET_KEY` 和 Fernet `CREDENTIAL_ENCRYPTION_KEY`：
   ```bash
   uv run python -c "import secrets; print('SECRET_KEY=' + secrets.token_urlsafe(48))"
   uv run python -c "from cryptography.fernet import Fernet; print('CREDENTIAL_ENCRYPTION_KEY=' + Fernet.generate_key().decode())"
   ```
3. **S3 桶**：首次本地使用可自动建桶：
   ```bash
   uv run python -c "from app.core.config import get_config; from app.services.artifacts.blob import ensure_s3_bucket; ensure_s3_bucket(get_config().to_artifact_settings())"
   ```
   自动化测试由 `tests/conftest.py` 注入内存 S3 和内存 Redis，不需要先起外部依赖。
4. **本地沙箱（可选）**：Linux 本机装有 `bubblewrap`（`bwrap`）时保持 `SANDBOX_BACKEND=auto` 即可直接体验本地隔离执行。

## 3. 启动后端与前端

```bash
docker compose --env-file .env -f docker/docker-compose.yml up -d db redis rustfs
uv run alembic upgrade head
uv run python -m app.ops create-admin admin
```

分别启动 API、Worker 与前端开发服务器：

```bash
# 终端 1：API 服务（端口 18080，与 web/vite.config.ts 默认代理一致）
uv run uvicorn app.main:app --host 0.0.0.0 --port 18080 --reload

# 终端 2：独立 Worker
uv run python -m app.worker

# 终端 3：前端开发服务（http://127.0.0.1:5180）
pnpm --dir web dev
```

- 前端入口：`http://127.0.0.1:5180`（Vite 默认把 `/api` 代理到 `127.0.0.1:18080`、`/loom` 代理到 `127.0.0.1:19000`）。
- Swagger 文档：`http://127.0.0.1:18080/docs`（Schema：`http://127.0.0.1:18080/api/v2/openapi.json`）。
- 健康检查：`/health/live`（存活）、`/health/ready`（数据库连通且有活跃 Worker）。
- 单轮调试：`uv run python -m app.worker --once`。
- Worker 日志：本地默认写入 `.logs/worker.log`（`tail -f .logs/worker.log`），设为 `WORKER_LOG_STDOUT=True` 可直接打印到终端。
- 契约同步：后端接口变动后执行 `pnpm --dir web gen:api` 重新生成 `web/src/api/schema.generated.ts`。

## 4. 混合容器调试

如果想在容器里调试全栈源码热挂载，叠加 `docker/docker-compose.local.yml`（若需启用 OpenSandbox 沙箱，推荐在 `.env` 中配置 `COMPOSE_PROFILES=sandbox`，后续所有命令均自动包含 `sandbox`，无需重复传 `--profile sandbox`）：

```bash
# 拉起全栈（migrate 执行完自动 Exited (0) 属正常现象）
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d

# 后端代码变更后直接重启即可（up -d 不会重启运行中的容器，也无需 down 或重建镜像）
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml restart api worker

# 新增数据库迁移后，先运行 migrate 再重启后端
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d migrate && \
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml restart api worker

# 查看各容器健康状态
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml ps
```

- **后端（`api` / `worker` / `migrate`）**：基于 `loom-server-base:local`（`docker/Dockerfile` 的 `runtime-base` 阶段），只读挂载 `app/`、`migrations/`、`sandbox/`、`docker/`、`alembic.ini`。
- **前端（`web`）**：基于 `loom-web-dev:local`（`docker/Dockerfile.web` 的 `deps` 阶段），只读挂载 `web/src`、`web/public`、`web/index.html`、`web/vite.config.ts`、`web/components.json`、`web/tsconfig*.json`，以 Vite HMR 运行（自动代理 `/api` → `http://api:8000`、`/loom` → `http://rustfs:9000`），保存即热更新，无需重启容器。
- **重打镜像时机**：仅在 `pyproject.toml`/`uv.lock` 或 `web/package.json`/`web/pnpm-lock.yaml` 变更时，才需要重建对应基础镜像（若宿主机通过本地代理出网，构建时附带 `--network=host` 与代理 `--build-arg`）。

## 5. 常用检查

完整说明见 [数据库迁移与测试](testing.md)：

```bash
uv run ruff check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ruff format --check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ty check app docker sandbox migrations tests
uv run pytest -q tests/test_architecture_imports.py
uv run pytest -q -m "not e2e and not slow"

pnpm --dir web typecheck
pnpm --dir web lint
pnpm --dir web build
```
