# 本地开发

[文档总览](README.md) · [项目首页](../README.md)

本手册说明如何在本机跑起 Loom 纯后端（FastAPI + 独立 Worker），前端工作台 `nashu-aip` 把代理指到本地端口即可联调。

## 1. 安装依赖

需要 **Python 3.12+** 和 **`uv`**（不需要 Node.js）：

```bash
uv sync --locked --group dev
# 如需本机 bwrap 沙箱离线文档脚本库（reportlab / pdfplumber / markdown / docxtpl）：
uv sync --locked --group dev --extra local-sandbox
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

## 3. 初始化数据库并启动

```bash
docker compose --env-file .env -f docker/docker-compose.yml up -d db redis rustfs
uv run alembic upgrade head
uv run python -m app.ops create-admin admin
```

打开两个终端分别启动 API 和 Worker：

```bash
# 终端 1：API 服务（默认热重载端口 7769）
uv run uvicorn app.main:app --host 0.0.0.0 --port 7769 --reload

# 终端 2：独立 Worker
uv run python -m app.worker
```

- Swagger 文档：`http://127.0.0.1:7769/docs`（Schema：`http://127.0.0.1:7769/api/v2/openapi.json`）。
- 健康检查：`/health/live`（存活）、`/health/ready`（数据库连通且有活跃 Worker）。
- 单轮调试：`uv run python -m app.worker --once`。
- Worker 日志：本地默认写入 `.logs/worker.log`（`tail -f .logs/worker.log`），设为 `WORKER_LOG_STDOUT=True` 可直接打印到终端。

## 4. 混合容器调试

如果想在容器里调试全栈源码热挂载：

```bash
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml restart api worker
```

## 5. 常用检查

完整说明见 [数据库迁移与测试](testing.md)：

```bash
uv run ruff check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ruff format --check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ty check app docker sandbox migrations tests
uv run pytest -q tests/test_architecture_imports.py
uv run pytest -q -m "not e2e and not slow"
```
