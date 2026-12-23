# 数据库迁移与测试

[文档总览](README.md) · [项目首页](../README.md) · [贡献指南](../CONTRIBUTING.md)

## 1. 数据库迁移（PostgreSQL 16 / SQLite）

SQLAlchemy ORM 模型平铺在 `app/models/`（共 **53 张业务表**），Alembic 线性迁移链位于 `migrations/versions/`，自 `migrations/versions/001_initial.py` 顺序演进至 `migrations/versions/026_child_output_files.py`，兼容 PostgreSQL 16 与 SQLite。步骤快照表 `yp_run_step_snapshot`、分块表 `yp_thread_message_chunk` 与副作用操作台账表 `yp_run_tool_action` 位于同一业务库中。

常用迁移状态与 PG 16 三角色 RLS 校验命令：

```bash
uv run alembic heads
uv run alembic current
uv run alembic upgrade head
uv run alembic check
uv run pytest -q tests/db/test_db_schema.py
uv run pytest -q tests/db/test_migration_upgrades_and_pg_rls.py
```

在独立临时 SQLite 库验证完整升级/回滚零漂移：

```bash
uv run alembic upgrade head
uv run alembic check
uv run alembic downgrade base
uv run alembic upgrade head
uv run alembic check
```

## 2. CI 四任务自动化闭环

[.github/workflows/ci.yml](../.github/workflows/ci.yml) 在每次 `push`、`pull_request` 及手动 `workflow_dispatch` 时运行并行质量闭环，并在 `main` 推送或手动触发时追加全量慢测与端到端回归：

```mermaid
flowchart LR
    TRIG["push / pull_request / workflow_dispatch"] --> G1["quality-gates (Ruff + ty + 架构测试 + Compose)"]
    TRIG --> G2["fast-tests (bubblewrap + 离线快速测试)"]
    TRIG --> G3["postgres-migrations-and-rls (pgvector:pg16 + 零跳过断言)"]
    G1 --> G4["slow-and-e2e (main 推送或手动触发)"]
    G2 --> G4
    G3 --> G4
```

本地复现各任务核心命令：

```bash
# 1. quality-gates：代码规范、格式、类型检查、架构门禁与 Compose 配置校验
uv run ruff check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ruff format --check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ty check app docker sandbox migrations tests --exclude tests/test_architecture_imports.py
uv run pytest -q tests/test_architecture_imports.py
docker compose --env-file .env.example -f docker/docker-compose.yml config --quiet
docker compose --env-file .env.example -f docker/docker-compose.yml --profile sandbox --profile observability config --quiet
docker compose --env-file .env.example -f docker/docker-compose.yml -f docker/docker-compose.local.yml config --quiet

# 2. fast-tests：日常离线快速回归（含本地 bwrap 沙箱测试）
uv run pytest -q -m "not e2e and not slow" --ignore=tests/test_architecture_imports.py

# 3. postgres-migrations-and-rls：指定 PG16 环境变量实测迁移、RLS、pgvector RRF 与并发锁
#    设置 POSTGRESQL_* 与 YPOINT_MEMORY_PG_URL 后执行：
uv run pytest -q \
  tests/db/test_db_schema.py \
  tests/db/test_migration_upgrades_and_pg_rls.py \
  tests/memory/test_memory_pg_rrf.py \
  tests/ops/test_deployment.py \
  tests/ops/test_worker_isolation_and_db_roles.py \
  "tests/artifacts/test_dynamic_quota_and_pg_concurrency.py::test_pg16_issue43_dual_connection_quota_race_concurrent_promote_and_lease_loss" \
  "tests/sessions/test_root_budget_concurrency_and_handoff.py::test_pg_tool_turn_settles_and_releases_reserved_actions"

# 4. slow-and-e2e：跨边界慢测试与端到端回归
uv run pytest -q -m "e2e or slow"
```

## 3. 测试夹具与业务域回归入口

- **全离线基础设施**：`tests/conftest.py` 自动启用隔离 SQLite、低成本测试 bcrypt 轮次，并注入 `tests/support/redis.py`（`InMemoryRedisClient`）与 `tests/support/s3.py`（`InMemoryS3Client`），常规快速测试无需外部 Redis 或对象存储。
- **共享夹具**：HTTP/DB 集成测试统一复用 `tests/support/v2.py` 公共模板库夹具；真实 PostgreSQL 16 测试统一复用 `tests/support/postgres.py`（`isolated_postgres_db`），自动创建并清理临时库。
- **文档与架构守卫**：纯文档改动只需执行 `uv run pytest -q tests/test_architecture_imports.py -k test_markdown_pointers_and_domain_lists_stay_valid`，校验全部相对链接、标题锚点、源码路径与退役域约束。

| 业务域 / 主题 | 测试目录或文件 |
| --- | --- |
| 架构依赖、配置 SSOT、文档指针、中文元数据 | `tests/test_architecture_imports.py` |
| API v2 全局契约与错误协议 | `tests/test_api_v2_contracts.py` |
| 认证、租户 RLS、RBAC、4A/SSO、策略事实与 Agent | `tests/auth/`、`tests/agents/` |
| 私有产物 S3 预签名、动态配额与 PG 并发 | `tests/artifacts/` |
| 自动化调度规范、幂等键与无头治理 | `tests/automations/` |
| 纯推理 Harness、L0–L5 预算、停滞与压缩 | `tests/harness/` |
| Streamable HTTP MCP、签名协议与访问档位 | `tests/mcp/` |
| 多租户五维长期记忆、插件与 PG 双路 RRF | `tests/memory/` |
| 供应商网关、客户端池、熔断与多模型目录 | `tests/providers/` |
| 单人项目指令、版本化文件与跨会话联动 | `tests/projects/` |
| Run 状态机、分块快照、AG-UI 流与断线重连 | `tests/runtime/` |
| 双模沙箱（OpenSandbox / bwrap）、挂载契约与安全重建 | `tests/sandbox/` |
| 会话生命周期、弹性委派、收件箱、转交与回退 | `tests/sessions/` |
| Skill 不可变包、版本升级与原生加载 | `tests/skills/` |
| 协作空间路由、群黑板、群助手权限与群自动任务 | `tests/spaces/` |
| 工具装配、动作绑定审批、副作用台账与溢出限制 | `tests/tools/` |
| 分布式 Worker、公平准入、租约围栏与快照回收 | `tests/worker/` |
| 部署编排、预检、探针与 Worker 隔离 | `tests/ops/` |
| Alembic 迁移链（`001`–`026`）与 PG 16 RLS | `tests/db/test_db_schema.py`、`tests/db/test_migration_upgrades_and_pg_rls.py` |
| 跨模块端到端全链路回归 | `tests/e2e/test_harness_and_sessions.py` |
