# 数据库迁移与测试

[文档总览](README.md) · [项目首页](../README.md) · [贡献指南](../CONTRIBUTING.md)

## 1. 数据库基线与迁移校验

所有业务表（共 **53 张 `loom_*` 表**）定义在 `app/models/`，由单一初始基线 `migrations/versions/001_initial.py` 统一管理（含 PostgreSQL `pg_trgm` / `vector` 扩展、5 个 `loom_memory_item` 原生扩展索引，以及 33 张严格租户表和 13 张平台共享可读表的行级安全策略）。

常用命令：

```bash
uv run alembic heads
uv run alembic current
uv run alembic upgrade head
uv run alembic check
uv run pytest -q tests/db/test_db_schema.py
uv run pytest -q tests/db/test_migration_upgrades_and_pg_rls.py
```

在临时 SQLite 库验证升级与回滚往返：

```bash
uv run alembic upgrade head && uv run alembic check && uv run alembic downgrade base && uv run alembic upgrade head && uv run alembic check
```

## 2. CI 四任务流水线

[.github/workflows/ci.yml](../.github/workflows/ci.yml) 在每次 `push`、`pull_request` 和手动触发时并行跑三组必过检查，并在合入 `main` 或手动触发时追加慢测与端到端回归：

```mermaid
flowchart LR
    T["push / PR / 手动触发"] --> Q["quality-gates (Ruff + ty + 架构测试 + Compose)"]
    T --> F["fast-tests (bwrap + 离线快速测试)"]
    T --> P["postgres-migrations-and-rls (PG16 + 零跳过断言)"]
    Q --> E["slow-and-e2e (main 推送或手动触发)"]
    F --> E
    P --> E
```

本地复现各任务核心命令：

```bash
# 1. quality-gates
uv run ruff check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ruff format --check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ty check app docker sandbox migrations tests
uv run pytest -q tests/test_architecture_imports.py
docker compose --env-file .env.example -f docker/docker-compose.yml config --quiet
docker compose --env-file .env.example -f docker/docker-compose.yml --profile sandbox --profile observability config --quiet
docker compose --env-file .env.example -f docker/docker-compose.yml -f docker/docker-compose.local.yml config --quiet

# 2. fast-tests（全离线，无需启动外部 Redis 或 S3）
uv run pytest -q -m "not e2e and not slow" --ignore=tests/test_architecture_imports.py

# 3. postgres-migrations-and-rls（需配置 POSTGRESQL_* 与 LOOM_MEMORY_PG_URL）
uv run pytest -q \
  tests/db/test_db_schema.py \
  tests/db/test_migration_upgrades_and_pg_rls.py \
  tests/memory/test_memory_pg_rrf.py \
  tests/ops/test_deployment.py \
  tests/ops/test_worker_isolation_and_db_roles.py \
  "tests/artifacts/test_dynamic_quota_and_pg_concurrency.py::test_pg16_issue43_dual_connection_quota_race_concurrent_promote_and_lease_loss" \
  "tests/sessions/test_root_budget_concurrency_and_handoff.py::test_pg_tool_turn_settles_and_releases_reserved_actions"

# 4. slow-and-e2e
uv run pytest -q -m "e2e or slow"
```

## 3. 测试夹具与目录对照

- `tests/conftest.py` 自动启用隔离 SQLite、低成本测试 bcrypt，并注入内存 Redis 与内存 S3（固定测试桶 `loom`，不受本机 `.env` 干扰）。
- HTTP / 数据库集成测试统一复用 `tests/support/v2.py`；真实 PostgreSQL 16 测试统一复用 `tests/support/postgres.py`。
- 只改文档时跑 `uv run pytest -q tests/test_architecture_imports.py -k test_markdown_pointers_and_domain_lists_stay_valid` 即可校验链接、锚点、路径和退役域引用；`test_no_legacy_brand_identifiers_remain` 会自动拦截旧品牌前缀。

| 业务域 / 主题 | 测试位置 |
| --- | --- |
| 架构依赖、配置一致、文档指针、零旧前缀守卫 | `tests/test_architecture_imports.py` |
| API v2 全局契约与错误协议 | `tests/test_api_v2_contracts.py` |
| 认证、多租户 RLS、RBAC、4A/SSO 与 Agent | `tests/auth/`、`tests/agents/` |
| S3 预签名上传、配额与 PG 并发 | `tests/artifacts/` |
| 自动化触发、幂等与无人值守治理 | `tests/automations/` |
| 纯推理循环、上下文预算、压缩与停滞 | `tests/harness/` |
| MCP 连接、通用签名协议与权限档位 | `tests/mcp/` |
| 五维长期记忆与 PG 双路 RRF | `tests/memory/` |
| 模型网关、连接池、熔断与多模型目录 | `tests/providers/` |
| 单人项目指令、文件版本与跨会话联动 | `tests/projects/` |
| 运行状态机、分块快照、SSE 与断线续传 | `tests/runtime/` |
| OpenSandbox / bwrap 沙箱与安全助手 `loom_fs` | `tests/sandbox/` |
| 会话、弹性委派、收件箱、转交与回退 | `tests/sessions/` |
| Skill 不可变包与按需加载 | `tests/skills/` |
| 协作空间路由、黑板、群助手与群自动任务 | `tests/spaces/` |
| 工具装配、参数绑定审批与操作账本 | `tests/tools/` |
| Worker 公平队列、租约围栏与快照回收 | `tests/worker/` |
| 部署编排、预检、探针与隔离 | `tests/ops/` |
| 单一基线 `001_initial.py` 与 PG16 RLS | `tests/db/test_db_schema.py`、`tests/db/test_migration_upgrades_and_pg_rls.py` |
| 跨模块端到端回归 | `tests/e2e/test_harness_and_sessions.py` |
