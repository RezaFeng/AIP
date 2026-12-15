# 数据库迁移与测试

执行单基线 Alembic 迁移验证、架构边界守卫、分层自动化测试与静态检查。

[文档总览](README.md) · [项目首页](../README.md)

## 1. 数据库迁移（PostgreSQL / SQLite）

SQLAlchemy ORM 模型在 `app/models/` 下按 12 个单层模块（共 38 张业务表）组织，Alembic 保持单一基线迁移 `migrations/versions/001_initial.py`（仅兼容 PostgreSQL 与 SQLite）。步骤快照表 `yp_run_step_snapshot` 位于同一业务库中，无需额外检查点迁移。

部署或变更模型后的常用迁移校验命令：

```bash
uv run alembic heads
uv run alembic current
uv run alembic upgrade head
uv run alembic check
```

校验完整升级与回滚闭环（建议在独立临时 SQLite 库中执行，避免污染开发库）：

```bash
uv run alembic upgrade head
uv run alembic check
uv run alembic downgrade base
uv run alembic upgrade head
uv run alembic check
```

## 2. 常用测试与静态检查命令

以下检查与 [.github/workflows/ci.yml](../.github/workflows/ci.yml) 保持同步：

```bash
# 1. 架构分层、配置 SSOT、文档指针与中文元数据门禁
uv run pytest -q tests/test_architecture_imports.py

# 2. 日常快速回归（排除 e2e 与 slow）
uv run pytest -q -m "not e2e and not slow"

# 3. 慢测试与端到端回归（跨边界改动或合并发布前执行）
uv run pytest -q -m "e2e or slow"

# 4. 全量测试
uv run pytest -q

# 5. Ruff 静态检查与格式核对
uv run ruff check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ruff format --check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
```

测试基础设施说明：

- `tests/conftest.py` 自动启用隔离 SQLite、低成本测试 bcrypt 轮次、精简测试日志，并基于 `tests/support/s3.py`（`InMemoryS3Client`）按用例注入全新离线内存 S3 客户端（清空进程级 S3/L1 缓存并真实覆盖 `boto3` S3 代码路径，全套 `pytest` 100% 离线运行，无需启动外部 RustFS）。
- HTTP / 数据库集成测试统一复用 `tests/support/v2.py` 公共夹具（会话级模板库拷贝、标准用户与鉴权封装），避免在各测试文件中重复搭建建库登录样板。
- 重型多步或跨边界测试必须标记 `@pytest.mark.slow` 或 `@pytest.mark.e2e`（标记定义见 `pyproject.toml`）。

## 3. 专题回归入口

`tests/` 与 `app/services/` 15 个业务域基本一一对应，另包含数据库、合约与端到端目录，可直接按目录或单文件执行定向回归（如 `uv run pytest -q -m "not e2e and not slow" tests/skills/`）：

| 变更范围 | 主要测试目录 / 文件 |
| --- | --- |
| 架构依赖方向、配置 SSOT、文档指针、中文元数据 | `tests/test_architecture_imports.py` |
| API v2 全局契约与错误协议 | `tests/test_api_v2_contracts.py` |
| 认证、用户与 Agent 管理 | `tests/auth/`、`tests/agents/` |
| 私有产物纯 S3 存储、`ensure_s3_bucket`、流式下载、切片与多模态上下文 | `tests/artifacts/` |
| 部署编排（含 `rustfs`）、`docker/preflight.py` S3 预检、`app/ops.py` 与 12-Factor 配置 | `tests/ops/` |
| Harness 执行循环、分级压缩、循环检测、Planning 与 AskUser | `tests/harness/` |
| 原生 MCPToolset 连接、共享授权与调用治理 | `tests/mcp/` |
| 供应商网关、分布式并发限流、熔断与轻探活 | `tests/providers/` |
| Run 生命周期、V2 SSE / AG-UI 1.0 流、O(1) Pub/Sub 多路复用与 30s 鉴权复核、步骤快照与评测样本 | `tests/runs/` |
| 双模沙箱、WorkspaceBackend 权限分级与 `/workspace/output/` 交付 | `tests/sandbox/` |
| 会话生命周期、多 Worker 子代理委派与后台异步执行 | `tests/sessions/` |
| Skill 不可变包与原生 `pydantic_ai_harness.Skills` 加载 | `tests/skills/` |
| 单人项目工作区、指令注入、共享参考文件与级联治理 | `tests/projects/` |
| 协作空间消息预筛（快速）与跨 HTTP、数据库、后台调度的路由场景（`slow`） | `tests/spaces/test_ambient_prefilter.py`、`tests/spaces/test_spaces_router.py` |
| 空间权限、共享文件、群助手与群自动任务 | `tests/spaces/` |
| 工具装配、纯 DB `RunInterrupt` 审批、并发租约与输出溢出限制 | `tests/tools/` |
| Worker 队列认领、心跳监控与优雅排空 | `tests/worker/` |
| Agent 自动化触发规范与无头治理 | `tests/test_automations_spec.py`、`tests/test_automations_api.py` |
| 单基线数据库迁移与表结构 | `tests/db/test_db_schema.py` |
| 跨模块全链路端到端回归 | `tests/e2e/test_harness_and_sessions.py` |

## 4. 部署配置与文档验证

- 校验 Docker Compose 全部配置组合：
  ```bash
  docker compose -f docker/docker-compose.yml config --quiet
  docker compose -f docker/docker-compose.yml --profile sandbox --profile observability config --quiet
  docker compose -f docker/docker-compose.yml -f docker/docker-compose.local.yml config --quiet
  ```
- 纯文档变更只需运行 `uv run pytest -q tests/test_architecture_imports.py -k test_markdown_pointers_and_domain_lists_stay_valid`，校验全部相对链接、标题锚点、源码路径与退役域约束。

代码规范与 PR 提交流程见 [贡献指南](../CONTRIBUTING.md)。
