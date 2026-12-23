# 参与贡献

感谢你参与 Y-Point。Y-Point 是纯后端 AI Agent 运行平台（FastAPI API + 独立 Worker），独立前端工作台维护在外部仓库 `nashu-aip`。开始前请先阅读 [项目首页](README.md) 和 [文档总览](docs/README.md)，了解运行架构与边界。

## 提交问题与需求

通过仓库的 [Issues](https://github.com/RezaFeng/AIP/issues) 描述问题或建议。报告问题时尽量提供：

- 使用的提交或版本、操作系统、Python / Docker 版本及部署方式。
- 最小复现步骤、预期行为和实际结果。
- 脱敏后的错误类别、HTTP 状态、请求 ID 或 Run ID，以及必要的日志片段。

不要提交 API Key、访问令牌、Cookie、完整 `.env`、私有文件或用户数据。

## 准备开发环境

按 [本地开发](docs/local-development.md) 拉起基础依赖（含 RustFS S3 对象存储）、安装 Python 依赖、准备 `.env`、升级数据库并创建首位管理员，再分别启动 API 与独立 Worker：

```bash
docker compose -f docker/docker-compose.yml up -d db redis rustfs
uv sync --locked --group dev
uv run alembic upgrade head
uv run python -m app.ops create-admin admin

uv run uvicorn app.main:app --host 0.0.0.0 --port 7769 --reload
uv run python -m app.worker
```

如需在容器中调试完整 PostgreSQL + Redis + RustFS（及可选 OpenSandbox / Phoenix）拓扑，可使用本地源码热挂载覆盖：

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d
```

推荐 Linux/macOS 环境。主要仓库目录：

| 目录 | 内容 |
| --- | --- |
| `app/api/v2`、`app/schemas` | HTTP v2 薄路由、认证授权与强类型契约（单层扁平，禁止子包；仅使用 `GET` / `POST`）。 |
| `app/services/<domain>` | 按 16 个核心业务域分包的业务逻辑层（`agents`、`artifacts`、`auth`、`automations`、`harness`、`mcp`、`memory`、`projects`、`providers`、`runtime`、`sandbox`、`sessions`、`skills`、`spaces`、`tools`、`worker`）。 |
| `app/core` | 12-Factor 配置（`app/core/config.py`）、冻结领域配置快照（`app/core/settings.py`）、分布式并发限流（`app/core/concurrency.py`）、原生 OTLP 遥测（`app/core/telemetry.py`）、鉴权加解密与按域拆分的 `app/core/enums/`。 |
| `app/models`、`app/db` | 按领域聚合根收拢的业务模型（单层扁平）与异步数据库/Redis 连接。 |
| `migrations` | Alembic 线性迁移链（`migrations/versions/001_initial.py` 至 `migrations/versions/026_child_output_files.py`，覆盖 53 张业务表）与结构校验。 |
| `docker` | 全部容器资产：`docker/Dockerfile`、`docker/Dockerfile.code-sandbox`、`docker/docker-compose.yml`、`docker/docker-compose.local.yml` 以及入口/探针/预检脚本与 `docker/opensandbox.toml.example`。 |
| `sandbox` | 代码沙箱 Python 依赖、字体配置与辅助脚本（供 `docker/Dockerfile.code-sandbox` 构建）。 |
| `tests` | 分层测试套件、架构守卫（`tests/test_architecture_imports.py`）、离线内存 S3 桩（`tests/support/s3.py`）与公共夹具（`tests/support/v2.py`）。 |
| `docs` | 架构说明、部署与开发指南、专题契约及 `docs/adr/` 架构决策记录。 |

## 代码约定

沿用目标模块现有风格，避免把无关重构、格式调整和功能变更混在一起。

- **Python 版本与格式**：使用 Python 3.12+；单行最多 160 字符（以 `pyproject.toml` Ruff 配置为准）；新函数和公开路由提供中文说明。
- **API 契约红线**：所有 v2 路由仅使用 `GET` 与 `POST`（内网安全规范禁用 `PUT`/`PATCH`/`DELETE`），JSON 路由必须显式声明 `response_model`；路由层保持薄封装，禁止直接编写 SQLAlchemy 查询或导入业务 ORM（认证模型除外）。
- **单一真相源与配置注入**：跨模块枚举按领域放于 `app/core/enums/<domain>.py`（`app/core/enums/__init__.py` 保持空白）；新增配置统一登记到 `app/core/config.py` 与 `.env.example`，并映射进 `app/core/settings.py` 冻结配置对象，由 `app/api/`、`app/worker.py` 或 `app/ops.py` 注入 `app/services/`（服务层禁止导入或调用 `get_config()`）。
- **元数据注释**：Schema 字段提供中文 `description` 与有效 `examples`；ORM 模型表与列均须提供中文注释（由 `tests/test_architecture_imports.py` 强制校验）。
- **领域隔离与防环**：持久化模型单层扁平放于 `app/models/<domain>.py`（除 `base.py` 外禁止模型间互导）；服务层严格归属 16 个业务域子包，禁止在 `app/services/` 根目录平铺业务文件，`app/services/__init__.py` 及全部子包 `__init__.py` 保持空白禁止桶式重导出；跨模块禁止导入私有符号、函数内延迟导入或引入循环依赖（全部守卫见 `tests/test_architecture_imports.py`）。
- **数据库兼容**：仅支持 PostgreSQL（生产）与 SQLite（本地/测试），不引入 MySQL 方言分支或驱动依赖。

## 验证变更

日常变更优先运行快速定向测试、架构守卫与静态检查，完整命令见 [数据库迁移与测试](docs/testing.md)：

```bash
uv run pytest -q tests/test_architecture_imports.py
uv run pytest -q -m "not e2e and not slow"
uv run ty check app docker sandbox migrations tests --exclude tests/test_architecture_imports.py
uv run ruff check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ruff format --check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run alembic check
```

涉及数据库结构时验证 Alembic 升级/回滚与 `alembic check` 零漂移；跨边界改动或发布前补跑 `e2e` 与 `slow` 用例。不要把跳过的外部集成测试记为通过，也不要对个人业务库或收费供应商执行未隔离的破坏性测试。

## 文档约定

- `README.md` 保持精简：聚焦项目定位、核心能力、2 命令快速开始与文档索引。
- 接口、配置与架构演进同步更新对应 `docs/` 专题；增删文档时同步更新 [文档总览](docs/README.md)。
- 全部文档相对链接、标题锚点与源码路径由 `tests/test_architecture_imports.py` 自动校验，提交前务必通过校验。

## 提交 Pull Request

一个 PR 尽量聚焦一个明确问题，写明变更背景、兼容性或迁移影响，以及实际运行的验证范围。提交前检查工作区差异，确保没有将 `.env`、数据库文件、日志、依赖目录或私有测试材料加入版本管理。

项目许可证见 [MIT License](LICENSE)。
