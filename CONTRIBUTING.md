# 参与贡献

Loom 是前后端统一单仓 AI Agent 平台（FastAPI API + 独立 Worker + `web/` 前端工作台）。开始修改前建议先看 [项目首页](README.md) 和 [文档总览](docs/README.md)。

## 提问题与建议

通过 [Issues](https://github.com/RezaFeng/Loom/issues) 提交问题或需求，尽量附上：

- 代码提交号、操作系统、Python / Node / Docker 版本和部署方式。
- 最小复现步骤、预期行为和实际结果。
- 脱敏后的错误类型、HTTP 状态、Run ID 或关键日志片段。

不要上传 API Key、令牌、Cookie、完整 `.env` 或私有数据。

## 本地环境

按 [本地开发](docs/local-development.md) 启动基础依赖（PostgreSQL、Redis、RustFS），安装依赖并创建管理员：

```bash
docker compose -f docker/docker-compose.yml up -d db redis rustfs
uv sync --locked --group dev
uv run alembic upgrade head
uv run python -m app.ops create-admin admin

uv run uvicorn app.main:app --host 0.0.0.0 --port 18080 --reload
uv run python -m app.worker
pnpm --dir web install --frozen-lockfile && pnpm --dir web dev
```

主要目录说明：

| 目录 | 用途 |
| --- | --- |
| `app/api/v2`、`app/schemas` | HTTP v2 路由、鉴权与请求响应结构（只用 `GET` / `POST`，不建子包）。 |
| `app/services/<domain>` | 16 个业务域：`agents`、`artifacts`、`auth`、`automations`、`harness`、`mcp`、`memory`、`projects`、`providers`、`runtime`、`sandbox`、`sessions`、`skills`、`spaces`、`tools`、`worker`。 |
| `app/core` | 配置加载、冻结配置对象、分布式限流、OTLP 追踪、安全与枚举。 |
| `app/models`、`app/db` | 53 张 `loom_*` 业务模型（单层扁平）与异步数据库、Redis 连接。 |
| `web` | 统一前端工作台（React 19 + Vite 8 + Tailwind CSS v4 + shadcn/ui + assistant-ui）。 |
| `migrations` | Alembic 单一初始基线 `migrations/versions/001_initial.py` 与索引校验辅助。 |
| `docker` | `Dockerfile`、`Dockerfile.web` 与沙箱 `Dockerfile.code-sandbox`、Nginx 同源反代、Compose 编排与预检探针脚本。 |
| `sandbox` | 沙箱 Python 依赖、字体与安全文件助手 `sandbox/loom_fs.py`。 |
| `tests` | 分层测试、公共夹具 `tests/support/v2.py` 与架构守卫 `tests/test_architecture_imports.py`。 |
| `docs` | 架构与领域文档、`docs/assets/` SVG 配图和 `docs/adr/` 决策记录。 |

## 代码约定

- 使用 Python 3.12+，单行最长 160 字符；新增公开函数与路由写清中文说明。
- 所有 `/api/v2` 接口只使用 `GET` 与 `POST`（禁用 `PUT` / `PATCH` / `DELETE`），JSON 接口显式声明 `response_model`；路由层不直接写 SQLAlchemy 查询。
- 跨模块枚举按领域放 `app/core/enums/<domain>.py`；新增环境变量统一登记在 `app/core/config.py`、`.env.example` 与 `app/core/settings.py`，由入口层注入服务层，服务层不直接调用 `get_config()`。
- Schema 字段写中文 `description` 与 `examples`；ORM 表和列写中文注释。
- 模型之间除 `base.py` 外不互相导入；所有 `__init__.py` 保持空白，不做重导出；禁止跨模块导入私有符号、函数内延迟导入或循环依赖。
- 生产与本地运行均使用 PostgreSQL 16（离线快速单测使用隔离 SQLite 夹具）。
- 协议响应头、SSE 事件名与 MCP 透传头保持通用 `agent` / `x-agent-` 命名；全仓禁止新增旧品牌前缀（由架构测试自动拦截）。
- 变更 API 契约或 SSE 事件时，同步更新 `web/src/api/` 并执行 `pnpm --dir web gen:api`。

## 提交前验证

```bash
uv run pytest -q tests/test_architecture_imports.py
uv run pytest -q -m "not e2e and not slow"
uv run ty check app docker sandbox migrations tests
uv run ruff check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ruff format --check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run alembic check

pnpm --dir web typecheck
pnpm --dir web lint
pnpm --dir web build
```

涉及表结构改动时验证升级和降级往返；跨边界改动或发布前补跑 `slow` 和 `e2e` 用例。详见 [数据库迁移与测试](docs/testing.md)。

## 文档与 PR 约定

- `README.md` 保持简洁，讲清定位、核心能力、快速启动和文档入口。
- 接口、配置或架构调整同步更新对应 `docs/` 文档；增删文件时更新 [文档总览](docs/README.md)。
- 文档里的相对链接、标题锚点和源码路径都由 `tests/test_architecture_imports.py` 自动检查。
- 每个 PR 尽量只解决一个问题，写明影响范围与实际跑过的验证命令。不要把 `.env`、数据库文件、日志或私有测试材料提交进仓库。

许可证见 [MIT License](LICENSE)。
