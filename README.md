<p align="center">
  <img src="docs/logos.png" alt="Y-Point 标识" width="80" height="80" />
</p>

# Y-Point

**可自行部署的纯后端 AI Agent 运行平台（FastAPI + 独立 Worker），基于 Pydantic AI 2.81.0 与 `pydantic-ai-harness` 0.81.0 构建。**

Y-Point 聚焦企业内网与私有云场景下的 Agent 编排、多轮对话持久化、跨 Worker 弹性子代理委派、算存分离沙箱执行与无人值守自动化调度。独立前端工作台维护在外部仓库 **`nashu-aip`**（消费 V2 原生 `GET`/`POST` HTTP 接口与 `@ag-ui/core` 1.0 SSE 事件流）；后端内置离线可用的 Swagger UI（`/docs`），开箱即可调试与对接。

[快速开始](#快速开始) · [系统架构](#系统架构) · [文档总览](docs/README.md) · [部署手册](docs/deployment-guide.md) · [参与贡献](CONTRIBUTING.md) · [MIT 许可证](LICENSE)

## 核心能力

| 能力 | 技术方案 | 说明 |
| --- | --- | --- |
| 多模型网关与韧性背压 | [模型网关与供应商韧性](docs/providers-and-models.md) | 统一托管对话、摘要、向量与重排槽位，提供三车道 QoS 背压、引用计数连接池、首包前重试与故障转移。 |
| 运行内核与纯推理 Harness | [运行内核与分布式 Worker](docs/runtime-and-worker.md) · [纯推理 Harness 与上下文预算](docs/harness.md) | 零 DB/ORM 纯推理内核驱动 `Agent.iter()`，配合增量分块检查点、L0–L5 比例上下文预算与双阶停滞检测。 |
| 会话与多 Agent 编排 | [会话与多 Agent 编排](docs/sessions-and-orchestration.md) | 支持公平队列、弹性监督树委派、反应式收件箱、同伴转交、台前任务看板、原地回退与无缺口 SSE 重连。 |
| 多租户权限与动作绑定审批 | [认证、权限与治理](docs/auth-and-governance.md) | 支持多租户 PostgreSQL RLS、组织树 RBAC、4A/OIDC SSO、单调能力收窄与参数摘要绑定审批。 |
| 算存分离沙箱、工具与技能 | [沙箱与工作区架构](docs/sandbox-and-workspace.md) · [工具装配与 MCP 治理](docs/tools-and-mcp.md) · [Skill 不可变包与原生加载](docs/skills.md) | 控制面/数据面分离的 OpenSandbox 与 bwrap 双后端、副作用操作台账、Streamable HTTP 共享 MCP（[鉴权协议](docs/mcp-authentication.md)）及不可变 ZIP 技能仓库。 |
| 工作区、五维记忆与交付物 | [单人项目工作区](docs/projects.md) · [多人协作空间](docs/spaces.md) · [多租户五维长期记忆](docs/memory.md) · [文件存储与附件](docs/artifacts.md) | 跨会话共享项目、多话题协作空间异步路由、`pgvector` HNSW + `pg_trgm` GIN 双路 RRF 记忆与纯 S3 预签名两阶段直传。 |
| 无人值守自动化与遥测 | [Agent 自动化](docs/automations.md) · [配置与运行限额](docs/configuration.md) | 支持 `once` / `cron` / `interval` / `webhook` 幂等触发、常驻授权、失败熔断与原生 OTLP/HTTP 全链路追踪。 |

## 系统架构

```mermaid
flowchart LR
    Client["外部前端 nashu-aip / API 客户端"] <-->|"V2 GET/POST 与 AG-UI 1.0 SSE"| API["FastAPI API (app/api/v2/)"]
    API <--> DB[("PostgreSQL 16 (53 张表 + RLS + pgvector)")]
    Worker["独立 Worker (Runtime + Pure Harness)"] <--> DB
    API <--> Redis[("Redis 7.4 (O(1) SSE Pub/Sub + Stream + ZSET 租约)")]
    Worker <--> Redis
    API --> S3[("纯 S3 对象存储 (RustFS / Ceph / OBS / OSS)")]
    Worker --> S3
    Worker --> Models["模型网关 (Chat / Responses / Embedding / Rerank)"]
    Worker --> Sandbox["沙箱与工具 (OpenSandbox / bwrap + Skills + MCP)"]
    Worker -.->|"可选 OTLP/HTTP"| Phoenix["离线 Arize Phoenix (:6006)"]
```

后端按严格无环 DAG 划分为统一插件装配层（[app/composition.py](app/composition.py) + 启动后自动冻结的 [app/core/registry.py](app/core/registry.py)）与 16 个平铺业务服务域：`auth`（零跨服务依赖）、`agents`、`providers`、`runtime`、`worker`、`harness`（零 DB/ORM 纯推理内核）、`sessions`、`tools`、`mcp`、`sandbox`、`skills`、`artifacts`、`projects`、`spaces`、`automations` 与 `memory`。完整分层关系、核心闭环与数值治理矩阵见 [架构与核心业务](docs/architecture.md)。

## 快速开始

需要已安装的 Docker Engine / Docker Desktop 与 Docker Compose 插件（v2.24+），所有配置收敛在仓库根目录单一 `.env` 文件与 `docker/` 目录：

```bash
cp .env.example .env
docker compose --env-file .env -f docker/docker-compose.yml up -d
```

> 启动预检（`docker/preflight.py`）要求 `.env` 中设置 `ENV=production`（或 `staging`）、`DEBUG=False`、至少 32 字符的 `SECRET_KEY`、有效的 Fernet `CREDENTIAL_ENCRYPTION_KEY` 以及非示例值 `rustfsadmin` 的 S3 凭据，并会在首次启动时幂等创建存储桶。详细步骤见 [部署手册](docs/deployment-guide.md)。

服务健康后初始化首位管理员账号（仅首次部署执行）：

```bash
docker compose --env-file .env -f docker/docker-compose.yml exec api python -m app.ops create-admin admin
```

默认 API 监听 `http://127.0.0.1:18080`（健康探针 `/health/live`、`/health/ready`，开启 `DOCS_ENABLE=True` 时可访问 `/docs`）；配套 RustFS 监听 `127.0.0.1:9000`（S3 API）与 `127.0.0.1:9001`（Web 控制台），也可在 `.env` 直接切换为外部 S3 兼容存储。

### 可选 Compose 扩展

```bash
# 1. 启用独立 OpenSandbox 容器沙箱（先构建代码沙箱镜像）
docker build -f docker/Dockerfile.code-sandbox -t y-point-code-sandbox:1 .
docker compose --env-file .env -f docker/docker-compose.yml --profile sandbox up -d

# 2. 启用离线 Arize Phoenix OTLP 遥测看板（http://127.0.0.1:6006）
#    需在 .env 中设置 OTEL_EXPORTER_OTLP_ENDPOINT=http://phoenix:6006/v1/traces
docker compose --env-file .env -f docker/docker-compose.yml --profile observability up -d

# 3. 本地源码热挂载容器开发
docker compose --env-file .env -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d
```

### 本地后端开发与验证

需要 Python 3.12+ 与 `uv`。先启动 PostgreSQL、Redis 与 RustFS 依赖，再执行数据库迁移并分别启动 API 与独立 Worker：

```bash
docker compose --env-file .env -f docker/docker-compose.yml up -d db redis rustfs
uv sync --locked --group dev
uv run alembic upgrade head
uv run python -m app.ops create-admin admin

# 终端 1：API 服务（默认热重载端口 7769）
uv run uvicorn app.main:app --host 0.0.0.0 --port 7769 --reload

# 终端 2：独立 Worker 执行器
uv run python -m app.worker
```

提交前常用检查与 CI 质量门禁命令（完整说明见 [数据库迁移与测试](docs/testing.md)）：

```bash
uv run ruff check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ruff format --check app docker/preflight.py docker/healthcheck.py migrations tests sandbox
uv run ty check app docker sandbox migrations tests --exclude tests/test_architecture_imports.py
uv run pytest -q tests/test_architecture_imports.py
uv run pytest -q -m "not e2e and not slow"
```

详细本地配置见 [本地开发](docs/local-development.md)。

## 文档导航

按任务阅读的完整目录见 **[文档总览](docs/README.md)**。

| 主题 | 文档 |
| --- | --- |
| 运维与开发 | [部署手册](docs/deployment-guide.md) · [本地开发](docs/local-development.md) · [配置与运行限额](docs/configuration.md) · [数据库迁移与测试](docs/testing.md) |
| 架构与核心内核 | [架构与核心业务](docs/architecture.md) · [运行内核与分布式 Worker](docs/runtime-and-worker.md) · [纯推理 Harness 与上下文预算](docs/harness.md) · [会话与多 Agent 编排](docs/sessions-and-orchestration.md) |
| 认证、模型与扩展 | [认证、权限与治理](docs/auth-and-governance.md) · [模型网关与供应商韧性](docs/providers-and-models.md) · [工具装配与 MCP 治理](docs/tools-and-mcp.md) · [共享 MCP 鉴权与身份协议](docs/mcp-authentication.md) · [沙箱与工作区架构](docs/sandbox-and-workspace.md) · [Skill 不可变包与原生加载](docs/skills.md) |
| 工作区、记忆与自动化 | [文件存储与附件](docs/artifacts.md) · [单人项目工作区](docs/projects.md) · [多人协作空间](docs/spaces.md) · [多租户五维长期记忆](docs/memory.md) · [Agent 自动化](docs/automations.md) |
| 架构决策与贡献 | [ADR 决策记录](docs/README.md#架构决策记录adr) · [贡献指南](CONTRIBUTING.md) |

## 使用边界

- 自行部署不等于离线推理。模型请求按供应商配置发送，调用可能产生费用；实际效果需按目标模型与任务验证。
- 容器部署启用代码与 Shell 沙箱需使用 `--profile sandbox` 启动独立 `sandbox` 服务并构建 `docker/Dockerfile.code-sandbox`；业务容器 `api` 与 `worker` 不挂载宿主 `docker.sock`，也不安装 `docker-cli`。
- 正式上线前请验证实际模型连通性、数据库与对象存储备份恢复及安全密钥配置，详见 [部署手册](docs/deployment-guide.md)。

## 参与贡献

欢迎通过 [Issues](https://github.com/RezaFeng/AIP/issues) 反馈可复现问题、讨论需求或提交 Pull Request。开始前请先阅读 [贡献指南](CONTRIBUTING.md)，报告问题时请务必脱敏密钥、令牌与私有数据。

## 许可证

本项目采用 [MIT License](LICENSE)。
