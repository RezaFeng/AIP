<p align="center">
  <img src="docs/logos.png" alt="Y-Point 标识" width="80" height="80" />
</p>

# Y-Point

**可自行部署的纯后端 AI Agent 运行平台（API + 独立 Worker），基于 Pydantic AI 2.81.0 与 `pydantic-ai-harness` 0.81.0 构建。**

Y-Point 聚焦企业内网与私有云场景下的 Agent 编排、多轮对话持久化、多 Worker 子代理委派、安全沙箱执行与无人值守自动化调度。独立前端工作台维护在外部仓库 **`nashu-aip`**（消费 V2 原生 HTTP/SSE 与 `@ag-ui/core` 1.0 事件流）；后端内置 FastAPI Swagger UI（`/docs`），开箱即可调试与对接。

[快速开始](#快速开始) · [文档总览](docs/README.md) · [部署手册](docs/deployment-guide.md) · [参与贡献](CONTRIBUTING.md) · [MIT 许可证](LICENSE)

## 核心能力

| 能力 | 说明 |
| --- | --- |
| 原生多模型网关 | 基于 `GatewayModel` 委托 Pydantic AI 原生 `OpenAIChatModel` / `OpenAIResponsesModel` 与 `OpenAIEmbeddingModel`（并支持 Rerank），内置 `DistributedConcurrencyLimiter` 跨实例限流、半开熔断与备选模型故障转移；提供轻量连通性探活与模型目录直接能力配置。 |
| Agent 与多轮会话 | 严格创建者隔离的 Agent 配置与系统默认助手；基于 `Agent.iter()` 与单库 ACID `RunStepSnapshot`（`yp_run_step_snapshot`）实现多轮持久化、会话内模型切换、步骤级分叉（`/steps/{step_id}/fork`）与原生上下文分级压缩（`TieredCompaction` + `ClampOversizedMessages` + `DetectLoops`）。 |
| 多 Worker 子代理委派 | 一等公民子代理协作（专职 Agent 与继承父能力的临时子代理），支持同步/后台异步派发（`background=True`）、多轮追问复用线程与级联取消；超过 16,000 字符的子代理交付自动无损持久化为正式产物。 |
| 沙箱工作区与技能包 | 基于原生 `pydantic_ai.workspaces`（`AuthorityWorkspace` / `ReadOnlyWorkspace`）与 `pydantic_ai_harness`（`FileSystem`、`Shell`、`Skills`、`AskUser`、`Planning`、`ToolOutputLimits`），支持本地 `bwrap` 与独立 OpenSandbox 双模驱动；`/workspace/output/` 下的最终成果自动发布为可下载交付物。 |
| MCP 与审批治理 | 基于原生 `pydantic_ai.mcp.MCPToolset` 接入远端 Streamable HTTP MCP 服务；写操作审批与人工提问统一落库 `RunInterrupt`，支持会话级/自动化常驻放行与撤销。 |
| 无人值守自动化 | 复用集群选主 Worker 调度 `once` / `cron` / `interval` / `webhook` 四类触发器，提供站内收件箱、连续失败熔断与无头审批策略（`wait_approval` / `deny_unapproved` / `auto_approve`）。 |
| 原生 OTLP 遥测 | 通过 `app/core/telemetry.py` 直连 Pydantic AI 原生 OpenTelemetry 追踪（`OTEL_EXPORTER_OTLP_ENDPOINT`），可选一键拉起离线 Arize Phoenix（`--profile observability`）在本地 `:6006` 观察全链路 Trace。 |

架构与业务边界详见 [架构与核心业务](docs/architecture.md) 和 [Run、会话与实时恢复](docs/runs-and-sessions.md)。

## 快速开始

需要已安装的 Docker Engine / Docker Desktop 与 Docker Compose 插件（v2.24+），所有配置收敛在仓库根目录单一 `.env` 文件与 `docker/` 目录：

```bash
cp .env.example .env
docker compose -f docker/docker-compose.yml up -d
```

> 容器启动预检（`docker/preflight.py`）要求 `.env` 中设置 `ENV=production`（或 `staging`）、`DEBUG=False`，以及至少 32 字符的 `SECRET_KEY` 和有效的 Fernet `CREDENTIAL_ENCRYPTION_KEY`。密钥生成与生产参数核对见 [部署手册](docs/deployment-guide.md)。

服务健康后初始化首位管理员账号（仅首次部署执行）：

```bash
docker compose -f docker/docker-compose.yml exec api python -m app.ops create-admin admin
```

默认 API 监听 `http://127.0.0.1:18080`（健康探针 `/health/live`、`/health/ready`，开启 `DOCS_ENABLE=True` 时可访问 `/docs`）。

### 可选 Compose 扩展

```bash
# 1. 启用独立 OpenSandbox 容器沙箱（先构建唯一代码沙箱镜像）
docker build -f docker/Dockerfile.code-sandbox -t y-point-code-sandbox:1 .
docker compose -f docker/docker-compose.yml --profile sandbox up -d

# 2. 启用离线 Arize Phoenix OTLP 遥测看板（http://127.0.0.1:6006）
#    需在 .env 中设置 OTEL_EXPORTER_OTLP_ENDPOINT=http://phoenix:6006/v1/traces
docker compose -f docker/docker-compose.yml --profile observability up -d

# 3. 本地源码热挂载容器开发（跳过完整业务镜像重复构建）
docker compose -f docker/docker-compose.yml -f docker/docker-compose.local.yml up -d
```

### 无 Docker 本地后端开发

需要 Python 3.12+ 与 `uv`。准备 `.env`（本地开发可设 `DB_BACKEND=sqlite`）并完成迁移后，在两个终端分别启动 API 与独立 Worker：

```bash
uv sync --locked --group dev
uv run alembic upgrade head
uv run python -m app.ops create-admin admin

# 终端 1：API 服务（默认热重载端口 7769）
uv run uvicorn app.main:app --host 0.0.0.0 --port 7769 --reload

# 终端 2：独立 Worker 执行器
uv run python -m app.worker
```

详细步骤见 [本地开发](docs/local-development.md)。

## 系统架构

```mermaid
flowchart LR
    Client["外部前端 nashu-aip / API 客户端"] <-->|"HTTP / V2 SSE (AG-UI 1.0)"| API["FastAPI · 鉴权、资源、SSE 流与运行控制"]
    API <--> DB[("业务数据库 · PostgreSQL / SQLite\n队列、会话、Run、RunStepSnapshot 与事件")]
    Worker["独立 Worker · 队列认领、Agent.iter() 执行与自动化调度"] <--> DB
    Worker --> Models["模型网关 · OpenAI Chat / Responses / Embedding / Rerank"]
    Worker --> Sandbox["沙箱与工具 · bwrap / OpenSandbox、Skills、MCP"]
    API --> Storage[("私有产物存储 · 本地目录 / S3")]
    Worker --> Storage
    API -.-> Redis[("Redis · SSE 唤醒、分布式限流与沙箱预热池")]
    Worker -.-> Redis
    Worker -.->|"可选 OTLP/HTTP"| Phoenix["离线 Arize Phoenix (:6006)"]
```

- **数据层**：生产仅支持 PostgreSQL，本地开发与测试支持 SQLite；Alembic 保持单一基线迁移 `migrations/versions/001_initial.py`；运行步骤快照（`yp_run_step_snapshot`）与业务表同库同事务原子提交，无独立检查点数据库。
- **协议层**：`POST /api/v2/sessions/{session_id}/runs` 与 `GET /api/v2/runs/{run_id}/stream` 直接输出标准 `@ag-ui/core` 1.0 事件帧及 Y-Point 生命周期/子代理/产物信封事件，所有 v2 接口仅使用 `GET` 与 `POST`。
- **核心技术栈**：Python 3.12+、FastAPI、SQLAlchemy 2 Async / Alembic、Pydantic AI 2.81.0（`pydantic-ai-slim` / `pydantic-evals`）、`pydantic-ai-harness` 0.81.0、OpenSandbox 1.3+、OpenTelemetry OTLP。

## 文档导航

按任务阅读的完整目录见 **[文档总览](docs/README.md)**。

| 主题 | 文档 |
| --- | --- |
| 安装、开发与部署 | [部署手册](docs/deployment-guide.md) · [本地开发](docs/local-development.md) · [配置与运行限额](docs/configuration.md) |
| 架构与核心业务 | [架构与核心业务](docs/architecture.md) · [领域术语表](GLOSSARY.md) |
| 认证、模型与对话 | [认证、授权与模型配置](docs/authentication-and-models.md) · [Run、会话与实时恢复](docs/runs-and-sessions.md) |
| 沙箱、技能、产物与自动化 | [独立沙箱与工具架构规范](docs/sandbox-architecture-spec-261209.md) · [Skill 不可变包与原生加载](docs/skills.md) · [文件存储与附件](docs/artifacts.md) · [Agent 自动化](docs/automations.md) |
| 测试与贡献 | [数据库迁移与测试](docs/testing.md) · [贡献指南](CONTRIBUTING.md) |

## 使用边界

- 自行部署不等于离线推理。模型请求按供应商配置发送，调用可能产生费用；实际效果需按目标模型与任务验证。
- 容器部署启用代码与 Shell 沙箱需使用 `--profile sandbox` 启动独立 `sandbox` 服务并构建 `docker/Dockerfile.code-sandbox`；业务容器 `api` 与 `worker` 不挂载宿主 `docker.sock`，也不安装 `docker-cli`。
- 正式上线前请验证实际模型连通性、数据库与产物存储备份恢复及安全密钥配置，详见 [部署手册](docs/deployment-guide.md)。

## 参与贡献

欢迎通过 [Issues](https://github.com/ExileLine/y-point/issues) 反馈可复现问题、讨论需求或提交 Pull Request。开始前请先阅读 [贡献指南](CONTRIBUTING.md)，报告问题时请务必脱敏密钥、令牌与私有数据。

## 许可证

本项目采用 [MIT License](LICENSE)。
