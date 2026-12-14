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
| Agent 与多轮会话 | 严格创建者隔离的 Agent 配置与每用户独立默认主控助手（Leader Agent）；支持个人通用会话 `@` 单一专职免 Leader 直达与限深 1 跳受控转交（`handoff_to_agent`）、全局同线程 FIFO 自动排队与排队改单（`POST /api/v2/runs/{run_id}/update-queued`）；基于 `Agent.iter()` 与单库 ACID `RunStepSnapshot`（`yp_run_step_snapshot`）实现多轮持久化、会话内模型切换、步骤级分叉（`/steps/{step_id}/fork`）与原生上下文分级压缩（`TieredCompaction` + `ClampOversizedMessages` + `DetectLoops`）。 |
| 项目工作区与多人协作空间 | 个人长期上下文项目工作区（[单人项目工作区](docs/projects.md)：跨会话派生共享黑板 `project_blackboard`、同名 `v1..vN` 版本化文件链与运行交付物自动归档）与 100% 共享多人多 Agent 协作空间（[多人多 Agent 协作空间](docs/spaces.md)：内置 `群助手`、多话题并发会话、派生共享黑板、单响应者智能感知路由、任务面板父子树与子代理审批冒泡、版本化群文件与群自动任务）。 |
| 同构双原语多 Agent 编排 | 个人主控（Leader Agent）与协作空间内置 `群助手` 共享两套正交编排原语：幕后子代理委派汇总（`DelegationToolSource`：支持专职与动态临时分身、同步/后台异步派发、多轮追问、级联取消与 >16,000 字符无损落盘交付；空间内禁 `shared` 工作区且 `AMBIENT` 下强制外部 MCP 只读锁）与台前工作区话题任务看板（`WorkspaceTaskToolSource`：同时服务单人 Project 与多人 CollabSpace）。 |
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

> 容器启动预检（`docker/preflight.py`）要求 `.env` 中设置 `ENV=production`（或 `staging`）、`DEBUG=False`，以及至少 32 字符的 `SECRET_KEY`、有效的 Fernet `CREDENTIAL_ENCRYPTION_KEY` 与非默认的 S3 对象存储凭据（禁止在生产保留示例值 `rustfsadmin`），并在首次启动时自动创建配置的 S3 存储桶。密钥生成与生产参数核对见 [部署手册](docs/deployment-guide.md)。

服务健康后初始化首位管理员账号（仅首次部署执行）：

```bash
docker compose -f docker/docker-compose.yml exec api python -m app.ops create-admin admin
```

默认 API 监听 `http://127.0.0.1:18080`（健康探针 `/health/live`、`/health/ready`，开启 `DOCS_ENABLE=True` 时可访问 `/docs`）；默认配套启动的 RustFS 对象存储监听 `127.0.0.1:9000`（S3 API）与 `127.0.0.1:9001`（Web 控制台），也可在 `.env` 直接切换为企业外部 Ceph RGW / OBS / OSS 等 S3 兼容存储。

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

### 本地后端开发（配套 RustFS 对象存储）

需要 Python 3.12+ 与 `uv`。所有产物与沙箱休眠快照统一写入 S3 对象存储（无本地磁盘模式）；先通过 Compose 拉起基础依赖（含 RustFS，本地测试仅需 `rustfs` 时也可按需精简），再准备 `.env`、完成迁移并在两个终端分别启动 API 与独立 Worker：

```bash
docker compose -f docker/docker-compose.yml up -d db redis rustfs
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
    API --> Storage[("纯 S3 对象存储 · RustFS / Ceph RGW / OBS / OSS")]
    Worker --> Storage
    API -.-> Redis[("Redis · O(1) SSE Pub/Sub 多路复用、分布式限流与沙箱预热池")]
    Worker -.-> Redis
    Worker -.->|"可选 OTLP/HTTP"| Phoenix["离线 Arize Phoenix (:6006)"]
```

- **数据与对象存储层**：生产仅支持 PostgreSQL，本地开发与测试支持 SQLite；Alembic 保持单一基线迁移 `migrations/versions/001_initial.py`；运行步骤快照（`yp_run_step_snapshot`）与业务表同库同事务原子提交。全部上传附件、交付产物、Skill 不可变包、派生缓存与沙箱休眠快照采用 **纯 S3 对象存储**（Compose 默认内置 Apache 2.0 协议的 **RustFS** `rustfs/rustfs:latest`，并可零改造切换至外部 Ceph RGW / OBS / OSS）。
- **协议与高并发流式层**：`POST /api/v2/sessions/{session_id}/runs` 与 `GET /api/v2/runs/{run_id}/stream` 直接输出标准 `@ag-ui/core` 1.0 事件帧及 Y-Point 生命周期/子代理/产物信封事件，所有 v2 接口仅使用 `GET` 与 `POST`；多实例部署下通过进程级共享 Redis Pub/Sub 通道（每 API 进程仅占 **O(1)** 条连接）实现万级并发 SSE 实时唤醒，并配合 30 秒周期 DB 鉴权复核与零数据库内存 JWT 过期即断。
- **核心技术栈**：Python 3.12+、FastAPI、SQLAlchemy 2 Async / Alembic、Pydantic AI 2.81.0（`pydantic-ai-slim` / `pydantic-evals`）、`pydantic-ai-harness` 0.81.0、OpenSandbox 1.3+、OpenTelemetry OTLP。

## 文档导航

按任务阅读的完整目录见 **[文档总览](docs/README.md)**。

| 主题 | 文档 |
| --- | --- |
| 安装、开发与部署 | [部署手册](docs/deployment-guide.md) · [本地开发](docs/local-development.md) · [配置与运行限额](docs/configuration.md) |
| 架构与核心业务 | [架构与核心业务](docs/architecture.md) |
| 认证、模型与对话 | [认证、授权与模型配置](docs/authentication-and-models.md) · [Run、会话与实时恢复](docs/runs-and-sessions.md) |
| 沙箱、技能、产物、工作区与自动化 | [独立沙箱与工具架构规范](docs/sandbox-architecture-spec-261209.md) · [Skill 不可变包与原生加载](docs/skills.md) · [文件存储与附件](docs/artifacts.md) · [单人项目工作区](docs/projects.md) · [多人多 Agent 协作空间](docs/spaces.md) · [Agent 自动化](docs/automations.md) |
| 测试与贡献 | [数据库迁移与测试](docs/testing.md) · [贡献指南](CONTRIBUTING.md) |

## 使用边界

- 自行部署不等于离线推理。模型请求按供应商配置发送，调用可能产生费用；实际效果需按目标模型与任务验证。
- 容器部署启用代码与 Shell 沙箱需使用 `--profile sandbox` 启动独立 `sandbox` 服务并构建 `docker/Dockerfile.code-sandbox`；业务容器 `api` 与 `worker` 不挂载宿主 `docker.sock`，也不安装 `docker-cli`。
- 正式上线前请验证实际模型连通性、数据库与产物存储备份恢复及安全密钥配置，详见 [部署手册](docs/deployment-guide.md)。

## 参与贡献

欢迎通过 [Issues](https://github.com/ExileLine/y-point/issues) 反馈可复现问题、讨论需求或提交 Pull Request。开始前请先阅读 [贡献指南](CONTRIBUTING.md)，报告问题时请务必脱敏密钥、令牌与私有数据。

## 许可证

本项目采用 [MIT License](LICENSE)。
