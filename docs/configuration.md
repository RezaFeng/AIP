# 配置与运行限额

[文档总览](README.md) · [项目首页](../README.md)

全部环境变量名称、默认值、范围校验与分组以 [app/core/config.py](../app/core/config.py)（`BaseConfig`）、[app/core/settings.py](../app/core/settings.py)（冻结领域配置 `AppSettings`）及 [.env.example](../.env.example) 为唯一真相源。本文说明配置加载链、注入红线与关键运行时语义。

## 1. 12-Factor 配置加载与 SSOT 约束

- **加载优先级**：`resolve_env_files`（见 [app/core/config.py](../app/core/config.py)）按如下顺序确定配置文件：
  1. 若设置了 `ENV_FILE`，加载该显式路径（相对路径基于仓库根目录，文件不存在时直接报错）；
  2. 否则若仓库根目录存在 `.env`，加载该文件；
  3. 若均不存在，仅使用进程环境变量与 `BaseConfig` 默认值（不报错）。
  操作系统环境变量优先级始终高于 `.env` 文件；`POSTGRES_USER`/`POSTGRES_PASSWORD`/`POSTGRES_DB` 同时兼容 `POSTGRESQL_*` 别名。
- **冻结快照与注入红线**：`BaseConfig.to_app_settings()` 将配置映射到不可变 `AppSettings` 的 8 个子域（`run`、`artifact`、`code_sandbox`、`mcp`、`worker`、`automation`、`telemetry`、`memory`），默认值一致性由 [test_architecture_imports.py](../tests/test_architecture_imports.py) 强制校验；`app/services/` 内禁止导入或调用 `get_config()`，必须由 `app/api/`、`app/worker.py` 或 `app/ops.py` 注入。
- **数据库与纯 S3 对象存储**：`DB_BACKEND` 仅支持 `postgresql`（默认，生产推荐）与 `sqlite`（本地开发与测试），业务表与步骤快照（`yp_run_step_snapshot`）位于同一数据库。产物对象存储无条件使用纯 S3 协议（无本地磁盘开关），由 `ARTIFACT_S3_BUCKET`（默认 `y-point`）、`ARTIFACT_S3_PREFIX`（默认 `y-point/artifacts/`）、`ARTIFACT_S3_ENDPOINT_URL`（宿主机默认 `http://127.0.0.1:9000`，Compose 容器内默认经 `DOCKER_ARTIFACT_S3_ENDPOINT_URL` 指向 `http://rustfs:9000`）、`ARTIFACT_S3_REGION`（默认 `us-east-1`）与 `ARTIFACT_S3_ACCESS_KEY_ID` / `ARTIFACT_S3_SECRET_ACCESS_KEY` 驱动；生产/预发布部署经 `docker/preflight.py` 强制禁止留空或保留默认 `rustfsadmin` 凭据。
- **前端限额查询**：客户端通过 `GET /api/v2/platform/runtime-limits`（见 [app/api/v2/platform.py](../app/api/v2/platform.py)）读取服务端实时生效的上传、超时、输出与 MCP 限额，避免跨仓库硬编码漂移。

## 2. 模型、工具与长任务运行语义

- **可空单次模型超时与输出额度**：
  - `AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS` 默认为 `None`（不加平台额外倒计时，由供应商连接/首字/流空闲三段超时控制），显式配置不得超过 `AGENT_MAX_MODEL_TIMEOUT_SECONDS`（默认 `3600` 秒）。
  - `AGENT_DEFAULT_MAX_OUTPUT_TOKENS` 默认为 `None`（遵循模型原生最大输出，不做静默截断），显式上限为 `AGENT_MAX_OUTPUT_TOKENS`（默认 `65536`）。
  - 运行期不设固定步数或总 Token 硬截断，长上下文通过原生 `ClampOversizedMessages`、`TieredCompaction` 与 [app/core/context_budget.py](../app/core/context_budget.py) 动态比例预算管理，语义停滞由 `SemanticLivenessCapability` 首次自省换路、二次安全挂起为 `stagnation_alert` 中断；分项 Token 用量通过 `record_run_usage` 记录在 `AgentRun` 上；终态中间快照默认保留 7 天（`WORKER_SNAPSHOT_RETENTION_DAYS=7`，可选 `WORKER_SNAPSHOT_ARCHIVE_TO_S3=False` 归档至 S3）。
- **监督树委派深度与根任务累计预算**：
  - `MAX_DELEGATION_DEPTH` 默认为 `2`（范围 `1..5`），控制父子任务监督树允许的最大嵌套委派深度（`1` 表示仅主控可委派，`2` 允许获授委派能力的子代理再向下委派一级），配合 `MAX_PARALLEL_SUBAGENTS=4`、`MAX_SUBAGENTS_PER_WAVE=4`、`MAX_MAP_ITEMS_PER_CALL=24`、`MAX_SUBAGENTS_PER_TURN=24`、`MAX_SUBAGENTS_PER_SESSION_WINDOW=48` 实施有界监督。
  - 可选根任务累计预算配置 `RUN_ROOT_MAX_TOTAL_ACTIONS`、`RUN_ROOT_MAX_MODEL_CALLS`、`RUN_ROOT_MAX_TOTAL_TOKENS`（均默认 `None`，表示不设累计硬上限；旧配置项 `RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS` 亦默认 `None`，仅在未设 `RUN_ROOT_MAX_TOTAL_ACTIONS` 时作显式兼容）：优先级严格为 `create_run(root_max_total_actions=N)` > `RUN_ROOT_MAX_TOTAL_ACTIONS` > `RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS` > `None`（不限）；非法值（布尔、`<=0`、非整数、超 `100_000`）启动/创建阶段 fail-closed 拒止，绝不静默回退为不限。新创建的根运行直接写入 `yp_agent_run` 的 19 个规范化根预算整型列与 `root_budget_version`（由迁移 `021_replace_json_budget_with_columns.py` 替换原 `root_budget_state` JSON 列），并通过 append-only `yp_audit_event` 记录操作级预留、结算与 `UNKNOWN` 核对（`root_budget_op_reserved` / `root_budget_op_unknown` / `root_budget_op_settled`）；即使不设上限也持续按操作身份执行预留、结算、释放、去重与 `UNKNOWN` 核对。
- **运行配置快照固定**：创建 Run 时将当时的模型、超时、工具与治理参数固化在 `yp_agent_run`；后续修改环境变量或 Agent 配置仅影响新 Run，不回溯修改进行中或历史 Run。
- **并发准入限流与高并发 SSE**：模型通道并发与工具三级并发（`TOOL_CALL_GLOBAL_LIMIT=16`、`TOOL_CALL_USER_LIMIT=4`、`TOOL_CALL_RUN_LIMIT=2`）统一复用 [app/core/concurrency.py](../app/core/concurrency.py) 的 `DistributedConcurrencyLimiter`（启用 Redis 时采用 Lua ZSET 跨实例原子租约与 TTL 自愈，未启用或不可达时优雅降级为进程内 `Semaphore`）。当 `REDIS_ENABLED=True` 时，SSE 流经进程级共享 Redis Pub/Sub 通道（`yp:stream:notify`）实现 **O(1)** 连接数多路复用与毫秒级唤醒，并按 30 秒周期（`SSE_AUTH_RECHECK_SECONDS=30.0`）复核数据库鉴权、每轮零 DB 检查内存 JWT 过期时间，轻松承载万级并发长连接。

## 3. 沙箱、MCP、自动化与遥测配置分组

- **代码与工作区沙箱**：由 `CODE_SANDBOX_*`、`SANDBOX_*` 控制（默认 `SANDBOX_BACKEND=auto`、`CODE_SANDBOX_IMAGE=y-point-code-sandbox:1`、`CODE_SANDBOX_TIMEOUT_SECONDS=300`，上限 `1800`；`SANDBOX_IDLE_TTL_SECONDS=1200`）。详见 [独立沙箱与工具架构规范](sandbox-architecture-spec-261209.md) 与 [部署手册](deployment-guide.md)。
- **MCP 与审批治理**：由 `MCP_*` 控制（含 `MCP_TOOL_SCHEMA_MODE=static|dynamic`、`MCP_FORCE_APPROVAL`、`MCP_SESSION_ALLOW_ALL`、`MCP_RESULT_MAX_BYTES` 等）。
- **自动化调度**：由 `AUTOMATION_*` 控制（配额、最短间隔 `300s`、Leader 扫表周期 `5s`、停机补跑宽限窗、连续失败熔断阈值 `5`、Webhook 速率与防重放窗口等）。详见 [Agent 自动化](automations.md)。
- **原生 Pydantic AI OTLP 遥测**：通过 `OTEL_EXPORTER_OTLP_ENDPOINT`、`OTEL_EXPORTER_OTLP_HEADERS`、`OTEL_SERVICE_NAME`、`OTEL_EXPORTER_OTLP_TIMEOUT_SECONDS` 控制（见 [app/core/telemetry.py](../app/core/telemetry.py)）；端点留空时零开销关闭，配合 `--profile observability` 可指向离线 Arize Phoenix（`http://phoenix:6006/v1/traces`）。
- **多租户五维长期记忆**：默认开启（`MEMORY_ENABLED=True`），由 `MEMORY_RECALL_BUDGET_RATIO=0.05`、`MEMORY_DEFAULT_CONTEXT_WINDOW=8192`、`MEMORY_SEARCH_DEPTH=8`、`MEMORY_INDEX_GENERATION=g1`、`MEMORY_QUERY_TIMEOUT_SECONDS=0.3`、`MEMORY_RERANK_ENABLED=False`、`MEMORY_RERANK_TIMEOUT_SECONDS=0.3`、`MEMORY_AUTOMATION_RECALL_ENABLED=False`、`MEMORY_JOB_LEASE_SECONDS=120`、`MEMORY_JOB_MAX_ATTEMPTS=5`、`MEMORY_EXTRACT_CONCURRENCY=2`、`MEMORY_INDEX_CONCURRENCY=2` 控制。详见 [多租户五维记忆](memory.md)。
