# 配置与限额

[文档总览](README.md) · [项目首页](../README.md)

所有环境变量的名称、默认值和取值范围都在 [app/core/config.py](../app/core/config.py) 和 [.env.example](../.env.example) 里定义，并通过不可变快照对象注入到各个业务模块。业务服务里禁止直接读取全局配置，保证测试和不同入口进程的行为一致。

## 配置怎么加载

1. 如果进程环境变量里指定了 `ENV_FILE`，只加载该文件（找不到直接报错）。
2. 否则如果仓库根目录有 `.env`，加载它。
3. 两者都没有时，直接使用进程环境变量和代码默认值。

操作系统环境变量始终覆盖 `.env`。数据库参数同时兼容 `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` 和 `POSTGRESQL_*`。客户端可以通过 `GET /api/v2/platform/runtime-limits` 查到后端实时生效的上传、超时、输出和 MCP 限额。

## 运行与长任务默认值

- **模型超时与输出上限**：`AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS` 和 `AGENT_DEFAULT_MAX_OUTPUT_TOKENS` 默认留空，遵循供应商超时和模型原生最大输出；需要硬上限时显式配置，但不能超过 `AGENT_MAX_MODEL_TIMEOUT_SECONDS`（`3600` 秒）和 `AGENT_MAX_OUTPUT_TOKENS`（`65536`）。
- **上下文与停滞**：不设固定总步数或总 Token 硬截断，长历史按比例动态压缩（未知窗口回退 `32,768`）；语义停滞第一次提醒换路，第二次挂起等待确认。终态中间快照默认保留 `7` 天（`WORKER_SNAPSHOT_RETENTION_DAYS=7`）。
- **弹性子代理委派**：`MAX_DELEGATION_DEPTH` 默认 `2`（范围 `1..5`）。`MAX_PARALLEL_SUBAGENTS`、`MAX_SUBAGENTS_PER_TURN` 和 `MAX_SUBAGENTS_PER_SESSION_WINDOW` 默认留空交给公平队列调度；显式设正整数即生效，设 `0` 则禁止派生。
- **可选根任务累计预算**：`RUN_ROOT_MAX_TOTAL_ACTIONS`、`RUN_ROOT_MAX_MODEL_CALLS`、`RUN_ROOT_MAX_TOTAL_TOKENS` 默认留空不限；非法值在启动或创建时直接拒绝，不会静默回退。
- **创建时固化配置**：新建运行时会把当时的模型、超时和治理参数写进运行记录，之后改环境变量只影响新任务，不影响历史和正在跑的任务。

## 主要配置分组

| 分组 | 关键前缀 | 对应文档 |
| --- | --- | --- |
| 数据库与 Redis | `POSTGRESQL_*`、`REDIS_*` | [本地开发](local-development.md) |
| 纯 S3 对象存储 | `ARTIFACT_S3_*`、`ARTIFACT_*` | [文件存储](artifacts.md) |
| 并发与运行限额 | `TOOL_CALL_*`、`MAX_DELEGATION_DEPTH`、`RUN_ROOT_*` | [架构总览](architecture.md) |
| 代码与工作区沙箱 | `SANDBOX_*`、`CODE_SANDBOX_*` | [沙箱与工作区](sandbox-and-workspace.md) |
| MCP 与审批 | `MCP_*` | [工具装配与 MCP](tools-and-mcp.md) |
| Worker 与运维 | `WORKER_*`、`LOOM_*` | [运行内核与 Worker](runtime-and-worker.md) |
| 自动化调度 | `AUTOMATION_*` | [Agent 自动化](automations.md) |
| 五维长期记忆 | `MEMORY_*` | [长期记忆](memory.md) |
| OTLP 追踪 | `OTEL_EXPORTER_OTLP_*`、`OTEL_SERVICE_NAME` | [部署手册](deployment-guide.md) |

## 源码与配置速查

- 配置定义：[app/core/config.py](../app/core/config.py)、[app/core/settings.py](../app/core/settings.py)、[.env.example](../.env.example)
- 实时限额接口：[app/api/v2/platform.py](../app/api/v2/platform.py)
- 配置一致性守卫：[tests/test_architecture_imports.py](../tests/test_architecture_imports.py)
