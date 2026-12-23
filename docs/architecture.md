# 架构与核心业务

[文档总览](README.md) · [系统拓扑](../README.md#系统架构) · [架构守卫](../tests/test_architecture_imports.py)

Y-Point 采用纯后端 API 与独立 Worker 分离的架构，基于 Pydantic AI 2.81.0 与 `pydantic-ai-harness` 0.81.0 构建。外部前端工作台 `nashu-aip` 及其他客户端通过 `/api/v2`（仅 `GET` / `POST`）提交请求并消费 `@ag-ui/core` 1.0 SSE 事件流。PostgreSQL 16（开发/测试可选 SQLite）持久化业务事实、运行队列、分块消息与检查点快照，S3 兼容对象存储托管文件、技能包与沙箱快照，Redis 7.4 提供实时事件分发与分布式并发控制。

## 分层单向依赖与插件装配

全仓依赖遵循严格无环 DAG，核心入口与装配关系如下：

```mermaid
flowchart TD
    subgraph Entry["入口进程层"]
        API["FastAPI 薄路由 (app/main.py, app/api/v2/)"]
        WRK["独立执行器 (app/worker.py)"]
        OPS["运维 CLI (app/ops.py)"]
    end

    ASM["统一插件装配 (app/composition.py)"]
    REG["单源插件注册表与启动冻结 (app/core/registry.py)"]

    subgraph Domains["16 个领域服务包 (app/services/<domain>/)"]
        AUTH["auth (零跨服务依赖)"]
        HARNESS["harness (纯推理 5 文件，零 DB/ORM)"]
        RT["runtime (唯一运行内核与 contracts.py)"]
        WKR["worker (公平队列、租约与后台作业池)"]
        BIZ["agents / providers / sessions / tools / mcp / sandbox / skills / artifacts / projects / spaces / automations / memory"]
    end

    subgraph Core["核心原语与抽象端口 (app/core/)"]
        CFG["config.py -> settings.py (冻结 AppSettings)"]
        PORTS["execution.py / context_budget.py / concurrency.py / telemetry.py"]
    end

    subgraph Infra["持久化与基础设施"]
        DB["app/models/ (53 ORM 表 + RLS) & app/db/"]
        S3["纯 S3 对象存储 (RustFS / Ceph / OBS / OSS)"]
        REDIS["Redis 7.4 (Pub/Sub, Stream, ZSET Lua)"]
    end

    API --> ASM
    WRK --> ASM
    OPS --> ASM
    ASM --> REG
    ASM --> Domains
    RT --> HARNESS
    WKR --> RT
    BIZ --> AUTH
    BIZ --> PORTS
    RT --> PORTS
    Domains --> CFG
    Domains --> DB
    Domains --> S3
    Domains --> REDIS
```

[app/main.py](../app/main.py) 与 [app/worker.py](../app/worker.py) 均通过 [app/composition.py](../app/composition.py) 的 `assemble_plugins` 按确定顺序（`CORE_PLUGIN_ORDER` 与 `WORKSPACE_DOMAIN_PLUGIN_ORDER`）幂等注册全部领域插件，同时将 Runtime 实现单向注入 [app/core/execution.py](../app/core/execution.py) 抽象端口。`api` 与 `worker` 角色在装配完成后调用 [app/core/registry.py](../app/core/registry.py) 的 `freeze_plugin_registries()` 锁定全部注册容器，启动后任何未授权修改均立即抛错；`test` 角色默认保持可写态便于测试隔离打桩。

## 核心运行闭环

```mermaid
sequenceDiagram
    participant C as "客户端 (nashu-aip / API)"
    participant A as "FastAPI (app/api/v2/)"
    participant P as "PostgreSQL 16 (RLS)"
    participant R as "Redis 7.4"
    participant W as "WorkerRuntime"
    participant H as "Runtime & Pure Harness"
    participant E as "模型网关 / 工具 / 沙箱"

    C->>A: "POST /api/v2/sessions/{id}/runs (Idempotency-Key)"
    A->>P: "单事务写入 Run、消息与 PostCommitSignals"
    P-->>A: "COMMIT 成功"
    A->>R: "发布 Worker 唤醒信号"
    A-->>C: "201 RunOut 或 SSE 流"
    W->>P: "FOR UPDATE SKIP LOCKED 公平认领 + 租约"
    W->>H: "reconcile_checkpoint & 装配能力/工具"
    loop "每步推理循环"
        H->>E: "调用模型 / 受控工具 / 沙箱"
        E-->>H: "流式增量 / 工具回执"
        H->>R: "推送 AG-UI 实时帧"
        H->>P: "追加消息分块 + RunStepSnapshot + 结构边界事件"
    end
    H->>P: "发布正式交付物并原子提交终态"
    R-->>C: "O(1) Pub/Sub 多路复用推送与无缺口续传"
```

1. **边界校验与事务暂存**：HTTP 路由位于 `app/api/v2/`，仅负责鉴权、契约校验与响应编码（全部路由仅使用 `GET` / `POST` 并显式声明 `response_model`）。领域事务通过 `PostCommitSignals` 暂存唤醒、流与黑板通知，回滚即丢弃，进程崩溃可由数据库状态重新恢复。
2. **隔离认领与租约执行**：`WorkerRuntime` 按实例隔离运行目录与健康标记，通过 `DatabaseRunQueue` 执行跨租户公平准入与租约 CAS 围栏，调用 [app/services/runtime/execution.py](../app/services/runtime/execution.py) 驱动纯推理 [app/services/harness/driver.py](../app/services/harness/driver.py)。
3. **增量快照与中断让位**：每步新增消息按 `(tenant_id, thread_id, chunk_seq)` 增量写入 `yp_thread_message_chunk`，`RunStepSnapshot` 仅保存 `message_refs_json` 引用与 `StepCursor`（`version=1`），避免长程运行产生二次写放大。需要人工审批、提问、等待子代理、定时休眠、外部回调或停滞确认时持久化 `RunInterrupt` 并释放 Worker 执行槽位。
4. **双轨流交付与归档**：高频逐 Token 增量写入 Redis Stream，结构边界事件原子落盘至 `yp_agent_run_event` 并分配连续 `ag_ui_seq`。客户端经共享 Redis Pub/Sub 连接订阅，断线后按游标无缺口重放。终态产物经对象存储发布并在项目或空间作用域内生成语义摘要。

## 16 个业务服务域索引

服务层全部收口在 `app/services/<domain>/`，所有 `__init__.py` 保持空白禁止桶式重导出，域间依赖方向由 [tests/test_architecture_imports.py](../tests/test_architecture_imports.py) 静态强制校验：

| 服务域 | 专题文档 | 核心职责 |
| --- | --- | --- |
| [auth](../app/services/auth/) | [认证、权限与治理](auth-and-governance.md) | 身份会话、多租户、组织 RBAC、4A/OIDC SSO、资源授权、发布审批与能力委托（零跨服务依赖） |
| [agents](../app/services/agents/) | [认证、权限与治理](auth-and-governance.md) | 个人主控与专职 Agent 配置、绑定巡检与鉴权后 SQL 分页 |
| [providers](../app/services/providers/) | [模型网关与供应商韧性](providers-and-models.md) | 供应商连接、模型目录、默认槽位、三车道 QoS 背压、客户端池与故障转移 |
| [runtime](../app/services/runtime/) | [运行内核与分布式 Worker](runtime-and-worker.md) | 唯一运行内核：契约、生命周期、Attempt CAS、步骤提交、恢复决策、终态提交、中断与 AG-UI 流式回放 |
| [worker](../app/services/worker/) | [运行内核与分布式 Worker](runtime-and-worker.md) | 调度器、公平准入队列、租约围栏、多后台作业池、心跳探针与 Leader 维护回收 |
| [harness](../app/services/harness/) | [纯推理 Harness 与上下文预算](harness.md) | 纯推理内核（零 DB/ORM）：提示词组装、状态编解码、L0–L5 上下文构建、决策策略与 SDK 适配驱动 |
| [sessions](../app/services/sessions/) | [会话与多 Agent 编排](sessions-and-orchestration.md) | 会话历史、弹性子代理监督树、反应式收件箱、协作黑板、同伴转交与原地回退 |
| [tools](../app/services/tools/) | [工具装配与 MCP 治理](tools-and-mcp.md) | 工具目录与动态绑定、CJK 延迟检索、三级并发限流、副作用操作台账与内置沙箱/文件工具 |
| [mcp](../app/services/mcp/) | [工具装配与 MCP 治理](tools-and-mcp.md) | Streamable HTTP 远端连接、目录同步、个人绑定、身份透传签名与四层读写档位收窄 |
| [sandbox](../app/services/sandbox/) | [沙箱与工作区架构](sandbox-and-workspace.md) | 算存分离计算契约、挂载计划、S3 快照持久化、双后端（OpenSandbox / bwrap）与工作区交付 |
| [skills](../app/services/skills/) | [Skill 不可变包与原生加载](skills.md) | 不可变标准 ZIP 包仓库、纵深安全校验、版本回滚与原生 `pydantic_ai_harness.Skills` 渐进披露 |
| [artifacts](../app/services/artifacts/) | [文件存储与附件](artifacts.md) | 纯 S3 预签名两阶段直传、配额锁定、内容提取、L1 派生缓存与授权流式下载 |
| [projects](../app/services/projects/) | [单人项目工作区](projects.md) | 个人项目规范指令、跨会话派生黑板、`v1..vN` 版本化共享文件与工作区任务联动 |
| [spaces](../app/services/spaces/) | [多人协作空间](spaces.md) | 共享时间线、持久化异步路由、派生群黑板、群助手与入驻专职权限体系 |
| [automations](../app/services/automations/) | [Agent 自动化](automations.md) | `once`/`cron`/`interval`/`webhook` 触发、幂等派发、熔断保护与无人值守审批 |
| [memory](../app/services/memory/) | [多租户五维长期记忆](memory.md) | 强租户隔离五维记忆、`pgvector` HNSW + `pg_trgm` GIN 双路 RRF 检索、后台提炼与出站注入 |

## 持久化与数据边界

- **单一业务库（53 张 ORM 表）**：模型平铺在 `app/models/`（模型间除 `base.py` 外禁止互导），通过 Alembic 线性迁移链 `migrations/versions/001_initial.py` 至 `migrations/versions/026_child_output_files.py` 维护。PostgreSQL 下对租户隔离表启用 `ENABLE/FORCE ROW LEVEL SECURITY`，运行期采用 `NOSUPERUSER NOBYPASSRLS` 角色按 `app.current_tenant_id` 强隔离。
- **纯 S3 对象存储**：全部附件、交付物、Skill 不可变包与沙箱休眠快照统一通过 SigV4 path-style 协议直连 S3 兼容存储，业务容器以只读根文件系统无状态运行，`/tmp` 使用本地磁盘卷承载大文件校验与临时解包。
- **Redis 实时控制面**：承载进程级共享 Pub/Sub 唤醒通道（`yp:stream:notify`）、AG-UI 实时逐 Token 流（Redis Stream）、黑板修订号以及基于 ZSET Lua 的跨实例并发租约。
- **遥测与回放**：通过 [app/core/telemetry.py](../app/core/telemetry.py) 提供原生 Pydantic AI OTLP/HTTP 追踪与阶段 Span，端点留空时零开销关闭；运行恢复完全依赖数据库检查点，详见 [ADR-0003](adr/0003-observability-and-replay.md)。

## 权威数值治理矩阵

所有限额、窗口、配额与并发阈值遵循“单一真相源 + 逐层单调收窄 + 缺失 fail-closed”原则：

| 参数 / 规则项 | 单位 | 真相源 | 作用域 | 默认值 | 覆盖与收窄规则 | 缺失 / 超限行为 |
| --- | --- | --- | --- | --- | --- | --- |
| 未知模型上下文窗口基线 | tokens | `app/core/context_budget.py`（`DEFAULT_CONTEXT_WINDOW`）、`RunRuntimeSettings`、`MemorySettings` | 单次模型请求 / 召回 | `32,768` | `DECLARED` > `PROBED` > `STANDARD_CATALOG` > `UNKNOWN_FALLBACK` | `<=0` 抛 `ValueError`；回退值保持 `strict_window=True` 并触发比例缩放 |
| 协议输入与命令输出上限 | chars | `app/core/context_budget.py`（`MAX_PROTOCOL_INPUT_CHARS`） | 单条用户输入 / 命令输出 | `256,000` | 不可放宽；下游工具输出进一步受 `10,000` tokens 溢出转存约束 | 输入超限返 `422`；命令输出边界截断并提示分页读取 |
| `CompactionPolicy` 比例预算 | ratio / tokens | `app/core/context_budget.py` | 单次模型输入预算 | `trigger=0.80`、`target=0.55`、`keep=0.20`（顶 `32,000`）；`clamp_part=0.45`（顶 `50,000`）；`memory=0.05`、`blackboard=0.08`、`timeline=0.12` | 随 `effective_context_window - output_reserve` 比例缩放并受 cap 封顶 | 依次触发 `ClampOversizedMessages`、注入区裁剪与 `TieredCompaction` |
| `ClearToolResults` 与 `CompactOnRequest` | turns / tokens | `app/core/context_budget.py`、`app/services/runtime/steps.py` | 单次运行步间历史 | 保留 `4` 轮（清理门限 `15%` 顶 `2,000`）；主动压缩门限 `30%`（顶 `16,000`） | 随 `input_budget` 动态缩放并设下限 `256` | 未达门限拒绝无效主动压缩；达标折叠历史工具结果或摘要压缩 |
| 根任务累计预算 | actions / calls / tokens | `app/models/run.py`、`app/core/settings.py`（`RunRuntimeSettings`） | 整棵根任务树（跨重试与子代理） | `root_max_total_actions=None`、`root_max_model_calls=None`、`root_max_total_tokens=None`、`max_pending_unknown_model_ops=256` | `create_run` 显式参数 > 环境变量 > `None`；`yp_agent_run` 持有 9 个规范化整型列与 `root_budget_version` | 非法配置 fail-closed 拒止；耗尽时拒止受限动作并在无交付物时收口 `FAILED` |
| 弹性子代理委派与公平调度 | depth / subagents / s | `app/core/settings.py`、`app/services/auth/delegation.py`、`app/services/worker/admission.py` | 监督树、父运行、会话窗口、队列 | `MAX_DELEGATION_DEPTH=2`（`1..5`）；`MAX_PARALLEL_SUBAGENTS=None`、`MAX_SUBAGENTS_PER_TURN=None`、`MAX_SUBAGENTS_PER_SESSION_WINDOW=None`；`aging_step_seconds=180.0`、`scan_window=[32, 256]` | 各授权层显式约束取最小值；留空交由 `DatabaseRunQueue` 按 `handoff > P0 > P1 > P2`、老化层级、租户/用户/容器负载公平调度 | 显式累计额度为 `0` 时禁止派生；资源繁忙排队等待；超出显式并发上限时由 PG 事务锁拦截 |
| 工具三级并发限流 | slots | `app/core/settings.py`、`app/core/concurrency.py` | 全局 / 用户 / 运行 | `GLOBAL=32`、`USER=8`、`RUN=4`（等待超时 `30s`） | 基于 Redis ZSET Lua 跨实例原子租约与 TTL 自愈 | Redis 不可用时 fail-closed；排队超时返回并发受限失败 |
| 沙箱算力档位 | vCPU / MiB / s / bytes | `CodeSandboxSettings`、`app/services/sandbox/mounts.py` | 单实例 / 工作区卷 | `standard`: `2.0C / 2048 MiB`；`heavy`: `4.0C / 4096 MiB`（输入 >= `5 MiB` 触发）；超时 `300s`（上限 `1800s`）；工作区 `1 GiB / 5000 files` | 平台上限 ∩ 租户配额 ∩ 主体/委托能力 ∩ `narrow_code_sandbox_settings` | 复用容器不满足收窄契约时强制销毁重建；超时终止；超配额拒写 |
| 交付物与上传配额 | bytes / files / chars | `ArtifactStorageSettings`、`app/services/artifacts/store.py`、`app/services/sessions/delegation.py` | 单文件 / 单批 / 单用户 | 文件 `100 MiB`、图片 `20 MiB`、用户 `10 GiB / 5000 files`、`MAX_UPLOAD_FILES=20`、`MAX_AUTO_PUBLISH_DELIVERABLES=20`、`DELIVERY_INLINE_MAX_CHARS=16,000` | 平台 ∩ 租户 ∩ 授权 ∩ 委托链，在配额锁事务内终审 | 策略缺失 fail-closed；超限抛 `ArtifactQuotaExceededError` 且不晋升 `READY` |

## 前后端协作契约

本仓库为纯后端工程，独立前端 `nashu-aip` 通过 `/api/v2` 与之通信：所有变更与删除接口统一使用 `POST`（禁止 `PUT` / `PATCH` / `DELETE`），JSON 响应均显式声明 `response_model`，并发更新使用 `ETag` / `If-Match` 乐观锁，实时流遵循 `@ag-ui/core` 1.0 事件协议并支持 `Last-Event-ID` 或 `after` 参数断线续传。客户端通过 `GET /api/v2/platform/runtime-limits` 动态获取服务端实时生效的上传、超时、输出与 MCP 限额。
