# 架构与核心业务

了解 Y-Point 纯后端平台的 15 个业务域、Pydantic AI 原生执行栈、V2 SSE 协议契约与数据边界。

[文档总览](README.md) · [项目首页](../README.md)

## 核心业务概览

Y-Point 是纯后端 API + 独立 Worker 仓库，外部前端工作台（如独立仓库 **`nashu-aip`**）通过标准 HTTP/SSE 接口（`/api/v2/*`）与平台交互。后端基于 **Pydantic AI 2.81.0** 与 **`pydantic-ai-harness` 0.81.0** 构建原生 Agent 执行内核，全部状态、步骤快照、排队队列与审计记录收敛在同一关系型数据库（生产 PostgreSQL、本地/测试 SQLite）。

| 业务环节 | 当前能力 |
| --- | --- |
| 身份与模型网关 | 浏览器同源 HttpOnly Cookie 会话与程序化 Bearer 令牌分离；`GatewayModel` 直接委托原生 `OpenAIChatModel` / `OpenAIResponsesModel` / `OpenAIEmbeddingModel`（并支持 Rerank），由 `DistributedConcurrencyLimiter`、半开熔断与备选模型链保障高可用；`gateway.py` 经 `effective_capabilities()` 诚实降级结构化输出模式（`native`/`tool`/`prompted`），`dialects.py` 提供分模型族安全思考控制（`ModelThinkingMode`：`auto`/`enabled`/`disabled`/`low`/`medium`/`high`，含 `o1`/`o3`/`o4` 禁用钳制为 `low` 与保守 `chat_template_kwargs` 推断）；`probe.py` 提供轻量连通性探活，`ModelCatalog` 直接配置 `capabilities`。 |
| Agent 与多轮会话 | 严格创建者隔离的 Agent CRUD、每用户独立个人默认主控助手（Leader Agent）、个人通用会话 `@` 单一专职同线程直答（含无 `VISION` 前置 `409` 校验；`@` 多个专职由 Leader 并行委派汇总）与限深 1 跳受控转交（`handoff_to_agent`）、全局同线程 FIFO 自动排队与排队改单（`POST /api/v2/runs/{run_id}/update-queued`）、单轮可选 `thinking_mode` 覆盖（默认 `auto`）、技能绑定健康检查与升级（`/bindings/health`、`/bindings/upgrade`）；单库 ACID `RunStepSnapshot`（`yp_run_step_snapshot`）支撑多轮续聊、会话内模型切换与步骤级分叉（`GET /api/v2/runs/{run_id}/steps` + `POST /api/v2/runs/{run_id}/steps/{step_id}/fork`）。 |
| 原生 Harness 内核 | 基于 `Agent.iter()` 驱动执行循环；集成原生 `TieredCompaction`（`DeduplicateFileReads` + `SummarizingCompaction`）、`ClampOversizedMessages`、`DetectLoops`（防死循环）、`Planning`（任务清单）、`AskUser`（人工提问）、`ToolOutputLimits`（16k 溢出落盘/截断）与 `ToolSearch`（`search_tools` CJK 检索）。 |
| 同构双原语多 Agent 编排 | 个人主控（Leader Agent）与协作空间内置 `群助手` 共享两套正交编排原语：幕后子代理委派汇总（`DelegationToolSource`：`delegate_to_agent`、`await_subagents`、`send_message_to_subagent`、`cancel_subagent`，支持专职与临时动态分身、`background=True` 异步派发、多轮追问、父终态级联取消与 >16,000 字符无损存为 `READY` 正式产物；空间内禁 `shared` 工作区且 `AMBIENT` 下强制外部 MCP 只读锁）与台前工作区话题任务看板（`WorkspaceTaskToolSource`：`list_workspace_tasks`、`dispatch_workspace_task`、`update_queued_workspace_task`、`cancel_workspace_task`，同时服务单人 Project 与多人 CollabSpace）。 |
| 沙箱工作区与 Skill | 原生 `pydantic_ai.workspaces`（`SandboxWorkspaceBackend`、`AuthorityWorkspace`、`ReadOnlyWorkspace`）适配本地 `bwrap` 与独立 OpenSandbox 双模驱动；挂载 `FileSystem`、`Shell`、`execute_python` 与原生 `pydantic_ai_harness.Skills`（`/skills/<slug>/` 只读渐进披露）；运行结束前自动将 `/workspace/output/` 下的成果发布为正式交付物。 |
| MCP 与纯 DB 审批 | 基于原生 `pydantic_ai.mcp.MCPToolset` 接入远端 Streamable HTTP MCP 服务；写操作审批与人工提问统一落库 `RunInterrupt`，按 `call_id` 决议恢复（零 HMAC 签名与锁表），支持会话级与自动化 Standing Grant 免审批策略。 |
| 文件与多模态产物 | 纯 S3 私有对象存储（Compose 默认配套 Apache 2.0 协议 RustFS，亦可直连企业 Ceph RGW / OBS / OSS），零本地持久化磁盘依赖；支持 `Range`/`ETag` 流式下载与文本分段切片读取；图片经原生 `BinaryContent` 注入模型上下文，TXT/PDF/DOCX/XLSX/PPTX 提取文本供模型阅读。 |
| 自动化调度 | 集群 Leader 定时扫表与 Webhook 回调触发（`once`/`cron`/`interval`/`webhook`），具备无头审批策略、连续失败熔断与站内运行收件箱。 |
| 单人项目工作区 | 个人长期上下文容器（[单人项目工作区](projects.md)）：冻结注入 `<project_instructions>`、跨会话派生共享黑板（`project_blackboard`）、与群文件对齐的 `yp_project_file` 同名 `v1..vN` 版本链与运行交付物自动归档（以 `max_input_bytes` 沙箱挂载预算保护替代静态数量上限）、默认首选 Agent/Model 继承、审批受控自演进工具（`update_project_instructions` / `pin_project_file`）及会话/自动化归档删除级联。 |
| 多人多 Agent 协作空间 | 100% 共享协作空间（[多人多 Agent 协作空间](spaces.md) · [ADR-0004](adr/0004-collab-space-multi-agent-architecture.md)）：内置 `群助手`（共享 `DelegationToolSource` 幕后委派与 `WorkspaceTaskToolSource` 台前看板，强制 RBAC 与 `AMBIENT` 外部 MCP 只读锁）、两阶段无锁发消息、多话题 `AgentSession(space_id=...)` 并发路由、派生共享黑板（`SpaceBlackboardSnapshot`）驱动的单响应者智能感知路由（`smart_assist`/`mention_only`、`router_thinking_mode`）、任务面板 `SpaceRunSummaryOut` 父子树与子代理审批冒泡、子代理交付物随主运行完成一并归档、共享 `_RedisStreamHub` 统一 SSE、SSOT 委托凭据专职 Agent、O(1) 空间摘要与 `around_seq` 分页、`is_latest` 群文件版本链及全状态播报与群聊自管理空间自动任务。 |
| 原生 OTLP 遥测 | 通过 `app/core/telemetry.py` 启用 Pydantic AI 原生 OpenTelemetry 上报（`OTEL_EXPORTER_OTLP_ENDPOINT`），跨 Worker 共享 W3C TraceContext，可选搭配离线 Arize Phoenix（`--profile observability`）在本地 `:6006` 追踪分析。 |

### 核心业务闭环（V2 原生 SSE + AG-UI 1.0）

1. 客户端（如 `nashu-aip`）通过 `POST /api/v2/sessions/{session_id}/runs` 提交用户输入与可选附件（请求头携带 `Accept: text/event-stream` 时直接进入流式订阅并返回 `X-Y-Point-Run-ID` / `X-Y-Point-After`），或事后通过 `GET /api/v2/runs/{run_id}/stream`（Bearer 鉴权 + `after` / `Last-Event-ID`）断点续订。
2. 业务事务原子持久化用户消息、`AgentRun`（`queued`）并唤醒 Worker；独立 Worker 通过数据库租约认领并驱动 `Agent.iter()` 执行，经 `pydantic_ai.ui.ag_ui.AGUIEventStream` 产出标准 `@ag-ui/core` 1.0 事件帧。
3. SSE 通道除标准 AG-UI 1.0 帧（`id: {run_id}:{sequence}`）外，额外推送 5 类 Y-Point 信封事件：`y-point.run-state`（主运行状态与中断变更）、`y-point.subagent-state`、`y-point.subagent-frame`、`y-point.resource`（主运行自动发布交付物通知）与 `y-point.subagent-resource`。
4. 遇到工具审批或 `ask_user_question` 时，步骤快照与 `RunInterrupt` 同事务落库并释放 Worker 槽位；用户经 `POST /api/v2/runs/{run_id}/interrupts/{interrupt_id}/resolve` 决议后零重放恢复。完成前自动发布 `/workspace/output/` 交付物并同事务提交终态消息与检查点。

## 后端模块与数据边界

后端全部 15 个服务域的依赖方向、单层扁平布局、空白 `__init__.py`、零 `get_config()`、配置默认值一致性及 DAG 无环守卫，以 [test_architecture_imports.py](../tests/test_architecture_imports.py) 为唯一真相源。

| 模块 | 职责 |
| --- | --- |
| `app/api/v2/`、`app/api/health.py`、`app/schemas/` | 薄路由层（14 个 v2 资源路由文件 + 健康探针）与强类型契约（13 个 Schema 文件）；全局仅允许 `GET`/`POST`，所有 JSON 接口显式声明 `response_model`，路由禁止直写 SQLAlchemy 查询或业务 ORM。 |
| `app/core/` | `config.py`（12-Factor 配置）、`settings.py`（冻结子域配置快照 `AppSettings`）、`concurrency.py`（Redis Lua ZSET + 本地 Semaphore 降级 `DistributedConcurrencyLimiter`）、`telemetry.py`（原生 Pydantic AI OTLP 配置与跨 Worker `run_trace_context`）、`credentials.py`、`security.py`、`http.py`、`middleware.py`、`lifespan.py` 与按 10 域拆分的 `app/core/enums/`（`agent`、`artifact`、`automation`、`common`、`mcp`、`model`、`run`、`skill`、`space`、`tool`）。 |
| `app/services/auth/`（`identity.py`） | 基础鉴权域（不依赖任何其他业务域）：用户管理、同源 Cookie 会话、API Token 轮换与审计日志。 |
| `app/services/providers/`（`dialects.py`、`auth.py`、`client_pool.py`、`resilience.py`、`availability.py`、`gateway.py`、`probe.py`、`catalog.py`） | 多模态推理网关与模型目录：`dialects.py` 为零 DB 纯方言叶子；`gateway.py` 委托原生 `OpenAIChatModel` / `OpenAIResponsesModel` / `OpenAIEmbeddingModel` 并集成 `DistributedConcurrencyLimiter` 与熔断/故障转移；`probe.py` 仅做轻量连通性探活；`catalog.py` 管理供应商与逻辑模型 CRUD 及直接 `capabilities` 配置。 |
| `app/services/agents/`（`service.py`） | 单文件精简智能体域：聚合委派名片规范化（`normalize_delegation_card`）、提示词安全渲染（`render_agent_prompt`）、所有权与可见性 SQL 鉴权，以及 Agent CRUD、系统默认助手与 Skill 绑定健康巡检/升级。 |
| `app/services/sessions/`（`service.py`、`execution.py`、`protocol.py`、`delegation.py`、`workspace_tasks.py`） | 5 模块对话会话与统一多 Agent 编排域：`service.py` 管理会话 CRUD、模型切换与基于 `RunStepSnapshot` 的步骤分叉（`fork_run_step_from_snapshot`）；`execution.py` 负责建 Run 预检、个人会话 `@` 单一专职直达（含无 `VISION` 前置 `409` 校验）与入队；`protocol.py` 负责消息历史、子代理线程与 V2 原生流提交；`delegation.py` 实现 `DelegationToolSource`（4 个一等公民委派工具、临时子代理全能力继承、>16k 无损交付产物、`background=True` 异步委派，空间内禁 `shared` 工作区且 `AMBIENT` 下强制外部 MCP 只读锁）；`workspace_tasks.py` 统一承载 `WorkspaceTaskToolSource`（同时服务单人 Project 与多人 CollabSpace 的台前话题任务看板）、`project_blackboard` 跨会话黑板上下文提供方与 `HandoffToolSource`（直达专职限深 1 跳 `handoff_to_agent` 受控转交）。 |
| `app/services/runs/`（`lifecycle.py`、`events.py`、`hooks.py`、`interrupts.py`、`queries.py`、`streaming/bus.py`、`streaming/ag_ui.py`、`streaming/sse.py`） | Run 状态机与对外事件协议层（对 `tools`/`mcp`/`skills`/`artifacts`/`sessions` 零依赖）：`lifecycle.py` 与 `hooks.py` 管理状态跃迁、全局同线程 FIFO 排队门控与终态唤醒、全局排队改单（`POST /api/v2/runs/{run_id}/update-queued`）、转交谱系（`handoff_from_run_id`/`handoff_reason`/`RunTriggerSource.HANDOFF`）、租约、中途引导（`/steer`）、只读用量计数（`record_run_usage`）与扩展钩子；`events.py` 管理事件缓冲落盘；`interrupts.py` 统一编排工具审批与 `AskUser` 中断；`queries.py` 提供运行分页详情、步骤快照列表与无脱敏评测样本提取；`streaming/` 经 `AGUIEventStream` 输出标准 AG-UI 1.0 帧，并通过共享每进程 **O(1)** Redis Pub/Sub 唤醒通道（`_RedisStreamHub`）与 30 秒周期 DB 鉴权复核支撑万级并发 SSE 水平扩展。 |
| `app/services/harness/`（`prompts.py`、`context.py`、`loop.py`、`engine.py`） | 纯净 4 文件执行内核：`prompts.py` 构建模块化系统提示与消息层上下文；`context.py` 管理 `RunStepSnapshot` 序列化/分叉、跨供应商清洗（`sanitize_messages_for_model`）与中断收尾；`loop.py` 编排 `Agent.iter()`、原生 `TieredCompaction`、`ClampOversizedMessages`、`DetectLoops`、`ToolSearch` 与 `DeferredToolRequests` 审批/提问挂起恢复；`engine.py` 驱动执行准备、`/workspace/output/` 自动交付与同事务终态提交。 |
| `app/services/tools/`（`registry.py`、`assembly.py`、`execution.py`、`call_runner.py`、`approval.py`、`builtin/workspace.py`、`builtin/code_execution.py`） | 工具装配与单调用治理层：`assembly.py` 统一装配原生 `Planning`、`AskUser`、`ToolOutputLimits`、`FileSystem`、`Shell`、`Skills`、`MCPToolset` 与 CJK `ToolSearch`；`execution.py` 接入 `DistributedConcurrencyLimiter`；`call_runner.py` 处理超时/不确定写失败撤权与 `ModelRetry` 透传；`approval.py` 实现纯 DB `RunInterrupt` 审批与会话免审批授权；`builtin/` 托管工作区自动交付物发布与 `execute_python`。 |
| `app/services/sandbox/`（`contract.py`、`sessions.py`、`workspace.py`、`opensandbox.py`、`bwrap.py`） | 基础沙箱层（仅依赖 `artifacts`）：经 `contract.py` 抽象 `OpenSandboxBackend` / `LocalBwrapBackend` 双模驱动与基础异常，由 `workspace.py` 适配原生 `WorkspaceBackend` / `AuthorityWorkspace` / `ReadOnlyWorkspace`，由 `sessions.py` 管理会话级租约、休眠状态机与节点本地临时目录回收。 |
| `app/services/skills/`（`package.py`、`registry.py`、`bindings.py`、`tool_source.py`） | 4 文件不可变 Skill 包域：`package.py` 为零 DB ZIP 校验与本地缓存叶子；`registry.py` 负责导入发布与 O(1) 回滚；`bindings.py` 负责 Agent 绑定、Run 快照与沙箱只读清单；`tool_source.py` 委托原生 `pydantic_ai_harness.Skills` 提供 `load_capability` 与 `read_skill_file`。 |
| `app/services/mcp/`（`client.py`、`policy.py`、`connections.py`、`bindings.py`、`tool_source.py`） | 5 文件远端 MCP 域：`client.py` 基于原生 `pydantic_ai.mcp.MCPToolset` 实现零 DB 传输与会话复用；`policy.py`、`connections.py`、`bindings.py` 管理连接 CRUD、共享权限、目录同步与审批策略；`tool_source.py` 将授权连接装配进运行工具集。 |
| `app/services/artifacts/`（`blob.py`、`codecs.py`、`derived.py`、`access.py`、`store.py`、`context.py`） | 6 文件私有产物与多模态上下文域：`blob.py` 实现纯 S3（`boto3`）池化对象存储、`/tmp` 上传暂存、命名空间隔离与 `ensure_s3_bucket` 幂等建桶；`codecs.py` 与 `derived.py` 负责媒体校验、文档文本提取与 L1/L2（S3 CAS）派生缓存；`access.py`、`store.py`、`context.py` 负责配额、下载/切片、交付物发布与原生 `BinaryContent` 上下文注入。 |
| `app/services/automations/`（`spec.py`、`service.py`、`dispatcher.py`、`tool_source.py`） | 4 文件自动化域：`spec.py` 为零 DB 触发规范与 Webhook 验签叶子；`service.py` 管理规则、Standing Grants 与站内收件箱；`dispatcher.py` 承担集群 Leader 定时派发与 Webhook 受理；`tool_source.py` 仅向交互式主运行暴露受审批保护的自动化管理工具。 |
| `app/services/projects/`（`service.py`、`files.py`、`tool_source.py`、`hooks.py`） | 4 文件单人项目工作区域：`service.py` 管理项目 CRUD、乐观锁、置顶活跃排序、零 N+1 聚合与归档/删除注册表；`files.py` 管理同名 `v1..vN` 版本化项目文件绑定、直传、版本查询、删除、运行交付物自动归档、`max_input_bytes` 沙箱挂载预算保护与保留期联动；`tool_source.py` 仅向项目内交互式主运行开放受审批保护的自演进工具；`hooks.py` 单向注册跨域运行时扩展钩子。 |
| `app/services/spaces/`（`service.py`、`timeline.py`、`router.py`、`streaming.py`、`files.py`、`automations.py`、`hooks.py`） | 7 文件多人多智能体协作空间域：`service.py` 管理空间、O(1) 聚合（含子代理审批冒泡统计）、任务面板父子树（`SpaceRunSummaryOut.children`）、成员治理、SSOT 可运行专职 Agent 校验与话题会话；`timeline.py` 负责两阶段无锁群消息流、结构化 `@` 派发、`mention_only` 引用边界、post-LLM TOCTOU 感知派发与 `around_seq` 分页（空间任务看板编排统一收敛至 `app/services/sessions/workspace_tasks.py`）；`router.py` 负责派生共享黑板、只读话题决策与先归因后决策单响应者环境感知路由；`streaming.py` 复用 `_RedisStreamHub` 提供事务后空间 SSE；`files.py` 管理 `is_latest` 群文件版本链及主运行/子代理交付物归档；`automations.py` 承载空间自动任务与对话管理桥接；`hooks.py` 单向注册跨域运行时扩展钩子（含 `COMPLETED` 检查点水位线、`AMBIENT` 低打扰上下文与空间委派/看板适配器）。 |
| `app/worker.py`、`app/ops.py`、`app/services/worker/`（`queue.py`、`lease.py`、`executor.py`、`maintenance.py`、`monitor.py`、`runtime.py`） | 独立 Worker 执行进程、容器运维入口（仅保留 `create-admin`）与 6 文件后台内核：`FOR UPDATE SKIP LOCKED` 公平认领、批量租约续期、集群选主运维循环、心跳监控与两阶段优雅排空。 |
| `app/models/`、`app/db/`、`migrations/versions/001_initial.py` | 12 个单层扁平领域 ORM 模型（共 38 张业务表）、PostgreSQL/SQLite 异步连接与单一 squashed 基线迁移。 |

## 核心对象与数据关系

| 对象 | 关系与用途 |
| --- | --- |
| Agent 与会话 | Agent 归创建者所有（每位用户独立拥有个人默认主控助手 Leader Agent），新会话继承 Agent 默认模型并可独立在非活跃期切换模型；同一会话复用单一 `thread_id` 检查点磁带，切换供应商前经 `sanitize_messages_for_model` 清洗私有块。 |
| Run 与步骤快照 | 同 `thread_id` 由 `runs` 核心提供全局 FIFO 排队门控与终态唤醒（同一线程同时仅一个活跃执行槽，个人会话与协作空间主线程忙时自动排队并统一经 `POST /api/v2/runs/{run_id}/update-queued` 改单；主运行正等待 `DELEGATION` 中断时新消息自动将子代理转后台并立即执行）；每步推进将 Pydantic AI `ModelMessage` 历史与状态写入 `yp_run_step_snapshot`，与 `AgentRun`、`RunInterrupt`、`AgentSession.committed_checkpoint_id` 同事务提交；终态可按任意已闭合步骤快照分叉出独立新会话。 |
| 主运行、子运行与受控转交 | 主运行通过 `delegate_to_agent` 派生带 `parent_run_id` 的子 Run，共享只读 `/input`、按 `workspace_mode`（`shared`/`readonly`/`isolated`，协作空间内禁止 `shared`）管控工作区，独立维护子代理 `thread_id` 支持多轮追问，父终态自动级联取消未结束子运行；直达专职主运行可通过限深 1 跳的 `handoff_to_agent` 派生带 `handoff_from_run_id` / `handoff_reason` 与 `RunTriggerSource.HANDOFF` 的转交运行，不越权、不混用凭据。 |
| 附件与交付产物 | 上传文件写入 `yp_artifact` 与私有存储，经 `yp_agent_message_attachment` 挂接用户消息并按 `included_in_context` 进入上下文；运行期间写入 `/workspace/output/` 的文件及超过 16k 的子代理长交付自动发布为 `READY` 正式产物，挂接助手消息并通过授权下载接口获取。 |
