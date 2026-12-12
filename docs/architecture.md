# 架构与核心业务

了解主要模块、对象关系和数据边界。

[文档总览](README.md) · [项目首页](../README.md)

## 核心业务概览

管理员配置模型供应商和用户。登录用户可在 Agent Studio 配置自己的专职智能体（包括 `delegation_card` 委派名片与工作区权限模式 `shared`/`readonly`/`isolated`），也可直接在统一会话页面与平台默认主控或任意专职智能体展开多轮对话。需要多智能体并行探索或专业分工时，主控运行通过双模子代理委派工具（专职智能体 + 临时动态子代理）派发、等待（`all`/`any`/`none`）、追问续聊（复用子代理 `thread_id`）或取消子运行；独立 Worker 通过实时唤醒队列与数据库队列并行执行主/子 Run，并经多路复用 SSE 流同步所有活跃子代理过程、检查点与生成产物。

| 业务环节 | 当前能力 |
| --- | --- |
| 身份与模型 | 用户、会话和资源授权；供应商名称唯一、凭据加密及冲突回滚；模型接入、能力探测、用量及估算成本记录。 |
| Agent 与对话 | 严格创建者隔离的 Agent 管理、不可变全配置修订版本（`/revisions` 哈希去重发布、差异对比与依赖重验回滚）、依赖版本健康检查与升级（`/bindings`）、A2A 协作委派契约（`delegation_card`）、模型思考偏好与备选回退链、可空输出额度与无默认截断的执行上限；统一多会话隔离、多轮检查点续聊、会话内模型切换、长会话摘要与窗口预算。 |
| 多智能体长程编排 | 双模委派工具箱（`delegate_to_agent` / `await_subagents` / `send_message_to_subagent` / `cancel_subagent` / `discover_agents` / `read_delivery`）；`shared`/`readonly`（工具装配硬裁剪）/`isolated`（按子代理 `thread_id` 隔离沙箱 `/workspace`、Jupyter 内核与 `/skills`）工作区隔离策略；基于咨询锁无死锁屏障唤醒与周期对账兜底；防死循环重复检测、运行中途人工引导注入（`/runs/{run_id}/steer`）及父终态级联清理子代理。 |
| Skill | 标准 `SKILL.md` 不可变包仓库（单规范 ZIP 存储 + 内容寻址只读缓存，支持版本发布、O(1) 零 I/O 回滚与导出、删除配额回收）；严格三层渐进披露：L1 零文件 I/O 目录索引、L2 `load_skill` / `search_skills` 按需加载与抗遮蔽保护、L3 激活后独立只读目录 `/skills/<skill_name>/` 懒差量水合与 `run_skill_script` 断网执行。 |
| Tool | 私有或公开的 Python/Bash 脚本及远端 MCP 工具。MCP 统一采用 Streamable HTTP（标准 `httpx.AsyncClient` + 官方 `streamable_http_client`，支持公网与企业内网端点）。Agent 通过 `mcp_connections` 直接绑定连接，Run 调用时复核授权并记录脱敏状态。 |
| Tool 治理 | MCP 凭据轮换、清除与撤销；发现数量与大结果留存预算；跨进程调用与依赖准备名额；写操作单次审批及结果不明禁止重放；资源核对和存储预算。 |
| Run 执行 | 数据库队列、幂等提交、租约与心跳、取消/超时/失败终态、审批基础协议、单次模型/工具时限及图步数预算；模型响应前连接失败有限重试、上下文与输出截断分类、工具并发排队和参数同轮纠正；worker 故障后按条件恢复已完成的无工具运行。 |
| 文件与产物 | 私有上传和授权下载；TXT、PDF、DOCX、XLSX、PPTX 等附件上下文及图片输入；模型生成常见格式文件、会话内按需读取旧产物并记录来源关系；开发环境管理员可按 Agent/会话盘点本人文件，并按名称批量清理本地正文。 |
| 实时与恢复 | 持久化事件、SSE 与游标补发；失败、超时或取消后保留已公开的未完成正文；审计可证明安全的只读调用及无产物失败报告支持继续对话；助手消息关联产物，上传附件保留在用户消息中。 |

核心业务闭环：用户通过 `POST /api/v1/agents/{agent_id}/ag-ui` 携带 `forwardedProps.expected_session_version` 仅提交新用户消息；省略版本或传 `null` 时须提交完整公开历史及新用户消息。业务事务保存输入、排队状态和首个事件，Worker 领取后按模型配置执行并持续写入事件。完成时最终消息、运行内生成文件与交付屏障同事务提交，协议投影再输出成功终态；工作台通过标准 POST 流展示过程，并从 `/ag-ui/threads/{session_id}` 同步公开历史及交付信息。失败历史保留最后模型片段为未完成正文；下一轮在安全条件满足时从已确认检查点或干净起点继续。上传文件正文与不可变 Skill ZIP 均留在私有存储，访问时重新校验所有权、可见性与有效期。

当前使用说明见[文档总览](README.md)，Agent Harness 与多 Agent 编排规范见[Agent Harness 与多 Agent 运行时规范](agent-harness-spec-261209.md)。

## 模块与数据边界

| 模块 | 职责 |
| --- | --- |
| `web/src/layout`、`web/src/features/*`、`web/src/lib`、`web/src/components` | Feature-First 两层前端工作台：`layout/` 负责导航壳与路由装配，`features/` 按 6 个业务域聚合页面与私有子组件（约束由 [check-architecture.mjs](../web/scripts/check-architecture.mjs) 强制执行），`lib/` 负责 API/AG-UI 等跨业务域客户端，`components/` 放跨领域共享 UI。浏览器使用同源认证，访问令牌保存在内存中。 |
| `app/api/v2`、`app/schemas` | HTTP 路由、认证与授权、请求校验、公开响应和 SSE 协议。 |
| `app/api/v2/ag_ui.py` | 对话提交、审批恢复、能力查询与会话公开历史的 HTTP 入口。 |
| `app/api/v2/agents.py`、`app/services/agents/`（`spec.py`、`access.py`、`revisions.py`、`service.py`、`prompt_history.py`） | 薄路由 + 5 文件深度封装智能体域（`AgentRevision` 仅限本域与 `app/models/` 访问）：`spec.py` 为零数据库纯规则叶子（不可变 `AgentSpec` 构建/哈希/差异比对、A2A 委派名片规范化与模板变量安全渲染）；`access.py` 统一严格创建者所有权与运行历史访问检查；`revisions.py` 负责不可变修订发布、O(1) 全配置回滚及 `/bindings` 依赖健康巡检与升级；`service.py` 承载智能体 CRUD 与删除级联取消运行；`prompt_history.py` 提供指令版本差异与基于 `pydantic-evals` 的异步 Worker 双版本对比评测。 |
| `app/api/v2/sessions.py`、`app/api/v2/ag_ui.py`、`app/services/sessions/`（`service.py`、`execution.py`、`protocol.py`、`delegation.py`） | 统一对话与双模式多智能体长程委派领域：`service.py` 负责会话 CRUD 与分支预灌注（`seed_branch_checkpoint`）；`execution.py` 负责无锁预检与提交建 Run；`protocol.py` 负责 AG-UI 1.0 历史投影与 SSE 入口；`delegation.py` 负责成员名册、双模式 `delegate_to_agent`（`all`/`any`/`none`）与 `await_subagents` / `send_message_to_subagent` / `cancel_subagent` / `discover_agents` / `read_delivery`、硬工作区模式隔离及咨询锁屏障唤醒/对账/级联取消插件。全部后端 14 域依赖方向、单层扁平、空 `__init__.py`、零 `get_config()`、配置一致性与 DAG 无环守卫以 [test_architecture_imports.py](../tests/test_architecture_imports.py) 为唯一真相源。 |
| `app/api/v2/observability.py`、`app/services/observability/`（`spec.py`、`recorder.py`、`otel.py`、`replay.py`、`metrics.py`） | 5 文件深度封装的智能体可观测性与轨迹回放域（`app/models/observability.py` 私有归属，通过 `app/services/runs/hooks.py` 单向插件接入）：`spec.py` 为零数据库纯规则叶子（递归脱敏、OpenTelemetry GenAI / OpenInference 属性映射、NDJSON 导出与分位计算）；`recorder.py` 与 `otel.py` 提供 Fail-open 数据库 Span 落库、留存清理与可选 OTLP/HTTP 导出；`replay.py` 提供严格所有者隔离的端到端轨迹回放、脱敏 JSONL 导出、步骤级检查点分叉（复用 `fork_run_step_to_session`）与评测样本提取；`metrics.py` 提供个人追踪检索与个人/管理员全局匿名化聚合概览（设计决策见 [0003-observability-and-replay.md](adr/0003-observability-and-replay.md)）。 |
| `app/api/v2/automations.py`、`app/services/automations/`（`spec.py`、`service.py`、`dispatcher.py`、`tool_source.py`） | 4 文件深度封装的 Agent 自动化域（`app/models/automation.py` 私有归属）：`spec.py` 为零数据库纯规则叶子（可插拔 `TriggerHandler` 注册表、`croniter` 计算与 Webhook 验签）；`service.py` 负责规则 CRUD、Standing Grants、Webhook 密钥管理与站内收件箱；`dispatcher.py` 负责集群 Leader 定时派发、手动/Webhook 触发与 Run 终态/Agent 删除监听；`tool_source.py` 仅向交互式主运行暴露自动化管理工具并经审批确认。 |
| `app/api/v2/runs.py`、`app/services/runs/`（`lifecycle.py`、`events.py`、`hooks.py`、`interrupts.py`、`queries.py`、`streaming/bus.py`、`streaming/ag_ui.py`、`streaming/sse.py`） | Run 持久化状态机与对外协议层（对 `tools`/`mcp`/`skills`/`artifacts`/`sessions` 零依赖）：`lifecycle.py` 与 `hooks.py` 负责状态跃迁、幂等键、租约、运行中途引导（`/steer`）、单轮熔断护栏与扩展点；`events.py` 负责运行事件落盘、双速写缓冲（`RunEventBuffer`）与事件内公开身份读取；`interrupts.py` 负责纯领域中断协调引擎与插件注册表（工具审批处理器、单轮动作 HMAC 绑定、拒绝防绕过与审批放行策略统一位于 `app/services/tools/approval.py`）；`queries.py` 负责用户运行列表、运行详情、子运行与中断查询及消息展示投影；`streaming/` 承载底层流通道、单次终态 AG-UI 投影与多路复用 Run SSE 流（`sse.py`）。 |
| `app/services/providers/`（`dialects.py`、`auth.py`、`client_pool.py`、`resilience.py`、`availability.py`、`gateway.py`、`probe.py`、`catalog.py`） | 内网多模态推理网关与模型目录层：`dialects.py` 为零数据库纯引擎方言与错误归一模块；`auth.py`、`client_pool.py` 与 `resilience.py` 封装内网认证、连接池、三段超时与跨 Worker 互斥半开熔断调度；`availability.py`、`gateway.py`（`GatewayModel` 直接委托原生 `pydantic_ai.models.openai` 的 `OpenAIChatModel` / `OpenAIResponsesModel`）、`probe.py`（结构化输出能力探活直接委托原生 `pydantic_ai.Agent`）与 `catalog.py` 提供模型可用性校验、Chat/Responses/Embedding/Rerank 统一网关调用与节点副本池故障转移、连接/能力探测及目录 CRUD 服务。 |
| `app/worker.py`、`app/ops.py`、`app/services/worker/`（`queue.py`、`lease.py`、`executor.py`、`maintenance.py`、`monitor.py`、`runtime.py`） | 独立 Worker 主进程、容器运维入口与多实例后台执行内核：`queue.py` 通过单事务 `FOR UPDATE SKIP LOCKED` 与租户/主子公平调度原子批量认领 Run；`lease.py` 以 Worker 级 `BatchLeaseManager` 单 SQL 批量续租并经 Redis 控制流亚秒级响应取消；`executor.py` 负责模型/回退链解析与执行入口调度；`maintenance.py` 基于 `yp_distributed_lease` 集群选主实现分频运维调度与单库快照过期补偿/回收流水线；`monitor.py` 维护进程心跳水位与就绪检查（API 唯一可导入模块）；`runtime.py` 编排多工作负载隔离池（`BackgroundJobPool`）与两阶段优雅排空。 |
| `app/services/harness/`（`prompts.py`、`context.py`、`loop.py`、`engine.py`） | 纯净 4 文件 Agent 执行内核（基于 `pydantic-ai-slim` 原生 `Agent.iter()`、`AbstractCapability`、`DeferredToolRequests` / `DeferredToolResults`、`ToolSearch` 与单库 `yp_run_step_snapshot`）：`prompts.py` 负责模块化静态系统提示（参考 Claude Code 开源结构）、两段式压缩摘要与 `<environment_context>` / `<compacted_history_summary>` / `<system-reminder>` 消息层注入；`context.py` 负责 CJK 增量 Token 预算、跨供应商消息清洗（`sanitize_messages_for_model`）、两级上下文裁剪、单库步骤快照读写/分叉与未完成轮次磁带收尾；`loop.py` 以 `ContextAndSteeringCapability` + `ToolGovernanceCapability` 驱动 `Agent.iter()` 零重放审批/提问/委派中断恢复与流式落盘；`engine.py` 驱动运行准备、检查点对账、流式缓冲与同事务终态交付。 |
| `app/services/artifacts/`（`blob.py`、`codecs.py`、`derived.py`、`access.py`、`store.py`、`context.py`） | 6 文件深度封装的私有文件与派生缓存域（`app/models/artifact.py` 私有归属）：流式 S3/本地存储与命名空间隔离、媒体校验与文档/视觉编解码、L1/L2 防篡改派生缓存、零 N+1 权限与会话作用域、配额锁控生命周期与模型上下文投影。 |
| `app/services/sandbox/`（`contract.py`、`sessions.py`、`opensandbox.py`、`bwrap.py`、`grep_kernel.py`、`script_runner.py`、`resources.py`） | 基础沙箱基础设施域（仅依赖 `artifacts`，对上层业务域零依赖）：经 `contract.py` 与 `grep_kernel.py` 统一抽象 `OpenSandboxBackend` / `LocalBwrapBackend` 双模隔离驱动（仅本域内可见），托管会话级有状态沙箱租约与休眠状态机（`sessions.py`）、无状态脚本运行器（`script_runner.py`）及资源限额清理（`resources.py`）。 |
| `app/services/tools/`（`registry.py`、`assembly.py`、`execution.py`、`call_runner.py`、`approval.py`、`user_tools.py`）、`tools/builtin/` | 统一 `ToolContext`（强类型单一注入 `SandboxSessionManager`）/ `ToolSource` / `ToolSpec` / `ToolCatalogEntry` 元数据契约与原生 `pydantic_ai.tools.Tool` / `FunctionToolset` 目录（`registry.py`）、单遍装配与原生 `ToolSearch` CJK 检索策略 `make_cjk_tool_search`（`assembly.py`）、用户脚本工具校验/CRUD 与 `ScriptToolSource`（`user_tools.py`）、单调用治理管线、原生 `ModelRetry`/`CallDeferred`/`ApprovalRequired` 异常归类与并发租约（`call_runner.py`、`execution.py`）与审批处理器（`approval.py`）；`tools/builtin/` 就近托管内置工具源（任务清单、提问、会话产物、`/workspace` 与只读 `/input` 统一读写/`glob`/`grep`/视觉看图/原子批量编辑/`delete_workspace_file`/`move_workspace_file`、代码与 Bash 执行、工具结果分页回读）。 |
| `app/services/skills/`（`package.py`、`registry.py`、`bindings.py`、`tool_source.py`） | 4 文件深度封装的不可变 Skill 包域（`app/models/skill.py` 私有归属，单向插件式接入 `tools`、`sandbox`、`artifacts`）：`package.py` 为零数据库纯解析与原子本地缓存叶子；`registry.py` 负责单规范 ZIP 导入发布、O(1) 版本回滚、多词检索与只读文件读取；`bindings.py` 承担 Agent 绑定、Run 快照、动态激活固定、实时授权及懒加载沙箱资产清单；`tool_source.py` 注册 `SkillToolSource`（L1 提示片段、`search_skills`、`load_skill`）、`SkillScriptRunnerToolSource`（`run_skill_script`）与跨域授权/水合钩子。 |
| `app/services/mcp/`（`client.py`、`policy.py`、`connections.py`、`bindings.py`、`tool_source.py`） | 5 文件深度封装的远端 MCP 域（`app/models/mcp.py` 私有归属，单向插件式接入 `tools`）：`client.py` 为纯协议传输与 `McpSessionPool`（零数据库依赖，无状态并发/有状态串行复用）；`policy.py` 统一连接有效性、共享权限、审批策略与受影响 Run 取消；`connections.py` 承载连接 CRUD、非阻塞 `/discover` 与 `/sync`、共享与目录；`bindings.py` 负责 Agent 绑定、Run 快照与工作区授权摘要；`tool_source.py` 注册 `McpToolSource`、审批/快照钩子及主流解包 `CallToolResult` 交付（含视觉图片多模态与超大结果 `.json` 落盘）。 |
| `ypoint_cli` | `yp` 命令实现；开发启动、部署初始化、Compose 转发与部署检查。入口与参数见[统一 CLI](cli.md)。 |
| `app/core/enums/` | 跨模块业务类型、状态、角色、可见性和策略的按领域分文件枚举（`agent`、`common`、`artifact`、`mcp`、`model`、`run`、`skill`、`tool`、`workspace`）。 |
| `app/core/settings.py`、`app/core/credentials.py` | 按领域划分的不可变冻结配置快照（`AppSettings` 及其子域配置）与凭据加解密基础原语，由上层装配入口注入 `app/services/`。 |
| `app/models`、`app/db`、`migrations/versions` | 业务表、数据库连接及 Alembic 迁移。 |

业务库保存用户、Agent、会话、Run、步骤快照（`yp_run_step_snapshot`）、可见消息、事件和文件元数据。步骤快照按 `thread_id` 与 `run_id` 持久化 Pydantic AI `ModelMessage` 历史与运行态字段，并与 `AgentRun`、`RunInterrupt`、`AgentSession.committed_checkpoint_id` 在同一数据库事务内原子提交，彻底消除跨库双写分裂；可见消息仅供对外展示，不替代完整步骤快照。文件正文在私有本地目录或 S3，不放入消息表或 SSE。进程心跳与 Run 租约心跳分别记录；反向代理和进程管理器应分别监测 API 与 worker。

### 核心业务关系

| 对象 | 关系与用途 |
| --- | --- |
| Agent、修订、会话 | Agent 严格归创建者所有，当前草稿配置保存在 `yp_agent_config`，每次发布冻结的不可变全配置快照保存在 `yp_agent_revision`（支持 `/revisions` 查看差异与 O(1) 回滚）。新会话继承 Agent 默认模型，之后独立保存当前模型；同一会话在模型切换与首轮失败后继续复用单一 `thread_id` 检查点磁带，切换供应商时由 `sanitize_messages_for_model` 清洗供应商私有块，创建分支会话时经 `seed_branch_checkpoint` 将父磁带预灌注到新线程。 |
| Run、消息 | Agent 会话每次发送创建一个 Run 和一条用户消息。Run 保存提交时的配置快照、状态和预算，完成后追加助手消息。AG-UI 标准公开历史按协议消息 ID 提供正文，`messageDetails` 提供文件、模型和运行元数据。 |
| 主运行、子运行 | 每次发起对话创建一条主 Run；委派时在其下创建零个或多个 `parent_run_id` 关联的子 Run（共享 `/input` 附件、按 `workspace_mode` 共享/只读/独立隔离 `/workspace` 与 `/skills`，复用 `thread_id` 支持追问多轮对话），父 run 终态级联取消未结束子代理。 |
| 事件、检查点 | Run 事件按 Run 内序号记录排队、运行、文本增量、工具和终态，供 SSE 断线恢复与公开历史投影；单库步骤快照 `yp_run_step_snapshot` 保存模型内部消息与运行状态。事件流不替代最终消息。 |
| 上传附件 | 上传文件先写入 `yp_artifact` 和私有存储；提交 Run 时，用户消息通过 `yp_agent_message_attachment` 保存有序引用及是否进入模型上下文。前端从用户消息的 `attachments` 展示原文件。 |
| 生成产物 | 模型调用工具后，文件以 `pending` 暂存并关联 Run；Run 完成时发布为 `ready`，写入 `artifact_published`。前端从对应助手消息的 `artifacts` 展示预览或下载入口，文件内容通过独立授权下载接口获取。`context_artifact_ids` 列出本轮提供的上传参考文件，`read_source_artifact_ids` 列出生成前工具成功读取的旧产物。 |

页面恢复从 `/api/v2/protocols/ag-ui/threads/{session_id}` 读取公开 `messages` 与 `messageDetails`，处理过程按 AG-UI SSE 协议线游标追平；新提交直接消费 POST 流。文件引用的 `available` 只表示当前元数据状态，预览和下载仍逐次检查所有权及期限。

前端在用户消息的 `attachments` 展示上传文件，在助手消息的 `artifacts` 展示生成文件；两者的 `artifact_id` 都可用于授权下载。`included_in_context` 表示该上传文件是否在本轮交给模型。`context_artifact_ids` 是本轮提供的上传文件 ID；`read_source_artifact_ids` 是生成前由 `read_session_file` 成功读取的同会话文件 ID，按首次读取顺序保存到 `yp_artifact_source`，源文件删除或过期后仍保留历史关系。产物详情与列表也返回这两个数组。读取记录不证明模型实际采用了哪些文件、段落或数据，也不等同于已有单值 `source_artifact_id` 的显式来源声明；逐项来源核对仍需要更细的引用证据。
