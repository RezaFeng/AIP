# 架构与核心业务

了解主要模块、对象关系和数据边界。

[文档总览](README.md) · [项目首页](../README.md)

## 核心业务概览

管理员配置模型供应商和用户。登录用户可在 Agent Studio 配置自己的 Agent，也可通过 Playground 进入本人或获共享 Agent 的会话。工作区对话提供自动匹配、指定 Agent 和多方协作。需要重复执行固定分工时，用户可在 Workflow 目录手动编辑和发布串行步骤。

Agent 会话通过 AG-UI 提交。工作区的自动匹配、指定 Agent 与多方协作统一通过派发接口创建轮次与 Run，Workflow 执行同样写入工作区轮次。独立 Worker 从数据库领取 Run，保存检查点、最终消息和可回放的公开事件。工作区主对话持久化领域事件并经单条多路复用 SSE 流同步所有活跃成员与汇总进展，刷新或断线后通过轻量快照与事件游标无缝恢复。

| 业务环节 | 当前能力 |
| --- | --- |
| 身份与模型 | 用户、会话和资源授权；供应商名称唯一、凭据加密及冲突回滚；模型接入、能力探测、用量及估算成本记录。 |
| Agent 与对话 | Agent 配置版本、模型思考偏好、可空输出额度和运行快照；多会话隔离、多轮检查点续聊、会话内模型切换、指定用户共享与撤权；长会话摘要、窗口预算和原文分页回读。 |
| 工作区协作 | 同一线程可以切换对话模式。派发前复核可用成员，按轮持久化分工、成员 Run 和来源。后续成员可获得已授权的前序交付。汇总引用可定位到来源 Run。 |
| Workflow | 草稿版本用于并发比较。发布版固定步骤顺序、Agent ID 与指令。执行创建工作区线程与顺序依赖，沿用 Run 的预算、授权、审批和交付机制。 |
| Skill | 标准 `SKILL.md` 文件包工作区，支持草稿/校验/发布、`references/` / `scripts/` / `assets/`、完整 ZIP、受管脚本沙箱及 Agent/Run 版本固定；已挂载技能静态资产自动同步至沙箱 `/workspace/skills/<skill_name>/`，并通过统一 `load_skill` / `search_skills` 按需渐进加载。 |
| Tool | 私有或公开的 Python/Bash 脚本及远端 MCP 工具。MCP 统一采用 Streamable HTTP（标准 `httpx.AsyncClient` + 官方 `streamable_http_client`，支持公网与企业内网端点）。Agent 通过 `mcp_connections` 直接绑定连接，Run 调用时复核授权并记录脱敏状态。 |
| Tool 治理 | MCP 凭据轮换、清除与撤销；发现数量与大结果留存预算；跨进程调用与依赖准备名额；写操作单次审批及结果不明禁止重放；资源核对和存储预算。 |
| Run 执行 | 数据库队列、幂等提交、租约与心跳、取消/超时/失败终态、审批基础协议、单次模型/工具时限及图步数预算；模型响应前连接失败有限重试、上下文与输出截断分类、工具并发排队和参数同轮纠正；worker 故障后按条件恢复已完成的无工具运行。 |
| 文件与产物 | 私有上传和授权下载；TXT、PDF、DOCX、XLSX、PPTX 等附件上下文及图片输入；模型生成常见格式文件、会话内按需读取旧产物并记录来源关系；开发环境管理员可按 Agent/会话盘点本人文件，并按名称批量清理本地正文。 |
| 观测与统计 | 概览提供本人 Agent、共享 Agent 和选定会话统计。执行历史提供会话 Run 和管理员平台视图。Execution Trace 关联状态、事件时间线、调用、审批、输入输出、文件及工作区成员；逐次模型记录可检查已报告用量、首数据和脱敏失败分类。 |
| 实时与恢复 | 持久化事件、SSE、快照和游标补发；失败、超时或取消后保留已公开的未完成正文；审计可证明安全的只读调用及无产物失败报告支持继续对话；助手消息关联产物，上传附件保留在用户消息中。 |

核心业务闭环：用户通过 `POST /api/v1/agents/{agent_id}/ag-ui` 携带 `forwardedProps.expected_session_version` 仅提交新用户消息；省略版本或传 `null` 时须提交完整公开历史及新用户消息。业务事务保存输入、排队状态和首个事件，Worker 领取后按模型配置执行并持续写入事件。完成时最终消息、运行内生成文件与交付屏障同事务提交，协议投影再输出成功终态；工作台通过标准 POST 流展示过程，并从 `/ag-ui/threads/{session_id}` 同步公开历史及交付信息。失败历史保留最后模型片段为未完成正文；下一轮在安全条件满足时从已确认检查点或干净起点继续。上传文件正文留在私有存储，访问时重新校验所有权和有效期；Skill 文本包另存于业务数据库。

当前使用说明见[文档总览](README.md)，Agent Harness 与多 Agent 编排规范见[Agent Harness 与多 Agent 运行时规范](agent-harness-spec-261209.md)。

## 模块与数据边界

| 模块 | 职责 |
| --- | --- |
| `web/src/layout`、`web/src/features/*`、`web/src/lib`、`web/src/components` | Feature-First 两层前端工作台：`layout/` 负责导航壳与路由装配，`features/` 按 12 个业务域聚合页面与私有子组件，`lib/` 负责 API/AG-UI/诊断等跨业务域客户端，`components/` 放跨领域共享 UI。浏览器使用同源认证，访问令牌保存在内存中。 |
| `app/api/v1`、`app/schemas` | HTTP 路由、认证与授权、请求校验、公开响应和 SSE 协议。 |
| `app/api/v1/ag_ui.py` | 对话提交、审批恢复、能力查询与会话公开历史的 HTTP 入口。 |
| `app/api/v1/agents.py`、`app/api/v1/prompt_history.py`、`app/services/agents/service.py` | `agents/service.py` 承载智能体配置、可用模型校验、共享授权与工具升级逻辑，供 `agents.py` 与 `prompt_history.py` 复用。 |
| `app/api/v1/agent_sessions.py`、`app/services/sessions/`（`model_policy.py`、`lifecycle.py`、`branches.py`、`history.py`、`submission.py`） | 薄路由 + 五文件会话域：`model_policy.py` 负责有效模型推导与兼容性校验；`lifecycle.py` 负责会话 CRUD、归档与指标；`branches.py` 负责分支创建与检查点磁带预灌注（`seed_branch_checkpoint`）；`history.py` 负责 AG-UI 公开历史与消息详情；`submission.py` 负责建 Run 事务与 AG-UI POST 协议提交。[test_architecture_imports.py](../tests/test_architecture_imports.py) 强制约束 13 大服务域、单向依赖、`runs/` 全目录禁止依赖上层域与运行时框架（`langchain_core`/`langgraph`）、`tools/` 禁止反向依赖 `workspace`/`skills`/`mcp`、`api/v1/tools.py` 禁止依赖 `mcp`、`app/models/mcp.py` 仅由 `app/services/mcp/` 读写、`app/services/mcp/` 严格收敛为 5 模块（`client.py` 零数据库依赖）、`harness/` 纯 4 文件内核且不依赖 `sessions`/`worker`/`mcp`、`api/v1/runs.py` 不依赖 `sessions`、内部模块隔离、基础域（`auth`/`providers`/`sandbox`/`artifacts`）禁止上行依赖（其中 `artifacts/` 仅允许触达 `workspace.access` 叶子模块）、models/api.v1/schemas 单层扁平、`__init__.py` 零桶式重导出、无跨模块私有导入、无函数内延迟导入、枚举按领域子模块直引、服务层零 `get_config()` 引用及全图 Tarjan 无环（DAG）。 |
| `app/api/v1/workspace_chat.py`、`app/api/v1/workflows.py` | 工作区主对话路由（薄接口层）、Workflow 草稿与发布执行，所有共享派发与主对话编排下沉至 `app/services/workspace/`。 |
| `app/services/workspace/`（`access.py`、`threads.py`、`orchestrator.py`、`handoff.py`、`hooks.py`、`tool_sources.py`、`projection.py`、`stream.py`、`cleanup.py`、`continuation.py`） | `workspace/access.py` 为纯数据库可见性与前序血缘判断叶子模块（零上层依赖）；`workspace/threads.py` 承担工作区主对话生命周期、中断处置、统一轮次派发与回退编排；`handoff.py` 负责 Token 预算交接与 `read_workspace_delivery` 工具；`tool_sources.py` 声明并经 `hooks.py` 注册 `WorkspaceDelegationToolSource` / `WorkspaceDeliveryToolSource`；其余模块负责委派编排、20 轮分页投影、多路复用 SSE 与定期物理清理。 |
| `app/api/v1/runs.py`、`app/services/runs/`（`lifecycle.py`、`events.py`、`hooks.py`、`interrupts.py`、`queries.py`、`streaming/bus.py`、`streaming/ag_ui.py`、`streaming/sse.py`） | Run 持久化状态机与对外协议层（对 `tools`/`mcp`/`skills`/`artifacts` 零依赖）：`lifecycle.py` 与 `hooks.py` 负责状态跃迁、幂等键、租约、单轮熔断护栏与扩展点；`events.py` 负责运行事件落盘、双速写缓冲（`RunEventBuffer`）与事件内公开身份读取；`interrupts.py` 负责纯领域中断协调引擎与插件注册表（工具审批处理器、单轮动作 HMAC 绑定、拒绝防绕过与会话放行策略统一位于 `app/services/tools/approval.py`）；`queries.py` 基于 `AgentRun`/`AgentRunEvent` 聚合调用摘要、模型尝试、运行诊断与平台列表（会话累计指标位于 `app/services/sessions/lifecycle.py`）；`streaming/` 承载底层流通道、单次终态 AG-UI 投影与通用 Run SSE 流（`sse.py`）。 |
| `app/services/providers/`（`model_adapter.py`、`invocation.py`、`retry_policy.py`、`retry_cooldown.py`） | 基础模型供应商层：`model_adapter.py` 将已启用供应商与模型配置转换为 LangChain 聊天模型；`invocation.py` 提供通用流式响应前连接重试与冷却协调（通过回调钩子与上层解耦，零上行依赖）。 |
| `app/services/agents/access.py` | Agent 所有者与指定用户授权检查，供会话、Run、SSE 和 worker 复用。 |
| `app/cli/run_worker.py`、`app/services/worker/`（`dispatcher.py`、`reconciler.py`、`monitor.py`） | 独立 Worker 进程与后台调度层：`dispatcher.py` 通过数据库队列与 `SchedulingPolicy` 批量领取 Run 并注入租约看门狗；`reconciler.py` 负责过期租约补偿与清理；`monitor.py` 维护进程心跳、在线巡检与单连接 JOIN 租约监护（`watch_run`）。 |
| `app/services/harness/`（`prompts.py`、`context.py`、`graph.py`、`engine.py`） | 纯净 4 文件 Agent 执行内核：`prompts.py` 负责模块化静态系统提示（参考 Claude Code 开源结构）、两段式压缩摘要与 `<environment_context>` / `<compacted_history_summary>` / `<system-reminder>` 消息层注入；`context.py` 负责 CJK 增量 Token 预算、跨供应商消息清洗（`sanitize_messages_for_model`）、两级上下文裁剪与检查点磁带自愈；`graph.py` 构建原生 LangGraph `HarnessState` 三节点图（`model` / `control` / `action`）与 Checkpointer；`engine.py` 驱动准备、检查点对账、流式执行循环与终态交付。 |
| `app/services/artifacts/`（`store.py`、`message_attachments.py`、`attachment_text.py` 等） | 私有文件存储、消息附件引用、常见文件文本提取和清理。 |
| `app/services/sandbox/`（`contract.py`、`sessions.py`、`opensandbox.py`、`bwrap.py`、`grep_kernel.py`、`script_runner.py`、`resources.py`） | 基础沙箱基础设施域（仅依赖 `artifacts`，对上层业务域零依赖）：经 `contract.py` 与 `grep_kernel.py` 统一抽象 `OpenSandboxBackend` / `LocalBwrapBackend` 双模隔离驱动（仅本域内可见），托管会话级有状态沙箱租约与休眠状态机（`sessions.py`）、无状态脚本运行器（`script_runner.py`）及资源限额清理（`resources.py`）。 |
| `app/services/tools/`（`registry.py`、`definitions.py`、`execution.py`、`call_runner.py`、`approval.py`、`failures.py`、`result_cache.py`、`tool_search.py`、`user_tools.py`、`assembly.py`）、`tools/builtin/` | 统一 `ToolContext`（强类型单一注入 `SandboxSessionManager`）/ `ToolSource` / `ToolSpec` / `ToolCatalogEntry` 元数据契约与动态目录（`registry.py`、`definitions.py`）、单遍装配（`assembly.py`）、内存态延迟工具检索（`tool_search.py`）、用户脚本工具服务与 `ScriptToolSource`（`user_tools.py`）、单调用治理管线与并发租约（`call_runner.py`、`execution.py`、`result_cache.py`、`failures.py`）与审批处理器（`approval.py`）；`tools/builtin/` 就近托管内置工具源（任务清单、提问、会话产物、`/workspace` 与只读 `/input` 统一读写/`glob`/`grep`/视觉看图/原子批量编辑/`delete_workspace_file`/`move_workspace_file`、代码与 Bash 执行、工具结果分页回读）。 |
| `app/services/skills/`（`service.py`、`access.py`、`packages.py`、`publish.py`、`package_runtime.py`、`tool_sources.py`） | Skill 发布包管理与运行时；`tool_sources.py` 声明并向 `tools` 注册 `SkillToolSource`、`SkillScriptRunnerToolSource` 及技能上下文/资产水合钩子。 |
| `app/services/mcp/`（`client.py`、`policy.py`、`connections.py`、`bindings.py`、`tool_source.py`） | 5 文件深度封装的远端 MCP 域（`app/models/mcp.py` 私有归属，单向插件式接入 `tools`）：`client.py` 为纯协议传输与 `McpSessionPool`（零数据库依赖，无状态并发/有状态串行复用）；`policy.py` 统一连接有效性、共享权限、审批策略与受影响 Run 取消；`connections.py` 承载连接 CRUD、非阻塞 `/discover` 与 `/sync`、共享与目录；`bindings.py` 负责 Agent 绑定、Run 快照与工作区授权摘要；`tool_source.py` 注册 `McpToolSource`、审批/快照钩子及主流解包 `CallToolResult` 交付（含视觉图片多模态与超大结果 `.json` 落盘）。 |
| `ypoint_cli` | `yp` 命令实现；开发启动、部署初始化、Compose 转发与部署检查。入口与参数见[统一 CLI](cli.md)。 |
| `app/core/enums/` | 跨模块业务类型、状态、角色、可见性和策略的按领域分文件枚举（`common`、`artifact`、`mcp`、`model`、`run`、`skill`、`tool`、`workspace`）。 |
| `app/core/settings.py`、`app/core/credentials.py` | 按领域划分的不可变冻结配置快照（`AppSettings` 及其子域配置）与凭据加解密基础原语，由上层装配入口注入 `app/services/`。 |
| `app/models`、`app/db`、`migrations/versions` | 业务表、数据库连接及 Alembic 迁移。 |

业务库保存用户、Agent、会话、Run、可见消息、事件和文件元数据。Checkpointer 按 `thread_id` 保存 LangGraph 状态，可能包含历史消息和工具结果；它与业务库不是同一个事务；可见消息只能重建受限的文字上下文，不能还原完整执行状态。文件正文在私有本地目录或 S3，不放入消息表或 SSE。进程心跳与 Run 租约心跳分别记录；反向代理和进程管理器应分别监测 API 与 worker。

### 核心业务关系

| 对象 | 关系与用途 |
| --- | --- |
| Agent、共享、会话 | Agent 归创建者所有；`yp_agent_share` 只授权指定用户使用配置。被授权用户创建并拥有自己的会话、Run 和文件，不继承 Agent 所有者的会话或文件。新会话继承 Agent 默认模型，之后独立保存当前模型；同一会话在模型切换与首轮失败后继续复用单一 `thread_id` 检查点磁带，切换供应商时由 `sanitize_messages_for_model` 清洗供应商私有块，创建分支会话时经 `seed_branch_checkpoint` 将父磁带预灌注到新线程。 |
| Run、消息 | Agent 会话每次发送创建一个 Run 和一条用户消息。Run 保存提交时的配置快照、状态和预算，完成后追加助手消息。AG-UI 标准公开历史按协议消息 ID 提供正文，`messageDetails` 提供文件、模型和运行元数据。 |
| 工作区线程、轮次、成员 Run | 一轮可以包含一个普通模型 Run、一个指定 Agent Run 或多个成员 Run。派发保存原始需求和路由信息，Worker 依据顺序依赖或并发配额领取任务。历史读取和结果交接按当前权限复核来源。 |
| Workflow、发布快照、运行实例 | Workflow 保存当前草稿和最新发布配置。执行时把所选发布快照写入新工作区轮次，每一步用当时可用的 Agent 配置创建独立 Run。草稿与当前运行分别保存。详见 [Workflow](workflows.md)。 |
| 事件、检查点 | Run 事件按 Run 内序号记录排队、运行、文本增量、工具和终态，供快照与 SSE 恢复；Checkpointer 保存模型内部状态。事件流不替代最终消息。 |
| 上传附件 | 上传文件先写入 `yp_artifact` 和私有存储；提交 Run 时，用户消息通过 `yp_agent_message_attachment` 保存有序引用及是否进入模型上下文。前端从用户消息的 `attachments` 展示原文件。 |
| 生成产物 | 模型调用工具后，文件以 `pending` 暂存并关联 Run；Run 完成时发布为 `ready`，写入 `artifact_published`。前端从对应助手消息的 `artifacts` 展示预览或下载入口，文件内容通过独立授权下载接口获取。`context_artifact_ids` 列出本轮提供的上传参考文件，`read_source_artifact_ids` 列出生成前工具成功读取的旧产物。 |

页面恢复从 `/agents/{agent_id}/ag-ui/threads/{session_id}` 读取公开 `messages` 与 `messageDetails`，处理过程按 AG-UI 分页快照和 SSE 协议线游标追平；新提交直接消费 POST 流。文件引用的 `available` 只表示当前元数据状态，预览和下载仍逐次检查所有权及期限。

前端在用户消息的 `attachments` 展示上传文件，在助手消息的 `artifacts` 展示生成文件；两者的 `artifact_id` 都可用于授权下载。`included_in_context` 表示该上传文件是否在本轮交给模型。`context_artifact_ids` 是本轮提供的上传文件 ID；`read_source_artifact_ids` 是生成前由 `read_session_file` 成功读取的同会话文件 ID，按首次读取顺序保存到 `yp_artifact_source`，源文件删除或过期后仍保留历史关系。产物详情与列表也返回这两个数组。读取记录不证明模型实际采用了哪些文件、段落或数据，也不等同于已有单值 `source_artifact_id` 的显式来源声明；逐项来源核对仍需要更细的引用证据。
