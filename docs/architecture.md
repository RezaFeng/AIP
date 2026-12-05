# 架构与核心业务

了解主要模块、对象关系和数据边界。

[文档总览](README.md) · [项目首页](../README.md)

## 核心业务概览

管理员配置模型供应商和用户。登录用户可在 Agent Studio 配置自己的 Agent，也可通过 Playground 进入本人或获共享 Agent 的会话。工作区对话提供自动匹配、指定 Agent 和多方协作。需要重复执行固定分工时，用户可在 Workflow 目录手动编辑和发布串行步骤。

Agent 会话通过 AG-UI 提交。工作区的自动匹配、指定 Agent 与多方协作统一通过派发接口创建轮次与 Run，Workflow 执行同样写入工作区轮次。独立 Worker 从数据库领取 Run，保存检查点、最终消息和可回放的公开事件。工作区主对话持久化领域事件并经单条多路复用 SSE 流同步所有活跃成员与汇总进展，刷新或断线后通过轻量快照与事件游标无缝恢复。

| 业务环节 | 当前能力 |
| --- | --- |
| 身份与模型 | 用户、会话和资源授权；供应商名称唯一、凭据加密及冲突回滚；模型接入、能力探测、用量及估算成本记录。 |
| Agent 与对话 | Agent 配置版本、模型思考偏好、知识回答模式（智能融合/仅知识库）、可空输出额度和运行快照；多会话隔离、多轮检查点续聊、会话内模型切换、指定用户共享与撤权；长会话摘要、窗口预算和原文分页回读。 |
| 工作区协作 | 同一线程可以切换对话模式。派发前复核可用成员，按轮持久化分工、成员 Run、预算和来源。后续成员可获得已授权的前序交付。汇总引用可定位到来源 Run。 |
| Workflow | 草稿版本用于并发比较。发布版固定步骤顺序、Agent ID 与指令。执行创建工作区线程与顺序依赖，沿用 Run 的预算、授权、审批和交付机制。 |
| Skill | 标准文件包工作区，支持草稿/校验/发布、参考资料、完整 ZIP、多个模板独立契约、受管脚本沙箱及 Agent/Run 版本固定；报告 Skill ID、模板名称和字段错误支持在原运行预算内修正，候选仅来自本轮有权限的固定绑定。 |
| Tool | 私有或公开的 Python/Bash 脚本及 MCP 工具。MCP 支持 Streamable HTTP 和固定镜像中的受控 stdio，内网和回环 HTTP 端点需匹配部署登记的 URL 与 IP。多个 Tool 可复用同一连接。Agent 可直接关联 Tool，Run 调用时复核授权并记录脱敏状态。 |
| Tool 治理 | MCP 凭据轮换、清除与撤销；传输及发现限额；跨进程调用与依赖准备名额；外部写幂等契约验收及结果不明禁止重放；资源核对和存储预算。 |
| 知识库 | 私有或指定只读共享；TXT/Markdown/DOCX 按文本结构处理，XLSX/CSV 保留完整记录和单元格来源，PDF 支持按页提取、本地 OCR、质量检查及原页核对；HTML 提取静态主文，JSON/YAML 保留配置路径与字段类型，PPTX 区分正文、表格及备注；可独立配置文本模型生成检索解释；后台索引、关键词/向量混合检索、发布代加工预览及固定引用，支持撤权、删除、取消与恢复。 |
| Run 执行 | 数据库队列、幂等提交、租约与心跳、取消/超时/失败终态、审批基础协议、单次模型/工具时限及图步数预算；模型响应前连接失败有限重试、上下文与输出截断分类、工具并发排队和参数同轮纠正；worker 故障后按条件恢复已完成的无工具运行。 |
| 文件与产物 | 私有上传和授权下载；TXT、PDF、DOCX、XLSX、PPTX 等附件上下文及图片输入；模型生成常见格式文件、会话内按需读取旧产物并记录来源关系；开发环境管理员可按 Agent/会话盘点本人文件，并按名称批量清理本地正文。 |
| 观测与统计 | 概览提供本人 Agent、共享 Agent 和选定会话统计。执行历史提供会话 Run 和管理员平台视图。Execution Trace 关联状态、事件时间线、调用、审批、输入输出、文件及工作区成员；逐次模型记录可检查已报告用量、首数据和脱敏失败分类。 |
| 实时与恢复 | 持久化事件、SSE、快照和游标补发；失败、超时或取消后保留已公开的未完成正文；审计可证明安全的只读调用（含完整结束的知识检索）及无产物失败报告支持继续对话；助手消息关联产物，上传附件保留在用户消息中。 |

核心业务闭环：用户通过 `POST /api/v1/agents/{agent_id}/ag-ui` 携带 `forwardedProps.expected_session_version` 仅提交新用户消息；省略版本或传 `null` 时须提交完整公开历史及新用户消息。业务事务保存输入、排队状态和首个事件，Worker 领取后按模型配置执行并持续写入事件。完成时最终消息、运行内生成文件与交付屏障同事务提交，协议投影再输出成功终态；工作台通过标准 POST 流展示过程，并从 `/ag-ui/threads/{session_id}` 同步公开历史及交付信息。失败历史保留最后模型片段为未完成正文；下一轮在安全条件满足时从已确认检查点或干净起点继续。上传文件正文留在私有存储，访问时重新校验所有权和有效期；Skill 文本包另存于业务数据库。

当前使用说明见[文档总览](README.md)，运行时适配边界见[DeepAgents 兼容说明](deepagents-compatibility.md)。

## 模块与数据边界

| 模块 | 职责 |
| --- | --- |
| `web/src/layout`、`web/src/agents`、`web/src/workflows`、`web/src/runs` | React 工作台的导航、Agent Studio、Workflow、执行历史与追踪。浏览器使用同源认证，访问令牌保存在内存中。 |
| `app/api/v1`、`app/schemas` | HTTP 路由、认证与授权、请求校验、公开响应和 SSE 协议。 |
| `app/api/v1/ag_ui.py` | 对话提交、审批恢复、能力查询与会话公开历史的 HTTP 入口。 |
| `app/api/v1/agents.py`、`app/api/v1/prompt_history.py`、`app/services/agent_service.py` | `agent_service.py` 承载智能体配置、可用模型校验、共享授权与工具升级逻辑，供 `agents.py` 与 `prompt_history.py` 复用。 |
| `app/api/v1/agent_sessions.py`、`app/services/session_runs.py`、`app/services/ag_ui_history.py` | 会话创建/编辑/删除、模型切换、附件检查与统计；`session_runs.py` 承载建 Run 事务、`get_authorized_run`、`build_run_stream` 与 `load_session_message_details` 供 AG-UI 与 Runs 复用，[test_architecture_imports.py](../tests/test_architecture_imports.py) 强制约束单向依赖、路由隔离、无跨模块私有导入、无函数内延迟导入、枚举按领域子模块直引且 `app/core/enums/__init__.py` 为空、服务层零 `app.core.config` / `get_config()` 引用、服务与 API 模块顶层不调用 `get_config()`，以及全图无环（DAG）。 |
| `app/api/v1/workspace_chat.py`、`app/api/v1/workflows.py` | 工作区主对话路由（薄接口层）、Workflow 草稿与发布执行，所有共享派发与主对话编排下沉至服务层。 |
| `app/services/workspace_threads.py`、`workspace_coordination.py`、`workspace_routing.py`、`workspace_budget.py`、`workspace_handoff.py`、`workspace_hooks.py`、`workspace_projection.py`、`workspace_stream.py`、`workspace_cleanup.py` | `workspace_threads.py` 承担工作区主对话生命周期、审批、统一轮次派发与回退编排；其余模块负责路由评分与 `routing_reasons`、Token 预算组装、Chunk-ID 引用校验、预算预留结算、20 轮分页投影、多路复用 SSE 与已删除对话定期物理清理。 |
| `app/api/v1/runs.py`、`app/services/platform_runs.py`、`run_model_calls.py` | Run 状态、消息、审批读取、调用与模型尝试、取消、协议快照和观察流。管理员平台列表使用受限投影，Run 详情单独校验访问权。 |
| `app/services/model_adapter.py` | 将已启用的供应商与模型配置转换为 LangChain 聊天模型。 |
| `app/services/run_manager.py`、`run_hooks.py` | Run 状态、幂等键、租约、消息和事件队列事务（事件序号由 `yp_agent_run_event_seq` 维护）；`run_hooks.py` 提供模型调用前预留、响应后用量结算（`ModelCallSettler`）、领取槽位检查、状态变更通知和调度阻塞谓词扩展点。 |
| `app/services/run_event_stream.py` | 流式文本与思考事件内存合并刷盘及 Redis Pub/Sub 单运行/多通道动态唤醒订阅。 |
| `app/services/agent_access.py` | Agent 所有者与指定用户授权检查，供会话、Run、SSE 和 worker 复用。 |
| `app/cli/run_worker.py`、`app/services/run_dispatcher.py`、`run_executor.py`、`run_execution_context.py` | 独立 Worker 进程通过 `RunQueue`/`DatabaseRunQueue` 批量领取队列任务（配合 `SchedulingPolicy` 与 `(state, create_time, id)` 复合索引）。`run_executor.py` 按准备、检查点对账、执行循环和终态交付四阶段调度，配合 `run_execution_context.py` 中的 `RunExecutionContext`、`RunContext`（承载 `RunBudgets`、`RunAuthorizationSnapshot` 与冻结 `AppSettings`）与可插拔 `PostTurnProcessor` 处理器统一收敛异常与交付规则（已知结果的工具异常转为脱敏错误 `ToolMessage` 交回模型，仅 `RESULT_UNKNOWN` 写操作与运行级冲突终止整轮）。Worker 也负责知识索引、工具环境准备及已删除工作区主对话的定期清理任务。 |
| `app/services/runtime_adapter.py`、`prompt_assembly.py` | 配置 DeepAgents 工具、检查点线程和长会话摘要（摘要调用计入 Run 预算）；`build_system_prompt` 将系统提示固定为静态前缀并复用 DeepAgents 内置 Prompt Caching 中间件，动态知识目录与外部资料经 `prompt_assembly.py` 的随机防逃逸边界封装进本轮上下文消息。 |
| `app/services/runtime_checkpoint.py` | 打开独立的 LangGraph SQLite 或 PostgreSQL Checkpointer。 |
| `app/services/artifact_store.py`、`message_attachments.py`、`attachment_text.py` | 私有文件存储、消息附件引用、常见文件文本提取和清理。 |
| `app/services/tool_registry.py`、`worker_tools.py`、`code_execution_tool.py`、`code_sandbox.py` | 统一 `ToolSource` / `ToolSpec` 元数据契约与 `ToolRegistry` 注册表，管理按 `BuiltinCapability` 门控的无网络受限代码沙箱 `execute_python`（对应 `Dockerfile.code-sandbox`）与按会话授权读写产物；单次调用经 `CURRENT_VERIFIED_TOOL` 复用已核对的工具版本快照，避免与授权阶段重复查库。 |
| `app/services/tool_definitions.py`、`user_tools.py`、`tool_environments.py`、`tool_resources.py` | `tool_definitions.py` 定义纯 Tool 命名、Schema、依赖规范与定义校验契约；`user_tools.py` 负责授权与运行快照，`tool_resources.py` 管理容器输出限额与工作区资源生命周期，`tool_environments.py` 负责依赖准备与缓存校验。 |
| `app/services/script_sandbox.py`、`mcp_tools.py`、`mcp_stdio.py` | 在 Docker 中执行脚本；通过标准 HTTP 或容器 stdio 发现和调用 MCP 工具，按会话缓存工具目录并在 `list_changed` 时失效，统一处理协议与结果限额。 |
| `app/services/mcp_access.py`、`mcp_connections.py`、`mcp_policy.py`、`session_approval.py` | `mcp_access.py` 提供连接有效性、授权与撤权校验唯一入口；管理 MCP 连接（含 `stateful` 标记）、固定执行配置与凭据，并计算分层审批、会话放行与按单工具核查的 `is_session_tool_allowed`。 |
| `app/services/knowledge.py`、`knowledge_jobs.py` | 知识库授权、完整索引代、检索审计，以及可恢复的后台解析和原子发布。 |
| `app/services/knowledge_parser.py`、`knowledge_backend.py`、`embedding_adapter.py` | 文档结构与偏移、原生全文/向量后端、独立嵌入协议和维度验证。 |
| `ypoint_cli` | `yp` 命令实现；开发启动、部署初始化、Compose 转发与部署检查。入口与参数见[统一 CLI](cli.md)。 |
| `app/services/mcp_tool_search.py`、`mcp_sessions.py`、`mcp_results.py` | 在固定授权集合内搜索并加载 Schema；按单次归属更新与 `stateful` 标记管理 Run 内协议会话（无状态会话空闲或 404 时重建，单次只读超时保留会话并返回模型错误，写操作超时仍严格收敛为结果未知），以及大结果私有快照。 |
| `app/core/enums/` | 跨模块业务类型、状态、角色、可见性和策略的按领域分文件枚举（`common`、`artifact`、`memory`、`knowledge`、`mcp`、`model`、`run`、`skill`、`tool`、`workspace`）。 |
| `app/core/settings.py`、`app/core/credentials.py` | 按领域划分的不可变冻结配置快照（`AppSettings` 及其子域配置）与凭据加解密基础原语，由上层装配入口注入 `app/services/`。 |
| `app/models`、`app/db`、`migrations/versions` | 业务表、数据库连接及 Alembic 迁移。 |

业务库保存用户、Agent、会话、Run、可见消息、事件和文件元数据。Checkpointer 按 `thread_id` 保存 LangGraph 状态，可能包含历史消息和工具结果；它与业务库不是同一个事务；可见消息只能重建受限的文字上下文，不能还原完整执行状态。文件正文在私有本地目录或 S3，不放入消息表或 SSE。进程心跳与 Run 租约心跳分别记录；反向代理和进程管理器应分别监测 API 与 worker。

### 核心业务关系

| 对象 | 关系与用途 |
| --- | --- |
| Agent、共享、会话 | Agent 归创建者所有；`yp_agent_share` 只授权指定用户使用配置。被授权用户创建并拥有自己的会话、Run 和文件，不继承 Agent 所有者的会话或文件。新会话继承 Agent 默认模型，之后独立保存当前模型；显式切换时更换 `thread_id` 并携带已完成文字历史。当前线程尚未完成过回答且其中历史 Run 均已终结、未调用工具时，下一轮也可更换线程恢复；旧 Run 与检查点保留。 |
| Run、消息 | Agent 会话每次发送创建一个 Run 和一条用户消息。Run 保存提交时的配置快照、状态和预算，完成后追加助手消息。AG-UI 标准公开历史按协议消息 ID 提供正文，`messageDetails` 提供文件、模型和运行元数据。 |
| 工作区线程、轮次、成员 Run | 一轮可以包含一个普通模型 Run、一个指定 Agent Run 或多个成员 Run。派发保存原始需求和路由信息，Worker 依据顺序依赖或并发配额领取任务。历史读取和结果交接按当前权限复核来源。 |
| Workflow、发布快照、运行实例 | Workflow 保存当前草稿和最新发布配置。执行时把所选发布快照写入新工作区轮次，每一步用当时可用的 Agent 配置创建独立 Run。草稿与当前运行分别保存。详见 [Workflow](workflows.md)。 |
| 事件、检查点 | Run 事件按 Run 内序号记录排队、运行、文本增量、工具和终态，供快照与 SSE 恢复；Checkpointer 保存模型内部状态。事件流不替代最终消息。 |
| 上传附件 | 上传文件先写入 `yp_artifact` 和私有存储；提交 Run 时，用户消息通过 `yp_agent_message_attachment` 保存有序引用及是否进入模型上下文。前端从用户消息的 `attachments` 展示原文件。 |
| 生成产物 | 模型调用工具后，文件以 `pending` 暂存并关联 Run；Run 完成时发布为 `ready`，写入 `artifact_published`。前端从对应助手消息的 `artifacts` 展示预览或下载入口，文件内容通过独立授权下载接口获取。`context_artifact_ids` 列出本轮提供的上传参考文件，`read_source_artifact_ids` 列出生成前工具成功读取的旧产物。 |

页面恢复从 `/agents/{agent_id}/ag-ui/threads/{session_id}` 读取公开 `messages` 与 `messageDetails`，处理过程按 AG-UI 分页快照和 SSE 协议线游标追平；新提交直接消费 POST 流。文件引用的 `available` 只表示当前元数据状态，预览和下载仍逐次检查所有权及期限。

前端在用户消息的 `attachments` 展示上传文件，在助手消息的 `artifacts` 展示生成文件；两者的 `artifact_id` 都可用于授权下载。`included_in_context` 表示该上传文件是否在本轮交给模型。`context_artifact_ids` 是本轮提供的上传文件 ID；`read_source_artifact_ids` 是生成前由 `read_session_file` 成功读取的同会话文件 ID，按首次读取顺序保存到 `yp_artifact_source`，源文件删除或过期后仍保留历史关系。产物详情与列表也返回这两个数组。读取记录不证明模型实际采用了哪些文件、段落或数据，也不等同于已有单值 `source_artifact_id` 的显式来源声明；逐项来源核对仍需要更细的引用证据。
