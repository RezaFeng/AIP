# 0004: 多人多 Agent 协作空间（群聊 v2）架构、内置群助手与多话题协同方案

**状态**：已落地（Collab Space v2 及多智能体路由与黑板架构重构完成）
**需求基线**：`RezaFeng/AIP#30`（多人多 Agent 协作群聊、100% 共享空间、内置群助手、多话题并行编排与群自动任务）
**技术基线**：Y-Point API v2（Pydantic AI 2.81、`pydantic-ai-harness` 0.81、`@ag-ui/core` 1.0、单库 ACID `RunStepSnapshot`、纯 S3 对象存储）

---

## 1. 背景与选型原则

面向政企跨专业协同场景，平台提供「100% 共享协作空间 + 内置零凭据群助手 + 多话题独立 `AgentSession` + 单一真相源派生共享黑板 + 单响应者环境感知路由 + 群文件版本链 + 群自动任务全状态播报」的协作空间能力。专题使用边界见 [多人多 Agent 协作空间](../spaces.md)。

架构设计严格遵循**零新造轮子、零新增外部第三方依赖、单库单一真相源（SSOT）**原则：

- **100% 共享空间模型（彻底移除 `trigger_user` / `private_to_trigger`）**：协作空间是团队公开共享工作场域，不再承载个人私密消息或按触发人动态降权分支。所有入驻专职 Agent 均以委托人共享凭据（`delegated_by_user_id`）运行，所有消息、运行、产物与群文件对空间有效成员 100% 共享可见；空间内绝不注入个人长期记忆。
- **直接复用 Y-Point 现有五大核心底座**：
  1. **空间统一实时流**：直接复用 `app/services/runs/streaming/bus.py` 的 `_RedisStreamHub` + `LiveStreamSubscription`。空间流键 `ypoint:space_stream:{space_id}` 仅广播轻量唤醒信号（经事务后 `post_commit` 队列发出，杜绝未提交抢跑），各成员 SSE 连接循环分批（每批 100 条直到追平）从数据库增量拉取消息并复用 `app/services/runs/streaming/sse.py` 的 `verify_auth_session`（30 秒周期 DB 鉴权与空间成员复核，移出即时断流）。
  2. **话题级 `AgentSession(space_id=...)` 与标准 Run 管线**：空间内每个独立任务/话题对应一条真实 `AgentSession(space_id=space.id)`（个人 1v1 `/api/v2/sessions` 自动过滤 `space_id IS NULL`，零泄漏），复用标准 `AgentRun`、`RunStepSnapshot`、全局同线程 FIFO 排队门控与 `/api/v2/runs/{run_id}`、`/stream`、`/steer`、`/cancel`、`/update-queued`、`/interrupts/{interrupt_id}/resolve` 接口。
  3. **结构化 `@` 唤醒 + 单响应者环境感知路由（Ambient Router）**：人类显式触发以请求体 `mention_agent_ids` / `mention_user_ids` / `mention_space_assistant` 为唯一真相源（零自由文本 `@` 子串扫描）；当空间开启 `auto_respond_mode=smart_assist` 且未显式 `@` 时，经 `app/services/spaces/router.py` 的协议态 0-Token 预筛 + 1.5s 无锁防抖 + 派生共享黑板 + 轻量结构化路由模型（`router_model_id` / `router_thinking_mode` / `router_prompt`）最多唤醒 1 个最匹配目标并归入既有话题或新开话题。
  4. **MCP 委托凭据与写操作审批**：复用 `app/services/mcp/bindings.py`、`app/services/mcp/policy.py` 与纯 DB `RunInterrupt` 审批流；撤权时按 `coalesce(credential_actor_id, owner_id)` 级联取消受影响在途 Run；空间交互运行强制屏蔽 `SessionApprovalScope.ALL`（仅开放 `once` 与 `tool`）。
  5. **群自动任务调度与对话管理**：复用 `app/services/automations/dispatcher.py` 与统一的 `_AutomationScope` 核心服务；同时通过 `SpaceAutomationToolBridge` 支持在群聊中直接通过自然语言受控创建与管理空间自动任务。

---

## 2. 核心架构决策

### 2.1 内置空间专属实体 `群助手`（`is_space_assistant=True`, `AgentConfig.space_id=space.id`）与同构双原语编排

- 每个协作空间自动维护一条归属本空间的隐藏 `AgentConfig(space_id=space.id)` 作为内置 `群助手` 的配置载体（在个人 `/api/v2/agents` 与跨群拉取列表中严格过滤隔离，运行态会话与消息继续保持 `is_space_assistant=True` / `agent_id=None` 统一身份），**不绑定任何成员的个人 `Leader Agent`**，禁止将个人默认 `Leader Agent` 拉入空间（返回 `409`）。
- 建群默认具备代码沙箱 `code_execution`、同构双原语多 Agent 编排底座与群自动化工具；群主或管理员可通过 `GET /api/v2/spaces/{space_id}/assistant` 与 `POST /api/v2/spaces/{space_id}/assistant/update` 按群定制 Skills、MCP 连接、读写档位（`assistant_access_tier`）、审批策略（`assistant_approval_policy`）、系统提示词、默认模型与思考模式，且固定「群助手」身份与核心底座不可误关；成员在发言框通过 `/` 临时传入的 `skill_ids` 同步透传生效。
- **授权人退群优雅降级**：若曾为群助手配置私有 Skill 或受限 MCP 的管理员退群或停用，群助手本身**永不停用**，仅在 `SpaceAgentOut` / `SpaceAssistantConfigOut` 标黄提示 `credential_healthy=False` 并自动降级跳过离群管理员的私有 Skill 与受限 MCP，同时保留基础对话、代码沙箱、公开 Skills、公共共享 MCP 与双原语编排正常运行。
- **同构双原语多 Agent 编排**：内置 `群助手` 与个人主控（Leader Agent）共享两套正交编排原语：
  1. **幕后子代理委派汇总（`DelegationToolSource`，`app/services/sessions/delegation.py`）**：提供 `delegate_to_agent`、`await_subagents`、`send_message_to_subagent`、`cancel_subagent`，支持委派空间内经 SSOT 校验可运行的专职 Agent 或临时动态分身并在幕后汇总交付；空间内强制禁止 `shared` 工作区模式，群时间线保持仅落盘顶层运行回复不刷屏，任务面板 `SpaceRunSummaryOut` 嵌套 `children` 子代理列表，子代理挂起审批/提问自动冒泡至空间待审批红点与父任务置顶排序，主运行完成时一并归档子代理正式交付物至群文件库；
  2. **台前工作区话题任务看板（`WorkspaceTaskToolSource`，`app/services/sessions/workspace_tasks.py`）**：统一服务单人 Project 与多人 CollabSpace 的公开看板工具：
     - `list_workspace_tasks`：查看当前工作区各话题会话与排队/运行/待审批任务；
     - `dispatch_workspace_task`：按话题向内置 `群助手` 或经 SSOT 校验可运行的专职 Agent 派发并行后台任务（禁止续接自动任务专属会话）；
     - `update_queued_workspace_task`：修改处于 `queued` 状态的任务输入（空间内强制校验 `evaluate_space_run_access().can_cancel` RBAC）；
     - `cancel_workspace_task`：取消排队、运行或挂起待审批的工作区任务（空间内强制校验 `evaluate_space_run_access().can_cancel` RBAC）。
- **直达专职限深 1 跳受控转交（`HandoffToolSource`）**：空间内被直接唤起的专职 Agent 主运行自动注入自身 `delegation_card` 边界与空间团队简表，开放限深 1 跳的 `handoff_to_agent`（`app/services/sessions/workspace_tasks.py`，基于 `AgentRun.handoff_from_run_id` / `handoff_reason` 与 `RunTriggerSource.HANDOFF`），不越权、不混用凭据并透明展示转交轨迹。
- **`RunTriggerSource.AMBIENT` 低打扰与外部 MCP 只读锁**：由 `smart_assist` 无 `@` 主动触发的运行标记 `trigger_source="ambient"`。在 `AMBIENT` 运行中，`WorkspaceTaskToolSource` 隐藏 `update_queued_workspace_task` 与 `cancel_workspace_task`（后端工具处理函数亦保留防御性 `ModelRetry` 拦截），`AutomationToolSource` 仅暴露只读 `list_automations`，外部 MCP 工具对群助手、专职 Agent 及派生子代理统一强制 `read_only_only=True`，并在上下文钩子中注入低打扰协助约束。

### 2.2 两阶段无锁发消息、SSOT 资格判定与 `mention_only` 引用边界

- **两阶段无锁 `post_space_message`**：将 `decide_space_target_session`（纯只读 `PlannedTopicRoute` 决策）前移至 `allocate_space_seq` 之前执行，再进入毫秒级写事务完成 `yp_collab_space.last_seq` 原子递增、消息落库（同步记录 `context_artifact_ids` 与 `suppress_ambient` 至 `payload`）、附件归档、会话物化与 `AgentRun` 创建，彻底杜绝行锁跨外部 LLM HTTP I/O 及当前消息在路由历史中重复出现。
- **SSOT 可运行专职智能体资格判定**：`load_runnable_space_specialists` / `get_runnable_space_specialist`（`app/services/spaces/service.py`）统一以单条 SQL 联表校验 `CollabSpaceAgent.enabled`、`AgentConfig.enabled`（`is_system_default=False`）、委托人 `delegated_by_user_id` 为活跃 `CollabSpaceMember` 且 `Admin.status == 1 & is_deleted == 0`，供空间路由、黑板名册、消息派发、委派钩子与自动任务校验共同复用。
- **严格 `mention_only` 引用边界**：当 `auto_respond_mode=mention_only` 时，引用回复 AI 历史消息但未显式 `@` 严格保持静默；仅当 `auto_respond_mode=smart_assist` 时，引用回复未撤回的 `AGENT` 发言（不含无交互会话的 `AUTOMATION` 播报卡）才确定性续接原话题；若被引用的专职 Agent 已停用或委托人失效，则置 `suppress_ambient=True` 阻断落入环境感知错派给其他角色。

### 2.3 单一真相源派生共享黑板与单响应者先归因后决策路由

- **零独立表派生黑板（`SpaceBlackboardSnapshot`）**：直接从既有事务表聚合：
  - 封闭 `target_ref` 团队名册（`space_assistant` 与各可运行 `agent:<id>` 委派卡）；
  - 统一按 `RUNNING > QUEUED > INTERRUPTED` 优先级与创建时间倒序排列的活跃任务看板（`INTERRUPTED` 标注 `waiting_approval(等待人工审批，不可直接续接)`，拒绝盲目续接导致死锁）；
  - 使用 SQL `ROW_NUMBER() OVER (PARTITION BY session_id ORDER BY seq DESC)` 窗口函数提取各开放话题最新 `AGENT` 进展，避免单话题刷屏导致其他话题进展饥饿；
  - 最新 `is_latest` 共享群文件成果清单，并同步通过 `build_peer_in_flight_blackboard_lines` 注入同伴在途任务看板。
- **协议态 0-Token 预筛与先归因后决策 Schema**：
  - `should_skip_ambient_prefilter` 仅依赖 IM 协议结构与邻接话轮状态（显式 `@真人` 锁定、附件放行、空/纯标点/纯表情跳过、非 AI 上下文下的纯附和确认跳过），彻底去除字数阈值与业务动词白名单。
  - `TopicSessionRouteOut`（`match_reason -> action -> session_id -> topic_title`）与单响应者 `AmbientRouteOut`（`scene_analysis -> intent_kind -> should_respond -> target_ref -> session_action -> session_id -> topic_title`）均采用零默认值、全字段必填与先推理后动作的因果字段序，确保 `router_thinking_mode="disabled"` 下依然稳定输出。
  - 路由提示词物理分离历史对话背景（`seq < trigger_seq`）与当前唯一待评估发言（`seq == trigger_seq`），并用每次请求随机生成的 `<<<UNTRUSTED_*:{token}>>>` 边界隔离不可信用户文本、文件名与话题标题；未验证 `structured_output` 能力的路由模型自动降级 `PromptedOutput`，开启思考模式时省略 `temperature=0.0` 避免上游 400。
  - `dispatch_ambient_space_targets` 在派发前执行 post-LLM TOCTOU 二次复核（确认消息未撤回、无更新人类发言、无重复运行），严格执行单响应者上限，并完整回填原始消息的附件与视觉上下文（`save_run_attachments`）；进程退出时经 `register_shutdown_hook` 优雅取消待执行后台感知任务。

### 2.4 上下文水位线、自动化会话隔离与一年长周期扩展性

- **群上下文最新优先裁剪与严格 `COMPLETED` 水位线**：`app/services/spaces/hooks.py` 的 `_space_run_context_provider` 在 24,000 字符预算内从新到旧累计保留最新发言后再按正序拼装；增量 `watermark_seq` 严格锚定带检查点的 `RunState.COMPLETED` 运行（`prior_run.trigger_message_seq`，仅排除 `prior_run` 自身回复），失败/取消/超时运行绝不误推水位导致遗漏群聊消息。
- **自动化专属会话隔离**：所有人工交互路径（显式 `session_id`、引用续接、环境感知 `continue`、`dispatch_workspace_task`）一律拒绝 `automation_id IS NOT NULL` 的无头自动化专属会话。
- **O(1) 空间列表聚合与 `around_seq`**：`yp_collab_space` 持久化 `last_message_seq` / `last_message_preview` / `last_message_at`，`yp_collab_space_member` 持久化 `last_mention_seq` 与单调 SQL 更新的 `last_read_seq`；`GET /api/v2/spaces/{space_id}/messages` 支持 `before_seq`、`after_seq` 与 `around_seq` 双向锚点定位；`yp_collab_file` 引入 `is_latest` 标志列与活跃部分唯一索引。
- **写操作审批与并发一致性**：专职 Agent 入群必须由具备有效凭据权的操作人委托（`delegated_by_user_id`），写操作按 `approval_policy`（`trigger_user` | `space_admin` | `agent_owner`）审批并屏蔽 `SessionApprovalScope.ALL`。`yp_collab_message` 增加 `idempotency_key` 部分唯一索引，多 `@` 派发使用定长 SHA-256 派生 `request_key`；群主转让对空间与成员行加锁并配单活跃 `owner` 部分唯一索引；成员移出与系统级联取消统一使用 `request_cancel_by_system`。

---

## 3. 数据模型与架构边界

### 3.1 空间域表（`app/models/space.py`，5 张表）

随既有模型统一维护在单基线迁移 `migrations/versions/001_initial.py`（ORM 总表数 38 张）：

| 表名 | 核心字段与约束 |
| --- | --- |
| `yp_collab_space` | `id` (UUID PK)、`title`、`context_prompt`、`default_model_id`、`default_approval_policy`、`automation_manage_policy`、`auto_respond_mode` (`smart_assist \| mention_only`)、`router_prompt`、`router_model_id`、`router_thinking_mode` (默认 `disabled`)、`assistant_delegated_by_user_id`、`assistant_access_tier` (`read_only \| controlled_write`)、`assistant_approval_policy`、`last_seq`、`last_message_seq` / `last_message_preview` / `last_message_at`、`archived`、`version` |
| `yp_collab_space_member` | `space_id`、`user_id`（唯一 `(space_id, user_id)`）、`role` (`owner \| admin \| member`，单活跃 `owner` 部分唯一索引)、`last_read_seq`、`last_mention_seq`、`joined_at`、`removed_at` |
| `yp_collab_space_agent` | `space_id`、`agent_id`（唯一 `(space_id, agent_id)`）、`added_by_user_id`、`delegated_by_user_id`、`access_tier` (`read_only \| controlled_write`)、`approval_policy`、`workspace_mode`、`enabled`、`removed_at` |
| `yp_collab_message` | `id` (UUID PK)、`space_id`、`seq`（唯一 `(space_id, seq)`）、`sender_type`、`sender_user_id`、`sender_agent_id`、`session_id`、`idempotency_key`（空间内部分唯一索引）、`content`、`mentions`、`artifact_ids`、`reply_to_seq`、`run_id`、`automation_id`、`automation_dispatch_id`、`payload`、`withdrawn_at` |
| `yp_collab_file` | `id` (UUID PK)、`space_id`、`artifact_id`（活跃部分唯一索引）、`filename`、`version_no`、`is_latest`、`source_type`、`producer_user_id`、`producer_agent_id`、`run_id`、`message_seq`、`change_summary`、`removed_at` |

### 3.2 既有表轻量可选列扩展

- `AgentConfig`（`app/models/agent.py`）：`visibility`（`private | public`）、`space_id`（非空且带单活跃部分唯一索引表示该空间专属内置群助手配置实体，不在个人列表暴露）。
- `AgentSession`（`app/models/session.py`）：`space_id` (UUID \| null)，区分个人 1v1 会话与空间话题会话。
- `AgentRun`（`app/models/run.py`）：`space_id`、`triggered_by_user_id`、`credential_actor_id`、`trigger_message_seq`、`trigger_source`（含 `ambient`、`handoff`）、`handoff_from_run_id`、`handoff_reason`。
- `Automation` & `AutomationDispatch`（`app/models/automation.py`）：`Automation.space_id`、`AutomationDispatch.broadcast_message_seq`。

### 3.3 服务域与单向依赖守卫

`app/services/spaces/` 为严格单层平铺的 7 模块领域（受 `tests/test_architecture_imports.py` 显式白名单与禁止导入守卫约束，禁止导入 `harness`、`sandbox`、`worker`、`projects`、`models.session`、`models.automation`、`models.project`、`models.artifact`）：

- `service.py`：空间 CRUD、O(1) 列表聚合（含子代理审批冒泡统计）、任务面板父子树（`SpaceRunSummaryOut.children`）、成员治理与群主行锁转让、SSOT 可运行专职 Agent 校验、话题会话管理与退群级联撤权；
- `timeline.py`：两阶段无锁群消息发送、结构化 `@` 派发、`mention_only`/`smart_assist` 引用边界、post-LLM TOCTOU 后台感知派发、撤回与 `around_seq` 游标分页；
- `router.py`：零独立表派生共享黑板、只读话题决策、协议态 0-Token 预筛、先归因后决策单响应者环境感知路由与优雅停机钩子；
- `files.py`：群文件上传、主运行与子代理正式交付物自动归档、`is_latest` 版本链演进与跨成员访问授权；
- `streaming.py`：基于 `_RedisStreamHub` + `post_commit` 队列 + 100 条循环追平的空间统一 SSE；
- `automations.py`：空间自动任务鉴权、`SpaceAutomationToolBridgeImpl` 对话管理桥接与全状态群播报卡片；
- `hooks.py`：单向注册空间跨域运行时扩展钩子（`COMPLETED` 检查点水位线、最新优先裁剪、`AMBIENT` 低打扰上下文、执行/认领守卫、委派名册、工作区任务适配器、完成归档与审批策略）。

跨工作区共享的台前任务看板（`WorkspaceTaskToolSource`）与限深 1 跳受控转交（`HandoffToolSource`）统一收敛于 `app/services/sessions/workspace_tasks.py`，幕后子代理委派（`DelegationToolSource`）统一收敛于 `app/services/sessions/delegation.py`。

---

## 4. API v2 接口契约全景

| 分组 | 方法与路径 | 说明 |
| --- | --- | --- |
| 空间管理 | `POST /api/v2/spaces`、`GET /api/v2/spaces`、`GET /api/v2/spaces/{space_id}`、`POST .../update`、`POST .../delete`、`POST .../read` | 创建、O(1) 分页聚合（未读/`@我`/待审批/运行中/最新摘要）、`If-Match` 局部更新（含 `router_model_id` / `router_thinking_mode` / `router_prompt`）、软删与单调已读上报 |
| 成员与 Agent | `GET/POST /api/v2/spaces/{space_id}/members`、`POST .../members/{user_id}/{update,remove}`、`GET .../assistant`、`POST .../assistant/update`、`GET/POST .../agents`、`POST .../agents/{agent_id}/{update,remove}`、`POST .../agents/{agent_id}/reset-thread` | 成员与角色治理、空间专属内置群助手配置（Skills/MCP/提示词/模型/读写与审批策略）、专职 Agent 委托入群（拒绝个人 Leader Agent）与话题重置 |
| 话题与消息流 | `GET /api/v2/spaces/{space_id}/sessions`、`GET/POST .../messages`、`POST .../messages/{message_id}/withdraw`、`GET .../events?after_seq=...` | 空间话题列表、`before_seq`/`after_seq`/`around_seq` 分页、结构化 `@` 与单响应者环境感知路由、空间统一 SSE |
| 任务与控制 | `GET /api/v2/spaces/{space_id}/runs`；复用 `/api/v2/runs/{run_id}/{stream,steer,cancel,update-queued,interrupts/*/resolve}` | 空间任务总览（`SpaceRunSummaryOut` 嵌套 `children` 子代理列表、子代理审批冒泡与 `can_current_user_approve`）、全局排队改单与标准 Run 流/引导/取消/审批接口 |
| 群文件与版本 | `GET/POST /api/v2/spaces/{space_id}/files`、`GET .../files/{file_id}/versions`、`POST .../files/upload`、`POST .../files/{file_id}/delete` | `is_latest` 群文件总览、历史版本链、直传与移除；下载复用 `GET /api/v2/artifacts/{id}/content` |
| 群自动任务 | `GET/POST /api/v2/spaces/{space_id}/automations`、`GET .../automations/{id}`、`POST .../automations/{id}/{update,pause,resume,delete,cancel-run,trigger,rotate-secret}`、`GET .../dispatches`、`POST .../standing-grants/revoke` | 空间自动任务全生命周期、在途运行停止、全状态播报卡片、Standing Grant 撤销与群聊自然语言管理 |
