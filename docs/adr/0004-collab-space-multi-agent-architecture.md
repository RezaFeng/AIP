# 0004: 多人多 Agent 协作空间（群聊 v2）架构、内置群助手与多话题协同方案

**状态**：已落地（Collab Space v2 重构完成）
**需求基线**：`RezaFeng/AIP#30`（多人多 Agent 协作群聊、100% 共享空间、内置群助手、多话题并行编排与群自动任务）
**技术基线**：Y-Point API v2（Pydantic AI 2.81、`pydantic-ai-harness` 0.81、`@ag-ui/core` 1.0、单库 ACID `RunStepSnapshot`、纯 S3 对象存储）

---

## 1. 背景与选型原则

面向政企跨专业协同场景，平台提供「100% 共享协作空间 + 内置零凭据群助手 + 多话题独立 `AgentSession` + 环境感知路由 + 群文件版本链 + 群自动任务全状态播报」的协作空间能力。

架构设计严格遵循**零新造轮子、零新增外部第三方依赖、单库单一真相源（SSOT）**原则：

- **100% 共享空间模型（彻底移除 `trigger_user` / `private_to_trigger`）**：协作空间是团队公开共享工作场域，不再承载个人私密消息或按触发人动态降权分支。所有入驻专职 Agent 均以委托人共享凭据（`delegated_by_user_id`）运行，所有消息、运行、产物与群文件对空间有效成员 100% 共享可见；空间内绝不注入个人长期记忆。
- **直接复用 Y-Point 现有五大核心底座**：
  1. **空间统一实时流**：直接复用 `app/services/runs/streaming/bus.py` 的 `_RedisStreamHub` + `LiveStreamSubscription`。空间流键 `ypoint:space_stream:{space_id}` 仅广播轻量唤醒信号（经事务后 `post_commit` 队列发出，杜绝未提交抢跑），各成员 SSE 连接循环分批（每批 100 条直到追平）从数据库增量拉取消息并复用 `app/services/runs/streaming/sse.py` 的 `verify_auth_session`（30 秒周期 DB 鉴权与空间成员复核，移出即时断流）。
  2. **话题级 `AgentSession(space_id=...)` 与标准 Run 管线**：空间内每个独立任务/话题对应一条真实 `AgentSession(space_id=space.id)`（个人 1v1 `/api/v2/sessions` 自动过滤 `space_id IS NULL`，零泄漏），复用标准 `AgentRun`、`RunStepSnapshot`、`/api/v2/runs/{run_id}`、`/stream`、`/steer`、`/interrupts/{interrupt_id}/resolve` 及 `POST /api/v2/spaces/{space_id}/runs/{run_id}/update-queued` 排队改单。
  3. **结构化 `@` 唤醒 + 环境感知路由（Ambient Router）**：人类显式触发以请求体 `mention_agent_ids` / `mention_user_ids` / `mention_space_assistant` 为唯一真相源（零自由文本 `@` 子串扫描）；当空间开启 `auto_respond_mode`（`mention_only | smart | always`）且未显式 `@` 时，经 `app/services/spaces/router.py` 的 0-token 闲聊预过滤 + 1.5s 无锁防抖 + 轻量结构化路由模型（`router_model_id` / `router_prompt`）自动决定是否由内置 `群助手` 或专职 Agent 介入并归入既有话题或新开话题。
  4. **MCP 委托凭据与写操作审批**：复用 `app/services/mcp/bindings.py`、`app/services/mcp/policy.py` 与纯 DB `RunInterrupt` 审批流；撤权时按 `coalesce(credential_actor_id, owner_id)` 级联取消受影响在途 Run；空间交互运行强制屏蔽 `SessionApprovalScope.ALL`（仅开放 `once` 与 `tool`）。
  5. **群自动任务调度与对话管理**：复用 `app/services/automations/dispatcher.py` 与统一的 `_AutomationScope` 核心服务；同时通过 `SpaceAutomationToolBridge` 支持在群聊中直接通过自然语言受控创建与管理空间自动任务。

---

## 2. 核心架构决策

### 2.1 内置空间原生 `群助手`（`is_space_assistant=True`, `agent_id=None`）

- 每个协作空间原生内置唯一 `群助手`，**不绑定任何成员的个人 `Leader Agent`**（`CollabSpaceAgent` / `AgentRun.agent_id = None`），零个人 MCP 连接器与私有 Skill，彻底根绝个人凭据与隐私串味；禁止将个人系统默认 `Leader Agent` 拉入空间（返回 `409`）。
- 内置 `群助手` 默认具备 `code_execution` 与 `subagent_delegation` 内置能力，并装配 `SpaceTaskToolSource`（`app/services/spaces/tool_source.py`）提供 4 个群任务治理工具：
  - `list_space_tasks`：查看当前空间各话题会话与排队/运行/待审批任务；
  - `dispatch_space_task`：按话题向空间内已启用专职 Agent 派发任务；
  - `update_queued_space_task`：修改尚未开始执行的排队任务输入；
  - `cancel_space_task`：取消排队或执行中的空间任务。

### 2.2 多话题 `AgentSession(space_id=...)` 并发路由与上下文裁剪

- **话题并行隔离**：通过 `app/services/spaces/router.py`（结合 `reply_to_seq`、`session_id` 及话题路由）将不同讨论归入不同 `AgentSession(space_id=...)`，同话题续接同一 `thread_id` 与持久化沙箱（`app/services/sandbox/sessions.py` 按 `persistent=True` 统一执行判忙保护与休眠快照恢复），不同话题真并发互不阻塞，前端可通过 `GET /api/v2/spaces/{space_id}/sessions` 查看与管理空间话题。
- **群上下文最新优先裁剪与并发水位修正**：`app/services/spaces/hooks.py` 的 `_space_run_context_provider` 在 24,000 字符预算内**从新到旧累计保留最新发言**后再按正序拼装；增量 `watermark_seq` 锚定已存检查点 `prior_run.trigger_message_seq`（仅排除 `prior_run` 自身回复），绝不跳过运行期间产生的并发群讨论。

### 2.3 一年长周期扩展性（O(1) 空间列表、`around_seq` 与 `CollabFile.is_latest`）

- **O(1) 空间列表聚合**：`yp_collab_space` 持久化 `last_message_seq` / `last_message_preview` / `last_message_at` / `last_message_sender_name`，`yp_collab_space_member` 持久化 `last_mention_seq` 与单调 SQL 更新的 `last_read_seq`；列表聚合告别全表消息扫描，未读数有界统计。
- **任意消息锚点跳转（`around_seq`）**：`GET /api/v2/spaces/{space_id}/messages` 支持 `before_seq`、`after_seq` 与 `around_seq` 双向锚点定位。
- **群文件版本链 O(1) 最新版索引**：`yp_collab_file` 引入 `is_latest` 标志列与活跃部分唯一索引，文件总览无需每次全量窗口函数重算。

### 2.4 写操作审批与并发一致性

- 专职 Agent 入群必须由具备有效凭据权的操作人委托（`delegated_by_user_id`），写操作按 `approval_policy`（`trigger_user` 发起人 | `space_admin` 空间管理员 | `agent_owner` 凭据委托人）审批，由服务端动态计算 `can_current_user_approve` 并强制屏蔽 `SessionApprovalScope.ALL`。
- 幂等防重：`yp_collab_message` 增加 `idempotency_key` 与唯一索引，多 `@` 派发使用定长 SHA-256 派生 `request_key` 杜绝截断碰撞；群主转让对空间与成员行加锁并配单活跃 `owner` 部分唯一索引；成员移出与系统级联取消统一使用 `request_cancel_by_system`。

---

## 3. 数据模型与架构边界

### 3.1 空间域表（`app/models/space.py`，5 张表）

随既有模型统一维护在单基线迁移 `migrations/versions/001_initial.py`（ORM 总表数 38 张）：

| 表名 | 核心字段与约束 |
| --- | --- |
| `yp_collab_space` | `id` (UUID PK)、`title`、`context_prompt`、`default_model_id`、`default_approval_policy`、`automation_manage_policy`、`auto_respond_mode` (`mention_only \| smart \| always`)、`router_prompt`、`router_model_id`、`last_seq`、`last_message_seq` / `preview` / `at` / `sender_name`、`archived`、`version` |
| `yp_collab_space_member` | `space_id`、`user_id`（唯一 `(space_id, user_id)`）、`role` (`owner \| admin \| member`，单活跃 `owner` 部分唯一索引)、`last_read_seq`、`last_mention_seq`、`joined_at`、`removed_at` |
| `yp_collab_space_agent` | `space_id`、`agent_id`（唯一 `(space_id, agent_id)`）、`added_by_user_id`、`delegated_by_user_id`、`access_tier` (`read_only \| controlled_write`)、`approval_policy`、`workspace_mode`、`enabled`、`removed_at` |
| `yp_collab_message` | `id` (UUID PK)、`space_id`、`seq`（唯一 `(space_id, seq)`）、`sender_type`、`sender_user_id`、`sender_agent_id`、`session_id`、`idempotency_key`（空间内部分唯一索引）、`content`、`mentions`、`reply_to_seq`、`run_id`、`automation_id`、`automation_dispatch_id`、`payload`、`withdrawn_at` |
| `yp_collab_file` | `id` (UUID PK)、`space_id`、`artifact_id`（活跃部分唯一索引）、`filename`、`version_no`、`is_latest`、`source_type`、`producer_user_id`、`producer_agent_id`、`run_id`、`message_seq`、`change_summary`、`removed_at` |

### 3.2 既有表轻量可选列扩展

- `AgentConfig`（`app/models/agent.py`）：`visibility`（`private | public`）。
- `AgentSession`（`app/models/session.py`）：`space_id` (UUID \| null)，区分个人 1v1 会话与空间话题会话。
- `AgentRun`（`app/models/run.py`）：`space_id`、`triggered_by_user_id`、`credential_actor_id`、`trigger_message_seq`；移除废弃的 `space_visibility` 与 `thread_approval_*` 列。
- `Automation` & `AutomationDispatch`（`app/models/automation.py`）：`Automation.space_id`、`AutomationDispatch.broadcast_message_seq`。

### 3.3 服务域与单向依赖守卫

`app/services/spaces/` 为严格单层平铺的 8 模块领域（受 `tests/test_architecture_imports.py` 显式白名单与禁止导入守卫约束，禁止导入 `harness`、`sandbox`、`worker`、`projects`、`models.session`、`models.automation`、`models.project`、`models.artifact`）：

- `service.py`：空间 CRUD、O(1) 列表聚合、成员治理与群主行锁转让、专职 Agent 入群委托校验、话题会话管理与退群级联撤权；
- `timeline.py`：群消息发送（幂等校验 + 单事务 `last_seq` 与摘要更新）、结构化 `@` 派发、排队改单、撤回与 `around_seq` 游标分页；
- `router.py`：多话题 `AgentSession` 归属判定与 Qianwen 风格环境感知路由（0-token 闲聊预过滤 + 1.5s 防抖 + 结构化路由模型）；
- `tool_source.py`：内置 `群助手` 专属 `SpaceTaskToolSource`（4 个群任务治理工具）；
- `files.py`：群文件上传、运行交付物自动归档、`is_latest` 版本链演进与跨成员访问授权；
- `streaming.py`：基于 `_RedisStreamHub` + `post_commit` 队列 + 100 条循环追平的空间统一 SSE；
- `automations.py`：空间自动任务鉴权、`SpaceAutomationToolBridgeImpl` 对话管理桥接与全状态群播报卡片；
- `hooks.py`：单向注册空间跨域运行时扩展钩子（上下文最新优先注入、执行/认领守卫、委派名册、完成归档与审批策略）。

---

## 4. API v2 接口契约全景

| 分组 | 方法与路径 | 说明 |
| --- | --- | --- |
| 空间管理 | `POST /api/v2/spaces`、`GET /api/v2/spaces`、`GET /api/v2/spaces/{space_id}`、`POST .../update`、`POST .../delete`、`POST .../read` | 创建、O(1) 分页聚合（未读/`@我`/待审批/运行中/最新摘要）、`If-Match` 局部更新、软删与单调已读上报 |
| 成员与 Agent | `GET/POST /api/v2/spaces/{space_id}/members`、`POST .../members/{user_id}/{update,remove}`、`GET/POST .../agents`、`POST .../agents/{agent_id}/{update,remove}`、`POST .../agents/{agent_id}/reset-thread` | 成员与角色治理、专职 Agent 委托入群（拒绝个人 Leader Agent）与话题重置 |
| 话题与消息流 | `GET /api/v2/spaces/{space_id}/sessions`、`GET/POST .../messages`、`POST .../messages/{message_id}/withdraw`、`GET .../events?after_seq=...` | 空间话题列表、`before_seq`/`after_seq`/`around_seq` 分页、结构化 `@` 与环境感知路由、空间统一 SSE |
| 任务与控制 | `GET /api/v2/spaces/{space_id}/runs`、`POST .../runs/{run_id}/cancel`、`POST .../runs/{run_id}/update-queued`；复用 `/api/v2/runs/{run_id}*` | 空间任务总览（含 `can_current_user_approve`）、排队改单与标准 Run 流/引导/审批接口 |
| 群文件与版本 | `GET/POST /api/v2/spaces/{space_id}/files`、`GET .../files/{file_id}/versions`、`POST .../files/upload`、`POST .../files/{file_id}/delete` | `is_latest` 群文件总览、历史版本链、直传与移除；下载复用 `GET /api/v2/artifacts/{id}/content` |
| 群自动任务 | `GET/POST /api/v2/spaces/{space_id}/automations`、`GET .../automations/{id}`、`POST .../automations/{id}/{update,pause,resume,delete,trigger,rotate-secret}`、`GET .../dispatches`、`POST .../standing-grants/revoke` | 空间自动任务全生命周期、全状态播报卡片、Standing Grant 撤销与群聊自然语言管理 |
